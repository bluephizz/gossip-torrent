use async_std::{
    channel::{self, Receiver, Sender},
    io::{ReadExt, WriteExt},
    sync::Mutex,
    task,
};
use std::{
    fmt,
    io::{Error, ErrorKind},
    net::SocketAddrV4,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

pub const DEFAULT_RELAY_CIRCUIT_BPS: u64 = 128 * 1024;
pub const DEFAULT_LOCAL_SHARE_BPS: u64 = 256 * 1024;
pub const MAX_RELAY_FRAME_SIZE: usize = 2 * 1024 * 1024;

const FRAME_TYPE_DATA: u8 = 1;
const FRAME_TYPE_CTRL_CLOSE: u8 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RelayCloseReason {
    LackOfBandwidth = 1,
    PreemptedForLocalShare = 2,
    PeerDisconnected = 3,
    Unreachable = 4,
    InvalidRoute = 5,
}

impl RelayCloseReason {
    pub fn from_u8(v: u8) -> Result<Self, Error> {
        match v {
            1 => Ok(Self::LackOfBandwidth),
            2 => Ok(Self::PreemptedForLocalShare),
            3 => Ok(Self::PeerDisconnected),
            4 => Ok(Self::Unreachable),
            5 => Ok(Self::InvalidRoute),
            _ => Err(Error::new(
                ErrorKind::InvalidData,
                format!("unknown relay close reason code: {v}"),
            )),
        }
    }
}

impl fmt::Display for RelayCloseReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LackOfBandwidth => f.write_str("lack of bandwidth"),
            Self::PreemptedForLocalShare => {
                f.write_str("bridge preempted relay to share files with another node")
            }
            Self::PeerDisconnected => f.write_str("remote peer disconnected"),
            Self::Unreachable => f.write_str("next hop unreachable"),
            Self::InvalidRoute => f.write_str("invalid relay route"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelayClosedError {
    pub reason: RelayCloseReason,
    pub available_bps: u64,
}

impl fmt::Display for RelayClosedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "relay closed ({}, available_bps={})",
            self.reason, self.available_bps
        )
    }
}

impl std::error::Error for RelayClosedError {}

pub fn extract_relay_close(err: &Error) -> Option<RelayClosedError> {
    err.get_ref()
        .and_then(|inner| inner.downcast_ref::<RelayClosedError>())
        .copied()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayFrame {
    Data(Vec<u8>),
    CtrlClose {
        reason: RelayCloseReason,
        available_bps: u64,
    },
}

impl RelayFrame {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Data(payload) => {
                let mut out = Vec::with_capacity(5 + payload.len());
                out.push(FRAME_TYPE_DATA);
                out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                out.extend_from_slice(payload);
                out
            }
            Self::CtrlClose {
                reason,
                available_bps,
            } => {
                let mut out = Vec::with_capacity(5 + 9);
                out.push(FRAME_TYPE_CTRL_CLOSE);
                out.extend_from_slice(&9u32.to_be_bytes());
                out.push(*reason as u8);
                out.extend_from_slice(&available_bps.to_be_bytes());
                out
            }
        }
    }

    pub async fn write_to<W: WriteExt + Unpin>(writer: &mut W, frame: &Self) -> Result<(), Error> {
        let bytes = frame.encode();
        writer.write_all(&bytes).await?;
        writer.flush().await
    }

    pub async fn read_from<R: ReadExt + Unpin>(reader: &mut R) -> Result<Self, Error> {
        let mut hdr = [0u8; 5];
        reader.read_exact(&mut hdr).await?;
        let frame_type = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        if len > MAX_RELAY_FRAME_SIZE {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("relay frame size {len} exceeds maximum"),
            ));
        }

        let mut payload = vec![0u8; len];
        reader.read_exact(&mut payload).await?;

        match frame_type {
            FRAME_TYPE_DATA => Ok(Self::Data(payload)),
            FRAME_TYPE_CTRL_CLOSE => {
                if payload.len() != 9 {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        "invalid CTRL_CLOSE payload length",
                    ));
                }
                let reason = RelayCloseReason::from_u8(payload[0])?;
                let available_bps = u64::from_be_bytes(payload[1..9].try_into().unwrap());
                Ok(Self::CtrlClose {
                    reason,
                    available_bps,
                })
            }
            other => Err(Error::new(
                ErrorKind::InvalidData,
                format!("unknown relay frame type: {other}"),
            )),
        }
    }
}

/// Token/virtual-clock pacer used to simulate or enforce node bandwidth limits.
#[derive(Debug)]
pub struct BandwidthLimiter {
    rate_bps: AtomicU64,
    next_ready: Mutex<Option<Instant>>,
}

impl BandwidthLimiter {
    pub fn new(rate_bps: Option<u64>) -> Self {
        Self {
            rate_bps: AtomicU64::new(rate_bps.unwrap_or(0)),
            next_ready: Mutex::new(None),
        }
    }

    pub fn set_rate(&self, rate_bps: Option<u64>) {
        self.rate_bps.store(rate_bps.unwrap_or(0), Ordering::SeqCst);
    }

    pub fn rate(&self) -> Option<u64> {
        match self.rate_bps.load(Ordering::SeqCst) {
            0 => None,
            v => Some(v),
        }
    }

    pub async fn pace(&self, bytes: usize) {
        let rate = self.rate_bps.load(Ordering::SeqCst);
        if rate == 0 || bytes == 0 {
            return;
        }
        let delta = Duration::from_secs_f64(bytes as f64 / rate as f64);
        let sleep_until = {
            let mut guard = self.next_ready.lock().await;
            let now = Instant::now();
            let base = guard.map_or(now, |prev| if prev > now { prev } else { now });
            let next = base + delta;
            *guard = Some(next);
            next
        };
        let now = Instant::now();
        if sleep_until > now {
            task::sleep(sleep_until - now).await;
        }
    }
}

#[derive(Debug)]
struct ActiveCircuit {
    id: u64,
    allocated_bps: u64,
    close_tx: Sender<(RelayCloseReason, u64)>,
}

/// Manages active bridge relay virtual circuits against available node bandwidth.
pub struct RelayManager {
    max_bandwidth_bps: AtomicU64, // 0 = unlimited
    direct_reserved_bps: AtomicU64,
    default_circuit_bps: u64,
    next_id: AtomicU64,
    circuits: Mutex<Vec<ActiveCircuit>>,
    pub limiter: Arc<BandwidthLimiter>,
}

impl RelayManager {
    pub fn new(max_bandwidth_bps: Option<u64>, default_circuit_bps: u64) -> Self {
        Self {
            max_bandwidth_bps: AtomicU64::new(max_bandwidth_bps.unwrap_or(0)),
            direct_reserved_bps: AtomicU64::new(0),
            default_circuit_bps: default_circuit_bps.max(1),
            next_id: AtomicU64::new(1),
            circuits: Mutex::new(Vec::new()),
            limiter: Arc::new(BandwidthLimiter::new(max_bandwidth_bps)),
        }
    }

    pub fn max_bandwidth_bps(&self) -> Option<u64> {
        match self.max_bandwidth_bps.load(Ordering::SeqCst) {
            0 => None,
            v => Some(v),
        }
    }

    pub fn available_relay_bps(&self) -> u64 {
        match self.max_bandwidth_bps() {
            None => u64::MAX,
            Some(max_bps) => max_bps.saturating_sub(self.direct_reserved_bps.load(Ordering::SeqCst)),
        }
    }

    pub async fn active_relay_count(&self) -> usize {
        self.circuits.lock().await.len()
    }

    pub async fn used_relay_bps(&self) -> u64 {
        self.circuits
            .lock()
            .await
            .iter()
            .map(|c| c.allocated_bps)
            .sum()
    }

    pub async fn try_register_circuit(
        &self,
        requested_bps: u64,
    ) -> Result<(u64, Receiver<(RelayCloseReason, u64)>), RelayCloseReason> {
        let mut alloc = if requested_bps == 0 {
            self.default_circuit_bps
        } else {
            requested_bps
        };

        let budget = self.available_relay_bps();
        if let Some(max_bps) = self.max_bandwidth_bps() {
            if requested_bps == 0 {
                alloc = alloc.min(max_bps);
            }
            if alloc == 0 || alloc > budget {
                return Err(RelayCloseReason::LackOfBandwidth);
            }
        }

        let mut circuits = self.circuits.lock().await;
        let used: u64 = circuits.iter().map(|c| c.allocated_bps).sum();
        if self.max_bandwidth_bps().is_some() && used.saturating_add(alloc) > budget {
            return Err(RelayCloseReason::LackOfBandwidth);
        }

        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = channel::bounded(1);
        circuits.push(ActiveCircuit {
            id,
            allocated_bps: alloc,
            close_tx: tx,
        });
        Ok((id, rx))
    }

    pub async fn remove_circuit(&self, id: u64) {
        let mut circuits = self.circuits.lock().await;
        if let Some(pos) = circuits.iter().position(|c| c.id == id) {
            circuits.remove(pos);
        }
    }

    /// Updates the node's bandwidth limit and drops as many active relay circuits
    /// as needed to stay within the new available budget.
    pub async fn set_max_bandwidth(&self, new_max_bps: Option<u64>) -> usize {
        self.max_bandwidth_bps
            .store(new_max_bps.unwrap_or(0), Ordering::SeqCst);
        self.limiter.set_rate(new_max_bps);
        self.enforce_budget(RelayCloseReason::LackOfBandwidth).await
    }

    /// Drops however many active relay circuits are necessary so total relay
    /// allocations do not exceed `target_available_bps`.
    pub async fn drop_relays_to_target(
        &self,
        target_available_bps: u64,
        reason: RelayCloseReason,
    ) -> usize {
        let mut circuits = self.circuits.lock().await;
        let mut used: u64 = circuits.iter().map(|c| c.allocated_bps).sum();
        let mut dropped = 0usize;

        while used > target_available_bps && !circuits.is_empty() {
            let victim = circuits.pop().unwrap();
            used = used.saturating_sub(victim.allocated_bps);
            let _ = victim.close_tx.try_send((reason, target_available_bps));
            dropped += 1;
        }
        dropped
    }

    pub async fn enforce_budget(&self, reason: RelayCloseReason) -> usize {
        let budget = self.available_relay_bps();
        if budget == u64::MAX {
            return 0;
        }
        self.drop_relays_to_target(budget, reason).await
    }

    /// Reserves bandwidth for the node's own direct file sharing with another peer,
    /// dropping as many active relay connections as needed with `PreemptedForLocalShare`.
    pub async fn reserve_for_local_share(&self, needed_bps: u64) -> usize {
        let reserve = if needed_bps == 0 {
            self.max_bandwidth_bps().unwrap_or(DEFAULT_LOCAL_SHARE_BPS)
        } else {
            needed_bps
        };
        self.direct_reserved_bps.fetch_add(reserve, Ordering::SeqCst);
        self.enforce_budget(RelayCloseReason::PreemptedForLocalShare)
            .await
    }

    pub fn release_local_share(&self, reserved_bps: u64) {
        let reserve = if reserved_bps == 0 {
            self.max_bandwidth_bps().unwrap_or(DEFAULT_LOCAL_SHARE_BPS)
        } else {
            reserved_bps
        };
        let _ = self.direct_reserved_bps.try_update(
            Ordering::SeqCst,
            Ordering::SeqCst,
            |cur| Some(cur.saturating_sub(reserve)),
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PathSpec {
    pub hops: Vec<SocketAddrV4>,
}

impl PathSpec {
    pub fn direct(seeder: SocketAddrV4) -> Self {
        Self { hops: vec![seeder] }
    }

    pub fn indirect(hops: Vec<SocketAddrV4>) -> Self {
        Self { hops }
    }

    pub fn is_direct(&self) -> bool {
        self.hops.len() == 1
    }

    pub fn seeder(&self) -> Option<SocketAddrV4> {
        self.hops.last().copied()
    }

    pub fn bridges(&self) -> &[SocketAddrV4] {
        if self.hops.len() <= 1 {
            &[]
        } else {
            &self.hops[..self.hops.len() - 1]
        }
    }
}

impl fmt::Display for PathSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, hop) in self.hops.iter().enumerate() {
            if i > 0 {
                f.write_str(" -> ")?;
            }
            write!(f, "{hop}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PathMeasurement {
    pub path: PathSpec,
    pub bandwidth_bps: f64,
    pub probe_duration: Duration,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[async_std::test]
    async fn relay_frame_roundtrip_data_and_ctrl_close() {
        let data = RelayFrame::Data(b"hello relay".to_vec());
        let bytes = data.encode();
        let mut slice = bytes.as_slice();
        assert_eq!(RelayFrame::read_from(&mut slice).await.unwrap(), data);

        let close = RelayFrame::CtrlClose {
            reason: RelayCloseReason::LackOfBandwidth,
            available_bps: 42_000,
        };
        let cbytes = close.encode();
        let mut cslice = cbytes.as_slice();
        assert_eq!(RelayFrame::read_from(&mut cslice).await.unwrap(), close);
    }

    #[async_std::test]
    async fn relay_manager_drops_partial_or_all_connections_by_bandwidth() {
        let mgr = RelayManager::new(Some(300_000), 100_000);

        let (id1, rx1) = mgr.try_register_circuit(100_000).await.unwrap();
        let (id2, rx2) = mgr.try_register_circuit(100_000).await.unwrap();
        let (id3, rx3) = mgr.try_register_circuit(100_000).await.unwrap();
        assert_eq!(mgr.active_relay_count().await, 3);

        // 4th relay exceeds 300_000 budget
        assert_eq!(
            mgr.try_register_circuit(100_000).await.unwrap_err(),
            RelayCloseReason::LackOfBandwidth
        );

        // Reduce bandwidth to 200_000 -> drops 1 circuit, keeps 2
        let dropped = mgr.set_max_bandwidth(Some(200_000)).await;
        assert_eq!(dropped, 1);
        assert_eq!(mgr.active_relay_count().await, 2);
        assert_eq!(
            rx3.try_recv().unwrap(),
            (RelayCloseReason::LackOfBandwidth, 200_000)
        );
        assert!(rx1.try_recv().is_err());
        assert!(rx2.try_recv().is_err());

        // Local file share reserves 150_000 -> available_for_relays = 50_000 -> drops remaining 2
        let preempted = mgr.reserve_for_local_share(150_000).await;
        assert_eq!(preempted, 2);
        assert_eq!(mgr.active_relay_count().await, 0);
        assert_eq!(
            rx2.try_recv().unwrap(),
            (RelayCloseReason::PreemptedForLocalShare, 50_000)
        );
        assert_eq!(
            rx1.try_recv().unwrap(),
            (RelayCloseReason::PreemptedForLocalShare, 50_000)
        );

        mgr.release_local_share(150_000);
        mgr.remove_circuit(id1).await;
        mgr.remove_circuit(id2).await;
        mgr.remove_circuit(id3).await;
        assert_eq!(mgr.available_relay_bps(), 200_000);
    }
}
