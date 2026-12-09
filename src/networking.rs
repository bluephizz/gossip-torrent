use crate::{
    files::{
        self, BIT_OFFSET_LENGTH, BLOCK_SIZE, BYTE_OFFSET_LENGTH, BitwiseProgress, FBM_DATA_LENGTH,
        FILE_HASH_LENGTH, FileBlocksMetadata, FileHash, FileRegistry,
    },
    gossip::{
        AddrBook, GossipDigest, GossipMergeStats, GossipState, PEER_RECORD_LENGTH, decode_socket_v4,
        encode_socket_v4, generate_addr_book, is_valid_peer,
    },
    relay::{
        BandwidthLimiter, DEFAULT_LOCAL_SHARE_BPS, DEFAULT_RELAY_CIRCUIT_BPS, PathMeasurement,
        PathSpec, RelayCloseReason, RelayClosedError, RelayFrame, RelayManager,
        extract_relay_close,
    },
};
use async_std::{
    channel, future,
    io::{ReadExt, WriteExt},
    net::{TcpListener, TcpStream},
    sync::{Mutex, RwLock},
    task::{self, JoinHandle},
};
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::{Error, ErrorKind},
    net::{Ipv4Addr, Shutdown, SocketAddr, SocketAddrV4},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub const DEFAULT_PORT: u16 = 8899;

// Block payload framing
pub const HEADER_STRING: &str = "GTOR BLOCK START";
pub const BLOCK_ERR_STRING: &str = "GTOR BLOCK ERR\0\0";
pub const BLOCK_HEADER_LENGTH: usize = HEADER_STRING.len(); // 16
pub const WRAPPED_BLOCK_SIZE: usize = BLOCK_HEADER_LENGTH + BLOCK_SIZE;

// File blocks metadata framing
pub const FBM_HEADER_STRING: &str = "GTOR FILE META"; // 14
pub const FBM_HEADER_LENGTH: usize = FBM_HEADER_STRING.len();
pub const FBM_MSG_LENGTH: usize = FBM_HEADER_LENGTH + FBM_DATA_LENGTH;

// Block request framing
pub const BLOCK_REQ_HEADER_STRING: &str = "GTOR BLOCK REQ"; // 14
pub const BLOCK_REQ_HEADER_LENGTH: usize = BLOCK_REQ_HEADER_STRING.len();
pub const BLOCK_REQ_OFFSET_LENGTH: usize = BYTE_OFFSET_LENGTH + BIT_OFFSET_LENGTH;
pub const BLOCK_REQ_MSG_LENGTH: usize = BLOCK_REQ_HEADER_LENGTH + BLOCK_REQ_OFFSET_LENGTH;

// File hash query framing
pub const FHM_HEADER_STRING: &str = "GTOR FILE HASH"; // 14
pub const FHM_HEADER_LENGTH: usize = FHM_HEADER_STRING.len();
pub const FHM_FLAG_LENGTH: usize = 4;
pub const FHM_REPLY_NONE_LENGTH: usize = FHM_HEADER_LENGTH + FHM_FLAG_LENGTH;
pub const FHM_REPLY_EXST_LENGTH: usize = FHM_REPLY_NONE_LENGTH + FBM_DATA_LENGTH;
pub const FHM_RQST_LENGTH: usize = FHM_HEADER_LENGTH + FHM_FLAG_LENGTH + FILE_HASH_LENGTH;
pub const FHM_RQST_STRING: &str = "RQST";
pub const FHM_EXST_STRING: &str = "EXST";
pub const FHM_NONE_STRING: &str = "NONE";

// Gossip sync framing
pub const GOSSIP_SYNC_HEADER_STRING: &str = "GTOR GOSSIP SYNC"; // 16
pub const GOSSIP_RESP_HEADER_STRING: &str = "GTOR GOSSIP RESP"; // 16
pub const GOSSIP_HEADER_LENGTH: usize = GOSSIP_SYNC_HEADER_STRING.len();

// Bandwidth probe framing
pub const PROBE_REQ_HEADER_STRING: &str = "GTOR PROBE REQ"; // 14
pub const PROBE_RESP_HEADER_STRING: &str = "GTOR PROBE RESP\0"; // 16
pub const PROBE_HEADER_LENGTH: usize = PROBE_RESP_HEADER_STRING.len();
pub const DEFAULT_PROBE_BYTES: usize = 32 * 1024;
pub const MAX_PROBE_BYTES: usize = 1024 * 1024;

// Frame-relay virtual circuit framing
pub const RELAY_OPN_HEADER_STRING: &str = "GTOR RELAY OPN"; // 14
pub const RELAY_OK_HEADER_STRING: &str = "GTOR RELAY OK\0\0\0"; // 16
pub const RELAY_ERR_HEADER_STRING: &str = "GTOR RELAY ERR\0\0"; // 16
pub const RELAY_REPLY_HEADER_LENGTH: usize = RELAY_OK_HEADER_STRING.len();
pub const MAX_RELAY_HOPS: usize = 8;

const CMD_PREFIX_LEN: usize = 14;
const MAX_GOSSIP_PAYLOAD: usize = 8 * 1024 * 1024;
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_GOSSIP_INTERVAL: Duration = Duration::from_millis(500);
const DEFAULT_GOSSIP_FANOUT: usize = 3;

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub listen_addr: SocketAddrV4,
    pub advertise_addr: Option<SocketAddrV4>,
    pub data_dir: Option<PathBuf>,
    pub bootstrap_peers: Vec<SocketAddrV4>,
    pub seed_files: Vec<PathBuf>,
    pub max_bandwidth_bps: Option<u64>,
    pub default_relay_circuit_bps: u64,
    pub local_share_reserve_bps: Option<u64>,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            listen_addr: SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, DEFAULT_PORT),
            advertise_addr: None,
            data_dir: None,
            bootstrap_peers: Vec::new(),
            seed_files: Vec::new(),
            max_bandwidth_bps: None,
            default_relay_circuit_bps: DEFAULT_RELAY_CIRCUIT_BPS,
            local_share_reserve_bps: None,
        }
    }
}

pub struct NodeState {
    pub registry: RwLock<FileRegistry>,
    pub gossip: RwLock<GossipState>,
    pub data_dir: Option<PathBuf>,
    pub relays: RelayManager,
    pub local_share_reserve_bps: Option<u64>,
    pub relay_close_events: Mutex<Vec<RelayClosedError>>,
}

impl NodeState {
    pub async fn persist(&self) -> Result<(), Error> {
        let Some(dir) = &self.data_dir else {
            return Ok(());
        };
        fs::create_dir_all(dir)?;
        {
            let reg = self.registry.read().await;
            reg.save(&dir.join("registry.dat"))?;
        }
        {
            let gossip = self.gossip.read().await;
            gossip.addr_book.write_to_disk(&dir.join("peers.dat"))?;
        }
        Ok(())
    }

    pub async fn register_seed_file(
        &self,
        path: &Path,
    ) -> Result<(FileHash, FileBlocksMetadata), Error> {
        let (hash, meta) = {
            let mut reg = self.registry.write().await;
            reg.register_file(path)?
        };
        {
            let reg = self.registry.read().await;
            let mut gossip = self.gossip.write().await;
            gossip.record_local_files(&reg);
        }
        self.persist().await?;
        Ok((hash, meta))
    }

    pub async fn record_relay_close(&self, err: RelayClosedError) {
        self.relay_close_events.lock().await.push(err);
    }

    pub async fn relay_close_events_snapshot(&self) -> Vec<RelayClosedError> {
        self.relay_close_events.lock().await.clone()
    }
}

pub struct GtorNode {
    listener: TcpListener,
    pub local_addr: SocketAddrV4,
    pub state: Arc<NodeState>,
    shutdown: Arc<AtomicBool>,
}

pub struct NodeHandle {
    pub local_addr: SocketAddrV4,
    pub state: Arc<NodeState>,
    shutdown: Arc<AtomicBool>,
    accept_task: JoinHandle<()>,
    gossip_task: JoinHandle<()>,
}

impl NodeHandle {
    pub async fn stop(self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(SocketAddr::V4(self.local_addr)).await;
        self.accept_task.cancel().await;
        self.gossip_task.cancel().await;
    }
}

impl GtorNode {
    pub async fn bind(
        listen_addr: SocketAddrV4,
        advertise_addr: Option<SocketAddrV4>,
        data_dir: Option<PathBuf>,
        bootstrap_peers: Vec<SocketAddrV4>,
        seed_files: Vec<PathBuf>,
    ) -> Result<Self, Error> {
        Self::bind_with_config(NodeConfig {
            listen_addr,
            advertise_addr,
            data_dir,
            bootstrap_peers,
            seed_files,
            ..Default::default()
        })
        .await
    }

    pub async fn bind_with_config(config: NodeConfig) -> Result<Self, Error> {
        let listener = TcpListener::bind(SocketAddr::V4(config.listen_addr)).await?;
        let bound_v4 = match listener.local_addr()? {
            SocketAddr::V4(v4) => v4,
            SocketAddr::V6(_) => {
                return Err(Error::new(
                    ErrorKind::AddrNotAvailable,
                    "IPv6 listener unsupported",
                ));
            }
        };

        let effective_self = config.advertise_addr.unwrap_or_else(|| {
            if bound_v4.ip().is_unspecified() {
                SocketAddrV4::new(Ipv4Addr::LOCALHOST, bound_v4.port())
            } else {
                bound_v4
            }
        });

        let (mut registry, mut addr_book) = if let Some(dir) = &config.data_dir {
            fs::create_dir_all(dir)?;
            let reg = FileRegistry::load(&dir.join("registry.dat"))?;
            let book = generate_addr_book(&dir.join("peers.dat"))?;
            (reg, book)
        } else {
            (FileRegistry::new(), AddrBook::new())
        };

        for seed_path in &config.seed_files {
            registry.register_file(seed_path)?;
        }
        for peer in config.bootstrap_peers {
            if peer != effective_self {
                addr_book.add_addr(peer);
            }
        }

        let mut gossip = GossipState::new(Some(effective_self), addr_book);
        gossip.record_local_files(&registry);

        let state = Arc::new(NodeState {
            registry: RwLock::new(registry),
            gossip: RwLock::new(gossip),
            data_dir: config.data_dir,
            relays: RelayManager::new(
                config.max_bandwidth_bps,
                config.default_relay_circuit_bps,
            ),
            local_share_reserve_bps: config.local_share_reserve_bps,
            relay_close_events: Mutex::new(Vec::new()),
        });
        state.persist().await?;

        Ok(Self {
            listener,
            local_addr: effective_self,
            state,
            shutdown: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn spawn(self) -> NodeHandle {
        self.spawn_with_gossip_interval(DEFAULT_GOSSIP_INTERVAL)
    }

    pub fn spawn_with_gossip_interval(self, gossip_interval: Duration) -> NodeHandle {
        let local_addr = self.local_addr;
        let state = self.state.clone();
        let shutdown = self.shutdown.clone();

        let accept_state = state.clone();
        let accept_shutdown = shutdown.clone();
        let listener = self.listener;
        let accept_task = task::spawn(async move {
            while !accept_shutdown.load(Ordering::SeqCst) {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        if accept_shutdown.load(Ordering::SeqCst) {
                            break;
                        }
                        let conn_state = accept_state.clone();
                        task::spawn(async move {
                            let _ = handle_connection(conn_state, stream).await;
                        });
                    }
                    Err(err) => {
                        if !accept_shutdown.load(Ordering::SeqCst) {
                            eprintln!("Accept error: {err}");
                            task::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        });

        let gossip_state = state.clone();
        let gossip_shutdown = shutdown.clone();
        let gossip_task = task::spawn(async move {
            let mut round: u64 = 1;
            while !gossip_shutdown.load(Ordering::SeqCst) {
                let _ = run_gossip_round(&gossip_state, DEFAULT_GOSSIP_FANOUT, round).await;
                round = round.wrapping_add(1);
                task::sleep(gossip_interval).await;
            }
        });

        NodeHandle {
            local_addr,
            state,
            shutdown,
            accept_task,
            gossip_task,
        }
    }
}

pub enum GtorStream {
    Direct {
        stream: TcpStream,
        limiter: Option<Arc<BandwidthLimiter>>,
    },
    Relayed {
        stream: TcpStream,
        read_buf: Vec<u8>,
        read_pos: usize,
        limiter: Option<Arc<BandwidthLimiter>>,
    },
}

impl GtorStream {
    pub fn direct(stream: TcpStream, limiter: Option<Arc<BandwidthLimiter>>) -> Self {
        Self::Direct { stream, limiter }
    }

    pub fn relayed(stream: TcpStream, limiter: Option<Arc<BandwidthLimiter>>) -> Self {
        Self::Relayed {
            stream,
            read_buf: Vec::new(),
            read_pos: 0,
            limiter,
        }
    }

    pub fn shutdown(&self) {
        match self {
            Self::Direct { stream, .. } | Self::Relayed { stream, .. } => {
                let _ = stream.shutdown(Shutdown::Both);
            }
        }
    }

    pub async fn read_exact(&mut self, out: &mut [u8]) -> Result<(), Error> {
        match self {
            Self::Direct { stream, limiter } => {
                stream.read_exact(out).await?;
                if let Some(lim) = limiter {
                    lim.pace(out.len()).await;
                }
                Ok(())
            }
            Self::Relayed {
                stream,
                read_buf,
                read_pos,
                limiter,
            } => {
                let mut filled = 0usize;
                while filled < out.len() {
                    if *read_pos < read_buf.len() {
                        let avail = read_buf.len() - *read_pos;
                        let take = avail.min(out.len() - filled);
                        out[filled..filled + take]
                            .copy_from_slice(&read_buf[*read_pos..*read_pos + take]);
                        *read_pos += take;
                        filled += take;
                        continue;
                    }

                    match RelayFrame::read_from(stream).await? {
                        RelayFrame::Data(payload) => {
                            if payload.is_empty() {
                                continue;
                            }
                            if let Some(lim) = limiter {
                                lim.pace(payload.len()).await;
                            }
                            *read_buf = payload;
                            *read_pos = 0;
                        }
                        RelayFrame::CtrlClose {
                            reason,
                            available_bps,
                        } => {
                            return Err(Error::new(
                                ErrorKind::ConnectionAborted,
                                RelayClosedError {
                                    reason,
                                    available_bps,
                                },
                            ));
                        }
                    }
                }
                Ok(())
            }
        }
    }

    pub async fn write_all(&mut self, data: &[u8]) -> Result<(), Error> {
        match self {
            Self::Direct { stream, limiter } => {
                if let Some(lim) = limiter {
                    lim.pace(data.len()).await;
                }
                stream.write_all(data).await
            }
            Self::Relayed {
                stream, limiter, ..
            } => {
                for chunk in data.chunks(64 * 1024) {
                    if let Some(lim) = limiter {
                        lim.pace(chunk.len()).await;
                    }
                    RelayFrame::write_to(stream, &RelayFrame::Data(chunk.to_vec())).await?;
                }
                Ok(())
            }
        }
    }

    pub async fn flush(&mut self) -> Result<(), Error> {
        match self {
            Self::Direct { stream, .. } | Self::Relayed { stream, .. } => stream.flush().await,
        }
    }
}

pub async fn run_gossip_round(
    state: &Arc<NodeState>,
    fanout: usize,
    round: u64,
) -> Result<GossipMergeStats, Error> {
    let (targets, self_addr, my_digest) = {
        let g = state.gossip.read().await;
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let targets = g.pick_gossip_targets(fanout, nanos ^ round);
        (targets, g.self_addr, g.build_digest())
    };

    let mut total = GossipMergeStats::default();
    for target in targets {
        if let Ok(reply_digest) = gossip_with_peer(target, self_addr, &my_digest).await {
            let stats = {
                let mut g = state.gossip.write().await;
                g.merge_digest(Some(target), reply_digest)
            };
            total.new_peers += stats.new_peers;
            total.new_seeders += stats.new_seeders;
        }
    }

    if total.new_peers > 0 {
        let _ = state.persist().await;
    }

    Ok(total)
}

async fn handle_connection(state: Arc<NodeState>, mut stream: TcpStream) -> Result<(), Error> {
    let _ = stream.set_nodelay(true);

    let mut prefix = [0u8; CMD_PREFIX_LEN];
    match stream.read_exact(&mut prefix).await {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::UnexpectedEof => return Ok(()),
        Err(err) => return Err(err),
    }

    if &prefix == RELAY_OPN_HEADER_STRING.as_bytes() {
        return handle_relay_open(state, stream).await;
    }

    let mut wrapped = GtorStream::direct(stream, None);
    let res = handle_gtor_session(state.clone(), &mut wrapped, Some(prefix)).await;
    if let Err(ref err) = res
        && let Some(close_err) = extract_relay_close(err)
    {
        state.record_relay_close(close_err).await;
    }
    res
}

async fn send_relay_err(stream: &mut TcpStream, reason: RelayCloseReason) -> Result<(), Error> {
    let mut reply = [0u8; RELAY_REPLY_HEADER_LENGTH + 1];
    reply[..RELAY_REPLY_HEADER_LENGTH].copy_from_slice(RELAY_ERR_HEADER_STRING.as_bytes());
    reply[RELAY_REPLY_HEADER_LENGTH] = reason as u8;
    stream.write_all(&reply).await?;
    stream.flush().await
}

async fn handle_relay_open(state: Arc<NodeState>, mut upstream: TcpStream) -> Result<(), Error> {
    let mut hop_count_buf = [0u8; 1];
    upstream.read_exact(&mut hop_count_buf).await?;
    let hop_count = hop_count_buf[0] as usize;
    if hop_count > MAX_RELAY_HOPS {
        send_relay_err(&mut upstream, RelayCloseReason::InvalidRoute).await?;
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "relay hop count exceeds maximum",
        ));
    }

    let mut hops = Vec::with_capacity(hop_count);
    for _ in 0..hop_count {
        let mut hop_buf = [0u8; PEER_RECORD_LENGTH];
        upstream.read_exact(&mut hop_buf).await?;
        let hop = decode_socket_v4(&hop_buf)?;
        if !is_valid_peer(hop) {
            send_relay_err(&mut upstream, RelayCloseReason::InvalidRoute).await?;
            return Err(Error::new(ErrorKind::InvalidInput, "invalid relay hop"));
        }
        hops.push(hop);
    }

    let mut bps_buf = [0u8; 8];
    upstream.read_exact(&mut bps_buf).await?;
    let requested_bps = u64::from_be_bytes(bps_buf);

    // Terminal seeder: hop_count == 0
    if hops.is_empty() {
        upstream
            .write_all(RELAY_OK_HEADER_STRING.as_bytes())
            .await?;
        upstream.flush().await?;

        let mut relayed_stream = GtorStream::relayed(upstream, None);
        let res = handle_gtor_session(state.clone(), &mut relayed_stream, None).await;
        if let Err(ref err) = res
            && let Some(close_err) = extract_relay_close(err)
        {
            state.record_relay_close(close_err).await;
        }
        return res;
    }

    // Bridge node: verify available bandwidth & register virtual circuit
    let (circuit_id, close_rx) = match state.relays.try_register_circuit(requested_bps).await {
        Ok(reg) => reg,
        Err(reason) => {
            send_relay_err(&mut upstream, reason).await?;
            return Ok(());
        }
    };

    let next_hop = hops[0];
    let remaining_hops = &hops[1..];

    let downstream_res = future::timeout(
        DEFAULT_IO_TIMEOUT,
        open_relay_hop_raw(next_hop, remaining_hops, requested_bps),
    )
    .await;

    let downstream = match downstream_res {
        Ok(Ok(s)) => s,
        Ok(Err(err)) => {
            state.relays.remove_circuit(circuit_id).await;
            let reason = extract_relay_close(&err)
                .map(|c| c.reason)
                .unwrap_or(RelayCloseReason::Unreachable);
            let _ = send_relay_err(&mut upstream, reason).await;
            return Ok(());
        }
        Err(_) => {
            state.relays.remove_circuit(circuit_id).await;
            let _ = send_relay_err(&mut upstream, RelayCloseReason::Unreachable).await;
            return Ok(());
        }
    };

    upstream
        .write_all(RELAY_OK_HEADER_STRING.as_bytes())
        .await?;
    upstream.flush().await?;

    run_bridge_relay(state, circuit_id, close_rx, upstream, downstream).await
}

async fn open_relay_hop_raw(
    next_hop: SocketAddrV4,
    remaining_hops: &[SocketAddrV4],
    requested_bps: u64,
) -> Result<TcpStream, Error> {
    let mut stream = TcpStream::connect(SocketAddr::V4(next_hop)).await?;
    let _ = stream.set_nodelay(true);

    let mut req =
        Vec::with_capacity(CMD_PREFIX_LEN + 1 + remaining_hops.len() * PEER_RECORD_LENGTH + 8);
    req.extend_from_slice(RELAY_OPN_HEADER_STRING.as_bytes());
    req.push(remaining_hops.len() as u8);
    for &hop in remaining_hops {
        req.extend_from_slice(&encode_socket_v4(hop));
    }
    req.extend_from_slice(&requested_bps.to_be_bytes());
    stream.write_all(&req).await?;
    stream.flush().await?;

    let mut reply_hdr = [0u8; RELAY_REPLY_HEADER_LENGTH];
    stream.read_exact(&mut reply_hdr).await?;
    if &reply_hdr == RELAY_OK_HEADER_STRING.as_bytes() {
        return Ok(stream);
    }
    if &reply_hdr == RELAY_ERR_HEADER_STRING.as_bytes() {
        let mut reason_buf = [0u8; 1];
        stream.read_exact(&mut reason_buf).await?;
        let reason = RelayCloseReason::from_u8(reason_buf[0])?;
        return Err(Error::new(
            ErrorKind::ConnectionRefused,
            RelayClosedError {
                reason,
                available_bps: 0,
            },
        ));
    }
    Err(Error::new(
        ErrorKind::InvalidData,
        "invalid GTOR RELAY reply header",
    ))
}

async fn run_bridge_relay(
    state: Arc<NodeState>,
    circuit_id: u64,
    close_rx: channel::Receiver<(RelayCloseReason, u64)>,
    upstream: TcpStream,
    downstream: TcpStream,
) -> Result<(), Error> {
    #[derive(Clone, Copy)]
    enum BridgeStop {
        Preempted(RelayCloseReason, u64),
        Disconnected,
    }

    let up_writer = Arc::new(Mutex::new(upstream.clone()));
    let down_writer = Arc::new(Mutex::new(downstream.clone()));
    let (stop_tx, stop_rx) = channel::bounded::<BridgeStop>(3);

    let up_reader = upstream.clone();
    let down_w_task = down_writer.clone();
    let limiter_up = state.relays.limiter.clone();
    let stop_up = stop_tx.clone();
    let t_up = task::spawn(async move {
        let mut r = up_reader;
        loop {
            match RelayFrame::read_from(&mut r).await {
                Ok(RelayFrame::Data(payload)) => {
                    limiter_up.pace(payload.len()).await;
                    let mut w = down_w_task.lock().await;
                    if RelayFrame::write_to(&mut *w, &RelayFrame::Data(payload))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(ctrl @ RelayFrame::CtrlClose { .. }) => {
                    let mut w = down_w_task.lock().await;
                    let _ = RelayFrame::write_to(&mut *w, &ctrl).await;
                    break;
                }
                Err(_) => break,
            }
        }
        let _ = stop_up.try_send(BridgeStop::Disconnected);
    });

    let down_reader = downstream.clone();
    let up_w_task = up_writer.clone();
    let limiter_down = state.relays.limiter.clone();
    let stop_down = stop_tx.clone();
    let t_down = task::spawn(async move {
        let mut r = down_reader;
        loop {
            match RelayFrame::read_from(&mut r).await {
                Ok(RelayFrame::Data(payload)) => {
                    limiter_down.pace(payload.len()).await;
                    let mut w = up_w_task.lock().await;
                    if RelayFrame::write_to(&mut *w, &RelayFrame::Data(payload))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(ctrl @ RelayFrame::CtrlClose { .. }) => {
                    let mut w = up_w_task.lock().await;
                    let _ = RelayFrame::write_to(&mut *w, &ctrl).await;
                    break;
                }
                Err(_) => break,
            }
        }
        let _ = stop_down.try_send(BridgeStop::Disconnected);
    });

    let t_ctrl = task::spawn(async move {
        let event = match close_rx.recv().await {
            Ok((reason, available_bps)) => BridgeStop::Preempted(reason, available_bps),
            Err(_) => BridgeStop::Disconnected,
        };
        let _ = stop_tx.try_send(event);
    });

    let stop_event = stop_rx.recv().await.unwrap_or(BridgeStop::Disconnected);

    if let BridgeStop::Preempted(reason, available_bps) = stop_event {
        let ctrl = RelayFrame::CtrlClose {
            reason,
            available_bps,
        };
        let mut up_w = up_writer.lock().await;
        let mut down_w = down_writer.lock().await;
        t_up.cancel().await;
        t_down.cancel().await;
        let _ = RelayFrame::write_to(&mut *up_w, &ctrl).await;
        let _ = RelayFrame::write_to(&mut *down_w, &ctrl).await;
        drop(up_w);
        drop(down_w);
    } else {
        t_up.cancel().await;
        t_down.cancel().await;
    }

    let _ = upstream.shutdown(Shutdown::Write);
    let _ = downstream.shutdown(Shutdown::Write);
    t_ctrl.cancel().await;
    state.relays.remove_circuit(circuit_id).await;
    Ok(())
}

struct LocalShareGuard {
    state: Arc<NodeState>,
    reserved_bps: u64,
}

impl Drop for LocalShareGuard {
    fn drop(&mut self) {
        self.state.relays.release_local_share(self.reserved_bps);
    }
}

async fn handle_gtor_session(
    state: Arc<NodeState>,
    stream: &mut GtorStream,
    initial_prefix: Option<[u8; CMD_PREFIX_LEN]>,
) -> Result<(), Error> {
    let mut active_file: Option<PathBuf> = None;
    let mut share_guard: Option<LocalShareGuard> = None;
    let mut pending_prefix = initial_prefix;

    loop {
        let prefix = if let Some(p) = pending_prefix.take() {
            p
        } else {
            let mut buf = [0u8; CMD_PREFIX_LEN];
            match stream.read_exact(&mut buf).await {
                Ok(()) => buf,
                Err(err) if err.kind() == ErrorKind::UnexpectedEof => return Ok(()),
                Err(err) => return Err(err),
            }
        };

        if &prefix == FHM_HEADER_STRING.as_bytes() {
            let mut rest = [0u8; FHM_FLAG_LENGTH + FILE_HASH_LENGTH];
            stream.read_exact(&mut rest).await?;
            if &rest[..FHM_FLAG_LENGTH] != FHM_RQST_STRING.as_bytes() {
                return Err(Error::new(ErrorKind::InvalidData, "unexpected FHM flag"));
            }
            let mut hash_bytes = [0u8; FILE_HASH_LENGTH];
            hash_bytes.copy_from_slice(&rest[FHM_FLAG_LENGTH..]);
            let hash = FileHash(hash_bytes);

            let maybe_entry = {
                let reg = state.registry.read().await;
                reg.get(&hash).cloned()
            };

            if let Some(entry) = maybe_entry {
                active_file = Some(entry.path);
                let mut reply = [0u8; FHM_REPLY_EXST_LENGTH];
                reply[..FHM_HEADER_LENGTH].copy_from_slice(FHM_HEADER_STRING.as_bytes());
                reply[FHM_HEADER_LENGTH..FHM_REPLY_NONE_LENGTH]
                    .copy_from_slice(FHM_EXST_STRING.as_bytes());
                reply[FHM_REPLY_NONE_LENGTH..].copy_from_slice(&entry.meta.to_be_bytes());
                stream.write_all(&reply).await?;
            } else {
                active_file = None;
                let mut reply = [0u8; FHM_REPLY_NONE_LENGTH];
                reply[..FHM_HEADER_LENGTH].copy_from_slice(FHM_HEADER_STRING.as_bytes());
                reply[FHM_HEADER_LENGTH..].copy_from_slice(FHM_NONE_STRING.as_bytes());
                stream.write_all(&reply).await?;
            }
            stream.flush().await?;
        } else if &prefix == PROBE_REQ_HEADER_STRING.as_bytes() {
            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await?;
            let probe_len = (u32::from_be_bytes(len_buf) as usize).min(MAX_PROBE_BYTES);
            state.relays.limiter.pace(probe_len).await;
            let mut resp = vec![0xA5u8; PROBE_HEADER_LENGTH + probe_len];
            resp[..PROBE_HEADER_LENGTH].copy_from_slice(PROBE_RESP_HEADER_STRING.as_bytes());
            stream.write_all(&resp).await?;
            stream.flush().await?;
        } else if &prefix == BLOCK_REQ_HEADER_STRING.as_bytes() {
            let mut offset_buf = [0u8; BLOCK_REQ_OFFSET_LENGTH];
            stream.read_exact(&mut offset_buf).await?;
            let byte_offset =
                u64::from_be_bytes(offset_buf[..BYTE_OFFSET_LENGTH].try_into().unwrap());
            let bit_offset = offset_buf[BYTE_OFFSET_LENGTH];

            if active_file.is_some() && share_guard.is_none() {
                let reserve = state
                    .local_share_reserve_bps
                    .or_else(|| state.relays.max_bandwidth_bps())
                    .unwrap_or(DEFAULT_LOCAL_SHARE_BPS);
                state.relays.reserve_for_local_share(reserve).await;
                share_guard = Some(LocalShareGuard {
                    state: state.clone(),
                    reserved_bps: reserve,
                });
            }

            let block_res = match &active_file {
                Some(path) => files::get_file_block_by_offset(path, byte_offset, bit_offset),
                None => Err(Error::new(
                    ErrorKind::InvalidInput,
                    "block requested before selecting file hash",
                )),
            };

            match block_res {
                Ok(block) => {
                    state.relays.limiter.pace(BLOCK_SIZE).await;
                    let mut wrapped = vec![0u8; WRAPPED_BLOCK_SIZE];
                    wrapped[..BLOCK_HEADER_LENGTH].copy_from_slice(HEADER_STRING.as_bytes());
                    wrapped[BLOCK_HEADER_LENGTH..].copy_from_slice(&block);
                    stream.write_all(&wrapped).await?;
                }
                Err(_) => {
                    stream.write_all(BLOCK_ERR_STRING.as_bytes()).await?;
                }
            }
            stream.flush().await?;
        } else if &prefix == &GOSSIP_SYNC_HEADER_STRING.as_bytes()[..CMD_PREFIX_LEN] {
            let mut tail = [0u8; 2];
            stream.read_exact(&mut tail).await?;
            if &tail != &GOSSIP_SYNC_HEADER_STRING.as_bytes()[CMD_PREFIX_LEN..] {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    "invalid GOSSIP SYNC header",
                ));
            }

            let mut sender_buf = [0u8; PEER_RECORD_LENGTH];
            stream.read_exact(&mut sender_buf).await?;
            let advertised_sender = decode_socket_v4(&sender_buf)?;
            let sender_hint = if is_valid_peer(advertised_sender) {
                Some(advertised_sender)
            } else {
                None
            };

            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await?;
            let payload_len = u32::from_be_bytes(len_buf) as usize;
            if payload_len > MAX_GOSSIP_PAYLOAD {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    "gossip payload exceeds maximum",
                ));
            }
            let mut payload = vec![0u8; payload_len];
            stream.read_exact(&mut payload).await?;
            let incoming = GossipDigest::from_bytes(&payload)?;

            let (reply_digest, stats) = {
                let mut g = state.gossip.write().await;
                let stats = g.merge_digest(sender_hint, incoming);
                (g.build_digest(), stats)
            };
            if stats.new_peers > 0 {
                let _ = state.persist().await;
            }

            let reply_bytes = reply_digest.to_bytes();
            let mut out = Vec::with_capacity(GOSSIP_HEADER_LENGTH + 4 + reply_bytes.len());
            out.extend_from_slice(GOSSIP_RESP_HEADER_STRING.as_bytes());
            out.extend_from_slice(&(reply_bytes.len() as u32).to_be_bytes());
            out.extend_from_slice(&reply_bytes);
            stream.write_all(&out).await?;
            stream.flush().await?;
        } else {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "unknown GTOR message header",
            ));
        }
    }
}

pub async fn gossip_with_peer(
    peer: SocketAddrV4,
    self_addr: Option<SocketAddrV4>,
    digest: &GossipDigest,
) -> Result<GossipDigest, Error> {
    let mut stream = future::timeout(
        DEFAULT_IO_TIMEOUT,
        TcpStream::connect(SocketAddr::V4(peer)),
    )
    .await
    .map_err(|_| Error::new(ErrorKind::TimedOut, "connect timeout during gossip"))??;
    let _ = stream.set_nodelay(true);

    let sender_record = encode_socket_v4(
        self_addr.unwrap_or_else(|| SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
    );
    let payload = digest.to_bytes();

    let mut req = Vec::with_capacity(GOSSIP_HEADER_LENGTH + PEER_RECORD_LENGTH + 4 + payload.len());
    req.extend_from_slice(GOSSIP_SYNC_HEADER_STRING.as_bytes());
    req.extend_from_slice(&sender_record);
    req.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    req.extend_from_slice(&payload);

    future::timeout(DEFAULT_IO_TIMEOUT, async {
        stream.write_all(&req).await?;
        stream.flush().await?;

        let mut resp_hdr = [0u8; GOSSIP_HEADER_LENGTH];
        stream.read_exact(&mut resp_hdr).await?;
        if &resp_hdr != GOSSIP_RESP_HEADER_STRING.as_bytes() {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "invalid GOSSIP RESP header",
            ));
        }

        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await?;
        let resp_len = u32::from_be_bytes(len_buf) as usize;
        if resp_len > MAX_GOSSIP_PAYLOAD {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "gossip response exceeds maximum",
            ));
        }
        let mut resp_payload = vec![0u8; resp_len];
        stream.read_exact(&mut resp_payload).await?;
        GossipDigest::from_bytes(&resp_payload)
    })
    .await
    .map_err(|_| Error::new(ErrorKind::TimedOut, "gossip IO timeout"))?
}

async fn connect_path(
    path: &PathSpec,
    requested_bps: u64,
    link_limiters: &HashMap<SocketAddrV4, Arc<BandwidthLimiter>>,
) -> Result<GtorStream, Error> {
    if path.hops.is_empty() {
        return Err(Error::new(ErrorKind::InvalidInput, "empty path"));
    }
    let first_hop = path.hops[0];
    let limiter = link_limiters.get(&first_hop).cloned();

    if path.is_direct() {
        let stream = future::timeout(
            DEFAULT_IO_TIMEOUT,
            TcpStream::connect(SocketAddr::V4(first_hop)),
        )
        .await
        .map_err(|_| Error::new(ErrorKind::TimedOut, "connect timeout"))??;
        let _ = stream.set_nodelay(true);
        return Ok(GtorStream::direct(stream, limiter));
    }

    let remaining = &path.hops[1..];
    let stream = future::timeout(
        DEFAULT_IO_TIMEOUT,
        open_relay_hop_raw(first_hop, remaining, requested_bps),
    )
    .await
    .map_err(|_| Error::new(ErrorKind::TimedOut, "relay open timeout"))??;
    Ok(GtorStream::relayed(stream, limiter))
}

async fn open_file_session_on_path(
    path: &PathSpec,
    hash: FileHash,
    requested_bps: u64,
    link_limiters: &HashMap<SocketAddrV4, Arc<BandwidthLimiter>>,
) -> Result<Option<(GtorStream, FileBlocksMetadata)>, Error> {
    let mut stream = connect_path(path, requested_bps, link_limiters).await?;

    let mut req = [0u8; FHM_RQST_LENGTH];
    req[..FHM_HEADER_LENGTH].copy_from_slice(FHM_HEADER_STRING.as_bytes());
    req[FHM_HEADER_LENGTH..FHM_REPLY_NONE_LENGTH].copy_from_slice(FHM_RQST_STRING.as_bytes());
    req[FHM_REPLY_NONE_LENGTH..].copy_from_slice(&hash.0);

    future::timeout(DEFAULT_IO_TIMEOUT, async {
        stream.write_all(&req).await?;
        stream.flush().await?;

        let mut reply_prefix = [0u8; FHM_REPLY_NONE_LENGTH];
        stream.read_exact(&mut reply_prefix).await?;
        if &reply_prefix[..FHM_HEADER_LENGTH] != FHM_HEADER_STRING.as_bytes() {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "invalid FHM reply header",
            ));
        }
        let flag = &reply_prefix[FHM_HEADER_LENGTH..];
        if flag == FHM_NONE_STRING.as_bytes() {
            return Ok(None);
        }
        if flag != FHM_EXST_STRING.as_bytes() {
            return Err(Error::new(ErrorKind::InvalidData, "unknown FHM reply flag"));
        }
        let mut meta_buf = [0u8; FBM_DATA_LENGTH];
        stream.read_exact(&mut meta_buf).await?;
        let meta = FileBlocksMetadata::from_be_bytes(&meta_buf)?;
        Ok(Some((stream, meta)))
    })
    .await
    .map_err(|_| Error::new(ErrorKind::TimedOut, "file hash query timeout"))?
}

async fn probe_session_bandwidth(
    stream: &mut GtorStream,
    probe_bytes: usize,
) -> Result<(f64, Duration), Error> {
    let probe_len = probe_bytes.clamp(1024, MAX_PROBE_BYTES);
    let mut req = [0u8; CMD_PREFIX_LEN + 4];
    req[..CMD_PREFIX_LEN].copy_from_slice(PROBE_REQ_HEADER_STRING.as_bytes());
    req[CMD_PREFIX_LEN..].copy_from_slice(&(probe_len as u32).to_be_bytes());

    let start = Instant::now();
    future::timeout(DEFAULT_IO_TIMEOUT, async {
        stream.write_all(&req).await?;
        stream.flush().await?;

        let mut hdr = [0u8; PROBE_HEADER_LENGTH];
        stream.read_exact(&mut hdr).await?;
        if &hdr != PROBE_RESP_HEADER_STRING.as_bytes() {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "invalid PROBE RESP header",
            ));
        }
        let mut payload = vec![0u8; probe_len];
        stream.read_exact(&mut payload).await?;
        Ok(())
    })
    .await
    .map_err(|_| Error::new(ErrorKind::TimedOut, "probe timeout"))??;

    let elapsed = start.elapsed().max(Duration::from_nanos(1));
    let bps = probe_len as f64 / elapsed.as_secs_f64();
    Ok((bps, elapsed))
}

async fn request_block(
    stream: &mut GtorStream,
    byte_offset: u64,
    bit_offset: u8,
) -> Result<Vec<u8>, Error> {
    let mut req = [0u8; BLOCK_REQ_MSG_LENGTH];
    req[..BLOCK_REQ_HEADER_LENGTH].copy_from_slice(BLOCK_REQ_HEADER_STRING.as_bytes());
    req[BLOCK_REQ_HEADER_LENGTH..BLOCK_REQ_HEADER_LENGTH + BYTE_OFFSET_LENGTH]
        .copy_from_slice(&byte_offset.to_be_bytes());
    req[BLOCK_REQ_HEADER_LENGTH + BYTE_OFFSET_LENGTH] = bit_offset;

    future::timeout(DEFAULT_IO_TIMEOUT, async {
        stream.write_all(&req).await?;
        stream.flush().await?;

        let mut hdr = [0u8; BLOCK_HEADER_LENGTH];
        stream.read_exact(&mut hdr).await?;
        if &hdr == BLOCK_ERR_STRING.as_bytes() {
            return Err(Error::new(
                ErrorKind::NotFound,
                "peer returned block error",
            ));
        }
        if &hdr != HEADER_STRING.as_bytes() {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "invalid block start header",
            ));
        }
        let mut block = vec![0u8; BLOCK_SIZE];
        stream.read_exact(&mut block).await?;
        Ok(block)
    })
    .await
    .map_err(|_| Error::new(ErrorKind::TimedOut, "block transfer timeout"))?
}

pub async fn query_file_metadata(
    peer: SocketAddrV4,
    hash: FileHash,
) -> Result<Option<FileBlocksMetadata>, Error> {
    let empty_limiters = HashMap::new();
    Ok(
        open_file_session_on_path(&PathSpec::direct(peer), hash, 0, &empty_limiters)
            .await?
            .map(|(_, meta)| meta),
    )
}

#[derive(Debug, Clone)]
pub struct DownloadOptions {
    pub timeout: Duration,
    pub allow_direct: bool,
    pub max_indirect_paths: usize,
    pub probe_bytes: usize,
    pub requested_relay_bps: u64,
    pub link_limiters: HashMap<SocketAddrV4, Arc<BandwidthLimiter>>,
}

impl Default for DownloadOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            allow_direct: true,
            max_indirect_paths: 3,
            probe_bytes: DEFAULT_PROBE_BYTES,
            requested_relay_bps: 0,
            link_limiters: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DownloadOutcome {
    pub meta: FileBlocksMetadata,
    pub selected_paths: Vec<PathMeasurement>,
    pub relay_closes: Vec<(PathSpec, RelayClosedError)>,
}

fn build_candidate_paths(
    gossip: &GossipState,
    hash: &FileHash,
    allow_direct: bool,
    max_indirect_paths: usize,
    cooldown_bridges: &HashMap<SocketAddrV4, Instant>,
) -> Vec<PathSpec> {
    let mut seeders = gossip.seeders_for_hash(hash);
    if seeders.is_empty() {
        for &peer in &gossip.addr_book.addr_set {
            if !seeders.contains(&peer) {
                seeders.push(peer);
            }
        }
    }

    let now = Instant::now();
    let mut bridges: Vec<SocketAddrV4> = gossip
        .addr_book
        .addr_set
        .iter()
        .copied()
        .filter(|b| !seeders.contains(b))
        .collect();
    bridges.sort();
    // Sort active (non-cooling-down) bridges before bridges that recently dropped us
    bridges.sort_by_key(|b| cooldown_bridges.get(b).is_some_and(|until| *until > now));

    let mut paths = Vec::new();
    for &seeder in &seeders {
        if allow_direct {
            paths.push(PathSpec::direct(seeder));
        }
        let mut added_indirect = 0usize;
        for &bridge in &bridges {
            if bridge == seeder {
                continue;
            }
            if added_indirect >= max_indirect_paths {
                break;
            }
            paths.push(PathSpec::indirect(vec![bridge, seeder]));
            added_indirect += 1;
        }
    }
    paths
}

pub async fn download_file(
    bootstrap_peers: &[SocketAddrV4],
    hash: FileHash,
    output_path: &Path,
    timeout: Duration,
    data_dir: Option<&Path>,
) -> Result<FileBlocksMetadata, Error> {
    let opts = DownloadOptions {
        timeout,
        ..Default::default()
    };
    let outcome =
        download_file_with_options(bootstrap_peers, hash, output_path, opts, data_dir).await?;
    Ok(outcome.meta)
}

/// Discovers seeders via gossip, benchmarks direct vs indirect frame-relay paths,
/// downloads all blocks over the fastest available path (failing over on bridge
/// close signals), verifies SHA-1, and commits `output_path`.
pub async fn download_file_with_options(
    bootstrap_peers: &[SocketAddrV4],
    hash: FileHash,
    output_path: &Path,
    options: DownloadOptions,
    data_dir: Option<&Path>,
) -> Result<DownloadOutcome, Error> {
    let mut addr_book = if let Some(dir) = data_dir {
        fs::create_dir_all(dir)?;
        generate_addr_book(&dir.join("peers.dat"))?
    } else {
        AddrBook::new()
    };

    for &peer in bootstrap_peers {
        addr_book.add_addr(peer);
    }

    if addr_book.addr_set.is_empty() {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "no valid peers provided or stored in peers.dat",
        ));
    }

    let mut gossip = GossipState::new(None, addr_book);
    let deadline = Instant::now() + options.timeout;
    let mut gossipped_peers: HashSet<SocketAddrV4> = HashSet::new();
    let mut cooldown_bridges: HashMap<SocketAddrV4, Instant> = HashMap::new();

    let mut part_os = output_path.as_os_str().to_os_string();
    part_os.push(".gtor.part");
    let part_path = PathBuf::from(part_os);
    if let Some(parent) = output_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let mut meta_opt: Option<FileBlocksMetadata> = None;
    let mut progress_opt: Option<BitwiseProgress> = None;
    let mut part_file_opt: Option<File> = None;
    let mut selected_paths: Vec<PathMeasurement> = Vec::new();
    let mut relay_closes: Vec<(PathSpec, RelayClosedError)> = Vec::new();

    while Instant::now() < deadline {
        // 1. Gossip with newly learned peers to discover seeders and bridge nodes
        let to_gossip: Vec<SocketAddrV4> = {
            let uncontacted: Vec<SocketAddrV4> = gossip
                .addr_book
                .addr_set
                .iter()
                .copied()
                .filter(|p| !gossipped_peers.contains(p))
                .collect();
            if uncontacted.is_empty() {
                gossip.addr_book.addr_set.iter().copied().collect()
            } else {
                uncontacted
            }
        };

        let digest = gossip.build_digest();
        for peer in to_gossip {
            gossipped_peers.insert(peer);
            if let Ok(reply) = gossip_with_peer(peer, None, &digest).await {
                gossip.merge_digest(Some(peer), reply);
            }
        }

        // 2. Build candidate direct + indirect paths and benchmark each concurrently
        let candidates = build_candidate_paths(
            &gossip,
            &hash,
            options.allow_direct,
            options.max_indirect_paths,
            &cooldown_bridges,
        );

        let mut measured: Vec<(PathMeasurement, GtorStream, FileBlocksMetadata)> = Vec::new();
        let mut probe_tasks = Vec::new();
        for path in candidates {
            let limiters = options.link_limiters.clone();
            let probe_bytes = options.probe_bytes;
            let req_bps = options.requested_relay_bps;
            probe_tasks.push(task::spawn(async move {
                let mut stream = match open_file_session_on_path(&path, hash, req_bps, &limiters)
                    .await
                {
                    Ok(Some((s, meta))) => (s, meta),
                    Ok(None) => return Err(None),
                    Err(err) => return Err(extract_relay_close(&err).map(|c| (path, c))),
                };
                match probe_session_bandwidth(&mut stream.0, probe_bytes).await {
                    Ok((bps, dur)) => Ok((
                        PathMeasurement {
                            path,
                            bandwidth_bps: bps,
                            probe_duration: dur,
                        },
                        stream.0,
                        stream.1,
                    )),
                    Err(err) => {
                        stream.0.shutdown();
                        Err(extract_relay_close(&err).map(|c| (path, c)))
                    }
                }
            }));
        }

        for t in probe_tasks {
            match t.await {
                Ok(res) => measured.push(res),
                Err(Some((path, close_err))) => {
                    for &br in path.bridges() {
                        cooldown_bridges.insert(br, Instant::now() + Duration::from_secs(2));
                    }
                    relay_closes.push((path, close_err));
                }
                Err(None) => {}
            }
        }

        // Rank fastest path first; deprioritize bridges currently in cooldown
        let now = Instant::now();
        measured.sort_by(|a, b| {
            let a_cool = a
                .0
                .path
                .bridges()
                .iter()
                .any(|br| cooldown_bridges.get(br).is_some_and(|u| *u > now));
            let b_cool = b
                .0
                .path
                .bridges()
                .iter()
                .any(|br| cooldown_bridges.get(br).is_some_and(|u| *u > now));
            a_cool
                .cmp(&b_cool)
                .then_with(|| b.0.bandwidth_bps.total_cmp(&a.0.bandwidth_bps))
        });

        // 3. Pick the fastest probed path and release unused probe connections immediately
        if let Some((measurement, mut stream, meta)) = measured.into_iter().next() {
            if Instant::now() >= deadline {
                stream.shutdown();
                break;
            }

            if let Some(existing_meta) = meta_opt {
                if existing_meta != meta {
                    stream.shutdown();
                    task::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            } else {
                let f = File::create(&part_path)?;
                f.set_len(meta.file_size)?;
                meta_opt = Some(meta);
                progress_opt = Some(BitwiseProgress::new(meta.blocks));
                part_file_opt = Some(f);
            }

            selected_paths.push(measurement.clone());
            let progress = progress_opt.as_mut().unwrap();
            let part_file = part_file_opt.as_mut().unwrap();

            for (byte_offset, bit_offset) in progress.missing_blocks() {
                if Instant::now() >= deadline {
                    break;
                }
                match request_block(&mut stream, byte_offset, bit_offset).await {
                    Ok(block) => {
                        files::write_file_block_by_offset(
                            part_file,
                            meta.file_size,
                            byte_offset,
                            bit_offset,
                            &block,
                        )?;
                        let idx =
                            BitwiseProgress::offsets_to_block_index(byte_offset, bit_offset)?;
                        progress.set_block(idx);
                    }
                    Err(err) => {
                        if let Some(close_err) = extract_relay_close(&err) {
                            relay_closes.push((measurement.path.clone(), close_err));
                            for &br in measurement.path.bridges() {
                                cooldown_bridges
                                    .insert(br, Instant::now() + Duration::from_secs(2));
                            }
                        }
                        break;
                    }
                }
            }
            stream.shutdown();

            if progress.is_complete() {
                drop(part_file_opt.take());
                let actual_hash = files::compute_file_hash(&part_path)?;
                if actual_hash != hash {
                    let _ = fs::remove_file(&part_path);
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "SHA-1 verification failed: expected {}, got {}",
                            hash, actual_hash
                        ),
                    ));
                }
                fs::rename(&part_path, output_path)?;

                if let Some(dir) = data_dir {
                    let _ = gossip.addr_book.write_to_disk(&dir.join("peers.dat"));
                    let mut reg = FileRegistry::load(&dir.join("registry.dat"))?;
                    let abs = fs::canonicalize(output_path)?;
                    reg.insert_verified(hash, abs, meta);
                    reg.save(&dir.join("registry.dat"))?;
                }
                return Ok(DownloadOutcome {
                    meta,
                    selected_paths,
                    relay_closes,
                });
            }
        }

        task::sleep(Duration::from_millis(100)).await;
    }

    let _ = fs::remove_file(&part_path);
    Err(Error::new(
        ErrorKind::TimedOut,
        format!("timed out downloading file {hash}"),
    ))
}
