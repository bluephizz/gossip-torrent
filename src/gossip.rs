use crate::files::{
    FBM_DATA_LENGTH, FILE_HASH_LENGTH, FileBlocksMetadata, FileHash, FileRegistry,
};
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::{Error, ErrorKind, Read, Write},
    net::{Ipv4Addr, SocketAddrV4},
    path::Path,
};

pub const PEER_RECORD_LENGTH: usize = 6;
const MAX_DIGEST_ITEMS: usize = 65_536;

pub fn is_valid_peer(addr: SocketAddrV4) -> bool {
    !addr.ip().is_unspecified() && addr.port() != 0
}

pub fn encode_socket_v4(addr: SocketAddrV4) -> [u8; PEER_RECORD_LENGTH] {
    let mut out = [0u8; PEER_RECORD_LENGTH];
    out[..4].copy_from_slice(&addr.ip().octets());
    out[4..6].copy_from_slice(&addr.port().to_be_bytes());
    out
}

pub fn decode_socket_v4(bytes: &[u8]) -> Result<SocketAddrV4, Error> {
    if bytes.len() != PEER_RECORD_LENGTH {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "invalid SocketAddrV4 record length",
        ));
    }
    let ip = Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]);
    let port = u16::from_be_bytes([bytes[4], bytes[5]]);
    Ok(SocketAddrV4::new(ip, port))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AddrBook {
    pub addr_set: HashSet<SocketAddrV4>,
}

impl AddrBook {
    pub fn new() -> Self {
        Self {
            addr_set: HashSet::new(),
        }
    }

    pub fn add_addr(&mut self, addr: SocketAddrV4) -> bool {
        if !is_valid_peer(addr) {
            return false;
        }
        self.addr_set.insert(addr)
    }

    pub fn write_to_disk(&self, path: &Path) -> Result<(), Error> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }

        let mut addr_flat_arr = Vec::with_capacity(self.addr_set.len() * PEER_RECORD_LENGTH);
        for &addr in &self.addr_set {
            addr_flat_arr.extend_from_slice(&encode_socket_v4(addr));
        }

        let mut file = File::create(path)?;
        file.write_all(&addr_flat_arr)?;
        Ok(())
    }
}

pub fn generate_addr_book(path: &Path) -> Result<AddrBook, Error> {
    let mut addr_book = AddrBook::new();
    if path.try_exists()? {
        let mut file = File::open(path)?;
        for addr in load_addr_array_from_file(&mut file)? {
            addr_book.add_addr(addr);
        }
    }
    Ok(addr_book)
}

pub fn load_addr_array_from_file(file: &mut File) -> Result<Vec<SocketAddrV4>, Error> {
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;

    if bytes.len() % PEER_RECORD_LENGTH != 0 {
        return Err(Error::new(
            ErrorKind::InvalidData,
            format!(
                "corrupted peers file: length {} is not a multiple of {PEER_RECORD_LENGTH}",
                bytes.len()
            ),
        ));
    }

    let mut addrs = Vec::with_capacity(bytes.len() / PEER_RECORD_LENGTH);
    for chunk in bytes.chunks_exact(PEER_RECORD_LENGTH) {
        addrs.push(decode_socket_v4(chunk)?);
    }
    Ok(addrs)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileAnnouncement {
    pub meta: FileBlocksMetadata,
    pub seeders: HashSet<SocketAddrV4>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileAnnouncementRecord {
    pub hash: FileHash,
    pub meta: FileBlocksMetadata,
    pub seeders: Vec<SocketAddrV4>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GossipDigest {
    pub peers: Vec<SocketAddrV4>,
    pub files: Vec<FileAnnouncementRecord>,
}

impl GossipDigest {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(self.peers.len() as u32).to_be_bytes());
        for &peer in &self.peers {
            buf.extend_from_slice(&encode_socket_v4(peer));
        }

        buf.extend_from_slice(&(self.files.len() as u32).to_be_bytes());
        for file in &self.files {
            buf.extend_from_slice(&file.hash.0);
            buf.extend_from_slice(&file.meta.to_be_bytes());
            buf.extend_from_slice(&(file.seeders.len() as u32).to_be_bytes());
            for &seeder in &file.seeders {
                buf.extend_from_slice(&encode_socket_v4(seeder));
            }
        }
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Result<Self, Error> {
        let mut cursor = 0usize;

        let read_u32 = |data: &[u8], pos: &mut usize| -> Result<u32, Error> {
            if *pos + 4 > data.len() {
                return Err(Error::new(
                    ErrorKind::UnexpectedEof,
                    "truncated u32 in gossip digest",
                ));
            }
            let val = u32::from_be_bytes(data[*pos..*pos + 4].try_into().unwrap());
            *pos += 4;
            Ok(val)
        };

        let peer_count = read_u32(buf, &mut cursor)? as usize;
        if peer_count > MAX_DIGEST_ITEMS {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "peer_count exceeds digest limit",
            ));
        }
        let mut peers = Vec::with_capacity(peer_count);
        for _ in 0..peer_count {
            if cursor + PEER_RECORD_LENGTH > buf.len() {
                return Err(Error::new(
                    ErrorKind::UnexpectedEof,
                    "truncated peer in gossip digest",
                ));
            }
            let addr = decode_socket_v4(&buf[cursor..cursor + PEER_RECORD_LENGTH])?;
            cursor += PEER_RECORD_LENGTH;
            if is_valid_peer(addr) {
                peers.push(addr);
            }
        }

        let file_count = read_u32(buf, &mut cursor)? as usize;
        if file_count > MAX_DIGEST_ITEMS {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "file_count exceeds digest limit",
            ));
        }
        let mut files = Vec::with_capacity(file_count);
        for _ in 0..file_count {
            if cursor + FILE_HASH_LENGTH + FBM_DATA_LENGTH > buf.len() {
                return Err(Error::new(
                    ErrorKind::UnexpectedEof,
                    "truncated file announcement in gossip digest",
                ));
            }
            let mut hash_bytes = [0u8; FILE_HASH_LENGTH];
            hash_bytes.copy_from_slice(&buf[cursor..cursor + FILE_HASH_LENGTH]);
            cursor += FILE_HASH_LENGTH;

            let meta_bytes: [u8; FBM_DATA_LENGTH] = buf[cursor..cursor + FBM_DATA_LENGTH]
                .try_into()
                .unwrap();
            cursor += FBM_DATA_LENGTH;
            let meta = FileBlocksMetadata::from_be_bytes(&meta_bytes)?;

            let seeder_count = read_u32(buf, &mut cursor)? as usize;
            if seeder_count > MAX_DIGEST_ITEMS {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    "seeder_count exceeds digest limit",
                ));
            }
            let mut seeders = Vec::with_capacity(seeder_count);
            for _ in 0..seeder_count {
                if cursor + PEER_RECORD_LENGTH > buf.len() {
                    return Err(Error::new(
                        ErrorKind::UnexpectedEof,
                        "truncated seeder in gossip digest",
                    ));
                }
                let addr = decode_socket_v4(&buf[cursor..cursor + PEER_RECORD_LENGTH])?;
                cursor += PEER_RECORD_LENGTH;
                if is_valid_peer(addr) {
                    seeders.push(addr);
                }
            }

            files.push(FileAnnouncementRecord {
                hash: FileHash(hash_bytes),
                meta,
                seeders,
            });
        }

        if cursor != buf.len() {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "trailing bytes in gossip digest",
            ));
        }

        Ok(Self { peers, files })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GossipMergeStats {
    pub new_peers: usize,
    pub new_seeders: usize,
}

#[derive(Debug, Clone, Default)]
pub struct GossipState {
    pub self_addr: Option<SocketAddrV4>,
    pub addr_book: AddrBook,
    pub files: HashMap<FileHash, FileAnnouncement>,
}

impl GossipState {
    pub fn new(self_addr: Option<SocketAddrV4>, addr_book: AddrBook) -> Self {
        let mut state = Self {
            self_addr: self_addr.filter(|&a| is_valid_peer(a)),
            addr_book,
            files: HashMap::new(),
        };
        if let Some(me) = state.self_addr {
            state.addr_book.addr_set.remove(&me);
        }
        state
    }

    pub fn add_peer(&mut self, addr: SocketAddrV4) -> bool {
        if Some(addr) == self.self_addr {
            return false;
        }
        self.addr_book.add_addr(addr)
    }

    pub fn record_local_files(&mut self, registry: &FileRegistry) {
        let Some(me) = self.self_addr else {
            return;
        };
        for (&hash, entry) in registry.entries() {
            let announcement = self.files.entry(hash).or_insert_with(|| FileAnnouncement {
                meta: entry.meta,
                seeders: HashSet::new(),
            });
            announcement.seeders.insert(me);
        }
    }

    pub fn build_digest(&self) -> GossipDigest {
        let mut peers: Vec<SocketAddrV4> = self.addr_book.addr_set.iter().copied().collect();
        if let Some(me) = self.self_addr
            && !peers.contains(&me)
        {
            peers.push(me);
        }

        let files = self
            .files
            .iter()
            .map(|(&hash, ann)| FileAnnouncementRecord {
                hash,
                meta: ann.meta,
                seeders: ann.seeders.iter().copied().collect(),
            })
            .collect();

        GossipDigest { peers, files }
    }

    pub fn merge_digest(
        &mut self,
        sender_hint: Option<SocketAddrV4>,
        digest: GossipDigest,
    ) -> GossipMergeStats {
        let mut stats = GossipMergeStats::default();

        if let Some(sender) = sender_hint
            && self.add_peer(sender)
        {
            stats.new_peers += 1;
        }

        for peer in digest.peers {
            if self.add_peer(peer) {
                stats.new_peers += 1;
            }
        }

        for rec in digest.files {
            let mut added_seeders = Vec::new();
            {
                let entry = self.files.entry(rec.hash).or_insert_with(|| FileAnnouncement {
                    meta: rec.meta,
                    seeders: HashSet::new(),
                });
                if entry.meta != rec.meta {
                    continue;
                }
                for seeder in rec.seeders {
                    if !is_valid_peer(seeder) {
                        continue;
                    }
                    if entry.seeders.insert(seeder) {
                        stats.new_seeders += 1;
                    }
                    added_seeders.push(seeder);
                }
            }
            for seeder in added_seeders {
                if self.add_peer(seeder) {
                    stats.new_peers += 1;
                }
            }
        }

        stats
    }

    pub fn seeders_for_hash(&self, hash: &FileHash) -> Vec<SocketAddrV4> {
        let Some(ann) = self.files.get(hash) else {
            return Vec::new();
        };
        ann.seeders
            .iter()
            .copied()
            .filter(|&addr| Some(addr) != self.self_addr && is_valid_peer(addr))
            .collect()
    }

    pub fn pick_gossip_targets(&self, fanout: usize, seed: u64) -> Vec<SocketAddrV4> {
        let mut peers: Vec<SocketAddrV4> = self
            .addr_book
            .addr_set
            .iter()
            .copied()
            .filter(|&addr| Some(addr) != self.self_addr && is_valid_peer(addr))
            .collect();
        peers.sort();
        if peers.len() <= fanout {
            return peers;
        }

        // Deterministic Fisher-Yates shuffle using splitmix64
        let mut s = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        for i in (1..peers.len()).rev() {
            s = s.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = s;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            let j = (z as usize) % (i + 1);
            peers.swap(i, j);
        }
        peers.truncate(fanout);
        peers
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files::BLOCK_SIZE;

    #[test]
    fn addr_book_persists_and_reloads() {
        let dir = std::env::temp_dir().join(format!("gtor_gossip_test_{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("peers.dat");

        let mut book = AddrBook::new();
        let a1: SocketAddrV4 = "127.0.0.1:9001".parse().unwrap();
        let a2: SocketAddrV4 = "192.168.1.42:8899".parse().unwrap();
        assert!(book.add_addr(a1));
        assert!(book.add_addr(a2));
        assert!(!book.add_addr("0.0.0.0:8899".parse().unwrap()));

        book.write_to_disk(&path).unwrap();
        let loaded = generate_addr_book(&path).unwrap();
        assert_eq!(loaded, book);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn gossip_digest_roundtrip_and_merge() {
        let mut reg = FileRegistry::new();
        let hash = FileHash([0x42; FILE_HASH_LENGTH]);
        let meta = FileBlocksMetadata {
            file_size: 20_000,
            block_size: BLOCK_SIZE,
            blocks: 2,
        };
        reg.insert_verified(hash, "/tmp/fake.bin".into(), meta);

        let a: SocketAddrV4 = "127.0.0.1:9001".parse().unwrap();
        let b: SocketAddrV4 = "127.0.0.1:9002".parse().unwrap();
        let c: SocketAddrV4 = "127.0.0.1:9003".parse().unwrap();

        let mut state_a = GossipState::new(Some(a), AddrBook::new());
        state_a.record_local_files(&reg);

        let digest_a = state_a.build_digest();
        let bytes = digest_a.to_bytes();
        let decoded = GossipDigest::from_bytes(&bytes).unwrap();
        assert_eq!(decoded, digest_a);

        // B learns about A and A's file, then C learns from B
        let mut state_b = GossipState::new(Some(b), AddrBook::new());
        let stats_b = state_b.merge_digest(Some(a), decoded);
        assert_eq!(stats_b.new_peers, 1);
        assert_eq!(stats_b.new_seeders, 1);

        let mut state_c = GossipState::new(Some(c), AddrBook::new());
        let stats_c = state_c.merge_digest(Some(b), state_b.build_digest());
        assert_eq!(stats_c.new_peers, 2); // learns both B and A
        assert_eq!(stats_c.new_seeders, 1);
        assert_eq!(state_c.seeders_for_hash(&hash), vec![a]);
    }
}
