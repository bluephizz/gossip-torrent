# AGENTS.md — gossip-torrent (`gtor`)

## Project Overview

`gossip-torrent` (`gtor`) is a lightweight, decentralized peer-to-peer file sharing application written in Rust (`edition = "2024"`, `async-std`). Nodes discover peers and available files through an epidemic **gossip protocol** (without a central tracker) and transfer files in fixed-size **16 KiB blocks** over TCP, verified end-to-end with 20-byte **SHA-1** file hashes.

## Build, Test, and Run

- Check compilation: `cargo check`
- Build binary: `cargo build` (symlink `./gtor -> ./target/debug/gossip-torrent`)
- Run all unit & integration tests: `cargo test`
- Run with logs/CLI: `cargo run -- --help`

## Repository Structure

```text
Cargo.toml          # Package manifest (edition 2024, async-std)
src/
  lib.rs            # Library crate root exposing files, gossip, relay, networking
  main.rs           # CLI entrypoint (`node`, `seed`, `get`, `status`, `help`)
  files.rs          # Pure-Rust SHA-1, block metadata, bitmask tracking, block I/O, FileRegistry
  gossip.rs         # Peer address book (`AddrBook`), file availability map, GossipDigest/GossipState
  relay.rs          # Frame-relay virtual circuits, RelayFrame codec, BandwidthLimiter, RelayManager
  networking.rs     # Framed GTOR TCP protocol, concurrent GtorNode, multipath probing, download_file
tests/
  p2p_e2e.rs        # Multi-node, multi-hop gossip, edge-case, and CLI end-to-end tests
```

## Architecture & Module Contracts

### 1. `src/files.rs` — Storage, Hashing, and Block Bitmasks
- **Constants**:
  - `BLOCK_SIZE = 16 * 1024` (16 KiB)
  - `FILE_HASH_LENGTH = 20` (20-byte SHA-1 digest)
- **Block Math**:
  - `blocks = file_size.div_ceil(BLOCK_SIZE as u64)` (Note: empty files have `0` blocks; a `1`-byte file has `1` block).
  - Global block index `idx = byte_offset * 8 + bit_offset as u64`.
  - File byte offset = `idx * BLOCK_SIZE as u64`.
  - Last block may be shorter than `BLOCK_SIZE` (`file_size - idx * BLOCK_SIZE`). Reads zero-pad the wire buffer to `BLOCK_SIZE`; final assembly truncates to `file_size`.
- **Hashing**:
  - Pure-Rust FIPS 180-4 SHA-1 implementation producing `FileHash([u8; 20])` with hex display/parsing helpers.
  - Downloaded files MUST have their SHA-1 verified against the requested `FileHash` before committing to the final output path.
- **Bitmask (`BitwiseProgress`)**:
  - Tracks which blocks of a file are present locally (`has_block`, `set_block`, `missing_blocks`, `is_complete`, `completed_count`).
- **Local Registry (`FileRegistry`)**:
  - Persists known shared/completed files (`FileHash -> FileEntry { path, meta }`) in `<data_dir>/registry.dat` so nodes remember seeded files across restarts and `lookup_file_by_hash` resolves locally stored files.

### 2. `src/gossip.rs` — Peer Address Book & Epidemic Discovery
- **Peers**:
  - Identified by `SocketAddrV4` (4-byte IPv4 + 2-byte port) so multiple nodes can run on the same host (e.g. `127.0.0.1:9001`, `127.0.0.1:9002`) as well as across networks.
  - Persisted to `<data_dir>/peers.dat`.
- **Gossip State (`GossipState`)**:
  - Combines `AddrBook` (known peer `SocketAddrV4`s, self listen address) and a **file availability map** (`HashMap<FileHash, FileAnnouncement>` where `FileAnnouncement` stores `FileBlocksMetadata` and `HashSet<SocketAddrV4>` of known seeders).
  - Merge rules are idempotent and monotonic for peer/seeder discovery: merging an incoming `GossipDigest` adds newly discovered peers (excluding invalid/unspecified `0.0.0.0:0`) and unions seeder sets per `FileHash`.
  - Periodic anti-entropy sync: every `GOSSIP_INTERVAL` (e.g. 1s), a running node picks up to `GOSSIP_FANOUT` peers from `AddrBook` and exchanges `GossipDigest` payloads over TCP so multi-hop peer and file discovery converges rapidly without a central server.

### 3. `src/networking.rs` — Framed GTOR TCP Protocol
All network integers use **big-endian** (`to_be_bytes` / `from_be_bytes`) and all reads use `read_exact` (never partial `read()` assumptions or `String::from_utf8(...).unwrap()` on binary payloads).

Every TCP connection starts with a message header identifying the operation:
- **`GTOR GOSSIP SYNC`** (16 bytes):
  - Request: header + sender's advertised listen `SocketAddrV4` (6 bytes) + `GossipDigest` payload (`u32` len + serialized peers & file announcements).
  - Response: `GTOR GOSSIP RESP` (16 bytes) + responder's `GossipDigest` payload.
- **`GTOR FILE HASH`** (14 bytes) + **`RQST`** (4 bytes) + `FileHash` (20 bytes):
  - Reply if found: `GTOR FILE HASH` (14) + `EXST` (4) + `FileBlocksMetadata` (24 bytes: `file_size`, `block_size`, `blocks`).
  - Reply if missing: `GTOR FILE HASH` (14) + `NONE` (4).
  - After receiving `EXST` + metadata, the **same TCP stream** remains open for pipelined/sequential `GTOR BLOCK REQ` requests from the downloader!
- **`GTOR BLOCK REQ`** (14 bytes) + `byte_offset` (`u64`, 8 bytes) + `bit_offset` (`u8`, 1 byte):
  - Reply on success: `GTOR BLOCK START` (16 bytes) + `BLOCK_SIZE` (16,384 bytes).
  - Reply on error/out-of-range: `GTOR BLOCK ERR\0\0` (16 bytes).
- **`GTOR PROBE REQ`** (14 bytes) + `probe_size` (`u32`, 4 bytes):
  - Reply: `GTOR PROBE RESP\0` (16 bytes) + `probe_size` bytes, used to benchmark direct vs indirect path throughput.
- **`GTOR RELAY OPN`** (14 bytes) + `hop_count` (`u8`) + `[SocketAddrV4; hop_count]` + `requested_bps` (`u64`):
  - Sets up a frame-relay virtual circuit across bridge node(s) to a target seeder (`hop_count == 0` terminates on the seeder).
  - Reply on success: `GTOR RELAY OK\0\0\0` (16 bytes), after which traffic uses 5-byte `RelayFrame` headers (`frame_type: u8` + `len: u32` + payload: `DATA=1`, `CTRL_CLOSE=2`).
  - Reply on rejection: `GTOR RELAY ERR\0\0` (16 bytes) + `reason_code: u8`.

### 4. `src/relay.rs` — Frame Relay, Path Benchmarking & Bandwidth Preemption
- **Path benchmarking & selection**: When downloading a file, the client constructs candidate paths (direct `[seeder]` plus up to `K` indirect bridge paths `[bridge, seeder]` from `AddrBook`), probes throughput (`GTOR PROBE REQ`) across paths, and downloads over the fastest measured path.
- **Bridge bandwidth & preemption signaling (`RelayManager`)**: Bridges enforce an optional `max_bandwidth_bps` budget. On bandwidth reduction (`LackOfBandwidth`) or when the bridge starts sharing a local file with another peer (`PreemptedForLocalShare`), `RelayManager` drops as many active relay circuits as needed to fit the remaining bandwidth budget, sending `CTRL_CLOSE(reason, available_bps)` frames to **both** sharing nodes before closing the circuit. The downloader retains `BitwiseProgress` and fails over to the next-fastest path.

### 5. `src/main.rs` — CLI & Node Orchestration
Supported subcommands:
- `gtor node [--listen <ip:port>] [--advertise <ip:port>] [--data-dir <path>] [--peer <ip:port>]... [--seed <file>]... [--max-bandwidth <bps>]`
  - Starts the P2P node: loads `registry.dat` & `peers.dat`, registers `--seed` files, runs concurrent TCP listener + periodic gossip sync loop (every 500ms, fanout 3), and enforces optional bandwidth budget & relay preemption.
- `gtor seed <file> [--data-dir <path>]`
  - Hashes `<file>`, registers it in `<data-dir>/registry.dat`, and prints its SHA-1 hex hash and block metadata.
- `gtor get <hash_hex> <output_path> [--peer <ip:port>]... [--data-dir <path>] [--timeout <secs>] [--no-direct] [--max-indirect <n>] [--probe-bytes <n>]`
  - Discovers seeders for `<hash_hex>` via bootstrap `--peer`s / `peers.dat`, benchmarks direct and indirect bridge paths (`GTOR PROBE REQ`), downloads over the fastest path (failing over on bridge close signals), verifies SHA-1, and writes `<output_path>`.
- `gtor status [--data-dir <path>]`
  - Prints known peers and registered local files with their SHA-1 hashes.

## Coding Conventions & Invariants

- **No panics on untrusted network/file input**: validate slice lengths, EOF, and UTF-8/magic headers cleanly; return `std::io::Result`.
- **Heap-allocated block buffers**: `get_file_block_by_offset` and `request_block` return `Vec<u8>` of length `BLOCK_SIZE` rather than `[u8; BLOCK_SIZE]` by value so async state machines avoid stack overflow.
- **Concurrent server**: incoming TCP connections are spawned onto `async_std::task::spawn` using `async_std::net::{TcpListener, TcpStream}` with `nodelay(true)`.
- **Deterministic tests**: integration tests bind `127.0.0.1:0` (OS-assigned ephemeral ports) and temporary directories so tests run reliably in parallel and offline.

## Implementation Status

- [x] **Milestone 1 (`files.rs`)**: Fixed block-count & seek-offset math, implemented pure-Rust FIPS 180-4 SHA-1, `BitwiseProgress` methods, padded/truncated block read/write helpers, and persistent `FileRegistry` + unit tests.
- [x] **Milestone 2 (`gossip.rs`)**: Fixed `AddrBook::write_to_disk` (`File::create`), upgraded peer representation to `SocketAddrV4`, implemented `GossipState` / `GossipDigest` serialization & merge + unit tests.
- [x] **Milestone 3 (`networking.rs`)**: Implemented big-endian `read_exact` protocol framing & async `async-std` TCP tasks (`GTOR GOSSIP SYNC`/`RESP`, `GTOR FILE HASH`, `GTOR BLOCK REQ`/`START`/`ERR`) and `download_file` with SHA-1 verification.
- [x] **Milestone 4 (`main.rs` & Integration Tests)**: Implemented `gtor` CLI (`node`, `seed`, `get`, `status`, `help`) and multi-node, multi-hop gossip, empty/missing file, and CLI process end-to-end tests in `tests/p2p_e2e.rs`.
- [x] **Milestone 5 (`relay.rs`, Multipath Benchmarking & Preemption)**: Implemented frame-relay virtual circuits (`GTOR RELAY OPN`, `RelayFrame`), path throughput probing (`GTOR PROBE REQ`), `RelayManager` bandwidth-budget enforcement & dual-peer `CTRL_CLOSE` signaling (`LackOfBandwidth` / `PreemptedForLocalShare`), automatic failover, and integration tests.
