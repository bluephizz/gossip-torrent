# gossip-torrent (`gtor`)

A decentralized peer-to-peer file sharing application written in Rust (`edition = "2024"`, `async-std`). Nodes discover peers and available files via an epidemic gossip protocol (without a central tracker), transfer files in 16 KiB blocks over TCP with SHA-1 integrity verification, and route traffic over the fastest direct or Frame-Relay indirect bridge path.

## Features

- **Trackerless Gossip Discovery**: Periodic anti-entropy peer and file-announcement gossip (`GTOR GOSSIP SYNC`) persisted in `peers.dat` and `registry.dat`.
- **Fixed-Block TCP Transfer & Pure-Rust SHA-1**: 16 KiB block transfers (`GTOR FILE HASH`, `GTOR BLOCK REQ`) with bitmask progress tracking and FIPS 180-4 SHA-1 verification before committing downloads.
- **Frame-Relay Multipath Probing & Preemption**: Benchmarks direct vs. indirect bridge paths (`GTOR PROBE REQ`) and selects the fastest path. Bridges enforce `--max-bandwidth` budgets and signal both sharing nodes (`CTRL_CLOSE`) when dropping relay circuits due to bandwidth shortage or local file-sharing preemption, allowing downloaders to fail over seamlessly.

## Build & Test

```bash
cargo build
cargo test
```

## Quick Start

Start a seeder node:
```bash
./gtor node --listen 127.0.0.1:9001 --data-dir /tmp/node_a --seed ./file.bin
```

Start a bridge node bootstrapped to the seeder (with an optional bandwidth limit in bytes/sec):
```bash
./gtor node --listen 127.0.0.1:9002 --data-dir /tmp/node_b --peer 127.0.0.1:9001 --max-bandwidth 500000
```

Download by 40-char SHA-1 hex hash (benchmarks direct vs. bridge paths):
```bash
./gtor get <sha1_hex> ./downloaded.bin --peer 127.0.0.1:9002 --data-dir /tmp/client_c
```

Other commands:
```bash
./gtor seed <file> [--data-dir <path>]
./gtor status [--data-dir <path>]
./gtor help
```

## Docker Network Simulation

Run the 5-container `tc` (HTB + `netem`) throttling and traffic-flow simulation:
```bash
./scripts/docker_sim.sh
```
This writes a packet/flow report to `reports/latest_report.md`.

## Documentation

- Architecture & protocol spec: [`AGENTS.md`](AGENTS.md)
- Detailed architecture & internals PDF: [`docs/gossip-torrent-architecture.pdf`](docs/gossip-torrent-architecture.pdf)
