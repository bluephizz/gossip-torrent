use gossip_torrent::{
    files::{FileHash, FileRegistry},
    gossip::generate_addr_book,
    networking::{
        DEFAULT_PORT, DEFAULT_PROBE_BYTES, DownloadOptions, GtorNode, NodeConfig,
        download_file_with_options,
    },
};
use std::{
    env,
    io::{Error, ErrorKind},
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    process,
    time::Duration,
};

fn default_data_dir() -> PathBuf {
    if let Ok(home) = env::var("HOME")
        && !home.is_empty()
    {
        return PathBuf::from(home).join(".gossip-torrent");
    }
    PathBuf::from(".gtor")
}

fn print_usage() {
    println!(
        "gossip-torrent (gtor) - Decentralized gossip & frame-relay P2P file sharing

USAGE:
    gtor <COMMAND> [OPTIONS]

COMMANDS:
    node    Start a P2P gossip/seeding/bridge node
    seed    Hash and register a file in the local registry
    get     Benchmark direct/indirect paths, discover seeders, and download a file
    status  Show known peers and registered files in the data directory
    help    Show this help message

NODE OPTIONS:
    --listen <ip:port>          Address to bind (default: 0.0.0.0:{DEFAULT_PORT})
    --advertise <ip:port>       Address to advertise to peers in gossip
    --data-dir <path>           State directory for peers.dat and registry.dat
    --peer <ip:port>            Bootstrap peer address (repeatable)
    --seed <path>               File to register and seed on startup (repeatable)
    --max-bandwidth <bps>       Bandwidth limit in bytes/sec for relaying & serving

SEED OPTIONS:
    gtor seed <file> [--data-dir <path>]

GET OPTIONS:
    gtor get <sha1_hex> <output_path> [OPTIONS]
    --peer <ip:port>            Bootstrap peer address (repeatable)
    --data-dir <path>           State directory for peers.dat and registry.dat
    --timeout <secs>            Download timeout in seconds (default: 30)
    --no-direct                 Disable direct path (force indirect bridge paths)
    --max-indirect <n>          Max indirect paths per seeder to benchmark (default: 3)
    --probe-bytes <n>           Bytes per path bandwidth probe (default: {DEFAULT_PROBE_BYTES})

STATUS OPTIONS:
    gtor status [--data-dir <path>]"
    );
}

fn next_arg(args: &[String], idx: &mut usize, flag: &str) -> Result<String, Error> {
    *idx += 1;
    args.get(*idx).cloned().ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidInput,
            format!("missing value for {flag}"),
        )
    })
}

fn parse_socket_v4(raw: &str, flag: &str) -> Result<SocketAddrV4, Error> {
    raw.parse::<SocketAddrV4>().map_err(|e| {
        Error::new(
            ErrorKind::InvalidInput,
            format!("invalid IPv4 socket address '{raw}' for {flag}: {e}"),
        )
    })
}

async fn cmd_node(args: &[String]) -> Result<(), Error> {
    let mut listen_addr = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, DEFAULT_PORT);
    let mut advertise_addr: Option<SocketAddrV4> = None;
    let mut data_dir = default_data_dir();
    let mut peers: Vec<SocketAddrV4> = Vec::new();
    let mut seeds: Vec<PathBuf> = Vec::new();
    let mut max_bandwidth_bps: Option<u64> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--listen" => {
                let v = next_arg(args, &mut i, "--listen")?;
                listen_addr = parse_socket_v4(&v, "--listen")?;
            }
            "--advertise" => {
                let v = next_arg(args, &mut i, "--advertise")?;
                advertise_addr = Some(parse_socket_v4(&v, "--advertise")?);
            }
            "--data-dir" => {
                data_dir = PathBuf::from(next_arg(args, &mut i, "--data-dir")?);
            }
            "--peer" => {
                let v = next_arg(args, &mut i, "--peer")?;
                peers.push(parse_socket_v4(&v, "--peer")?);
            }
            "--seed" => {
                seeds.push(PathBuf::from(next_arg(args, &mut i, "--seed")?));
            }
            "--max-bandwidth" => {
                let v = next_arg(args, &mut i, "--max-bandwidth")?;
                let bps = v.parse::<u64>().map_err(|e| {
                    Error::new(
                        ErrorKind::InvalidInput,
                        format!("invalid --max-bandwidth '{v}': {e}"),
                    )
                })?;
                max_bandwidth_bps = if bps == 0 { None } else { Some(bps) };
            }
            "-h" | "--help" => {
                print_usage();
                return Ok(());
            }
            other => {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    format!("unknown option for node: {other}"),
                ));
            }
        }
        i += 1;
    }

    let node = GtorNode::bind_with_config(NodeConfig {
        listen_addr,
        advertise_addr,
        data_dir: Some(data_dir.clone()),
        bootstrap_peers: peers,
        seed_files: seeds,
        max_bandwidth_bps,
        ..Default::default()
    })
    .await?;

    let handle = node.spawn();
    println!("gtor node listening on {}", handle.local_addr);
    println!("data dir: {}", data_dir.display());
    if let Some(bps) = max_bandwidth_bps {
        println!("max bandwidth: {} bytes/s", bps);
    }
    {
        let reg = handle.state.registry.read().await;
        println!("seeding {} file(s):", reg.len());
        for (hash, entry) in reg.entries() {
            println!(
                "  {}  {} bytes ({} blocks)  {}",
                hash,
                entry.meta.file_size,
                entry.meta.blocks,
                entry.path.display()
            );
        }
    }
    {
        let g = handle.state.gossip.read().await;
        println!("known peers: {}", g.addr_book.addr_set.len());
        for peer in &g.addr_book.addr_set {
            println!("  {peer}");
        }
    }

    loop {
        async_std::task::sleep(Duration::from_secs(3600)).await;
    }
}

fn cmd_seed(args: &[String]) -> Result<(), Error> {
    let mut file_path: Option<PathBuf> = None;
    let mut data_dir = default_data_dir();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => {
                data_dir = PathBuf::from(next_arg(args, &mut i, "--data-dir")?);
            }
            "-h" | "--help" => {
                print_usage();
                return Ok(());
            }
            other if !other.starts_with('-') && file_path.is_none() => {
                file_path = Some(PathBuf::from(other));
            }
            other => {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    format!("unexpected argument for seed: {other}"),
                ));
            }
        }
        i += 1;
    }

    let path = file_path.ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidInput,
            "missing <file> argument for `gtor seed`",
        )
    })?;

    let reg_path = data_dir.join("registry.dat");
    let mut reg = FileRegistry::load(&reg_path)?;
    let (hash, meta) = reg.register_file(&path)?;
    reg.save(&reg_path)?;

    println!("Registered file for seeding:");
    println!("  Hash:   {hash}");
    println!("  Size:   {} bytes ({} blocks)", meta.file_size, meta.blocks);
    println!("  Path:   {}", reg.get(&hash).unwrap().path.display());
    println!("  Store:  {}", reg_path.display());
    Ok(())
}

async fn cmd_get(args: &[String]) -> Result<(), Error> {
    let mut hash_hex: Option<String> = None;
    let mut output_path: Option<PathBuf> = None;
    let mut peers: Vec<SocketAddrV4> = Vec::new();
    let mut data_dir = default_data_dir();
    let mut options = DownloadOptions::default();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--peer" => {
                let v = next_arg(args, &mut i, "--peer")?;
                peers.push(parse_socket_v4(&v, "--peer")?);
            }
            "--data-dir" => {
                data_dir = PathBuf::from(next_arg(args, &mut i, "--data-dir")?);
            }
            "--timeout" => {
                let v = next_arg(args, &mut i, "--timeout")?;
                let secs = v.parse::<u64>().map_err(|e| {
                    Error::new(
                        ErrorKind::InvalidInput,
                        format!("invalid --timeout value '{v}': {e}"),
                    )
                })?;
                options.timeout = Duration::from_secs(secs);
            }
            "--no-direct" => {
                options.allow_direct = false;
            }
            "--max-indirect" => {
                let v = next_arg(args, &mut i, "--max-indirect")?;
                options.max_indirect_paths = v.parse::<usize>().map_err(|e| {
                    Error::new(
                        ErrorKind::InvalidInput,
                        format!("invalid --max-indirect value '{v}': {e}"),
                    )
                })?;
            }
            "--probe-bytes" => {
                let v = next_arg(args, &mut i, "--probe-bytes")?;
                options.probe_bytes = v.parse::<usize>().map_err(|e| {
                    Error::new(
                        ErrorKind::InvalidInput,
                        format!("invalid --probe-bytes value '{v}': {e}"),
                    )
                })?;
            }
            "-h" | "--help" => {
                print_usage();
                return Ok(());
            }
            other if !other.starts_with('-') => {
                if hash_hex.is_none() {
                    hash_hex = Some(other.to_string());
                } else if output_path.is_none() {
                    output_path = Some(PathBuf::from(other));
                } else {
                    return Err(Error::new(
                        ErrorKind::InvalidInput,
                        format!("unexpected positional argument: {other}"),
                    ));
                }
            }
            other => {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    format!("unknown option for get: {other}"),
                ));
            }
        }
        i += 1;
    }

    let hash_str = hash_hex.ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidInput,
            "missing <sha1_hex> argument for `gtor get`",
        )
    })?;
    let out = output_path.ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidInput,
            "missing <output_path> argument for `gtor get`",
        )
    })?;

    let hash = FileHash::from_hex(&hash_str)?;
    let outcome =
        download_file_with_options(&peers, hash, &out, options, Some(&data_dir)).await?;

    println!("Download complete and SHA-1 verified:");
    println!("  Hash:   {hash}");
    println!(
        "  Size:   {} bytes ({} blocks)",
        outcome.meta.file_size, outcome.meta.blocks
    );
    println!("  Output: {}", out.display());
    for sel in &outcome.selected_paths {
        println!(
            "  Path:   {} ({:.1} KiB/s)",
            sel.path,
            sel.bandwidth_bps / 1024.0
        );
    }
    for (path, close) in &outcome.relay_closes {
        println!("  Closed: {} -> {}", path, close);
    }
    Ok(())
}

fn cmd_status(args: &[String]) -> Result<(), Error> {
    let mut data_dir = default_data_dir();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => {
                data_dir = PathBuf::from(next_arg(args, &mut i, "--data-dir")?);
            }
            "-h" | "--help" => {
                print_usage();
                return Ok(());
            }
            other => {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    format!("unknown option for status: {other}"),
                ));
            }
        }
        i += 1;
    }

    let peers = generate_addr_book(&data_dir.join("peers.dat"))?;
    let reg = FileRegistry::load(&data_dir.join("registry.dat"))?;

    println!("Data dir: {}", data_dir.display());
    println!("Known peers ({}):", peers.addr_set.len());
    for peer in &peers.addr_set {
        println!("  {peer}");
    }
    println!("Registered files ({}):", reg.len());
    for (hash, entry) in reg.entries() {
        println!(
            "  {}  {} bytes ({} blocks)  {}",
            hash,
            entry.meta.file_size,
            entry.meta.blocks,
            entry.path.display()
        );
    }
    Ok(())
}

#[async_std::main]
async fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let res = match args.first().map(String::as_str) {
        None | Some("help") | Some("-h") | Some("--help") => {
            print_usage();
            Ok(())
        }
        Some("node") => cmd_node(&args[1..]).await,
        Some("seed") => cmd_seed(&args[1..]),
        Some("get") => cmd_get(&args[1..]).await,
        Some("status") => cmd_status(&args[1..]),
        Some(other) => Err(Error::new(
            ErrorKind::InvalidInput,
            format!("unknown command '{other}'. Run `gtor help` for usage."),
        )),
    };

    if let Err(err) = res {
        eprintln!("Error: {err}");
        process::exit(1);
    }
}
