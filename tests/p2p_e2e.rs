use async_std::task;
use gossip_torrent::{
    files::{BLOCK_SIZE, FileHash, compute_file_hash},
    networking::{
        DownloadOptions, GtorNode, NodeConfig, download_file, download_file_with_options,
        query_file_metadata,
    },
    relay::{BandwidthLimiter, PathSpec, RelayCloseReason},
};
use std::{
    collections::HashMap,
    fs,
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "gtor_e2e_{label}_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[async_std::test]
async fn direct_multiblock_download_verifies_sha1() {
    let dir = temp_dir("direct");
    let src_path = dir.join("payload.bin");
    let out_path = dir.join("downloaded.bin");

    // 4 full blocks + partial tail (777 bytes)
    let payload: Vec<u8> = (0..(BLOCK_SIZE * 4 + 777))
        .map(|i| ((i * 31 + 7) % 256) as u8)
        .collect();
    fs::write(&src_path, &payload).unwrap();
    let expected_hash = compute_file_hash(&src_path).unwrap();

    let node_a = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        Some(dir.join("node_a")),
        vec![],
        vec![src_path.clone()],
    )
    .await
    .unwrap();
    let handle_a = node_a.spawn_with_gossip_interval(Duration::from_millis(100));

    let meta = download_file(
        &[handle_a.local_addr],
        expected_hash,
        &out_path,
        Duration::from_secs(5),
        Some(&dir.join("client")),
    )
    .await
    .unwrap();

    assert_eq!(meta.file_size, payload.len() as u64);
    assert_eq!(meta.blocks, 5);
    assert_eq!(fs::read(&out_path).unwrap(), payload);

    handle_a.stop().await;
    fs::remove_dir_all(&dir).unwrap();
}

#[async_std::test]
async fn multihop_gossip_discovers_seeder_and_downloads() {
    let dir = temp_dir("multihop");
    let src_path = dir.join("gossiped.dat");
    let out_path = dir.join("received.dat");

    let payload: Vec<u8> = (0..(BLOCK_SIZE * 2 + 19))
        .map(|i| ((i ^ 0x5A) % 251) as u8)
        .collect();
    fs::write(&src_path, &payload).unwrap();
    let expected_hash = compute_file_hash(&src_path).unwrap();

    // Node A seeds the file
    let node_a = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        Some(dir.join("node_a")),
        vec![],
        vec![src_path],
    )
    .await
    .unwrap();
    let handle_a = node_a.spawn_with_gossip_interval(Duration::from_millis(80));

    // Node B has NO files, only knows Node A
    let node_b = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        Some(dir.join("node_b")),
        vec![handle_a.local_addr],
        vec![],
    )
    .await
    .unwrap();
    let handle_b = node_b.spawn_with_gossip_interval(Duration::from_millis(80));

    // Wait briefly so B learns A's file announcement via gossip
    let mut b_learned = false;
    for _ in 0..30 {
        {
            let g = handle_b.state.gossip.read().await;
            if !g.seeders_for_hash(&expected_hash).is_empty() {
                b_learned = true;
                break;
            }
        }
        task::sleep(Duration::from_millis(50)).await;
    }
    assert!(b_learned, "Node B should learn seeder A via gossip");

    // Client ONLY knows Node B, yet discovers A through gossip and downloads the file
    assert!(
        query_file_metadata(handle_b.local_addr, expected_hash)
            .await
            .unwrap()
            .is_none()
    );

    let meta = download_file(
        &[handle_b.local_addr],
        expected_hash,
        &out_path,
        Duration::from_secs(5),
        None,
    )
    .await
    .unwrap();

    assert_eq!(meta.file_size, payload.len() as u64);
    assert_eq!(fs::read(&out_path).unwrap(), payload);

    handle_b.stop().await;
    handle_a.stop().await;
    fs::remove_dir_all(&dir).unwrap();
}

#[async_std::test]
async fn empty_file_and_missing_file_edge_cases() {
    let dir = temp_dir("edges");
    let empty_src = dir.join("empty.txt");
    let empty_out = dir.join("empty_out.txt");
    fs::write(&empty_src, b"").unwrap();
    let empty_hash = compute_file_hash(&empty_src).unwrap();

    let node_a = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        None,
        vec![],
        vec![empty_src],
    )
    .await
    .unwrap();
    let handle_a = node_a.spawn_with_gossip_interval(Duration::from_millis(200));

    let meta = download_file(
        &[handle_a.local_addr],
        empty_hash,
        &empty_out,
        Duration::from_secs(3),
        None,
    )
    .await
    .unwrap();
    assert_eq!(meta.file_size, 0);
    assert_eq!(meta.blocks, 0);
    assert_eq!(fs::read(&empty_out).unwrap(), b"");

    // Requesting an unknown hash times out cleanly without leaving partial files
    let missing_out = dir.join("missing.bin");
    let bogus_hash = FileHash([0x99; 20]);
    let err = download_file(
        &[handle_a.local_addr],
        bogus_hash,
        &missing_out,
        Duration::from_millis(350),
        None,
    )
    .await
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::TimedOut);
    assert!(!missing_out.exists());
    assert!(!dir.join("missing.bin.gtor.part").exists());

    handle_a.stop().await;
    fs::remove_dir_all(&dir).unwrap();
}

struct ChildGuard(std::process::Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn cli_seed_node_get_status_e2e() {
    let dir = temp_dir("cli");
    let data_a = dir.join("data_a");
    let data_b = dir.join("data_b");
    let src_path = dir.join("cli_sample.bin");
    let out_path = dir.join("cli_received.bin");

    let payload: Vec<u8> = (0..(BLOCK_SIZE + 333))
        .map(|i| ((i * 17 + 3) % 256) as u8)
        .collect();
    fs::write(&src_path, &payload).unwrap();
    let expected_hash = compute_file_hash(&src_path).unwrap().to_hex();

    let bin = env!("CARGO_BIN_EXE_gossip-torrent");

    // 1. `gtor seed` registers the file into data_a
    let seed_out = std::process::Command::new(bin)
        .args([
            "seed",
            src_path.to_str().unwrap(),
            "--data-dir",
            data_a.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        seed_out.status.success(),
        "seed failed: {}",
        String::from_utf8_lossy(&seed_out.stderr)
    );
    let seed_stdout = String::from_utf8_lossy(&seed_out.stdout);
    assert!(seed_stdout.contains(&expected_hash));

    // 2. Pick a free local port, then launch `gtor node`
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let addr = format!("127.0.0.1:{port}");

    let child = std::process::Command::new(bin)
        .args(["node", "--listen", &addr, "--data-dir", data_a.to_str().unwrap()])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let _guard = ChildGuard(child);

    // Wait for node TCP port to come up
    let mut ready = false;
    for _ in 0..40 {
        if std::net::TcpStream::connect(&addr).is_ok() {
            ready = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(ready, "node failed to start listening on {addr}");

    // 3. `gtor get` downloads from the running node
    let get_out = std::process::Command::new(bin)
        .args([
            "get",
            &expected_hash,
            out_path.to_str().unwrap(),
            "--peer",
            &addr,
            "--data-dir",
            data_b.to_str().unwrap(),
            "--timeout",
            "5",
        ])
        .output()
        .unwrap();
    assert!(
        get_out.status.success(),
        "get failed: {}",
        String::from_utf8_lossy(&get_out.stderr)
    );
    assert_eq!(fs::read(&out_path).unwrap(), payload);

    // 4. `gtor status` lists learned peer and downloaded file in data_b
    let status_out = std::process::Command::new(bin)
        .args(["status", "--data-dir", data_b.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(status_out.status.success());
    let status_stdout = String::from_utf8_lossy(&status_out.stdout);
    assert!(status_stdout.contains(&addr));
    assert!(status_stdout.contains(&expected_hash));

    drop(_guard);
    fs::remove_dir_all(&dir).unwrap();
}

#[async_std::test]
async fn path_benchmark_selects_fastest_indirect_over_throttled_direct() {
    let dir = temp_dir("bench_indirect");
    let src_path = dir.join("big.bin");
    let out_path = dir.join("out.bin");

    let payload: Vec<u8> = (0..(BLOCK_SIZE * 4 + 100))
        .map(|i| ((i * 13 + 5) % 256) as u8)
        .collect();
    fs::write(&src_path, &payload).unwrap();
    let expected_hash = compute_file_hash(&src_path).unwrap();

    let node_a = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        None,
        vec![],
        vec![src_path],
    )
    .await
    .unwrap();
    let handle_a = node_a.spawn_with_gossip_interval(Duration::from_millis(80));

    // Fast bridge node B knows A
    let node_b = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        None,
        vec![handle_a.local_addr],
        vec![],
    )
    .await
    .unwrap();
    let handle_b = node_b.spawn_with_gossip_interval(Duration::from_millis(80));

    for _ in 0..30 {
        if !handle_b
            .state
            .gossip
            .read()
            .await
            .seeders_for_hash(&expected_hash)
            .is_empty()
        {
            break;
        }
        task::sleep(Duration::from_millis(40)).await;
    }

    // Throttle direct link to A (64 KiB/s) so indirect via B is measurably faster
    let mut limiters = HashMap::new();
    limiters.insert(
        handle_a.local_addr,
        Arc::new(BandwidthLimiter::new(Some(64 * 1024))),
    );

    let outcome = download_file_with_options(
        &[handle_b.local_addr],
        expected_hash,
        &out_path,
        DownloadOptions {
            timeout: Duration::from_secs(10),
            allow_direct: true,
            max_indirect_paths: 3,
            probe_bytes: 32 * 1024,
            requested_relay_bps: 0,
            link_limiters: limiters,
        },
        None,
    )
    .await
    .unwrap();

    assert_eq!(
        outcome.selected_paths[0].path,
        PathSpec::indirect(vec![handle_b.local_addr, handle_a.local_addr])
    );
    assert_eq!(fs::read(&out_path).unwrap(), payload);

    handle_b.stop().await;
    handle_a.stop().await;
    fs::remove_dir_all(&dir).unwrap();
}

#[async_std::test]
async fn path_benchmark_selects_direct_over_throttled_indirect() {
    let dir = temp_dir("bench_direct");
    let src_path = dir.join("fast.bin");
    let out_path = dir.join("out.bin");

    let payload: Vec<u8> = (0..(BLOCK_SIZE * 3 + 77))
        .map(|i| ((i * 7 + 11) % 256) as u8)
        .collect();
    fs::write(&src_path, &payload).unwrap();
    let expected_hash = compute_file_hash(&src_path).unwrap();

    let node_a = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        None,
        vec![],
        vec![src_path],
    )
    .await
    .unwrap();
    let handle_a = node_a.spawn_with_gossip_interval(Duration::from_millis(80));

    // Bridge B is throttled to 64 KiB/s
    let node_b = GtorNode::bind_with_config(NodeConfig {
        listen_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        bootstrap_peers: vec![handle_a.local_addr],
        max_bandwidth_bps: Some(64 * 1024),
        default_relay_circuit_bps: 32 * 1024,
        ..Default::default()
    })
    .await
    .unwrap();
    let handle_b = node_b.spawn_with_gossip_interval(Duration::from_millis(80));

    for _ in 0..30 {
        if !handle_b
            .state
            .gossip
            .read()
            .await
            .seeders_for_hash(&expected_hash)
            .is_empty()
        {
            break;
        }
        task::sleep(Duration::from_millis(40)).await;
    }

    let outcome = download_file_with_options(
        &[handle_b.local_addr],
        expected_hash,
        &out_path,
        DownloadOptions {
            timeout: Duration::from_secs(10),
            allow_direct: true,
            max_indirect_paths: 3,
            probe_bytes: 32 * 1024,
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();

    assert_eq!(
        outcome.selected_paths[0].path,
        PathSpec::direct(handle_a.local_addr)
    );
    assert_eq!(fs::read(&out_path).unwrap(), payload);

    handle_b.stop().await;
    handle_a.stop().await;
    fs::remove_dir_all(&dir).unwrap();
}

#[async_std::test]
async fn bridge_drops_excess_relays_on_bandwidth_pressure_and_fails_over() {
    let dir = temp_dir("bw_pressure");
    let src_path = dir.join("streamed.bin");
    let out1 = dir.join("out1.bin");
    let out2 = dir.join("out2.bin");

    // 16 blocks = 256 KiB so transfers take ~1s at 200 KiB/s, giving time for mid-transfer drop
    let payload: Vec<u8> = (0..(BLOCK_SIZE * 16))
        .map(|i| ((i * 29 + 3) % 256) as u8)
        .collect();
    fs::write(&src_path, &payload).unwrap();
    let expected_hash = compute_file_hash(&src_path).unwrap();

    let node_a = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        None,
        vec![],
        vec![src_path],
    )
    .await
    .unwrap();
    let handle_a = node_a.spawn_with_gossip_interval(Duration::from_millis(80));

    // Primary bridge B starts at 300 KiB/s (fits 2 relays @ 100 KiB/s each)
    let node_b = GtorNode::bind_with_config(NodeConfig {
        listen_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        bootstrap_peers: vec![handle_a.local_addr],
        max_bandwidth_bps: Some(300 * 1024),
        default_relay_circuit_bps: 100 * 1024,
        ..Default::default()
    })
    .await
    .unwrap();
    let handle_b = node_b.spawn_with_gossip_interval(Duration::from_millis(80));

    // Backup bridge B2 (rate-limited at 48 KiB/s on client link so B is strictly preferred first)
    let node_b2 = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        None,
        vec![handle_a.local_addr],
        vec![],
    )
    .await
    .unwrap();
    let handle_b2 = node_b2.spawn_with_gossip_interval(Duration::from_millis(80));

    for _ in 0..30 {
        let b_ok = !handle_b
            .state
            .gossip
            .read()
            .await
            .seeders_for_hash(&expected_hash)
            .is_empty();
        let b2_ok = !handle_b2
            .state
            .gossip
            .read()
            .await
            .seeders_for_hash(&expected_hash)
            .is_empty();
        if b_ok && b2_ok {
            break;
        }
        task::sleep(Duration::from_millis(40)).await;
    }

    let mut limiters = HashMap::new();
    limiters.insert(
        handle_b2.local_addr,
        Arc::new(BandwidthLimiter::new(Some(48 * 1024))),
    );

    let opts1 = DownloadOptions {
        timeout: Duration::from_secs(20),
        allow_direct: false,
        max_indirect_paths: 2,
        probe_bytes: 8 * 1024,
        requested_relay_bps: 100 * 1024,
        link_limiters: limiters.clone(),
    };
    let opts2 = opts1.clone();

    let b_addr = handle_b.local_addr;
    let b2_addr = handle_b2.local_addr;
    let t1 = task::spawn(async move {
        download_file_with_options(&[b_addr, b2_addr], expected_hash, &out1, opts1, None).await
    });
    let t2 = task::spawn(async move {
        download_file_with_options(&[b_addr, b2_addr], expected_hash, &out2, opts2, None).await
    });

    // Wait until both relays are actively running on Bridge B and probes on B2 have finished
    let mut both_active = false;
    for _ in 0..50 {
        if handle_b.state.relays.active_relay_count().await == 2 {
            both_active = true;
            break;
        }
        task::sleep(Duration::from_millis(25)).await;
    }
    assert!(both_active, "expected 2 active relay circuits on bridge B");
    task::sleep(Duration::from_millis(250)).await;

    // Shrink B's available bandwidth to 120 KiB/s -> drops 1 of the 2 circuits, keeps 1 alive!
    let dropped = handle_b.state.relays.set_max_bandwidth(Some(120 * 1024)).await;
    assert_eq!(dropped, 1);

    let res1 = t1.await.unwrap();
    let res2 = t2.await.unwrap();
    assert_eq!(fs::read(dir.join("out1.bin")).unwrap(), payload);
    assert_eq!(fs::read(dir.join("out2.bin")).unwrap(), payload);

    // Exactly one of the two downloads should have received LackOfBandwidth close from B and failed over
    let all_closes: Vec<_> = res1
        .relay_closes
        .iter()
        .chain(res2.relay_closes.iter())
        .collect();
    assert!(
        all_closes
            .iter()
            .any(|(_, c)| c.reason == RelayCloseReason::LackOfBandwidth),
        "expected downloader to receive LackOfBandwidth close signal: {:?}",
        all_closes
    );

    // Seeder A must also have received the LackOfBandwidth close signal from bridge B
    let seeder_closes = handle_a.state.relay_close_events_snapshot().await;
    assert!(
        seeder_closes
            .iter()
            .any(|c| c.reason == RelayCloseReason::LackOfBandwidth),
        "expected seeder A to receive LackOfBandwidth close signal: {:?}",
        seeder_closes
    );

    handle_b2.stop().await;
    handle_b.stop().await;
    handle_a.stop().await;
    fs::remove_dir_all(&dir).unwrap();
}

#[async_std::test]
async fn bridge_preempts_relay_when_sharing_local_file_with_another_node() {
    let dir = temp_dir("preempt_local");
    let file_a = dir.join("file_a.bin");
    let file_b = dir.join("file_b.bin");
    let out_a = dir.join("out_a.bin");
    let out_b = dir.join("out_b.bin");

    let payload_a: Vec<u8> = (0..(BLOCK_SIZE * 14))
        .map(|i| ((i * 19 + 1) % 256) as u8)
        .collect();
    let payload_b: Vec<u8> = (0..(BLOCK_SIZE * 3 + 42))
        .map(|i| ((i * 23 + 9) % 256) as u8)
        .collect();
    fs::write(&file_a, &payload_a).unwrap();
    fs::write(&file_b, &payload_b).unwrap();
    let hash_a = compute_file_hash(&file_a).unwrap();
    let hash_b = compute_file_hash(&file_b).unwrap();

    // Seeder A seeds file_a
    let node_a = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        None,
        vec![],
        vec![file_a],
    )
    .await
    .unwrap();
    let handle_a = node_a.spawn_with_gossip_interval(Duration::from_millis(80));

    // Bridge B seeds file_b, has 200 KiB/s total capacity, relays @ 100 KiB/s, and reserves 150 KiB/s when sharing file_b
    let node_b = GtorNode::bind_with_config(NodeConfig {
        listen_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        bootstrap_peers: vec![handle_a.local_addr],
        seed_files: vec![file_b],
        max_bandwidth_bps: Some(200 * 1024),
        default_relay_circuit_bps: 100 * 1024,
        local_share_reserve_bps: Some(150 * 1024),
        ..Default::default()
    })
    .await
    .unwrap();
    let handle_b = node_b.spawn_with_gossip_interval(Duration::from_millis(80));

    // Alternate bridge B2 knows A
    let node_b2 = GtorNode::bind(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        None,
        None,
        vec![handle_a.local_addr],
        vec![],
    )
    .await
    .unwrap();
    let handle_b2 = node_b2.spawn_with_gossip_interval(Duration::from_millis(80));

    for _ in 0..30 {
        let b_ok = !handle_b
            .state
            .gossip
            .read()
            .await
            .seeders_for_hash(&hash_a)
            .is_empty();
        let b2_ok = !handle_b2
            .state
            .gossip
            .read()
            .await
            .seeders_for_hash(&hash_a)
            .is_empty();
        if b_ok && b2_ok {
            break;
        }
        task::sleep(Duration::from_millis(40)).await;
    }

    // Downloader C prefers B initially (B2 throttled to 90 KiB/s on client side)
    let mut limiters = HashMap::new();
    limiters.insert(
        handle_b2.local_addr,
        Arc::new(BandwidthLimiter::new(Some(90 * 1024))),
    );

    let b_addr = handle_b.local_addr;
    let b2_addr = handle_b2.local_addr;
    let out_a_clone = out_a.clone();
    let dl_c = task::spawn(async move {
        download_file_with_options(
            &[b_addr, b2_addr],
            hash_a,
            &out_a_clone,
            DownloadOptions {
                timeout: Duration::from_secs(15),
                allow_direct: false,
                max_indirect_paths: 2,
                probe_bytes: 16 * 1024,
                requested_relay_bps: 100 * 1024,
                link_limiters: limiters,
            },
            None,
        )
        .await
    });

    // Wait for C's relay circuit to become active on Bridge B
    let mut relay_active = false;
    for _ in 0..40 {
        if handle_b.state.relays.active_relay_count().await >= 1 {
            relay_active = true;
            break;
        }
        task::sleep(Duration::from_millis(25)).await;
    }
    assert!(relay_active, "expected active relay on bridge B");

    // Peer D now downloads file_b directly from Bridge B -> preempts B's relay for local sharing!
    let outcome_d = download_file_with_options(
        &[b_addr],
        hash_b,
        &out_b,
        DownloadOptions {
            timeout: Duration::from_secs(10),
            allow_direct: true,
            max_indirect_paths: 0,
            probe_bytes: 8 * 1024,
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(outcome_d.meta.file_size, payload_b.len() as u64);
    assert_eq!(fs::read(&out_b).unwrap(), payload_b);

    let outcome_c = dl_c.await.unwrap();
    assert_eq!(fs::read(&out_a).unwrap(), payload_a);

    assert!(
        outcome_c
            .relay_closes
            .iter()
            .any(|(_, c)| c.reason == RelayCloseReason::PreemptedForLocalShare),
        "expected downloader C to receive PreemptedForLocalShare signal: {:?}",
        outcome_c.relay_closes
    );

    let seeder_closes = handle_a.state.relay_close_events_snapshot().await;
    assert!(
        seeder_closes
            .iter()
            .any(|c| c.reason == RelayCloseReason::PreemptedForLocalShare),
        "expected seeder A to receive PreemptedForLocalShare signal: {:?}",
        seeder_closes
    );

    handle_b2.stop().await;
    handle_b.stop().await;
    handle_a.stop().await;
    fs::remove_dir_all(&dir).unwrap();
}
