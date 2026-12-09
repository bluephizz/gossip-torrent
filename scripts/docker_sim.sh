#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE_NAME="gtor-sim:latest"
NET_NAME="gtor-sim-net"
SUBNET="172.28.0.0/24"
REPORT_DIR="${ROOT_DIR}/reports"
TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
REPORT_FILE="${REPORT_DIR}/traffic_report_${TIMESTAMP}.md"
LATEST_LINK="${REPORT_DIR}/latest_report.md"
TMP_WORK="$(mktemp -d)"

IP_SEEDER="172.28.0.10"
IP_BRIDGE1="172.28.0.20"
IP_BRIDGE2="172.28.0.21"
IP_CLIENT1="172.28.0.30"
IP_PEER2="172.28.0.31"
PORT="8899"

CONTAINERS=(gtor-seeder gtor-bridge1 gtor-bridge2 gtor-client1 gtor-peer2)

cleanup() {
    local rc=$?
    for c in "${CONTAINERS[@]}"; do
        docker rm -f "$c" >/dev/null 2>&1 || true
    done
    docker network rm "$NET_NAME" >/dev/null 2>&1 || true
    rm -rf "$TMP_WORK"
    exit "$rc"
}
trap cleanup EXIT

mkdir -p "$REPORT_DIR"

log() {
    printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"
}

exec_in() {
    local container="$1"
    shift
    docker exec "$container" /bin/sh -c "$*"
}

iface_stats() {
    local container="$1"
    exec_in "$container" 'printf "%s %s\n" "$(cat /sys/class/net/eth0/statistics/rx_bytes)" "$(cat /sys/class/net/eth0/statistics/tx_bytes)"'
}

start_tcpdump() {
    local container="$1"
    local pcap_path="$2"
    exec_in "$container" "rm -f ${pcap_path} /tmp/tcpdump.pid && nohup tcpdump -i eth0 -n -q -U -w ${pcap_path} 'tcp port ${PORT}' >/dev/null 2>&1 & echo \$! > /tmp/tcpdump.pid"
}

stop_tcpdump() {
    local container="$1"
    exec_in "$container" '
        if [ -f /tmp/tcpdump.pid ]; then
            pid="$(cat /tmp/tcpdump.pid)"
            kill -INT "$pid" 2>/dev/null || true
            for _ in $(seq 1 20); do
                kill -0 "$pid" 2>/dev/null || break
                sleep 0.1
            done
        fi
    '
}

summarize_pcap() {
    local container="$1"
    local pcap_path="$2"
    exec_in "$container" "
        if [ ! -s '${pcap_path}' ]; then
            echo '| (no packets captured) | 0 | 0 |'
            exit 0
        fi
        tcpdump -nn -q -r '${pcap_path}' 2>/dev/null | awk '
        {
            # Typical line: HH:MM:SS.us IP src.sport > dst.dport: tcp LEN
            src = \$3; dst = \$5; bytes = \$NF + 0;
            sub(/\\.[0-9]+\$/, \"\", src);
            sub(/\\.[0-9]+:\$/, \"\", dst);
            key = src \" -> \" dst;
            pkts[key] += 1;
            tot[key] += bytes;
        }
        END {
            if (length(pkts) == 0) {
                print \"| (no TCP payload packets) | 0 | 0 |\";
            } else {
                for (k in pkts) {
                    printf \"| \`%s\` | %d | %d |\\n\", k, pkts[k], tot[k];
                }
            }
        }' | sort
    "
}

apply_seeder_tc_throttled_direct() {
    exec_in gtor-seeder "
        tc qdisc del dev eth0 root 2>/dev/null || true
        tc qdisc add dev eth0 root handle 1: htb default 99
        tc class add dev eth0 parent 1: classid 1:1 htb rate 100mbit
        # Slow direct link to client1 (350 kbit/s, 60ms +/- 10ms)
        tc class add dev eth0 parent 1:1 classid 1:10 htb rate 350kbit ceil 350kbit
        tc qdisc add dev eth0 parent 1:10 handle 10: netem delay 60ms 10ms
        tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst ${IP_CLIENT1}/32 flowid 1:10
        # Fast link to bridge1 (12 mbit/s, 4ms)
        tc class add dev eth0 parent 1:1 classid 1:20 htb rate 12mbit ceil 12mbit
        tc qdisc add dev eth0 parent 1:20 handle 20: netem delay 4ms
        tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst ${IP_BRIDGE1}/32 flowid 1:20
        # Medium link to bridge2 (1000 kbit/s, 20ms)
        tc class add dev eth0 parent 1:1 classid 1:30 htb rate 1000kbit ceil 1000kbit
        tc qdisc add dev eth0 parent 1:30 handle 30: netem delay 20ms
        tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst ${IP_BRIDGE2}/32 flowid 1:30
        tc class add dev eth0 parent 1:1 classid 1:99 htb rate 100mbit
    "
    exec_in gtor-client1 "
        tc qdisc del dev eth0 root 2>/dev/null || true
        tc qdisc add dev eth0 root handle 1: htb default 99
        tc class add dev eth0 parent 1: classid 1:1 htb rate 100mbit
        tc class add dev eth0 parent 1:1 classid 1:10 htb rate 350kbit ceil 350kbit
        tc qdisc add dev eth0 parent 1:10 handle 10: netem delay 60ms 10ms
        tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst ${IP_SEEDER}/32 flowid 1:10
        tc class add dev eth0 parent 1:1 classid 1:99 htb rate 100mbit
    "
    exec_in gtor-bridge1 "
        tc qdisc del dev eth0 root 2>/dev/null || true
        tc qdisc add dev eth0 root netem delay 4ms rate 8mbit
    "
    exec_in gtor-bridge2 "
        tc qdisc del dev eth0 root 2>/dev/null || true
        tc qdisc add dev eth0 root netem delay 25ms loss 0.5% rate 900kbit
    "
}

apply_tc_fast_direct() {
    exec_in gtor-seeder "
        tc qdisc del dev eth0 root 2>/dev/null || true
        tc qdisc add dev eth0 root handle 1: htb default 99
        tc class add dev eth0 parent 1: classid 1:1 htb rate 100mbit
        # Fast direct link to client1 (25 mbit/s, 2ms)
        tc class add dev eth0 parent 1:1 classid 1:10 htb rate 25mbit ceil 25mbit
        tc qdisc add dev eth0 parent 1:10 handle 10: netem delay 2ms
        tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst ${IP_CLIENT1}/32 flowid 1:10
        # Throttled bridge paths
        tc class add dev eth0 parent 1:1 classid 1:20 htb rate 1200kbit ceil 1200kbit
        tc qdisc add dev eth0 parent 1:20 handle 20: netem delay 20ms
        tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst ${IP_BRIDGE1}/32 flowid 1:20
        tc class add dev eth0 parent 1:1 classid 1:30 htb rate 600kbit ceil 600kbit
        tc qdisc add dev eth0 parent 1:30 handle 30: netem delay 35ms
        tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst ${IP_BRIDGE2}/32 flowid 1:30
        tc class add dev eth0 parent 1:1 classid 1:99 htb rate 100mbit
    "
    exec_in gtor-client1 "
        tc qdisc del dev eth0 root 2>/dev/null || true
        tc qdisc add dev eth0 root handle 1: htb default 99
        tc class add dev eth0 parent 1: classid 1:1 htb rate 100mbit
        tc class add dev eth0 parent 1:1 classid 1:10 htb rate 25mbit ceil 25mbit
        tc qdisc add dev eth0 parent 1:10 handle 10: netem delay 2ms
        tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst ${IP_SEEDER}/32 flowid 1:10
        tc class add dev eth0 parent 1:1 classid 1:99 htb rate 100mbit
    "
    exec_in gtor-bridge1 "
        tc qdisc del dev eth0 root 2>/dev/null || true
        tc qdisc add dev eth0 root netem delay 20ms rate 1200kbit
    "
    exec_in gtor-bridge2 "
        tc qdisc del dev eth0 root 2>/dev/null || true
        tc qdisc add dev eth0 root netem delay 35ms rate 600kbit
    "
}

log "Building Docker image ${IMAGE_NAME}..."
docker build -f "${ROOT_DIR}/scripts/Dockerfile" -t "$IMAGE_NAME" "$ROOT_DIR"

log "Creating Docker bridge network ${NET_NAME} (${SUBNET})..."
docker network rm "$NET_NAME" >/dev/null 2>&1 || true
docker network create --driver bridge --subnet "$SUBNET" "$NET_NAME" >/dev/null

start_container() {
    local name="$1"
    local ip="$2"
    docker rm -f "$name" >/dev/null 2>&1 || true
    docker run -d \
        --name "$name" \
        --hostname "$name" \
        --network "$NET_NAME" \
        --ip "$ip" \
        --cap-add=NET_ADMIN \
        --entrypoint /bin/sh \
        "$IMAGE_NAME" -c "sleep infinity" >/dev/null
}

log "Starting 5 simulated node containers..."
start_container gtor-seeder  "$IP_SEEDER"
start_container gtor-bridge1 "$IP_BRIDGE1"
start_container gtor-bridge2 "$IP_BRIDGE2"
start_container gtor-client1 "$IP_CLIENT1"
start_container gtor-peer2   "$IP_PEER2"

log "Generating test files and registering seeds..."
exec_in gtor-seeder "
    mkdir -p /data /files
    dd if=/dev/urandom of=/files/payload_a.bin bs=1024 count=512 status=none
    dd if=/dev/urandom of=/files/payload_b.bin bs=1024 count=256 status=none
    gtor seed /files/payload_a.bin --data-dir /data > /tmp/seed_a.txt
    gtor seed /files/payload_b.bin --data-dir /data > /tmp/seed_b.txt
"
HASH_A="$(exec_in gtor-seeder "awk '/Hash:/ {print \$2}' /tmp/seed_a.txt")"
HASH_B="$(exec_in gtor-seeder "awk '/Hash:/ {print \$2}' /tmp/seed_b.txt")"

exec_in gtor-bridge1 "
    mkdir -p /data /files
    dd if=/dev/urandom of=/files/bridge_file.bin bs=1024 count=192 status=none
    gtor seed /files/bridge_file.bin --data-dir /data > /tmp/seed_bridge.txt
"
HASH_BRIDGE="$(exec_in gtor-bridge1 "awk '/Hash:/ {print \$2}' /tmp/seed_bridge.txt")"

log "Test hashes: payload_a=${HASH_A}, payload_b=${HASH_B}, bridge_file=${HASH_BRIDGE}"

log "Applying initial tc HTB + netem throttling (slow direct, fast bridge1)..."
apply_seeder_tc_throttled_direct

log "Starting gtor nodes (seeder, bridge1, bridge2, client1)..."
exec_in gtor-seeder  "nohup gtor node --listen ${IP_SEEDER}:${PORT} --advertise ${IP_SEEDER}:${PORT} --data-dir /data > /tmp/node.log 2>&1 &"
exec_in gtor-bridge1 "nohup gtor node --listen ${IP_BRIDGE1}:${PORT} --advertise ${IP_BRIDGE1}:${PORT} --data-dir /data --peer ${IP_SEEDER}:${PORT} > /tmp/node.log 2>&1 &"
exec_in gtor-bridge2 "nohup gtor node --listen ${IP_BRIDGE2}:${PORT} --advertise ${IP_BRIDGE2}:${PORT} --data-dir /data --peer ${IP_SEEDER}:${PORT} > /tmp/node.log 2>&1 &"
exec_in gtor-client1 "mkdir -p /data /downloads && nohup gtor node --listen ${IP_CLIENT1}:${PORT} --advertise ${IP_CLIENT1}:${PORT} --data-dir /data --peer ${IP_BRIDGE1}:${PORT} > /tmp/node.log 2>&1 &"

log "Scenario 1: Waiting for multi-hop gossip convergence on client1 (bootstrapped only to bridge1)..."
CONVERGED="no"
for _ in $(seq 1 30); do
    STATUS_OUT="$(exec_in gtor-client1 "gtor status --data-dir /data")"
    if echo "$STATUS_OUT" | grep -q "${IP_SEEDER}:${PORT}" && echo "$STATUS_OUT" | grep -q "${IP_BRIDGE2}:${PORT}"; then
        CONVERGED="yes"
        break
    fi
    sleep 0.5
done
S1_STATUS="$(exec_in gtor-client1 "gtor status --data-dir /data")"
log "Scenario 1 converged=${CONVERGED}"
# Stop client1's daemon so client1's gtor get does not use itself as a relay hop in Scenarios 2-4
exec_in gtor-client1 "pkill -x gtor >/dev/null 2>&1 || true; mkdir -p /client_data"

# ---------- Scenario 2: Throttled Direct vs Fast Indirect ----------
log "Scenario 2: Benchmarking paths & downloading 512 KiB payload_a.bin (throttled direct vs fast bridge1)..."
read -r C1_RX_0 C1_TX_0 <<< "$(iface_stats gtor-client1)"
read -r S_RX_0 S_TX_0   <<< "$(iface_stats gtor-seeder)"
read -r B1_RX_0 B1_TX_0 <<< "$(iface_stats gtor-bridge1)"
read -r B2_RX_0 B2_TX_0 <<< "$(iface_stats gtor-bridge2)"

start_tcpdump gtor-client1 /tmp/s2_client.pcap
start_tcpdump gtor-seeder  /tmp/s2_seeder.pcap

T_START=$(date +%s%3N)
S2_GET_OUT="$(exec_in gtor-client1 "gtor get ${HASH_A} /downloads/s2_payload_a.bin --peer ${IP_BRIDGE1}:${PORT} --peer ${IP_BRIDGE2}:${PORT} --data-dir /client_data --timeout 30 --probe-bytes 32768")"
T_END=$(date +%s%3N)
S2_MS=$((T_END - T_START))

stop_tcpdump gtor-client1
stop_tcpdump gtor-seeder

read -r C1_RX_1 C1_TX_1 <<< "$(iface_stats gtor-client1)"
read -r S_RX_1 S_TX_1   <<< "$(iface_stats gtor-seeder)"
read -r B1_RX_1 B1_TX_1 <<< "$(iface_stats gtor-bridge1)"
read -r B2_RX_1 B2_TX_1 <<< "$(iface_stats gtor-bridge2)"

S2_CLIENT_FLOWS="$(summarize_pcap gtor-client1 /tmp/s2_client.pcap)"
S2_SEEDER_FLOWS="$(summarize_pcap gtor-seeder /tmp/s2_seeder.pcap)"
S2_SEEDER_TC="$(exec_in gtor-seeder "tc -s class show dev eth0")"

# ---------- Scenario 3: Fast Direct vs Throttled Indirect ----------
log "Scenario 3: Switching tc profile (fast direct 25mbit, throttled bridges) and downloading 256 KiB payload_b.bin..."
apply_tc_fast_direct

start_tcpdump gtor-client1 /tmp/s3_client.pcap
start_tcpdump gtor-seeder  /tmp/s3_seeder.pcap

T_START=$(date +%s%3N)
S3_GET_OUT="$(exec_in gtor-client1 "gtor get ${HASH_B} /downloads/s3_payload_b.bin --peer ${IP_BRIDGE1}:${PORT} --peer ${IP_BRIDGE2}:${PORT} --data-dir /client_data --timeout 30 --probe-bytes 32768")"
T_END=$(date +%s%3N)
S3_MS=$((T_END - T_START))

stop_tcpdump gtor-client1
stop_tcpdump gtor-seeder

S3_CLIENT_FLOWS="$(summarize_pcap gtor-client1 /tmp/s3_client.pcap)"
S3_SEEDER_FLOWS="$(summarize_pcap gtor-seeder /tmp/s3_seeder.pcap)"

# ---------- Scenario 4: Bridge Preemption & Mid-Transfer Failover ----------
log "Scenario 4: Testing bridge preemption (PreemptedForLocalShare) & failover..."
apply_seeder_tc_throttled_direct
# Restart bridge1 with --max-bandwidth 240000 (240 KB/s) so local file share preempts its relay
exec_in gtor-bridge1 "pkill -x gtor >/dev/null 2>&1 || true; sleep 0.3; nohup gtor node --listen ${IP_BRIDGE1}:${PORT} --advertise ${IP_BRIDGE1}:${PORT} --data-dir /data --peer ${IP_SEEDER}:${PORT} --max-bandwidth 240000 > /tmp/node_preempt.log 2>&1 &"
sleep 1.0

# Throttle bridge2 slightly more on bridge2's own egress so bridge1 wins initial probe
exec_in gtor-bridge2 "tc qdisc del dev eth0 root 2>/dev/null || true; tc qdisc add dev eth0 root netem delay 40ms rate 650kbit"

start_tcpdump gtor-client1 /tmp/s4_client.pcap
start_tcpdump gtor-bridge1 /tmp/s4_bridge1.pcap

# Start client1 download in background (--no-direct forces bridge selection so preemption is cleanly observed)
exec_in gtor-client1 "rm -f /tmp/s4_get.log /tmp/s4_get.rc /downloads/s4_payload_a.bin && (gtor get ${HASH_A} /downloads/s4_payload_a.bin --peer ${IP_BRIDGE1}:${PORT} --peer ${IP_BRIDGE2}:${PORT} --data-dir /client_data --no-direct --timeout 45 --probe-bytes 16384 > /tmp/s4_get.log 2>&1; echo \$? > /tmp/s4_get.rc) &"

# Wait briefly for client1 probe + start relaying via bridge1, then trigger peer2 local file download from bridge1
sleep 0.9
T_START=$(date +%s%3N)
S4_PEER2_OUT="$(exec_in gtor-peer2 "mkdir -p /data /downloads && gtor get ${HASH_BRIDGE} /downloads/bridge_file.bin --peer ${IP_BRIDGE1}:${PORT} --data-dir /data --timeout 20 --probe-bytes 8192")"

# Wait for client1 failover download to complete
for _ in $(seq 1 90); do
    if exec_in gtor-client1 "test -f /tmp/s4_get.rc"; then
        break
    fi
    sleep 0.5
done
T_END=$(date +%s%3N)
S4_MS=$((T_END - T_START))

stop_tcpdump gtor-client1
stop_tcpdump gtor-bridge1

S4_RC="$(exec_in gtor-client1 "cat /tmp/s4_get.rc 2>/dev/null || echo 1")"
S4_GET_OUT="$(exec_in gtor-client1 "cat /tmp/s4_get.log 2>/dev/null || true")"
S4_CLIENT_FLOWS="$(summarize_pcap gtor-client1 /tmp/s4_client.pcap)"
S4_BRIDGE1_FLOWS="$(summarize_pcap gtor-bridge1 /tmp/s4_bridge1.pcap)"

# ---------- Generate Markdown Traffic Report ----------
log "Writing traffic flow report to ${REPORT_FILE}..."

cat > "$REPORT_FILE" <<EOF
# gossip-torrent Docker Network Throttling & Traffic Flow Report

- **Generated**: $(date -u +"%Y-%m-%d %H:%M:%S UTC")
- **Docker Network**: \`${NET_NAME}\` (\`${SUBNET}\`)
- **Test Payloads**:
  - \`payload_a.bin\`: \`512 KiB\` (32 blocks) — SHA-1 \`${HASH_A}\`
  - \`payload_b.bin\`: \`256 KiB\` (16 blocks) — SHA-1 \`${HASH_B}\`
  - \`bridge_file.bin\`: \`192 KiB\` (12 blocks) — SHA-1 \`${HASH_BRIDGE}\`

## Simulated Topology

\`\`\`mermaid
flowchart LR
    S["gtor-seeder (${IP_SEEDER})"]
    B1["gtor-bridge1 (${IP_BRIDGE1})"]
    B2["gtor-bridge2 (${IP_BRIDGE2})"]
    C1["gtor-client1 (${IP_CLIENT1})"]
    P2["gtor-peer2 (${IP_PEER2})"]

    S -- "Direct link (throttled in S2/S4, fast in S3)" --- C1
    S -- "Fast relay leg" --- B1
    B1 -- "Fast relay leg" --- C1
    S -- "Backup relay leg" --- B2
    B2 -- "Backup relay leg" --- C1
    B1 -- "Local share (triggers S4 preemption)" --- P2
\`\`\`

---

## Scenario 1: Multi-Hop Gossip Convergence
- **Bootstrap**: \`gtor-client1\` started with \`--peer ${IP_BRIDGE1}:${PORT}\` only (no direct knowledge of \`seeder\` or \`bridge2\`).
- **Result**: Converged = \`${CONVERGED}\`

\`\`\`text
${S1_STATUS}
\`\`\`

---

## Scenario 2: Path Benchmarking (Throttled Direct vs. Fast Bridge1)
- **Shaping (\`tc\` HTB + netem)**:
  - \`seeder <-> client1\` (Direct): \`350 kbit/s\`, \`60ms ± 10ms\` delay
  - \`seeder <-> bridge1 <-> client1\`: \`12 mbit/s\` / \`8 mbit/s\`, \`4ms\` delay
  - \`seeder <-> bridge2 <-> client1\`: \`1000 kbit/s\` / \`900 kbit/s\`, \`20ms–25ms\` delay, \`0.5%\` loss
- **Download Wall Time**: \`${S2_MS} ms\`

### CLI Output (\`gtor get\`)
\`\`\`text
${S2_GET_OUT}
\`\`\`

### Container Interface Deltas (Scenario 2)
| Container | RX Delta (bytes) | TX Delta (bytes) |
| --- | ---: | ---: |
| \`gtor-client1\` | $((C1_RX_1 - C1_RX_0)) | $((C1_TX_1 - C1_TX_0)) |
| \`gtor-bridge1\` | $((B1_RX_1 - B1_RX_0)) | $((B1_TX_1 - B1_TX_0)) |
| \`gtor-bridge2\` | $((B2_RX_1 - B2_RX_0)) | $((B2_TX_1 - B2_TX_0)) |
| \`gtor-seeder\`  | $((S_RX_1 - S_RX_0))   | $((S_TX_1 - S_TX_0))   |

### Captured TCP Flows on \`gtor-client1\` (Scenario 2)
| Flow (\`src -> dst\`) | Packets | TCP Payload Bytes |
| --- | ---: | ---: |
${S2_CLIENT_FLOWS}

### Captured TCP Flows on \`gtor-seeder\` (Scenario 2)
| Flow (\`src -> dst\`) | Packets | TCP Payload Bytes |
| --- | ---: | ---: |
${S2_SEEDER_FLOWS}

### \`tc -s class\` Counters on \`gtor-seeder\` (After Scenario 2)
\`\`\`text
${S2_SEEDER_TC}
\`\`\`

---

## Scenario 3: Path Benchmarking (Fast Direct vs. Throttled Bridges)
- **Shaping (\`tc\` HTB + netem)**:
  - \`seeder <-> client1\` (Direct): \`25 mbit/s\`, \`2ms\` delay
  - \`bridge1\` path: \`1200 kbit/s\`, \`20ms\` delay
  - \`bridge2\` path: \`600 kbit/s\`, \`35ms\` delay
- **Download Wall Time**: \`${S3_MS} ms\`

### CLI Output (\`gtor get\`)
\`\`\`text
${S3_GET_OUT}
\`\`\`

### Captured TCP Flows on \`gtor-client1\` (Scenario 3)
| Flow (\`src -> dst\`) | Packets | TCP Payload Bytes |
| --- | ---: | ---: |
${S3_CLIENT_FLOWS}

### Captured TCP Flows on \`gtor-seeder\` (Scenario 3)
| Flow (\`src -> dst\`) | Packets | TCP Payload Bytes |
| --- | ---: | ---: |
${S3_SEEDER_FLOWS}

---

## Scenario 4: Bridge Preemption (\`PreemptedForLocalShare\`) & Failover
- **Setup**:
  - \`gtor-bridge1\` restarted with \`--max-bandwidth 240000\` (240 KB/s).
  - \`gtor-client1\` starts downloading \`payload_a.bin\` via \`bridge1\`; \`gtor-peer2\` starts downloading \`bridge_file.bin\` directly from \`bridge1\` mid-transfer.
- **Exit Code**: \`gtor-client1\` exit code = \`${S4_RC}\` (total wait \`${S4_MS} ms\`)

### \`gtor-client1\` Download & Failover Log
\`\`\`text
${S4_GET_OUT}
\`\`\`

### \`gtor-peer2\` Local Share Download Output
\`\`\`text
${S4_PEER2_OUT}
\`\`\`

### Captured TCP Flows on \`gtor-client1\` (Scenario 4)
| Flow (\`src -> dst\`) | Packets | TCP Payload Bytes |
| --- | ---: | ---: |
${S4_CLIENT_FLOWS}

### Captured TCP Flows on \`gtor-bridge1\` (Scenario 4)
| Flow (\`src -> dst\`) | Packets | TCP Payload Bytes |
| --- | ---: | ---: |
${S4_BRIDGE1_FLOWS}
EOF

cp "$REPORT_FILE" "$LATEST_LINK"
log "Done! Report written to:"
log "  ${REPORT_FILE}"
log "  ${LATEST_LINK}"
