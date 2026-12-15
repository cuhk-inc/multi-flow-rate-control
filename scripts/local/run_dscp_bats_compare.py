#!/usr/bin/env python3
"""DSCP Dual-Path (1 -> 16) File Transfer Benchmark: Raw TCP vs Raw UDP vs BATS.

Compares completion time, effective goodput, delivery integrity (SHA-256), and
per-hop / aggregate bandwidth utilization across two disjoint 6-hop paths:
  Path A (DSCP=10 / TOS 0x28): m3001 -> m3002 -> m3003 -> m3004 -> m3008 -> m3012 -> m3016
  Path B (DSCP=12 / TOS 0x30): m3001 -> m3005 -> m3009 -> m3013 -> m3014 -> m3015 -> m3016

Applies identical kernel-level link shaping (default 500 Mbps/path via tc HTB) and
per-hop loss (0% vs n% via tc netem) to Raw TCP, Raw UDP, and BATS alike, records
0.5s per-hop NIC bandwidth time-series from all 12 VMs, pulls all CSV/logs locally,
and renders SVG + HTML Grafana-style charts via plot_dscp_bats_compare.py.

Usage examples:
  # Default 200 MiB full matrix (0% and 1% per-hop loss; 500 Mbps/path)
  python3 scripts/local/run_dscp_bats_compare.py

  # 500 MiB run with 15s pauses between cases for live Grafana screen recording
  BATS_BYTES=524288000 CASE_PAUSE_SEC=15 BATS_TAG=demo_500m \
    python3 scripts/local/run_dscp_bats_compare.py
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import csv
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
PROJECTS_DIR = REPO.parent
APP_DIR = REPO / "apps" / "bats_multipath"
BATS_DIR = PROJECTS_DIR / "bats"
CB_DIR = PROJECTS_DIR / "buffer-management-module"
PLOTTER = Path(__file__).resolve().parent / "plot_dscp_bats_compare.py"

BE0 = os.environ.get("BATS_BE0", "be0")
BE0_BUILD_ROOT = "/home/nclab/bats_lab/bats_multipath_src"
BE0_BATS_BIN = f"{BE0_BUILD_ROOT}/bats_multipath"
BE0_RAW_BIN = f"{BE0_BUILD_ROOT}/raw_dscp_xfer"
REMOTE_DIR = "/home/nclab/bats_multipath"
REMOTE_BATS_BIN = f"{REMOTE_DIR}/bats_multipath"
REMOTE_RAW_BIN = f"{REMOTE_DIR}/raw_dscp_xfer"
REMOTE_DATA = "/tmp/bats_compare_run"

SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=15"]

NODE_MGMT = {
    "m3001": "10.10.10.171",
    "m3002": "10.10.10.172",
    "m3003": "10.10.10.173",
    "m3004": "10.10.10.174",
    "m3005": "10.10.10.175",
    "m3008": "10.10.10.178",
    "m3009": "10.10.10.179",
    "m3012": "10.10.10.182",
    "m3013": "10.10.10.183",
    "m3014": "10.10.10.184",
    "m3015": "10.10.10.185",
    "m3016": "10.10.10.186",
}

PATH_A_RELAYS = [
    ("m3002", 0, "10.1.1.3", "10.1.2.3", 101),
    ("m3003", 0, "10.1.2.3", "10.1.3.3", 102),
    ("m3004", 0, "10.1.3.3", "10.1.4.2", 103),
    ("m3008", 0, "10.1.4.2", "10.2.4.2", 104),
    ("m3012", 0, "10.2.4.2", "10.3.4.2", 105),
]

PATH_B_RELAYS = [
    ("m3005", 1, "10.1.1.2", "10.2.1.2", 201),
    ("m3009", 1, "10.2.1.2", "10.3.1.2", 202),
    ("m3013", 1, "10.3.1.2", "10.4.1.3", 203),
    ("m3014", 1, "10.4.1.3", "10.4.2.3", 204),
    ("m3015", 1, "10.4.2.3", "10.4.3.3", 205),
]

ALL_RELAYS = PATH_A_RELAYS + PATH_B_RELAYS
ALL_NODES = ["m3001"] + [r[0] for r in ALL_RELAYS] + ["m3016"]

# Experiment parameters
FILE_BYTES = int(os.environ.get("BATS_BYTES", str(200 * 1024 * 1024)))  # 200 MiB default
LINK_RATE_MBPS = int(os.environ.get("LINK_RATE_MBPS", "0"))             # 0 = unthrottled (no tc rate cap)
LOSS_PCT = float(os.environ.get("LOSS_PCT", "1"))                       # per-hop % for group B
BATS_K = int(os.environ.get("BATS_K", "512"))
BATS_T = int(os.environ.get("BATS_T", "1370"))
BATS_SEED = os.environ.get("BATS_SEED", "0xb204").strip()
BATS_NO_PRECODE = os.environ.get("BATS_NO_PRECODE", "1") == "1"
BATS_PSI = os.environ.get("BATS_PSI", f"{REMOTE_DIR}/psi_6hop_k512.txt").strip()
BATS_BATCHES_0 = [
    int(x) for x in os.environ.get("BATS_BATCHES_0", "66,70").split(",") if x.strip()
]
BATS_BATCHES_LOSS = [
    int(x) for x in os.environ.get("BATS_BATCHES_LOSS", "70").split(",") if x.strip()
]
# Pacing targets (wire Mbps total across both paths; 0 = unpaced)
BATS_RATE = int(os.environ.get("BATS_RATE", "0"))
BATS_RATE_LOSS = int(os.environ.get("BATS_RATE_LOSS", str(BATS_RATE)))
RAW_UDP_RATE = int(os.environ.get("RAW_UDP_RATE", "0"))
DEST_WORKERS = int(os.environ.get("BATS_DEST_WORKERS", "2"))
# Use /dev/shm on m3016 when file <= 250 MiB to avoid virtual-disk dirty-page stalls
DEST_OUT_DIR = "/dev/shm/bats_cmp_out" if FILE_BYTES <= 250 * 1024 * 1024 else REMOTE_DATA
RING_MB = int(os.environ.get("BATS_RING_MB", "16"))
REORDER_MS = int(os.environ.get("BATS_REORDER_MS", "8"))
END_FLUSH_MS = int(os.environ.get("BATS_END_FLUSH_MS", "30"))
IDLE_SEC = int(os.environ.get("BATS_IDLE", "25"))
CASE_PAUSE_SEC = int(os.environ.get("CASE_PAUSE_SEC", "2"))
SAMPLE_INTERVAL = float(os.environ.get("SAMPLE_INTERVAL", "0.5"))
SKIP_BUILD = os.environ.get("BATS_SKIP_BUILD", "0") == "1"
SKIP_DEPLOY = os.environ.get("BATS_SKIP_DEPLOY", "0") == "1"
CASES_FILTER = {
    x.strip() for x in os.environ.get("CASES", "").split(",") if x.strip()
}

BATS_PORT = 19000
RAW_PORT_A = 19101
RAW_PORT_B = 19102


def run(cmd: list[str], check: bool = True, timeout: int = 300) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout)
    if check and proc.returncode != 0:
        sys.stderr.write("FAIL: " + " ".join(cmd) + "\n")
        sys.stderr.write(proc.stdout[-2000:] + proc.stderr[-2000:])
        raise SystemExit(proc.returncode or 1)
    return proc


def ssh_be0(script: str, check: bool = True, timeout: int = 300) -> subprocess.CompletedProcess[str]:
    return run(["ssh", "-n", *SSH_OPTS, BE0, script], check=check, timeout=timeout)


def ssh_node(node: str, script: str, check: bool = True, timeout: int = 300) -> subprocess.CompletedProcess[str]:
    return run(["ssh", "-n", *SSH_OPTS, node, script], check=check, timeout=timeout)


def parallel_nodes(nodes: list[str], fn) -> dict[str, object]:
    out = {}
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        futs = {n: pool.submit(fn, n) for n in nodes}
        for n, fut in futs.items():
            out[n] = fut.result()
    return out


def field(text: str, key: str) -> str:
    m = re.search(rf"(?:^|\s){re.escape(key)}=([^\s]+)", text)
    return m.group(1) if m else ""


def stop_procs() -> None:
    parallel_nodes(
        ALL_NODES,
        lambda n: ssh_node(
            n,
            "pkill -x bats_multipath >/dev/null 2>&1 || true; "
            "pkill -x raw_dscp_xfer >/dev/null 2>&1 || true; "
            "[ -f /tmp/nic_sampler_mp.pid ] && kill $(cat /tmp/nic_sampler_mp.pid) >/dev/null 2>&1 || true; "
            "rm -f /tmp/nic_sampler_mp.pid",
            check=False,
            timeout=20,
        ),
    )
    time.sleep(0.2)


def sync_and_build() -> None:
    print("[build] sync & compile bats_multipath + raw_dscp_xfer on be0", flush=True)
    ssh_be0(
        f"mkdir -p {BE0_BUILD_ROOT}/app {BE0_BUILD_ROOT}/bats "
        f"{BE0_BUILD_ROOT}/cb/include {BE0_BUILD_ROOT}/cb/src"
    )
    app_files = [
        str(APP_DIR / "bats_multipath.c"),
        str(APP_DIR / "bats_mp_internal.h"),
        str(APP_DIR / "bats_mp_net.c"),
        str(APP_DIR / "bats_mp_precode.c"),
        str(APP_DIR / "bats_mp_source.c"),
        str(APP_DIR / "bats_mp_relay_io.c"),
        str(APP_DIR / "bats_mp_relay.c"),
        str(APP_DIR / "bats_mp_dest.c"),
        str(APP_DIR / "raw_dscp_xfer.c"),
        str(APP_DIR / "psi_default.h"),
        str(APP_DIR / "psi_6hop_k512.txt"),
        str(APP_DIR / "Makefile"),
    ]
    bats_files = [
        str(BATS_DIR / name)
        for name in (
            "bats_internal.h",
            "bats.h",
            "bats_codec.h",
            "psi_builtin.h",
            "field.c",
            "source.c",
            "dest.c",
            "codec.c",
            "psi_opt.c",
            "sim.c",
            "link.c",
            "relay.c",
        )
    ]
    run(["scp", *SSH_OPTS, *app_files, f"{BE0}:{BE0_BUILD_ROOT}/app/"])
    run(["scp", *SSH_OPTS, *bats_files, f"{BE0}:{BE0_BUILD_ROOT}/bats/"])
    run(["scp", *SSH_OPTS, str(CB_DIR / "include" / "circular_buffer.h"), f"{BE0}:{BE0_BUILD_ROOT}/cb/include/"])
    run(["scp", *SSH_OPTS, str(CB_DIR / "src" / "circular_buffer.c"), f"{BE0}:{BE0_BUILD_ROOT}/cb/src/"])
    ssh_be0(
        f"make -C {BE0_BUILD_ROOT}/app "
        f"BATS_DIR={BE0_BUILD_ROOT}/bats CB_DIR={BE0_BUILD_ROOT}/cb "
        f"OUT_DIR={BE0_BUILD_ROOT} BIN={BE0_BATS_BIN} RAW_BIN={BE0_RAW_BIN} clean all",
        timeout=120,
    )


def deploy_binaries() -> None:
    print("[deploy] distribute binaries to 12 VMs", flush=True)
    ips = " ".join(NODE_MGMT[n] for n in ALL_NODES)
    script = f"""set -euo pipefail
KEY=~/.ssh/id_ed25519_bats
OPTS="-i $KEY -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10"
pids=""
for ip in {ips}; do
  (
    ssh $OPTS nclab@$ip "mkdir -p {REMOTE_DIR} {REMOTE_DATA}"
    scp -q $OPTS {BE0_BATS_BIN} {BE0_RAW_BIN} {BE0_BUILD_ROOT}/app/psi_6hop_k512.txt nclab@$ip:{REMOTE_DIR}/
    ssh $OPTS nclab@$ip "chmod +x {REMOTE_BATS_BIN} {REMOTE_RAW_BIN}"
  ) &
  pids="$pids $!"
done
fail=0
for p in $pids; do wait "$p" || fail=1; done
exit $fail
"""
    ssh_be0(script, timeout=120)


def apply_tc(rate_mbps: int, loss_pct: float) -> None:
    """Apply identical per-path HTB rate limit + optional per-hop netem loss."""
    if rate_mbps > 0:
        print(f"[tc] apply rate={rate_mbps}Mbps/path loss={loss_pct}%/hop on 11 forwarding hops", flush=True)
    else:
        print(f"[tc] apply UNTHROTTLED (no rate limit) loss={loss_pct}%/hop on 11 forwarding hops", flush=True)
    offload_cmd = (
        "sudo ethtool -K enp6s19 tso off gso off >/dev/null 2>&1 || true"
        if loss_pct > 0
        else "sudo ethtool -K enp6s19 tso on gso on >/dev/null 2>&1 || true"
    )
    if rate_mbps > 0:
        child_qdisc = (
            f"netem loss {loss_pct}% limit 10000"
            if loss_pct > 0
            else "pfifo limit 10000"
        )
        m3001_script = f"""set -euo pipefail
{offload_cmd}
sudo tc qdisc del dev enp6s19 root 2>/dev/null || true
sudo tc qdisc add dev enp6s19 root handle 1: htb default 30
sudo tc class add dev enp6s19 parent 1: classid 1:10 htb rate {rate_mbps}mbit ceil {rate_mbps}mbit burst 512k cburst 512k
sudo tc class add dev enp6s19 parent 1: classid 1:20 htb rate {rate_mbps}mbit ceil {rate_mbps}mbit burst 512k cburst 512k
sudo tc class add dev enp6s19 parent 1: classid 1:30 htb rate {rate_mbps * 2}mbit ceil {rate_mbps * 2}mbit
sudo tc qdisc add dev enp6s19 parent 1:10 handle 10: {child_qdisc}
sudo tc qdisc add dev enp6s19 parent 1:20 handle 20: {child_qdisc}
sudo tc filter add dev enp6s19 protocol ip parent 1: prio 1 u32 match ip tos 0x28 0xfc flowid 1:10
sudo tc filter add dev enp6s19 protocol ip parent 1: prio 1 u32 match ip tos 0x30 0xfc flowid 1:20
"""
        relay_script = f"""set -euo pipefail
{offload_cmd}
sudo tc qdisc del dev enp6s19 root 2>/dev/null || true
sudo tc qdisc add dev enp6s19 root handle 1: htb default 10
sudo tc class add dev enp6s19 parent 1: classid 1:10 htb rate {rate_mbps}mbit ceil {rate_mbps}mbit burst 512k cburst 512k
sudo tc qdisc add dev enp6s19 parent 1:10 handle 10: {child_qdisc}
"""
    else:
        netem_only = (
            f"sudo tc qdisc replace dev enp6s19 root netem loss {loss_pct}% limit 10000"
            if loss_pct > 0
            else "sudo tc qdisc del dev enp6s19 root 2>/dev/null || true"
        )
        m3001_script = f"set -euo pipefail\n{offload_cmd}\n{netem_only}\n"
        relay_script = m3001_script

    def cfg(node: str) -> None:
        ssh_node(node, m3001_script if node == "m3001" else relay_script, timeout=30)

    parallel_nodes(["m3001"] + [r[0] for r in ALL_RELAYS], cfg)
    # Ensure 32 MiB UDP socket buffer headroom and netdev backlog on all 12 VMs (prevents 4 MiB clamp drops)
    parallel_nodes(
        ALL_NODES,
        lambda n: ssh_node(
            n,
            "sudo sysctl -q -w net.core.rmem_max=33554432 net.core.wmem_max=33554432 "
            "net.core.netdev_max_backlog=16384 vm.dirty_background_ratio=5 vm.dirty_ratio=50",
            timeout=20,
        ),
    )


def clear_tc() -> None:
    print("[tc] restore clean qdisc and offloads on all forwarding VMs", flush=True)
    script = (
        "sudo tc qdisc del dev enp6s19 root 2>/dev/null || true; "
        "sudo ethtool -K enp6s19 tso on gso on >/dev/null 2>&1 || true"
    )
    parallel_nodes(
        ["m3001"] + [r[0] for r in ALL_RELAYS],
        lambda n: ssh_node(n, script, check=False, timeout=20),
    )


def prepare_input_file() -> str:
    print(f"[input] ensure {FILE_BYTES / (1024 * 1024):.1f} MiB test file on m3001", flush=True)
    out = ssh_node(
        "m3001",
        f"""set -euo pipefail
mkdir -p {REMOTE_DATA}
p={REMOTE_DATA}/input.bin
if [ ! -f "$p" ] || [ "$(stat -c %s "$p")" -ne {FILE_BYTES} ]; then
  python3 - <<'PY'
nbytes = {FILE_BYTES}
block = bytes((i * 131 + 17) & 255 for i in range(1024 * 1024))
left = nbytes
with open('{REMOTE_DATA}/input.bin', 'wb') as f:
    while left:
        n = min(left, len(block))
        f.write(block[:n])
        left -= n
PY
fi
sha256sum "$p" | awk '{{print $1}}'
""",
        timeout=120,
    ).stdout.strip().splitlines()[-1]
    return out


def start_nic_samplers() -> None:
    sampler_py = (
        "import time, os\n"
        "nics = ['enp6s19', 'enp6s20', 'enp6s21']\n"
        "def rd():\n"
        "    out = []\n"
        "    for nic in nics:\n"
        "        for d in ('rx_bytes', 'tx_bytes'):\n"
        "            p = f'/sys/class/net/{nic}/statistics/{d}'\n"
        "            out.append(int(open(p).read().strip()) if os.path.exists(p) else 0)\n"
        "    return out\n"
        "with open('/tmp/nic_sampler_mp.csv', 'w', buffering=1) as f:\n"
        "    while True:\n"
        "        t = time.time()\n"
        "        v = rd()\n"
        "        f.write(f'{t:.3f},' + ','.join(map(str, v)) + '\\n')\n"
        f"        time.sleep({SAMPLE_INTERVAL})\n"
    )
    cmd = (
        "[ -f /tmp/nic_sampler_mp.pid ] && kill $(cat /tmp/nic_sampler_mp.pid) >/dev/null 2>&1 || true; "
        "rm -f /tmp/nic_sampler_mp.csv /tmp/nic_sampler_mp.py /tmp/nic_sampler_mp.pid; "
        f"cat <<'PY' > /tmp/nic_sampler_mp.py\n{sampler_py}PY\n"
        "nohup python3 /tmp/nic_sampler_mp.py >/dev/null 2>&1 & echo $! > /tmp/nic_sampler_mp.pid"
    )
    parallel_nodes(ALL_NODES, lambda n: ssh_node(n, cmd, timeout=20))


def stop_and_collect_samplers(case_id: str) -> list[dict]:
    parallel_nodes(
        ALL_NODES,
        lambda n: ssh_node(
            n,
            "[ -f /tmp/nic_sampler_mp.pid ] && kill $(cat /tmp/nic_sampler_mp.pid) >/dev/null 2>&1 || true; "
            "rm -f /tmp/nic_sampler_mp.pid",
            check=False,
            timeout=15,
        ),
    )
    raw = parallel_nodes(
        ALL_NODES,
        lambda n: ssh_node(n, "cat /tmp/nic_sampler_mp.csv 2>/dev/null || true", check=False, timeout=20).stdout,
    )
    rows: list[dict] = []
    for node, txt in raw.items():
        prev = None
        t0 = None
        for line in str(txt).splitlines():
            parts = line.strip().split(",")
            if len(parts) != 7:
                continue
            ts = float(parts[0])
            vals = [int(x) for x in parts[1:]]
            if t0 is None:
                t0 = ts
            if prev is not None:
                dt = ts - prev[0]
                if dt > 0.05:
                    rates = [max(0.0, (vals[i] - prev[1][i]) * 8.0 / (dt * 1e6)) for i in range(6)]
                    rows.append(
                        {
                            "case_id": case_id,
                            "node": node,
                            "ts": round(ts, 3),
                            "t_rel_s": round(ts - t0, 2),
                            "enp6s19_rx_mbps": round(rates[0], 2),
                            "enp6s19_tx_mbps": round(rates[1], 2),
                            "enp6s20_rx_mbps": round(rates[2], 2),
                            "enp6s20_tx_mbps": round(rates[3], 2),
                            "enp6s21_rx_mbps": round(rates[4], 2),
                            "enp6s21_tx_mbps": round(rates[5], 2),
                        }
                    )
            prev = (ts, vals)
    return rows


def read_m3016_nic_bytes() -> tuple[int, int]:
    out = ssh_node(
        "m3016",
        "echo $(cat /sys/class/net/enp6s20/statistics/rx_bytes) "
        "$(cat /sys/class/net/enp6s21/statistics/rx_bytes)",
    ).stdout.strip().split()
    return int(out[0]), int(out[1])


def wait_log(node: str, path: str, pat: str, retries: int = 80) -> bool:
    q = pat.replace("'", "'\\''")
    for _ in range(retries):
        if ssh_node(node, f"grep -q '{q}' {path}", check=False, timeout=15).returncode == 0:
            return True
        time.sleep(0.1)
    return False


def run_raw_case(
    case_id: str, proto: str, loss_pct: float, src_sha: str, out_dir: Path
) -> tuple[dict, list[dict]]:
    print(f"\n===== CASE {case_id} (proto={proto}, loss={loss_pct}%/hop) =====", flush=True)
    stop_procs()
    ssh_node("m3016", f"mkdir -p {DEST_OUT_DIR}; rm -f {DEST_OUT_DIR}/out.bin /tmp/raw_recv.log")
    ssh_node("m3001", "rm -f /tmp/raw_send.log")

    b0_a, b0_b = read_m3016_nic_bytes()
    start_nic_samplers()
    time.sleep(1.5)
    t_epoch_start = int(time.time() * 1000)

    ssh_node(
        "m3016",
        f"nohup {REMOTE_RAW_BIN} --role recv --proto {proto} --bind 0.0.0.0 "
        f"--port-a {RAW_PORT_A} --port-b {RAW_PORT_B} --output {DEST_OUT_DIR}/out.bin "
        f"--idle-sec {IDLE_SEC} >/tmp/raw_recv.log 2>&1 &",
    )
    if not wait_log("m3016", "/tmp/raw_recv.log", "raw-xfer: listening"):
        raise RuntimeError("raw receiver did not listen")

    t0 = time.monotonic()
    rate_arg = f"--rate-mbps {RAW_UDP_RATE}" if proto == "udp" else ""
    send_timeout = 300 if loss_pct > 0 and proto == "tcp" else 180
    src_proc = ssh_node(
        "m3001",
        f"{REMOTE_RAW_BIN} --role send --proto {proto} --dst 10.255.0.16 "
        f"--port-a {RAW_PORT_A} --port-b {RAW_PORT_B} --tos-a 0x28 --tos-b 0x30 "
        f"--t {BATS_T} {rate_arg} --input {REMOTE_DATA}/input.bin >/tmp/raw_send.log 2>&1",
        check=False,
        timeout=send_timeout,
    )

    # Wait for receiver completion
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        rtxt = ssh_node("m3016", "cat /tmp/raw_recv.log", check=False).stdout
        if "role=recv" in rtxt:
            break
        time.sleep(0.15)
    wall_s = time.monotonic() - t0
    time.sleep(1.5)
    t_epoch_end = int(time.time() * 1000)

    b1_a, b1_b = read_m3016_nic_bytes()
    ts_rows = stop_and_collect_samplers(case_id)

    stxt = ssh_node("m3001", "cat /tmp/raw_send.log", check=False).stdout
    rtxt = ssh_node("m3016", "cat /tmp/raw_recv.log", check=False).stdout
    (out_dir / f"{case_id}_send.log").write_text(stxt)
    (out_dir / f"{case_id}_recv.log").write_text(rtxt)

    dst_sha = ssh_node(
        "m3016",
        f"[ -f {DEST_OUT_DIR}/out.bin ] && sha256sum {DEST_OUT_DIR}/out.bin | awk '{{print $1}}' || echo MISSING; "
        f"rm -f {DEST_OUT_DIR}/out.bin",
    ).stdout.strip().splitlines()[0]
    sha_ok = dst_sha == src_sha

    elapsed_ms = int(field(rtxt, "elapsed_ms") or field(stxt, "elapsed_ms") or str(int(wall_s * 1000)))
    comp_s = elapsed_ms / 1000.0 if elapsed_ms > 0 else wall_s
    delivery_pct = float(field(rtxt, "delivery_pct") or ("100.0" if sha_ok else "0.0"))
    recv_bytes = int(field(rtxt, "recv_bytes") or "0")
    goodput_mbps = (FILE_BYTES * 8.0 / (comp_s * 1e6)) if sha_ok and comp_s > 0 else (recv_bytes * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0)
    wire_a_mib = (b1_a - b0_a) / (1024.0 * 1024.0)
    wire_b_mib = (b1_b - b0_b) / (1024.0 * 1024.0)
    wire_mbps = ((b1_a - b0_a) + (b1_b - b0_b)) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0

    rec = {
        "case_id": case_id,
        "scheme": f"Raw {proto.upper()}",
        "loss_pct": loss_pct,
        "link_rate_mbps": LINK_RATE_MBPS,
        "file_mib": round(FILE_BYTES / (1024 * 1024), 1),
        "n_batches": 0,
        "redundancy_pct": 0.0,
        "completion_s": round(comp_s, 3),
        "goodput_mbps": round(goodput_mbps, 2),
        "wire_mbps": round(wire_mbps, 2),
        "util_pct": round(100.0 * wire_mbps / (LINK_RATE_MBPS * 2.0), 1) if LINK_RATE_MBPS > 0 else 0.0,
        "delivery_pct": round(delivery_pct, 2),
        "sha_ok": int(sha_ok),
        "path_a_mib": round(wire_a_mib, 2),
        "path_b_mib": round(wire_b_mib, 2),
        "start_epoch_ms": t_epoch_start,
        "end_epoch_ms": t_epoch_end,
        "notes": "OK" if sha_ok else f"INCOMPLETE ({delivery_pct:.2f}% delivered, rc={src_proc.returncode})",
    }
    print(
        f"  -> comp={rec['completion_s']:.3f}s goodput={rec['goodput_mbps']:.1f}Mbps "
        f"wire={rec['wire_mbps']:.1f}Mbps util={rec['util_pct']:.1f}% "
        f"delivery={rec['delivery_pct']:.2f}% sha={rec['sha_ok']} "
        f"A={rec['path_a_mib']:.1f}MiB B={rec['path_b_mib']:.1f}MiB",
        flush=True,
    )
    return rec, ts_rows


def run_bats_case(
    case_id: str, n_batches: int, loss_pct: float, src_sha: str, out_dir: Path
) -> tuple[dict, list[dict]]:
    redundancy_pct = ((8.0 * n_batches) / float(BATS_K) - 1.0) * 100.0
    print(
        f"\n===== CASE {case_id} (BATS N_batches={n_batches}, y={redundancy_pct:.1f}%, loss={loss_pct}%/hop) =====",
        flush=True,
    )
    stop_procs()
    ssh_node(
        "m3016",
        f"mkdir -p {DEST_OUT_DIR}; rm -f {DEST_OUT_DIR}/out.bin /tmp/bats_cmp_dest.log; "
        "sync; echo 1 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1 || true",
    )
    ssh_node("m3001", "rm -f /tmp/bats_cmp_source.log")
    parallel_nodes(
        [r[0] for r in ALL_RELAYS],
        lambda n: ssh_node(n, f"rm -f /tmp/bats_cmp_{n}.log", check=False, timeout=20),
    )

    b0_a, b0_b = read_m3016_nic_bytes()
    start_nic_samplers()
    time.sleep(1.5)
    t_epoch_start = int(time.time() * 1000)

    gso_flag = " --gso-off" if loss_pct > 0 else ""
    src_rate = BATS_RATE_LOSS if loss_pct > 0 else BATS_RATE
    psi_flag = f" --psi {BATS_PSI}" if BATS_PSI else ""
    nopre_flag = " --no-precode" if BATS_NO_PRECODE else ""
    common = (
        f"--k {BATS_K} --t {BATS_T} --batches {n_batches} --seed {BATS_SEED}{nopre_flag} "
        f"--reorder-ms {REORDER_MS} --idle-sec {IDLE_SEC} --end-flush-ms {END_FLUSH_MS} "
        f"--ring-mb {RING_MB} --relays 5 --loss-percent 0{gso_flag}"
    )

    # Start dest (use 2 decode workers on unthrottled; relays do NOT load --psi)
    ssh_node(
        "m3016",
        f"nohup {REMOTE_BATS_BIN} --role dest --bind 0.0.0.0 --listen {BATS_PORT} "
        f"--output {DEST_OUT_DIR}/out.bin --flows 1 --paths 2 --split-mode batch "
        f"--workers {DEST_WORKERS} {common}{psi_flag} >/tmp/bats_cmp_dest.log 2>&1 &",
    )
    if not wait_log("m3016", "/tmp/bats_cmp_dest.log", "bats-line: listening"):
        raise RuntimeError("m3016 bats dest did not listen")

    # Start 10 relays with DSCP TOS tags
    def start_relay(spec: tuple[str, int, str, str, int]) -> None:
        node, pid, rx_ip, next_ip, rseed = spec
        tos = "0x28" if pid == 0 else "0x30"
        log = f"/tmp/bats_cmp_{node}.log"
        ssh_node(
            node,
            f"nohup {REMOTE_BATS_BIN} --role relay --bind {rx_ip} --listen {BATS_PORT} "
            f"--next {next_ip}:{BATS_PORT} --tos {tos} --paths 2 --path-id {pid} "
            f"--split-mode batch --flows 1 --recode-seed {rseed} {common} >{log} 2>&1 &",
        )
        if not wait_log(node, log, "bats-line: listening"):
            raise RuntimeError(f"relay {node} did not listen")

    with ThreadPoolExecutor(max_workers=len(ALL_RELAYS)) as pool:
        futs = [pool.submit(start_relay, s) for s in ALL_RELAYS]
        for f in futs:
            f.result()

    # Start source with DSCP=10 (Path A) and DSCP=12 (Path B)
    t0 = time.monotonic()
    ssh_node(
        "m3001",
        f"{REMOTE_BATS_BIN} --role source --tx-bind 10.1.1.1 --flow-id 0 --flows 1 "
        f"--input {REMOTE_DATA}/input.bin "
        f"--next 10.1.1.3:{BATS_PORT} --next2 10.1.1.2:{BATS_PORT} "
        f"--tos-a 0x28 --tos-b 0x30 --split-mode batch "
        f"--rate-mbps {src_rate} --workers 1 {common}{psi_flag} >/tmp/bats_cmp_source.log 2>&1",
        check=False,
        timeout=240,
    )

    # Wait for dest decode finish
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        dtxt = ssh_node("m3016", "grep -E 'gens_ok=|idle timeout' /tmp/bats_cmp_dest.log || true", check=False).stdout
        if "gens_ok=" in dtxt or "idle timeout" in dtxt:
            break
        time.sleep(0.15)
    wall_s = time.monotonic() - t0
    time.sleep(1.5)
    t_epoch_end = int(time.time() * 1000)

    b1_a, b1_b = read_m3016_nic_bytes()
    ts_rows = stop_and_collect_samplers(case_id)

    stxt = ssh_node("m3001", "cat /tmp/bats_cmp_source.log", check=False).stdout
    dtxt = ssh_node("m3016", "cat /tmp/bats_cmp_dest.log", check=False).stdout
    (out_dir / f"{case_id}_source.log").write_text(stxt)
    (out_dir / f"{case_id}_dest.log").write_text(dtxt)

    dst_sha = ssh_node(
        "m3016",
        f"[ -f {DEST_OUT_DIR}/out.bin ] && sha256sum {DEST_OUT_DIR}/out.bin | awk '{{print $1}}' || echo MISSING; "
        f"rm -f {DEST_OUT_DIR}/out.bin",
    ).stdout.strip().splitlines()[0]
    sha_ok = dst_sha == src_sha

    dest_elapsed_ms = int(field(dtxt, "elapsed_ms") or "0")
    src_elapsed_ms = int(field(stxt, "elapsed_ms") or "0")
    comp_s = max(dest_elapsed_ms, src_elapsed_ms) / 1000.0 if max(dest_elapsed_ms, src_elapsed_ms) > 0 else wall_s
    gens_ok = int(field(dtxt, "gens_ok") or "0")
    total_gens = int(field(stxt, "gens") or "1")
    bad_gens = int(field(dtxt, "bad_gens") or "0")
    delivery_pct = 100.0 if sha_ok else (100.0 * gens_ok / max(total_gens, 1))
    goodput_mbps = (FILE_BYTES * 8.0 / (comp_s * 1e6)) if sha_ok and comp_s > 0 else 0.0
    wire_a_mib = (b1_a - b0_a) / (1024.0 * 1024.0)
    wire_b_mib = (b1_b - b0_b) / (1024.0 * 1024.0)
    wire_mbps = ((b1_a - b0_a) + (b1_b - b0_b)) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0

    rec = {
        "case_id": case_id,
        "scheme": f"BATS (y={redundancy_pct:.1f}%)",
        "loss_pct": loss_pct,
        "link_rate_mbps": LINK_RATE_MBPS,
        "file_mib": round(FILE_BYTES / (1024 * 1024), 1),
        "n_batches": n_batches,
        "redundancy_pct": round(redundancy_pct, 1),
        "completion_s": round(comp_s, 3),
        "goodput_mbps": round(goodput_mbps, 2),
        "wire_mbps": round(wire_mbps, 2),
        "util_pct": round(100.0 * wire_mbps / (LINK_RATE_MBPS * 2.0), 1) if LINK_RATE_MBPS > 0 else 0.0,
        "delivery_pct": round(delivery_pct, 2),
        "sha_ok": int(sha_ok),
        "path_a_mib": round(wire_a_mib, 2),
        "path_b_mib": round(wire_b_mib, 2),
        "start_epoch_ms": t_epoch_start,
        "end_epoch_ms": t_epoch_end,
        "notes": f"OK ({gens_ok}/{total_gens} gens)" if sha_ok else f"FAIL ({gens_ok}/{total_gens} gens, bad={bad_gens})",
    }
    print(
        f"  -> comp={rec['completion_s']:.3f}s goodput={rec['goodput_mbps']:.1f}Mbps "
        f"wire={rec['wire_mbps']:.1f}Mbps util={rec['util_pct']:.1f}% "
        f"gens={gens_ok}/{total_gens} sha={rec['sha_ok']} "
        f"A={rec['path_a_mib']:.1f}MiB B={rec['path_b_mib']:.1f}MiB",
        flush=True,
    )
    stop_procs()
    return rec, ts_rows


def main() -> None:
    tag = os.environ.get("BATS_TAG", "").strip() or datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = REPO / "build" / "dscp_bats_compare" / tag
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"[out] results will be saved locally to {out_dir}", flush=True)

    stop_procs()
    if not SKIP_BUILD:
        sync_and_build()
    if not SKIP_DEPLOY:
        deploy_binaries()

    src_sha = prepare_input_file()
    summary_rows: list[dict] = []
    all_ts_rows: list[dict] = []
    exp_start_ms = int(time.time() * 1000)

    def want(cid: str) -> bool:
        return not CASES_FILTER or cid in CASES_FILTER

    try:
        # Group A: 0% loss
        apply_tc(LINK_RATE_MBPS, 0.0)
        for cid, runner in [
            ("a1_raw_tcp_0pct", lambda: run_raw_case("a1_raw_tcp_0pct", "tcp", 0.0, src_sha, out_dir)),
            ("a2_raw_udp_0pct", lambda: run_raw_case("a2_raw_udp_0pct", "udp", 0.0, src_sha, out_dir)),
            *[
                (
                    f"a_bats_b{nb}_0pct",
                    (lambda _nb=nb: run_bats_case(f"a_bats_b{_nb}_0pct", _nb, 0.0, src_sha, out_dir)),
                )
                for nb in BATS_BATCHES_0
            ],
        ]:
            if not want(cid):
                continue
            rec, ts = runner()
            summary_rows.append(rec)
            all_ts_rows.extend(ts)
            if CASE_PAUSE_SEC > 0:
                time.sleep(CASE_PAUSE_SEC)

        # Group B: LOSS_PCT per-hop loss
        apply_tc(LINK_RATE_MBPS, LOSS_PCT)
        loss_tag = f"{LOSS_PCT:g}pct"
        for cid, runner in [
            (f"b1_raw_tcp_{loss_tag}", lambda: run_raw_case(f"b1_raw_tcp_{loss_tag}", "tcp", LOSS_PCT, src_sha, out_dir)),
            (f"b2_raw_udp_{loss_tag}", lambda: run_raw_case(f"b2_raw_udp_{loss_tag}", "udp", LOSS_PCT, src_sha, out_dir)),
            *[
                (
                    f"b_bats_b{nb}_{loss_tag}",
                    (lambda _nb=nb: run_bats_case(f"b_bats_b{_nb}_{loss_tag}", _nb, LOSS_PCT, src_sha, out_dir)),
                )
                for nb in BATS_BATCHES_LOSS
            ],
        ]:
            if not want(cid):
                continue
            rec, ts = runner()
            summary_rows.append(rec)
            all_ts_rows.extend(ts)
            if CASE_PAUSE_SEC > 0:
                time.sleep(CASE_PAUSE_SEC)
    finally:
        stop_procs()
        clear_tc()

    exp_end_ms = int(time.time() * 1000)

    # Save summary.csv
    if summary_rows:
        with open(out_dir / "summary.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()))
            w.writeheader()
            w.writerows(summary_rows)

    # Save nic_timeseries.csv
    if all_ts_rows:
        with open(out_dir / "nic_timeseries.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(all_ts_rows[0].keys()))
            w.writeheader()
            w.writerows(all_ts_rows)

    meta = {
        "tag": tag,
        "file_bytes": FILE_BYTES,
        "link_rate_mbps": LINK_RATE_MBPS,
        "loss_pct": LOSS_PCT,
        "bats_k": BATS_K,
        "bats_t": BATS_T,
        "bats_rate": BATS_RATE,
        "raw_udp_rate": RAW_UDP_RATE,
        "exp_start_ms": exp_start_ms,
        "exp_end_ms": exp_end_ms,
        "grafana_url": f"http://10.173.248.48:3000/d/bats-mesh-16vm/bats-mesh-16-vm-monitor-m3001-m3016?orgId=1&from={exp_start_ms}&to={exp_end_ms}",
    }
    (out_dir / "meta.json").write_text(json.dumps(meta, indent=2))

    # Generate SVG charts + HTML report + results.md locally
    if PLOTTER.is_file():
        print(f"\n[plot] generating SVG charts & HTML dashboard in {out_dir}", flush=True)
        run([sys.executable, str(PLOTTER), str(out_dir)], check=True)

    print("\n===== FINAL COMPARISON TABLE =====")
    print((out_dir / "results.md").read_text())
    print(f"Grafana time-window URL: {meta['grafana_url']}")
    print(f"Local HTML report: {out_dir / 'report.html'}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        stop_procs()
        clear_tc()
        raise
