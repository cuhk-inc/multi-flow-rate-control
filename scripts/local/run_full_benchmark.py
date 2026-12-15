#!/usr/bin/env python3
"""Full High-Precision DSCP Dual-Path (1 -> 16) Benchmark & 50 ms Telemetry Suite.

Compares Raw DSCP TCP, Raw DSCP UDP, and BATS (K=512, fitted 6-hop Psi per loss rate,
matched low redundancy y% without retransmission) across 0%, 1%, 2%, 5% per-hop loss
on two disjoint 6-hop paths (m3001 -> m3016).

Collects 50 ms (20 Hz) high-precision telemetry from ALL 12 participating VMs using
our custom C collector `node_telemetry`:
  - CPU: total, user, sys, softirq, iowait (%)
  - Memory: used, available (MiB)
  - Per-NIC (enp6s19, enp6s20, enp6s21): RX/TX Mbps, RX/TX PPS, RX/TX drops
  - Kernel UDP stack: InDatagrams/s, OutDatagrams/s, RcvbufErrors
  - All 12 process logs (source, 10 relays, dest)

Outputs under build/dscp_bats_compare/<tag>/:
  - summary.csv           (case-level throughput, completion time, CPU/PPS/drop summary)
  - node_summary.csv      (per-case x per-node 12-VM resource & BATS relay stats)
  - telemetry_50ms.csv    (complete 20 Hz time-series for all 12 VMs & all cases)
  - logs/                 (raw source, relay, dest, tcp/udp logs)
  - meta.json             (experiment config & Grafana window URL)
  - charts/*.svg, results.md, report.html (rendered by plot_full_telemetry.py)

Standalone new script; does not modify any existing tracked files.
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
PLOTTER = Path(__file__).resolve().parent / "plot_full_telemetry.py"

BE0 = os.environ.get("BATS_BE0", "be0")
BE0_BUILD_ROOT = "/home/nclab/bats_lab/bats_multipath_src"
BE0_BATS_BIN = f"{BE0_BUILD_ROOT}/bats_multipath"
BE0_RAW_BIN = f"{BE0_BUILD_ROOT}/raw_dscp_xfer"
BE0_TEL_BIN = f"{BE0_BUILD_ROOT}/node_telemetry"

REMOTE_DIR = "/home/nclab/bats_multipath"
REMOTE_BATS_BIN = f"{REMOTE_DIR}/bats_multipath"
REMOTE_RAW_BIN = f"{REMOTE_DIR}/raw_dscp_xfer"
REMOTE_TEL_BIN = f"{REMOTE_DIR}/node_telemetry"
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
PATH_A_NAMES = [r[0] for r in PATH_A_RELAYS]
PATH_B_NAMES = [r[0] for r in PATH_B_RELAYS]
ALL_NODES = ["m3001"] + PATH_A_NAMES + PATH_B_NAMES + ["m3016"]

NODE_ROLE = {
    "m3001": "source",
    **{n: f"relay_a{i + 1}" for i, n in enumerate(PATH_A_NAMES)},
    **{n: f"relay_b{i + 1}" for i, n in enumerate(PATH_B_NAMES)},
    "m3016": "dest",
}

PSI_FILES = [
    "psi_6hop_k512.txt",
    "psi_6hop_k512_loss2.txt",
    "psi_6hop_k512_loss5.txt",
    "psi_6hop_k1024_loss0.txt",
    "psi_6hop_k1024_loss1.txt",
    "psi_6hop_k1024_loss2.txt",
    "psi_6hop_k1024_loss5.txt",
]

# (loss_pct, n_batches, seed, psi_filename) for K=1024, M=8 (eta_bar=0.980, 6 hops)
# Redundancy y% = (8 * n_batches / 1024 - 1) * 100%:
#   0% -> N=130 (y= 1.56%, M=8 6-hop floor  0.00%, E2E no-recode floor  0.00%)
#   1% -> N=138 (y= 7.81%, M=8 6-hop floor  5.25%, E2E no-recode floor  6.22%)
#   2% -> N=143 (y=11.72%, M=8 6-hop floor  9.35%, E2E no-recode floor 12.89%)
#   5% -> N=155 (y=21.09%, M=8 6-hop floor 18.50%, E2E no-recode floor 36.04%)
LOSS_PROFILES = [
    (0.0, 130, "0xb1d2", "psi_6hop_k1024_loss0.txt"),
    (1.0, 138, "0xbd8f", "psi_6hop_k1024_loss1.txt"),
    (2.0, 143, "0xbd8f", "psi_6hop_k1024_loss2.txt"),
    (5.0, 155, "0xb1d2", "psi_6hop_k1024_loss5.txt"),
]

BATS_PORT = 19000
RAW_PORT_A = 19101
RAW_PORT_B = 19102

# Configurable parameters
FILE_BYTES = int(os.environ.get("BATS_BYTES", str(200 * 1024 * 1024)))
LINK_RATE_MBPS = int(os.environ.get("LINK_RATE_MBPS", "0"))  # 0 = unthrottled
INTERVAL_MS = int(os.environ.get("TELEMETRY_MS", "50"))      # 50 ms = 20 Hz
PRE_PAD_SEC = float(os.environ.get("PRE_PAD_SEC", "0.6"))
POST_PAD_SEC = float(os.environ.get("POST_PAD_SEC", "0.6"))
CASE_PAUSE_SEC = float(os.environ.get("CASE_PAUSE_SEC", "1.0"))
BATS_K = int(os.environ.get("BATS_K", "1024"))
BATS_T = int(os.environ.get("BATS_T", "1370"))
BATS_RATE = int(os.environ.get("BATS_RATE", "0"))
RAW_UDP_RATE = int(os.environ.get("RAW_UDP_RATE", "1500"))   # 750 Mbps/path prevents 0%-loss self-overflow
DEST_WORKERS = int(os.environ.get("BATS_DEST_WORKERS", "2"))
RING_MB = int(os.environ.get("BATS_RING_MB", "16"))
REORDER_MS = int(os.environ.get("BATS_REORDER_MS", "10"))
END_FLUSH_MS = int(os.environ.get("BATS_END_FLUSH_MS", "40"))
IDLE_SEC = int(os.environ.get("BATS_IDLE", "25"))
TCP_CAP_5PCT = int(os.environ.get("TCP_CAP_5PCT", "120"))
TCP_CAP_2PCT = int(os.environ.get("TCP_CAP_2PCT", "420"))
SKIP_BUILD = os.environ.get("BATS_SKIP_BUILD", "0") == "1"
SKIP_DEPLOY = os.environ.get("BATS_SKIP_DEPLOY", "0") == "1"
DEST_OUT_DIR = "/dev/shm/bats_cmp_out" if FILE_BYTES <= 250 * 1024 * 1024 else REMOTE_DATA

TEL_FIELDS = [
    "case_id",
    "node",
    "role",
    "epoch_s",
    "t_rel_s",
    "t_case_s",
    "cpu_total_pct",
    "cpu_user_pct",
    "cpu_sys_pct",
    "cpu_softirq_pct",
    "cpu_iowait_pct",
    "mem_used_mib",
    "mem_avail_mib",
    "enp6s19_rx_mbps",
    "enp6s19_tx_mbps",
    "enp6s19_rx_pps",
    "enp6s19_tx_pps",
    "enp6s19_rx_drop",
    "enp6s19_tx_drop",
    "enp6s20_rx_mbps",
    "enp6s20_tx_mbps",
    "enp6s20_rx_pps",
    "enp6s20_tx_pps",
    "enp6s20_rx_drop",
    "enp6s20_tx_drop",
    "enp6s21_rx_mbps",
    "enp6s21_tx_mbps",
    "enp6s21_rx_pps",
    "enp6s21_tx_pps",
    "enp6s21_rx_drop",
    "enp6s21_tx_drop",
    "udp_in_pps",
    "udp_out_pps",
    "udp_rcvbuf_err",
]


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
            "[ -f /tmp/node_telemetry.pid ] && kill $(cat /tmp/node_telemetry.pid) >/dev/null 2>&1 || true; "
            "pkill -x node_telemetry >/dev/null 2>&1 || true; "
            "rm -f /tmp/node_telemetry.pid",
            check=False,
            timeout=20,
        ),
    )
    time.sleep(0.2)


def sync_and_build() -> None:
    print("[build] sync & compile bats_multipath + raw_dscp_xfer + node_telemetry on be0", flush=True)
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
        str(APP_DIR / "node_telemetry.c"),
        str(APP_DIR / "psi_default.h"),
        str(APP_DIR / "Makefile"),
        *[str(APP_DIR / p) for p in PSI_FILES],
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
        f"OUT_DIR={BE0_BUILD_ROOT} BIN={BE0_BATS_BIN} RAW_BIN={BE0_RAW_BIN} TEL_BIN={BE0_TEL_BIN} clean all",
        timeout=120,
    )


def deploy_binaries() -> None:
    print("[deploy] distribute 3 binaries + 3 fitted Psi files to all 12 VMs", flush=True)
    ips = " ".join(NODE_MGMT[n] for n in ALL_NODES)
    psi_paths = " ".join(f"{BE0_BUILD_ROOT}/app/{p}" for p in PSI_FILES)
    script = f"""set -euo pipefail
KEY=~/.ssh/id_ed25519_bats
OPTS="-i $KEY -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10"
pids=""
for ip in {ips}; do
  (
    ssh $OPTS nclab@$ip "mkdir -p {REMOTE_DIR} {REMOTE_DATA}"
    scp -q $OPTS {BE0_BATS_BIN} {BE0_RAW_BIN} {BE0_TEL_BIN} {psi_paths} nclab@$ip:{REMOTE_DIR}/
    ssh $OPTS nclab@$ip "chmod +x {REMOTE_BATS_BIN} {REMOTE_RAW_BIN} {REMOTE_TEL_BIN}"
  ) &
  pids="$pids $!"
done
fail=0
for p in $pids; do wait "$p" || fail=1; done
exit $fail
"""
    ssh_be0(script, timeout=120)


def apply_tc(rate_mbps: int, loss_pct: float) -> None:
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
        child_qdisc = f"netem loss {loss_pct}% limit 10000" if loss_pct > 0 else "pfifo limit 10000"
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

    parallel_nodes(
        ["m3001"] + PATH_A_NAMES + PATH_B_NAMES,
        lambda n: ssh_node(n, m3001_script if n == "m3001" else relay_script, timeout=30),
    )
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
        ["m3001"] + PATH_A_NAMES + PATH_B_NAMES,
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


def start_telemetry() -> None:
    def _start(node: str) -> None:
        cmd = (
            "[ -f /tmp/node_telemetry.pid ] && kill $(cat /tmp/node_telemetry.pid) >/dev/null 2>&1 || true; "
            "rm -f /tmp/node_telemetry.csv /tmp/node_telemetry.pid; "
            f"nohup {REMOTE_TEL_BIN} --node {node} --interval-ms {INTERVAL_MS} "
            "--out /tmp/node_telemetry.csv >/dev/null 2>&1 & echo $! > /tmp/node_telemetry.pid"
        )
        ssh_node(node, cmd, timeout=20)

    parallel_nodes(ALL_NODES, _start)


def stop_and_collect_telemetry(case_id: str, xfer_start_epoch: float) -> list[dict]:
    parallel_nodes(
        ALL_NODES,
        lambda n: ssh_node(
            n,
            "[ -f /tmp/node_telemetry.pid ] && kill -TERM $(cat /tmp/node_telemetry.pid) >/dev/null 2>&1 || true; "
            "rm -f /tmp/node_telemetry.pid",
            check=False,
            timeout=15,
        ),
    )
    time.sleep(0.15)
    raw = parallel_nodes(
        ALL_NODES,
        lambda n: ssh_node(n, "cat /tmp/node_telemetry.csv 2>/dev/null || true", check=False, timeout=60).stdout,
    )
    rows: list[dict] = []
    for node in ALL_NODES:
        txt = str(raw.get(node, ""))
        lines = txt.splitlines()
        if not lines:
            continue
        reader = csv.DictReader(lines)
        for r in reader:
            try:
                ep = float(r["epoch_s"])
                t_rel = float(r["t_rel_s"])
            except (KeyError, ValueError, TypeError):
                continue
            rows.append(
                {
                    "case_id": case_id,
                    "node": node,
                    "role": NODE_ROLE[node],
                    "epoch_s": round(ep, 4),
                    "t_rel_s": round(t_rel, 3),
                    "t_case_s": round(ep - xfer_start_epoch, 3),
                    "cpu_total_pct": round(float(r["cpu_total_pct"]), 2),
                    "cpu_user_pct": round(float(r["cpu_user_pct"]), 2),
                    "cpu_sys_pct": round(float(r["cpu_sys_pct"]), 2),
                    "cpu_softirq_pct": round(float(r["cpu_softirq_pct"]), 2),
                    "cpu_iowait_pct": round(float(r["cpu_iowait_pct"]), 2),
                    "mem_used_mib": round(float(r["mem_used_mib"]), 1),
                    "mem_avail_mib": round(float(r["mem_avail_mib"]), 1),
                    "enp6s19_rx_mbps": round(float(r["enp6s19_rx_mbps"]), 2),
                    "enp6s19_tx_mbps": round(float(r["enp6s19_tx_mbps"]), 2),
                    "enp6s19_rx_pps": int(float(r["enp6s19_rx_pps"])),
                    "enp6s19_tx_pps": int(float(r["enp6s19_tx_pps"])),
                    "enp6s19_rx_drop": int(float(r["enp6s19_rx_drop"])),
                    "enp6s19_tx_drop": int(float(r["enp6s19_tx_drop"])),
                    "enp6s20_rx_mbps": round(float(r["enp6s20_rx_mbps"]), 2),
                    "enp6s20_tx_mbps": round(float(r["enp6s20_tx_mbps"]), 2),
                    "enp6s20_rx_pps": int(float(r["enp6s20_rx_pps"])),
                    "enp6s20_tx_pps": int(float(r["enp6s20_tx_pps"])),
                    "enp6s20_rx_drop": int(float(r["enp6s20_rx_drop"])),
                    "enp6s20_tx_drop": int(float(r["enp6s20_tx_drop"])),
                    "enp6s21_rx_mbps": round(float(r["enp6s21_rx_mbps"]), 2),
                    "enp6s21_tx_mbps": round(float(r["enp6s21_tx_mbps"]), 2),
                    "enp6s21_rx_pps": int(float(r["enp6s21_rx_pps"])),
                    "enp6s21_tx_pps": int(float(r["enp6s21_tx_pps"])),
                    "enp6s21_rx_drop": int(float(r["enp6s21_rx_drop"])),
                    "enp6s21_tx_drop": int(float(r["enp6s21_tx_drop"])),
                    "udp_in_pps": int(float(r["udp_in_pps"])),
                    "udp_out_pps": int(float(r["udp_out_pps"])),
                    "udp_rcvbuf_err": int(float(r["udp_rcvbuf_err"])),
                }
            )
    return rows


def summarize_nodes(
    case_id: str,
    scheme: str,
    loss_pct: float,
    comp_s: float,
    tel_rows: list[dict],
    relay_logs: dict[str, str] | None = None,
) -> list[dict]:
    """Compute active-window CPU, RAM, TX/RX Mbps, PPS, drops & BATS relay stats for all 12 nodes."""
    by_node: dict[str, list[dict]] = {n: [] for n in ALL_NODES}
    for r in tel_rows:
        if r["node"] in by_node:
            by_node[r["node"]].append(r)

    node_rows: list[dict] = []
    for node in ALL_NODES:
        rs = by_node[node]
        if not rs:
            continue

        # Select active transfer samples: either data-plane traffic >= 0.5 Mbps
        # or within [0.0, comp_s] transfer window (covers low-rate 5% TCP cleanly).
        active = [
            r
            for r in rs
            if (
                r["enp6s19_tx_mbps"]
                + r["enp6s19_rx_mbps"]
                + r["enp6s20_tx_mbps"]
                + r["enp6s20_rx_mbps"]
                + r["enp6s21_tx_mbps"]
                + r["enp6s21_rx_mbps"]
            )
            >= 0.5
        ]
        if len(active) < 2:
            active = [r for r in rs if -0.05 <= r["t_case_s"] <= max(comp_s + 0.1, 0.2)]
        if not active:
            active = rs

        def avg(vals: list[float]) -> float:
            return sum(vals) / len(vals) if vals else 0.0

        rx_mbps_list = [r["enp6s19_rx_mbps"] + r["enp6s20_rx_mbps"] + r["enp6s21_rx_mbps"] for r in active]
        tx_mbps_list = [r["enp6s19_tx_mbps"] + r["enp6s20_tx_mbps"] + r["enp6s21_tx_mbps"] for r in active]
        rx_pps_list = [r["enp6s19_rx_pps"] + r["enp6s20_rx_pps"] + r["enp6s21_rx_pps"] for r in active]
        tx_pps_list = [r["enp6s19_tx_pps"] + r["enp6s20_tx_pps"] + r["enp6s21_tx_pps"] for r in active]

        nic_rx_drops = sum(r["enp6s19_rx_drop"] + r["enp6s20_rx_drop"] + r["enp6s21_rx_drop"] for r in rs)
        nic_tx_drops = sum(r["enp6s19_tx_drop"] + r["enp6s20_tx_drop"] + r["enp6s21_tx_drop"] for r in rs)
        udp_rcv_err = sum(r["udp_rcvbuf_err"] for r in rs)

        rlog = (relay_logs or {}).get(node, "")
        rec = {
            "case_id": case_id,
            "scheme": scheme,
            "loss_pct": loss_pct,
            "node": node,
            "role": NODE_ROLE[node],
            "samples_total": len(rs),
            "samples_active": len(active),
            "active_dur_s": round(len(active) * (INTERVAL_MS / 1000.0), 2),
            "cpu_total_avg": round(avg([r["cpu_total_pct"] for r in active]), 2),
            "cpu_total_peak": round(max(r["cpu_total_pct"] for r in active), 2),
            "cpu_user_avg": round(avg([r["cpu_user_pct"] for r in active]), 2),
            "cpu_sys_avg": round(avg([r["cpu_sys_pct"] for r in active]), 2),
            "cpu_softirq_avg": round(avg([r["cpu_softirq_pct"] for r in active]), 2),
            "cpu_iowait_avg": round(avg([r["cpu_iowait_pct"] for r in active]), 2),
            "mem_used_peak_mib": round(max(r["mem_used_mib"] for r in rs), 1),
            "mem_avail_min_mib": round(min(r["mem_avail_mib"] for r in rs), 1),
            "rx_mbps_avg": round(avg(rx_mbps_list), 2),
            "rx_mbps_peak": round(max(rx_mbps_list), 2),
            "tx_mbps_avg": round(avg(tx_mbps_list), 2),
            "tx_mbps_peak": round(max(tx_mbps_list), 2),
            "enp6s19_tx_mbps_avg": round(avg([r["enp6s19_tx_mbps"] for r in active]), 2),
            "enp6s20_rx_mbps_avg": round(avg([r["enp6s20_rx_mbps"] for r in active]), 2),
            "enp6s21_rx_mbps_avg": round(avg([r["enp6s21_rx_mbps"] for r in active]), 2),
            "rx_pps_avg": int(round(avg(rx_pps_list))),
            "rx_pps_peak": int(max(rx_pps_list)),
            "tx_pps_avg": int(round(avg(tx_pps_list))),
            "tx_pps_peak": int(max(tx_pps_list)),
            "nic_rx_drops": int(nic_rx_drops),
            "nic_tx_drops": int(nic_tx_drops),
            "udp_in_pps_avg": int(round(avg([r["udp_in_pps"] for r in active]))),
            "udp_out_pps_avg": int(round(avg([r["udp_out_pps"] for r in active]))),
            "udp_rcvbuf_err": int(udp_rcv_err),
            "bats_recoded": int(field(rlog, "recoded") or "0"),
            "bats_full": int(field(rlog, "full") or "0"),
            "bats_partial": int(field(rlog, "partial") or "0"),
            "bats_empty": int(field(rlog, "empty") or "0"),
            "bats_sock_drops": int(field(rlog, "socket_drops") or "0"),
            "bats_drop_late": int(field(rlog, "drop_late") or "0"),
        }
        node_rows.append(rec)
    return node_rows


def attach_telemetry_to_summary(rec: dict, node_rows: list[dict]) -> None:
    by_n = {r["node"]: r for r in node_rows}
    src = by_n.get("m3001", {})
    dst = by_n.get("m3016", {})
    ra = [by_n[n] for n in PATH_A_NAMES if n in by_n]
    rb = [by_n[n] for n in PATH_B_NAMES if n in by_n]

    def _avg(lst: list[dict], k: str) -> float:
        return round(sum(x[k] for x in lst) / len(lst), 2) if lst else 0.0

    rec.update(
        {
            "src_cpu_avg": src.get("cpu_total_avg", 0.0),
            "src_cpu_peak": src.get("cpu_total_peak", 0.0),
            "src_tx_mbps_peak": src.get("tx_mbps_peak", 0.0),
            "relay_a_cpu_avg": _avg(ra, "cpu_total_avg"),
            "relay_b_cpu_avg": _avg(rb, "cpu_total_avg"),
            "dst_cpu_avg": dst.get("cpu_total_avg", 0.0),
            "dst_cpu_peak": dst.get("cpu_total_peak", 0.0),
            "dst_softirq_avg": dst.get("cpu_softirq_avg", 0.0),
            "dst_mem_peak_mib": dst.get("mem_used_peak_mib", 0.0),
            "dst_rx_mbps_peak": dst.get("rx_mbps_peak", 0.0),
            "dst_rx_kpps_avg": round(dst.get("rx_pps_avg", 0) / 1000.0, 2),
            "dst_nic_drops": dst.get("nic_rx_drops", 0),
            "dst_udp_rcvbuf_err": dst.get("udp_rcvbuf_err", 0),
            "total_nic_drops_all12": sum(r["nic_rx_drops"] + r["nic_tx_drops"] for r in node_rows),
        }
    )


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
    case_id: str, proto: str, loss_pct: float, src_sha: str, logs_dir: Path
) -> tuple[dict, list[dict], list[dict]]:
    print(f"\n===== CASE {case_id} (proto={proto}, loss={loss_pct:g}%/hop) =====", flush=True)
    stop_procs()
    ssh_node(
        "m3016",
        f"mkdir -p {DEST_OUT_DIR}; rm -f {DEST_OUT_DIR}/out.bin /tmp/raw_recv.log; "
        "sync; echo 1 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1 || true",
    )
    ssh_node("m3001", "rm -f /tmp/raw_send.log")

    b0_a, b0_b = read_m3016_nic_bytes()
    start_telemetry()
    time.sleep(PRE_PAD_SEC)

    ssh_node(
        "m3016",
        f"nohup {REMOTE_RAW_BIN} --role recv --proto {proto} --bind 0.0.0.0 "
        f"--port-a {RAW_PORT_A} --port-b {RAW_PORT_B} --output {DEST_OUT_DIR}/out.bin "
        f"--idle-sec {IDLE_SEC} >/tmp/raw_recv.log 2>&1 &",
    )
    if not wait_log("m3016", "/tmp/raw_recv.log", "raw-xfer: listening"):
        raise RuntimeError("raw receiver did not listen")

    xfer_start_epoch = time.time()
    t_epoch_start = int(xfer_start_epoch * 1000)
    t0 = time.monotonic()

    rate_arg = f"--rate-mbps {RAW_UDP_RATE}" if proto == "udp" else ""
    if proto == "tcp" and loss_pct >= 5.0:
        send_timeout = TCP_CAP_5PCT
    elif proto == "tcp" and loss_pct >= 2.0:
        send_timeout = TCP_CAP_2PCT
    elif proto == "tcp" and loss_pct > 0.0:
        send_timeout = 240
    else:
        send_timeout = 120

    timed_out = False
    src_rc = 0
    try:
        src_proc = ssh_node(
            "m3001",
            f"{REMOTE_RAW_BIN} --role send --proto {proto} --dst 10.255.0.16 "
            f"--port-a {RAW_PORT_A} --port-b {RAW_PORT_B} --tos-a 0x28 --tos-b 0x30 "
            f"--t {BATS_T} {rate_arg} --input {REMOTE_DATA}/input.bin >/tmp/raw_send.log 2>&1",
            check=False,
            timeout=send_timeout,
        )
        src_rc = src_proc.returncode
    except subprocess.TimeoutExpired:
        timed_out = True
        src_rc = 124
        ssh_node("m3001", "pkill -TERM -x raw_dscp_xfer >/dev/null 2>&1 || true", check=False, timeout=15)
        ssh_node("m3016", "pkill -TERM -x raw_dscp_xfer >/dev/null 2>&1 || true", check=False, timeout=15)
        time.sleep(0.3)

    if not timed_out:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            rtxt = ssh_node("m3016", "cat /tmp/raw_recv.log", check=False).stdout
            if "role=recv" in rtxt:
                break
            time.sleep(0.1)

    wall_s = time.monotonic() - t0
    time.sleep(POST_PAD_SEC)
    t_epoch_end = int(time.time() * 1000)

    b1_a, b1_b = read_m3016_nic_bytes()
    tel_rows = stop_and_collect_telemetry(case_id, xfer_start_epoch)

    stxt = ssh_node("m3001", "cat /tmp/raw_send.log", check=False).stdout
    rtxt = ssh_node("m3016", "cat /tmp/raw_recv.log", check=False).stdout
    (logs_dir / f"{case_id}_send.log").write_text(stxt)
    (logs_dir / f"{case_id}_recv.log").write_text(rtxt)

    out_stat = ssh_node(
        "m3016",
        f"if [ -f {DEST_OUT_DIR}/out.bin ]; then "
        f"echo $(stat -c %s {DEST_OUT_DIR}/out.bin) $(sha256sum {DEST_OUT_DIR}/out.bin | awk '{{print $1}}'); "
        f"else echo 0 MISSING; fi; rm -f {DEST_OUT_DIR}/out.bin",
    ).stdout.strip().splitlines()[0].split()
    out_file_bytes = int(out_stat[0]) if out_stat else 0
    dst_sha = out_stat[1] if len(out_stat) > 1 else "MISSING"
    sha_ok = (not timed_out) and (dst_sha == src_sha)

    wire_a_bytes = max(0, b1_a - b0_a)
    wire_b_bytes = max(0, b1_b - b0_b)
    wire_a_mib = wire_a_bytes / (1024.0 * 1024.0)
    wire_b_mib = wire_b_bytes / (1024.0 * 1024.0)

    if timed_out:
        comp_s = float(send_timeout)
        # Note: out.bin is sparse because Path B writes at offset file_size/2, so NEVER use stat -c %s.
        # Derive payload bytes directly from m3016 wire RX bytes (TCP/IP+Eth payload efficiency ~0.956).
        est_payload_bytes = int((wire_a_bytes + wire_b_bytes) * 0.956)
        delivery_pct = min(99.9, 100.0 * est_payload_bytes / max(FILE_BYTES, 1))
        goodput_mbps = est_payload_bytes * 8.0 / (comp_s * 1e6)
        wire_mbps = (wire_a_bytes + wire_b_bytes) * 8.0 / (comp_s * 1e6)
        extrapolated_s = (FILE_BYTES * 8.0 / (goodput_mbps * 1e6)) if goodput_mbps > 0.01 else 99999.0
        notes = f"CAPPED >{send_timeout}s ({delivery_pct:.1f}% in {send_timeout}s, est ~{extrapolated_s:.0f}s)"
    else:
        elapsed_ms = int(field(rtxt, "elapsed_ms") or field(stxt, "elapsed_ms") or str(int(wall_s * 1000)))
        comp_s = elapsed_ms / 1000.0 if elapsed_ms > 0 else wall_s
        delivery_pct = float(field(rtxt, "delivery_pct") or ("100.0" if sha_ok else "0.0"))
        recv_bytes = int(field(rtxt, "recv_bytes") or str(out_file_bytes))
        goodput_mbps = (
            (FILE_BYTES * 8.0 / (comp_s * 1e6))
            if sha_ok and comp_s > 0
            else (recv_bytes * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0)
        )
        wire_mbps = (wire_a_bytes + wire_b_bytes) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0
        extrapolated_s = comp_s
        notes = "OK" if sha_ok else f"INCOMPLETE ({delivery_pct:.2f}% delivered, rc={src_rc})"

    scheme = f"Raw {proto.upper()}"
    node_rows = summarize_nodes(case_id, scheme, loss_pct, comp_s, tel_rows)

    rec = {
        "case_id": case_id,
        "scheme": scheme,
        "loss_pct": loss_pct,
        "link_rate_mbps": LINK_RATE_MBPS,
        "file_mib": round(FILE_BYTES / (1024 * 1024), 1),
        "n_batches": 0,
        "redundancy_pct": 0.0,
        "completion_s": round(comp_s, 3),
        "extrapolated_s": round(extrapolated_s, 1),
        "timed_out": int(timed_out),
        "goodput_mbps": round(goodput_mbps, 2),
        "wire_mbps": round(wire_mbps, 2),
        "delivery_pct": round(delivery_pct, 2),
        "sha_ok": int(sha_ok),
        "path_a_mib": round(wire_a_mib, 2),
        "path_b_mib": round(wire_b_mib, 2),
        "start_epoch_ms": t_epoch_start,
        "end_epoch_ms": t_epoch_end,
        "notes": notes,
    }
    attach_telemetry_to_summary(rec, node_rows)

    print(
        f"  -> comp={rec['completion_s']:.3f}s goodput={rec['goodput_mbps']:.1f}Mbps "
        f"wire={rec['wire_mbps']:.1f}Mbps deliv={rec['delivery_pct']:.2f}% sha={rec['sha_ok']} "
        f"CPU(src/dst)={rec['src_cpu_avg']:.1f}%/{rec['dst_cpu_avg']:.1f}% "
        f"drops(dst/all)={rec['dst_nic_drops']}/{rec['total_nic_drops_all12']} [{notes}]",
        flush=True,
    )
    stop_procs()
    return rec, node_rows, tel_rows


def run_bats_case(
    case_id: str,
    n_batches: int,
    seed: str,
    psi_name: str,
    loss_pct: float,
    src_sha: str,
    logs_dir: Path,
) -> tuple[dict, list[dict], list[dict]]:
    redundancy_pct = ((8.0 * n_batches) / float(BATS_K) - 1.0) * 100.0
    print(
        f"\n===== CASE {case_id} (BATS N={n_batches}, y={redundancy_pct:.1f}%, seed={seed}, psi={psi_name}, loss={loss_pct:g}%/hop) =====",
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
        PATH_A_NAMES + PATH_B_NAMES,
        lambda n: ssh_node(n, f"rm -f /tmp/bats_cmp_{n}.log", check=False, timeout=20),
    )

    b0_a, b0_b = read_m3016_nic_bytes()
    start_telemetry()
    time.sleep(PRE_PAD_SEC)

    gso_flag = " --gso-off" if loss_pct > 0 else ""
    psi_path = f"{REMOTE_DIR}/{psi_name}"
    common = (
        f"--k {BATS_K} --t {BATS_T} --batches {n_batches} --seed {seed} --no-precode "
        f"--reorder-ms {REORDER_MS} --idle-sec {IDLE_SEC} --end-flush-ms {END_FLUSH_MS} "
        f"--ring-mb {RING_MB} --relays 5 --loss-percent 0{gso_flag}"
    )

    ssh_node(
        "m3016",
        f"nohup {REMOTE_BATS_BIN} --role dest --bind 0.0.0.0 --listen {BATS_PORT} "
        f"--output {DEST_OUT_DIR}/out.bin --flows 1 --paths 2 --split-mode batch "
        f"--workers {DEST_WORKERS} {common} --psi {psi_path} >/tmp/bats_cmp_dest.log 2>&1 &",
    )
    if not wait_log("m3016", "/tmp/bats_cmp_dest.log", "bats-line: listening"):
        raise RuntimeError("m3016 bats dest did not listen")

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

    xfer_start_epoch = time.time()
    t_epoch_start = int(xfer_start_epoch * 1000)
    t0 = time.monotonic()

    ssh_node(
        "m3001",
        f"{REMOTE_BATS_BIN} --role source --tx-bind 10.1.1.1 --flow-id 0 --flows 1 "
        f"--input {REMOTE_DATA}/input.bin "
        f"--next 10.1.1.3:{BATS_PORT} --next2 10.1.1.2:{BATS_PORT} "
        f"--tos-a 0x28 --tos-b 0x30 --split-mode batch "
        f"--rate-mbps {BATS_RATE} --workers 1 {common} --psi {psi_path} >/tmp/bats_cmp_source.log 2>&1",
        check=False,
        timeout=240,
    )

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        dtxt = ssh_node("m3016", "grep -E 'gens_ok=|idle timeout' /tmp/bats_cmp_dest.log || true", check=False).stdout
        if "gens_ok=" in dtxt or "idle timeout" in dtxt:
            break
        time.sleep(0.1)

    wall_s = time.monotonic() - t0
    time.sleep(POST_PAD_SEC)
    t_epoch_end = int(time.time() * 1000)

    b1_a, b1_b = read_m3016_nic_bytes()
    tel_rows = stop_and_collect_telemetry(case_id, xfer_start_epoch)

    # Pull source, dest, AND all 10 relay logs
    stxt = ssh_node("m3001", "cat /tmp/bats_cmp_source.log", check=False).stdout
    dtxt = ssh_node("m3016", "cat /tmp/bats_cmp_dest.log", check=False).stdout
    relay_logs_raw = parallel_nodes(
        PATH_A_NAMES + PATH_B_NAMES,
        lambda n: ssh_node(n, f"cat /tmp/bats_cmp_{n}.log 2>/dev/null || true", check=False, timeout=20).stdout,
    )
    relay_logs: dict[str, str] = {n: str(relay_logs_raw[n]) for n in PATH_A_NAMES + PATH_B_NAMES}
    relay_logs["m3016"] = dtxt

    (logs_dir / f"{case_id}_source.log").write_text(stxt)
    (logs_dir / f"{case_id}_dest.log").write_text(dtxt)
    for n in PATH_A_NAMES + PATH_B_NAMES:
        (logs_dir / f"{case_id}_{n}.log").write_text(relay_logs[n])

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
    wire_a_mib = max(0, b1_a - b0_a) / (1024.0 * 1024.0)
    wire_b_mib = max(0, b1_b - b0_b) / (1024.0 * 1024.0)
    wire_mbps = (max(0, b1_a - b0_a) + max(0, b1_b - b0_b)) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0

    scheme = f"BATS (y={redundancy_pct:.2f}%)"
    node_rows = summarize_nodes(case_id, scheme, loss_pct, comp_s, tel_rows, relay_logs=relay_logs)

    rec = {
        "case_id": case_id,
        "scheme": scheme,
        "loss_pct": loss_pct,
        "link_rate_mbps": LINK_RATE_MBPS,
        "file_mib": round(FILE_BYTES / (1024 * 1024), 1),
        "n_batches": n_batches,
        "redundancy_pct": round(redundancy_pct, 2),
        "completion_s": round(comp_s, 3),
        "extrapolated_s": round(comp_s, 1),
        "timed_out": 0,
        "goodput_mbps": round(goodput_mbps, 2),
        "wire_mbps": round(wire_mbps, 2),
        "delivery_pct": round(delivery_pct, 2),
        "sha_ok": int(sha_ok),
        "path_a_mib": round(wire_a_mib, 2),
        "path_b_mib": round(wire_b_mib, 2),
        "start_epoch_ms": t_epoch_start,
        "end_epoch_ms": t_epoch_end,
        "notes": f"OK ({gens_ok}/{total_gens} gens)" if sha_ok else f"FAIL ({gens_ok}/{total_gens} gens, bad={bad_gens})",
    }
    attach_telemetry_to_summary(rec, node_rows)

    print(
        f"  -> comp={rec['completion_s']:.3f}s goodput={rec['goodput_mbps']:.1f}Mbps "
        f"wire={rec['wire_mbps']:.1f}Mbps gens={gens_ok}/{total_gens} sha={rec['sha_ok']} "
        f"CPU(src/rA/rB/dst)={rec['src_cpu_avg']:.1f}%/{rec['relay_a_cpu_avg']:.1f}%/"
        f"{rec['relay_b_cpu_avg']:.1f}%/{rec['dst_cpu_avg']:.1f}% "
        f"drops(dst/all)={rec['dst_nic_drops']}/{rec['total_nic_drops_all12']}",
        flush=True,
    )
    stop_procs()
    return rec, node_rows, tel_rows


def main() -> None:
    losses_env = os.environ.get("LOSS_LIST", "0,1,2,5")
    wanted_losses = {float(x.strip()) for x in losses_env.split(",") if x.strip()}
    tag = os.environ.get("BATS_TAG", "").strip() or (
        f"full_telemetry_{FILE_BYTES // (1024 * 1024)}m_{INTERVAL_MS}ms_" + datetime.now().strftime("%Y%m%d_%H%M%S")
    )
    out_dir = REPO / "build" / "dscp_bats_compare" / tag
    logs_dir = out_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    print(
        f"[bench] file={FILE_BYTES / (1024 * 1024):.1f} MiB telemetry={INTERVAL_MS}ms ({1000 // INTERVAL_MS} Hz) "
        f"link_rate={LINK_RATE_MBPS} raw_udp_rate={RAW_UDP_RATE} losses={sorted(wanted_losses)} out={out_dir}",
        flush=True,
    )

    stop_procs()
    if not SKIP_BUILD:
        sync_and_build()
    if not SKIP_DEPLOY:
        deploy_binaries()
    src_sha = prepare_input_file()

    summary_rows: list[dict] = []
    node_summary_rows: list[dict] = []
    exp_start_ms = int(time.time() * 1000)

    tel_csv_path = out_dir / "telemetry_50ms.csv"
    tel_file = open(tel_csv_path, "w", newline="")
    tel_writer = csv.DictWriter(tel_file, fieldnames=TEL_FIELDS)
    tel_writer.writeheader()

    try:
        for loss_pct, nb, seed, psi_name in LOSS_PROFILES:
            if loss_pct not in wanted_losses:
                continue
            loss_tag = f"{loss_pct:g}pct"
            apply_tc(LINK_RATE_MBPS, loss_pct)

            # 1) Raw DSCP TCP
            rec, nrows, trows = run_raw_case(f"l{loss_tag}_raw_tcp", "tcp", loss_pct, src_sha, logs_dir)
            summary_rows.append(rec)
            node_summary_rows.extend(nrows)
            tel_writer.writerows(trows)
            tel_file.flush()
            if CASE_PAUSE_SEC > 0:
                time.sleep(CASE_PAUSE_SEC)

            # 2) Raw DSCP UDP
            rec, nrows, trows = run_raw_case(f"l{loss_tag}_raw_udp", "udp", loss_pct, src_sha, logs_dir)
            summary_rows.append(rec)
            node_summary_rows.extend(nrows)
            tel_writer.writerows(trows)
            tel_file.flush()
            if CASE_PAUSE_SEC > 0:
                time.sleep(CASE_PAUSE_SEC)

            # 3) BATS with fitted 6-hop Psi and matched redundancy y%
            rec, nrows, trows = run_bats_case(
                f"l{loss_tag}_bats_b{nb}", nb, seed, psi_name, loss_pct, src_sha, logs_dir
            )
            summary_rows.append(rec)
            node_summary_rows.extend(nrows)
            tel_writer.writerows(trows)
            tel_file.flush()
            if CASE_PAUSE_SEC > 0:
                time.sleep(CASE_PAUSE_SEC)
    finally:
        tel_file.close()
        stop_procs()
        clear_tc()

    exp_end_ms = int(time.time() * 1000)

    if summary_rows:
        with open(out_dir / "summary.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()))
            w.writeheader()
            w.writerows(summary_rows)

    if node_summary_rows:
        with open(out_dir / "node_summary.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(node_summary_rows[0].keys()))
            w.writeheader()
            w.writerows(node_summary_rows)

    meta = {
        "tag": tag,
        "file_bytes": FILE_BYTES,
        "file_mib": round(FILE_BYTES / (1024 * 1024), 1),
        "link_rate_mbps": LINK_RATE_MBPS,
        "telemetry_ms": INTERVAL_MS,
        "telemetry_hz": round(1000.0 / INTERVAL_MS, 1),
        "raw_udp_rate_mbps": RAW_UDP_RATE,
        "bats_k": BATS_K,
        "bats_t": BATS_T,
        "loss_list": sorted(wanted_losses),
        "exp_start_ms": exp_start_ms,
        "exp_end_ms": exp_end_ms,
        "grafana_url": (
            f"http://10.173.248.48:3000/d/bats-mesh-16vm/bats-mesh-16-vm-monitor-m3001-m3016"
            f"?orgId=1&from={exp_start_ms}&to={exp_end_ms}"
        ),
    }
    (out_dir / "meta.json").write_text(json.dumps(meta, indent=2))

    if PLOTTER.is_file():
        print(f"\n[plot] generating 50 ms high-precision SVG charts & HTML dashboard in {out_dir}", flush=True)
        run([sys.executable, str(PLOTTER), str(out_dir)], check=True, timeout=180)

    print("\n===== FULL BENCHMARK SUMMARY =====")
    md_path = out_dir / "results.md"
    if md_path.is_file():
        print(md_path.read_text())
    print(f"HTML Dashboard: {out_dir / 'report.html'}")
    print(f"50ms Telemetry: {tel_csv_path}")
    print(f"12-VM Summary:  {out_dir / 'node_summary.csv'}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        stop_procs()
        clear_tc()
        raise
