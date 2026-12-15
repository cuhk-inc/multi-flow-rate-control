#!/usr/bin/env python3
"""Deploy and run dual-path BATS from m3001 (1) to m3016 (16) on the 4x4 VM mesh.

Path A (XY, path_id=0, 6 hops / 5 relays):
  m3001 -> m3002 -> m3003 -> m3004 -> m3008 -> m3012 -> m3016 (enp6s20)

Path B (YX, path_id=1, 6 hops / 5 relays):
  m3001 -> m3005 -> m3009 -> m3013 -> m3014 -> m3015 -> m3016 (enp6s21)

Every intermediate VM runs real bats_recode hop-by-hop; m3001 runs bats_encode
and m3016 runs bats_decode. Does not modify bats_line or any existing repo files.

Env:
  BATS_K=128
  BATS_T=1024
  BATS_BYTES=524288
  BATS_FLOWS=1
  BATS_RATE=200          # total source pacing rate in Mbps (0 = unpaced)
  BATS_LOSS=0            # artificial per-hop DATA loss percent on source & all 10 relays
  BATS_SPLIT_MODE=batch  # batch (even/odd batches across A/B) or flow (even/odd flows)
  BATS_BATCHES=0         # 0 = auto
  BATS_RING_MB=32        # ring buffer MiB per queue (safe for 1.2 GiB VMs)
  BATS_REORDER_MS=15
  BATS_END_FLUSH_MS=200
  BATS_IDLE=20
  BATS_WAIT_SEC=45
  BATS_COPY=0
  BATS_GSO=1
  BATS_SKIP_BUILD=0      # 1 = skip syncing & building on be0
  BATS_SKIP_DEPLOY=0     # 1 = skip deploying binary from be0 to the 12 VMs
  BATS_TAG=
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
import re
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
PROJECTS_DIR = REPO.parent
APP_DIR = REPO / "apps" / "bats_multipath"
BATS_DIR = PROJECTS_DIR / "bats"
CB_DIR = PROJECTS_DIR / "buffer-management-module"

BE0 = os.environ.get("BATS_BE0", "be0")
BE0_BUILD_ROOT = "/home/nclab/bats_lab/bats_multipath_src"
BE0_BIN = f"{BE0_BUILD_ROOT}/bats_multipath"
REMOTE_DIR = "/home/nclab/bats_multipath"
REMOTE_BIN = f"{REMOTE_DIR}/bats_multipath"
REMOTE_DATA = "/tmp/bats_mp_run"
PORT = int(os.environ.get("BATS_PORT", "19000"))

SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=15"]

# Exact 4x4 mesh management IPs (used from be0 with ~/.ssh/id_ed25519_bats)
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

# (node, path_id, rx_bind_ip, next_ip, recode_seed, loss_seed)
PATH_A_RELAYS = [
    ("m3002", 0, "10.1.1.3", "10.1.2.3", 101, 11),
    ("m3003", 0, "10.1.2.3", "10.1.3.3", 102, 12),
    ("m3004", 0, "10.1.3.3", "10.1.4.2", 103, 13),
    ("m3008", 0, "10.1.4.2", "10.2.4.2", 104, 14),
    ("m3012", 0, "10.2.4.2", "10.3.4.2", 105, 15),
]

PATH_B_RELAYS = [
    ("m3005", 1, "10.1.1.2", "10.2.1.2", 201, 21),
    ("m3009", 1, "10.2.1.2", "10.3.1.2", 202, 22),
    ("m3013", 1, "10.3.1.2", "10.4.1.3", 203, 23),
    ("m3014", 1, "10.4.1.3", "10.4.2.3", 204, 24),
    ("m3015", 1, "10.4.2.3", "10.4.3.3", 205, 25),
]

ALL_RELAYS = PATH_A_RELAYS + PATH_B_RELAYS
ALL_NODES = ["m3001"] + [r[0] for r in ALL_RELAYS] + ["m3016"]

K = int(os.environ.get("BATS_K", "128"))
T = int(os.environ.get("BATS_T", "1024"))
NBYTES = int(os.environ.get("BATS_BYTES", "524288"))
FLOWS = int(os.environ.get("BATS_FLOWS", "1"))
RATE = int(os.environ.get("BATS_RATE", "200"))
LOSS = int(os.environ.get("BATS_LOSS", "0"))
SPLIT_MODE = os.environ.get("BATS_SPLIT_MODE", "batch").strip()
BATCHES = int(os.environ.get("BATS_BATCHES", "0"))
RING_MB = int(os.environ.get("BATS_RING_MB", "32"))
REORDER_MS = int(os.environ.get("BATS_REORDER_MS", "15"))
END_FLUSH_MS = int(os.environ.get("BATS_END_FLUSH_MS", "200"))
IDLE = int(os.environ.get("BATS_IDLE", "20"))
WAIT_SEC = int(os.environ.get("BATS_WAIT_SEC", "45"))
SRC_TIMEOUT = int(os.environ.get("BATS_SRC_TIMEOUT", "180"))
COPY = os.environ.get("BATS_COPY", "0") == "1"
GSO_OFF = os.environ.get("BATS_GSO", "1") == "0"
WORKERS = os.environ.get("BATS_WORKERS", "1").strip()
DEST_WORKERS = os.environ.get("BATS_DEST_WORKERS", "2").strip()
SKIP_BUILD = os.environ.get("BATS_SKIP_BUILD", "0") == "1"
SKIP_DEPLOY = os.environ.get("BATS_SKIP_DEPLOY", "0") == "1"


def run(cmd: list[str], check: bool = True, timeout: int = 120) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout)
    if check and proc.returncode != 0:
        sys.stderr.write("FAIL: " + " ".join(cmd) + "\n")
        sys.stderr.write(proc.stdout[-2000:] + proc.stderr[-2000:])
        raise SystemExit(proc.returncode or 1)
    return proc


def ssh_be0(script: str, check: bool = True, timeout: int = 120) -> subprocess.CompletedProcess[str]:
    return run(["ssh", "-n", *SSH_OPTS, BE0, script], check=check, timeout=timeout)


def ssh_node(node: str, script: str, check: bool = True, timeout: int = 120) -> subprocess.CompletedProcess[str]:
    return run(["ssh", "-n", *SSH_OPTS, node, script], check=check, timeout=timeout)


def parallel_nodes(nodes: list[str], fn) -> dict[str, object]:
    out = {}
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        futs = {n: pool.submit(fn, n) for n in nodes}
        for n, fut in futs.items():
            out[n] = fut.result()
    return out


def stop_all() -> None:
    parallel_nodes(
        ALL_NODES,
        lambda n: ssh_node(n, "pkill -f '[b]ats_multipath' >/dev/null 2>&1 || true", check=False, timeout=20),
    )
    time.sleep(0.25)


def sync_and_build() -> None:
    print("sync & build bats_multipath on be0", flush=True)
    ssh_be0(f"mkdir -p {BE0_BUILD_ROOT}/app {BE0_BUILD_ROOT}/bats {BE0_BUILD_ROOT}/cb/include {BE0_BUILD_ROOT}/cb/src")
    app_files = [
        str(APP_DIR / "bats_multipath.c"),
        str(APP_DIR / "bats_mp_internal.h"),
        str(APP_DIR / "bats_mp_net.c"),
        str(APP_DIR / "bats_mp_precode.c"),
        str(APP_DIR / "bats_mp_source.c"),
        str(APP_DIR / "bats_mp_relay_io.c"),
        str(APP_DIR / "bats_mp_relay.c"),
        str(APP_DIR / "bats_mp_dest.c"),
        str(APP_DIR / "psi_default.h"),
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
    build_cmd = (
        f"make -C {BE0_BUILD_ROOT}/app "
        f"BATS_DIR={BE0_BUILD_ROOT}/bats "
        f"CB_DIR={BE0_BUILD_ROOT}/cb "
        f"OUT_DIR={BE0_BUILD_ROOT} "
        f"BIN={BE0_BIN} clean all"
    )
    proc = ssh_be0(build_cmd, timeout=120)
    if proc.stdout.strip():
        print(proc.stdout.strip(), flush=True)
    if proc.stderr.strip():
        print(proc.stderr.strip(), flush=True)


def deploy_binary() -> None:
    print("deploy binary from be0 to 12 VMs (m3001, Path A, Path B, m3016)", flush=True)
    ips = " ".join(NODE_MGMT[n] for n in ALL_NODES)
    script = f"""set -euo pipefail
KEY=~/.ssh/id_ed25519_bats
OPTS="-i $KEY -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10"
pids=""
for ip in {ips}; do
  (
    ssh $OPTS nclab@$ip "mkdir -p {REMOTE_DIR} {REMOTE_DATA}"
    scp -q $OPTS {BE0_BIN} nclab@$ip:{REMOTE_BIN}
    ssh $OPTS nclab@$ip "chmod +x {REMOTE_BIN}"
  ) &
  pids="$pids $!"
done
fail=0
for p in $pids; do wait "$p" || fail=1; done
exit $fail
"""
    ssh_be0(script, timeout=120)


def read_m3016_nic_stats() -> dict[str, int]:
    out = ssh_node(
        "m3016",
        "echo $(cat /sys/class/net/enp6s20/statistics/rx_packets) "
        "$(cat /sys/class/net/enp6s20/statistics/rx_bytes) "
        "$(cat /sys/class/net/enp6s21/statistics/rx_packets) "
        "$(cat /sys/class/net/enp6s21/statistics/rx_bytes)",
    ).stdout.strip().split()
    return {
        "a_pkts": int(out[0]),
        "a_bytes": int(out[1]),
        "b_pkts": int(out[2]),
        "b_bytes": int(out[3]),
    }


def wait_log(node: str, path: str, pat: str, retries: int = 80) -> bool:
    q = pat.replace("'", "'\\''")
    for _ in range(retries):
        if ssh_node(node, f"grep -q '{q}' {path}", check=False, timeout=15).returncode == 0:
            return True
        time.sleep(0.1)
    return False


def field(text: str, key: str) -> str:
    m = re.search(rf"(?:^|\s){re.escape(key)}=([^\s]+)", text)
    return m.group(1) if m else ""


def sum_field(text: str, key: str) -> int:
    return sum(int(m) for m in re.findall(rf"(?:^|\s){re.escape(key)}=([0-9]+)", text))


def main() -> None:
    if SPLIT_MODE not in ("batch", "flow"):
        raise SystemExit("BATS_SPLIT_MODE must be batch or flow")
    if SPLIT_MODE == "flow" and FLOWS < 2:
        raise SystemExit("BATS_SPLIT_MODE=flow requires BATS_FLOWS >= 2 to use both paths")

    out_dir = REPO / "build" / "bats_mesh_1_16"
    tag = os.environ.get("BATS_TAG", "").strip()
    if tag:
        out_dir = out_dir / tag
    out_dir.mkdir(parents=True, exist_ok=True)

    stop_all()
    if not SKIP_BUILD:
        sync_and_build()
    if not SKIP_DEPLOY:
        deploy_binary()

    print("preflight hop pings (Path A & Path B)", flush=True)
    hops = [
        ("m3001", "10.1.1.3"),
        ("m3001", "10.1.1.2"),
    ] + [(n, nxt) for n, _, _, nxt, _, _ in ALL_RELAYS]
    with ThreadPoolExecutor(max_workers=len(hops)) as pool:
        futs = [
            (n, nxt, pool.submit(ssh_node, n, f"ping -c 1 -W 2 {nxt} >/dev/null", True, 20))
            for n, nxt in hops
        ]
        for n, nxt, fut in futs:
            fut.result()

    # Prepare input file(s) on m3001 and clean old logs/outputs
    print(f"prepare input on m3001 (flows={FLOWS}, bytes={NBYTES})", flush=True)
    ssh_node(
        "m3001",
        f"""mkdir -p {REMOTE_DATA}
rm -f {REMOTE_DATA}/in.bin {REMOTE_DATA}/in.bin.[0-9]* /tmp/bats_mp_*.log
python3 - <<'PY'
flows = {FLOWS}
nbytes = {NBYTES}
for flow in range(flows):
    block = bytes(((flow + 1) * i * 17 + 3 + flow) & 255 for i in range(65536))
    path = '{REMOTE_DATA}/in.bin' if flow == 0 else f'{REMOTE_DATA}/in.bin.{{flow}}'
    left = nbytes
    with open(path, 'wb') as f:
        while left:
            n = min(left, len(block))
            f.write(block[:n])
            left -= n
PY""",
        timeout=120,
    )
    ssh_node("m3016", f"mkdir -p {REMOTE_DATA}; rm -f {REMOTE_DATA}/out.bin {REMOTE_DATA}/out.bin.[0-9]* /tmp/bats_mp_dest.log")
    parallel_nodes(
        [r[0] for r in ALL_RELAYS],
        lambda n: ssh_node(n, f"rm -f /tmp/bats_mp_{n}.log", check=False, timeout=20),
    )

    copy_flag = " --copy" if COPY else ""
    gso_flag = " --gso-off" if GSO_OFF else ""
    batches_flag = f" --batches {BATCHES}" if BATCHES else ""
    worker_flag = f" --workers {WORKERS}" if WORKERS else ""
    dest_worker_flag = f" --workers {DEST_WORKERS}" if DEST_WORKERS else worker_flag
    common = (
        f"--k {K} --t {T} --seed 0xB175 --reorder-ms {REORDER_MS} --idle-sec {IDLE} "
        f"--end-flush-ms {END_FLUSH_MS} --ring-mb {RING_MB} --relays 5 "
        f"--loss-percent {LOSS} --rate-mbps {RATE}{batches_flag}{copy_flag}{gso_flag}"
    )

    nic0 = read_m3016_nic_stats()

    # 1. Start dest on m3016 (listen 0.0.0.0:PORT so both enp6s20 & enp6s21 arrive)
    dest_log = "/tmp/bats_mp_dest.log"
    dest_paths = 2 if SPLIT_MODE == "batch" else 1
    ssh_node(
        "m3016",
        f"nohup {REMOTE_BIN} --role dest --bind 0.0.0.0 --listen {PORT} "
        f"--output {REMOTE_DATA}/out.bin --flows {FLOWS} --paths {dest_paths} "
        f"--split-mode {SPLIT_MODE} {common}{dest_worker_flag} >{dest_log} 2>&1 &",
    )
    if not wait_log("m3016", dest_log, "bats-line: listening"):
        print(ssh_node("m3016", f"cat {dest_log}", check=False).stdout)
        raise SystemExit("m3016 dest did not listen")

    # 2. Start all 10 relays in parallel
    def start_relay(spec: tuple[str, int, str, str, int, int]) -> None:
        node, pid, rx_ip, next_ip, rseed, lseed = spec
        log = f"/tmp/bats_mp_{node}.log"
        if SPLIT_MODE == "batch":
            r_flows = FLOWS
            r_paths = 2
        else:
            r_flows = (FLOWS + 1 - pid) // 2
            r_paths = 1
        cmd = (
            f"nohup {REMOTE_BIN} --role relay --bind {rx_ip} --listen {PORT} "
            f"--next {next_ip}:{PORT} --paths {r_paths} --path-id {pid} "
            f"--split-mode {SPLIT_MODE} --flows {r_flows} "
            f"--recode-seed {rseed} --loss-seed {lseed} {common} >{log} 2>&1 &"
        )
        ssh_node(node, cmd)
        if not wait_log(node, log, "bats-line: listening"):
            txt = ssh_node(node, f"cat {log}", check=False).stdout
            raise RuntimeError(f"relay {node} did not listen:\n{txt}")

    with ThreadPoolExecutor(max_workers=len(ALL_RELAYS)) as pool:
        futs = [pool.submit(start_relay, spec) for spec in ALL_RELAYS]
        for fut in futs:
            fut.result()

    print(
        f"start source on m3001 (mode={SPLIT_MODE}, K={K}, T={T}, bytes={NBYTES}, "
        f"flows={FLOWS}, rate={RATE} Mbps, loss={LOSS}%/hop)",
        flush=True,
    )
    t0 = time.monotonic()
    src_log = "/tmp/bats_mp_source.log"
    if FLOWS == 1:
        src_cmd = (
            f"{REMOTE_BIN} --role source --tx-bind 10.1.1.1 --flow-id 0 --flows 1 "
            f"--input {REMOTE_DATA}/in.bin "
            f"--next 10.1.1.3:{PORT} --next2 10.1.1.2:{PORT} "
            f"--split-mode {SPLIT_MODE} --loss-seed 1 {common}{worker_flag} "
            f">{src_log} 2>&1"
        )
    else:
        src_cmd = "fail=0\npids=\n"
        for f in range(FLOWS):
            in_path = f"{REMOTE_DATA}/in.bin" if f == 0 else f"{REMOTE_DATA}/in.bin.{f}"
            src_cmd += (
                f"{REMOTE_BIN} --role source --tx-bind 10.1.1.1 --flow-id {f} --flows 1 "
                f"--input {in_path} --next 10.1.1.3:{PORT} --next2 10.1.1.2:{PORT} "
                f"--split-mode {SPLIT_MODE} --loss-seed {f + 1} {common}{worker_flag} "
                f">/tmp/bats_mp_source.{f}.log 2>&1 &\n"
                'pids="$pids $!"\n'
            )
        src_cmd += (
            'for p in $pids; do wait "$p" || fail=1; done\n'
            f"cat /tmp/bats_mp_source.*.log > {src_log}\n"
            'exit "$fail"\n'
        )
    src = ssh_node("m3001", src_cmd, check=False, timeout=SRC_TIMEOUT)
    if src.returncode != 0:
        sys.stderr.write("source failed:\n" + ssh_node("m3001", f"cat {src_log}", check=False).stdout)
        stop_all()
        raise SystemExit(src.returncode or 1)

    # Wait for dest completion
    deadline = time.monotonic() + WAIT_SEC
    dest_done = False
    while time.monotonic() < deadline:
        txt = ssh_node("m3016", f"grep -E 'gens_ok=|idle timeout' {dest_log} || true", check=False).stdout
        if "gens_ok=" in txt or "idle timeout" in txt:
            dest_done = "gens_ok=" in txt
            break
        time.sleep(0.2)

    # Give relays a brief moment to finish writing their summary lines
    if dest_done:
        r_deadline = time.monotonic() + max(END_FLUSH_MS / 1000.0 + 3.0, 5.0)
        while time.monotonic() < r_deadline:
            ready = parallel_nodes(
                [r[0] for r in ALL_RELAYS],
                lambda n: ssh_node(n, f"grep -q achieved_mbps= /tmp/bats_mp_{n}.log", check=False, timeout=15).returncode == 0,
            )
            if all(ready.values()):
                break
            time.sleep(0.3)

    e2e_s = time.monotonic() - t0
    nic1 = read_m3016_nic_stats()

    # Collect all logs
    logs: dict[str, str] = {}
    logs["m3001"] = ssh_node("m3001", f"cat {src_log}", check=False).stdout
    logs["m3016"] = ssh_node("m3016", f"cat {dest_log}", check=False).stdout
    relay_logs = parallel_nodes(
        [r[0] for r in ALL_RELAYS],
        lambda n: ssh_node(n, f"cat /tmp/bats_mp_{n}.log", check=False).stdout,
    )
    for n, txt in relay_logs.items():
        logs[n] = str(txt)
    for n, txt in logs.items():
        (out_dir / f"{n}.log").write_text(txt)

    if not dest_done:
        for n in ALL_NODES:
            print(f"===== {n} =====")
            print(logs[n], end="" if logs[n].endswith("\n") else "\n")
        stop_all()
        raise SystemExit("dest m3016 did not finish decode")

    # Verify SHA-256 across all flows
    src_hashes = ssh_node(
        "m3001",
        f"for f in $(seq 0 {FLOWS - 1}); do "
        f"p={REMOTE_DATA}/in.bin; [ $f -gt 0 ] && p=$p.$f; sha256sum $p | awk '{{print $1}}'; done",
    ).stdout.strip().splitlines()
    dst_hashes = ssh_node(
        "m3016",
        f"for f in $(seq 0 {FLOWS - 1}); do "
        f"p={REMOTE_DATA}/out.bin; [ $f -gt 0 ] && p=$p.$f; "
        f"[ -f $p ] && sha256sum $p | awk '{{print $1}}' || echo MISSING; done",
    ).stdout.strip().splitlines()
    sha_ok = len(src_hashes) == FLOWS and src_hashes == dst_hashes

    # Check real BATS markers
    errors = []
    if "api=bats_encode" not in logs["m3001"] or "unit_coeff_ok=1" not in logs["m3001"]:
        errors.append("m3001 missing bats_encode / unit_coeff_ok=1")
    for n, _, _, _, _, _ in ALL_RELAYS:
        if "api=bats_recode" not in logs[n]:
            errors.append(f"{n} missing api=bats_recode")
    if "api=bats_decode" not in logs["m3016"]:
        errors.append("m3016 missing api=bats_decode")
    if not COPY:
        dense = int(field(logs["m3016"], "dense_coeff_packets") or "0")
        if dense <= 0:
            errors.append("m3016 dense_coeff_packets <= 0 (recoding did not occur)")

    da_pkts = nic1["a_pkts"] - nic0["a_pkts"]
    da_bytes = nic1["a_bytes"] - nic0["a_bytes"]
    db_pkts = nic1["b_pkts"] - nic0["b_pkts"]
    db_bytes = nic1["b_bytes"] - nic0["b_bytes"]
    if da_pkts <= 0 or db_pkts <= 0:
        errors.append(f"both NIC paths must carry traffic: enp6s20(A)={da_pkts} pkts, enp6s21(B)={db_pkts} pkts")

    print("\n===== 1 -> 16 Dual-Path Summary =====")
    print(
        f"m3001 (source): raw_mbps={sum_field(logs['m3001'], 'raw_mbps')} "
        f"tx_mbps={sum_field(logs['m3001'], 'achieved_mbps')} "
        f"path0_pkts={sum_field(logs['m3001'], 'path0_pkts')} "
        f"path1_pkts={sum_field(logs['m3001'], 'path1_pkts')} "
        f"loss_drops={sum_field(logs['m3001'], 'loss_drops')}"
    )
    print("--- Path A (m3001 -> m3002 -> m3003 -> m3004 -> m3008 -> m3012 -> m3016) ---")
    for n, _, _, _, _, _ in PATH_A_RELAYS:
        t = logs[n]
        print(
            f"  {n}: rx_mbps={field(t, 'rx_mbps')} tx_mbps={field(t, 'achieved_mbps')} "
            f"recoded={field(t, 'batches_recoded')} full={field(t, 'full_batches')} "
            f"partial={field(t, 'partial_batches')} empty={field(t, 'empty_batches')} "
            f"loss={field(t, 'loss_drops')} sock_drops={field(t, 'socket_drops')}"
        )
    print("--- Path B (m3001 -> m3005 -> m3009 -> m3013 -> m3014 -> m3015 -> m3016) ---")
    for n, _, _, _, _, _ in PATH_B_RELAYS:
        t = logs[n]
        print(
            f"  {n}: rx_mbps={field(t, 'rx_mbps')} tx_mbps={field(t, 'achieved_mbps')} "
            f"recoded={field(t, 'batches_recoded')} full={field(t, 'full_batches')} "
            f"partial={field(t, 'partial_batches')} empty={field(t, 'empty_batches')} "
            f"loss={field(t, 'loss_drops')} sock_drops={field(t, 'socket_drops')}"
        )
    print(
        f"m3016 (dest):   rx_mbps={field(logs['m3016'], 'rx_mbps')} "
        f"decoded_mbps={field(logs['m3016'], 'decoded_mbps')} "
        f"gens_ok={field(logs['m3016'], 'gens_ok')} ok={field(logs['m3016'], 'ok')} "
        f"path0_pkts={field(logs['m3016'], 'path0_pkts')} "
        f"path1_pkts={field(logs['m3016'], 'path1_pkts')} "
        f"dense={field(logs['m3016'], 'dense_coeff_packets')} "
        f"bp={field(logs['m3016'], 'bp')} inact={field(logs['m3016'], 'inact')}"
    )
    print(
        f"m3016 NIC RX:   enp6s20(PathA)={da_pkts} pkts ({da_bytes / 1024:.1f} KiB) | "
        f"enp6s21(PathB)={db_pkts} pkts ({db_bytes / 1024:.1f} KiB)"
    )

    goodput = (NBYTES * FLOWS * 8 / 1e6) / e2e_s if e2e_s > 0 and sha_ok else 0.0
    status = "PASS" if sha_ok and not errors else "FAIL"
    print(
        f"\n{status} dual-path 1->16 mode={SPLIT_MODE} flows={FLOWS} bytes={NBYTES} "
        f"K={K} T={T} loss={LOSS}% rate={RATE} sha={int(sha_ok)} "
        f"e2e_s={e2e_s:.3f} goodput_mbps={goodput:.1f}"
    )
    if errors:
        for e in errors:
            sys.stderr.write("ERROR: " + e + "\n")
    stop_all()
    if not sha_ok or errors:
        raise SystemExit(1)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        stop_all()
        raise
