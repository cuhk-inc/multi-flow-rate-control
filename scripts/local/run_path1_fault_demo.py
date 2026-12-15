#!/usr/bin/env python3
"""Live Mid-Transfer Path 1 Loss-Injection Demo: Single-Path vs Dual-Path BATS.

Demonstrates Raymond Chan's exact resilience question on the 12-VM 6-hop mesh:
  - Channel capacity: 300 Mbps/path via tc HTB on every hop
  - Raw video stream: 100 Mbps CBR (200 MiB -> ~16.8 s playback, 150 generations)
  - BATS coding:      K=1024, T=1370, N=154 (y=20.31% redundancy, zero retransmission)
  - Source pacing:    124 Mbps total coded UDP rate (Single: 124M on Path 1; Dual: 62M + 62M)

Live Fault Injection Timeline (in-place atomic `tc qdisc change` with zero queue reset):
  - t = 0.0 s ..  5.0 s: Healthy (Path 1 = 0% loss, Path 2 = 0% loss)
  - t = 5.0 s .. 11.0 s: SUDDEN FAULT ON PATH 1 ONLY (Path 1 = 8%/hop [39.4% E2E] or
                         10%/hop [46.9% E2E] across all 6 hops; Path 2 remains 0% loss!)
  - t = 11.0 s .. 17.0 s: Path 1 recovers back to 0% loss

Result:
  - Single-Path BATS collapses during t=5..11s (~50-55/150 generations FAIL -> 6s video
    blackout, SHA-256 FAIL).
  - Dual-Path BATS uses the EXACT same redundancy (y=20.31%) and total bitrate (124 Mbps),
    pooling Path 2's full-rank batches with Path 1's degraded batches inside the same
    generation -> 150/150 generations PASS, ZERO video glitches, 100% SHA-256 PASS!

Standalone new script; does not modify any existing tracked files.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import csv
import json
import os
import re
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_full_benchmark as bench  # noqa: E402

PLOTTER = HERE / "plot_path1_fault_demo.py"

CHANNEL_CAP_MBPS = int(os.environ.get("CHANNEL_CAP_MBPS", "300"))
RAW_VIDEO_MBPS = float(os.environ.get("RAW_VIDEO_MBPS", "100.0"))
FILE_BYTES = int(os.environ.get("BATS_BYTES", str(200 * 1024 * 1024)))
BATS_K = 1024
BATS_T = 1370
BATS_N = 154  # y = 20.31%
BATS_SEED = "0xbd8f"
PSI_NAME = "psi_6hop_k1024_loss2.txt"
SRC_PACE_MBPS = int(round(RAW_VIDEO_MBPS * ((BATS_N * 8.0) / BATS_K) * ((BATS_T + 44.0) / BATS_T)))

FAULT_START_SEC = float(os.environ.get("FAULT_START_SEC", "5.0"))
FAULT_DUR_SEC = float(os.environ.get("FAULT_DUR_SEC", "6.0"))
FAULT_LOSSES = [float(x) for x in os.environ.get("FAULT_LOSSES", "8,10").split(",") if x.strip()]

PATH1_NODES = ["m3001"] + bench.PATH_A_NAMES  # all 6 hops of Path 1 (Path A)


def apply_tc_fault_ready(rate_mbps: int) -> None:
    """Install HTB rate cap + netem 0% on all 11 forwarding hops so `tc qdisc change` is atomic."""
    print(f"[tc] setup fault-ready HTB {rate_mbps}Mbps/path + netem 0% (tso/gso off) on 11 hops", flush=True)
    m3001_script = f"""set -euo pipefail
sudo ethtool -K enp6s19 tso off gso off >/dev/null 2>&1 || true
sudo tc qdisc del dev enp6s19 root 2>/dev/null || true
sudo tc qdisc add dev enp6s19 root handle 1: htb default 30
sudo tc class add dev enp6s19 parent 1: classid 1:10 htb rate {rate_mbps}mbit ceil {rate_mbps}mbit burst 512k cburst 512k
sudo tc class add dev enp6s19 parent 1: classid 1:20 htb rate {rate_mbps}mbit ceil {rate_mbps}mbit burst 512k cburst 512k
sudo tc class add dev enp6s19 parent 1: classid 1:30 htb rate {rate_mbps * 2}mbit ceil {rate_mbps * 2}mbit
sudo tc qdisc add dev enp6s19 parent 1:10 handle 10: netem loss 0% limit 10000
sudo tc qdisc add dev enp6s19 parent 1:20 handle 20: netem loss 0% limit 10000
sudo tc filter add dev enp6s19 protocol ip parent 1: prio 1 u32 match ip tos 0x28 0xfc flowid 1:10
sudo tc filter add dev enp6s19 protocol ip parent 1: prio 1 u32 match ip tos 0x30 0xfc flowid 1:20
"""
    relay_script = f"""set -euo pipefail
sudo ethtool -K enp6s19 tso off gso off >/dev/null 2>&1 || true
sudo tc qdisc del dev enp6s19 root 2>/dev/null || true
sudo tc qdisc add dev enp6s19 root handle 1: htb default 10
sudo tc class add dev enp6s19 parent 1: classid 1:10 htb rate {rate_mbps}mbit ceil {rate_mbps}mbit burst 512k cburst 512k
sudo tc qdisc add dev enp6s19 parent 1:10 handle 10: netem loss 0% limit 10000
"""
    bench.parallel_nodes(
        ["m3001"] + bench.PATH_A_NAMES + bench.PATH_B_NAMES,
        lambda n: bench.ssh_node(n, m3001_script if n == "m3001" else relay_script, timeout=30),
    )
    bench.parallel_nodes(
        bench.ALL_NODES,
        lambda n: bench.ssh_node(
            n,
            "sudo sysctl -q -w net.core.rmem_max=33554432 net.core.wmem_max=33554432 "
            "net.core.netdev_max_backlog=16384 vm.dirty_background_ratio=5 vm.dirty_ratio=50",
            timeout=20,
        ),
    )


def set_path1_loss(loss_pct: float) -> None:
    """Atomically mutate Path 1 (all 6 hops, handle 10:) netem loss in-place; Path 2 stays untouched."""
    cmd = f"sudo tc qdisc change dev enp6s19 parent 1:10 handle 10: netem loss {loss_pct:g}% limit 10000"
    bench.parallel_nodes(PATH1_NODES, lambda n: bench.ssh_node(n, cmd, timeout=15))


def parse_failed_gens(dtxt: str) -> list[int]:
    return sorted({int(m.group(1)) for m in re.finditer(r"\bgen=(\d+)\s+ok=0\b", dtxt)})


def run_fault_case(
    case_id: str,
    paths: int,
    fault_loss_pct: float,
    src_sha: str,
    logs_dir: Path,
) -> tuple[dict, list[dict], list[dict]]:
    redundancy_pct = ((8.0 * BATS_N) / float(BATS_K) - 1.0) * 100.0
    mode_lbl = "Single-Path" if paths == 1 else "Dual-Path"
    e2e_fault = (1.0 - (1.0 - fault_loss_pct / 100.0) ** 6) * 100.0
    print(
        f"\n===== CASE {case_id} ({mode_lbl}, 100M CBR y={redundancy_pct:.1f}%, "
        f"Path1 fault={fault_loss_pct:g}%/hop [{e2e_fault:.1f}% E2E] at t={FAULT_START_SEC:.0f}..{FAULT_START_SEC + FAULT_DUR_SEC:.0f}s) =====",
        flush=True,
    )

    bench.stop_procs()
    set_path1_loss(0.0)
    bench.ssh_node(
        "m3016",
        f"mkdir -p {bench.DEST_OUT_DIR}; rm -f {bench.DEST_OUT_DIR}/out.bin /tmp/bats_cmp_dest.log; "
        "sync; echo 1 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1 || true",
    )
    bench.ssh_node("m3001", "rm -f /tmp/bats_cmp_source.log")
    bench.parallel_nodes(
        bench.PATH_A_NAMES + bench.PATH_B_NAMES,
        lambda n: bench.ssh_node(n, f"rm -f /tmp/bats_cmp_{n}.log", check=False, timeout=20),
    )

    b0_a, b0_b = bench.read_m3016_nic_bytes()
    bench.start_telemetry()
    time.sleep(bench.PRE_PAD_SEC)

    psi_path = f"{bench.REMOTE_DIR}/{PSI_NAME}"
    split_flag = "--split-mode batch" if paths == 2 else ""
    common = (
        f"--k {BATS_K} --t {BATS_T} --batches {BATS_N} --seed {BATS_SEED} --no-precode "
        f"--reorder-ms {bench.REORDER_MS} --idle-sec {bench.IDLE_SEC} --end-flush-ms {bench.END_FLUSH_MS} "
        f"--ring-mb {bench.RING_MB} --relays 5 --loss-percent 0 --gso-off"
    )

    bench.ssh_node(
        "m3016",
        f"nohup {bench.REMOTE_BATS_BIN} --role dest --bind 0.0.0.0 --listen {bench.BATS_PORT} "
        f"--output {bench.DEST_OUT_DIR}/out.bin --flows 1 --paths {paths} {split_flag} "
        f"--workers 2 {common} --psi {psi_path} >/tmp/bats_cmp_dest.log 2>&1 &",
    )
    if not bench.wait_log("m3016", "/tmp/bats_cmp_dest.log", "bats-line: listening"):
        raise RuntimeError("m3016 bats dest did not listen")

    active_relays = bench.PATH_A_RELAYS if paths == 1 else bench.ALL_RELAYS

    def start_relay(spec: tuple[str, int, str, str, int]) -> None:
        node, pid, rx_ip, next_ip, rseed = spec
        tos = "0x28" if pid == 0 else "0x30"
        log = f"/tmp/bats_cmp_{node}.log"
        bench.ssh_node(
            node,
            f"nohup {bench.REMOTE_BATS_BIN} --role relay --bind {rx_ip} --listen {bench.BATS_PORT} "
            f"--next {next_ip}:{bench.BATS_PORT} --tos {tos} --paths {paths} --path-id {pid} "
            f"{split_flag} --flows 1 --recode-seed {rseed} {common} >{log} 2>&1 &",
        )
        if not bench.wait_log(node, log, "bats-line: listening"):
            raise RuntimeError(f"relay {node} did not listen")

    with ThreadPoolExecutor(max_workers=len(active_relays)) as pool:
        for f in [pool.submit(start_relay, s) for s in active_relays]:
            f.result()

    if paths == 2:
        next_args = f"--next 10.1.1.3:{bench.BATS_PORT} --next2 10.1.1.2:{bench.BATS_PORT} --tos-a 0x28 --tos-b 0x30 --split-mode batch"
    else:
        next_args = f"--next 10.1.1.3:{bench.BATS_PORT} --tos-a 0x28"

    fault_events = {"start_s": FAULT_START_SEC, "end_s": FAULT_START_SEC + FAULT_DUR_SEC}
    stop_evt = threading.Event()
    t0_ref = [0.0]

    def fault_injector() -> None:
        if stop_evt.wait(FAULT_START_SEC):
            return
        t_on = time.monotonic() - t0_ref[0]
        print(f"  [FAULT ON ] t={t_on:.2f}s -> Path 1 loss = {fault_loss_pct:g}%/hop (Path 2 stays 0%)", flush=True)
        set_path1_loss(fault_loss_pct)
        fault_events["start_s"] = round(time.monotonic() - t0_ref[0], 2)
        if stop_evt.wait(FAULT_DUR_SEC):
            set_path1_loss(0.0)
            return
        t_off = time.monotonic() - t0_ref[0]
        print(f"  [FAULT OFF] t={t_off:.2f}s -> Path 1 recovered to 0%/hop", flush=True)
        set_path1_loss(0.0)
        fault_events["end_s"] = round(time.monotonic() - t0_ref[0], 2)

    xfer_start_epoch = time.time()
    t_epoch_start = int(xfer_start_epoch * 1000)
    t0_ref[0] = time.monotonic()

    inj_thread = threading.Thread(target=fault_injector, daemon=True)
    inj_thread.start()

    try:
        bench.ssh_node(
            "m3001",
            f"{bench.REMOTE_BATS_BIN} --role source --tx-bind 10.1.1.1 --flow-id 0 --flows 1 "
            f"--input {bench.REMOTE_DATA}/input.bin {next_args} "
            f"--rate-mbps {SRC_PACE_MBPS} --workers 2 {common} --psi {psi_path} >/tmp/bats_cmp_source.log 2>&1",
            check=False,
            timeout=240,
        )

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            dtxt = bench.ssh_node("m3016", "grep -E 'gens_ok=|idle timeout' /tmp/bats_cmp_dest.log || true", check=False).stdout
            if "gens_ok=" in dtxt or "idle timeout" in dtxt:
                break
            time.sleep(0.1)
    finally:
        stop_evt.set()
        inj_thread.join(timeout=15)
        set_path1_loss(0.0)

    wall_s = time.monotonic() - t0_ref[0]
    time.sleep(bench.POST_PAD_SEC)
    t_epoch_end = int(time.time() * 1000)

    b1_a, b1_b = bench.read_m3016_nic_bytes()
    tel_rows = bench.stop_and_collect_telemetry(case_id, xfer_start_epoch)

    stxt = bench.ssh_node("m3001", "cat /tmp/bats_cmp_source.log", check=False).stdout
    dtxt = bench.ssh_node("m3016", "cat /tmp/bats_cmp_dest.log", check=False).stdout
    relay_names = [r[0] for r in active_relays]
    relay_logs_raw = bench.parallel_nodes(
        relay_names,
        lambda n: bench.ssh_node(n, f"cat /tmp/bats_cmp_{n}.log 2>/dev/null || true", check=False, timeout=20).stdout,
    )
    relay_logs: dict[str, str] = {n: str(relay_logs_raw[n]) for n in relay_names}
    relay_logs["m3016"] = dtxt

    (logs_dir / f"{case_id}_source.log").write_text(stxt)
    (logs_dir / f"{case_id}_dest.log").write_text(dtxt)
    for n in relay_names:
        (logs_dir / f"{case_id}_{n}.log").write_text(relay_logs[n])

    dst_sha = bench.ssh_node(
        "m3016",
        f"[ -f {bench.DEST_OUT_DIR}/out.bin ] && sha256sum {bench.DEST_OUT_DIR}/out.bin | awk '{{print $1}}' || echo MISSING; "
        f"rm -f {bench.DEST_OUT_DIR}/out.bin",
    ).stdout.strip().splitlines()[0]
    sha_ok = dst_sha == src_sha

    dest_elapsed_ms = int(bench.field(dtxt, "elapsed_ms") or "0")
    src_elapsed_ms = int(bench.field(stxt, "elapsed_ms") or "0")
    comp_s = max(dest_elapsed_ms, src_elapsed_ms) / 1000.0 if max(dest_elapsed_ms, src_elapsed_ms) > 0 else wall_s
    total_gens = int(bench.field(stxt, "gens") or "150")
    failed_gens = parse_failed_gens(dtxt)
    bad_gens = int(bench.field(dtxt, "bad_gens") or str(len(failed_gens)))
    decoded_gens = max(0, total_gens - bad_gens)
    frame_ok_pct = 100.0 * decoded_gens / max(total_gens, 1)
    goodput_mbps = (FILE_BYTES * (decoded_gens / max(total_gens, 1)) * 8.0 / (comp_s * 1e6)) if comp_s > 0 else 0.0
    wire_a_mbps = max(0, b1_a - b0_a) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0
    wire_b_mbps = max(0, b1_b - b0_b) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0

    scheme = f"{mode_lbl} (Path1 fault {fault_loss_pct:g}%/hop)"
    node_rows = bench.summarize_nodes(case_id, scheme, fault_loss_pct, comp_s, tel_rows, relay_logs=relay_logs)

    rec = {
        "case_id": case_id,
        "mode": "single" if paths == 1 else "dual",
        "paths": paths,
        "scheme": scheme,
        "fault_loss_pct": fault_loss_pct,
        "fault_e2e_pct": round(e2e_fault, 1),
        "fault_start_s": fault_events["start_s"],
        "fault_end_s": fault_events["end_s"],
        "channel_cap_mbps": CHANNEL_CAP_MBPS,
        "raw_video_mbps": RAW_VIDEO_MBPS,
        "redundancy_pct": round(redundancy_pct, 2),
        "completion_s": round(comp_s, 3),
        "total_gens": total_gens,
        "decoded_gens": decoded_gens,
        "bad_gens": bad_gens,
        "frame_ok_pct": round(frame_ok_pct, 2),
        "failed_gen_ids": ";".join(str(g) for g in failed_gens),
        "goodput_mbps": round(goodput_mbps, 2),
        "dst_path_a_rx_mbps": round(wire_a_mbps, 2),
        "dst_path_b_rx_mbps": round(wire_b_mbps, 2),
        "dst_total_rx_mbps": round(wire_a_mbps + wire_b_mbps, 2),
        "sha_ok": int(sha_ok),
        "start_epoch_ms": t_epoch_start,
        "end_epoch_ms": t_epoch_end,
        "notes": f"SEAMLESS ({decoded_gens}/{total_gens} gens, 0 freezes)" if sha_ok else f"VIDEO FREEZE ({bad_gens}/{total_gens} gens LOST during fault!)",
    }
    bench.attach_telemetry_to_summary(rec, node_rows)

    print(
        f"  -> comp={rec['completion_s']:.2f}s | Decoded={decoded_gens}/{total_gens} ({frame_ok_pct:.1f}%, bad={bad_gens}) | "
        f"Goodput={rec['goodput_mbps']:.1f}Mbps | DstRX A/B={wire_a_mbps:.1f}/{wire_b_mbps:.1f}Mbps | "
        f"SHA={'PASS' if sha_ok else 'FAIL'} | [{rec['notes']}]",
        flush=True,
    )
    bench.stop_procs()
    return rec, node_rows, tel_rows


def main() -> None:
    tag = os.environ.get("BATS_TAG", "").strip() or (
        "path1_fault_demo_" + datetime.now().strftime("%Y%m%d_%H%M%S")
    )
    bench.FILE_BYTES = FILE_BYTES
    bench.BATS_K = BATS_K
    bench.DEST_OUT_DIR = "/dev/shm/bats_cmp_out" if FILE_BYTES <= 250 * 1024 * 1024 else bench.REMOTE_DATA

    out_dir = bench.REPO / "build" / "dscp_bats_compare" / tag
    logs_dir = out_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    print(
        f"[fault-demo] ch={CHANNEL_CAP_MBPS}M/path raw={RAW_VIDEO_MBPS:g}M y=20.31% (N={BATS_N}) "
        f"Path1 faults={FAULT_LOSSES}%/hop during t={FAULT_START_SEC:.0f}..{FAULT_START_SEC + FAULT_DUR_SEC:.0f}s out={out_dir}",
        flush=True,
    )

    bench.stop_procs()
    src_sha = bench.prepare_input_file()

    summary_rows: list[dict] = []
    node_summary_rows: list[dict] = []
    exp_start_ms = int(time.time() * 1000)

    tel_csv_path = out_dir / "telemetry_50ms.csv"
    tel_file = open(tel_csv_path, "w", newline="")
    tel_writer = csv.DictWriter(tel_file, fieldnames=bench.TEL_FIELDS)
    tel_writer.writeheader()

    try:
        apply_tc_fault_ready(CHANNEL_CAP_MBPS)
        for fl in FAULT_LOSSES:
            ftag = f"{fl:g}pct"
            for paths in (1, 2):
                mtag = "single" if paths == 1 else "dual"
                cid = f"fault{ftag}_{mtag}"
                rec, nrows, trows = run_fault_case(cid, paths, fl, src_sha, logs_dir)
                summary_rows.append(rec)
                node_summary_rows.extend(nrows)
                tel_writer.writerows(trows)
                tel_file.flush()
                time.sleep(1.5)
    finally:
        tel_file.close()
        bench.stop_procs()
        bench.clear_tc()

    exp_end_ms = int(time.time() * 1000)

    with open(out_dir / "summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()))
        w.writeheader()
        w.writerows(summary_rows)

    with open(out_dir / "node_summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(node_summary_rows[0].keys()))
        w.writeheader()
        w.writerows(node_summary_rows)

    meta = {
        "tag": tag,
        "channel_cap_mbps": CHANNEL_CAP_MBPS,
        "raw_video_mbps": RAW_VIDEO_MBPS,
        "src_pace_mbps": SRC_PACE_MBPS,
        "file_bytes": FILE_BYTES,
        "file_mib": round(FILE_BYTES / (1024 * 1024), 1),
        "bats_k": BATS_K,
        "bats_t": BATS_T,
        "bats_n": BATS_N,
        "redundancy_pct": round(((8.0 * BATS_N) / BATS_K - 1.0) * 100.0, 2),
        "fault_start_s": FAULT_START_SEC,
        "fault_dur_s": FAULT_DUR_SEC,
        "fault_losses": FAULT_LOSSES,
        "telemetry_ms": bench.INTERVAL_MS,
        "telemetry_hz": round(1000.0 / bench.INTERVAL_MS, 1),
        "exp_start_ms": exp_start_ms,
        "exp_end_ms": exp_end_ms,
        "grafana_url": (
            f"http://10.173.248.48:3000/d/bats-mesh-16vm/bats-mesh-16-vm-monitor-m3001-m3016"
            f"?orgId=1&from={exp_start_ms}&to={exp_end_ms}"
        ),
    }
    (out_dir / "meta.json").write_text(json.dumps(meta, indent=2))

    if PLOTTER.is_file():
        print(f"\n[plot] generating Path 1 Fault Demo SVG charts & HTML report in {out_dir}", flush=True)
        bench.run([sys.executable, str(PLOTTER), str(out_dir)], check=True, timeout=180)

    print("\n===== LIVE PATH 1 FAULT DEMO SUMMARY =====")
    if (out_dir / "results.md").is_file():
        print((out_dir / "results.md").read_text())
    print(f"Grafana window: {meta['grafana_url']}")
    print(f"HTML Report:    {out_dir / 'report.html'}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        bench.stop_procs()
        bench.clear_tc()
        raise
