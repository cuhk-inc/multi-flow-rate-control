#!/usr/bin/env python3
"""300 Mbps Channel Capacity / 100 Mbps Raw Video Rate (20% BATS Redundancy) Demo.

Directly demonstrates Raymond Chan's CBR video-streaming scenario on the 12-VM
6-hop dual-path mesh (m3001 -> m3016):
  - Channel capacity: 300 Mbps/path via tc HTB on every hop
  - Raw video stream: 100 Mbps (200 MiB payload -> ~16.8 s steady-state playback)
  - BATS redundancy:  ~20% (K=1024, M=8, N=154 -> y=20.31%, --no-precode)
  - Source pacing:    124 Mbps BATS UDP rate (= 100 Mbps raw + 20.3% redundancy + 44B BATS header)
      * Single-Path: ~124 Mbps on Path A -> relays forward ~124 Mbps (NOT 300 Mbps!) -> Goodput ~100 Mbps
      * Dual-Path:   ~62 Mbps on Path A + ~62 Mbps on Path B -> relays forward ~62 Mbps each -> Goodput ~100 Mbps

Runs both 0% per-hop loss and 2% per-hop loss (11.42% 6-hop E2E erasure) with
50 ms (20 Hz) kernel telemetry across all 12 VMs to prove hop-by-hop relay rates,
receiver split streams, and exact ~100 Mbps decoded goodput with 100% SHA-256.

Standalone new script; does not modify any existing tracked files.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import csv
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_full_benchmark as bench  # noqa: E402

PLOTTER = HERE / "plot_cbr_video_demo.py"

CHANNEL_CAP_MBPS = int(os.environ.get("CHANNEL_CAP_MBPS", "300"))
RAW_VIDEO_MBPS = float(os.environ.get("RAW_VIDEO_MBPS", "100.0"))
FILE_BYTES = int(os.environ.get("BATS_BYTES", str(200 * 1024 * 1024)))
BATS_K = 1024
BATS_T = 1370
BATS_N = 154  # y = (154 * 8 / 1024 - 1) * 100% = 20.31%
BATS_SEED = "0xbd8f"
# Exact BATS UDP payload rate (1414 B/pkt) that delivers RAW_VIDEO_MBPS of raw video payload:
#   RAW_VIDEO_MBPS * (154*8/1024) * (1414/1370) = 124.18 Mbps -> 124 Mbps
SRC_PACE_MBPS = int(round(RAW_VIDEO_MBPS * ((BATS_N * 8.0) / BATS_K) * ((BATS_T + 44.0) / BATS_T)))

LOSS_CASES = [
    (0.0, "psi_6hop_k1024_loss0.txt"),
    (2.0, "psi_6hop_k1024_loss2.txt"),
]


def run_cbr_case(
    case_id: str,
    paths: int,
    loss_pct: float,
    psi_name: str,
    src_sha: str,
    logs_dir: Path,
) -> tuple[dict, list[dict], list[dict]]:
    redundancy_pct = ((8.0 * BATS_N) / float(BATS_K) - 1.0) * 100.0
    mode_lbl = "Single-Path" if paths == 1 else "Dual-Path"
    print(
        f"\n===== CASE {case_id} ({mode_lbl}, ch={CHANNEL_CAP_MBPS}M/path, raw={RAW_VIDEO_MBPS:g}M, "
        f"y={redundancy_pct:.2f}%, pace={SRC_PACE_MBPS}M, loss={loss_pct:g}%/hop) =====",
        flush=True,
    )

    bench.stop_procs()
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

    psi_path = f"{bench.REMOTE_DIR}/{psi_name}"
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
        futs = [pool.submit(start_relay, s) for s in active_relays]
        for f in futs:
            f.result()

    if paths == 2:
        next_args = f"--next 10.1.1.3:{bench.BATS_PORT} --next2 10.1.1.2:{bench.BATS_PORT} --tos-a 0x28 --tos-b 0x30 --split-mode batch"
    else:
        next_args = f"--next 10.1.1.3:{bench.BATS_PORT} --tos-a 0x28"

    xfer_start_epoch = time.time()
    t_epoch_start = int(xfer_start_epoch * 1000)
    t0 = time.monotonic()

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

    wall_s = time.monotonic() - t0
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
    gens_ok = int(bench.field(dtxt, "gens_ok") or "0")
    total_gens = int(bench.field(stxt, "gens") or "1")
    bad_gens = int(bench.field(dtxt, "bad_gens") or "0")
    goodput_mbps = (FILE_BYTES * 8.0 / (comp_s * 1e6)) if sha_ok and comp_s > 0 else 0.0
    wire_a_mbps = max(0, b1_a - b0_a) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0
    wire_b_mbps = max(0, b1_b - b0_b) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0
    wire_tot_mbps = wire_a_mbps + wire_b_mbps

    scheme = f"CBR {RAW_VIDEO_MBPS:g}M {mode_lbl} (y={redundancy_pct:.1f}%)"
    node_rows = bench.summarize_nodes(case_id, scheme, loss_pct, comp_s, tel_rows, relay_logs=relay_logs)

    by_n = {r["node"]: r for r in node_rows}
    ra_tx_avg = round(sum(by_n[n]["tx_mbps_avg"] for n in bench.PATH_A_NAMES) / 5.0, 2)
    rb_tx_avg = round(sum(by_n[n]["tx_mbps_avg"] for n in bench.PATH_B_NAMES) / 5.0, 2)

    rec = {
        "case_id": case_id,
        "mode": "single" if paths == 1 else "dual",
        "paths": paths,
        "scheme": scheme,
        "channel_cap_mbps": CHANNEL_CAP_MBPS,
        "raw_video_mbps": RAW_VIDEO_MBPS,
        "src_pace_mbps": SRC_PACE_MBPS,
        "loss_pct": loss_pct,
        "file_mib": round(FILE_BYTES / (1024 * 1024), 1),
        "n_batches": BATS_N,
        "redundancy_pct": round(redundancy_pct, 2),
        "completion_s": round(comp_s, 3),
        "goodput_mbps": round(goodput_mbps, 2),
        "src_tx_avg_mbps": by_n["m3001"]["tx_mbps_avg"],
        "relay_a_tx_avg_mbps": ra_tx_avg,
        "relay_b_tx_avg_mbps": rb_tx_avg,
        "dst_path_a_rx_mbps": round(wire_a_mbps, 2),
        "dst_path_b_rx_mbps": round(wire_b_mbps, 2),
        "dst_total_rx_mbps": round(wire_tot_mbps, 2),
        "path_a_util_pct": round(100.0 * wire_a_mbps / CHANNEL_CAP_MBPS, 1),
        "path_b_util_pct": round(100.0 * wire_b_mbps / CHANNEL_CAP_MBPS, 1),
        "sha_ok": int(sha_ok),
        "start_epoch_ms": t_epoch_start,
        "end_epoch_ms": t_epoch_end,
        "notes": f"OK ({gens_ok}/{total_gens} gens)" if sha_ok else f"FAIL ({gens_ok}/{total_gens} gens, bad={bad_gens})",
    }
    bench.attach_telemetry_to_summary(rec, node_rows)

    print(
        f"  -> comp={rec['completion_s']:.2f}s Goodput={rec['goodput_mbps']:.2f}Mbps | "
        f"SrcTX={rec['src_tx_avg_mbps']:.1f}Mbps | RelayA/B={ra_tx_avg:.1f}/{rb_tx_avg:.1f}Mbps | "
        f"DstRX A/B/Tot={wire_a_mbps:.1f}/{wire_b_mbps:.1f}/{wire_tot_mbps:.1f}Mbps | "
        f"CPU(src/rA/rB/dst)={rec['src_cpu_avg']:.1f}%/{rec['relay_a_cpu_avg']:.1f}%/"
        f"{rec['relay_b_cpu_avg']:.1f}%/{rec['dst_cpu_avg']:.1f}% | sha={rec['sha_ok']} drops={rec['total_nic_drops_all12']}",
        flush=True,
    )
    bench.stop_procs()
    return rec, node_rows, tel_rows


def main() -> None:
    tag = os.environ.get("BATS_TAG", "").strip() or (
        "cbr_100m_video_demo_300m_ch_" + datetime.now().strftime("%Y%m%d_%H%M%S")
    )
    bench.FILE_BYTES = FILE_BYTES
    bench.BATS_K = BATS_K
    bench.DEST_OUT_DIR = "/dev/shm/bats_cmp_out" if FILE_BYTES <= 250 * 1024 * 1024 else bench.REMOTE_DATA

    out_dir = bench.REPO / "build" / "dscp_bats_compare" / tag
    logs_dir = out_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    print(
        f"[cbr-demo] channel={CHANNEL_CAP_MBPS}M/path raw_video={RAW_VIDEO_MBPS:g}M y=20.31% (N={BATS_N}) "
        f"pace={SRC_PACE_MBPS}M file={FILE_BYTES / (1024 * 1024):.1f}MiB (~{FILE_BYTES * 8 / (RAW_VIDEO_MBPS * 1e6):.1f}s) out={out_dir}",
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
        for loss_pct, psi_name in LOSS_CASES:
            loss_tag = f"{loss_pct:g}pct"
            bench.apply_tc(CHANNEL_CAP_MBPS, loss_pct)
            for paths in (1, 2):
                mode_tag = "single" if paths == 1 else "dual"
                cid = f"cbr100m_l{loss_tag}_{mode_tag}"
                rec, nrows, trows = run_cbr_case(cid, paths, loss_pct, psi_name, src_sha, logs_dir)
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
        print(f"\n[plot] generating CBR Video Demo SVG charts & HTML report in {out_dir}", flush=True)
        bench.run([sys.executable, str(PLOTTER), str(out_dir)], check=True, timeout=180)

    print("\n===== 100 Mbps CBR VIDEO DEMO SUMMARY =====")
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
