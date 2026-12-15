#!/usr/bin/env python3
"""Automated 0% -> 5% Per-Hop Loss Trend Benchmark for Live Video over BATS.

Implements Raymond Chan's exact two-case evaluation on the 12-VM 6-hop Proxmox mesh
(m3001 -> m3016) streaming real 2.5 Mbps CBR H.264 MPEG-TS video in real time:
  - Baseline: Single-Path BATS (Path A = 0%, 1%, 2%, 3%, 4%, 5% per hop)
  - Case 1 (All Paths Vary):     Dual-Path BATS (Path A = Path B = 0%..5% per hop)
  - Case 2 (One Path Varies):    Dual-Path BATS (Path A = 0%..5% per hop, Path B = 0%)

Uses IDENTICAL coding redundancy (K=256, T=564, N batches) and total source bitrate
across Single-Path and Dual-Path for a strict apples-to-apples comparison.

Outputs under build/dscp_bats_compare/<tag>/:
  - summary.csv, node_summary.csv, telemetry_50ms.csv
  - gens/<case_id>.csv    (per-generation real-time decode / drop / latency / Path A&B pkts)
  - videos/<case_id>.ts   (playable decoded MPEG-TS clips for 0%, 3%, 5%)
  - logs/, meta.json, charts/*.svg, results.md, report.html
"""

from __future__ import annotations

import csv
import json
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_full_benchmark as bench  # noqa: E402
import live_video_demo as demo  # noqa: E402

PLOTTER = HERE / "plot_live_video_loss_trend.py"

CHANNEL_CAP_MBPS = int(os.environ.get("CHANNEL_CAP_MBPS", "300"))
BATS_K = int(os.environ.get("BATS_K", "256"))
BATS_T = int(os.environ.get("BATS_T", "564"))
BATS_N = int(os.environ.get("BATS_BATCHES", "36"))
BATS_SEED = os.environ.get("BATS_SEED", "0xb1d2")
RATE_KBPS = int(os.environ.get("RATE_KBPS", "2577"))
DURATION_SEC = int(os.environ.get("DURATION_SEC", "20"))
DELAY_MS = int(os.environ.get("DELAY_MS", "450"))
FLUSH_MS = int(os.environ.get("FLUSH_MS", "4"))
LOSS_STEPS = [float(x) for x in os.environ.get("LOSS_STEPS", "0,1,2,3,4,5").split(",") if x.strip()]
SAVE_TS_LOSSES = {0.0, 3.0, 5.0}


def parse_kv(line: str, key: str, default: str = "0") -> str:
    m = re.search(rf"\b{re.escape(key)}=([^\s]+)", line)
    return m.group(1) if m else default


def run_one_case(
    case_id: str,
    series: str,
    paths: int,
    loss_a: float,
    loss_b: float,
    logs_dir: Path,
    gens_dir: Path,
    videos_dir: Path,
) -> tuple[dict, list[dict], list[dict]]:
    redundancy_pct = ((8.0 * BATS_N) / float(BATS_K) - 1.0) * 100.0
    gen_dur_s = (BATS_K * BATS_T * 8.0) / (RATE_KBPS * 1000.0)
    save_clip = loss_a in SAVE_TS_LOSSES
    remote_ts = "/tmp/blmp_out.ts"
    remote_csv = "/tmp/blmp_gens.csv"

    print(
        f"\n===== CASE {case_id} (series={series}, paths={paths}, "
        f"loss_A={loss_a:g}%/hop, loss_B={loss_b:g}%/hop, N={BATS_N}, y={redundancy_pct:.2f}%) =====",
        flush=True,
    )

    demo.stop_live(clear_tc=False)
    demo.mutate_tc_loss(loss_a, loss_b)

    bench.ssh_node("m3016", f"rm -f /tmp/blmp_dest.log {remote_ts} {remote_csv}")
    bench.ssh_node("m3001", "rm -f /tmp/blmp_source.log")
    bench.parallel_nodes(
        bench.PATH_A_NAMES + bench.PATH_B_NAMES,
        lambda n: bench.ssh_node(n, "rm -f /tmp/blmp_relay.log", check=False, timeout=15),
    )

    b0_a, b0_b = bench.read_m3016_nic_bytes()
    bench.start_telemetry()
    time.sleep(bench.PRE_PAD_SEC)

    save_arg = f"--save-ts {remote_ts}" if save_clip else ""
    bench.ssh_node(
        "m3016",
        f"nohup {demo.REMOTE_BIN} --role dest --bind 0.0.0.0 --listen {demo.LIVE_PORT} "
        f"--paths {paths} --delay-ms {DELAY_MS} --coalesce-ms 8 --k {BATS_K} --t {BATS_T} "
        f"--seed {BATS_SEED} --psi {demo.REMOTE_PSI} --rate-kbps {RATE_KBPS} "
        f"--stats-csv {remote_csv} {save_arg} --idle-sec 8 --quiet >/tmp/blmp_dest.log 2>&1 &",
    )
    if not bench.wait_log("m3016", "/tmp/blmp_dest.log", "listening"):
        raise RuntimeError("m3016 dest failed to listen")

    active_relays = bench.PATH_A_RELAYS if paths == 1 else bench.ALL_RELAYS

    def start_relay(spec: tuple[str, int, str, str, int]) -> None:
        node, pid, rx_ip, next_ip, rseed = spec
        tos = "0x28" if pid == 0 else "0x30"
        bench.ssh_node(
            node,
            f"nohup {demo.REMOTE_BIN} --role relay --bind {rx_ip} --listen {demo.LIVE_PORT} "
            f"--to {next_ip}:{demo.LIVE_PORT} --tos {tos} --flush-ms {FLUSH_MS} "
            f"--recode-seed {rseed} --idle-sec 10 --quiet >/tmp/blmp_relay.log 2>&1 &",
        )
        if not bench.wait_log(node, "/tmp/blmp_relay.log", "listening"):
            raise RuntimeError(f"relay {node} failed to listen")

    bench.parallel_nodes(active_relays, start_relay)

    to2 = f"--to2 10.1.1.2:{demo.LIVE_PORT} --tos2 0x30" if paths == 2 else ""
    xfer_start_epoch = time.time()
    t_epoch_start = int(xfer_start_epoch * 1000)
    t0 = time.monotonic()

    bench.ssh_node(
        "m3001",
        f"{demo.REMOTE_BIN} --role source --ts-file {demo.REMOTE_VID} --rate-kbps {RATE_KBPS} "
        f"--loop --duration-sec {DURATION_SEC} --k {BATS_K} --t {BATS_T} --batches {BATS_N} "
        f"--seed {BATS_SEED} --psi {demo.REMOTE_PSI} --tx-bind 10.1.1.1 "
        f"--to 10.1.1.3:{demo.LIVE_PORT} --tos 0x28 {to2} --quiet >/tmp/blmp_source.log 2>&1",
        check=False,
        timeout=DURATION_SEC + 30,
    )

    deadline = time.monotonic() + 20.0
    summary_line = ""
    while time.monotonic() < deadline:
        summary_line = bench.ssh_node(
            "m3016", "grep DEST_SUMMARY /tmp/blmp_dest.log || true", check=False
        ).stdout.strip()
        if summary_line:
            break
        time.sleep(0.15)

    wall_s = time.monotonic() - t0
    time.sleep(bench.POST_PAD_SEC)
    t_epoch_end = int(time.time() * 1000)

    b1_a, b1_b = bench.read_m3016_nic_bytes()
    tel_rows = bench.stop_and_collect_telemetry(case_id, xfer_start_epoch)

    stxt = bench.ssh_node("m3001", "cat /tmp/blmp_source.log", check=False).stdout
    dtxt = bench.ssh_node("m3016", "cat /tmp/blmp_dest.log", check=False).stdout
    gcsv = bench.ssh_node("m3016", f"cat {remote_csv} 2>/dev/null || true", check=False).stdout
    (logs_dir / f"{case_id}_source.log").write_text(stxt)
    (logs_dir / f"{case_id}_dest.log").write_text(dtxt)
    (gens_dir / f"{case_id}.csv").write_text(gcsv)

    if save_clip:
        out_ts = videos_dir / f"{case_id}.ts"
        bench.run(["scp", *bench.SSH_OPTS, f"m3016:{remote_ts}", str(out_ts)], check=False, timeout=60)
        bench.ssh_node("m3016", f"rm -f {remote_ts}", check=False)

    gens_total = int(parse_kv(summary_line, "gens_total", "0"))
    gens_ok = int(parse_kv(summary_line, "gens_ok", "0"))
    gens_drop = int(parse_kv(summary_line, "gens_drop", "0"))
    decode_pct = float(parse_kv(summary_line, "decode_pct", "0.0"))
    max_stall_gens = int(parse_kv(summary_line, "max_stall_gens", "0"))
    bytes_ok = int(parse_kv(summary_line, "bytes_ok", "0"))
    pkts_rx = int(parse_kv(summary_line, "pkts_rx", "0"))
    pkts_a = int(parse_kv(summary_line, "pkts_a", "0"))
    pkts_b = int(parse_kv(summary_line, "pkts_b", "0"))
    avg_lat_ms = float(parse_kv(summary_line, "avg_lat_ms", "0.0"))
    elapsed_ms = int(parse_kv(summary_line, "elapsed_ms", "0"))

    comp_s = elapsed_ms / 1000.0 if elapsed_ms > 0 else wall_s
    eff_video_mbps = (bytes_ok * 8.0 / (comp_s * 1e6)) if comp_s > 0 else 0.0
    wire_a_mbps = max(0, b1_a - b0_a) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0
    wire_b_mbps = max(0, b1_b - b0_b) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0
    max_freeze_s = round(max_stall_gens * gen_dur_s, 2)

    scheme_map = {
        "single": "Single-Path (Path A)",
        "dual_case1_all": "Dual-Path Case 1 (All Paths Vary)",
        "dual_case2_one": "Dual-Path Case 2 (Path 1 Only Varies)",
    }
    scheme = scheme_map[series]
    node_rows = bench.summarize_nodes(case_id, scheme, loss_a, comp_s, tel_rows, relay_logs={})
    by_n = {r["node"]: r for r in node_rows}
    ra_tx_avg = round(sum(by_n[n]["tx_mbps_avg"] for n in bench.PATH_A_NAMES) / 5.0, 2)
    rb_tx_avg = round(sum(by_n[n]["tx_mbps_avg"] for n in bench.PATH_B_NAMES) / 5.0, 2)

    rec = {
        "case_id": case_id,
        "series": series,
        "scheme": scheme,
        "paths": paths,
        "loss_a_pct": loss_a,
        "loss_b_pct": loss_b,
        "e2e_loss_a_pct": round((1.0 - (1.0 - loss_a / 100.0) ** 6) * 100.0, 2),
        "e2e_loss_b_pct": round((1.0 - (1.0 - loss_b / 100.0) ** 6) * 100.0, 2),
        "k": BATS_K,
        "t": BATS_T,
        "n_batches": BATS_N,
        "redundancy_pct": round(redundancy_pct, 2),
        "rate_kbps": RATE_KBPS,
        "duration_s": round(comp_s, 2),
        "gens_total": gens_total,
        "gens_ok": gens_ok,
        "gens_drop": gens_drop,
        "decode_pct": round(decode_pct, 2),
        "max_stall_gens": max_stall_gens,
        "max_freeze_s": max_freeze_s,
        "bytes_ok": bytes_ok,
        "effective_video_mbps": round(eff_video_mbps, 3),
        "avg_lat_ms": round(avg_lat_ms, 1),
        "pkts_rx": pkts_rx,
        "pkts_a": pkts_a,
        "pkts_b": pkts_b,
        "relay_a_tx_avg_mbps": ra_tx_avg,
        "relay_b_tx_avg_mbps": rb_tx_avg,
        "dst_path_a_rx_mbps": round(wire_a_mbps, 3),
        "dst_path_b_rx_mbps": round(wire_b_mbps, 3),
        "dst_total_rx_mbps": round(wire_a_mbps + wire_b_mbps, 3),
        "start_epoch_ms": t_epoch_start,
        "end_epoch_ms": t_epoch_end,
    }
    bench.attach_telemetry_to_summary(rec, node_rows)

    print(
        f"  -> Decoded={gens_ok}/{gens_total} ({decode_pct:.1f}%) | MaxFreeze={max_freeze_s:.2f}s ({max_stall_gens} gens) | "
        f"EffVideo={eff_video_mbps:.2f}Mbps | Lat={avg_lat_ms:.1f}ms | "
        f"DstRX A/B={wire_a_mbps:.2f}/{wire_b_mbps:.2f}Mbps | Drops={rec['total_nic_drops_all12']}",
        flush=True,
    )
    demo.stop_live(clear_tc=False)
    return rec, node_rows, tel_rows


def main() -> None:
    tag = os.environ.get("BATS_TAG", "").strip() or (
        "live_video_loss_trend_" + datetime.now().strftime("%Y%m%d_%H%M%S")
    )
    out_dir = bench.REPO / "build" / "dscp_bats_compare" / tag
    logs_dir = out_dir / "logs"
    gens_dir = out_dir / "gens"
    videos_dir = out_dir / "videos"
    for d in (logs_dir, gens_dir, videos_dir):
        d.mkdir(parents=True, exist_ok=True)

    redundancy_pct = ((8.0 * BATS_N) / float(BATS_K) - 1.0) * 100.0
    print(
        f"[live-trend] 12-VM 6-hop real-time video 0%->5% trend | "
        f"K={BATS_K} T={BATS_T} N={BATS_N} (y={redundancy_pct:.2f}%) rate={RATE_KBPS}kbps "
        f"dur={DURATION_SEC}s/run losses={LOSS_STEPS} out={out_dir}",
        flush=True,
    )

    summary_rows: list[dict] = []
    node_summary_rows: list[dict] = []
    exp_start_ms = int(time.time() * 1000)

    tel_csv_path = out_dir / "telemetry_50ms.csv"
    tel_file = open(tel_csv_path, "w", newline="")
    tel_writer = csv.DictWriter(tel_file, fieldnames=bench.TEL_FIELDS)
    tel_writer.writeheader()

    try:
        demo.stop_live(clear_tc=False)
        demo.apply_tc_dual(CHANNEL_CAP_MBPS, 0.0, 0.0)

        plan: list[tuple[str, str, int, float, float]] = []
        for l in LOSS_STEPS:
            ltag = f"{l:g}pct"
            plan.append((f"single_l{ltag}", "single", 1, l, 0.0))
            plan.append((f"dual_case1_all_l{ltag}", "dual_case1_all", 2, l, l))
            plan.append((f"dual_case2_one_l{ltag}", "dual_case2_one", 2, l, 0.0))

        for cid, series, paths, la, lb in plan:
            rec, nrows, trows = run_one_case(cid, series, paths, la, lb, logs_dir, gens_dir, videos_dir)
            summary_rows.append(rec)
            node_summary_rows.extend(nrows)
            tel_writer.writerows(trows)
            tel_file.flush()
            time.sleep(1.0)
    finally:
        tel_file.close()
        demo.stop_live(clear_tc=True)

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
        "video_rate_kbps": RATE_KBPS,
        "duration_sec_per_run": DURATION_SEC,
        "bats_k": BATS_K,
        "bats_t": BATS_T,
        "bats_n": BATS_N,
        "redundancy_pct": round(redundancy_pct, 2),
        "delay_ms": DELAY_MS,
        "flush_ms": FLUSH_MS,
        "loss_steps": LOSS_STEPS,
        "exp_start_ms": exp_start_ms,
        "exp_end_ms": exp_end_ms,
        "grafana_url": (
            f"http://10.173.248.48:3000/d/bats-mesh-16vm/bats-mesh-16-vm-monitor-m3001-m3016"
            f"?orgId=1&from={exp_start_ms}&to={exp_end_ms}"
        ),
    }
    (out_dir / "meta.json").write_text(json.dumps(meta, indent=2))

    if PLOTTER.is_file():
        print(f"\n[plot] generating SVG charts, results.md, and report.html in {out_dir}", flush=True)
        bench.run([sys.executable, str(PLOTTER), str(out_dir)], check=True, timeout=180)

    print("\n===== LIVE VIDEO 0%->5% TREND SUMMARY =====")
    if (out_dir / "results.md").is_file():
        print((out_dir / "results.md").read_text())
    print(f"HTML Report: {out_dir / 'report.html'}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        demo.stop_live(clear_tc=True)
        raise
