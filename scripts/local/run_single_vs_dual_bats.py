#!/usr/bin/env python3
"""Single-Path vs Dual-Path BATS Comparison across 0%, 1%, 2%, 5% Per-Hop Loss.

Uses each loss rate's fitted 6-hop K=1024 degree distribution (eta_bar=0.980, M=8,
--no-precode) and 50 ms (20 Hz) kernel telemetry across all 12 VMs.

Runs two benchmark groups on the same 200 MiB file:
  Group 1 (Unthrottled, link_rate=0):
    - Single-Path BATS (Path A only: m3001->m3002->m3003->m3004->m3008->m3012->m3016)
    - Dual-Path BATS   (Path A + Path B, --split-mode batch, DSCP=10/12)
  Group 2 (Bandwidth-Limited, 300 Mbps/path via tc HTB):
    - Single-Path BATS (1 x 300 Mbps = 300 Mbps cap)
    - Dual-Path BATS   (2 x 300 Mbps = 600 Mbps cap)

Outputs under build/dscp_bats_compare/<tag>/:
  summary.csv, node_summary.csv, telemetry_50ms.csv, logs/, meta.json,
  charts/*.svg, results.md, report.html.

Standalone new script; does not modify any existing tracked files.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import csv
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_full_benchmark as bench  # noqa: E402

PLOTTER = HERE / "plot_single_vs_dual_bats.py"

# (loss_pct, primary_nb, fallback_nb, seed, psi_filename) for K=1024, M=8
LOSS_PROFILES = [
    (0.0, 130, 131, "0xb1d2", "psi_6hop_k1024_loss0.txt"),
    (1.0, 138, 139, "0xbd8f", "psi_6hop_k1024_loss1.txt"),
    (2.0, 143, 144, "0xbd8f", "psi_6hop_k1024_loss2.txt"),
    (5.0, 155, 156, "0xb1d2", "psi_6hop_k1024_loss5.txt"),
]


def run_bats_mode_case(
    case_id: str,
    paths: int,
    link_rate_mbps: int,
    n_batches: int,
    seed: str,
    psi_name: str,
    loss_pct: float,
    src_sha: str,
    logs_dir: Path,
) -> tuple[dict, list[dict], list[dict]]:
    redundancy_pct = ((8.0 * n_batches) / float(bench.BATS_K) - 1.0) * 100.0
    mode_lbl = "Single-Path" if paths == 1 else "Dual-Path"
    rate_lbl = "Unthrottled" if link_rate_mbps == 0 else f"{link_rate_mbps}M/path"
    print(
        f"\n===== CASE {case_id} ({mode_lbl}, {rate_lbl}, loss={loss_pct:g}%/hop, "
        f"K={bench.BATS_K}, N={n_batches}, y={redundancy_pct:.2f}%, psi={psi_name}) =====",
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

    gso_flag = " --gso-off" if (loss_pct > 0 or link_rate_mbps > 0) else ""
    psi_path = f"{bench.REMOTE_DIR}/{psi_name}"
    common = (
        f"--k {bench.BATS_K} --t {bench.BATS_T} --batches {n_batches} --seed {seed} --no-precode "
        f"--reorder-ms {bench.REORDER_MS} --idle-sec {bench.IDLE_SEC} --end-flush-ms {bench.END_FLUSH_MS} "
        f"--ring-mb {bench.RING_MB} --relays 5 --loss-percent 0{gso_flag}"
    )

    # Start dest on m3016
    split_flag = "--split-mode batch" if paths == 2 else ""
    bench.ssh_node(
        "m3016",
        f"nohup {bench.REMOTE_BATS_BIN} --role dest --bind 0.0.0.0 --listen {bench.BATS_PORT} "
        f"--output {bench.DEST_OUT_DIR}/out.bin --flows 1 --paths {paths} {split_flag} "
        f"--workers 2 {common} --psi {psi_path} >/tmp/bats_cmp_dest.log 2>&1 &",
    )
    if not bench.wait_log("m3016", "/tmp/bats_cmp_dest.log", "bats-line: listening"):
        raise RuntimeError("m3016 bats dest did not listen")

    # Start relays: Path A only for Single-Path, Path A + Path B for Dual-Path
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

    # Source pacing: 0 when unthrottled; 96% of aggregate HTB capacity when rate-limited (prevents tc tail-drop)
    src_rate = int(paths * link_rate_mbps * 0.96) if link_rate_mbps > 0 else 0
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
        f"--rate-mbps {src_rate} --workers 2 {common} --psi {psi_path} >/tmp/bats_cmp_source.log 2>&1",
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
    drop_late = int(bench.field(dtxt, "drop_late") or "0")
    delivery_pct = 100.0 if sha_ok else (100.0 * gens_ok / max(total_gens, 1))
    goodput_mbps = (bench.FILE_BYTES * 8.0 / (comp_s * 1e6)) if sha_ok and comp_s > 0 else 0.0
    wire_a_mib = max(0, b1_a - b0_a) / (1024.0 * 1024.0)
    wire_b_mib = max(0, b1_b - b0_b) / (1024.0 * 1024.0)
    wire_mbps = (max(0, b1_a - b0_a) + max(0, b1_b - b0_b)) * 8.0 / (comp_s * 1e6) if comp_s > 0 else 0.0
    cap_mbps = paths * link_rate_mbps
    util_pct = round(100.0 * wire_mbps / cap_mbps, 1) if cap_mbps > 0 else 0.0

    scheme = f"BATS {mode_lbl} (y={redundancy_pct:.2f}%)"
    node_rows = bench.summarize_nodes(case_id, scheme, loss_pct, comp_s, tel_rows, relay_logs=relay_logs)

    rec = {
        "case_id": case_id,
        "group": "unthrottled" if link_rate_mbps == 0 else f"cap_{link_rate_mbps}m",
        "mode": "single" if paths == 1 else "dual",
        "paths": paths,
        "scheme": scheme,
        "loss_pct": loss_pct,
        "link_rate_mbps": link_rate_mbps,
        "cap_total_mbps": cap_mbps,
        "file_mib": round(bench.FILE_BYTES / (1024 * 1024), 1),
        "n_batches": n_batches,
        "redundancy_pct": round(redundancy_pct, 2),
        "psi_file": psi_name,
        "completion_s": round(comp_s, 3),
        "src_elapsed_s": round(src_elapsed_ms / 1000.0, 3),
        "goodput_mbps": round(goodput_mbps, 2),
        "wire_mbps": round(wire_mbps, 2),
        "util_pct": util_pct,
        "delivery_pct": round(delivery_pct, 2),
        "sha_ok": int(sha_ok),
        "drop_late": drop_late,
        "path_a_mib": round(wire_a_mib, 2),
        "path_b_mib": round(wire_b_mib, 2),
        "start_epoch_ms": t_epoch_start,
        "end_epoch_ms": t_epoch_end,
        "notes": f"OK ({gens_ok}/{total_gens} gens)" if sha_ok else f"FAIL ({gens_ok}/{total_gens} gens, bad={bad_gens}, late={drop_late})",
    }
    bench.attach_telemetry_to_summary(rec, node_rows)

    print(
        f"  -> comp={rec['completion_s']:.3f}s (src={rec['src_elapsed_s']:.3f}s) "
        f"goodput={rec['goodput_mbps']:.1f}Mbps wire={rec['wire_mbps']:.1f}Mbps "
        f"util={rec['util_pct']:.1f}% sha={rec['sha_ok']} late={drop_late} "
        f"CPU(src/rA/rB/dst)={rec['src_cpu_avg']:.1f}%/{rec['relay_a_cpu_avg']:.1f}%/"
        f"{rec['relay_b_cpu_avg']:.1f}%/{rec['dst_cpu_avg']:.1f}% "
        f"A={rec['path_a_mib']:.1f}MiB B={rec['path_b_mib']:.1f}MiB drops={rec['total_nic_drops_all12']}",
        flush=True,
    )
    bench.stop_procs()
    return rec, node_rows, tel_rows


def main() -> None:
    file_bytes = int(os.environ.get("BATS_BYTES", str(200 * 1024 * 1024)))
    cap_rate = int(os.environ.get("CAP_RATE_MBPS", "300"))
    losses_env = os.environ.get("LOSS_LIST", "0,1,2,5")
    wanted_losses = {float(x.strip()) for x in losses_env.split(",") if x.strip()}
    skip_build = os.environ.get("BATS_SKIP_BUILD", "0") == "1"
    skip_deploy = os.environ.get("BATS_SKIP_DEPLOY", "0") == "1"
    tag = os.environ.get("BATS_TAG", "").strip() or (
        f"single_vs_dual_bats_{file_bytes // (1024 * 1024)}m_50ms_" + datetime.now().strftime("%Y%m%d_%H%M%S")
    )

    bench.FILE_BYTES = file_bytes
    bench.BATS_K = 1024
    bench.DEST_OUT_DIR = "/dev/shm/bats_cmp_out" if file_bytes <= 250 * 1024 * 1024 else bench.REMOTE_DATA

    out_dir = bench.REPO / "build" / "dscp_bats_compare" / tag
    logs_dir = out_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    print(
        f"[s-vs-d] file={file_bytes / (1024 * 1024):.1f} MiB K=1024 telemetry=50ms "
        f"groups=[unthrottled, {cap_rate}Mbps/path] losses={sorted(wanted_losses)} out={out_dir}",
        flush=True,
    )

    bench.stop_procs()
    if not skip_build:
        bench.sync_and_build()
    if not skip_deploy:
        bench.deploy_binaries()
    src_sha = bench.prepare_input_file()

    summary_rows: list[dict] = []
    node_summary_rows: list[dict] = []
    exp_start_ms = int(time.time() * 1000)

    tel_csv_path = out_dir / "telemetry_50ms.csv"
    tel_file = open(tel_csv_path, "w", newline="")
    tel_writer = csv.DictWriter(tel_file, fieldnames=bench.TEL_FIELDS)
    tel_writer.writeheader()

    try:
        for link_rate in [0, cap_rate]:
            grp_tag = "unthrottled" if link_rate == 0 else f"cap{link_rate}m"
            for loss_pct, nb_primary, nb_fallback, seed, psi_name in LOSS_PROFILES:
                if loss_pct not in wanted_losses:
                    continue
                loss_tag = f"{loss_pct:g}pct"
                bench.apply_tc(link_rate, loss_pct)

                for paths in (1, 2):
                    mode_tag = "single" if paths == 1 else "dual"
                    cid = f"{grp_tag}_l{loss_tag}_{mode_tag}_b{nb_primary}"
                    rec, nrows, trows = run_bats_mode_case(
                        cid, paths, link_rate, nb_primary, seed, psi_name, loss_pct, src_sha, logs_dir
                    )
                    if int(rec["sha_ok"]) != 1 and nb_fallback > nb_primary:
                        print(f"  [retry] {cid} failed ({rec['notes']}); retrying with N={nb_fallback}", flush=True)
                        for p in logs_dir.glob(f"{cid}*"):
                            p.unlink(missing_ok=True)
                        cid = f"{grp_tag}_l{loss_tag}_{mode_tag}_b{nb_fallback}"
                        rec, nrows, trows = run_bats_mode_case(
                            cid, paths, link_rate, nb_fallback, seed, psi_name, loss_pct, src_sha, logs_dir
                        )
                    summary_rows.append(rec)
                    node_summary_rows.extend(nrows)
                    tel_writer.writerows(trows)
                    tel_file.flush()
                    time.sleep(0.8)
    finally:
        tel_file.close()
        bench.stop_procs()
        bench.clear_tc()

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
        "file_bytes": file_bytes,
        "file_mib": round(file_bytes / (1024 * 1024), 1),
        "cap_rate_mbps": cap_rate,
        "telemetry_ms": bench.INTERVAL_MS,
        "telemetry_hz": round(1000.0 / bench.INTERVAL_MS, 1),
        "bats_k": bench.BATS_K,
        "bats_t": bench.BATS_T,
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
        print(f"\n[plot] generating Single vs Dual BATS charts & HTML report in {out_dir}", flush=True)
        bench.run([sys.executable, str(PLOTTER), str(out_dir)], check=True, timeout=180)

    print("\n===== SINGLE vs DUAL BATS SUMMARY =====")
    if (out_dir / "results.md").is_file():
        print((out_dir / "results.md").read_text())
    print(f"HTML Dashboard: {out_dir / 'report.html'}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        bench.stop_procs()
        bench.clear_tc()
        raise
