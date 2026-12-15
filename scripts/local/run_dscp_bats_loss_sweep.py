#!/usr/bin/env python3
"""Multi-loss DSCP Dual-Path (1 -> 16) sweep: 0%, 1%, 2%, 5% per-hop loss.

Compares Raw DSCP TCP, Raw DSCP UDP, and BATS (K=512, fitted 6-hop Psi per loss rate,
matching low redundancy y% without retransmission) on the exact same file size and
kernel tc-netem per-hop loss across all 6 hops of Path A and Path B.

Default file size is 50 MiB so even Raw TCP at 5% per-hop loss (26.5% E2E loss)
completes cleanly without timing out. Override with BATS_BYTES=... if desired.
"""

from __future__ import annotations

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
import run_dscp_bats_compare as cmp  # noqa: E402

PLOTTER = HERE / "plot_dscp_bats_compare.py"

# (loss_pct, n_batches, seed, psi_filename)
# Redundancy y% = (8 * n_batches / 512 - 1) * 100%:
#   0% -> N=66 (y= 3.1%, E2E loss  0.00%)
#   1% -> N=70 (y= 9.4%, E2E loss  5.85%)
#   2% -> N=72 (y=12.5%, E2E loss 11.42%, below E2E no-recode Shannon limit 12.89%!)
#   5% -> N=78 (y=21.9%, E2E loss 26.49%, far below E2E no-recode Shannon limit 36.04%!)
LOSS_PROFILES = [
    (0.0, 66, "0xb204", "psi_6hop_k512.txt"),
    (1.0, 70, "0xb204", "psi_6hop_k512.txt"),
    (2.0, 72, "0xb19f", "psi_6hop_k512_loss2.txt"),
    (5.0, 78, "0xb1bd", "psi_6hop_k512_loss5.txt"),
]


def main() -> None:
    file_bytes = int(os.environ.get("BATS_BYTES", str(50 * 1024 * 1024)))
    link_rate = int(os.environ.get("LINK_RATE_MBPS", "0"))
    losses_env = os.environ.get("LOSS_LIST", "0,1,2,5")
    wanted_losses = {float(x.strip()) for x in losses_env.split(",") if x.strip()}
    skip_tcp_5 = os.environ.get("SKIP_TCP_5", "0") == "1"

    # Configure shared module globals
    cmp.FILE_BYTES = file_bytes
    cmp.LINK_RATE_MBPS = link_rate
    cmp.BATS_K = 512
    cmp.BATS_T = 1370
    cmp.BATS_NO_PRECODE = True
    cmp.BATS_RATE = 0
    cmp.BATS_RATE_LOSS = 0
    cmp.RAW_UDP_RATE = 0
    cmp.DEST_WORKERS = 2
    cmp.REORDER_MS = 10
    cmp.END_FLUSH_MS = 40
    cmp.DEST_OUT_DIR = "/dev/shm/bats_cmp_out" if file_bytes <= 250 * 1024 * 1024 else cmp.REMOTE_DATA

    tag = os.environ.get("BATS_TAG", "").strip() or ("loss_sweep_" + datetime.now().strftime("%Y%m%d_%H%M%S"))
    out_dir = cmp.REPO / "build" / "dscp_bats_compare" / tag
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"[sweep] file={file_bytes / (1024 * 1024):.1f} MiB link_rate={link_rate} out={out_dir}", flush=True)

    cmp.stop_procs()
    src_sha = cmp.prepare_input_file()

    summary_rows: list[dict] = []
    all_ts_rows: list[dict] = []
    exp_start_ms = int(time.time() * 1000)

    try:
        for loss_pct, nb, seed, psi_name in LOSS_PROFILES:
            if loss_pct not in wanted_losses:
                continue
            loss_tag = f"{loss_pct:g}pct"
            cmp.apply_tc(link_rate, loss_pct)

            # 1) Raw DSCP TCP
            if not (skip_tcp_5 and loss_pct >= 5.0):
                # Allow longer timeout for high-loss TCP collapse
                old_ssh = cmp.ssh_node
                if loss_pct >= 5.0:
                    def slow_ssh(node, script, check=True, timeout=300):
                        return old_ssh(node, script, check=check, timeout=max(timeout, 600))
                    cmp.ssh_node = slow_ssh
                try:
                    rec, ts = cmp.run_raw_case(f"l{loss_tag}_raw_tcp", "tcp", loss_pct, src_sha, out_dir)
                except subprocess.TimeoutExpired:
                    cmp.stop_procs()
                    rec = {
                        "case_id": f"l{loss_tag}_raw_tcp",
                        "scheme": "Raw TCP",
                        "loss_pct": loss_pct,
                        "link_rate_mbps": link_rate,
                        "file_mib": round(file_bytes / (1024 * 1024), 1),
                        "n_batches": 0,
                        "redundancy_pct": 0.0,
                        "completion_s": 600.0,
                        "goodput_mbps": 0.0,
                        "wire_mbps": 0.0,
                        "util_pct": 0.0,
                        "delivery_pct": 0.0,
                        "sha_ok": 0,
                        "path_a_mib": 0.0,
                        "path_b_mib": 0.0,
                        "start_epoch_ms": int(time.time() * 1000),
                        "end_epoch_ms": int(time.time() * 1000),
                        "notes": "TIMEOUT (>600s)",
                    }
                    ts = []
                finally:
                    cmp.ssh_node = old_ssh
                summary_rows.append(rec)
                all_ts_rows.extend(ts)

            # 2) Raw DSCP UDP
            rec, ts = cmp.run_raw_case(f"l{loss_tag}_raw_udp", "udp", loss_pct, src_sha, out_dir)
            summary_rows.append(rec)
            all_ts_rows.extend(ts)

            # 3) BATS with fitted 6-hop Psi and matched redundancy y%
            cmp.BATS_SEED = seed
            cmp.BATS_PSI = f"{cmp.REMOTE_DIR}/{psi_name}"
            rec, ts = cmp.run_bats_case(f"l{loss_tag}_bats_b{nb}", nb, loss_pct, src_sha, out_dir)
            summary_rows.append(rec)
            all_ts_rows.extend(ts)
    finally:
        cmp.stop_procs()
        cmp.clear_tc()

    exp_end_ms = int(time.time() * 1000)

    if summary_rows:
        with open(out_dir / "summary.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()))
            w.writeheader()
            w.writerows(summary_rows)

    if all_ts_rows:
        with open(out_dir / "nic_timeseries.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(all_ts_rows[0].keys()))
            w.writeheader()
            w.writerows(all_ts_rows)

    meta = {
        "tag": tag,
        "file_bytes": file_bytes,
        "link_rate_mbps": link_rate,
        "loss_list": sorted(wanted_losses),
        "bats_k": cmp.BATS_K,
        "bats_t": cmp.BATS_T,
        "exp_start_ms": exp_start_ms,
        "exp_end_ms": exp_end_ms,
        "grafana_url": f"http://10.173.248.48:3000/d/bats-mesh-16vm/bats-mesh-16-vm-monitor-m3001-m3016?orgId=1&from={exp_start_ms}&to={exp_end_ms}",
    }
    (out_dir / "meta.json").write_text(json.dumps(meta, indent=2))

    cmp.run([sys.executable, str(PLOTTER), str(out_dir)], check=True)
    print("\n===== MULTI-LOSS SWEEP RESULTS =====")
    print((out_dir / "results.md").read_text())
    print(f"Grafana window: {meta['grafana_url']}")
    print(f"HTML report:    {out_dir / 'report.html'}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        cmp.stop_procs()
        cmp.clear_tc()
        raise
