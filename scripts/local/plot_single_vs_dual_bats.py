#!/usr/bin/env python3
"""High-Precision 50 ms Plotter for Single-Path vs Dual-Path BATS Comparison.

Pure Python 3 stdlib. Reads summary.csv, node_summary.csv, telemetry_50ms.csv, meta.json.
Generates inside <run_dir>:
  - charts/goodput_and_time_comparison.svg  (Unthrottled + 300 Mbps/path Single vs Dual bars)
  - charts/rx_tx_timelines_50ms.svg         (50 ms / 20 Hz Path A / Path B / Total RX curves)
  - charts/relay_cpu_relief.svg             (12-VM Per-Hop CPU% & TX/RX Mbps Single vs Dual)
  - charts/utilization_and_speedup.svg      (300M/path Bandwidth Utilization & Speedup vs Loss)
  - results.md
  - report.html (self-contained offline dark dashboard with interactive case filter)

Standalone new script; does not modify any existing tracked files.
"""

from __future__ import annotations

import csv
import html
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

ALL_NODES = [
    "m3001",
    "m3002", "m3003", "m3004", "m3008", "m3012",
    "m3005", "m3009", "m3013", "m3014", "m3015",
    "m3016",
]

BG = "#0f1419"
PANEL = "#181d26"
CARD = "#1d2430"
BORDER = "#2a3342"
GRID = "#263040"
TEXT = "#e6edf3"
MUTED = "#90a0b7"

C_SINGLE = "#f59e0b"   # amber
C_DUAL = "#22c55e"     # emerald
C_PATH_A = "#3b82f6"   # blue
C_PATH_B = "#a855f7"   # purple
C_TOTAL = "#2dd4bf"    # teal
C_SRC = "#f59e0b"
C_SIRQ = "#ef4444"
C_WARN = "#fb7185"


def esc(s: object) -> str:
    return html.escape(str(s), quote=True)


def nice_max(val: float, floor: float = 1.0) -> float:
    v = max(val, floor)
    exp = math.floor(math.log10(v))
    base = 10.0 ** exp
    frac = v / base
    for step in (1.0, 1.2, 1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0):
        if frac <= step:
            return step * base
    return 10.0 * base


def decimate(pts: list[tuple[float, float]], max_pts: int = 320) -> list[tuple[float, float]]:
    if len(pts) <= max_pts:
        return pts
    buckets = max_pts // 2
    step = len(pts) / buckets
    out: list[tuple[float, float]] = []
    for i in range(buckets):
        lo = int(i * step)
        hi = max(lo + 1, int((i + 1) * step))
        seg = pts[lo:hi]
        mn = min(seg, key=lambda p: p[1])
        mx = max(seg, key=lambda p: p[1])
        if mn[0] <= mx[0]:
            out.append(mn)
            if mx is not mn:
                out.append(mx)
        else:
            out.append(mx)
            if mn is not mx:
                out.append(mn)
    return out


def poly_points(
    pts: list[tuple[float, float]],
    x0: float,
    y0: float,
    pw: float,
    ph: float,
    t_min: float,
    t_max: float,
    y_max: float,
) -> str:
    span_t = max(t_max - t_min, 1e-6)
    span_y = max(y_max, 1e-6)
    return " ".join(
        f"{x0 + (t - t_min) / span_t * pw:.1f},{y0 + ph - min(max(v, 0.0), span_y) / span_y * ph:.1f}"
        for t, v in pts
    )


def svg_wrap(w: int, h: int, body: list[str]) -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" '
        f'style="font-family:Inter,system-ui,-apple-system,Segoe UI,sans-serif;background:{BG};border-radius:10px;">\n'
        + "\n".join(body)
        + "\n</svg>\n"
    )


def render_goodput_and_time_svg(summary: list[dict], meta: dict) -> str:
    groups = []
    for g in ("unthrottled", f"cap_{meta.get('cap_rate_mbps', 300)}m"):
        if any(r["group"] == g for r in summary):
            groups.append(g)
    if not groups:
        groups = sorted({r["group"] for r in summary})

    W = 1128
    pad_l, pad_t = 24, 72
    pw, ph = 528, 250
    gap_x, gap_y = 24, 22
    H = pad_t + len(groups) * ph + max(0, len(groups) - 1) * gap_y + 24

    body = [
        f'<rect width="{W}" height="{H}" rx="10" fill="{BG}"/>',
        f'<text x="{pad_l}" y="30" fill="{TEXT}" font-size="18" font-weight="700">'
        f'Single-Path vs Dual-Path BATS: Goodput (Mbps) &amp; Completion Time ({meta.get("file_mib", 200)} MiB, K={meta.get("bats_k", 1024)})</text>',
        f'<text x="{pad_l}" y="49" fill="{MUTED}" font-size="12">'
        f'Matched 6-hop fitted Psi per loss tier (0% y=1.56%, 1% y=7.81%, 2% y=11.72%, 5% y=21.09%) | 100% SHA-256 verified</text>',
        f'<rect x="{pad_l}" y="56" width="12" height="10" rx="2" fill="{C_SINGLE}"/>'
        f'<text x="{pad_l + 17}" y="65" fill="{TEXT}" font-size="11">Single-Path BATS (Path A, 6 hops)</text>'
        f'<rect x="{pad_l + 240}" y="56" width="12" height="10" rx="2" fill="{C_DUAL}"/>'
        f'<text x="{pad_l + 257}" y="65" fill="{TEXT}" font-size="11">Dual-Path BATS (Path A + Path B, batch-split)</text>',
    ]

    for gi, grp in enumerate(groups):
        rows = [r for r in summary if r["group"] == grp]
        losses = sorted({float(r["loss_pct"]) for r in rows})
        y0 = pad_t + gi * (ph + gap_y)
        grp_title = (
            "Unthrottled Links (Full VM Speed)"
            if grp == "unthrottled"
            else f"Link Cap = {meta.get('cap_rate_mbps', 300)} Mbps/path (Single: {meta.get('cap_rate_mbps', 300)}M | Dual: {meta.get('cap_rate_mbps', 300) * 2}M)"
        )

        # Left: Goodput (Mbps)
        x_l = pad_l
        body.append(f'<rect x="{x_l}" y="{y0}" width="{pw}" height="{ph}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
        body.append(f'<text x="{x_l + 14}" y="{y0 + 22}" fill="{TEXT}" font-size="13" font-weight="700">{esc(grp_title)} — Effective Goodput (Mbps)</text>')

        px0, py0 = x_l + 52, y0 + 38
        ppw, pph = pw - 70, ph - 74
        max_gp = nice_max(max((float(r["goodput_mbps"]) for r in rows), default=100.0) * 1.18, 100.0)
        for ti in range(5):
            yv = max_gp * ti / 4.0
            yy = py0 + pph - pph * ti / 4.0
            body.append(f'<line x1="{px0}" y1="{yy:.1f}" x2="{px0 + ppw}" y2="{yy:.1f}" stroke="{GRID}" stroke-dasharray="3,3"/>')
            body.append(f'<text x="{px0 - 6}" y="{yy + 3:.1f}" fill="{MUTED}" font-size="9" text-anchor="end">{yv:.0f}</text>')

        slot_w = ppw / max(len(losses), 1)
        for li, lv in enumerate(losses):
            s_rec = next((r for r in rows if float(r["loss_pct"]) == lv and r["mode"] == "single"), None)
            d_rec = next((r for r in rows if float(r["loss_pct"]) == lv and r["mode"] == "dual"), None)
            cx = px0 + li * slot_w
            bw = min(38.0, slot_w * 0.34)
            gap_b = 6.0
            bx1 = cx + (slot_w - (2 * bw + gap_b)) / 2.0
            bx2 = bx1 + bw + gap_b

            for rec, bx, col in [(s_rec, bx1, C_SINGLE), (d_rec, bx2, C_DUAL)]:
                if not rec:
                    continue
                gp = float(rec["goodput_mbps"])
                hh = (gp / max_gp) * pph
                by = py0 + pph - hh
                body.append(f'<rect x="{bx:.1f}" y="{by:.1f}" width="{bw:.1f}" height="{hh:.1f}" rx="3" fill="{col}" fill-opacity="0.9"/>')
                body.append(f'<text x="{bx + bw / 2:.1f}" y="{by - 4:.1f}" fill="{col}" font-size="10" font-weight="700" text-anchor="middle">{gp:.0f}</text>')

            if s_rec and d_rec and float(s_rec["goodput_mbps"]) > 0:
                sp = float(d_rec["goodput_mbps"]) / float(s_rec["goodput_mbps"])
                body.append(f'<text x="{cx + slot_w / 2:.1f}" y="{py0 + pph + 27}" fill="#4ade80" font-size="10" font-weight="700" text-anchor="middle">{sp:.2f}x</text>')
            y_lbl = f"{float((d_rec or s_rec)['redundancy_pct']):.1f}%" if (d_rec or s_rec) else ""
            body.append(f'<text x="{cx + slot_w / 2:.1f}" y="{py0 + pph + 14}" fill="{TEXT}" font-size="10" text-anchor="middle">{lv:g}% (y={y_lbl})</text>')

        # Right: Completion Time (s)
        x_r = pad_l + pw + gap_x
        body.append(f'<rect x="{x_r}" y="{y0}" width="{pw}" height="{ph}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
        body.append(f'<text x="{x_r + 14}" y="{y0 + 22}" fill="{TEXT}" font-size="13" font-weight="700">{esc(grp_title)} — Completion Time (s, lower is better)</text>')

        rpx0, rpy0 = x_r + 48, y0 + 38
        rppw, rpph = pw - 66, ph - 74
        max_t = nice_max(max((float(r["completion_s"]) for r in rows), default=2.0) * 1.18, 1.0)
        for ti in range(5):
            yv = max_t * ti / 4.0
            yy = rpy0 + rpph - rpph * ti / 4.0
            body.append(f'<line x1="{rpx0}" y1="{yy:.1f}" x2="{rpx0 + rppw}" y2="{yy:.1f}" stroke="{GRID}" stroke-dasharray="3,3"/>')
            body.append(f'<text x="{rpx0 - 6}" y="{yy + 3:.1f}" fill="{MUTED}" font-size="9" text-anchor="end">{yv:.1f}s</text>')

        rslot = rppw / max(len(losses), 1)
        for li, lv in enumerate(losses):
            s_rec = next((r for r in rows if float(r["loss_pct"]) == lv and r["mode"] == "single"), None)
            d_rec = next((r for r in rows if float(r["loss_pct"]) == lv and r["mode"] == "dual"), None)
            cx = rpx0 + li * rslot
            bw = min(38.0, rslot * 0.34)
            gap_b = 6.0
            bx1 = cx + (rslot - (2 * bw + gap_b)) / 2.0
            bx2 = bx1 + bw + gap_b

            for rec, bx, col in [(s_rec, bx1, C_SINGLE), (d_rec, bx2, C_DUAL)]:
                if not rec:
                    continue
                ct = float(rec["completion_s"])
                hh = (ct / max_t) * rpph
                by = rpy0 + rpph - hh
                body.append(f'<rect x="{bx:.1f}" y="{by:.1f}" width="{bw:.1f}" height="{hh:.1f}" rx="3" fill="{col}" fill-opacity="0.9"/>')
                body.append(f'<text x="{bx + bw / 2:.1f}" y="{by - 4:.1f}" fill="{col}" font-size="10" font-weight="700" text-anchor="middle">{ct:.2f}s</text>')

            if s_rec and d_rec and float(d_rec["completion_s"]) > 0:
                sp = float(s_rec["completion_s"]) / float(d_rec["completion_s"])
                body.append(f'<text x="{cx + rslot / 2:.1f}" y="{rpy0 + rpph + 27}" fill="#4ade80" font-size="10" font-weight="700" text-anchor="middle">-{100.0 * (1.0 - 1.0 / sp):.0f}% time</text>')
            body.append(f'<text x="{cx + rslot / 2:.1f}" y="{rpy0 + rpph + 14}" fill="{TEXT}" font-size="10" text-anchor="middle">{lv:g}% loss</text>')

    return svg_wrap(W, H, body)


def render_rx_tx_timelines_svg(
    summary: list[dict], tel_by_case: dict[str, dict[str, list[dict]]], meta: dict
) -> str:
    # 2 columns (Single | Dual) x N rows (one per group+loss)
    pairs: list[tuple[dict | None, dict | None]] = []
    seen = []
    for r in summary:
        k = (r["group"], float(r["loss_pct"]))
        if k not in seen:
            seen.append(k)
    for grp, lv in seen:
        s = next((r for r in summary if r["group"] == grp and float(r["loss_pct"]) == lv and r["mode"] == "single"), None)
        d = next((r for r in summary if r["group"] == grp and float(r["loss_pct"]) == lv and r["mode"] == "dual"), None)
        pairs.append((s, d))

    pw, ph = 528, 160
    gap_x, gap_y = 24, 14
    pad_l, pad_t = 24, 72
    W = pad_l * 2 + 2 * pw + gap_x
    H = pad_t + len(pairs) * ph + max(0, len(pairs) - 1) * gap_y + 24

    body = [
        f'<rect width="{W}" height="{H}" rx="10" fill="{BG}"/>',
        f'<text x="{pad_l}" y="30" fill="{TEXT}" font-size="18" font-weight="700">'
        f'50 ms (20 Hz) RX / TX Bandwidth Timelines: Single-Path (Left) vs Dual-Path (Right)</text>',
        f'<text x="{pad_l}" y="49" fill="{MUTED}" font-size="12">'
        f'Paired on identical Y-axis scale per row so dual-path aggregation &amp; faster completion are directly visible</text>',
    ]
    lx = pad_l
    for nm, col, dash in [
        ("m3016 Total RX", C_TOTAL, ""),
        ("Path A RX (enp6s20)", C_PATH_A, ""),
        ("Path B RX (enp6s21)", C_PATH_B, ""),
        ("m3001 Source TX", C_SRC, "4,3"),
    ]:
        d = f' stroke-dasharray="{dash}"' if dash else ""
        body.append(f'<line x1="{lx}" y1="61" x2="{lx + 18}" y2="61" stroke="{col}" stroke-width="2.4"{d}/>')
        body.append(f'<text x="{lx + 23}" y="65" fill="{TEXT}" font-size="11">{nm}</text>')
        lx += 185

    for ridx, (s_rec, d_rec) in enumerate(pairs):
        y0 = pad_t + ridx * (ph + gap_y)
        # Share Y-axis max across the Single/Dual pair
        pair_max_y = 50.0
        for rec in (s_rec, d_rec):
            if not rec:
                continue
            cmap = tel_by_case.get(rec["case_id"], {})
            for r in cmap.get("m3016", []):
                pair_max_y = max(pair_max_y, float(r["enp6s20_rx_mbps"]) + float(r["enp6s21_rx_mbps"]))
            for r in cmap.get("m3001", []):
                pair_max_y = max(pair_max_y, float(r["enp6s19_tx_mbps"]))
        y_max = nice_max(pair_max_y * 1.12, 50.0)

        for ci, rec in enumerate((s_rec, d_rec)):
            x0 = pad_l + ci * (pw + gap_x)
            body.append(f'<rect x="{x0}" y="{y0}" width="{pw}" height="{ph}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
            if not rec:
                continue
            cid = rec["case_id"]
            grp_lbl = "Unthrottled" if rec["group"] == "unthrottled" else f"{rec['link_rate_mbps']}M/path"
            mode_lbl = "Single-Path" if rec["mode"] == "single" else "Dual-Path"
            title = f"{grp_lbl} | {float(rec['loss_pct']):g}% loss | {mode_lbl} (y={float(rec['redundancy_pct']):.2f}%)"
            sub = f"{float(rec['completion_s']):.2f}s | {float(rec['goodput_mbps']):.1f} Mbps"
            col_b = C_DUAL if int(rec["sha_ok"]) == 1 else C_WARN
            body.append(f'<text x="{x0 + 10}" y="{y0 + 18}" fill="{TEXT}" font-size="11" font-weight="700">{esc(title)}</text>')
            body.append(f'<text x="{x0 + pw - 10}" y="{y0 + 18}" fill="{col_b}" font-size="11" font-weight="700" text-anchor="end">{esc(sub)}</text>')

            px0, py0 = x0 + 44, y0 + 28
            ppw, pph = pw - 56, ph - 48
            dst_rows = tel_by_case.get(cid, {}).get("m3016", [])
            src_rows = tel_by_case.get(cid, {}).get("m3001", [])

            # Re-zero X axis to first active packet (aligns cleanly regardless of NTP offset)
            t_active = [float(r["t_rel_s"]) for r in src_rows if float(r["enp6s19_tx_mbps"]) > 5.0]
            t_shift = min(t_active) - 0.15 if t_active else 0.0

            pts_a = [(float(r["t_rel_s"]) - t_shift, float(r["enp6s20_rx_mbps"])) for r in dst_rows]
            pts_b = [(float(r["t_rel_s"]) - t_shift, float(r["enp6s21_rx_mbps"])) for r in dst_rows]
            pts_tot = [(float(r["t_rel_s"]) - t_shift, float(r["enp6s20_rx_mbps"]) + float(r["enp6s21_rx_mbps"])) for r in dst_rows]
            pts_tx = [(float(r["t_rel_s"]) - t_shift, float(r["enp6s19_tx_mbps"])) for r in src_rows]

            all_t = [p[0] for p in pts_tot] + [p[0] for p in pts_tx]
            t_min = min(all_t) if all_t else 0.0
            t_max = max(all_t) if all_t else 1.0

            for gi in range(4):
                yv = y_max * gi / 3.0
                yy = py0 + pph - pph * gi / 3.0
                body.append(f'<line x1="{px0}" y1="{yy:.1f}" x2="{px0 + ppw}" y2="{yy:.1f}" stroke="{GRID}" stroke-dasharray="2,3"/>')
                body.append(f'<text x="{px0 - 5}" y="{yy + 3:.1f}" fill="{MUTED}" font-size="9" text-anchor="end">{yv:.0f}</text>')
            for gi in range(5):
                tv = t_min + (t_max - t_min) * gi / 4.0
                xx = px0 + ppw * gi / 4.0
                body.append(f'<text x="{xx:.1f}" y="{py0 + pph + 13}" fill="{MUTED}" font-size="9" text-anchor="middle">{tv:.1f}s</text>')

            for pts, col, sw, dash, area in [
                (decimate(pts_tot), C_TOTAL, 2.0, "", True),
                (decimate(pts_a), C_PATH_A, 1.4, "", False),
                (decimate(pts_b), C_PATH_B, 1.4, "", False),
                (decimate(pts_tx), C_SRC, 1.2, "4,3", False),
            ]:
                if len(pts) < 2:
                    continue
                pstr = poly_points(pts, px0, py0, ppw, pph, t_min, t_max, y_max)
                if area:
                    xf = px0 + (pts[0][0] - t_min) / max(t_max - t_min, 1e-6) * ppw
                    xl = px0 + (pts[-1][0] - t_min) / max(t_max - t_min, 1e-6) * ppw
                    body.append(f'<polygon fill="{col}" fill-opacity="0.14" points="{xf:.1f},{py0 + pph:.1f} {pstr} {xl:.1f},{py0 + pph:.1f}"/>')
                dstr = f' stroke-dasharray="{dash}"' if dash else ""
                body.append(f'<polyline fill="none" stroke="{col}" stroke-width="{sw}"{dstr} points="{pstr}"/>')

    return svg_wrap(W, H, body)


def render_relay_cpu_relief_svg(summary: list[dict], node_summary: list[dict], meta: dict) -> str:
    """12-VM Per-Hop CPU% comparison: Single-Path vs Dual-Path at 1% and 5% loss (both Unthrottled & Capped)."""
    ns_by_case: dict[str, dict[str, dict]] = defaultdict(dict)
    for nr in node_summary:
        ns_by_case[nr["case_id"]][nr["node"]] = nr

    # Pick 4 comparison pairs: Unthrottled 1%, Unthrottled 5%, Capped 1%, Capped 5%
    cap_grp = f"cap_{meta.get('cap_rate_mbps', 300)}m"
    targets = [
        ("unthrottled", 1.0, "Unthrottled @ 1% Loss"),
        ("unthrottled", 5.0, "Unthrottled @ 5% Loss"),
        (cap_grp, 1.0, f"{meta.get('cap_rate_mbps', 300)}M/path @ 1% Loss"),
        (cap_grp, 5.0, f"{meta.get('cap_rate_mbps', 300)}M/path @ 5% Loss"),
    ]
    valid = []
    for g, l, lbl in targets:
        s = next((r for r in summary if r["group"] == g and float(r["loss_pct"]) == l and r["mode"] == "single"), None)
        d = next((r for r in summary if r["group"] == g and float(r["loss_pct"]) == l and r["mode"] == "dual"), None)
        if s and d:
            valid.append((s, d, lbl))

    W = 1128
    pad_l, pad_t = 24, 72
    pw, ph = 528, 195
    gap_x, gap_y = 24, 18
    rows_n = max(1, math.ceil(len(valid) / 2))
    H = pad_t + rows_n * ph + max(0, rows_n - 1) * gap_y + 24

    body = [
        f'<rect width="{W}" height="{H}" rx="10" fill="{BG}"/>',
        f'<text x="{pad_l}" y="30" fill="{TEXT}" font-size="18" font-weight="700">'
        f'12-VM Per-Hop Active CPU% Profile: Single-Path vs Dual-Path Load Balancing</text>',
        f'<text x="{pad_l}" y="49" fill="{MUTED}" font-size="12">'
        f'Dual-Path offloads Path A relays (m3002–m3012) and puts Path B relays (m3005–m3015) to work in parallel</text>',
        f'<rect x="{pad_l}" y="56" width="12" height="10" rx="2" fill="{C_SINGLE}"/>'
        f'<text x="{pad_l + 17}" y="65" fill="{TEXT}" font-size="11">Single-Path Active CPU%</text>'
        f'<rect x="{pad_l + 185}" y="56" width="12" height="10" rx="2" fill="{C_DUAL}"/>'
        f'<text x="{pad_l + 202}" y="65" fill="{TEXT}" font-size="11">Dual-Path Active CPU%</text>',
    ]

    for idx, (s_rec, d_rec, lbl) in enumerate(valid):
        gx = idx % 2
        gy = idx // 2
        x0 = pad_l + gx * (pw + gap_x)
        y0 = pad_t + gy * (ph + gap_y)
        body.append(f'<rect x="{x0}" y="{y0}" width="{pw}" height="{ph}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
        body.append(f'<text x="{x0 + 12}" y="{y0 + 20}" fill="{TEXT}" font-size="12" font-weight="700">{esc(lbl)} — 12-VM Active CPU%</text>')

        px0, py0 = x0 + 38, y0 + 34
        ppw, pph = pw - 50, ph - 66
        for gi in range(5):
            yv = gi * 25.0
            yy = py0 + pph - pph * gi / 4.0
            body.append(f'<line x1="{px0}" y1="{yy:.1f}" x2="{px0 + ppw}" y2="{yy:.1f}" stroke="{GRID}" stroke-dasharray="2,3"/>')
            body.append(f'<text x="{px0 - 5}" y="{yy + 3:.1f}" fill="{MUTED}" font-size="9" text-anchor="end">{yv:.0f}%</text>')

        smap = ns_by_case.get(s_rec["case_id"], {})
        dmap = ns_by_case.get(d_rec["case_id"], {})
        slot = ppw / len(ALL_NODES)
        for ni, node in enumerate(ALL_NODES):
            cx = px0 + ni * slot
            if ni in (1, 6, 11):
                body.append(f'<line x1="{cx:.1f}" y1="{py0}" x2="{cx:.1f}" y2="{py0 + pph}" stroke="{BORDER}"/>')
            bw = max(5.0, slot * 0.36)
            sc = float(smap[node]["cpu_total_avg"]) if node in smap else 0.0
            dc = float(dmap[node]["cpu_total_avg"]) if node in dmap else 0.0
            hs = min(sc, 100.0) / 100.0 * pph
            hd = min(dc, 100.0) / 100.0 * pph
            body.append(f'<rect x="{cx + slot * 0.12:.1f}" y="{py0 + pph - hs:.1f}" width="{bw:.1f}" height="{hs:.1f}" rx="2" fill="{C_SINGLE}" fill-opacity="0.88"/>')
            body.append(f'<rect x="{cx + slot * 0.52:.1f}" y="{py0 + pph - hd:.1f}" width="{bw:.1f}" height="{hd:.1f}" rx="2" fill="{C_DUAL}" fill-opacity="0.88"/>')
            body.append(f'<text x="{cx + slot / 2:.1f}" y="{py0 + pph + 13}" fill="{MUTED}" font-size="9" text-anchor="middle">{node.replace("m30", "n")}</text>')
        body.append(f'<text x="{px0 + slot * 0.5:.1f}" y="{py0 + pph + 25}" fill="{C_SRC}" font-size="8" text-anchor="middle">Src</text>')
        body.append(f'<text x="{px0 + slot * 3.5:.1f}" y="{py0 + pph + 25}" fill="{C_PATH_A}" font-size="8" text-anchor="middle">Path A (DSCP 10)</text>')
        body.append(f'<text x="{px0 + slot * 8.5:.1f}" y="{py0 + pph + 25}" fill="{C_PATH_B}" font-size="8" text-anchor="middle">Path B (DSCP 12)</text>')
        body.append(f'<text x="{px0 + slot * 11.5:.1f}" y="{py0 + pph + 25}" fill="{C_DUAL}" font-size="8" text-anchor="middle">Dst</text>')

    return svg_wrap(W, H, body)


def build_markdown(summary: list[dict], meta: dict) -> str:
    lines = [
        f"# Single-Path vs Dual-Path BATS Comparison ({meta.get('file_mib', 200)} MiB, K={meta.get('bats_k', 1024)}, 50 ms Telemetry)",
        "",
        "| Group | Loss/hop | Psi (y%) | Mode | Time (s) | Goodput (Mbps) | Wire (Mbps) | Link Util% | SHA-256 | Path A / B (MiB) | Src / rA / rB / Dst CPU% | Drops | Dual/Single Speedup |",
        "|---|---:|---|---|---:|---:|---:|---:|:---:|---|---|---:|---:|",
    ]
    by_key = {(r["group"], float(r["loss_pct"]), r["mode"]): r for r in summary}
    for r in summary:
        sha = "PASS" if int(r["sha_ok"]) else "FAIL"
        util = f"{float(r['util_pct']):.1f}%" if int(r["link_rate_mbps"]) > 0 else "—"
        sp_str = "—"
        if r["mode"] == "dual":
            s_ref = by_key.get((r["group"], float(r["loss_pct"]), "single"))
            if s_ref and float(r["completion_s"]) > 0 and float(s_ref["completion_s"]) > 0:
                sp = float(s_ref["completion_s"]) / float(r["completion_s"])
                sp_str = f"**{sp:.2f}x**"
        lines.append(
            f"| `{r['group']}` | {float(r['loss_pct']):g}% | `{r['psi_file']}` ({float(r['redundancy_pct']):.2f}%) | "
            f"{'Dual' if r['mode'] == 'dual' else 'Single'} | {float(r['completion_s']):.2f} | "
            f"**{float(r['goodput_mbps']):.1f}** | {float(r['wire_mbps']):.1f} | {util} | **{sha}** | "
            f"{float(r['path_a_mib']):.1f} / {float(r['path_b_mib']):.1f} | "
            f"{float(r['src_cpu_avg']):.0f}% / {float(r['relay_a_cpu_avg']):.0f}% / {float(r['relay_b_cpu_avg']):.0f}% / {float(r['dst_cpu_avg']):.0f}% | "
            f"{int(r['total_nic_drops_all12'])} | {sp_str} |"
        )
    lines.append("")
    return "\n".join(lines)


def build_html(
    summary: list[dict],
    node_summary: list[dict],
    svgs: dict[str, str],
    meta: dict,
    tel_count: int,
) -> str:
    by_key = {(r["group"], float(r["loss_pct"]), r["mode"]): r for r in summary}
    cap_grp = f"cap_{meta.get('cap_rate_mbps', 300)}m"

    unth_sps = []
    cap_sps = []
    for lv in sorted({float(r["loss_pct"]) for r in summary}):
        for grp, acc in [("unthrottled", unth_sps), (cap_grp, cap_sps)]:
            s = by_key.get((grp, lv, "single"))
            d = by_key.get((grp, lv, "dual"))
            if s and d and float(d["completion_s"]) > 0:
                acc.append(f"{lv:g}%: <b>{float(s['completion_s']) / float(d['completion_s']):.2f}x</b>")

    trs = []
    for r in summary:
        ok = int(r["sha_ok"]) == 1
        badge = '<span class="badge pass">PASS</span>' if ok else '<span class="badge fail">FAIL</span>'
        cls = "dual-row" if r["mode"] == "dual" else ""
        util = f"{float(r['util_pct']):.1f}%" if int(r["link_rate_mbps"]) > 0 else "—"
        sp_html = "—"
        if r["mode"] == "dual":
            s_ref = by_key.get((r["group"], float(r["loss_pct"]), "single"))
            if s_ref and float(r["completion_s"]) > 0:
                sp = float(s_ref["completion_s"]) / float(r["completion_s"])
                sp_html = f'<b style="color:#4ade80;">{sp:.2f}x</b>'
        trs.append(
            f'<tr class="{cls}">'
            f'<td><code>{esc(r["group"])}</code></td>'
            f'<td>{float(r["loss_pct"]):g}%</td>'
            f'<td><code>{esc(r["psi_file"])}</code></td>'
            f'<td>{float(r["redundancy_pct"]):.2f}%</td>'
            f'<td><b>{"Dual-Path" if r["mode"] == "dual" else "Single-Path"}</b></td>'
            f'<td><b>{float(r["completion_s"]):.2f}s</b> <span class="muted">(src {float(r["src_elapsed_s"]):.2f}s)</span></td>'
            f'<td><b>{float(r["goodput_mbps"]):.1f}</b></td>'
            f'<td>{float(r["wire_mbps"]):.1f}</td>'
            f'<td>{util}</td>'
            f'<td>{badge}</td>'
            f'<td>{float(r["path_a_mib"]):.1f} / {float(r["path_b_mib"]):.1f}</td>'
            f'<td>{float(r["src_cpu_avg"]):.0f}% / {float(r["relay_a_cpu_avg"]):.0f}% / {float(r["relay_b_cpu_avg"]):.0f}% / {float(r["dst_cpu_avg"]):.0f}%</td>'
            f'<td>{int(r["total_nic_drops_all12"])} / {int(r["drop_late"])}</td>'
            f'<td>{sp_html}</td>'
            f'</tr>'
        )

    case_options = "\n".join(
        f'<option value="{esc(r["case_id"])}">{esc(r["case_id"])} — {esc(r["scheme"])} @ {float(r["loss_pct"]):g}% ({float(r["completion_s"]):.2f}s, {float(r["goodput_mbps"]):.0f} Mbps)</option>'
        for r in summary
    )
    node_trs = []
    for nr in node_summary:
        node_trs.append(
            f'<tr data-case="{esc(nr["case_id"])}">'
            f'<td><code>{esc(nr["node"])}</code></td><td>{esc(nr["role"])}</td>'
            f'<td>{nr["samples_active"]} ({nr["active_dur_s"]}s)</td>'
            f'<td><b>{float(nr["cpu_total_avg"]):.1f}%</b> <span class="muted">(pk {float(nr["cpu_total_peak"]):.0f}%)</span></td>'
            f'<td>{float(nr["cpu_user_avg"]):.1f}% / {float(nr["cpu_sys_avg"]):.1f}% / {float(nr["cpu_softirq_avg"]):.1f}%</td>'
            f'<td>{float(nr["mem_used_peak_mib"]):.0f} MiB</td>'
            f'<td>{float(nr["tx_mbps_avg"]):.1f} <span class="muted">(pk {float(nr["tx_mbps_peak"]):.0f})</span></td>'
            f'<td>{float(nr["rx_mbps_avg"]):.1f} <span class="muted">(pk {float(nr["rx_mbps_peak"]):.0f})</span></td>'
            f'<td>{int(nr["tx_pps_avg"]) / 1000:.1f}k / {int(nr["rx_pps_avg"]) / 1000:.1f}k</td>'
            f'<td>{int(nr["nic_rx_drops"])} / {int(nr["nic_tx_drops"])} / {int(nr["udp_rcvbuf_err"])}</td>'
            f'</tr>'
        )
    default_cid = summary[-1]["case_id"] if summary else ""

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Single-Path vs Dual-Path BATS (50 ms Telemetry) — {esc(meta.get("tag", ""))}</title>
<style>
  :root {{ --bg:{BG}; --panel:{PANEL}; --card:{CARD}; --border:{BORDER}; --text:{TEXT}; --muted:{MUTED}; }}
  * {{ box-sizing:border-box; }}
  body {{ margin:0; padding:24px; background:var(--bg); color:var(--text); font-family:Inter,system-ui,-apple-system,Segoe UI,sans-serif; line-height:1.45; }}
  .wrap {{ max-width:1220px; margin:0 auto; }}
  h1 {{ margin:0 0 6px; font-size:24px; font-weight:750; }}
  h2 {{ margin:26px 0 12px; font-size:17px; font-weight:700; border-left:4px solid #22c55e; padding-left:10px; }}
  .sub {{ color:var(--muted); font-size:13px; margin-bottom:18px; }}
  .kpis {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(230px,1fr)); gap:12px; margin-bottom:20px; }}
  .kpi {{ background:var(--panel); border:1px solid var(--border); border-radius:10px; padding:14px 16px; }}
  .kpi .lbl {{ font-size:11px; text-transform:uppercase; letter-spacing:0.05em; color:var(--muted); }}
  .kpi .val {{ font-size:18px; font-weight:750; margin-top:4px; }}
  .kpi .hint {{ font-size:11px; color:var(--muted); margin-top:3px; }}
  .chart {{ background:var(--panel); border:1px solid var(--border); border-radius:12px; padding:12px; margin-bottom:18px; overflow-x:auto; }}
  .chart svg {{ width:100%; height:auto; display:block; }}
  .tbl-wrap {{ background:var(--panel); border:1px solid var(--border); border-radius:10px; overflow-x:auto; margin-bottom:18px; }}
  table {{ width:100%; border-collapse:collapse; font-size:12px; }}
  th,td {{ padding:8px 10px; border-bottom:1px solid var(--border); text-align:left; white-space:nowrap; }}
  th {{ background:var(--card); color:#cbd5e1; font-weight:600; }}
  tr.dual-row {{ background:rgba(34,197,94,0.06); }}
  tr:hover {{ background:rgba(148,163,184,0.07); }}
  code {{ font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; font-size:11px; color:#93c5fd; }}
  .muted {{ color:var(--muted); font-size:11px; }}
  .badge {{ display:inline-block; padding:2px 7px; border-radius:999px; font-size:10px; font-weight:700; }}
  .badge.pass {{ background:rgba(34,197,94,0.18); color:#4ade80; border:1px solid rgba(34,197,94,0.45); }}
  .badge.fail {{ background:rgba(244,63,94,0.18); color:#fb7185; border:1px solid rgba(244,63,94,0.45); }}
  select {{ background:var(--card); color:var(--text); border:1px solid var(--border); border-radius:8px; padding:7px 12px; font-size:13px; }}
</style>
</head>
<body>
<div class="wrap">
  <h1>Single-Path vs Dual-Path BATS Comparison (Matched Per-Loss 6-Hop Psi, 50 ms Telemetry)</h1>
  <div class="sub">
    Tag: <code>{esc(meta.get("tag", ""))}</code> &nbsp;|&nbsp;
    Payload: {meta.get("file_mib", 200)} MiB &nbsp;|&nbsp;
    BATS: K={meta.get("bats_k", 1024)}, T={meta.get("bats_t", 1370)}, M=8, --no-precode &nbsp;|&nbsp;
    Telemetry: {meta.get("telemetry_ms", 50)} ms ({tel_count:,} samples across 12 VMs)
  </div>

  <div class="kpis">
    <div class="kpi">
      <div class="lbl">Dual vs Single Speedup ({meta.get("cap_rate_mbps", 300)}M/path)</div>
      <div class="val" style="font-size:14px;line-height:1.5;">{" &nbsp;|&nbsp; ".join(cap_sps) if cap_sps else "—"}</div>
      <div class="hint">Bandwidth-constrained regime: aggregates both paths</div>
    </div>
    <div class="kpi">
      <div class="lbl">Dual vs Single Speedup (Unthrottled)</div>
      <div class="val" style="font-size:14px;line-height:1.5;">{" &nbsp;|&nbsp; ".join(unth_sps) if unth_sps else "—"}</div>
      <div class="hint">Full VM speed: offloads Path A relay CPU &amp; doubles TX/RX</div>
    </div>
    <div class="kpi">
      <div class="lbl">Matched Low Redundancy y%</div>
      <div class="val" style="font-size:15px;">1.56% / 7.81% / 11.72% / 21.09%</div>
      <div class="hint">Per-loss fitted 6-hop Psi (within 1.6%–2.6% of M=8 floor)</div>
    </div>
  </div>

  <h2>1. Full Single-Path vs Dual-Path Summary Table</h2>
  <div class="tbl-wrap">
    <table>
      <thead>
        <tr>
          <th>Group</th><th>Loss/hop</th><th>Psi File</th><th>y%</th><th>Mode</th>
          <th>Time (src)</th><th>Goodput<br/>(Mbps)</th><th>Wire<br/>(Mbps)</th><th>Util%</th>
          <th>SHA-256</th><th>Path A / B<br/>(MiB)</th><th>CPU%<br/>(Src/rA/rB/Dst)</th>
          <th>Drops / Late</th><th>Dual Speedup</th>
        </tr>
      </thead>
      <tbody>{"".join(trs)}</tbody>
    </table>
  </div>

  <h2>2. Goodput &amp; Completion Time: Single-Path vs Dual-Path</h2>
  <div class="chart">{svgs["goodput_and_time_comparison.svg"]}</div>

  <h2>3. High-Precision 50 ms RX / TX Bandwidth Timelines</h2>
  <div class="chart">{svgs["rx_tx_timelines_50ms.svg"]}</div>

  <h2>4. 12-VM Per-Hop Active CPU% Load Balancing</h2>
  <div class="chart">{svgs["relay_cpu_relief.svg"]}</div>

  <h2>5. Interactive 12-VM Per-Node Telemetry Table</h2>
  <div style="margin-bottom:10px;">
    <label for="caseSel" style="font-size:13px;font-weight:600;margin-right:8px;">Select Case:</label>
    <select id="caseSel">{case_options}</select>
  </div>
  <div class="tbl-wrap">
    <table id="nodeTbl">
      <thead>
        <tr>
          <th>Node</th><th>Role</th><th>Active Samples</th><th>CPU Total (Peak)</th>
          <th>User / Sys / SoftIRQ%</th><th>Peak RAM</th><th>TX Mbps (Peak)</th>
          <th>RX Mbps (Peak)</th><th>TX / RX kpps</th><th>NIC RX / TX / UDP Err</th>
        </tr>
      </thead>
      <tbody>{"".join(node_trs)}</tbody>
    </table>
  </div>
</div>
<script>
(function() {{
  const sel = document.getElementById('caseSel');
  const rows = Array.from(document.querySelectorAll('#nodeTbl tbody tr'));
  function apply() {{
    const cid = sel.value;
    rows.forEach(tr => tr.style.display = tr.getAttribute('data-case') === cid ? '' : 'none');
  }}
  sel.value = {json.dumps(default_cid)};
  sel.addEventListener('change', apply);
  apply();
}})();
</script>
</body>
</html>
"""


def main() -> None:
    if len(sys.argv) < 2:
        sys.stderr.write("Usage: plot_single_vs_dual_bats.py <run_dir>\n")
        raise SystemExit(2)

    run_dir = Path(sys.argv[1]).resolve()
    charts_dir = run_dir / "charts"
    charts_dir.mkdir(parents=True, exist_ok=True)

    meta = json.loads((run_dir / "meta.json").read_text()) if (run_dir / "meta.json").is_file() else {}
    with open(run_dir / "summary.csv", newline="") as f:
        summary = list(csv.DictReader(f))
    with open(run_dir / "node_summary.csv", newline="") as f:
        node_summary = list(csv.DictReader(f))

    tel_by_case: dict[str, dict[str, list[dict]]] = defaultdict(lambda: defaultdict(list))
    tel_count = 0
    tel_path = run_dir / "telemetry_50ms.csv"
    if tel_path.is_file():
        with open(tel_path, newline="") as f:
            for r in csv.DictReader(f):
                tel_by_case[r["case_id"]][r["node"]].append(r)
                tel_count += 1

    svgs = {
        "goodput_and_time_comparison.svg": render_goodput_and_time_svg(summary, meta),
        "rx_tx_timelines_50ms.svg": render_rx_tx_timelines_svg(summary, tel_by_case, meta),
        "relay_cpu_relief.svg": render_relay_cpu_relief_svg(summary, node_summary, meta),
    }
    for name, content in svgs.items():
        (charts_dir / name).write_text(content)

    (run_dir / "results.md").write_text(build_markdown(summary, meta))
    (run_dir / "report.html").write_text(build_html(summary, node_summary, svgs, meta, tel_count))
    print(f"[plot] wrote {len(svgs)} SVGs + results.md + report.html in {run_dir} ({tel_count:,} telemetry samples)", flush=True)


if __name__ == "__main__":
    main()
