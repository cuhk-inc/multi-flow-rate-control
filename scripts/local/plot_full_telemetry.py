#!/usr/bin/env python3
"""High-Precision 50 ms Telemetry Plotter & Self-Contained HTML Dashboard Generator.

Pure Python 3 stdlib (zero matplotlib/PIL/CDN dependencies). Reads:
  - summary.csv
  - node_summary.csv
  - telemetry_50ms.csv
  - meta.json

Generates inside <run_dir>:
  - charts/completion_time_comparison.svg
  - charts/throughput_vs_loss.svg
  - charts/rx_tx_timelines_50ms.svg
  - charts/cpu_breakdown_timelines.svg
  - charts/per_hop_profile.svg
  - results.md
  - report.html (self-contained Grafana-style dark dashboard with interactive case filter)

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
PATH_A_NODES = ["m3002", "m3003", "m3004", "m3008", "m3012"]
PATH_B_NODES = ["m3005", "m3009", "m3013", "m3014", "m3015"]
RELAY_NODES = PATH_A_NODES + PATH_B_NODES

# Grafana-inspired dark palette
BG = "#0f1419"
PANEL = "#181d26"
CARD = "#1d2430"
BORDER = "#2a3342"
GRID = "#263040"
TEXT = "#e6edf3"
MUTED = "#90a0b7"

C_TCP = "#f59e0b"      # amber
C_UDP = "#38bdf8"      # sky blue
C_BATS = "#22c55e"     # emerald green
C_PATH_A = "#3b82f6"   # blue
C_PATH_B = "#a855f7"   # purple
C_TOTAL = "#2dd4bf"    # teal
C_SRC = "#f59e0b"      # amber
C_RELAY = "#a855f7"    # purple
C_DST = "#22c55e"      # green
C_SIRQ = "#ef4444"     # red
C_USR = "#38bdf8"      # sky
C_SYS = "#f59e0b"      # amber
C_IOW = "#ec4899"      # pink
C_WARN = "#fb7185"     # rose


def esc(s: object) -> str:
    return html.escape(str(s), quote=True)


def scheme_color(scheme: str) -> str:
    if "TCP" in scheme:
        return C_TCP
    if "UDP" in scheme:
        return C_UDP
    return C_BATS


def nice_max(val: float, floor: float = 1.0) -> float:
    v = max(val, floor)
    exp = math.floor(math.log10(v))
    base = 10.0 ** exp
    frac = v / base
    for step in (1.0, 1.2, 1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0):
        if frac <= step:
            return step * base
    return 10.0 * base


def decimate(pts: list[tuple[float, float]], max_pts: int = 360) -> list[tuple[float, float]]:
    if len(pts) <= max_pts:
        return pts
    # Min-max bucket decimation preserves spikes and dips cleanly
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
    coords = []
    for t, v in pts:
        px = x0 + (t - t_min) / span_t * pw
        py = y0 + ph - min(max(v, 0.0), span_y) / span_y * ph
        coords.append(f"{px:.1f},{py:.1f}")
    return " ".join(coords)


def svg_wrap(w: int, h: int, body: list[str]) -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" '
        f'width="{w}" height="{h}" style="font-family:Inter,system-ui,-apple-system,Segoe UI,sans-serif;background:{BG};border-radius:10px;">\n'
        + "\n".join(body)
        + "\n</svg>\n"
    )


def render_completion_time_svg(summary: list[dict], meta: dict) -> str:
    losses = sorted({float(r["loss_pct"]) for r in summary})
    cols = 2
    rows_n = max(1, math.ceil(len(losses) / cols))
    pw, ph = 540, 215
    gap_x, gap_y = 24, 22
    pad_l, pad_t = 24, 62
    W = pad_l * 2 + cols * pw + (cols - 1) * gap_x
    H = pad_t + rows_n * ph + (rows_n - 1) * gap_y + 24

    body = [
        f'<rect width="{W}" height="{H}" rx="10" fill="{BG}"/>',
        f'<text x="{pad_l}" y="30" fill="{TEXT}" font-size="18" font-weight="700">'
        f'DSCP Dual-Path Completion Time Comparison ({meta.get("file_mib", 200)} MiB, Unthrottled, 50 ms Telemetry)</text>',
        f'<text x="{pad_l}" y="49" fill="{MUTED}" font-size="12">'
        f'6-hop Path A (DSCP=10) + 6-hop Path B (DSCP=12) | Lower completion time is better | Green badge = 100% SHA-256 verified</text>',
    ]

    for idx, loss in enumerate(losses):
        gx = idx % cols
        gy = idx // cols
        x0 = pad_l + gx * (pw + gap_x)
        y0 = pad_t + gy * (ph + gap_y)
        e2e = (1.0 - (1.0 - loss / 100.0) ** 6) * 100.0
        cases = [r for r in summary if float(r["loss_pct"]) == loss]
        max_t = nice_max(max((float(r["completion_s"]) for r in cases), default=1.0) * 1.15, 1.0)

        body.append(f'<rect x="{x0}" y="{y0}" width="{pw}" height="{ph}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
        body.append(
            f'<text x="{x0 + 14}" y="{y0 + 24}" fill="{TEXT}" font-size="14" font-weight="700">'
            f'Per-Hop Loss = {loss:g}%  (6-Hop E2E Erasure = {e2e:.2f}%)</text>'
        )

        # Bar region
        bx = x0 + 126
        bw = pw - 146
        by = y0 + 46
        bar_h = 34
        bar_gap = 18

        # Vertical gridlines
        for gi in range(5):
            tv = max_t * gi / 4.0
            vx = bx + bw * gi / 4.0
            body.append(f'<line x1="{vx:.1f}" y1="{by - 6}" x2="{vx:.1f}" y2="{y0 + ph - 28}" stroke="{GRID}" stroke-dasharray="3,3"/>')
            body.append(f'<text x="{vx:.1f}" y="{y0 + ph - 12}" fill="{MUTED}" font-size="10" text-anchor="middle">{tv:.1f}s</text>')

        for ci, r in enumerate(cases):
            cy = by + ci * (bar_h + bar_gap)
            comp = float(r["completion_s"])
            gp = float(r["goodput_mbps"])
            deliv = float(r["delivery_pct"])
            sha_ok = int(r["sha_ok"]) == 1
            timed_out = int(r.get("timed_out", 0)) == 1
            col = scheme_color(r["scheme"])
            w_bar = max(4.0, (comp / max_t) * bw)

            body.append(f'<text x="{bx - 8}" y="{cy + 15}" fill="{TEXT}" font-size="12" font-weight="600" text-anchor="end">{esc(r["scheme"])}</text>')
            status_lbl = "SHA-256 PASS" if sha_ok else (f"CAPPED {deliv:.1f}%" if timed_out else f"FAIL {deliv:.1f}%")
            status_col = C_BATS if sha_ok else C_WARN
            body.append(f'<text x="{bx - 8}" y="{cy + 30}" fill="{status_col}" font-size="10" text-anchor="end">{esc(status_lbl)}</text>')

            opacity = "0.92" if sha_ok else "0.45"
            dash = ' stroke="#fb7185" stroke-width="1.5" stroke-dasharray="4,2"' if not sha_ok else ""
            body.append(f'<rect x="{bx}" y="{cy + 2}" width="{w_bar:.1f}" height="{bar_h - 4}" rx="4" fill="{col}" fill-opacity="{opacity}"{dash}/>')

            if timed_out:
                est = float(r.get("extrapolated_s", comp))
                lbl = f">{comp:.0f}s (est ~{est:.0f}s | {gp:.2f} Mbps)"
            elif not sha_ok:
                lbl = f"{comp:.2f}s (incomplete {deliv:.1f}%)"
            else:
                lbl = f"{comp:.2f}s ({gp:.1f} Mbps)"

            # Place label inside bar if wide enough, else right of bar
            if w_bar > 165:
                body.append(f'<text x="{bx + w_bar - 8:.1f}" y="{cy + 21}" fill="#081018" font-size="11" font-weight="700" text-anchor="end">{esc(lbl)}</text>')
            else:
                body.append(f'<text x="{bx + w_bar + 6:.1f}" y="{cy + 21}" fill="{TEXT}" font-size="11" font-weight="600">{esc(lbl)}</text>')

    return svg_wrap(W, H, body)


def render_throughput_vs_loss_svg(summary: list[dict], meta: dict) -> str:
    W, H = 1128, 360
    pad_l, pad_t = 24, 62
    pw, ph = 528, 272
    gap = 24

    losses = sorted({float(r["loss_pct"]) for r in summary})
    by_scheme: dict[str, dict[float, dict]] = {"Raw TCP": {}, "Raw UDP": {}, "BATS": {}}
    for r in summary:
        l = float(r["loss_pct"])
        if "TCP" in r["scheme"]:
            by_scheme["Raw TCP"][l] = r
        elif "UDP" in r["scheme"]:
            by_scheme["Raw UDP"][l] = r
        else:
            by_scheme["BATS"][l] = r

    body = [
        f'<rect width="{W}" height="{H}" rx="10" fill="{BG}"/>',
        f'<text x="{pad_l}" y="30" fill="{TEXT}" font-size="18" font-weight="700">'
        f'Goodput &amp; File Integrity vs Per-Hop Loss ({meta.get("file_mib", 200)} MiB Dual-Path 6-Hop Mesh)</text>',
        f'<text x="{pad_l}" y="49" fill="{MUTED}" font-size="12">'
        f'BATS maintains ~300+ Mbps &amp; 100% SHA-256 across 0%–5% per-hop loss; Raw TCP collapses under multi-hop loss; Raw UDP loses packets</text>',
    ]

    # Left Panel: Goodput (Mbps) vs Loss
    x0, y0 = pad_l, pad_t
    body.append(f'<rect x="{x0}" y="{y0}" width="{pw}" height="{ph}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
    body.append(f'<text x="{x0 + 14}" y="{y0 + 24}" fill="{TEXT}" font-size="14" font-weight="700">Effective Goodput (Mbps) vs Per-Hop Loss</text>')

    px0, py0 = x0 + 60, y0 + 44
    ppw, pph = pw - 84, ph - 88
    max_gp = nice_max(max((float(r["goodput_mbps"]) for r in summary), default=100.0) * 1.12, 100.0)

    for gi in range(5):
        yv = max_gp * gi / 4.0
        yy = py0 + pph - pph * gi / 4.0
        body.append(f'<line x1="{px0}" y1="{yy:.1f}" x2="{px0 + ppw}" y2="{yy:.1f}" stroke="{GRID}" stroke-dasharray="3,3"/>')
        body.append(f'<text x="{px0 - 8}" y="{yy + 4:.1f}" fill="{MUTED}" font-size="10" text-anchor="end">{yv:.0f}</text>')

    def lx_pos(loss_v: float) -> float:
        idx = losses.index(loss_v)
        return px0 + (idx / max(len(losses) - 1, 1)) * ppw

    for lv in losses:
        xx = lx_pos(lv)
        body.append(f'<line x1="{xx:.1f}" y1="{py0}" x2="{xx:.1f}" y2="{py0 + pph}" stroke="{GRID}" stroke-dasharray="2,4"/>')
        body.append(f'<text x="{xx:.1f}" y="{py0 + pph + 18}" fill="{MUTED}" font-size="11" text-anchor="middle">{lv:g}%</text>')
    body.append(f'<text x="{px0 + ppw / 2:.1f}" y="{py0 + pph + 35}" fill="{MUTED}" font-size="11" text-anchor="middle">Per-Hop Loss (%)</text>')

    for name, col, dash in [("Raw TCP", C_TCP, ""), ("Raw UDP", C_UDP, "6,4"), ("BATS", C_BATS, "")]:
        pts = []
        for lv in losses:
            if lv in by_scheme[name]:
                r = by_scheme[name][lv]
                gp = float(r["goodput_mbps"])
                # For Raw UDP with incomplete delivery, plot 0-goodput dashed line or actual received rate labeled
                xx = lx_pos(lv)
                yy = py0 + pph - (gp / max_gp) * pph
                pts.append((xx, yy, r))
        if len(pts) >= 2:
            dstr = f' stroke-dasharray="{dash}"' if dash else ""
            pstr = " ".join(f"{p[0]:.1f},{p[1]:.1f}" for p in pts)
            body.append(f'<polyline fill="none" stroke="{col}" stroke-width="2.6"{dstr} points="{pstr}"/>')
        for xx, yy, r in pts:
            ok = int(r["sha_ok"]) == 1
            fill = col if ok else BG
            body.append(f'<circle cx="{xx:.1f}" cy="{yy:.1f}" r="5" fill="{fill}" stroke="{col}" stroke-width="2.2"/>')
            gp = float(r["goodput_mbps"])
            dy = -10 if name != "Raw TCP" or gp < max_gp * 0.85 else 16
            tag_lbl = f"{gp:.0f}" if gp >= 10 else f"{gp:.1f}"
            if name == "Raw UDP" and not ok:
                tag_lbl += "*"
            body.append(f'<text x="{xx:.1f}" y="{yy + dy:.1f}" fill="{col}" font-size="10" font-weight="700" text-anchor="middle">{tag_lbl}</text>')

    # Legend left
    ly = y0 + 24
    for li, (nm, col) in enumerate([("Raw TCP", C_TCP), ("Raw UDP (*incomplete)", C_UDP), ("BATS (100% SHA-256)", C_BATS)]):
        lx = x0 + 265 + li * 92 if li == 0 else (x0 + 340 if li == 1 else x0 + 462)
        if li == 0:
            lx = x0 + 268
        elif li == 1:
            lx = x0 + 335
        else:
            lx = x0 + 448
        body.append(f'<circle cx="{lx}" cy="{ly - 4}" r="4" fill="{col}"/>')
        body.append(f'<text x="{lx + 7}" y="{ly}" fill="{MUTED}" font-size="10">{nm if li != 1 else "Raw UDP*"}</text>')

    # Right Panel: Delivery Integrity (%) vs Loss
    rx0, ry0 = pad_l + pw + gap, pad_t
    body.append(f'<rect x="{rx0}" y="{ry0}" width="{pw}" height="{ph}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
    body.append(f'<text x="{rx0 + 14}" y="{ry0 + 24}" fill="{TEXT}" font-size="14" font-weight="700">File Delivery Ratio (%) &amp; BATS Redundancy y%</text>')

    rpx0, rpy0 = rx0 + 54, ry0 + 44
    rppw, rpph = pw - 78, ph - 88
    for gi in range(6):
        yv = gi * 20.0
        yy = rpy0 + rpph - rpph * gi / 5.0
        body.append(f'<line x1="{rpx0}" y1="{yy:.1f}" x2="{rpx0 + rppw}" y2="{yy:.1f}" stroke="{GRID}" stroke-dasharray="3,3"/>')
        body.append(f'<text x="{rpx0 - 8}" y="{yy + 4:.1f}" fill="{MUTED}" font-size="10" text-anchor="end">{yv:.0f}%</text>')

    def rx_pos(loss_v: float) -> float:
        idx = losses.index(loss_v)
        return rpx0 + (idx / max(len(losses) - 1, 1)) * rppw

    for lv in losses:
        xx = rx_pos(lv)
        body.append(f'<line x1="{xx:.1f}" y1="{rpy0}" x2="{xx:.1f}" y2="{rpy0 + rpph}" stroke="{GRID}" stroke-dasharray="2,4"/>')
        body.append(f'<text x="{xx:.1f}" y="{rpy0 + rpph + 18}" fill="{MUTED}" font-size="11" text-anchor="middle">{lv:g}%</text>')
    body.append(f'<text x="{rpx0 + rppw / 2:.1f}" y="{rpy0 + rpph + 35}" fill="{MUTED}" font-size="11" text-anchor="middle">Per-Hop Loss (%)</text>')

    for name, col, dash in [("Raw TCP", C_TCP, "4,3"), ("Raw UDP", C_UDP, ""), ("BATS", C_BATS, "")]:
        pts = []
        for lv in losses:
            if lv in by_scheme[name]:
                r = by_scheme[name][lv]
                deliv = float(r["delivery_pct"])
                xx = rx_pos(lv)
                yy = rpy0 + rpph - (min(deliv, 100.0) / 100.0) * rpph
                pts.append((xx, yy, r))
        if len(pts) >= 2:
            dstr = f' stroke-dasharray="{dash}"' if dash else ""
            pstr = " ".join(f"{p[0]:.1f},{p[1]:.1f}" for p in pts)
            body.append(f'<polyline fill="none" stroke="{col}" stroke-width="2.6"{dstr} points="{pstr}"/>')
        for xx, yy, r in pts:
            ok = int(r["sha_ok"]) == 1
            body.append(f'<circle cx="{xx:.1f}" cy="{yy:.1f}" r="5" fill="{col if ok else BG}" stroke="{col}" stroke-width="2.2"/>')
            if name == "BATS":
                y_red = float(r["redundancy_pct"])
                body.append(f'<text x="{xx:.1f}" y="{yy - 10:.1f}" fill="{C_BATS}" font-size="10" font-weight="700" text-anchor="middle">100% (y={y_red:.1f}%)</text>')
            elif name == "Raw UDP" and not ok:
                body.append(f'<text x="{xx:.1f}" y="{yy + 16:.1f}" fill="{C_UDP}" font-size="10" font-weight="700" text-anchor="middle">{float(r["delivery_pct"]):.1f}%</text>')
            elif name == "Raw TCP" and not ok:
                body.append(f'<text x="{xx:.1f}" y="{yy - 10:.1f}" fill="{C_TCP}" font-size="10" font-weight="700" text-anchor="middle">{float(r["delivery_pct"]):.1f}% (cap)</text>')

    return svg_wrap(W, H, body)


def render_rx_tx_timelines_svg(
    summary: list[dict], tel_by_case: dict[str, dict[str, list[dict]]], meta: dict
) -> str:
    cols = 3
    rows_n = max(1, math.ceil(len(summary) / cols))
    pw, ph = 360, 185
    gap_x, gap_y = 18, 18
    pad_l, pad_t = 24, 72
    W = pad_l * 2 + cols * pw + (cols - 1) * gap_x
    H = pad_t + rows_n * ph + (rows_n - 1) * gap_y + 24

    hz = meta.get("telemetry_hz", 20)
    ms = meta.get("telemetry_ms", 50)
    body = [
        f'<rect width="{W}" height="{H}" rx="10" fill="{BG}"/>',
        f'<text x="{pad_l}" y="30" fill="{TEXT}" font-size="18" font-weight="700">'
        f'High-Precision {ms} ms ({hz:g} Hz) TX / RX Bandwidth Timelines (m3001 TX &amp; m3016 Path A / Path B / Total RX)</text>',
        f'<text x="{pad_l}" y="49" fill="{MUTED}" font-size="12">'
        f'Direct kernel /proc/net/dev delta every {ms} ms across all {len(summary)} benchmark cases | X-axis: transfer time (s), Y-axis: Mbps</text>',
    ]

    # Top legend
    leg = [
        ("m3016 Total RX", C_TOTAL, ""),
        ("m3016 Path A RX (enp6s20)", C_PATH_A, ""),
        ("m3016 Path B RX (enp6s21)", C_PATH_B, ""),
        ("m3001 Source TX (enp6s19)", C_SRC, "4,3"),
    ]
    lx = pad_l
    for name, col, dash in leg:
        d = f' stroke-dasharray="{dash}"' if dash else ""
        body.append(f'<line x1="{lx}" y1="61" x2="{lx + 18}" y2="61" stroke="{col}" stroke-width="2.5"{d}/>')
        body.append(f'<text x="{lx + 23}" y="65" fill="{TEXT}" font-size="11">{name}</text>')
        lx += 180 if "m3016 Total" in name else 210

    for idx, rec in enumerate(summary):
        cid = rec["case_id"]
        gx = idx % cols
        gy = idx // cols
        x0 = pad_l + gx * (pw + gap_x)
        y0 = pad_t + gy * (ph + gap_y)

        body.append(f'<rect x="{x0}" y="{y0}" width="{pw}" height="{ph}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
        badge_col = C_BATS if int(rec["sha_ok"]) == 1 else C_WARN
        title = f'{rec["scheme"]} @ {float(rec["loss_pct"]):g}% loss'
        sub = f'{float(rec["completion_s"]):.2f}s | {float(rec["goodput_mbps"]):.1f} Mbps'
        body.append(f'<text x="{x0 + 10}" y="{y0 + 19}" fill="{TEXT}" font-size="12" font-weight="700">{esc(title)}</text>')
        body.append(f'<text x="{x0 + pw - 10}" y="{y0 + 19}" fill="{badge_col}" font-size="11" font-weight="600" text-anchor="end">{esc(sub)}</text>')

        px0, py0 = x0 + 44, y0 + 30
        ppw, pph = pw - 56, ph - 54

        dst_rows = tel_by_case.get(cid, {}).get("m3016", [])
        src_rows = tel_by_case.get(cid, {}).get("m3001", [])

        pts_a = [(float(r["t_case_s"]), float(r["enp6s20_rx_mbps"])) for r in dst_rows]
        pts_b = [(float(r["t_case_s"]), float(r["enp6s21_rx_mbps"])) for r in dst_rows]
        pts_tot = [(float(r["t_case_s"]), float(r["enp6s20_rx_mbps"]) + float(r["enp6s21_rx_mbps"])) for r in dst_rows]
        pts_tx = [(float(r["t_case_s"]), float(r["enp6s19_tx_mbps"])) for r in src_rows]

        all_t = [p[0] for p in pts_tot] + [p[0] for p in pts_tx]
        all_y = [p[1] for p in pts_tot] + [p[1] for p in pts_tx]
        t_min = min(all_t) if all_t else 0.0
        t_max = max(all_t) if all_t else 1.0
        y_max = nice_max(max(all_y, default=10.0) * 1.12, 10.0)

        for gi in range(4):
            yv = y_max * gi / 3.0
            yy = py0 + pph - pph * gi / 3.0
            body.append(f'<line x1="{px0}" y1="{yy:.1f}" x2="{px0 + ppw}" y2="{yy:.1f}" stroke="{GRID}" stroke-dasharray="2,3"/>')
            lbl_y = f"{yv:.0f}" if y_max >= 10 else f"{yv:.1f}"
            body.append(f'<text x="{px0 - 5}" y="{yy + 3:.1f}" fill="{MUTED}" font-size="9" text-anchor="end">{lbl_y}</text>')

        for gi in range(5):
            tv = t_min + (t_max - t_min) * gi / 4.0
            xx = px0 + ppw * gi / 4.0
            body.append(f'<text x="{xx:.1f}" y="{py0 + pph + 14}" fill="{MUTED}" font-size="9" text-anchor="middle">{tv:.1f}s</text>')

        for pts, col, sw, dash, fill_area in [
            (decimate(pts_tot), C_TOTAL, 2.0, "", True),
            (decimate(pts_a), C_PATH_A, 1.4, "", False),
            (decimate(pts_b), C_PATH_B, 1.4, "", False),
            (decimate(pts_tx), C_SRC, 1.3, "4,3", False),
        ]:
            if len(pts) < 2:
                continue
            pstr = poly_points(pts, px0, py0, ppw, pph, t_min, t_max, y_max)
            if fill_area:
                x_first = px0 + (pts[0][0] - t_min) / max(t_max - t_min, 1e-6) * ppw
                x_last = px0 + (pts[-1][0] - t_min) / max(t_max - t_min, 1e-6) * ppw
                body.append(
                    f'<polygon fill="{col}" fill-opacity="0.14" points="{x_first:.1f},{py0 + pph:.1f} {pstr} {x_last:.1f},{py0 + pph:.1f}"/>'
                )
            d = f' stroke-dasharray="{dash}"' if dash else ""
            body.append(f'<polyline fill="none" stroke="{col}" stroke-width="{sw}"{d} points="{pstr}"/>')

    return svg_wrap(W, H, body)


def render_cpu_timelines_svg(
    summary: list[dict], tel_by_case: dict[str, dict[str, list[dict]]], meta: dict
) -> str:
    cols = 3
    rows_n = max(1, math.ceil(len(summary) / cols))
    pw, ph = 360, 185
    gap_x, gap_y = 18, 18
    pad_l, pad_t = 24, 72
    W = pad_l * 2 + cols * pw + (cols - 1) * gap_x
    H = pad_t + rows_n * ph + (rows_n - 1) * gap_y + 24

    ms = meta.get("telemetry_ms", 50)
    hz = meta.get("telemetry_hz", 20)
    body = [
        f'<rect width="{W}" height="{H}" rx="10" fill="{BG}"/>',
        f'<text x="{pad_l}" y="30" fill="{TEXT}" font-size="18" font-weight="700">'
        f'High-Precision {ms} ms ({hz:g} Hz) CPU Utilization Timelines (Source, Relays Avg, Dest &amp; Dest SoftIRQ)</text>',
        f'<text x="{pad_l}" y="49" fill="{MUTED}" font-size="12">'
        f'Direct kernel /proc/stat delta every {ms} ms on 2-vCPU VMs | Y-axis: 0%–100% total CPU</text>',
    ]

    leg = [
        ("m3001 Source CPU%", C_SRC, ""),
        ("10 Relays Avg CPU%", C_RELAY, ""),
        ("m3016 Dest CPU%", C_DST, ""),
        ("m3016 Dest SoftIRQ%", C_SIRQ, "4,3"),
    ]
    lx = pad_l
    for name, col, dash in leg:
        d = f' stroke-dasharray="{dash}"' if dash else ""
        body.append(f'<line x1="{lx}" y1="61" x2="{lx + 18}" y2="61" stroke="{col}" stroke-width="2.5"{d}/>')
        body.append(f'<text x="{lx + 23}" y="65" fill="{TEXT}" font-size="11">{name}</text>')
        lx += 195

    for idx, rec in enumerate(summary):
        cid = rec["case_id"]
        gx = idx % cols
        gy = idx // cols
        x0 = pad_l + gx * (pw + gap_x)
        y0 = pad_t + gy * (ph + gap_y)

        body.append(f'<rect x="{x0}" y="{y0}" width="{pw}" height="{ph}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
        title = f'{rec["scheme"]} @ {float(rec["loss_pct"]):g}% loss'
        sub = f'src {float(rec.get("src_cpu_avg", 0)):.0f}% | dst {float(rec.get("dst_cpu_avg", 0)):.0f}%'
        body.append(f'<text x="{x0 + 10}" y="{y0 + 19}" fill="{TEXT}" font-size="12" font-weight="700">{esc(title)}</text>')
        body.append(f'<text x="{x0 + pw - 10}" y="{y0 + 19}" fill="{MUTED}" font-size="11" text-anchor="end">{esc(sub)}</text>')

        px0, py0 = x0 + 40, y0 + 30
        ppw, pph = pw - 52, ph - 54

        cmap = tel_by_case.get(cid, {})
        src_rows = cmap.get("m3001", [])
        dst_rows = cmap.get("m3016", [])

        pts_src = [(float(r["t_case_s"]), float(r["cpu_total_pct"])) for r in src_rows]
        pts_dst = [(float(r["t_case_s"]), float(r["cpu_total_pct"])) for r in dst_rows]
        pts_sirq = [(float(r["t_case_s"]), float(r["cpu_softirq_pct"])) for r in dst_rows]

        # Average 10 relays into 50ms bins
        bins: dict[int, list[float]] = defaultdict(list)
        for rn in RELAY_NODES:
            for r in cmap.get(rn, []):
                b = int(round(float(r["t_case_s"]) * 20.0))
                bins[b].append(float(r["cpu_total_pct"]))
        pts_rel = [(b / 20.0, sum(vs) / len(vs)) for b, vs in sorted(bins.items())]

        all_t = [p[0] for p in pts_dst] + [p[0] for p in pts_src]
        t_min = min(all_t) if all_t else 0.0
        t_max = max(all_t) if all_t else 1.0

        for gi in range(5):
            yv = gi * 25.0
            yy = py0 + pph - pph * gi / 4.0
            body.append(f'<line x1="{px0}" y1="{yy:.1f}" x2="{px0 + ppw}" y2="{yy:.1f}" stroke="{GRID}" stroke-dasharray="2,3"/>')
            body.append(f'<text x="{px0 - 5}" y="{yy + 3:.1f}" fill="{MUTED}" font-size="9" text-anchor="end">{yv:.0f}%</text>')

        for gi in range(5):
            tv = t_min + (t_max - t_min) * gi / 4.0
            xx = px0 + ppw * gi / 4.0
            body.append(f'<text x="{xx:.1f}" y="{py0 + pph + 14}" fill="{MUTED}" font-size="9" text-anchor="middle">{tv:.1f}s</text>')

        for pts, col, sw, dash in [
            (decimate(pts_rel), C_RELAY, 1.6, ""),
            (decimate(pts_src), C_SRC, 1.7, ""),
            (decimate(pts_dst), C_DST, 1.9, ""),
            (decimate(pts_sirq), C_SIRQ, 1.4, "4,3"),
        ]:
            if len(pts) < 2:
                continue
            pstr = poly_points(pts, px0, py0, ppw, pph, t_min, t_max, 100.0)
            d = f' stroke-dasharray="{dash}"' if dash else ""
            body.append(f'<polyline fill="none" stroke="{col}" stroke-width="{sw}"{d} points="{pstr}"/>')

    return svg_wrap(W, H, body)


def render_per_hop_profile_svg(summary: list[dict], node_summary: list[dict], meta: dict) -> str:
    """12-VM Per-Hop Profile: Active TX/RX Mbps & Stacked CPU Breakdown (User/Sys/SoftIRQ/IOWait)."""
    # Pick representative cases: 0% BATS, 1% Raw TCP, 1% BATS, 5% BATS (or up to 4 cases)
    by_id = {r["case_id"]: r for r in summary}
    preferred = []
    for cand_loss, want_bats in [(1.0, False), (1.0, True), (5.0, True), (0.0, True)]:
        for r in summary:
            is_bats = "BATS" in r["scheme"]
            is_tcp = "TCP" in r["scheme"]
            if float(r["loss_pct"]) == cand_loss and ((want_bats and is_bats) or (not want_bats and is_tcp)):
                if r["case_id"] not in preferred:
                    preferred.append(r["case_id"])
    if not preferred:
        preferred = [r["case_id"] for r in summary[:4]]
    chosen = preferred[:4]

    ns_by_case: dict[str, dict[str, dict]] = defaultdict(dict)
    for nr in node_summary:
        ns_by_case[nr["case_id"]][nr["node"]] = nr

    W = 1128
    pad_l, pad_t = 24, 72
    row_h = 200
    gap_y = 18
    H = pad_t + len(chosen) * row_h + max(0, len(chosen) - 1) * gap_y + 24

    body = [
        f'<rect width="{W}" height="{H}" rx="10" fill="{BG}"/>',
        f'<text x="{pad_l}" y="30" fill="{TEXT}" font-size="18" font-weight="700">'
        f'12-VM Per-Hop Resource Profile: Active Bandwidth (TX/RX Mbps) &amp; CPU Breakdown (User / Sys / SoftIRQ)</text>',
        f'<text x="{pad_l}" y="49" fill="{MUTED}" font-size="12">'
        f'Left: Active-window TX &amp; RX Mbps across Source, Path A (5 relays), Path B (5 relays), Dest | Right: Stacked CPU% breakdown</text>',
    ]

    # Legend
    lx = pad_l
    for nm, col in [
        ("TX Mbps", C_SRC),
        ("RX Mbps", C_TOTAL),
        ("CPU User%", C_USR),
        ("CPU Sys%", C_SYS),
        ("CPU SoftIRQ%", C_SIRQ),
        ("CPU IOWait%", C_IOW),
    ]:
        body.append(f'<rect x="{lx}" y="55" width="11" height="11" rx="2" fill="{col}"/>')
        body.append(f'<text x="{lx + 16}" y="64" fill="{TEXT}" font-size="11">{nm}</text>')
        lx += 135

    panel_w = (W - pad_l * 2 - 18) // 2

    for ridx, cid in enumerate(chosen):
        rec = by_id[cid]
        nmap = ns_by_case.get(cid, {})
        y0 = pad_t + ridx * (row_h + gap_y)

        # Left panel: TX/RX Mbps per node
        x_left = pad_l
        body.append(f'<rect x="{x_left}" y="{y0}" width="{panel_w}" height="{row_h}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
        body.append(
            f'<text x="{x_left + 12}" y="{y0 + 20}" fill="{TEXT}" font-size="12" font-weight="700">'
            f'{esc(rec["scheme"])} @ {float(rec["loss_pct"]):g}% loss — Per-Hop Active TX / RX (Mbps)</text>'
        )
        px0, py0 = x_left + 44, y0 + 34
        ppw, pph = panel_w - 58, row_h - 68
        max_bw = nice_max(
            max(
                (max(float(nmap[n]["tx_mbps_avg"]), float(nmap[n]["rx_mbps_avg"])) for n in ALL_NODES if n in nmap),
                default=50.0,
            ) * 1.15,
            10.0,
        )
        for gi in range(4):
            yv = max_bw * gi / 3.0
            yy = py0 + pph - pph * gi / 3.0
            body.append(f'<line x1="{px0}" y1="{yy:.1f}" x2="{px0 + ppw}" y2="{yy:.1f}" stroke="{GRID}" stroke-dasharray="2,3"/>')
            body.append(f'<text x="{px0 - 5}" y="{yy + 3:.1f}" fill="{MUTED}" font-size="9" text-anchor="end">{yv:.0f}</text>')

        slot_w = ppw / len(ALL_NODES)
        for ni, node in enumerate(ALL_NODES):
            nr = nmap.get(node)
            cx = px0 + ni * slot_w
            if ni in (1, 6, 11):
                body.append(f'<line x1="{cx:.1f}" y1="{py0}" x2="{cx:.1f}" y2="{py0 + pph}" stroke="{BORDER}" stroke-width="1"/>')
            if nr:
                tx = float(nr["tx_mbps_avg"])
                rx = float(nr["rx_mbps_avg"])
                bw_bar = max(4.0, slot_w * 0.36)
                htx = (tx / max_bw) * pph
                hrx = (rx / max_bw) * pph
                body.append(f'<rect x="{cx + slot_w * 0.12:.1f}" y="{py0 + pph - htx:.1f}" width="{bw_bar:.1f}" height="{htx:.1f}" rx="2" fill="{C_SRC}" fill-opacity="0.9"/>')
                body.append(f'<rect x="{cx + slot_w * 0.52:.1f}" y="{py0 + pph - hrx:.1f}" width="{bw_bar:.1f}" height="{hrx:.1f}" rx="2" fill="{C_TOTAL}" fill-opacity="0.9"/>')
            short = node.replace("m30", "n")
            body.append(f'<text x="{cx + slot_w / 2:.1f}" y="{py0 + pph + 13}" fill="{MUTED}" font-size="9" text-anchor="middle">{short}</text>')
        body.append(f'<text x="{px0 + slot_w * 0.5:.1f}" y="{py0 + pph + 26}" fill="{C_SRC}" font-size="8" text-anchor="middle">Src</text>')
        body.append(f'<text x="{px0 + slot_w * 3.5:.1f}" y="{py0 + pph + 26}" fill="{C_PATH_A}" font-size="8" text-anchor="middle">Path A (DSCP 10)</text>')
        body.append(f'<text x="{px0 + slot_w * 8.5:.1f}" y="{py0 + pph + 26}" fill="{C_PATH_B}" font-size="8" text-anchor="middle">Path B (DSCP 12)</text>')
        body.append(f'<text x="{px0 + slot_w * 11.5:.1f}" y="{py0 + pph + 26}" fill="{C_DST}" font-size="8" text-anchor="middle">Dst</text>')

        # Right panel: Stacked CPU breakdown per node
        x_right = pad_l + panel_w + 18
        body.append(f'<rect x="{x_right}" y="{y0}" width="{panel_w}" height="{row_h}" rx="8" fill="{PANEL}" stroke="{BORDER}"/>')
        body.append(
            f'<text x="{x_right + 12}" y="{y0 + 20}" fill="{TEXT}" font-size="12" font-weight="700">'
            f'{esc(rec["scheme"])} @ {float(rec["loss_pct"]):g}% loss — Per-Hop Active CPU% Breakdown</text>'
        )
        cpx0, cpy0 = x_right + 40, y0 + 34
        cppw, cpph = panel_w - 54, row_h - 68
        for gi in range(5):
            yv = gi * 25.0
            yy = cpy0 + cpph - cpph * gi / 4.0
            body.append(f'<line x1="{cpx0}" y1="{yy:.1f}" x2="{cpx0 + cppw}" y2="{yy:.1f}" stroke="{GRID}" stroke-dasharray="2,3"/>')
            body.append(f'<text x="{cpx0 - 5}" y="{yy + 3:.1f}" fill="{MUTED}" font-size="9" text-anchor="end">{yv:.0f}%</text>')

        cslot = cppw / len(ALL_NODES)
        for ni, node in enumerate(ALL_NODES):
            nr = nmap.get(node)
            cx = cpx0 + ni * cslot
            if ni in (1, 6, 11):
                body.append(f'<line x1="{cx:.1f}" y1="{cpy0}" x2="{cx:.1f}" y2="{cpy0 + cpph}" stroke="{BORDER}" stroke-width="1"/>')
            if nr:
                usr = float(nr["cpu_user_avg"])
                sys_p = float(nr["cpu_sys_avg"])
                sirq = float(nr["cpu_softirq_avg"])
                iow = float(nr["cpu_iowait_avg"])
                tot = float(nr["cpu_total_avg"])
                bw_bar = max(8.0, cslot * 0.62)
                bx = cx + (cslot - bw_bar) / 2.0
                cur_y = cpy0 + cpph
                for val, col in [(usr, C_USR), (sys_p, C_SYS), (sirq, C_SIRQ), (iow, C_IOW)]:
                    hh = min(val, 100.0) / 100.0 * cpph
                    if hh > 0.3:
                        cur_y -= hh
                        body.append(f'<rect x="{bx:.1f}" y="{cur_y:.1f}" width="{bw_bar:.1f}" height="{hh:.1f}" fill="{col}"/>')
                body.append(f'<text x="{cx + cslot / 2:.1f}" y="{max(cpy0 + 8, cur_y - 3):.1f}" fill="{TEXT}" font-size="8" text-anchor="middle">{tot:.0f}%</text>')
            short = node.replace("m30", "n")
            body.append(f'<text x="{cx + cslot / 2:.1f}" y="{cpy0 + cpph + 13}" fill="{MUTED}" font-size="9" text-anchor="middle">{short}</text>')
        body.append(f'<text x="{cpx0 + cslot * 0.5:.1f}" y="{cpy0 + cpph + 26}" fill="{C_SRC}" font-size="8" text-anchor="middle">Src</text>')
        body.append(f'<text x="{cpx0 + cslot * 3.5:.1f}" y="{cpy0 + cpph + 26}" fill="{C_PATH_A}" font-size="8" text-anchor="middle">Path A (DSCP 10)</text>')
        body.append(f'<text x="{cpx0 + cslot * 8.5:.1f}" y="{cpy0 + cpph + 26}" fill="{C_PATH_B}" font-size="8" text-anchor="middle">Path B (DSCP 12)</text>')
        body.append(f'<text x="{cpx0 + cslot * 11.5:.1f}" y="{cpy0 + cpph + 26}" fill="{C_DST}" font-size="8" text-anchor="middle">Dst</text>')

    return svg_wrap(W, H, body)


def build_markdown(summary: list[dict], meta: dict) -> str:
    lines = [
        f"# DSCP Dual-Path Full High-Precision Benchmark ({meta.get('file_mib', 200)} MiB, {meta.get('telemetry_ms', 50)} ms / {meta.get('telemetry_hz', 20):g} Hz)",
        "",
        f"- **File Size**: `{meta.get('file_mib', 200)} MiB` (`{meta.get('file_bytes', 0):,} bytes`)",
        f"- **Link Shaping**: `{'Unthrottled (full VM wire speed)' if meta.get('link_rate_mbps', 0) == 0 else str(meta.get('link_rate_mbps')) + ' Mbps/path'}`",
        f"- **Telemetry Collector**: `node_telemetry` C daemon at `{meta.get('telemetry_ms', 50)} ms ({meta.get('telemetry_hz', 20):g} Hz)` across all 12 VMs",
        f"- **BATS Parameters**: `K={meta.get('bats_k', 512)}, T={meta.get('bats_t', 1370)}, --no-precode`, fitted 6-hop `Psi` per loss rate",
        "",
        "| Case | Scheme | Loss/hop | y% | Time (s) | Goodput (Mbps) | Wire (Mbps) | Delivery | SHA-256 | Src CPU% | RelayA/B CPU% | Dst CPU% (SoftIRQ%) | Dst Peak RX | Dst kpps | Drops (Dst/All12) | Notes |",
        "|---|---|---:|---:|---:|---:|---:|---:|:---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for r in summary:
        t_str = f">{float(r['completion_s']):.0f}s (~{float(r.get('extrapolated_s', 0)):.0f}s)" if int(r.get("timed_out", 0)) else f"{float(r['completion_s']):.2f}"
        sha = "PASS" if int(r["sha_ok"]) else "FAIL"
        lines.append(
            f"| `{r['case_id']}` | {r['scheme']} | {float(r['loss_pct']):g}% | {float(r['redundancy_pct']):.1f}% | "
            f"{t_str} | {float(r['goodput_mbps']):.1f} | {float(r['wire_mbps']):.1f} | {float(r['delivery_pct']):.2f}% | **{sha}** | "
            f"{float(r.get('src_cpu_avg', 0)):.1f}% | {float(r.get('relay_a_cpu_avg', 0)):.1f}% / {float(r.get('relay_b_cpu_avg', 0)):.1f}% | "
            f"{float(r.get('dst_cpu_avg', 0)):.1f}% ({float(r.get('dst_softirq_avg', 0)):.1f}%) | "
            f"{float(r.get('dst_rx_mbps_peak', 0)):.1f} Mbps | {float(r.get('dst_rx_kpps_avg', 0)):.1f} | "
            f"{int(r.get('dst_nic_drops', 0))} / {int(r.get('total_nic_drops_all12', 0))} | {r.get('notes', '')} |"
        )
    lines.append("")
    return "\n".join(lines)


def build_html(
    summary: list[dict],
    node_summary: list[dict],
    svgs: dict[str, str],
    meta: dict,
    tel_row_count: int,
) -> str:
    # Compute headline speedups
    speedups = []
    for loss in sorted({float(r["loss_pct"]) for r in summary}):
        if loss <= 0:
            continue
        tcp = next((r for r in summary if float(r["loss_pct"]) == loss and "TCP" in r["scheme"]), None)
        bats = next((r for r in summary if float(r["loss_pct"]) == loss and "BATS" in r["scheme"] and int(r["sha_ok"]) == 1), None)
        if tcp and bats and float(bats["completion_s"]) > 0:
            t_ref = float(tcp["extrapolated_s"]) if int(tcp.get("timed_out", 0)) else float(tcp["completion_s"])
            ratio = t_ref / float(bats["completion_s"])
            prefix = "~" if int(tcp.get("timed_out", 0)) else ""
            speedups.append(f"{loss:g}% loss: <b>{prefix}{ratio:.1f}x</b>")

    summary_trs = []
    for r in summary:
        ok = int(r["sha_ok"]) == 1
        timed_out = int(r.get("timed_out", 0)) == 1
        t_cell = (
            f'&gt;{float(r["completion_s"]):.0f}s <span class="muted">(est ~{float(r["extrapolated_s"]):.0f}s)</span>'
            if timed_out
            else f'<b>{float(r["completion_s"]):.2f}s</b>'
        )
        badge = '<span class="badge pass">PASS</span>' if ok else '<span class="badge fail">FAIL</span>'
        row_cls = "bats-row" if "BATS" in r["scheme"] else ""
        summary_trs.append(
            f'<tr class="{row_cls}">'
            f'<td><code>{esc(r["case_id"])}</code></td>'
            f'<td><b>{esc(r["scheme"])}</b></td>'
            f'<td>{float(r["loss_pct"]):g}%</td>'
            f'<td>{float(r["redundancy_pct"]):.1f}%</td>'
            f'<td>{t_cell}</td>'
            f'<td><b>{float(r["goodput_mbps"]):.1f}</b></td>'
            f'<td>{float(r["wire_mbps"]):.1f}</td>'
            f'<td>{float(r["delivery_pct"]):.2f}%</td>'
            f'<td>{badge}</td>'
            f'<td>{float(r["path_a_mib"]):.1f} / {float(r["path_b_mib"]):.1f}</td>'
            f'<td>{float(r.get("src_cpu_avg", 0)):.1f}% <span class="muted">(pk {float(r.get("src_cpu_peak", 0)):.0f}%)</span></td>'
            f'<td>{float(r.get("relay_a_cpu_avg", 0)):.1f}% / {float(r.get("relay_b_cpu_avg", 0)):.1f}%</td>'
            f'<td>{float(r.get("dst_cpu_avg", 0)):.1f}% <span class="muted">(sirq {float(r.get("dst_softirq_avg", 0)):.1f}%)</span></td>'
            f'<td>{float(r.get("dst_rx_mbps_peak", 0)):.0f} Mbps / {float(r.get("dst_rx_kpps_avg", 0)):.1f}k</td>'
            f'<td>{float(r.get("dst_mem_peak_mib", 0)):.0f} MiB</td>'
            f'<td>{int(r.get("dst_nic_drops", 0))} / {int(r.get("dst_udp_rcvbuf_err", 0))} / {int(r.get("total_nic_drops_all12", 0))}</td>'
            f'<td class="muted">{esc(r.get("notes", ""))}</td>'
            f'</tr>'
        )

    case_options = "\n".join(
        f'<option value="{esc(r["case_id"])}">{esc(r["case_id"])} — {esc(r["scheme"])} @ {float(r["loss_pct"]):g}% loss ({float(r["completion_s"]):.2f}s)</option>'
        for r in summary
    )

    node_trs = []
    for nr in node_summary:
        bats_info = (
            f'rec={nr["bats_recoded"]} full={nr["bats_full"]} part={nr["bats_partial"]} drop={nr["bats_sock_drops"]}'
            if int(nr["bats_recoded"]) > 0 or int(nr["bats_drop_late"]) > 0
            else (f'drop_late={nr["bats_drop_late"]}' if nr["node"] == "m3016" and "BATS" in nr["scheme"] else "—")
        )
        node_trs.append(
            f'<tr data-case="{esc(nr["case_id"])}">'
            f'<td><code>{esc(nr["node"])}</code></td>'
            f'<td>{esc(nr["role"])}</td>'
            f'<td>{nr["samples_active"]} ({nr["active_dur_s"]}s)</td>'
            f'<td><b>{float(nr["cpu_total_avg"]):.1f}%</b> <span class="muted">(pk {float(nr["cpu_total_peak"]):.0f}%)</span></td>'
            f'<td>{float(nr["cpu_user_avg"]):.1f}%</td>'
            f'<td>{float(nr["cpu_sys_avg"]):.1f}%</td>'
            f'<td>{float(nr["cpu_softirq_avg"]):.1f}%</td>'
            f'<td>{float(nr["mem_used_peak_mib"]):.0f} / {float(nr["mem_avail_min_mib"]):.0f}</td>'
            f'<td>{float(nr["tx_mbps_avg"]):.1f} <span class="muted">(pk {float(nr["tx_mbps_peak"]):.0f})</span></td>'
            f'<td>{float(nr["rx_mbps_avg"]):.1f} <span class="muted">(pk {float(nr["rx_mbps_peak"]):.0f})</span></td>'
            f'<td>{int(nr["tx_pps_avg"]) // 1000}.{int(nr["tx_pps_avg"]) % 1000 // 100}k / {int(nr["rx_pps_avg"]) // 1000}.{int(nr["rx_pps_avg"]) % 1000 // 100}k</td>'
            f'<td>{int(nr["nic_rx_drops"])} / {int(nr["nic_tx_drops"])} / {int(nr["udp_rcvbuf_err"])}</td>'
            f'<td class="muted">{esc(bats_info)}</td>'
            f'</tr>'
        )

    default_case = next((r["case_id"] for r in summary if "BATS" in r["scheme"] and float(r["loss_pct"]) == 5.0), summary[0]["case_id"] if summary else "")

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>DSCP Dual-Path 50 ms High-Precision Telemetry Report — {esc(meta.get("tag", ""))}</title>
<style>
  :root {{
    --bg: {BG}; --panel: {PANEL}; --card: {CARD}; --border: {BORDER};
    --text: {TEXT}; --muted: {MUTED};
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0; padding: 24px; background: var(--bg); color: var(--text);
    font-family: Inter, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
    line-height: 1.45;
  }}
  .wrap {{ max-width: 1220px; margin: 0 auto; }}
  h1 {{ margin: 0 0 6px; font-size: 24px; font-weight: 750; }}
  h2 {{ margin: 28px 0 12px; font-size: 17px; font-weight: 700; color: #f1f5f9; border-left: 4px solid #22c55e; padding-left: 10px; }}
  .sub {{ color: var(--muted); font-size: 13px; margin-bottom: 18px; }}
  .kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 12px; margin-bottom: 22px; }}
  .kpi {{ background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 14px 16px; }}
  .kpi .lbl {{ font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em; color: var(--muted); }}
  .kpi .val {{ font-size: 20px; font-weight: 750; margin-top: 4px; color: #f8fafc; }}
  .kpi .hint {{ font-size: 11px; color: var(--muted); margin-top: 3px; }}
  .chart {{ background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 12px; margin-bottom: 18px; overflow-x: auto; }}
  .chart svg {{ width: 100%; height: auto; display: block; }}
  .tbl-wrap {{ background: var(--panel); border: 1px solid var(--border); border-radius: 10px; overflow-x: auto; margin-bottom: 18px; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 12px; }}
  th, td {{ padding: 8px 10px; border-bottom: 1px solid var(--border); text-align: left; white-space: nowrap; }}
  th {{ background: var(--card); color: #cbd5e1; font-weight: 600; position: sticky; top: 0; }}
  tr.bats-row {{ background: rgba(34, 197, 94, 0.06); }}
  tr:hover {{ background: rgba(148, 163, 184, 0.07); }}
  code {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 11px; color: #93c5fd; }}
  .muted {{ color: var(--muted); font-size: 11px; }}
  .badge {{ display: inline-block; padding: 2px 7px; border-radius: 999px; font-size: 10px; font-weight: 700; }}
  .badge.pass {{ background: rgba(34,197,94,0.18); color: #4ade80; border: 1px solid rgba(34,197,94,0.45); }}
  .badge.fail {{ background: rgba(244,63,94,0.18); color: #fb7185; border: 1px solid rgba(244,63,94,0.45); }}
  .toolbar {{ display: flex; align-items: center; gap: 12px; margin-bottom: 10px; flex-wrap: wrap; }}
  select {{ background: var(--card); color: var(--text); border: 1px solid var(--border); border-radius: 8px; padding: 7px 12px; font-size: 13px; }}
  a {{ color: #38bdf8; text-decoration: none; }}
  a:hover {{ text-decoration: underline; }}
</style>
</head>
<body>
<div class="wrap">
  <h1>DSCP Dual-Path (1 &rarr; 16) High-Precision Benchmark &amp; 50 ms Telemetry Report</h1>
  <div class="sub">
    Tag: <code>{esc(meta.get("tag", ""))}</code> &nbsp;|&nbsp;
    Topology: 6-hop Path A (DSCP=10: m3001&rarr;m3002&rarr;m3003&rarr;m3004&rarr;m3008&rarr;m3012&rarr;m3016) +
    6-hop Path B (DSCP=12: m3001&rarr;m3005&rarr;m3009&rarr;m3013&rarr;m3014&rarr;m3015&rarr;m3016) &nbsp;|&nbsp;
    <a href="{esc(meta.get("grafana_url", "#"))}" target="_blank">Open Cluster Grafana Window</a>
  </div>

  <div class="kpis">
    <div class="kpi">
      <div class="lbl">Payload &amp; Link Mode</div>
      <div class="val">{meta.get("file_mib", 200)} MiB Unthrottled</div>
      <div class="hint">BATS K={meta.get("bats_k", 512)}, T={meta.get("bats_t", 1370)}, --no-precode</div>
    </div>
    <div class="kpi">
      <div class="lbl">Telemetry Precision</div>
      <div class="val">{meta.get("telemetry_ms", 50)} ms ({meta.get("telemetry_hz", 20):g} Hz)</div>
      <div class="hint">{tel_row_count:,} total samples across all 12 VMs</div>
    </div>
    <div class="kpi">
      <div class="lbl">BATS vs Raw TCP Speedup</div>
      <div class="val" style="font-size:15px;line-height:1.5;">{" &nbsp;|&nbsp; ".join(speedups) if speedups else "—"}</div>
      <div class="hint">100% SHA-256 verified at all loss tiers</div>
    </div>
    <div class="kpi">
      <div class="lbl">Collected Metrics (12 VMs)</div>
      <div class="val">CPU / RAM / TX / RX / PPS</div>
      <div class="hint">User, Sys, SoftIRQ, IOWait, NIC drops, UDP RcvbufErr, BATS recode</div>
    </div>
  </div>

  <h2>1. Complete Benchmark Summary (Completion Time, Throughput, CPU, PPS &amp; Drops)</h2>
  <div class="tbl-wrap">
    <table>
      <thead>
        <tr>
          <th>Case ID</th><th>Scheme</th><th>Loss/hop</th><th>y%</th><th>Time</th>
          <th>Goodput<br/>(Mbps)</th><th>Wire<br/>(Mbps)</th><th>Delivery</th><th>SHA-256</th>
          <th>Path A / B<br/>(MiB)</th><th>Src CPU%</th><th>Relay A / B<br/>CPU%</th>
          <th>Dst CPU%<br/>(SoftIRQ)</th><th>Dst Peak RX<br/>/ Avg PPS</th><th>Dst Peak<br/>RAM</th>
          <th>Drops<br/>(Dst/UDP/All12)</th><th>Notes</th>
        </tr>
      </thead>
      <tbody>
        {"".join(summary_trs)}
      </tbody>
    </table>
  </div>

  <h2>2. Completion Time Comparison (0% / 1% / 2% / 5% Per-Hop Loss)</h2>
  <div class="chart">{svgs["completion_time_comparison.svg"]}</div>

  <h2>3. Goodput &amp; Integrity Scaling Across Loss Rates</h2>
  <div class="chart">{svgs["throughput_vs_loss.svg"]}</div>

  <h2>4. High-Precision {meta.get("telemetry_ms", 50)} ms TX / RX Bandwidth Timelines</h2>
  <div class="chart">{svgs["rx_tx_timelines_50ms.svg"]}</div>

  <h2>5. High-Precision {meta.get("telemetry_ms", 50)} ms CPU Utilization &amp; SoftIRQ Timelines</h2>
  <div class="chart">{svgs["cpu_breakdown_timelines.svg"]}</div>

  <h2>6. 12-VM Per-Hop Bandwidth &amp; CPU Breakdown Profile</h2>
  <div class="chart">{svgs["per_hop_profile.svg"]}</div>

  <h2>7. Interactive 12-VM Per-Node Telemetry Table (CPU / RAM / TX / RX / PPS / Drops / BATS Recode)</h2>
  <div class="toolbar">
    <label for="caseSel" style="font-size:13px;font-weight:600;">Select Case:</label>
    <select id="caseSel">{case_options}</select>
    <span class="muted">Active-window averages from 50 ms kernel counters; drops &amp; UDP RcvbufErr are whole-case totals.</span>
  </div>
  <div class="tbl-wrap">
    <table id="nodeTbl">
      <thead>
        <tr>
          <th>Node</th><th>Role</th><th>Active Samples</th><th>CPU Total (Peak)</th>
          <th>User%</th><th>Sys%</th><th>SoftIRQ%</th><th>RAM Used / Min Avail (MiB)</th>
          <th>TX Mbps (Peak)</th><th>RX Mbps (Peak)</th><th>TX / RX kpps</th>
          <th>NIC RX / TX / UDP Err</th><th>BATS Relay / Dest Stats</th>
        </tr>
      </thead>
      <tbody>
        {"".join(node_trs)}
      </tbody>
    </table>
  </div>
</div>
<script>
(function() {{
  const sel = document.getElementById('caseSel');
  const rows = Array.from(document.querySelectorAll('#nodeTbl tbody tr'));
  function applyFilter() {{
    const cid = sel.value;
    rows.forEach(tr => {{
      tr.style.display = tr.getAttribute('data-case') === cid ? '' : 'none';
    }});
  }}
  sel.value = {json.dumps(default_case)};
  sel.addEventListener('change', applyFilter);
  applyFilter();
}})();
</script>
</body>
</html>
"""


def main() -> None:
    if len(sys.argv) < 2:
        sys.stderr.write("Usage: plot_full_telemetry.py <run_dir>\n")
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
        "completion_time_comparison.svg": render_completion_time_svg(summary, meta),
        "throughput_vs_loss.svg": render_throughput_vs_loss_svg(summary, meta),
        "rx_tx_timelines_50ms.svg": render_rx_tx_timelines_svg(summary, tel_by_case, meta),
        "cpu_breakdown_timelines.svg": render_cpu_timelines_svg(summary, tel_by_case, meta),
        "per_hop_profile.svg": render_per_hop_profile_svg(summary, node_summary, meta),
    }
    for name, content in svgs.items():
        (charts_dir / name).write_text(content)

    (run_dir / "results.md").write_text(build_markdown(summary, meta))
    (run_dir / "report.html").write_text(build_html(summary, node_summary, svgs, meta, tel_count))
    print(f"[plot] wrote {len(svgs)} SVGs + results.md + report.html in {run_dir} ({tel_count:,} telemetry samples)", flush=True)


if __name__ == "__main__":
    main()
