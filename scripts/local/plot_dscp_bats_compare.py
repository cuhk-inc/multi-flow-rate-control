#!/usr/bin/env python3
"""Render presentation-ready SVG charts, Markdown table, and a Grafana-style HTML
report from run_dscp_bats_compare.py outputs (pure Python stdlib, zero deps).

Usage:
  python3 scripts/local/plot_dscp_bats_compare.py build/dscp_bats_compare/<tag>
"""

from __future__ import annotations

from collections import defaultdict
import csv
import html
import json
import math
import sys
from pathlib import Path


PATH_A_NODES = ["m3001", "m3002", "m3003", "m3004", "m3008", "m3012", "m3016"]
PATH_B_NODES = ["m3001", "m3005", "m3009", "m3013", "m3014", "m3015", "m3016"]

SCHEME_COLOR = {
    "Raw TCP": "#3b82f6",
    "Raw UDP": "#f59e0b",
    "BATS (y=12.5%)": "#10b981",
    "BATS (y=25.0%)": "#8b5cf6",
    "BATS (y=37.5%)": "#ec4899",
}


def scheme_color(name: str) -> str:
    if name in SCHEME_COLOR:
        return SCHEME_COLOR[name]
    if name.startswith("BATS"):
        return "#10b981"
    return "#64748b"


def esc(s: str) -> str:
    return html.escape(str(s), quote=True)


def make_completion_svg(rows: list[dict], meta: dict) -> str:
    """Two-panel bar chart: Completion Time (s) & Effective Goodput (Mbps) for 0% vs n% loss."""
    loss_groups = sorted({float(r["loss_pct"]) for r in rows})
    if not loss_groups:
        return '<svg xmlns="http://www.w3.org/2000/svg" width="800" height="200"></svg>'

    width = 1040
    cols = min(2, len(loss_groups))
    n_rows = math.ceil(len(loss_groups) / cols)
    pad_t = 58
    pad_b = 46
    pad_l = 64
    pad_r = 28
    gap_x = 64
    gap_y = 72
    plot_h = 260
    height = pad_t + n_rows * plot_h + (n_rows - 1) * gap_y + pad_b + 30
    panel_w = (width - pad_l - pad_r - gap_x * (cols - 1)) / cols

    cap_txt = (
        f'{meta.get("link_rate_mbps")} Mbps/Path'
        if meta.get("link_rate_mbps", 0)
        else "Unthrottled (No Rate Limit)"
    )
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="#0f172a" rx="10"/>',
        f'<text x="{width / 2:.1f}" y="28" text-anchor="middle" font-family="system-ui,sans-serif" '
        f'font-size="16" font-weight="700" fill="#f8fafc">'
        f'DSCP Dual-Path (1 → 16, {cap_txt}) — Completion Time Comparison '
        f'({meta.get("file_bytes", 0) / (1024 * 1024):.0f} MiB File)</text>',
    ]

    for pi, loss in enumerate(loss_groups):
        grows = [r for r in rows if float(r["loss_pct"]) == loss]
        col_i = pi % cols
        row_i = pi // cols
        x0 = pad_l + col_i * (panel_w + gap_x)
        y0 = pad_t + row_i * (plot_h + gap_y)
        max_t = max((float(r["completion_s"]) for r in grows), default=1.0)
        # Nice ceiling for Y-axis
        ymax = max(1.0, math.ceil(max_t * 1.25))
        e2e_loss = (1.0 - (1.0 - loss / 100.0) ** 6) * 100.0
        lbl_letter = chr(ord("a") + pi)
        subtitle = (
            f"{lbl_letter}) No Loss (0% per hop)"
            if loss == 0.0
            else f"{lbl_letter}) {loss:g}% Per-Hop Loss (~{e2e_loss:.2f}% E2E over 6 hops)"
        )
        parts.append(
            f'<text x="{x0 + panel_w / 2:.1f}" y="{y0 - 10}" text-anchor="middle" '
            f'font-family="system-ui,sans-serif" font-size="13" font-weight="600" fill="#cbd5e1">'
            f'{esc(subtitle)}</text>'
        )
        parts.append(
            f'<rect x="{x0:.1f}" y="{y0}" width="{panel_w:.1f}" height="{plot_h}" '
            f'fill="#1e293b" stroke="#334155" rx="6"/>'
        )
        # Horizontal grid lines
        for k in range(5):
            yv = ymax * k / 4.0
            yy = y0 + plot_h - (yv / ymax) * plot_h
            parts.append(
                f'<line x1="{x0:.1f}" y1="{yy:.1f}" x2="{x0 + panel_w:.1f}" y2="{yy:.1f}" '
                f'stroke="#334155" stroke-dasharray="3,3"/>'
            )
            parts.append(
                f'<text x="{x0 - 8:.1f}" y="{yy + 4:.1f}" text-anchor="end" '
                f'font-family="system-ui,sans-serif" font-size="10" fill="#94a3b8">{yv:.1f}s</text>'
            )

        n = len(grows)
        slot_w = panel_w / max(n, 1)
        bar_w = min(64.0, slot_w * 0.56)
        for bi, r in enumerate(grows):
            val = float(r["completion_s"])
            bh = (val / ymax) * plot_h
            bx = x0 + bi * slot_w + (slot_w - bar_w) / 2.0
            by = y0 + plot_h - bh
            col = scheme_color(r["scheme"])
            ok = int(r["sha_ok"]) == 1
            dash = "" if ok else ' stroke="#ef4444" stroke-width="2" stroke-dasharray="5,3" fill-opacity="0.45"'
            parts.append(
                f'<rect x="{bx:.1f}" y="{by:.1f}" width="{bar_w:.1f}" height="{max(bh, 2.0):.1f}" '
                f'fill="{col}" rx="4"{dash}/>'
            )
            # Top label: time + goodput / status
            top_lbl = f'{val:.2f}s'
            sub_lbl = (
                f'{float(r["goodput_mbps"]):.0f} Mbps'
                if ok
                else f'FAIL ({float(r["delivery_pct"]):.1f}%)'
            )
            sub_col = "#e2e8f0" if ok else "#fca5a5"
            parts.append(
                f'<text x="{bx + bar_w / 2:.1f}" y="{max(by - 18, y0 + 14):.1f}" text-anchor="middle" '
                f'font-family="system-ui,sans-serif" font-size="11" font-weight="700" fill="#f8fafc">{esc(top_lbl)}</text>'
            )
            parts.append(
                f'<text x="{bx + bar_w / 2:.1f}" y="{max(by - 5, y0 + 26):.1f}" text-anchor="middle" '
                f'font-family="system-ui,sans-serif" font-size="10" font-weight="600" fill="{sub_col}">{esc(sub_lbl)}</text>'
            )
            # X label
            parts.append(
                f'<text x="{bx + bar_w / 2:.1f}" y="{y0 + plot_h + 18:.1f}" text-anchor="middle" '
                f'font-family="system-ui,sans-serif" font-size="11" font-weight="600" fill="#e2e8f0">'
                f'{esc(r["scheme"])}</text>'
            )
            util_lbl = (
                f'Util {float(r["util_pct"]):.0f}%'
                if meta.get("link_rate_mbps", 0)
                else f'Wire {float(r["wire_mbps"]):.0f}M'
            )
            parts.append(
                f'<text x="{bx + bar_w / 2:.1f}" y="{y0 + plot_h + 33:.1f}" text-anchor="middle" '
                f'font-family="system-ui,sans-serif" font-size="10" fill="#94a3b8">{esc(util_lbl)}</text>'
            )

    parts.append(
        f'<text x="{width / 2:.1f}" y="{height - 14}" text-anchor="middle" '
        f'font-family="system-ui,sans-serif" font-size="11" fill="#94a3b8">'
        f'Lower completion time is better. Dashed red border = SHA-256 verification failed (incomplete transfer). '
        f'BATS redundancy y% = (8 * N_batches / K - 1) * 100%.</text>'
    )
    parts.append("</svg>")
    return "\n".join(parts)


def make_timeline_svg(rows: list[dict], ts_by_case: dict[str, list[dict]], meta: dict) -> str:
    """Grafana-style grid of m3016 dual-path bandwidth utilization timelines per case."""
    if not rows:
        return '<svg xmlns="http://www.w3.org/2000/svg" width="800" height="200"></svg>'

    link_cap = float(meta.get("link_rate_mbps", 0) or 0)
    agg_cap = link_cap * 2.0
    cols = 2
    n_rows = math.ceil(len(rows) / cols)
    card_w = 500
    card_h = 225
    gap_x = 20
    gap_y = 20
    pad_x = 20
    pad_t = 54
    pad_b = 28
    width = pad_x * 2 + cols * card_w + (cols - 1) * gap_x
    height = pad_t + n_rows * card_h + (n_rows - 1) * gap_y + pad_b

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="#0f172a" rx="10"/>',
        f'<text x="{width / 2:.1f}" y="26" text-anchor="middle" font-family="system-ui,sans-serif" '
        f'font-size="15" font-weight="700" fill="#f8fafc">'
        f'Bandwidth Utilization Timeline at Destination m3016 (0.5s Sampling, Path A vs Path B vs Aggregate)</text>',
        # Legend
        f'<g font-family="system-ui,sans-serif" font-size="11" fill="#cbd5e1">'
        f'<rect x="{width / 2 - 250:.1f}" y="35" width="12" height="3" fill="#38bdf8"/>'
        f'<text x="{width / 2 - 233:.1f}" y="40">Path A (enp6s20, DSCP=10)</text>'
        f'<rect x="{width / 2 - 60:.1f}" y="35" width="12" height="3" fill="#34d399"/>'
        f'<text x="{width / 2 - 43:.1f}" y="40">Path B (enp6s21, DSCP=12)</text>'
        f'<rect x="{width / 2 + 125:.1f}" y="35" width="12" height="3" fill="#c084fc"/>'
        f'<text x="{width / 2 + 142:.1f}" y="40">Total (A + B)</text></g>',
    ]

    for idx, r in enumerate(rows):
        cid = r["case_id"]
        col_i = idx % cols
        row_i = idx // cols
        cx = pad_x + col_i * (card_w + gap_x)
        cy = pad_t + row_i * (card_h + gap_y)

        parts.append(
            f'<rect x="{cx}" y="{cy}" width="{card_w}" height="{card_h}" '
            f'fill="#1e293b" stroke="#334155" rx="8"/>'
        )
        ok_badge = "PASS" if int(r["sha_ok"]) == 1 else f"FAIL {float(r['delivery_pct']):.1f}%"
        badge_col = "#10b981" if int(r["sha_ok"]) == 1 else "#ef4444"
        title = f"{r['scheme']} | {float(r['loss_pct']):g}% loss/hop | {float(r['completion_s']):.2f}s"
        parts.append(
            f'<text x="{cx + 12}" y="{cy + 20}" font-family="system-ui,sans-serif" '
            f'font-size="12" font-weight="700" fill="#f8fafc">{esc(title)}</text>'
        )
        parts.append(
            f'<text x="{cx + card_w - 12}" y="{cy + 20}" text-anchor="end" '
            f'font-family="system-ui,sans-serif" font-size="11" font-weight="700" fill="{badge_col}">{esc(ok_badge)}</text>'
        )

        # Inner plot box
        px = cx + 48
        py = cy + 32
        pw = card_w - 64
        ph = card_h - 62

        pts = [p for p in ts_by_case.get(cid, []) if p["node"] == "m3016"]
        pts.sort(key=lambda p: float(p["t_rel_s"]))
        if not pts:
            parts.append(
                f'<text x="{px + pw / 2:.1f}" y="{py + ph / 2:.1f}" text-anchor="middle" '
                f'font-family="system-ui,sans-serif" font-size="11" fill="#64748b">no telemetry</text>'
            )
            continue

        tmax = max(float(pts[-1]["t_rel_s"]), 1.0)
        peak_val = max(
            max(float(p["enp6s20_rx_mbps"]) + float(p["enp6s21_rx_mbps"]) for p in pts),
            agg_cap * 1.05 if agg_cap > 0 else 100.0,
        )
        ymax = math.ceil(peak_val / 100.0) * 100.0

        # Grid + capacity lines
        for g in range(5):
            yv = ymax * g / 4.0
            yy = py + ph - (yv / ymax) * ph
            parts.append(
                f'<line x1="{px}" y1="{yy:.1f}" x2="{px + pw}" y2="{yy:.1f}" '
                f'stroke="#334155" stroke-width="0.8"/>'
            )
            parts.append(
                f'<text x="{px - 6}" y="{yy + 3:.1f}" text-anchor="end" '
                f'font-family="system-ui,sans-serif" font-size="9" fill="#94a3b8">{int(yv)}</text>'
            )

        # Reference dashed lines when link cap is active
        if link_cap > 0:
            for ref_v, ref_c in [(link_cap, "#475569"), (agg_cap, "#64748b")]:
                if ref_v <= ymax:
                    ry = py + ph - (ref_v / ymax) * ph
                    parts.append(
                        f'<line x1="{px}" y1="{ry:.1f}" x2="{px + pw}" y2="{ry:.1f}" '
                        f'stroke="{ref_c}" stroke-dasharray="4,3" stroke-width="1"/>'
                    )

        def poly(vals: list[tuple[float, float]], color: str, sw: float) -> str:
            coords = " ".join(
                f"{px + (t / tmax) * pw:.1f},{py + ph - (min(v, ymax) / ymax) * ph:.1f}"
                for t, v in vals
            )
            return f'<polyline fill="none" stroke="{color}" stroke-width="{sw}" points="{coords}"/>'

        pa = [(float(p["t_rel_s"]), float(p["enp6s20_rx_mbps"])) for p in pts]
        pb = [(float(p["t_rel_s"]), float(p["enp6s21_rx_mbps"])) for p in pts]
        pt = [(float(p["t_rel_s"]), float(p["enp6s20_rx_mbps"]) + float(p["enp6s21_rx_mbps"])) for p in pts]

        parts.append(poly(pa, "#38bdf8", 1.7))
        parts.append(poly(pb, "#34d399", 1.7))
        parts.append(poly(pt, "#c084fc", 2.1))

        # X axis labels
        for g in range(5):
            tv = tmax * g / 4.0
            xx = px + (tv / tmax) * pw
            parts.append(
                f'<text x="{xx:.1f}" y="{py + ph + 14}" text-anchor="middle" '
                f'font-family="system-ui,sans-serif" font-size="9" fill="#94a3b8">{tv:.1f}s</text>'
            )
        avg_txt = (
            f'Avg wire: {float(r["wire_mbps"]):.0f} Mbps ({float(r["util_pct"]):.0f}% util)'
            if link_cap > 0
            else f'Avg wire: {float(r["wire_mbps"]):.0f} Mbps'
        )
        parts.append(
            f'<text x="{px + pw - 2}" y="{py + 12}" text-anchor="end" '
            f'font-family="system-ui,sans-serif" font-size="10" fill="#cbd5e1">'
            f'{esc(avg_txt)}</text>'
        )

    parts.append("</svg>")
    return "\n".join(parts)


def make_per_hop_svg(rows: list[dict], ts_by_case: dict[str, list[dict]], meta: dict) -> str:
    """Per-hop active TX/RX rate along Path A and Path B (mirrors Grafana Path 1 & Path 2 rows)."""
    # Show key lossy cases vs 0% baseline
    width = 1040
    height = 380
    pad_l, pad_r, pad_t, pad_b = 64, 24, 58, 62
    gap = 48
    panel_w = (width - pad_l - pad_r - gap) / 2.0
    plot_h = height - pad_t - pad_b
    link_cap = float(meta.get("link_rate_mbps", 0) or 0)
    # Compute dynamic ymax from actual hop values when unthrottled
    peak_hop = max(link_cap * 1.2, 600.0)
    for r in rows:
        for path_key, nodes in [("A", PATH_A_NODES), ("B", PATH_B_NODES)]:
            for node in nodes:
                pts = [p for p in ts_by_case.get(r["case_id"], []) if p["node"] == node]
                for p in pts:
                    v = (
                        float(p["enp6s19_tx_mbps"]) / 2.0
                        if node == "m3001"
                        else float(p["enp6s20_rx_mbps"] if path_key == "A" else p["enp6s21_rx_mbps"])
                        if node == "m3016"
                        else float(p["enp6s19_tx_mbps"])
                    )
                    if v > peak_hop:
                        peak_hop = v
    ymax = math.ceil(peak_hop * 1.1 / 200.0) * 200.0

    def active_hop_mbps(case_id: str, node: str, path: str) -> float:
        pts = [p for p in ts_by_case.get(case_id, []) if p["node"] == node]
        vals = []
        for p in pts:
            if node == "m3001":
                v = float(p["enp6s19_tx_mbps"]) / 2.0
            elif node == "m3016":
                v = float(p["enp6s20_rx_mbps"] if path == "A" else p["enp6s21_rx_mbps"])
            else:
                v = float(p["enp6s19_tx_mbps"])
            if v > 5.0:
                vals.append(v)
        return sum(vals) / len(vals) if vals else 0.0

    # Pick up to 4 representative cases (0% TCP, 0% best BATS, loss TCP, loss best BATS)
    chosen: list[tuple[str, dict, str]] = []
    palette = ["#3b82f6", "#10b981", "#ef4444", "#a855f7", "#f59e0b", "#06b6d4"]
    for idx, r in enumerate(rows):
        if r["scheme"] == "Raw UDP":
            continue
        chosen.append((f"{r['scheme']} ({float(r['loss_pct']):g}%)", r, palette[len(chosen) % len(palette)]))

    cap_label = f"Link Cap {int(link_cap)} Mbps/Path" if link_cap > 0 else "Unthrottled (No Rate Limit)"
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="#0f172a" rx="10"/>',
        f'<text x="{width / 2:.1f}" y="26" text-anchor="middle" font-family="system-ui,sans-serif" '
        f'font-size="15" font-weight="700" fill="#f8fafc">'
        f'Per-Hop Active Bandwidth Along Path A (XY) and Path B (YX) — {cap_label}</text>',
    ]

    # Legend
    lx = 60
    for label, _, col in chosen:
        parts.append(f'<rect x="{lx}" y="36" width="12" height="3" fill="{col}"/>')
        parts.append(
            f'<text x="{lx + 16}" y="41" font-family="system-ui,sans-serif" font-size="10" fill="#cbd5e1">{esc(label)}</text>'
        )
        lx += max(125, len(label) * 7 + 28)

    for pi, (path_key, nodes, title) in enumerate([
        ("A", PATH_A_NODES, "Path A (DSCP=10 / XY): m3001 → m3002 → m3003 → m3004 → m3008 → m3012 → m3016"),
        ("B", PATH_B_NODES, "Path B (DSCP=12 / YX): m3001 → m3005 → m3009 → m3013 → m3014 → m3015 → m3016"),
    ]):
        x0 = pad_l + pi * (panel_w + gap)
        y0 = pad_t
        parts.append(
            f'<text x="{x0 + panel_w / 2:.1f}" y="{y0 - 6}" text-anchor="middle" '
            f'font-family="system-ui,sans-serif" font-size="11" font-weight="600" fill="#cbd5e1">{esc(title)}</text>'
        )
        parts.append(
            f'<rect x="{x0:.1f}" y="{y0}" width="{panel_w:.1f}" height="{plot_h}" '
            f'fill="#1e293b" stroke="#334155" rx="6"/>'
        )
        for g in range(5):
            yv = ymax * g / 4.0
            yy = y0 + plot_h - (yv / ymax) * plot_h
            parts.append(
                f'<line x1="{x0:.1f}" y1="{yy:.1f}" x2="{x0 + panel_w:.1f}" y2="{yy:.1f}" '
                f'stroke="#334155" stroke-dasharray="3,3"/>'
            )
            parts.append(
                f'<text x="{x0 - 8:.1f}" y="{yy + 4:.1f}" text-anchor="end" '
                f'font-family="system-ui,sans-serif" font-size="10" fill="#94a3b8">{int(yv)}</text>'
            )
        if link_cap > 0:
            ry = y0 + plot_h - (link_cap / ymax) * plot_h
            parts.append(
                f'<line x1="{x0:.1f}" y1="{ry:.1f}" x2="{x0 + panel_w:.1f}" y2="{ry:.1f}" '
                f'stroke="#94a3b8" stroke-dasharray="5,3" stroke-width="1.2"/>'
            )
        step = panel_w / (len(nodes) - 1)
        for ni, node in enumerate(nodes):
            xx = x0 + ni * step
            parts.append(
                f'<text x="{xx:.1f}" y="{y0 + plot_h + 18}" text-anchor="middle" '
                f'font-family="system-ui,sans-serif" font-size="10" fill="#cbd5e1">{node}</text>'
            )
        for _, r, col in chosen:
            pts = []
            for ni, node in enumerate(nodes):
                v = active_hop_mbps(r["case_id"], node, path_key)
                xx = x0 + ni * step
                yy = y0 + plot_h - (min(v, ymax) / ymax) * plot_h
                pts.append((xx, yy))
            coords = " ".join(f"{x:.1f},{y:.1f}" for x, y in pts)
            parts.append(f'<polyline fill="none" stroke="{col}" stroke-width="2.2" points="{coords}"/>')
            for x, y in pts:
                parts.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3.2" fill="{col}"/>')

    parts.append("</svg>")
    return "\n".join(parts)


def build_markdown(rows: list[dict], meta: dict) -> str:
    file_mib = meta.get("file_bytes", 0) / (1024.0 * 1024.0)
    cap_txt = f"{meta.get('link_rate_mbps')} Mbps/Path" if meta.get("link_rate_mbps", 0) else "Unthrottled"
    has_cap = bool(meta.get("link_rate_mbps", 0))
    wire_hdr = "Wire Rate (Util%)" if has_cap else "Wire Rate"
    lines = [
        f"# DSCP Dual-Path (1 → 16) File Transfer Benchmark ({file_mib:.0f} MiB, {cap_txt})",
        "",
        "- **Path A (DSCP=10 / XY)**: `m3001 → m3002 → m3003 → m3004 → m3008 → m3012 → m3016 (enp6s20)`",
        "- **Path B (DSCP=12 / YX)**: `m3001 → m3005 → m3009 → m3013 → m3014 → m3015 → m3016 (enp6s21)`",
        f"- **BATS Parameters**: `K={meta.get('bats_k', 128)}`, `T={meta.get('bats_t', 1370)}`, redundancy `y% = (8 * N_batches / K - 1) * 100%`",
        f"- **Grafana Window**: {meta.get('grafana_url', '')}",
        "",
        f"| Case | Scheme | Per-Hop Loss | Redundancy `y%` | Completion Time | Goodput | {wire_hdr} | Path A / B RX | Delivery | SHA-256 | Notes |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|",
    ]
    for r in rows:
        sha = "PASS" if int(r["sha_ok"]) == 1 else "**FAIL**"
        wire_cell = (
            f"{float(r['wire_mbps']):.1f} Mbps ({float(r['util_pct']):.1f}%)"
            if has_cap
            else f"{float(r['wire_mbps']):.1f} Mbps"
        )
        lines.append(
            f"| `{r['case_id']}` | {r['scheme']} | {float(r['loss_pct']):g}% | "
            f"{float(r['redundancy_pct']):.1f}% | **{float(r['completion_s']):.2f} s** | "
            f"{float(r['goodput_mbps']):.1f} Mbps | {wire_cell} | "
            f"{float(r['path_a_mib']):.1f} / {float(r['path_b_mib']):.1f} MiB | "
            f"{float(r['delivery_pct']):.2f}% | {sha} | {r['notes']} |"
        )
    lines.extend(
        [
            "",
            "## Generated Charts",
            "- `charts/completion_time.svg`",
            "- `charts/bandwidth_utilization_timeline.svg`",
            "- `charts/per_hop_bandwidth.svg`",
            "- `report.html` (self-contained Grafana-style dashboard)",
        ]
    )
    return "\n".join(lines) + "\n"


def build_html(rows: list[dict], meta: dict, svg_comp: str, svg_tl: str, svg_hop: str) -> str:
    file_mib = meta.get("file_bytes", 0) / (1024.0 * 1024.0)
    cap_html = (
        f"<b>{meta.get('link_rate_mbps')} Mbps/path ({meta.get('link_rate_mbps', 0) * 2} Mbps aggregate)</b>"
        if meta.get("link_rate_mbps", 0)
        else "<b>Unthrottled (No tc Rate Limit)</b>"
    )
    has_cap = bool(meta.get("link_rate_mbps", 0))
    tr_html = []
    for r in rows:
        ok = int(r["sha_ok"]) == 1
        badge = '<span class="ok">PASS</span>' if ok else '<span class="fail">FAIL</span>'
        wire_td = (
            f"{float(r['wire_mbps']):.1f} Mbps ({float(r['util_pct']):.1f}%)"
            if has_cap
            else f"{float(r['wire_mbps']):.1f} Mbps"
        )
        tr_html.append(
            f"<tr><td><code>{esc(r['case_id'])}</code></td><td><b>{esc(r['scheme'])}</b></td>"
            f"<td>{float(r['loss_pct']):g}%</td><td>{float(r['redundancy_pct']):.1f}%</td>"
            f"<td><b>{float(r['completion_s']):.2f} s</b></td>"
            f"<td>{float(r['goodput_mbps']):.1f} Mbps</td>"
            f"<td>{wire_td}</td>"
            f"<td>{float(r['path_a_mib']):.1f} / {float(r['path_b_mib']):.1f} MiB</td>"
            f"<td>{float(r['delivery_pct']):.2f}%</td><td>{badge}</td>"
            f"<td>{esc(r['notes'])}</td></tr>"
        )
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>BATS Dual-Path (1→16) Benchmark Report</title>
<style>
  body {{ margin: 0; padding: 24px; background: #020617; color: #e2e8f0; font-family: system-ui, -apple-system, sans-serif; }}
  .wrap {{ max-width: 1120px; margin: 0 auto; }}
  h1 {{ font-size: 22px; margin: 0 0 6px; color: #f8fafc; }}
  .sub {{ color: #94a3b8; font-size: 13px; margin-bottom: 20px; }}
  .sub a {{ color: #38bdf8; }}
  .card {{ background: #0f172a; border: 1px solid #1e293b; border-radius: 10px; padding: 16px; margin-bottom: 20px; overflow-x: auto; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ padding: 8px 10px; border-bottom: 1px solid #1e293b; text-align: left; white-space: nowrap; }}
  th {{ color: #94a3b8; font-weight: 600; background: #0b1220; }}
  .ok {{ background: #064e3b; color: #6ee7b7; padding: 2px 8px; border-radius: 99px; font-weight: 700; font-size: 11px; }}
  .fail {{ background: #7f1d1d; color: #fca5a5; padding: 2px 8px; border-radius: 99px; font-weight: 700; font-size: 11px; }}
  svg {{ max-width: 100%; height: auto; display: block; margin: 0 auto; }}
</style>
</head>
<body>
<div class="wrap">
  <h1>DSCP Dual-Path (1 → 16) File Transfer Benchmark: Raw TCP / Raw UDP vs BATS</h1>
  <div class="sub">
    File: <b>{file_mib:.0f} MiB</b> &middot; Link: {cap_html} &middot;
    Path A (DSCP 10): m3001→m3002→m3003→m3004→m3008→m3012→m3016 &middot;
    Path B (DSCP 12): m3001→m3005→m3009→m3013→m3014→m3015→m3016
    <br/>Grafana live window: <a href="{esc(meta.get('grafana_url', '#'))}" target="_blank">{esc(meta.get('grafana_url', ''))}</a>
  </div>
  <div class="card">
    <table>
      <thead>
        <tr><th>Case</th><th>Scheme</th><th>Loss/Hop</th><th>Redundancy y%</th><th>Completion</th><th>Goodput</th><th>{'Wire (Util%)' if has_cap else 'Wire Rate'}</th><th>Path A / B RX</th><th>Delivery</th><th>SHA-256</th><th>Notes</th></tr>
      </thead>
      <tbody>{''.join(tr_html)}</tbody>
    </table>
  </div>
  <div class="card">{svg_comp}</div>
  <div class="card">{svg_tl}</div>
  <div class="card">{svg_hop}</div>
</div>
</body>
</html>
"""


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("usage: plot_dscp_bats_compare.py RESULT_DIR")
    out_dir = Path(sys.argv[1])
    charts_dir = out_dir / "charts"
    charts_dir.mkdir(parents=True, exist_ok=True)

    meta = json.loads((out_dir / "meta.json").read_text()) if (out_dir / "meta.json").is_file() else {}
    rows: list[dict] = []
    if (out_dir / "summary.csv").is_file():
        with open(out_dir / "summary.csv", newline="") as f:
            rows = list(csv.DictReader(f))

    ts_by_case: dict[str, list[dict]] = defaultdict(list)
    if (out_dir / "nic_timeseries.csv").is_file():
        with open(out_dir / "nic_timeseries.csv", newline="") as f:
            for r in csv.DictReader(f):
                ts_by_case[r["case_id"]].append(r)

    svg_comp = make_completion_svg(rows, meta)
    svg_tl = make_timeline_svg(rows, ts_by_case, meta)
    svg_hop = make_per_hop_svg(rows, ts_by_case, meta)

    (charts_dir / "completion_time.svg").write_text(svg_comp)
    (charts_dir / "bandwidth_utilization_timeline.svg").write_text(svg_tl)
    (charts_dir / "per_hop_bandwidth.svg").write_text(svg_hop)
    (out_dir / "results.md").write_text(build_markdown(rows, meta))
    (out_dir / "report.html").write_text(build_html(rows, meta, svg_comp, svg_tl, svg_hop))
    print(f"wrote charts & report under {out_dir}")


if __name__ == "__main__":
    main()
