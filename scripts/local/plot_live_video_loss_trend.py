#!/usr/bin/env python3
"""Generate publication-grade SVG charts, results.md, and report.html for
the Live Video 0% -> 5% Per-Hop Loss Trend Benchmark (Single-Path vs Dual-Path
Case 1 [All Paths Vary] vs Case 2 [Path 1 Only Varies]).

Pure Python stdlib (no matplotlib dependency).
"""

from __future__ import annotations

import csv
import html
import json
import sys
from pathlib import Path

SERIES_META = [
    ("single", "Single-Path (Path A: 0%->5%)", "#dc2626", "circle"),
    ("dual_case1_all", "Dual-Path Case 1 (All Paths: 0%->5%)", "#d97706", "square"),
    ("dual_case2_one", "Dual-Path Case 2 (Path 1: 0%->5%, Path 2: 0%)", "#16a34a", "diamond"),
]


def esc(s: str) -> str:
    return html.escape(str(s), quote=True)


def marker_svg(shape: str, x: float, y: float, color: str, r: float = 5.0) -> str:
    if shape == "square":
        return f'<rect x="{x - r:.1f}" y="{y - r:.1f}" width="{2*r:.1f}" height="{2*r:.1f}" fill="{color}" stroke="#fff" stroke-width="1.5"/>'
    if shape == "diamond":
        pts = f"{x:.1f},{y - r - 1:.1f} {x + r + 1:.1f},{y:.1f} {x:.1f},{y + r + 1:.1f} {x - r - 1:.1f},{y:.1f}"
        return f'<polygon points="{pts}" fill="{color}" stroke="#fff" stroke-width="1.5"/>'
    return f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r:.1f}" fill="{color}" stroke="#fff" stroke-width="1.5"/>'


def draw_line_panel(
    svg: list[str],
    x0: float,
    y0: float,
    pw: float,
    ph: float,
    title: str,
    y_label: str,
    losses: list[float],
    series_data: dict[str, list[float]],
    y_min: float,
    y_max: float,
    y_ticks: list[float],
    y_fmt: str = "{:.0f}",
    ref_line: tuple[float, str] | None = None,
    annotate: bool = True,
) -> None:
    svg.append(f'<text x="{x0 + pw/2:.1f}" y="{y0 - 16:.1f}" text-anchor="middle" font-size="14" font-weight="700" fill="#0f172a">{esc(title)}</text>')
    svg.append(f'<rect x="{x0:.1f}" y="{y0:.1f}" width="{pw:.1f}" height="{ph:.1f}" fill="#f8fafc" stroke="#cbd5e1" stroke-width="1"/>')

    def sx(l: float) -> float:
        lo, hi = min(losses), max(losses)
        if hi == lo:
            return x0 + pw / 2.0
        return x0 + 28.0 + (pw - 56.0) * (l - lo) / (hi - lo)

    def sy(v: float) -> float:
        v = max(y_min, min(y_max, v))
        return y0 + ph - (ph * (v - y_min) / (y_max - y_min if y_max > y_min else 1.0))

    for yt in y_ticks:
        yy = sy(yt)
        svg.append(f'<line x1="{x0:.1f}" y1="{yy:.1f}" x2="{x0 + pw:.1f}" y2="{yy:.1f}" stroke="#e2e8f0" stroke-width="1"/>')
        svg.append(f'<text x="{x0 - 8:.1f}" y="{yy + 4:.1f}" text-anchor="end" font-size="11" fill="#475569">{esc(y_fmt.format(yt))}</text>')

    for l in losses:
        xx = sx(l)
        svg.append(f'<line x1="{xx:.1f}" y1="{y0:.1f}" x2="{xx:.1f}" y2="{y0 + ph:.1f}" stroke="#f1f5f9" stroke-width="1"/>')
        e2e = (1.0 - (1.0 - l / 100.0) ** 6) * 100.0
        svg.append(f'<text x="{xx:.1f}" y="{y0 + ph + 18:.1f}" text-anchor="middle" font-size="11" font-weight="600" fill="#1e293b">{l:g}%</text>')
        svg.append(f'<text x="{xx:.1f}" y="{y0 + ph + 32:.1f}" text-anchor="middle" font-size="9.5" fill="#64748b">({e2e:.1f}% E2E)</text>')

    svg.append(f'<text x="{x0 + pw/2:.1f}" y="{y0 + ph + 50:.1f}" text-anchor="middle" font-size="12" font-weight="600" fill="#334155">Per-Hop Packet Loss Rate (6 Hops / Path)</text>')
    svg.append(f'<text x="{x0 - 48:.1f}" y="{y0 + ph/2:.1f}" text-anchor="middle" font-size="12" font-weight="600" fill="#334155" transform="rotate(-90 {x0 - 48:.1f} {y0 + ph/2:.1f})">{esc(y_label)}</text>')

    if ref_line is not None:
        rv, rlbl = ref_line
        ry = sy(rv)
        svg.append(f'<line x1="{x0:.1f}" y1="{ry:.1f}" x2="{x0 + pw:.1f}" y2="{ry:.1f}" stroke="#64748b" stroke-width="1.2" stroke-dasharray="5,4"/>')
        svg.append(f'<text x="{x0 + pw - 6:.1f}" y="{ry - 5:.1f}" text-anchor="end" font-size="10" fill="#475569">{esc(rlbl)}</text>')

    offsets = {"single": 15.0, "dual_case1_all": -11.0, "dual_case2_one": -22.0}
    for key, _lbl, color, shape in SERIES_META:
        vals = series_data.get(key, [])
        if not vals:
            continue
        pts = " ".join(f"{sx(l):.1f},{sy(v):.1f}" for l, v in zip(losses, vals))
        dash = ' stroke-dasharray="6,3"' if key == "dual_case1_all" else ""
        svg.append(f'<polyline fill="none" stroke="{color}" stroke-width="2.6"{dash} points="{pts}"/>')
        for idx, (l, v) in enumerate(zip(losses, vals)):
            xx, yy = sx(l), sy(v)
            svg.append(marker_svg(shape, xx, yy, color, 5.2))
            if annotate and (idx == len(losses) - 1 or abs(v - vals[max(0, idx - 1)]) >= 3.0 or l in (0.0, 3.0, 5.0)):
                dy = offsets.get(key, -10.0)
                if yy + dy < y0 + 12:
                    dy = 15.0
                if yy + dy > y0 + ph - 6:
                    dy = -10.0
                svg.append(f'<text x="{xx:.1f}" y="{yy + dy:.1f}" text-anchor="middle" font-size="10" font-weight="700" fill="{color}">{y_fmt.format(v)}</text>')


def draw_legend(svg: list[str], x: float, y: float, width: float) -> None:
    col_w = width / 3.0
    for i, (key, lbl, color, shape) in enumerate(SERIES_META):
        lx = x + i * col_w
        dash = ' stroke-dasharray="5,3"' if key == "dual_case1_all" else ""
        svg.append(f'<line x1="{lx:.1f}" y1="{y:.1f}" x2="{lx + 24:.1f}" y2="{y:.1f}" stroke="{color}" stroke-width="2.6"{dash}/>')
        svg.append(marker_svg(shape, lx + 12, y, color, 4.5))
        svg.append(f'<text x="{lx + 30:.1f}" y="{y + 4:.1f}" font-size="11.5" font-weight="600" fill="#1e293b">{esc(lbl)}</text>')


def make_decode_chart(out_path: Path, losses: list[float], by_sl: dict, meta: dict) -> None:
    w, h = 920, 440
    svg = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" style="font-family:system-ui,-apple-system,sans-serif;background:#ffffff">']
    svg.append(f'<text x="{w/2:.1f}" y="26" text-anchor="middle" font-size="17" font-weight="800" fill="#0f172a">Real-Time BATS Video Decode Rate Trend: 0% to 5% Per-Hop Loss (6 Hops)</text>')
    svg.append(f'<text x="{w/2:.1f}" y="44" text-anchor="middle" font-size="12" fill="#475569">K={meta["bats_k"]}, T={meta["bats_t"]}B, N={meta["bats_n"]} batches (y={meta["redundancy_pct"]:.2f}% redundancy) | {meta["video_rate_kbps"]/1000:.2f} Mbps H.264 MPEG-TS | {meta["duration_sec_per_run"]}s/run</text>')
    draw_legend(svg, 45, 66, w - 70)
    data = {s: [float(by_sl[(s, l)]["decode_pct"]) for l in losses] for s, *_ in SERIES_META}
    draw_line_panel(
        svg, 85, 106, w - 120, 265,
        "Video Chunk Decode Success Rate (%) — Higher Is Better",
        "Decoded Video Chunks (%)",
        losses, data, 0.0, 105.0, [0, 20, 40, 60, 80, 100], "{:.1f}%",
        ref_line=(100.0, "100% Seamless Playback"),
    )
    svg.append("</svg>")
    out_path.write_text("\n".join(svg))


def make_goodput_freeze_chart(out_path: Path, losses: list[float], by_sl: dict, meta: dict) -> None:
    w, h = 1040, 440
    svg = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" style="font-family:system-ui,-apple-system,sans-serif;background:#ffffff">']
    svg.append(f'<text x="{w/2:.1f}" y="26" text-anchor="middle" font-size="17" font-weight="800" fill="#0f172a">Effective Video Goodput &amp; Maximum Continuous Freeze Duration (0% to 5% Loss)</text>')
    draw_legend(svg, 75, 52, w - 110)

    raw_mbps = meta["video_rate_kbps"] / 1000.0
    gp = {s: [float(by_sl[(s, l)]["effective_video_mbps"]) for l in losses] for s, *_ in SERIES_META}
    draw_line_panel(
        svg, 75, 98, 415, 270,
        "Effective Decoded Video Bitrate (Mbps)",
        "Video Goodput (Mbps)",
        losses, gp, 0.0, max(3.0, raw_mbps * 1.15), [0.0, 0.5, 1.0, 1.5, 2.0, 2.5, 3.0], "{:.2f}",
        ref_line=(raw_mbps, f"Source CBR ({raw_mbps:.2f} Mbps)"),
    )

    fr = {s: [float(by_sl[(s, l)]["max_freeze_s"]) for l in losses] for s, *_ in SERIES_META}
    max_fr = max(2.0, max(max(v) for v in fr.values()) * 1.2)
    step = 0.5 if max_fr <= 3.0 else (1.0 if max_fr <= 6.0 else 2.0)
    yticks = []
    cur = 0.0
    while cur <= max_fr + 0.01:
        yticks.append(round(cur, 2))
        cur += step
    draw_line_panel(
        svg, 585, 98, 415, 270,
        "Max Continuous Video Freeze (s) — Lower Is Better",
        "Max Freeze (seconds)",
        losses, fr, 0.0, yticks[-1], yticks, "{:.1f}s",
        ref_line=(0.0, "Zero Freeze"),
    )
    svg.append("</svg>")
    out_path.write_text("\n".join(svg))


def make_path_load_chart(out_path: Path, losses: list[float], by_sl: dict) -> None:
    w, h = 960, 390
    svg = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" style="font-family:system-ui,-apple-system,sans-serif;background:#ffffff">']
    svg.append(f'<text x="{w/2:.1f}" y="26" text-anchor="middle" font-size="16" font-weight="800" fill="#0f172a">Destination m3016 Per-Path Wire RX Rate (Path A vs Path B, Mbps)</text>')
    svg.append(f'<text x="{w/2:.1f}" y="44" text-anchor="middle" font-size="11.5" fill="#475569">Dual-Path splits traffic 50/50 across two disjoint 6-hop paths (halving per-relay load in Case 1 &amp; pooling healthy Path B in Case 2)</text>')

    # Legend
    svg.append('<rect x="300" y="56" width="14" height="12" fill="#2563eb"/><text x="320" y="66" font-size="11.5" fill="#1e293b">Path A RX (enp6s20)</text>')
    svg.append('<rect x="490" y="56" width="14" height="12" fill="#10b981"/><text x="510" y="66" font-size="11.5" fill="#1e293b">Path B RX (enp6s21)</text>')

    x0, y0, pw, ph = 75, 86, w - 110, 235
    svg.append(f'<rect x="{x0}" y="{y0}" width="{pw}" height="{ph}" fill="#f8fafc" stroke="#cbd5e1"/>')

    all_tot = [float(by_sl[(s, l)]["dst_total_rx_mbps"]) for s, *_ in SERIES_META for l in losses]
    ymax = max(3.5, max(all_tot) * 1.2)
    for yt in [0, 1, 2, 3, 4]:
        if yt > ymax:
            break
        yy = y0 + ph - ph * yt / ymax
        svg.append(f'<line x1="{x0}" y1="{yy:.1f}" x2="{x0 + pw}" y2="{yy:.1f}" stroke="#e2e8f0"/>')
        svg.append(f'<text x="{x0 - 8}" y="{yy + 4:.1f}" text-anchor="end" font-size="11" fill="#475569">{yt:.0f} Mbps</text>')

    n_groups = len(losses)
    gw = pw / n_groups
    bw = min(22.0, (gw - 24.0) / 3.0)
    short = {"single": "SP", "dual_case1_all": "C1", "dual_case2_one": "C2"}

    for gi, l in enumerate(losses):
        gx = x0 + gi * gw + (gw - 3 * bw - 8) / 2.0
        for si, (s, *_rest) in enumerate(SERIES_META):
            r = by_sl[(s, l)]
            va = float(r["dst_path_a_rx_mbps"])
            vb = float(r["dst_path_b_rx_mbps"])
            bx = gx + si * (bw + 4)
            ha = ph * va / ymax
            hb = ph * vb / ymax
            svg.append(f'<rect x="{bx:.1f}" y="{y0 + ph - ha:.1f}" width="{bw:.1f}" height="{ha:.1f}" fill="#2563eb"/>')
            if vb > 0.01:
                svg.append(f'<rect x="{bx:.1f}" y="{y0 + ph - ha - hb:.1f}" width="{bw:.1f}" height="{hb:.1f}" fill="#10b981"/>')
            svg.append(f'<text x="{bx + bw/2:.1f}" y="{y0 + ph + 14:.1f}" text-anchor="middle" font-size="9.5" fill="#475569">{short[s]}</text>')
        svg.append(f'<text x="{x0 + (gi + 0.5)*gw:.1f}" y="{y0 + ph + 32:.1f}" text-anchor="middle" font-size="11.5" font-weight="700" fill="#0f172a">Loss {l:g}%/hop</text>')

    svg.append(f'<text x="{w/2:.1f}" y="{h - 10}" text-anchor="middle" font-size="10.5" fill="#64748b">SP = Single-Path | C1 = Dual-Path Case 1 (All Paths Vary) | C2 = Dual-Path Case 2 (Path 1 Only Varies)</text>')
    svg.append("</svg>")
    out_path.write_text("\n".join(svg))


def make_heatmap_chart(out_path: Path, losses: list[float], by_sl: dict, gens_dir: Path) -> None:
    rows_meta = []
    for l in losses:
        for s, lbl, _c, _sh in SERIES_META:
            cid = by_sl[(s, l)]["case_id"]
            gpath = gens_dir / f"{cid}.csv"
            oks = []
            if gpath.is_file():
                with open(gpath) as f:
                    oks = [int(r["ok"]) for r in csv.DictReader(f)]
            short_lbl = {
                "single": f"{l:g}% Single-Path",
                "dual_case1_all": f"{l:g}% Dual C1 (All)",
                "dual_case2_one": f"{l:g}% Dual C2 (P1 only)",
            }[s]
            rows_meta.append((l, s, short_lbl, oks, float(by_sl[(s, l)]["decode_pct"])))

    max_gens = max((len(r[3]) for r in rows_meta), default=45)
    left_m = 170
    right_m = 72
    top_m = 70
    cell_w = max(12, min(18, int(740 / max(max_gens, 1))))
    row_h = 18
    gap_loss = 8
    w = left_m + max_gens * cell_w + right_m
    h = top_m + len(rows_meta) * row_h + len(losses) * gap_loss + 32

    svg = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" style="font-family:system-ui,-apple-system,sans-serif;background:#ffffff">']
    svg.append(f'<text x="{w/2:.1f}" y="24" text-anchor="middle" font-size="16" font-weight="800" fill="#0f172a">Per-Generation Real-Time Video Playout Timeline (Each Cell = 1 Video Chunk ~0.45s)</text>')
    svg.append('<rect x="280" y="36" width="14" height="12" fill="#16a34a" rx="2"/><text x="300" y="46" font-size="11.5" fill="#1e293b">Decoded Smoothly (Playable)</text>')
    svg.append('<rect x="495" y="36" width="14" height="12" fill="#dc2626" rx="2"/><text x="515" y="46" font-size="11.5" fill="#1e293b">Dropped / Video Freeze</text>')

    y = top_m
    prev_l = None
    for l, s, lbl, oks, pct in rows_meta:
        if prev_l is not None and l != prev_l:
            y += gap_loss
            svg.append(f'<line x1="16" y1="{y - gap_loss/2:.1f}" x2="{w - 16}" y2="{y - gap_loss/2:.1f}" stroke="#cbd5e1" stroke-dasharray="3,3"/>')
        prev_l = l
        fw = "700" if s == "dual_case2_one" else "500"
        svg.append(f'<text x="{left_m - 10}" y="{y + 13}" text-anchor="end" font-size="11" font-weight="{fw}" fill="#1e293b">{esc(lbl)}</text>')
        for gi, ok in enumerate(oks):
            col = "#16a34a" if ok else "#dc2626"
            svg.append(f'<rect x="{left_m + gi * cell_w}" y="{y + 1}" width="{cell_w - 2}" height="{row_h - 4}" fill="{col}" rx="2"/>')
        pct_col = "#15803d" if pct >= 95 else ("#b45309" if pct >= 60 else "#b91c1c")
        svg.append(f'<text x="{left_m + max_gens * cell_w + 8}" y="{y + 13}" font-size="11" font-weight="700" fill="{pct_col}">{pct:.1f}%</text>')
        y += row_h

    svg.append("</svg>")
    out_path.write_text("\n".join(svg))


def main() -> None:
    if len(sys.argv) < 2:
        raise SystemExit("Usage: plot_live_video_loss_trend.py <run_dir>")
    out_dir = Path(sys.argv[1]).resolve()
    charts_dir = out_dir / "charts"
    charts_dir.mkdir(parents=True, exist_ok=True)
    gens_dir = out_dir / "gens"

    with open(out_dir / "summary.csv") as f:
        rows = list(csv.DictReader(f))
    meta = json.loads((out_dir / "meta.json").read_text())

    losses = sorted({float(r["loss_a_pct"]) for r in rows})
    by_sl = {(r["series"], float(r["loss_a_pct"])): r for r in rows}

    make_decode_chart(charts_dir / "trend_decode_rate.svg", losses, by_sl, meta)
    make_goodput_freeze_chart(charts_dir / "trend_goodput_freeze.svg", losses, by_sl, meta)
    make_path_load_chart(charts_dir / "trend_path_load.svg", losses, by_sl)
    make_heatmap_chart(charts_dir / "gen_timeline_heatmap.svg", losses, by_sl, gens_dir)

    # Markdown summary
    md = [
        f"# Live Video over BATS: Single-Path vs Dual-Path (0% -> 5% Per-Hop Loss Trend)",
        "",
        f"- **Topology**: 12-VM 6-Hop Disjoint Dual-Path Mesh (`m3001 -> m3016` on Proxmox)",
        f"- **Video Stream**: Real H.264 MPEG-TS (`{meta['video_rate_kbps']/1000:.2f} Mbps` CBR, 854x480@30fps, 1s IDR keyframes, `{meta['duration_sec_per_run']}s`/run)",
        f"- **BATS Parameters**: `K={meta['bats_k']}`, `T={meta['bats_t']} B` (3 TS pkts/symbol), `N={meta['bats_n']}` batches (`y={meta['redundancy_pct']:.2f}%` redundancy, hop-by-hop `bats_recode`, identical for Single-Path & Dual-Path)",
        f"- **Grafana Window**: {meta.get('grafana_url', '')}",
        "",
        "## Comparison Table (0% to 5% Per-Hop Loss)",
        "",
        "| Loss/Hop (6-Hop E2E) | Single-Path Decode % (Freeze / Goodput) | Dual-Path Case 1: All Paths Vary (Freeze / Goodput) | Dual-Path Case 2: Path 1 Only Varies (Freeze / Goodput) |",
        "| :--- | :--- | :--- | :--- |",
    ]
    for l in losses:
        e2e = (1.0 - (1.0 - l / 100.0) ** 6) * 100.0
        sp = by_sl[("single", l)]
        c1 = by_sl[("dual_case1_all", l)]
        c2 = by_sl[("dual_case2_one", l)]
        md.append(
            f"| **{l:g}%** ({e2e:.1f}% E2E) "
            f"| **{float(sp['decode_pct']):.1f}%** ({float(sp['max_freeze_s']):.2f}s / {float(sp['effective_video_mbps']):.2f} Mbps) "
            f"| **{float(c1['decode_pct']):.1f}%** ({float(c1['max_freeze_s']):.2f}s / {float(c1['effective_video_mbps']):.2f} Mbps) "
            f"| **{float(c2['decode_pct']):.1f}%** ({float(c2['max_freeze_s']):.2f}s / {float(c2['effective_video_mbps']):.2f} Mbps) |"
        )

    sp5 = by_sl[("single", losses[-1])]
    c1_5 = by_sl[("dual_case1_all", losses[-1])]
    c2_5 = by_sl[("dual_case2_one", losses[-1])]
    md += [
        "",
        "## Key Takeaways",
        f"1. **Case 2 (Single-Path Fault / Asymmetric Loss, Path 1 = 0%→5%, Path 2 = 0%)**: At `5%/hop` (`26.5%` 6-hop E2E loss), Single-Path drops to **{float(sp5['decode_pct']):.1f}%** decode rate (max continuous freeze **{float(sp5['max_freeze_s']):.2f}s**, goodput **{float(sp5['effective_video_mbps']):.2f} Mbps**), whereas Dual-Path pools full-rank batches from healthy Path 2 with degraded Path 1 batches and achieves **{float(c2_5['decode_pct']):.1f}%** decode rate (**{float(c2_5['max_freeze_s']):.2f}s** freeze, **{float(c2_5['effective_video_mbps']):.2f} Mbps**) using the **exact same total bitrate and redundancy**.",
        f"2. **Case 1 (All Paths Vary Together, Path 1 = Path 2 = 0%→5%)**: With identical fixed redundancy (`y={meta['redundancy_pct']:.2f}%`) and uniform loss across both paths, Dual-Path tracks a similar decode trend to Single-Path (**{float(c1_5['decode_pct']):.1f}%** vs **{float(sp5['decode_pct']):.1f}%** at 5%/hop) while cutting per-path relay traffic and per-NIC load in half (`~{float(c1_5['dst_path_a_rx_mbps']):.2f} + {float(c1_5['dst_path_b_rx_mbps']):.2f} Mbps` vs `{float(sp5['dst_path_a_rx_mbps']):.2f} Mbps` on a single path).",
        f"3. **Saved Playable Video Clips (`videos/`)**: Decoded `.ts` recordings at 0%, 3%, and 5% are stored in `{out_dir / 'videos'}` for direct visual side-by-side playback in VLC.",
        "",
    ]
    (out_dir / "results.md").write_text("\n".join(md))

    # Self-contained HTML Report
    def read_svg(name: str) -> str:
        return (charts_dir / name).read_text()

    table_rows = []
    for l in losses:
        e2e = (1.0 - (1.0 - l / 100.0) ** 6) * 100.0
        sp = by_sl[("single", l)]
        c1 = by_sl[("dual_case1_all", l)]
        c2 = by_sl[("dual_case2_one", l)]
        table_rows.append(
            f"<tr><td><b>{l:g}%</b> ({e2e:.1f}% E2E)</td>"
            f"<td><b>{float(sp['decode_pct']):.1f}%</b> ({sp['gens_ok']}/{sp['gens_total']})</td><td>{float(sp['max_freeze_s']):.2f}s</td><td>{float(sp['effective_video_mbps']):.2f}</td>"
            f"<td><b>{float(c1['decode_pct']):.1f}%</b> ({c1['gens_ok']}/{c1['gens_total']})</td><td>{float(c1['max_freeze_s']):.2f}s</td><td>{float(c1['effective_video_mbps']):.2f}</td>"
            f"<td style='color:#15803d'><b>{float(c2['decode_pct']):.1f}%</b> ({c2['gens_ok']}/{c2['gens_total']})</td><td style='color:#15803d'>{float(c2['max_freeze_s']):.2f}s</td><td style='color:#15803d'>{float(c2['effective_video_mbps']):.2f}</td></tr>"
        )

    html_doc = f"""<!DOCTYPE html>
<html><head><meta charset="utf-8">
<title>BATS Live Video 0%-5% Loss Trend Report</title>
<style>
body{{font-family:system-ui,-apple-system,sans-serif;background:#f1f5f9;color:#0f172a;margin:0;padding:24px}}
.wrap{{max-width:1120px;margin:0 auto}}
.card{{background:#fff;border-radius:12px;padding:20px 24px;margin:18px 0;box-shadow:0 2px 10px rgba(15,23,42,.08)}}
h1{{margin:0 0 8px 0;font-size:22px}} h2{{margin:0 0 12px 0;font-size:17px;color:#1e293b}}
table{{width:100%;border-collapse:collapse;font-size:13px}}
th,td{{border:1px solid #cbd5e1;padding:8px 10px;text-align:center}}
th{{background:#f8fafc;font-weight:700}}
.svg-box{{overflow-x:auto;text-align:center}}
</style></head><body><div class="wrap">
<div class="card">
  <h1>Real-Time Video over 6-Hop BATS: Single-Path vs Dual-Path (0% &rarr; 5% Per-Hop Loss Trend)</h1>
  <div style="color:#475569;font-size:13.5px">
    Proxmox 12-VM Mesh (<code>m3001 &rarr; m3016</code>) | 2.58 Mbps H.264 MPEG-TS | K={meta['bats_k']}, T={meta['bats_t']}B, N={meta['bats_n']} (y={meta['redundancy_pct']:.2f}% redundancy) | {meta['duration_sec_per_run']}s per run
  </div>
</div>
<div class="card"><h2>1. Decode Success Rate Trend (Case 1 vs Case 2)</h2><div class="svg-box">{read_svg('trend_decode_rate.svg')}</div></div>
<div class="card"><h2>2. Effective Video Bitrate &amp; Max Continuous Freeze Duration</h2><div class="svg-box">{read_svg('trend_goodput_freeze.svg')}</div></div>
<div class="card"><h2>3. Per-Generation Real-Time Playout Timeline</h2><div class="svg-box">{read_svg('gen_timeline_heatmap.svg')}</div></div>
<div class="card"><h2>4. Destination Per-Path RX Load Balancing (m3016)</h2><div class="svg-box">{read_svg('trend_path_load.svg')}</div></div>
<div class="card">
  <h2>5. Detailed Metrics Table</h2>
  <table>
    <thead>
      <tr>
        <th rowspan="2">Per-Hop Loss</th>
        <th colspan="3">Single-Path (Path A)</th>
        <th colspan="3">Dual-Path Case 1 (All Paths Vary)</th>
        <th colspan="3">Dual-Path Case 2 (Path 1 Only Varies)</th>
      </tr>
      <tr>
        <th>Decode %</th><th>Max Freeze</th><th>Goodput (Mbps)</th>
        <th>Decode %</th><th>Max Freeze</th><th>Goodput (Mbps)</th>
        <th>Decode %</th><th>Max Freeze</th><th>Goodput (Mbps)</th>
      </tr>
    </thead>
    <tbody>{''.join(table_rows)}</tbody>
  </table>
</div>
</div></body></html>"""
    (out_dir / "report.html").write_text(html_doc)
    print(f"[plot] wrote charts, results.md, and report.html to {out_dir}")


if __name__ == "__main__":
    main()
