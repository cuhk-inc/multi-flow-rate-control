#!/usr/bin/env python3
"""3-Way Side-by-Side Live Video Comparison Controller:
   [1] RAW (6-hop Raw UDP without BATS, or Lossless Reference via --raw-mode ref)
   [2] SINGLE-PATH BATS (6-hop Path A, hop-by-hop bats_recode)
   [3] DUAL-PATH BATS   (6-hop Path A + Path B, hop-by-hop bats_recode)

All three streams carry the EXACT SAME synchronized 640x360@25fps CBR H.264 MPEG-TS
video simultaneously across the 12-VM 6-hop Proxmox mesh (m3001 -> m3016), subject
to the EXACT SAME real-time tc netem per-hop packet loss.

Playback options (both active simultaneously):
  A) m3016 Desktop: 3 side-by-side VLC windows with on-screen labels (auto-launched + Desktop script)
  B) Remote/Laptop: 3 HTTP MPEG-TS streams on http://10.173.248.48:8088/{raw,single,dual}.ts
                    + 3-column live telemetry dashboard at http://10.173.248.48:8088/

Usage:
  python3 scripts/local/live_3way_demo.py start --loss-a 0 --loss-b 0
  python3 scripts/local/live_3way_demo.py loss  --loss-a 3 --loss-b 0
  python3 scripts/local/live_3way_demo.py loss  --loss-a 5 --loss-b 0
  python3 scripts/local/live_3way_demo.py loss  --loss-a 5 --loss-b 5
  python3 scripts/local/live_3way_demo.py status
  python3 scripts/local/live_3way_demo.py stop
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_full_benchmark as bench  # noqa: E402
import live_video_demo as single_demo  # noqa: E402

BATS_BIN = "/home/nclab/bats_multipath/bats_live_mp"
RAW_BIN = "/home/nclab/bats_multipath/raw_ts_hop"
PSI_FILE = "/home/nclab/bats_multipath/psi_k256.txt"
VID_FILE = "/home/nclab/bats_multipath/demo_3way_1600k_60s.ts"

# Mesh UDP ports
PORT_RAW = 19300
PORT_SINGLE = 19201
PORT_DUAL = 19202

# m3016 local playback ports (VLC + HTTP broadcaster)
VLC_PORT_RAW = 18100
VLC_PORT_SINGLE = 18101
VLC_PORT_DUAL = 18102

HTTP_UDP_RAW = 18200
HTTP_UDP_SINGLE = 18201
HTTP_UDP_DUAL = 18202

M3016_HTTP_PORT = 18088
DEFAULT_HTTP_PORT = 8088

DEFAULT_K = 256
DEFAULT_T = 376       # 2 x 188B MPEG-TS packets
DEFAULT_BATCHES = 37  # y = 15.63% redundancy: smooth 0-2%, single hiccups 3-5%, dual (5%,0%) smooth, dual (5%,5%) hiccups
DEFAULT_SEED = "0xb1d2"
DEFAULT_RATE_KBPS = 1670
DEFAULT_DELAY_MS = 480
DEFAULT_FLUSH_MS = 4
DEFAULT_CAP_MBPS = 300

STATE_FILE = "/tmp/live3_state.json"
CSV_RAW = "/tmp/live3_raw.csv"
CSV_SINGLE = "/tmp/live3_single.csv"
CSV_DUAL = "/tmp/live3_dual.csv"

HTTP_3WAY_SERVER = r'''#!/usr/bin/env python3
"""3-Stream UDP MPEG-TS -> HTTP multi-client broadcaster + 3-way side-by-side live monitor."""
import csv
import http.server
import json
import os
import socket
import socketserver
import threading
import time

STREAMS = {
    "raw": int(os.environ.get("HTTP_UDP_RAW", "18200")),
    "single": int(os.environ.get("HTTP_UDP_SINGLE", "18201")),
    "dual": int(os.environ.get("HTTP_UDP_DUAL", "18202")),
}
HTTP_PORT = int(os.environ.get("M3016_HTTP_PORT", "18088"))
STATE_FILE = "/tmp/live3_state.json"
CSV_MAP = {"raw": "/tmp/live3_raw.csv", "single": "/tmp/live3_single.csv", "dual": "/tmp/live3_dual.csv"}

lock = threading.Lock()
clients = {k: [] for k in STREAMS}
rx_bytes = {k: 0 for k in STREAMS}


class Pipe:
    def __init__(self):
        self.buf = []
        self.cond = threading.Condition()
        self.closed = False

    def push(self, data: bytes):
        with self.cond:
            if self.closed:
                return
            if len(self.buf) > 512:
                self.buf.pop(0)
            self.buf.append(data)
            self.cond.notify()

    def pop(self, timeout=2.0):
        with self.cond:
            if not self.buf and not self.closed:
                self.cond.wait(timeout)
            if self.closed:
                return None
            return self.buf.pop(0) if self.buf else b""

    def close(self):
        with self.cond:
            self.closed = True
            self.cond.notify_all()


def udp_worker(name: str, port: int):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    s.bind(("127.0.0.1", port))
    while True:
        data, _ = s.recvfrom(65536)
        rx_bytes[name] += len(data)
        with lock:
            dead = []
            for c in clients[name]:
                if c.closed:
                    dead.append(c)
                else:
                    c.push(data)
            for c in dead:
                clients[name].remove(c)


def read_bats_csv(path: str):
    rows = []
    if os.path.exists(path):
        try:
            with open(path) as f:
                rows = list(csv.DictReader(f))
        except Exception:
            pass
    rec = rows[-20:]
    ok_all = sum(1 for r in rows if r.get("ok") == "1")
    ok_rec = sum(1 for r in rec if r.get("ok") == "1")
    pa = sum(int(r.get("pkts_a", 0) or 0) for r in rec)
    pb = sum(int(r.get("pkts_b", 0) or 0) for r in rec)
    lats = [int(r.get("decode_ms", -1)) for r in rec if r.get("ok") == "1" and int(r.get("decode_ms", -1)) >= 0]
    return {
        "gens_total": len(rows),
        "gens_ok": ok_all,
        "recent_pct": round(100.0 * ok_rec / len(rec), 1) if rec else 0.0,
        "pkts_a": pa,
        "pkts_b": pb,
        "avg_lat_ms": round(sum(lats) / len(lats), 1) if lats else 0.0,
        "recent": [{"id": int(r["gen"]), "ok": int(r["ok"])} for r in rec],
    }


def read_raw_csv(path: str):
    rows = []
    if os.path.exists(path):
        try:
            with open(path) as f:
                rows = list(csv.DictReader(f))
        except Exception:
            pass
    rec = rows[-20:]
    avg_pct = round(sum(float(r.get("recv_pct", 0) or 0) for r in rec) / len(rec), 1) if rec else 0.0
    return {
        "windows": len(rows),
        "recent_pct": avg_pct,
        "recent": [{"id": int(r["win"]), "pct": float(r["recv_pct"])} for r in rec],
    }


def get_status():
    st = {}
    if os.path.exists(STATE_FILE):
        try:
            st = json.load(open(STATE_FILE))
        except Exception:
            pass
    return {
        "state": st,
        "raw": read_raw_csv(CSV_MAP["raw"]),
        "single": read_bats_csv(CSV_MAP["single"]),
        "dual": read_bats_csv(CSV_MAP["dual"]),
        "rx_mb": {k: round(v / (1024 * 1024), 2) for k, v in rx_bytes.items()},
    }


HTML = """<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>3-Way Live Comparison: Raw vs Single-Path vs Dual-Path BATS</title>
<style>
body{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;max-width:1180px;margin:20px auto;padding:0 16px}
.hdr{background:#1e293b;border-radius:12px;padding:16px 20px;margin-bottom:16px}
.cols{display:grid;grid-template-columns:repeat(3,1fr);gap:14px}
.card{background:#1e293b;border-radius:12px;padding:16px;box-shadow:0 4px 16px rgba(0,0,0,.3)}
.big{font-size:38px;font-weight:800;margin:8px 0}
.bar{display:flex;gap:3px;height:24px;margin-top:10px}
.cell{flex:1;border-radius:3px}
.ok{background:#16a34a}.warn{background:#d97706}.drop{background:#dc2626}
code{background:#0f172a;padding:3px 7px;border-radius:5px;color:#fbbf24;font-size:12px;word-break:break-all}
.sub{color:#94a3b8;font-size:12.5px}
</style></head><body>
<div class="hdr">
  <h2 style="margin:0 0 6px 0">3-Way Side-by-Side Live Video Monitor (m3001 &rarr; m3016, 6 Hops)</h2>
  <div id="banner" style="font-size:15px;font-weight:700;color:#38bdf8">Loading...</div>
</div>
<div class="cols">
  <div class="card">
    <h3 style="margin:0;color:#f59e0b">1. RAW (<span id="rawmode">UDP</span>)</h3>
    <div class="sub">Stream: <code id="u_raw"></code></div>
    <div class="big" id="p_raw">-</div>
    <div class="sub" id="m_raw">Packet Survival Rate (last 10s)</div>
    <div class="bar" id="b_raw"></div>
  </div>
  <div class="card">
    <h3 style="margin:0;color:#f87171">2. SINGLE-PATH BATS</h3>
    <div class="sub">Stream: <code id="u_single"></code></div>
    <div class="big" id="p_single">-</div>
    <div class="sub" id="m_single">Decode Rate (last 20 gens)</div>
    <div class="bar" id="b_single"></div>
  </div>
  <div class="card">
    <h3 style="margin:0;color:#4ade80">3. DUAL-PATH BATS</h3>
    <div class="sub">Stream: <code id="u_dual"></code></div>
    <div class="big" id="p_dual">-</div>
    <div class="sub" id="m_dual">Decode Rate (last 20 gens)</div>
    <div class="bar" id="b_dual"></div>
  </div>
</div>
<div class="hdr" style="margin-top:16px">
  <b>Open 3 Side-by-Side VLC Players on Your Laptop:</b>
  <div class="sub" style="margin-top:6px">Open 3 VLC instances (Media &rarr; Open Network Stream) using the 3 URLs above, or view the 3 auto-tiled VLC windows on <code>m3016</code> desktop.</div>
</div>
<script>
const o = location.origin;
document.getElementById('u_raw').textContent = o + '/raw.ts';
document.getElementById('u_single').textContent = o + '/single.ts';
document.getElementById('u_dual').textContent = o + '/dual.ts';
function col(p){return p>=95?'#4ade80':(p>=60?'#fbbf24':'#f87171');}
async function poll(){
  try{
    const d = await (await fetch('/status.json')).json();
    const s = d.state || {};
    document.getElementById('banner').textContent =
      `Path A Loss: ${s.loss_a ?? '?'}%/hop | Path B Loss: ${s.loss_b ?? '?'}%/hop | K=${s.k||256}, N=${s.batches||37} (y=${s.redundancy_pct||'15.6'}%) | 1.67 Mbps 360p H.264`;
    document.getElementById('rawmode').textContent = (s.raw_mode || 'udp').toUpperCase();

    const pr = document.getElementById('p_raw');
    pr.textContent = d.raw.recent_pct + '%';
    pr.style.color = col(d.raw.recent_pct);
    const br = document.getElementById('b_raw'); br.innerHTML = '';
    for(const w of (d.raw.recent||[])){
      const c = document.createElement('div');
      c.className = 'cell ' + (w.pct >= 99 ? 'ok' : (w.pct >= 88 ? 'warn' : 'drop'));
      c.title = `win=${w.id} survival=${w.pct}%`;
      br.appendChild(c);
    }

    for(const k of ['single','dual']){
      const el = document.getElementById('p_' + k);
      el.textContent = d[k].recent_pct + '%';
      el.style.color = col(d[k].recent_pct);
      document.getElementById('m_' + k).textContent =
        `Decode (last 20) | Pkts A/B: ${d[k].pkts_a}/${d[k].pkts_b} | Lat: ${d[k].avg_lat_ms}ms`;
      const b = document.getElementById('b_' + k); b.innerHTML = '';
      for(const g of (d[k].recent||[])){
        const c = document.createElement('div');
        c.className = 'cell ' + (g.ok ? 'ok' : 'drop');
        c.title = `gen=${g.id} ok=${g.ok}`;
        b.appendChild(c);
      }
    }
  }catch(e){}
}
poll(); setInterval(poll, 500);
</script></body></html>"""


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, fmt, *args): pass

    def serve_ts(self, key: str):
        self.send_response(200)
        self.send_header("Content-Type", "video/mp2t")
        self.send_header("Cache-Control", "no-cache, no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        p = Pipe()
        with lock:
            clients[key].append(p)
        try:
            while True:
                ch = p.pop(2.0)
                if ch is None: break
                if ch:
                    self.wfile.write(ch)
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            p.close()

    def do_GET(self):
        if self.path == "/raw.ts": return self.serve_ts("raw")
        if self.path == "/single.ts": return self.serve_ts("single")
        if self.path == "/dual.ts": return self.serve_ts("dual")
        if self.path == "/status.json":
            body = json.dumps(get_status()).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(body)
            return
        body = HTML.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class Srv(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    for k, port in STREAMS.items():
        threading.Thread(target=udp_worker, args=(k, port), daemon=True).start()
    Srv(("0.0.0.0", HTTP_PORT), Handler).serve_forever()
'''


def safe_mutate_tc(loss_a: float | None, loss_b: float | None) -> None:
    """Update Path A then Path B separately (max 6 parallel SSH jumps) to avoid sshd MaxStartups resets."""
    if loss_a is not None:
        cmd_a = f"sudo tc qdisc change dev enp6s19 parent 1:10 handle 10: netem loss {loss_a:g}% limit 10000"
        bench.parallel_nodes(["m3001"] + bench.PATH_A_NAMES, lambda n: bench.ssh_node(n, cmd_a, timeout=20))
    if loss_b is not None:
        bench.ssh_node(
            "m3001",
            f"sudo tc qdisc change dev enp6s19 parent 1:20 handle 20: netem loss {loss_b:g}% limit 10000",
            timeout=20,
        )
        cmd_b = f"sudo tc qdisc change dev enp6s19 parent 1:10 handle 10: netem loss {loss_b:g}% limit 10000"
        bench.parallel_nodes(bench.PATH_B_NAMES, lambda n: bench.ssh_node(n, cmd_b, timeout=20))


def stop_3way(clear_tc: bool = True, kill_vlc: bool = False) -> None:
    vlc_kill = "pkill -f '[u]dp://@127.0.0.1:1810' 2>/dev/null || true;" if kill_vlc else ""
    cmd = (
        "pkill -9 -x bats_live_mp 2>/dev/null || true; "
        "pkill -9 -x raw_ts_hop 2>/dev/null || true; "
        "[ -f /tmp/live3_http.pid ] && kill -9 $(cat /tmp/live3_http.pid) 2>/dev/null || true; "
        "rm -f /tmp/live3_http.pid; "
        "fuser -k 18088/tcp 2>/dev/null || true; "
        f"{vlc_kill}"
    )
    # Run in two groups of 6 to avoid ProxyJump burst resets
    bench.parallel_nodes(bench.ALL_NODES[:6], lambda n: bench.ssh_node(n, cmd, check=False, timeout=15))
    bench.parallel_nodes(bench.ALL_NODES[6:], lambda n: bench.ssh_node(n, cmd, check=False, timeout=15))
    bench.ssh_be0("pkill -f 'ssh.*18088' 2>/dev/null || true", check=False, timeout=15)
    if clear_tc:
        bench.clear_tc()


def setup_3way_vlc_on_m3016(raw_label: str, launch_vlc: bool) -> str:
    launcher_sh = f"""#!/usr/bin/env bash
# Launch 3 side-by-side VLC windows on m3016 desktop (Raw | Single-Path BATS | Dual-Path BATS)
pkill -f 'udp://@127.0.0.1:1810' 2>/dev/null || true
pkill -f 'udp://@127.0.0.1:18001' 2>/dev/null || true
sleep 0.4

DISP="${{DISPLAY:-}}"
if [ -z "$DISP" ]; then
    for s in /tmp/.X11-unix/X*; do
        [ -S "$s" ] || continue
        if [ "$(stat -c '%U' "$s" 2>/dev/null)" = "nclab" ]; then
            DISP=":${{s##*X}}"
            break
        fi
    done
fi
export DISPLAY="${{DISP:-:0}}"
export XDG_RUNTIME_DIR=/run/user/1000

COMMON="--no-audio --network-caching=400 --no-video-title-show --qt-minimal-view --no-embedded-video --width=410 --height=230 --sub-source=marq --marq-position=5 --marq-size=20 --marq-color=16776960 --marq-opacity=230"

nohup vlc $COMMON --video-x=10  --video-y=140 --video-title="1. {raw_label}" --marq-marquee="1. {raw_label}" udp://@127.0.0.1:{VLC_PORT_RAW} >/tmp/vlc_raw.log 2>&1 &
nohup vlc $COMMON --video-x=430 --video-y=140 --video-title="2. SINGLE-PATH BATS" --marq-marquee="2. SINGLE-PATH BATS" udp://@127.0.0.1:{VLC_PORT_SINGLE} >/tmp/vlc_single.log 2>&1 &
nohup vlc $COMMON --video-x=850 --video-y=140 --video-title="3. DUAL-PATH BATS" --marq-marquee="3. DUAL-PATH BATS" udp://@127.0.0.1:{VLC_PORT_DUAL} >/tmp/vlc_dual.log 2>&1 &
echo "VLC3_LAUNCHED:$DISPLAY"
"""
    desktop_entry = """[Desktop Entry]
Type=Application
Name=Watch 3-Way Comparison (3x VLC)
Comment=Side-by-side Raw vs Single-Path BATS vs Dual-Path BATS
Exec=/home/nclab/Desktop/Watch_3Way_SideBySide_VLC.sh
Icon=vlc
Terminal=false
"""
    setup_cmd = (
        f"cat <<'EOF' > /home/nclab/Desktop/Watch_3Way_SideBySide_VLC.sh\n{launcher_sh}EOF\n"
        "chmod +x /home/nclab/Desktop/Watch_3Way_SideBySide_VLC.sh\n"
        f"cat <<'EOF' > /home/nclab/Desktop/Watch_3Way_SideBySide_VLC.desktop\n{desktop_entry}EOF\n"
        "chmod +x /home/nclab/Desktop/Watch_3Way_SideBySide_VLC.desktop\n"
    )
    bench.ssh_node("m3016", setup_cmd, check=False, timeout=15)
    if not launch_vlc:
        return "SKIPPED"
    check_gui = (
        "if pgrep -u nclab -f 'gnome-shell|xfce4-session|Xorg|Xwayland' >/dev/null 2>&1; then "
        "/home/nclab/Desktop/Watch_3Way_SideBySide_VLC.sh; else echo NO_ACTIVE_GUI; fi"
    )
    return bench.ssh_node("m3016", check_gui, check=False, timeout=15).stdout.strip()


def cmd_start(args: argparse.Namespace) -> None:
    red_pct = round(((8.0 * args.batches) / float(args.k) - 1.0) * 100.0, 2)
    raw_label = "RAW UDP (No BATS)" if args.raw_mode == "udp" else "RAW SOURCE (Ref)"
    print(
        f"[3way-demo] Starting 3-WAY SYNCHRONIZED LIVE VIDEO: "
        f"Path A={args.loss_a:g}%/hop, Path B={args.loss_b:g}%/hop | "
        f"raw_mode={args.raw_mode} | K={args.k}, T={args.t}, N={args.batches} (y={red_pct:.2f}%)",
        flush=True,
    )

    stop_3way(clear_tc=False, kill_vlc=False)
    single_demo.apply_tc_dual(args.cap_mbps, args.loss_a, args.loss_b)

    state = {
        "raw_mode": args.raw_mode,
        "loss_a": args.loss_a,
        "loss_b": args.loss_b,
        "k": args.k,
        "t": args.t,
        "batches": args.batches,
        "redundancy_pct": red_pct,
        "rate_kbps": args.rate_kbps,
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }

    # 1) Start HTTP broadcaster + 3 destinations on m3016
    m3016_cmd = (
        f"cat <<'EOF' > /tmp/live3_http_server.py\n{HTTP_3WAY_SERVER}\nEOF\n"
        f"cat <<'EOF' > {STATE_FILE}\n{json.dumps(state)}\nEOF\n"
        f"rm -f {CSV_RAW} {CSV_SINGLE} {CSV_DUAL} /tmp/live3_*.log\n"
        f"nohup env HTTP_UDP_RAW={HTTP_UDP_RAW} HTTP_UDP_SINGLE={HTTP_UDP_SINGLE} "
        f"HTTP_UDP_DUAL={HTTP_UDP_DUAL} M3016_HTTP_PORT={M3016_HTTP_PORT} "
        f"python3 /tmp/live3_http_server.py >/tmp/live3_http.log 2>&1 </dev/null & echo $! > /tmp/live3_http.pid\n"
        f"nohup {RAW_BIN} --role dest --bind 0.0.0.0 --listen {PORT_RAW} "
        f"--delay-ms {args.delay_ms} --udp-out 127.0.0.1:{VLC_PORT_RAW} "
        f"--udp-out2 127.0.0.1:{HTTP_UDP_RAW} --stats-csv {CSV_RAW} >/tmp/live3_dest_raw.log 2>&1 &\n"
        f"nohup {BATS_BIN} --role dest --bind 0.0.0.0 --listen {PORT_SINGLE} --paths 1 "
        f"--delay-ms {args.delay_ms} --coalesce-ms 8 --k {args.k} --t {args.t} "
        f"--seed {DEFAULT_SEED} --psi {PSI_FILE} --rate-kbps {args.rate_kbps} "
        f"--udp-out 127.0.0.1:{VLC_PORT_SINGLE} --udp-out2 127.0.0.1:{HTTP_UDP_SINGLE} "
        f"--stats-csv {CSV_SINGLE} --quiet >/tmp/live3_dest_single.log 2>&1 &\n"
        f"nohup {BATS_BIN} --role dest --bind 0.0.0.0 --listen {PORT_DUAL} --paths 2 "
        f"--delay-ms {args.delay_ms} --coalesce-ms 8 --k {args.k} --t {args.t} "
        f"--seed {DEFAULT_SEED} --psi {PSI_FILE} --rate-kbps {args.rate_kbps} "
        f"--udp-out 127.0.0.1:{VLC_PORT_DUAL} --udp-out2 127.0.0.1:{HTTP_UDP_DUAL} "
        f"--stats-csv {CSV_DUAL} --quiet >/tmp/live3_dest_dual.log 2>&1 &\n"
    )
    bench.ssh_node("m3016", m3016_cmd, timeout=20)
    for logf in ("/tmp/live3_dest_raw.log", "/tmp/live3_dest_single.log", "/tmp/live3_dest_dual.log"):
        if not bench.wait_log("m3016", logf, "listening"):
            raise RuntimeError(f"m3016 dest failed: {logf}")

    # Forward be0:8088 -> m3016:18088
    bench.ssh_be0(
        f"nohup ssh -i ~/.ssh/id_ed25519_bats -o StrictHostKeyChecking=no -N "
        f"-L 0.0.0.0:{args.http_port}:127.0.0.1:{M3016_HTTP_PORT} nclab@10.10.10.186 "
        f">/tmp/live3_tunnel.log 2>&1 &",
        check=False,
        timeout=15,
    )

    # 2) Start relays on Path A (raw_ts_hop + single bats + dual bats) then Path B (dual bats)
    def start_path_a(spec: tuple[str, int, str, str, int]) -> None:
        node, _pid, rx_ip, next_ip, rseed = spec
        raw_part = (
            f"nohup {RAW_BIN} --role relay --bind {rx_ip} --listen {PORT_RAW} "
            f"--to {next_ip}:{PORT_RAW} --tos 0x28 >/tmp/live3_relay_raw.log 2>&1 &\n"
            if args.raw_mode == "udp"
            else ""
        )
        cmd = (
            "rm -f /tmp/live3_relay_*.log\n"
            f"{raw_part}"
            f"nohup {BATS_BIN} --role relay --bind {rx_ip} --listen {PORT_SINGLE} "
            f"--to {next_ip}:{PORT_SINGLE} --tos 0x28 --flush-ms {DEFAULT_FLUSH_MS} "
            f"--recode-seed {rseed} --quiet >/tmp/live3_relay_single.log 2>&1 &\n"
            f"nohup {BATS_BIN} --role relay --bind {rx_ip} --listen {PORT_DUAL} "
            f"--to {next_ip}:{PORT_DUAL} --tos 0x28 --flush-ms {DEFAULT_FLUSH_MS} "
            f"--recode-seed {rseed + 1000} --quiet >/tmp/live3_relay_dual.log 2>&1 &\n"
        )
        bench.ssh_node(node, cmd, timeout=20)
        bench.wait_log(node, "/tmp/live3_relay_dual.log", "listening")

    def start_path_b(spec: tuple[str, int, str, str, int]) -> None:
        node, _pid, rx_ip, next_ip, rseed = spec
        cmd = (
            "rm -f /tmp/live3_relay_*.log\n"
            f"nohup {BATS_BIN} --role relay --bind {rx_ip} --listen {PORT_DUAL} "
            f"--to {next_ip}:{PORT_DUAL} --tos 0x30 --flush-ms {DEFAULT_FLUSH_MS} "
            f"--recode-seed {rseed + 1000} --quiet >/tmp/live3_relay_dual.log 2>&1 &\n"
        )
        bench.ssh_node(node, cmd, timeout=20)
        bench.wait_log(node, "/tmp/live3_relay_dual.log", "listening")

    bench.parallel_nodes(bench.PATH_A_RELAYS, start_path_a)
    bench.parallel_nodes(bench.PATH_B_RELAYS, start_path_b)

    # 3) Launch all 3 sources simultaneously for tight frame synchronization!
    if args.raw_mode == "udp":
        raw_src_cmd = (
            f"nohup {RAW_BIN} --role source --ts-file {VID_FILE} --rate-kbps {args.rate_kbps} --loop "
            f"--tx-bind 10.1.1.1 --to 10.1.1.3:{PORT_RAW} --tos 0x28 >/tmp/live3_src_raw.log 2>&1 &\n"
        )
    else:
        raw_src_cmd = ""

    m3001_cmd = (
        "rm -f /tmp/live3_src_*.log\n"
        f"{raw_src_cmd}"
        f"nohup {BATS_BIN} --role source --ts-file {VID_FILE} --rate-kbps {args.rate_kbps} --loop "
        f"--k {args.k} --t {args.t} --batches {args.batches} --seed {DEFAULT_SEED} --psi {PSI_FILE} "
        f"--tx-bind 10.1.1.1 --to 10.1.1.3:{PORT_SINGLE} --tos 0x28 --quiet >/tmp/live3_src_single.log 2>&1 &\n"
        f"nohup {BATS_BIN} --role source --ts-file {VID_FILE} --rate-kbps {args.rate_kbps} --loop "
        f"--k {args.k} --t {args.t} --batches {args.batches} --seed {DEFAULT_SEED} --psi {PSI_FILE} "
        f"--tx-bind 10.1.1.1 --to 10.1.1.3:{PORT_DUAL} --tos 0x28 --to2 10.1.1.2:{PORT_DUAL} --tos2 0x30 "
        f"--quiet >/tmp/live3_src_dual.log 2>&1 &\n"
    )
    if args.raw_mode == "ref":
        # Start lossless reference on m3016 loopback at the same instant
        bench.ssh_node(
            "m3016",
            f"nohup {RAW_BIN} --role source --ts-file {VID_FILE} --rate-kbps {args.rate_kbps} --loop "
            f"--to 127.0.0.1:{PORT_RAW} >/tmp/live3_src_raw.log 2>&1 &",
            timeout=15,
        )
    bench.ssh_node("m3001", m3001_cmd, timeout=20)

    vlc_res = setup_3way_vlc_on_m3016(raw_label, not args.no_vlc)

    print("\n================ 3-WAY SIDE-BY-SIDE LIVE VIDEO ACTIVE ================")
    print(f"  Per-Hop Loss:   Path A = {args.loss_a:g}%/hop | Path B = {args.loss_b:g}%/hop")
    print(f"  BATS Config:    K={args.k}, T={args.t}B, N={args.batches} (y={red_pct:.2f}%), 640x360@25fps 1.67Mbps")
    print(f"  m3016 3x VLC:   {vlc_res}  (Desktop script: Watch_3Way_SideBySide_VLC.sh)")
    print(f"    1) {raw_label:<18}: udp://@127.0.0.1:{VLC_PORT_RAW}  |  http://10.173.248.48:{args.http_port}/raw.ts")
    print(f"    2) SINGLE-PATH BATS  : udp://@127.0.0.1:{VLC_PORT_SINGLE}  |  http://10.173.248.48:{args.http_port}/single.ts")
    print(f"    3) DUAL-PATH BATS    : udp://@127.0.0.1:{VLC_PORT_DUAL}  |  http://10.173.248.48:{args.http_port}/dual.ts")
    print(f"  Live 3-Way Dashboard:  http://10.173.248.48:{args.http_port}/")
    print("  Atomic live loss switch (zero restart):")
    print("    python3 scripts/local/live_3way_demo.py loss --loss-a 3 --loss-b 0")
    print("    python3 scripts/local/live_3way_demo.py loss --loss-a 5 --loss-b 0")
    print("    python3 scripts/local/live_3way_demo.py loss --loss-a 5 --loss-b 5")
    print("======================================================================\n")


def cmd_loss(args: argparse.Namespace) -> None:
    if args.loss_a is None and args.loss_b is None:
        raise SystemExit("Specify --loss-a and/or --loss-b")
    safe_mutate_tc(args.loss_a, args.loss_b)
    la_py = "None" if args.loss_a is None else str(args.loss_a)
    lb_py = "None" if args.loss_b is None else str(args.loss_b)
    upd = (
        f"python3 - <<'PY'\n"
        f"import json, os\n"
        f"p = {STATE_FILE!r}\n"
        f"st = json.load(open(p)) if os.path.exists(p) else {{}}\n"
        f"la, lb = {la_py}, {lb_py}\n"
        f"if la is not None: st['loss_a'] = la\n"
        f"if lb is not None: st['loss_b'] = lb\n"
        f"json.dump(st, open(p, 'w'))\n"
        f"print(st)\n"
        f"PY"
    )
    out = bench.ssh_node("m3016", upd, check=False, timeout=15).stdout.strip()
    print(f"[3way-demo] atomic live loss updated: {out}")


def cmd_status(_args: argparse.Namespace) -> None:
    out = bench.ssh_node(
        "m3016",
        f"curl -s http://127.0.0.1:{M3016_HTTP_PORT}/status.json || echo '{{}}'",
        check=False,
        timeout=15,
    ).stdout.strip()
    try:
        d = json.loads(out)
    except Exception:
        print("3-way demo does not appear to be running.")
        return
    st = d.get("state", {})
    print(
        f"Loss A={st.get('loss_a','?')}%/hop, B={st.get('loss_b','?')}%/hop | N={st.get('batches','?')} (y={st.get('redundancy_pct','?')}%)\n"
        f"  1) RAW ({st.get('raw_mode','?')}):    survival={d['raw']['recent_pct']:.1f}% | rx={d['rx_mb']['raw']:.2f}MB\n"
        f"  2) SINGLE-PATH:  decode={d['single']['recent_pct']:.1f}% ({d['single']['gens_ok']}/{d['single']['gens_total']}) | Pkts A/B={d['single']['pkts_a']}/{d['single']['pkts_b']} | lat={d['single']['avg_lat_ms']:.1f}ms\n"
        f"  3) DUAL-PATH:    decode={d['dual']['recent_pct']:.1f}% ({d['dual']['gens_ok']}/{d['dual']['gens_total']}) | Pkts A/B={d['dual']['pkts_a']}/{d['dual']['pkts_b']} | lat={d['dual']['avg_lat_ms']:.1f}ms"
    )


def cmd_stop(args: argparse.Namespace) -> None:
    stop_3way(clear_tc=True, kill_vlc=True)
    print("[3way-demo] stopped all 3-way streams, closed demo VLCs, and cleared tc rules on all 12 VMs.")


def main() -> None:
    p = argparse.ArgumentParser(description="3-Way Side-by-Side Live Video Demo Controller")
    sub = p.add_subparsers(dest="cmd", required=True)

    ps = sub.add_parser("start", help="Start synchronized Raw + Single-Path + Dual-Path live streams")
    ps.add_argument("--raw-mode", choices=["udp", "ref"], default="udp", help="udp=6-hop raw UDP no-BATS, ref=lossless source reference")
    ps.add_argument("--loss-a", type=float, default=0.0)
    ps.add_argument("--loss-b", type=float, default=0.0)
    ps.add_argument("--k", type=int, default=DEFAULT_K)
    ps.add_argument("--t", type=int, default=DEFAULT_T)
    ps.add_argument("--batches", type=int, default=DEFAULT_BATCHES)
    ps.add_argument("--rate-kbps", type=int, default=DEFAULT_RATE_KBPS)
    ps.add_argument("--delay-ms", type=int, default=DEFAULT_DELAY_MS)
    ps.add_argument("--cap-mbps", type=int, default=DEFAULT_CAP_MBPS)
    ps.add_argument("--http-port", type=int, default=DEFAULT_HTTP_PORT)
    ps.add_argument("--no-vlc", action="store_true")
    ps.set_defaults(func=cmd_start)

    pl = sub.add_parser("loss", help="Atomically change per-hop loss without restarting playback")
    pl.add_argument("--loss-a", type=float, default=None)
    pl.add_argument("--loss-b", type=float, default=None)
    pl.set_defaults(func=cmd_loss)

    pst = sub.add_parser("status", help="Show live stats for all 3 streams")
    pst.set_defaults(func=cmd_status)

    px = sub.add_parser("stop", help="Stop all 3-way streams and restore tc rules")
    px.set_defaults(func=cmd_stop)

    args = p.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
