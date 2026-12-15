#!/usr/bin/env python3
"""Interactive Real-Time BATS Single-Path vs Dual-Path Video Streaming Controller.

Streams real H.264 MPEG-TS video live across the 12-VM 6-hop Proxmox mesh
(m3001 -> m3016) with hop-by-hop BATS recoding and real-time playback on:
  1) m3016 desktop VLC:        udp://@127.0.0.1:18001  (auto-launched if GUI active + Desktop icon)
  2) Laptop VLC / remote:      http://10.173.248.48:8088/live.ts
  3) Live telemetry dashboard: http://10.173.248.48:8088/

Supports atomic live packet-loss mutation (`tc qdisc change`) without restarting playback:
  python3 scripts/local/live_video_demo.py start --mode dual --loss-a 0 --loss-b 0
  python3 scripts/local/live_video_demo.py loss  --loss-a 5 --loss-b 0
  python3 scripts/local/live_video_demo.py start --mode single --loss-a 5
  python3 scripts/local/live_video_demo.py status
  python3 scripts/local/live_video_demo.py stop
"""

from __future__ import annotations

import argparse
import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_full_benchmark as bench  # noqa: E402

REMOTE_BIN = "/home/nclab/bats_multipath/bats_live_mp"
REMOTE_PSI = "/home/nclab/bats_multipath/psi_k256.txt"
REMOTE_VID = "/home/nclab/bats_multipath/demo_2500k_60s.ts"
LIVE_PORT = 19200
VLC_UDP_PORT = 18001
HTTP_UDP_PORT = 18002
M3016_HTTP_PORT = 18088
DEFAULT_HTTP_PORT = 8088

DEFAULT_K = 256
DEFAULT_T = 564
DEFAULT_BATCHES = 36
DEFAULT_SEED = "0xb1d2"
DEFAULT_RATE_KBPS = 2577
DEFAULT_DELAY_MS = 450
DEFAULT_FLUSH_MS = 4
DEFAULT_CAP_MBPS = 300

STATE_FILE = "/tmp/blmp_live_state.json"
STATS_CSV = "/tmp/blmp_live_gens.csv"

HTTP_SERVER_SCRIPT = r'''#!/usr/bin/env python3
"""Lightweight UDP MPEG-TS -> HTTP multi-client broadcaster + live status dashboard."""
import csv
import http.server
import json
import os
import socket
import socketserver
import threading
import time

UDP_PORT = int(os.environ.get("HTTP_UDP_PORT", "18002"))
HTTP_PORT = int(os.environ.get("M3016_HTTP_PORT", "18088"))
STATE_FILE = "/tmp/blmp_live_state.json"
STATS_CSV = "/tmp/blmp_live_gens.csv"

clients_lock = threading.Lock()
clients = []  # list of queue-like lists with lock/cond
rx_bytes_total = 0
rx_pkts_total = 0
start_ts = time.time()


class ClientPipe:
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
            if not self.buf:
                return b""
            return self.buf.pop(0)

    def close(self):
        with self.cond:
            self.closed = True
            self.cond.notify_all()


def udp_reader():
    global rx_bytes_total, rx_pkts_total
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    s.bind(("127.0.0.1", UDP_PORT))
    while True:
        data, _ = s.recvfrom(65536)
        rx_bytes_total += len(data)
        rx_pkts_total += 1
        with clients_lock:
            dead = []
            for c in clients:
                if c.closed:
                    dead.append(c)
                else:
                    c.push(data)
            for c in dead:
                clients.remove(c)


def read_status():
    state = {}
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE) as f:
                state = json.load(f)
        except Exception:
            pass
    rows = []
    if os.path.exists(STATS_CSV):
        try:
            with open(STATS_CSV) as f:
                rows = list(csv.DictReader(f))
        except Exception:
            pass
    recent = rows[-20:]
    ok_all = sum(1 for r in rows if r.get("ok") == "1")
    ok_rec = sum(1 for r in recent if r.get("ok") == "1")
    pa_rec = sum(int(r.get("pkts_a", 0) or 0) for r in recent)
    pb_rec = sum(int(r.get("pkts_b", 0) or 0) for r in recent)
    lats = [int(r.get("decode_ms", -1)) for r in recent if r.get("ok") == "1" and int(r.get("decode_ms", -1)) >= 0]
    return {
        "state": state,
        "gens_total": len(rows),
        "gens_ok_total": ok_all,
        "decode_pct_total": round(100.0 * ok_all / len(rows), 1) if rows else 0.0,
        "recent_window": len(recent),
        "decode_pct_recent": round(100.0 * ok_rec / len(recent), 1) if recent else 0.0,
        "recent_pkts_a": pa_rec,
        "recent_pkts_b": pb_rec,
        "recent_avg_lat_ms": round(sum(lats) / len(lats), 1) if lats else 0.0,
        "recent_gens": [
            {"gen": int(r["gen"]), "ok": int(r["ok"]), "a": int(r["pkts_a"]), "b": int(r["pkts_b"])}
            for r in recent
        ],
        "udp_rx_mb": round(rx_bytes_total / (1024 * 1024), 2),
        "uptime_s": round(time.time() - start_ts, 1),
    }


DASHBOARD_HTML = """<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>BATS Live Video Monitor (m3001 -> m3016)</title>
<style>
body{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;max-width:900px;margin:24px auto;padding:0 16px}
.card{background:#1e293b;border-radius:12px;padding:18px 22px;margin:14px 0;box-shadow:0 4px 16px rgba(0,0,0,.3)}
.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}
.kpi{background:#0f172a;border-radius:8px;padding:12px;text-align:center}
.kpi .v{font-size:28px;font-weight:700;color:#38bdf8}.kpi .l{font-size:12px;color:#94a3b8;margin-top:4px}
.bar{display:flex;gap:4px;margin-top:10px;height:28px}
.cell{flex:1;border-radius:4px;display:flex;align-items:center;justify-content:center;font-size:10px;font-weight:600}
.ok{background:#16a34a;color:#fff}.drop{background:#dc2626;color:#fff}
code{background:#0f172a;padding:4px 8px;border-radius:6px;color:#fbbf24}
</style></head><body>
<h2>BATS 6-Hop Live Video Transport Monitor (m3001 &rarr; m3016)</h2>
<div class="card">
  <div><b>Live VLC Network Stream URL:</b> <code id="url"></code></div>
  <div style="margin-top:8px;color:#94a3b8;font-size:13px">
    Open VLC &rarr; Media &rarr; Open Network Stream &rarr; paste the URL above (or run <code>vlc udp://@127.0.0.1:18001</code> on m3016).
  </div>
</div>
<div class="card">
  <div id="mode" style="font-size:16px;font-weight:600;margin-bottom:12px">Loading...</div>
  <div class="grid">
    <div class="kpi"><div class="v" id="pct">-</div><div class="l">Recent Decode Rate (last 20)</div></div>
    <div class="kpi"><div class="v" id="allpct">-</div><div class="l">Overall Decode Rate</div></div>
    <div class="kpi"><div class="v" id="ab">-</div><div class="l">Path A / Path B Pkts</div></div>
    <div class="kpi"><div class="v" id="lat">-</div><div class="l">Avg Decode Latency</div></div>
  </div>
  <div style="margin-top:14px;font-size:13px;color:#94a3b8">Last 20 Video Generations (Green = Decoded Smoothly, Red = Dropped/Freeze):</div>
  <div class="bar" id="bar"></div>
</div>
<script>
document.getElementById('url').textContent = location.origin + '/live.ts';
async function poll(){
  try{
    const r = await fetch('/status.json');
    const d = await r.json();
    const st = d.state || {};
    document.getElementById('mode').textContent =
      `Mode: ${(st.mode||'?').toUpperCase()} | Path A Loss: ${st.loss_a ?? '?'}%/hop | Path B Loss: ${st.loss_b ?? '?'}%/hop | K=${st.k||256}, N=${st.batches||39}`;
    const pct = document.getElementById('pct');
    pct.textContent = d.decode_pct_recent + '%';
    pct.style.color = d.decode_pct_recent >= 95 ? '#4ade80' : (d.decode_pct_recent >= 60 ? '#fbbf24' : '#f87171');
    document.getElementById('allpct').textContent = d.decode_pct_total + '% (' + d.gens_ok_total + '/' + d.gens_total + ')';
    document.getElementById('ab').textContent = d.recent_pkts_a + ' / ' + d.recent_pkts_b;
    document.getElementById('lat').textContent = d.recent_avg_lat_ms + ' ms';
    const bar = document.getElementById('bar');
    bar.innerHTML = '';
    for(const g of (d.recent_gens || [])){
      const el = document.createElement('div');
      el.className = 'cell ' + (g.ok ? 'ok' : 'drop');
      el.textContent = g.gen;
      el.title = `gen=${g.gen} ok=${g.ok} A=${g.a} B=${g.b}`;
      bar.appendChild(el);
    }
  }catch(e){}
}
poll(); setInterval(poll, 500);
</script></body></html>"""


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        if self.path == "/live.ts":
            self.send_response(200)
            self.send_header("Content-Type", "video/mp2t")
            self.send_header("Cache-Control", "no-cache, no-store")
            self.send_header("Connection", "close")
            self.end_headers()
            pipe = ClientPipe()
            with clients_lock:
                clients.append(pipe)
            try:
                while True:
                    chunk = pipe.pop(timeout=2.0)
                    if chunk is None:
                        break
                    if chunk:
                        self.wfile.write(chunk)
                        self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                pipe.close()
        elif self.path == "/status.json":
            body = json.dumps(read_status()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(body)
        else:
            body = DASHBOARD_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    t = threading.Thread(target=udp_reader, daemon=True)
    t.start()
    srv = ThreadedHTTPServer(("0.0.0.0", HTTP_PORT), Handler)
    srv.serve_forever()
'''


def apply_tc_dual(cap_mbps: int, loss_a: float, loss_b: float) -> None:
    """Install HTB + netem on all 11 forwarding hops so `tc qdisc change` is atomic."""
    m3001_script = f"""set -euo pipefail
sudo ethtool -K enp6s19 tso off gso off >/dev/null 2>&1 || true
sudo tc qdisc del dev enp6s19 root 2>/dev/null || true
sudo tc qdisc add dev enp6s19 root handle 1: htb default 30
sudo tc class add dev enp6s19 parent 1: classid 1:10 htb rate {cap_mbps}mbit ceil {cap_mbps}mbit burst 512k cburst 512k
sudo tc class add dev enp6s19 parent 1: classid 1:20 htb rate {cap_mbps}mbit ceil {cap_mbps}mbit burst 512k cburst 512k
sudo tc class add dev enp6s19 parent 1: classid 1:30 htb rate {cap_mbps * 2}mbit ceil {cap_mbps * 2}mbit
sudo tc qdisc add dev enp6s19 parent 1:10 handle 10: netem loss {loss_a:g}% limit 10000
sudo tc qdisc add dev enp6s19 parent 1:20 handle 20: netem loss {loss_b:g}% limit 10000
sudo tc filter add dev enp6s19 protocol ip parent 1: prio 1 u32 match ip tos 0x28 0xfc flowid 1:10
sudo tc filter add dev enp6s19 protocol ip parent 1: prio 1 u32 match ip tos 0x30 0xfc flowid 1:20
"""

    def relay_script(loss: float) -> str:
        return f"""set -euo pipefail
sudo ethtool -K enp6s19 tso off gso off >/dev/null 2>&1 || true
sudo tc qdisc del dev enp6s19 root 2>/dev/null || true
sudo tc qdisc add dev enp6s19 root handle 1: htb default 10
sudo tc class add dev enp6s19 parent 1: classid 1:10 htb rate {cap_mbps}mbit ceil {cap_mbps}mbit burst 512k cburst 512k
sudo tc qdisc add dev enp6s19 parent 1:10 handle 10: netem loss {loss:g}% limit 10000
"""

    bench.parallel_nodes(
        ["m3001"] + bench.PATH_A_NAMES + bench.PATH_B_NAMES,
        lambda n: bench.ssh_node(
            n,
            m3001_script
            if n == "m3001"
            else relay_script(loss_a if n in bench.PATH_A_NAMES else loss_b),
            timeout=25,
        ),
    )


def mutate_tc_loss(loss_a: float | None, loss_b: float | None) -> None:
    """Atomically mutate Path A and/or Path B per-hop netem loss without resetting queues."""
    tasks = []
    if loss_a is not None:
        tasks.append(("m3001", f"sudo tc qdisc change dev enp6s19 parent 1:10 handle 10: netem loss {loss_a:g}% limit 10000"))
        for n in bench.PATH_A_NAMES:
            tasks.append((n, f"sudo tc qdisc change dev enp6s19 parent 1:10 handle 10: netem loss {loss_a:g}% limit 10000"))
    if loss_b is not None:
        tasks.append(("m3001", f"sudo tc qdisc change dev enp6s19 parent 1:20 handle 20: netem loss {loss_b:g}% limit 10000"))
        for n in bench.PATH_B_NAMES:
            tasks.append((n, f"sudo tc qdisc change dev enp6s19 parent 1:10 handle 10: netem loss {loss_b:g}% limit 10000"))

    # Group per node to avoid simultaneous tc on m3001
    by_node: dict[str, list[str]] = {}
    for n, cmd in tasks:
        by_node.setdefault(n, []).append(cmd)
    bench.parallel_nodes(
        list(by_node.keys()),
        lambda n: bench.ssh_node(n, " && ".join(by_node[n]), timeout=20),
    )


def stop_live(clear_tc: bool = True) -> None:
    bench.parallel_nodes(
        bench.ALL_NODES,
        lambda n: bench.ssh_node(
            n,
            "pkill -9 -f bats_live_mp 2>/dev/null || true; "
            "pkill -9 -f blmp_http_server.py 2>/dev/null || true",
            check=False,
            timeout=15,
        ),
    )
    bench.ssh_be0("pkill -f 'ssh.*18088' 2>/dev/null || true", check=False, timeout=15)
    if clear_tc:
        bench.clear_tc()


def install_desktop_shortcut_and_maybe_vlc(launch_vlc: bool) -> bool:
    desktop_entry = """[Desktop Entry]
Type=Application
Name=Watch BATS Live Video (VLC)
Comment=Play live BATS decoded MPEG-TS stream on udp://@127.0.0.1:18001
Exec=vlc --network-caching=350 --no-video-title-show udp://@127.0.0.1:18001
Icon=vlc
Terminal=false
"""
    cmd = (
        f"cat <<'EOF' > /home/nclab/Desktop/Watch_BATS_Live_Video.desktop\n{desktop_entry}EOF\n"
        "chmod +x /home/nclab/Desktop/Watch_BATS_Live_Video.desktop\n"
    )
    bench.ssh_node("m3016", cmd, check=False, timeout=15)
    if not launch_vlc:
        return False

    # Auto-launch VLC if nclab has an active graphical X11/Wayland session on m3016
    launch_cmd = """
if pgrep -u nclab -f 'udp://@127.0.0.1:18001' >/dev/null 2>&1; then
    echo "VLC_ALREADY_RUNNING"
    exit 0
fi
DISP=""
for s in /tmp/.X11-unix/X*; do
    [ -S "$s" ] || continue
    owner=$(stat -c '%U' "$s" 2>/dev/null || true)
    if [ "$owner" = "nclab" ]; then
        DISP=":${s##*X}"
        break
    fi
done
if [ -n "$DISP" ] && pgrep -u nclab -f 'gnome-shell|xfce4-session|Xorg|Xwayland' >/dev/null 2>&1; then
    nohup env DISPLAY="$DISP" XDG_RUNTIME_DIR=/run/user/1000 \
        vlc --network-caching=350 --no-video-title-show udp://@127.0.0.1:18001 \
        >/tmp/blmp_vlc.log 2>&1 &
    echo "VLC_LAUNCHED:$DISP"
else
    echo "NO_ACTIVE_NCLAB_GUI"
fi
"""
    out = bench.ssh_node("m3016", launch_cmd, check=False, timeout=15).stdout.strip()
    return out.startswith("VLC_")


def cmd_start(args: argparse.Namespace) -> None:
    paths = 1 if args.mode == "single" else 2
    loss_a = args.loss_a
    loss_b = args.loss_b if paths == 2 else 0.0
    print(
        f"[live-demo] starting {args.mode.upper()}-PATH live video: "
        f"Path A={loss_a:g}%/hop, Path B={loss_b:g}%/hop, K={args.k}, T={args.t}, N={args.batches}, "
        f"rate={args.rate_kbps}kbps",
        flush=True,
    )
    stop_live(clear_tc=False)
    apply_tc_dual(args.cap_mbps, loss_a, loss_b)

    state = {
        "mode": args.mode,
        "paths": paths,
        "loss_a": loss_a,
        "loss_b": loss_b,
        "k": args.k,
        "t": args.t,
        "batches": args.batches,
        "rate_kbps": args.rate_kbps,
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    state_json = json.dumps(state)

    # Deploy & start HTTP broadcaster on m3016 + SSH forward from be0:8088 -> m3016:18088
    setup_m3016 = (
        f"cat <<'EOF' > /tmp/blmp_http_server.py\n{HTTP_SERVER_SCRIPT}\nEOF\n"
        f"cat <<'EOF' > {STATE_FILE}\n{state_json}\nEOF\n"
        f"rm -f {STATS_CSV} /tmp/blmp_dest.log /tmp/blmp_http.log\n"
        f"nohup env HTTP_UDP_PORT={HTTP_UDP_PORT} M3016_HTTP_PORT={M3016_HTTP_PORT} "
        f"python3 /tmp/blmp_http_server.py >/tmp/blmp_http.log 2>&1 &\n"
    )
    bench.ssh_node("m3016", setup_m3016, timeout=20)
    bench.ssh_be0(
        f"nohup ssh -i ~/.ssh/id_ed25519_bats -o StrictHostKeyChecking=no -N "
        f"-L 0.0.0.0:{args.http_port}:127.0.0.1:{M3016_HTTP_PORT} nclab@10.10.10.186 "
        f">/tmp/blmp_tunnel.log 2>&1 &",
        check=False,
        timeout=15,
    )

    # Start dest on m3016
    bench.ssh_node(
        "m3016",
        f"nohup {REMOTE_BIN} --role dest --bind 0.0.0.0 --listen {LIVE_PORT} --paths {paths} "
        f"--delay-ms {args.delay_ms} --coalesce-ms 8 --k {args.k} --t {args.t} "
        f"--seed {DEFAULT_SEED} --psi {REMOTE_PSI} --rate-kbps {args.rate_kbps} "
        f"--udp-out 127.0.0.1:{VLC_UDP_PORT} --udp-out2 127.0.0.1:{HTTP_UDP_PORT} "
        f"--stats-csv {STATS_CSV} >/tmp/blmp_dest.log 2>&1 &",
    )
    if not bench.wait_log("m3016", "/tmp/blmp_dest.log", "listening"):
        raise RuntimeError("m3016 bats_live_mp dest failed to start")

    # Start relays
    active_relays = bench.PATH_A_RELAYS if paths == 1 else bench.ALL_RELAYS

    def start_relay(spec: tuple[str, int, str, str, int]) -> None:
        node, pid, rx_ip, next_ip, rseed = spec
        tos = "0x28" if pid == 0 else "0x30"
        bench.ssh_node(
            node,
            f"rm -f /tmp/blmp_relay.log; nohup {REMOTE_BIN} --role relay "
            f"--bind {rx_ip} --listen {LIVE_PORT} --to {next_ip}:{LIVE_PORT} "
            f"--tos {tos} --flush-ms {DEFAULT_FLUSH_MS} --recode-seed {rseed} --quiet "
            f">/tmp/blmp_relay.log 2>&1 &",
        )
        if not bench.wait_log(node, "/tmp/blmp_relay.log", "listening"):
            raise RuntimeError(f"relay {node} failed to start")

    bench.parallel_nodes(active_relays, start_relay)

    # Start source on m3001 (looping live MPEG-TS)
    to2 = f"--to2 10.1.1.2:{LIVE_PORT} --tos2 0x30" if paths == 2 else ""
    bench.ssh_node(
        "m3001",
        f"rm -f /tmp/blmp_source.log; nohup {REMOTE_BIN} --role source "
        f"--ts-file {args.video} --rate-kbps {args.rate_kbps} --loop "
        f"--k {args.k} --t {args.t} --batches {args.batches} --seed {DEFAULT_SEED} --psi {REMOTE_PSI} "
        f"--tx-bind 10.1.1.1 --to 10.1.1.3:{LIVE_PORT} --tos 0x28 {to2} "
        f">/tmp/blmp_source.log 2>&1 &",
    )

    vlc_started = install_desktop_shortcut_and_maybe_vlc(not args.no_vlc)
    print("\n================ LIVE VIDEO STREAM ACTIVE ================")
    print(f"  Mode:            {args.mode.upper()}-PATH ({paths} x 6-hop BATS)")
    print(f"  Per-hop Loss:    Path A = {loss_a:g}%/hop | Path B = {loss_b:g}%/hop")
    print(f"  m3016 VLC URL:   udp://@127.0.0.1:{VLC_UDP_PORT}  (auto-launched={vlc_started}, Desktop icon ready)")
    print(f"  Remote VLC URL:  http://10.173.248.48:{args.http_port}/live.ts")
    print(f"  Live Dashboard:  http://10.173.248.48:{args.http_port}/")
    print("  Live loss change without restart:")
    print("    python3 scripts/local/live_video_demo.py loss --loss-a 5 --loss-b 0")
    print("    python3 scripts/local/live_video_demo.py loss --loss-a 5 --loss-b 5")
    print("==========================================================\n")


def cmd_loss(args: argparse.Namespace) -> None:
    if args.loss_a is None and args.loss_b is None:
        raise SystemExit("Specify at least one of --loss-a or --loss-b")
    mutate_tc_loss(args.loss_a, args.loss_b)
    # Update state file on m3016 so live dashboard reflects new loss immediately
    la_json = "None" if args.loss_a is None else str(args.loss_a)
    lb_json = "None" if args.loss_b is None else str(args.loss_b)
    upd = (
        f"python3 - <<'PY'\n"
        f"import json, os\n"
        f"p = {STATE_FILE!r}\n"
        f"st = json.load(open(p)) if os.path.exists(p) else {{}}\n"
        f"la, lb = {la_json}, {lb_json}\n"
        f"if la is not None: st['loss_a'] = la\n"
        f"if lb is not None: st['loss_b'] = lb\n"
        f"json.dump(st, open(p, 'w'))\n"
        f"print(st)\n"
        f"PY"
    )
    out = bench.ssh_node("m3016", upd, check=False, timeout=15).stdout.strip()
    print(f"[live-demo] updated loss live (atomic tc change): {out}")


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
        print("Live stream does not appear to be running.")
        return
    st = d.get("state", {})
    print(
        f"Mode={st.get('mode','?')} | Loss A={st.get('loss_a','?')}%/hop, B={st.get('loss_b','?')}%/hop | "
        f"Recent(last {d.get('recent_window',0)}): {d.get('decode_pct_recent',0):.1f}% decoded | "
        f"Overall: {d.get('gens_ok_total',0)}/{d.get('gens_total',0)} ({d.get('decode_pct_total',0):.1f}%) | "
        f"Pkts A/B={d.get('recent_pkts_a',0)}/{d.get('recent_pkts_b',0)} | "
        f"AvgLat={d.get('recent_avg_lat_ms',0):.1f}ms | RX={d.get('udp_rx_mb',0):.2f}MB"
    )


def cmd_stop(_args: argparse.Namespace) -> None:
    stop_live(clear_tc=True)
    print("[live-demo] stopped all live video processes and cleared tc rules on all 12 VMs.")


def main() -> None:
    p = argparse.ArgumentParser(description="Live BATS Single-Path vs Dual-Path Video Controller")
    sub = p.add_subparsers(dest="cmd", required=True)

    ps = sub.add_parser("start", help="Start live video streaming across 12-VM mesh")
    ps.add_argument("--mode", choices=["single", "dual"], default="dual")
    ps.add_argument("--loss-a", type=float, default=0.0, help="Path A per-hop loss %% (all 6 hops)")
    ps.add_argument("--loss-b", type=float, default=0.0, help="Path B per-hop loss %% (all 6 hops)")
    ps.add_argument("--k", type=int, default=DEFAULT_K)
    ps.add_argument("--t", type=int, default=DEFAULT_T)
    ps.add_argument("--batches", type=int, default=DEFAULT_BATCHES)
    ps.add_argument("--rate-kbps", type=int, default=DEFAULT_RATE_KBPS)
    ps.add_argument("--delay-ms", type=int, default=DEFAULT_DELAY_MS)
    ps.add_argument("--cap-mbps", type=int, default=DEFAULT_CAP_MBPS)
    ps.add_argument("--video", default=REMOTE_VID)
    ps.add_argument("--http-port", type=int, default=DEFAULT_HTTP_PORT)
    ps.add_argument("--no-vlc", action="store_true")
    ps.set_defaults(func=cmd_start)

    pl = sub.add_parser("loss", help="Atomically change per-hop packet loss while video is playing")
    pl.add_argument("--loss-a", type=float, default=None)
    pl.add_argument("--loss-b", type=float, default=None)
    pl.set_defaults(func=cmd_loss)

    pst = sub.add_parser("status", help="Show live decode rate and path packet stats")
    pst.set_defaults(func=cmd_status)

    px = sub.add_parser("stop", help="Stop live stream and clear tc rules")
    px.set_defaults(func=cmd_stop)

    args = p.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
