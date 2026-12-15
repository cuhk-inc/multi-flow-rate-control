/*
 * High-precision low-overhead node telemetry sampler (default 50 ms / 20 Hz).
 * Reads /proc/stat, /proc/meminfo, /proc/net/dev, and /proc/net/snmp on each
 * VM and writes per-interval CPU (total/user/sys/softirq/iowait), RAM, and
 * per-NIC TX/RX Mbps, PPS, drops, and UDP stack metrics to a CSV file.
 *
 * Standalone file in apps/bats_multipath/; does not modify any existing files.
 */
#define _GNU_SOURCE

#include <errno.h>
#include <inttypes.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static volatile sig_atomic_t g_stop = 0;

static void on_sig(int sig)
{
    (void)sig;
    g_stop = 1;
}

typedef struct {
    uint64_t user, nice, sys, idle, iowait, irq, softirq, steal;
} CpuSnap;

typedef struct {
    uint64_t rx_bytes, rx_pkts, rx_drop;
    uint64_t tx_bytes, tx_pkts, tx_drop;
} NicSnap;

typedef struct {
    uint64_t in_dgrams, out_dgrams, rcvbuf_err, in_err;
} UdpSnap;

typedef struct {
    double epoch_s;
    uint64_t mono_ns;
    CpuSnap cpu;
    double mem_used_mib;
    double mem_avail_mib;
    NicSnap nic[3]; /* 0: enp6s19, 1: enp6s20, 2: enp6s21 */
    UdpSnap udp;
} Snap;

static uint64_t get_mono_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static double get_epoch_s(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

static void read_cpu(CpuSnap *c)
{
    FILE *fp = fopen("/proc/stat", "r");
    char line[512];
    memset(c, 0, sizeof(*c));
    if (!fp) return;
    if (fgets(line, sizeof(line), fp)) {
        (void)sscanf(line, "cpu %" SCNu64 " %" SCNu64 " %" SCNu64 " %" SCNu64
                           " %" SCNu64 " %" SCNu64 " %" SCNu64 " %" SCNu64,
                     &c->user, &c->nice, &c->sys, &c->idle,
                     &c->iowait, &c->irq, &c->softirq, &c->steal);
    }
    fclose(fp);
}

static void read_mem(double *used_mib, double *avail_mib)
{
    FILE *fp = fopen("/proc/meminfo", "r");
    char line[256];
    uint64_t total_kb = 0, avail_kb = 0;
    *used_mib = 0.0;
    *avail_mib = 0.0;
    if (!fp) return;
    while (fgets(line, sizeof(line), fp)) {
        if (strncmp(line, "MemTotal:", 9) == 0) {
            (void)sscanf(line + 9, "%" SCNu64, &total_kb);
        } else if (strncmp(line, "MemAvailable:", 13) == 0) {
            (void)sscanf(line + 13, "%" SCNu64, &avail_kb);
        }
        if (total_kb && avail_kb) break;
    }
    fclose(fp);
    *avail_mib = (double)avail_kb / 1024.0;
    *used_mib = total_kb > avail_kb ? (double)(total_kb - avail_kb) / 1024.0 : 0.0;
}

static void read_net_dev(NicSnap nic[3])
{
    FILE *fp = fopen("/proc/net/dev", "r");
    char line[512];
    memset(nic, 0, 3 * sizeof(NicSnap));
    if (!fp) return;
    while (fgets(line, sizeof(line), fp)) {
        char *colon = strchr(line, ':');
        if (!colon) continue;
        *colon = '\0';
        char *name = line;
        while (*name == ' ' || *name == '\t') name++;
        int idx = -1;
        if (strcmp(name, "enp6s19") == 0) idx = 0;
        else if (strcmp(name, "enp6s20") == 0) idx = 1;
        else if (strcmp(name, "enp6s21") == 0) idx = 2;
        if (idx < 0) continue;
        uint64_t rb, rp, re, rd, rf, rfr, rc, rm;
        uint64_t tb, tp, te, td, tf, tco, tca, tcm;
        int n = sscanf(colon + 1,
                       "%" SCNu64 " %" SCNu64 " %" SCNu64 " %" SCNu64
                       " %" SCNu64 " %" SCNu64 " %" SCNu64 " %" SCNu64
                       " %" SCNu64 " %" SCNu64 " %" SCNu64 " %" SCNu64
                       " %" SCNu64 " %" SCNu64 " %" SCNu64 " %" SCNu64,
                       &rb, &rp, &re, &rd, &rf, &rfr, &rc, &rm,
                       &tb, &tp, &te, &td, &tf, &tco, &tca, &tcm);
        if (n >= 12) {
            nic[idx].rx_bytes = rb;
            nic[idx].rx_pkts = rp;
            nic[idx].rx_drop = rd + re;
            nic[idx].tx_bytes = tb;
            nic[idx].tx_pkts = tp;
            nic[idx].tx_drop = td + te;
        }
    }
    fclose(fp);
}

static void read_udp_snmp(UdpSnap *u)
{
    FILE *fp = fopen("/proc/net/snmp", "r");
    char hdr[512], val[512];
    memset(u, 0, sizeof(*u));
    if (!fp) return;
    while (fgets(hdr, sizeof(hdr), fp)) {
        if (strncmp(hdr, "Udp:", 4) == 0) {
            if (fgets(val, sizeof(val), fp) && strncmp(val, "Udp:", 4) == 0) {
                uint64_t in_dg = 0, no_ports = 0, in_err = 0, out_dg = 0, rcv_err = 0;
                (void)sscanf(val + 4, "%" SCNu64 " %" SCNu64 " %" SCNu64 " %" SCNu64 " %" SCNu64,
                             &in_dg, &no_ports, &in_err, &out_dg, &rcv_err);
                u->in_dgrams = in_dg;
                u->in_err = in_err;
                u->out_dgrams = out_dg;
                u->rcvbuf_err = rcv_err;
            }
            break;
        }
    }
    fclose(fp);
}

static void take_snap(Snap *s)
{
    s->epoch_s = get_epoch_s();
    s->mono_ns = get_mono_ns();
    read_cpu(&s->cpu);
    read_mem(&s->mem_used_mib, &s->mem_avail_mib);
    read_net_dev(s->nic);
    read_udp_snmp(&s->udp);
}

static uint64_t diff_u64(uint64_t cur, uint64_t prev)
{
    return cur >= prev ? cur - prev : 0;
}

int main(int argc, char **argv)
{
    const char *out_path = "/tmp/node_telemetry.csv";
    const char *node_name = "node";
    int interval_ms = 50;

    for (int i = 1; i < argc; i++) {
        const char *a = argv[i];
        const char *v = (i + 1 < argc) ? argv[i + 1] : NULL;
        if (strcmp(a, "--out") == 0 && v) { out_path = v; i++; }
        else if (strcmp(a, "--node") == 0 && v) { node_name = v; i++; }
        else if (strcmp(a, "--interval-ms") == 0 && v) { interval_ms = atoi(v); i++; }
    }
    if (interval_ms < 10) interval_ms = 10;

    signal(SIGTERM, on_sig);
    signal(SIGINT, on_sig);

    FILE *out = fopen(out_path, "w");
    if (!out) {
        perror("fopen");
        return 1;
    }
    setvbuf(out, NULL, _IOLBF, 0);
    fprintf(out,
            "node,epoch_s,t_rel_s,"
            "cpu_total_pct,cpu_user_pct,cpu_sys_pct,cpu_softirq_pct,cpu_iowait_pct,"
            "mem_used_mib,mem_avail_mib,"
            "enp6s19_rx_mbps,enp6s19_tx_mbps,enp6s19_rx_pps,enp6s19_tx_pps,enp6s19_rx_drop,enp6s19_tx_drop,"
            "enp6s20_rx_mbps,enp6s20_tx_mbps,enp6s20_rx_pps,enp6s20_tx_pps,enp6s20_rx_drop,enp6s20_tx_drop,"
            "enp6s21_rx_mbps,enp6s21_tx_mbps,enp6s21_rx_pps,enp6s21_tx_pps,enp6s21_rx_drop,enp6s21_tx_drop,"
            "udp_in_pps,udp_out_pps,udp_rcvbuf_err\n");

    Snap prev, cur;
    take_snap(&prev);
    uint64_t t0_ns = prev.mono_ns;
    uint64_t next_ns = t0_ns + (uint64_t)interval_ms * 1000000ull;

    while (!g_stop) {
        struct timespec ts;
        ts.tv_sec = (time_t)(next_ns / 1000000000ull);
        ts.tv_nsec = (long)(next_ns % 1000000000ull);
        while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL) == EINTR) {
            if (g_stop) break;
        }
        if (g_stop) break;

        take_snap(&cur);
        double dt = (double)(cur.mono_ns - prev.mono_ns) * 1e-9;
        if (dt > 0.005) {
            uint64_t du = diff_u64(cur.cpu.user, prev.cpu.user) + diff_u64(cur.cpu.nice, prev.cpu.nice);
            uint64_t ds = diff_u64(cur.cpu.sys, prev.cpu.sys);
            uint64_t di = diff_u64(cur.cpu.idle, prev.cpu.idle);
            uint64_t dw = diff_u64(cur.cpu.iowait, prev.cpu.iowait);
            uint64_t dq = diff_u64(cur.cpu.irq, prev.cpu.irq);
            uint64_t df = diff_u64(cur.cpu.softirq, prev.cpu.softirq);
            uint64_t dt_st = diff_u64(cur.cpu.steal, prev.cpu.steal);
            uint64_t ctot = du + ds + di + dw + dq + df + dt_st;
            double cpu_tot = ctot ? 100.0 * (double)(ctot - di - dw) / (double)ctot : 0.0;
            double cpu_usr = ctot ? 100.0 * (double)du / (double)ctot : 0.0;
            double cpu_sys = ctot ? 100.0 * (double)(ds + dq) / (double)ctot : 0.0;
            double cpu_sirq = ctot ? 100.0 * (double)df / (double)ctot : 0.0;
            double cpu_iow = ctot ? 100.0 * (double)dw / (double)ctot : 0.0;

            double t_rel = (double)(cur.mono_ns - t0_ns) * 1e-9;
            fprintf(out, "%s,%.4f,%.3f,%.2f,%.2f,%.2f,%.2f,%.2f,%.1f,%.1f",
                    node_name, cur.epoch_s, t_rel,
                    cpu_tot, cpu_usr, cpu_sys, cpu_sirq, cpu_iow,
                    cur.mem_used_mib, cur.mem_avail_mib);
            for (int k = 0; k < 3; k++) {
                double rx_mbps = (double)diff_u64(cur.nic[k].rx_bytes, prev.nic[k].rx_bytes) * 8.0 / (dt * 1e6);
                double tx_mbps = (double)diff_u64(cur.nic[k].tx_bytes, prev.nic[k].tx_bytes) * 8.0 / (dt * 1e6);
                double rx_pps = (double)diff_u64(cur.nic[k].rx_pkts, prev.nic[k].rx_pkts) / dt;
                double tx_pps = (double)diff_u64(cur.nic[k].tx_pkts, prev.nic[k].tx_pkts) / dt;
                uint64_t rx_drp = diff_u64(cur.nic[k].rx_drop, prev.nic[k].rx_drop);
                uint64_t tx_drp = diff_u64(cur.nic[k].tx_drop, prev.nic[k].tx_drop);
                fprintf(out, ",%.2f,%.2f,%.0f,%.0f,%" PRIu64 ",%" PRIu64,
                        rx_mbps, tx_mbps, rx_pps, tx_pps, rx_drp, tx_drp);
            }
            double udp_in = (double)diff_u64(cur.udp.in_dgrams, prev.udp.in_dgrams) / dt;
            double udp_out = (double)diff_u64(cur.udp.out_dgrams, prev.udp.out_dgrams) / dt;
            uint64_t udp_err = diff_u64(cur.udp.rcvbuf_err, prev.udp.rcvbuf_err);
            fprintf(out, ",%.0f,%.0f,%" PRIu64 "\n", udp_in, udp_out, udp_err);
        }
        prev = cur;
        next_ns += (uint64_t)interval_ms * 1000000ull;
        uint64_t now = get_mono_ns();
        if (next_ns < now) next_ns = now + (uint64_t)interval_ms * 1000000ull;
    }
    fclose(out);
    return 0;
}
