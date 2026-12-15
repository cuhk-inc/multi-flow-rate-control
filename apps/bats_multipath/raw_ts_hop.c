/* 6-Hop Raw UDP MPEG-TS Streamer / Relay / Synchronized Receiver (raw_ts_hop).
 *
 * Companion to bats_live_mp for 3-way side-by-side live video comparison:
 *   1) Raw UDP (zero BATS coding, same 6 hops + same tc netem loss)
 *   2) Single-Path BATS (bats_live_mp, Path A)
 *   3) Dual-Path BATS   (bats_live_mp, Path A + Path B)
 *
 * Prepends an 8-byte header ('RTS0' + u32 seq) on the wire so dest tracks
 * exact raw packet survival rate, then strips it and emits pure 1316-byte
 * MPEG-TS UDP datagrams aligned by --delay-ms with BATS playout.
 */

#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define RAW_MAGIC   0x52545330u /* 'RTS0' */
#define RAW_HDR_LEN 8
#define TS_PKT      188
#define TS_CHUNK    (7 * TS_PKT) /* 1316 bytes */

static volatile sig_atomic_t g_stop = 0;

static void on_sig(int s) { (void)s; g_stop = 1; }

static uint64_t now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000ull + (uint64_t)ts.tv_nsec / 1000ull;
}

static uint64_t now_ms(void) { return now_us() / 1000ull; }

static void wr_u32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24);
    p[1] = (uint8_t)((v >> 16) & 0xFFu);
    p[2] = (uint8_t)((v >> 8) & 0xFFu);
    p[3] = (uint8_t)(v & 0xFFu);
}

static uint32_t rd_u32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8) | (uint32_t)p[3];
}

static int parse_hostport(const char *s, struct sockaddr_in *out) {
    const char *c = strrchr(s, ':');
    if (!c || c == s || !c[1]) return -1;
    char host[128];
    size_t n = (size_t)(c - s);
    if (n >= sizeof(host)) return -1;
    memcpy(host, s, n);
    host[n] = '\0';
    int port = atoi(c + 1);
    if (port <= 0 || port > 65535) return -1;
    memset(out, 0, sizeof(*out));
    out->sin_family = AF_INET;
    out->sin_port = htons((uint16_t)port);
    return inet_pton(AF_INET, host, &out->sin_addr) == 1 ? 0 : -1;
}

static int open_udp(const char *bind_ip, int port, int tos, int nonblock) {
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) { perror("socket"); return -1; }
    int one = 1, bufsz = 4 * 1024 * 1024;
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufsz, sizeof(bufsz));
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bufsz, sizeof(bufsz));
    if (tos >= 0) (void)setsockopt(fd, IPPROTO_IP, IP_TOS, &tos, sizeof(tos));
    if (bind_ip || port > 0) {
        struct sockaddr_in sa;
        memset(&sa, 0, sizeof(sa));
        sa.sin_family = AF_INET;
        sa.sin_port = htons((uint16_t)(port > 0 ? port : 0));
        if (bind_ip && bind_ip[0]) {
            if (inet_pton(AF_INET, bind_ip, &sa.sin_addr) != 1) { close(fd); return -1; }
        } else {
            sa.sin_addr.s_addr = htonl(INADDR_ANY);
        }
        if (bind(fd, (struct sockaddr *)&sa, sizeof(sa)) != 0) { perror("bind"); close(fd); return -1; }
    }
    if (nonblock) {
        int fl = fcntl(fd, F_GETFL, 0);
        if (fl >= 0) (void)fcntl(fd, F_SETFL, fl | O_NONBLOCK);
    }
    return fd;
}

static void sleep_until_us(uint64_t tgt) {
    while (!g_stop) {
        uint64_t cur = now_us();
        if (cur >= tgt) break;
        uint64_t d = tgt - cur;
        if (d > 30000ull) d = 30000ull;
        struct timespec ts = { (time_t)(d / 1000000ull), (long)((d % 1000000ull) * 1000ull) };
        nanosleep(&ts, NULL);
    }
}

static int run_source(const char *ts_file, int rate_kbps, int loop,
                      const char *tx_bind, const char *to_str, int tos)
{
    struct sockaddr_in peer;
    if (!ts_file || !to_str || parse_hostport(to_str, &peer) != 0) {
        fprintf(stderr, "raw_ts_hop: source requires --ts-file and --to\n");
        return 1;
    }
    FILE *fp = fopen(ts_file, "rb");
    if (!fp) { perror("fopen"); return 1; }
    int fd = open_udp(tx_bind, 0, tos, 0);
    if (fd < 0) { fclose(fp); return 1; }

    uint8_t pkt[RAW_HDR_LEN + TS_CHUNK];
    double kbps = rate_kbps > 0 ? (double)rate_kbps : 1670.0;
    uint64_t pkt_us = (uint64_t)((double)TS_CHUNK * 8.0 * 1000.0 / kbps);
    uint64_t t0 = now_us();
    uint32_t seq = 0;

    fprintf(stderr, "raw-ts-hop: source rate=%dkbps to=%s tos=0x%x\n",
            rate_kbps, to_str, tos >= 0 ? tos : 0);
    fflush(stderr);

    while (!g_stop) {
        size_t got = fread(pkt + RAW_HDR_LEN, 1, TS_CHUNK, fp);
        if (got < TS_PKT) {
            if (loop) {
                clearerr(fp);
                fseek(fp, 0, SEEK_SET);
                continue;
            }
            break;
        }
        size_t valid = (got / TS_PKT) * TS_PKT;
        wr_u32(pkt + 0, RAW_MAGIC);
        wr_u32(pkt + 4, seq);
        sleep_until_us(t0 + (uint64_t)seq * pkt_us);
        if (g_stop) break;
        (void)sendto(fd, pkt, RAW_HDR_LEN + valid, 0, (struct sockaddr *)&peer, sizeof(peer));
        seq++;
    }
    fclose(fp);
    close(fd);
    return 0;
}

static int run_relay(const char *bind_ip, int listen_port, const char *to_str, int tos) {
    struct sockaddr_in peer;
    if (listen_port <= 0 || !to_str || parse_hostport(to_str, &peer) != 0) {
        fprintf(stderr, "raw_ts_hop: relay requires --listen and --to\n");
        return 1;
    }
    int rx = open_udp(bind_ip, listen_port, -1, 1);
    int tx = open_udp(NULL, 0, tos, 0);
    if (rx < 0 || tx < 0) return 1;
    fprintf(stderr, "raw-ts-hop: listening role=relay bind=%s:%d next=%s tos=0x%x\n",
            bind_ip ? bind_ip : "0.0.0.0", listen_port, to_str, tos >= 0 ? tos : 0);
    fflush(stderr);

    uint8_t buf[2048];
    while (!g_stop) {
        struct pollfd pfd = { .fd = rx, .events = POLLIN, .revents = 0 };
        if (poll(&pfd, 1, 50) > 0 && (pfd.revents & POLLIN)) {
            for (;;) {
                ssize_t n = recv(rx, buf, sizeof(buf), 0);
                if (n <= 0) break;
                (void)sendto(tx, buf, (size_t)n, 0, (struct sockaddr *)&peer, sizeof(peer));
            }
        }
    }
    close(rx);
    close(tx);
    return 0;
}

#define DELAY_Q_CAP 512
typedef struct {
    uint64_t emit_ms;
    int len;
    uint8_t data[TS_CHUNK];
} DelayPkt;

static int run_dest(const char *bind_ip, int listen_port, int delay_ms,
                    const char *out1_str, const char *out2_str, const char *stats_csv)
{
    struct sockaddr_in p1, p2;
    int has1 = 0, has2 = 0, fd1 = -1, fd2 = -1;
    if (out1_str && parse_hostport(out1_str, &p1) == 0) {
        fd1 = open_udp(NULL, 0, -1, 0);
        has1 = (fd1 >= 0);
    }
    if (out2_str && parse_hostport(out2_str, &p2) == 0) {
        fd2 = open_udp(NULL, 0, -1, 0);
        has2 = (fd2 >= 0);
    }
    int rx = open_udp(bind_ip, listen_port, -1, 1);
    if (rx < 0) return 1;

    FILE *csv = NULL;
    if (stats_csv) {
        csv = fopen(stats_csv, "w");
        if (csv) {
            fprintf(csv, "win,rx_pkts,exp_pkts,recv_pct\n");
            fflush(csv);
        }
    }

    fprintf(stderr, "raw-ts-hop: listening role=dest bind=%s:%d delay_ms=%d\n",
            bind_ip ? bind_ip : "0.0.0.0", listen_port, delay_ms);
    fflush(stderr);

    DelayPkt *q = (DelayPkt *)calloc(DELAY_Q_CAP, sizeof(DelayPkt));
    int head = 0, tail = 0, count = 0;
    uint8_t buf[2048];
    uint64_t win_start_ms = now_ms();
    uint32_t win_id = 0, win_rx = 0, win_first_seq = 0, win_last_seq = 0;
    int win_has_seq = 0;

    while (!g_stop) {
        struct pollfd pfd = { .fd = rx, .events = POLLIN, .revents = 0 };
        (void)poll(&pfd, 1, 5);
        uint64_t now = now_ms();

        if (pfd.revents & POLLIN) {
            for (;;) {
                ssize_t n = recv(rx, buf, sizeof(buf), 0);
                if (n <= RAW_HDR_LEN) break;
                if (rd_u32(buf) != RAW_MAGIC) continue;
                uint32_t seq = rd_u32(buf + 4);
                int pay_len = (int)n - RAW_HDR_LEN;
                if (pay_len > TS_CHUNK) pay_len = TS_CHUNK;

                if (!win_has_seq) {
                    win_first_seq = seq;
                    win_last_seq = seq;
                    win_has_seq = 1;
                } else {
                    if (seq > win_last_seq) win_last_seq = seq;
                    if (seq < win_first_seq) win_first_seq = seq;
                }
                win_rx++;

                if (delay_ms <= 0) {
                    if (has1) (void)sendto(fd1, buf + RAW_HDR_LEN, (size_t)pay_len, 0, (struct sockaddr *)&p1, sizeof(p1));
                    if (has2) (void)sendto(fd2, buf + RAW_HDR_LEN, (size_t)pay_len, 0, (struct sockaddr *)&p2, sizeof(p2));
                } else {
                    if (count == DELAY_Q_CAP) {
                        head = (head + 1) % DELAY_Q_CAP;
                        count--;
                    }
                    q[tail].emit_ms = now + (uint64_t)delay_ms;
                    q[tail].len = pay_len;
                    memcpy(q[tail].data, buf + RAW_HDR_LEN, (size_t)pay_len);
                    tail = (tail + 1) % DELAY_Q_CAP;
                    count++;
                }
            }
        }

        while (count > 0 && now >= q[head].emit_ms) {
            if (has1) (void)sendto(fd1, q[head].data, (size_t)q[head].len, 0, (struct sockaddr *)&p1, sizeof(p1));
            if (has2) (void)sendto(fd2, q[head].data, (size_t)q[head].len, 0, (struct sockaddr *)&p2, sizeof(p2));
            head = (head + 1) % DELAY_Q_CAP;
            count--;
        }

        if (csv && now >= win_start_ms + 500ull) {
            uint32_t exp = win_has_seq ? (win_last_seq - win_first_seq + 1u) : 0u;
            double pct = exp > 0 ? (100.0 * (double)win_rx / (double)exp) : 0.0;
            if (pct > 100.0) pct = 100.0;
            fprintf(csv, "%u,%u,%u,%.1f\n", win_id++, win_rx, exp, pct);
            fflush(csv);
            win_start_ms = now;
            win_rx = 0;
            win_has_seq = 0;
        }
    }

    if (csv) fclose(csv);
    free(q);
    close(rx);
    if (fd1 >= 0) close(fd1);
    if (fd2 >= 0) close(fd2);
    return 0;
}

int main(int argc, char **argv) {
    const char *role = NULL, *bind_ip = NULL, *tx_bind = NULL, *to_str = NULL;
    const char *ts_file = NULL, *out1 = NULL, *out2 = NULL, *stats_csv = NULL;
    int listen_port = 0, tos = -1, rate_kbps = 1670, loop = 0, delay_ms = 0;

    for (int i = 1; i < argc; i++) {
        const char *a = argv[i], *v = (i + 1 < argc) ? argv[i + 1] : NULL;
        if (strcmp(a, "--role") == 0 && v) { role = v; i++; }
        else if (strcmp(a, "--bind") == 0 && v) { bind_ip = v; i++; }
        else if (strcmp(a, "--tx-bind") == 0 && v) { tx_bind = v; i++; }
        else if (strcmp(a, "--listen") == 0 && v) { listen_port = atoi(v); i++; }
        else if (strcmp(a, "--to") == 0 && v) { to_str = v; i++; }
        else if (strcmp(a, "--tos") == 0 && v) { tos = (int)strtol(v, NULL, 0); i++; }
        else if (strcmp(a, "--ts-file") == 0 && v) { ts_file = v; i++; }
        else if (strcmp(a, "--rate-kbps") == 0 && v) { rate_kbps = atoi(v); i++; }
        else if (strcmp(a, "--delay-ms") == 0 && v) { delay_ms = atoi(v); i++; }
        else if (strcmp(a, "--udp-out") == 0 && v) { out1 = v; i++; }
        else if (strcmp(a, "--udp-out2") == 0 && v) { out2 = v; i++; }
        else if (strcmp(a, "--stats-csv") == 0 && v) { stats_csv = v; i++; }
        else if (strcmp(a, "--loop") == 0) { loop = 1; }
    }
    signal(SIGINT, on_sig);
    signal(SIGTERM, on_sig);
    signal(SIGPIPE, SIG_IGN);

    if (!role) return 1;
    if (strcmp(role, "source") == 0) return run_source(ts_file, rate_kbps, loop, tx_bind, to_str, tos);
    if (strcmp(role, "relay") == 0) return run_relay(bind_ip, listen_port, to_str, tos);
    if (strcmp(role, "dest") == 0) return run_dest(bind_ip, listen_port, delay_ms, out1, out2, stats_csv);
    return 1;
}
