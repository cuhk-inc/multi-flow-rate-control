/* Dual-Path Real-Time Video Transport over BATS (bats_live_mp).
 *
 * Built for the 12-VM 6-hop Proxmox dual-path mesh (m3001 -> m3016):
 *   - Source: streams real MPEG-TS video (--ts-file with CBR pacing, or live --udp-in)
 *     in real-time generations (K symbols x T bytes), encodes with bats_encode, and
 *     stripes batches across 1 path (--to) or 2 disjoint paths (--to + --to2, DSCP ToS).
 *   - Relay: hop-by-hop bats_recode on each intermediate VM (RX bound to RX_IP, unbound
 *     TX socket with IP_TOS so Linux routes out enp6s19 cleanly).
 *   - Dest: reassembles & decodes generations before --delay-ms playout deadline,
 *     emits decoded MPEG-TS smoothly via UDP (--udp-out / --udp-out2) for live VLC
 *     playback, optionally saves decoded .ts (--save-ts) and per-gen CSV (--stats-csv).
 *
 * Standalone companion program in apps/bats_multipath/; does not modify tracked files.
 */

#define _POSIX_C_SOURCE 200809L

#include "bats_codec.h"
#include "psi_default.h"
extern int psi_load(const char *path);

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#define BLMP_MAGIC     0x424C4D50u /* 'BLMP' */
#define BLMP_VERSION   1u
#define BLMP_TYPE_DATA 1u
#define BLMP_TYPE_END  2u
#define BLMP_HDR_LEN   40
#define BLMP_MAX_K     1024
#define BLMP_MAX_T     1400
#define BLMP_MAX_SYMS  4096
#define TS_PKT_SIZE    188
#define TS_UDP_CHUNK   (7 * TS_PKT_SIZE) /* 1316 bytes = 7 MPEG-TS packets */

static volatile sig_atomic_t g_stop = 0;

static void on_sig(int sig) {
    (void)sig;
    g_stop = 1;
}

static uint64_t now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000ull + (uint64_t)ts.tv_nsec / 1000ull;
}

static uint64_t now_ms(void) {
    return now_us() / 1000ull;
}

static void sleep_until_us(uint64_t target_us) {
    while (!g_stop) {
        uint64_t cur = now_us();
        if (cur >= target_us) {
            break;
        }
        uint64_t diff = target_us - cur;
        if (diff > 50000ull) {
            diff = 50000ull;
        }
        struct timespec req;
        req.tv_sec = (time_t)(diff / 1000000ull);
        req.tv_nsec = (long)((diff % 1000000ull) * 1000ull);
        nanosleep(&req, NULL);
    }
}

static void log_msg(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "bats-live-mp: ");
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
    fflush(stderr);
    va_end(ap);
}

static void *xcalloc(size_t n, size_t sz) {
    void *p = calloc(n ? n : 1, sz ? sz : 1);
    if (!p) {
        log_msg("out of memory (%zu x %zu)", n, sz);
        exit(1);
    }
    return p;
}

/* ---- CRC32 (IEEE 802.3) ---- */
static uint32_t g_crc_table[256];
static int g_crc_ready = 0;

static void crc_init(void) {
    if (g_crc_ready) {
        return;
    }
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++) {
            c = (c & 1u) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        }
        g_crc_table[i] = c;
    }
    g_crc_ready = 1;
}

static uint32_t crc32_ieee(const uint8_t *p, size_t n) {
    uint32_t c = 0xFFFFFFFFu;
    crc_init();
    for (size_t i = 0; i < n; i++) {
        c = g_crc_table[(c ^ p[i]) & 0xFFu] ^ (c >> 8);
    }
    return c ^ 0xFFFFFFFFu;
}

/* ---- Endian helpers ---- */
static void wr_u16(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)(v >> 8);
    p[1] = (uint8_t)(v & 0xFFu);
}
static void wr_u32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24);
    p[1] = (uint8_t)((v >> 16) & 0xFFu);
    p[2] = (uint8_t)((v >> 8) & 0xFFu);
    p[3] = (uint8_t)(v & 0xFFu);
}
static uint16_t rd_u16(const uint8_t *p) {
    return (uint16_t)(((uint16_t)p[0] << 8) | p[1]);
}
static uint32_t rd_u32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8) | (uint32_t)p[3];
}

/* ---- Packet Header ---- */
typedef struct {
    uint8_t type;
    uint16_t flow;
    uint32_t gen;
    uint16_t batch;
    uint16_t K;
    uint16_t T;
    uint16_t n_batches;
    uint32_t payload_bytes;
    uint32_t pts_ms;
    uint32_t crc;
    uint8_t coeff[BATS_M];
} BlmpHdr;

static int pack_hdr(uint8_t *dst, const BlmpHdr *h, const uint8_t *payload) {
    memset(dst, 0, BLMP_HDR_LEN);
    wr_u32(dst + 0, BLMP_MAGIC);
    dst[4] = BLMP_VERSION;
    dst[5] = h->type;
    wr_u16(dst + 6, h->flow);
    wr_u32(dst + 8, h->gen);
    wr_u16(dst + 12, h->batch);
    wr_u16(dst + 14, h->K);
    wr_u16(dst + 16, h->T);
    wr_u16(dst + 18, h->n_batches);
    wr_u32(dst + 20, h->payload_bytes);
    wr_u32(dst + 24, h->pts_ms);
    wr_u32(dst + 28, h->crc);
    memcpy(dst + 32, h->coeff, BATS_M);
    if (h->type == BLMP_TYPE_DATA) {
        if (h->T < 1 || h->T > BLMP_MAX_T || !payload) {
            return -1;
        }
        memcpy(dst + BLMP_HDR_LEN, payload, h->T);
        return BLMP_HDR_LEN + h->T;
    }
    return BLMP_HDR_LEN;
}

static int unpack_pkt(const uint8_t *pkt, int len, BlmpHdr *h, const uint8_t **payload) {
    if (len < BLMP_HDR_LEN || rd_u32(pkt) != BLMP_MAGIC || pkt[4] != BLMP_VERSION) {
        return -1;
    }
    memset(h, 0, sizeof(*h));
    h->type = pkt[5];
    h->flow = rd_u16(pkt + 6);
    h->gen = rd_u32(pkt + 8);
    h->batch = rd_u16(pkt + 12);
    h->K = rd_u16(pkt + 14);
    h->T = rd_u16(pkt + 16);
    h->n_batches = rd_u16(pkt + 18);
    h->payload_bytes = rd_u32(pkt + 20);
    h->pts_ms = rd_u32(pkt + 24);
    h->crc = rd_u32(pkt + 28);
    memcpy(h->coeff, pkt + 32, BATS_M);
    if (h->type == BLMP_TYPE_END) {
        *payload = NULL;
        return 0;
    }
    if (h->type != BLMP_TYPE_DATA) {
        return -1;
    }
    if (h->K < 1 || h->K > BLMP_MAX_K || h->T < 1 || h->T > BLMP_MAX_T || h->n_batches < 1) {
        return -1;
    }
    if (h->payload_bytes == 0 || (uint64_t)h->payload_bytes > (uint64_t)h->K * (uint64_t)h->T) {
        return -1;
    }
    if (len < BLMP_HDR_LEN + (int)h->T) {
        return -1;
    }
    *payload = pkt + BLMP_HDR_LEN;
    return 0;
}

/* ---- Socket helpers ---- */
static int parse_hostport(const char *s, struct sockaddr_in *out) {
    const char *colon = strrchr(s, ':');
    if (!colon || colon == s || colon[1] == '\0') {
        return -1;
    }
    char host[128];
    size_t hlen = (size_t)(colon - s);
    if (hlen >= sizeof(host)) {
        return -1;
    }
    memcpy(host, s, hlen);
    host[hlen] = '\0';
    char *end = NULL;
    long port = strtol(colon + 1, &end, 10);
    if (!end || *end != '\0' || port <= 0 || port > 65535) {
        return -1;
    }
    memset(out, 0, sizeof(*out));
    out->sin_family = AF_INET;
    out->sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, host, &out->sin_addr) != 1) {
        return -1;
    }
    return 0;
}

static int open_udp_sock(const char *bind_ip, int port, int tos, int nonblock) {
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("socket");
        return -1;
    }
    int one = 1;
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    int bufsz = 8 * 1024 * 1024;
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufsz, sizeof(bufsz));
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bufsz, sizeof(bufsz));
    if (tos >= 0) {
        if (setsockopt(fd, IPPROTO_IP, IP_TOS, &tos, sizeof(tos)) != 0) {
            perror("setsockopt IP_TOS");
        }
    }
    if (bind_ip != NULL || port > 0) {
        struct sockaddr_in sa;
        memset(&sa, 0, sizeof(sa));
        sa.sin_family = AF_INET;
        sa.sin_port = htons((uint16_t)(port > 0 ? port : 0));
        if (bind_ip && bind_ip[0] != '\0') {
            if (inet_pton(AF_INET, bind_ip, &sa.sin_addr) != 1) {
                log_msg("invalid bind ip: %s", bind_ip);
                close(fd);
                return -1;
            }
        } else {
            sa.sin_addr.s_addr = htonl(INADDR_ANY);
        }
        if (bind(fd, (struct sockaddr *)&sa, sizeof(sa)) != 0) {
            perror("bind");
            close(fd);
            return -1;
        }
    }
    if (nonblock) {
        int fl = fcntl(fd, F_GETFL, 0);
        if (fl >= 0) {
            (void)fcntl(fd, F_SETFL, fl | O_NONBLOCK);
        }
    }
    return fd;
}

static int send_udp(int fd, const struct sockaddr_in *peer, const uint8_t *buf, int len) {
    for (int tries = 0; tries < 20; tries++) {
        ssize_t n = sendto(fd, buf, (size_t)len, 0, (const struct sockaddr *)peer, sizeof(*peer));
        if (n == len) {
            return 0;
        }
        if (n < 0 && (errno == EINTR)) {
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == ENOBUFS)) {
            struct timespec ts = {0, 200000}; /* 0.2 ms */
            nanosleep(&ts, NULL);
            continue;
        }
        return -1;
    }
    return -1;
}

static int install_psi(const char *path) {
    if (path && path[0] != '\0') {
        if (!psi_load(path)) {
            log_msg("failed to load psi: %s", path);
            return -1;
        }
        return 0;
    }
    if (!psi_set(psi_line_w, psi_line_D)) {
        log_msg("failed to set default psi");
        return -1;
    }
    return 0;
}

/* ---- Config ---- */
typedef struct {
    const char *role;
    const char *bind_ip;
    const char *tx_bind_ip;
    int listen_port;
    const char *to_str;
    const char *to2_str;
    int tos;
    int tos2;
    const char *ts_file;
    int udp_in_port;
    const char *udp_out_str;
    const char *udp_out2_str;
    const char *save_ts;
    const char *stats_csv;
    const char *psi_path;
    int K;
    int T;
    int n_batches;
    int rate_kbps;
    int chunk_ms;
    int loop;
    int duration_sec;
    int flush_ms;
    int delay_ms;
    int coalesce_ms;
    int window;
    int idle_sec;
    uint16_t flow;
    uint64_t seed;
    uint64_t recode_seed;
    int quiet;
    int paths;
} Config;

/* ============================================================================
 * SOURCE
 * ============================================================================ */
static int send_generation(
    int fd1, const struct sockaddr_in *peer1,
    int fd2, const struct sockaddr_in *peer2, int dual,
    const uint8_t *src_padded, uint32_t payload_bytes,
    int K, int T, int n_batches, uint64_t seed,
    uint32_t gen, uint32_t pts_ms, uint16_t flow,
    uint64_t gen_start_us, uint64_t pace_span_us,
    uint64_t *sent_a, uint64_t *sent_b)
{
    uint32_t crc = crc32_ieee(src_padded, payload_bytes);
    size_t pkt_len = (size_t)BLMP_HDR_LEN + (size_t)T;
    uint8_t *coeff_a = (uint8_t *)xcalloc(BATS_M * BATS_M, 1);
    uint8_t *pay_a = (uint8_t *)xcalloc(BATS_M, (size_t)T);
    uint8_t *coeff_b = (uint8_t *)xcalloc(BATS_M * BATS_M, 1);
    uint8_t *pay_b = (uint8_t *)xcalloc(BATS_M, (size_t)T);
    uint8_t *pkt = (uint8_t *)xcalloc(1, pkt_len);

    if (!dual) {
        for (int b = 0; b < n_batches && !g_stop; b++) {
            if (pace_span_us > 0 && n_batches > 1 && b > 0) {
                uint64_t tgt = gen_start_us + (pace_span_us * (uint64_t)b) / (uint64_t)n_batches;
                if (tgt > now_us() + 200ull) {
                    sleep_until_us(tgt);
                }
            }
            if (bats_encode(src_padded, K, T, seed, (uint32_t)b, coeff_a, pay_a) != 0) {
                goto fail;
            }
            for (int j = 0; j < BATS_M && !g_stop; j++) {
                BlmpHdr h;
                memset(&h, 0, sizeof(h));
                h.type = BLMP_TYPE_DATA;
                h.flow = flow;
                h.gen = gen;
                h.batch = (uint16_t)b;
                h.K = (uint16_t)K;
                h.T = (uint16_t)T;
                h.n_batches = (uint16_t)n_batches;
                h.payload_bytes = payload_bytes;
                h.pts_ms = pts_ms;
                h.crc = crc;
                memcpy(h.coeff, coeff_a + (size_t)j * BATS_M, BATS_M);
                int len = pack_hdr(pkt, &h, pay_a + (size_t)j * (size_t)T);
                if (len < 0) {
                    goto fail;
                }
                if (send_udp(fd1, peer1, pkt, len) != 0) {
                    goto fail;
                }
                (*sent_a)++;
            }
        }
    } else {
        /* Dual-path batch striping: even batches -> Path 1, odd batches -> Path 2.
         * Pace between batch pairs (2k, 2k+1), sending each 8-pkt batch tightly so
         * relays collect all surviving packets of a batch before hop-by-hop recode. */
        int n_pairs = (n_batches + 1) / 2;
        for (int b = 0; b < n_batches && !g_stop; b += 2) {
            int pair_idx = b / 2;
            if (pace_span_us > 0 && n_pairs > 1 && pair_idx > 0) {
                uint64_t tgt = gen_start_us + (pace_span_us * (uint64_t)pair_idx) / (uint64_t)n_pairs;
                if (tgt > now_us() + 200ull) {
                    sleep_until_us(tgt);
                }
            }
            int has_b = (b + 1 < n_batches);
            if (bats_encode(src_padded, K, T, seed, (uint32_t)b, coeff_a, pay_a) != 0) {
                goto fail;
            }
            if (has_b) {
                if (bats_encode(src_padded, K, T, seed, (uint32_t)(b + 1), coeff_b, pay_b) != 0) {
                    goto fail;
                }
            }
            for (int j = 0; j < BATS_M && !g_stop; j++) {
                BlmpHdr h;
                memset(&h, 0, sizeof(h));
                h.type = BLMP_TYPE_DATA;
                h.flow = flow;
                h.gen = gen;
                h.batch = (uint16_t)b;
                h.K = (uint16_t)K;
                h.T = (uint16_t)T;
                h.n_batches = (uint16_t)n_batches;
                h.payload_bytes = payload_bytes;
                h.pts_ms = pts_ms;
                h.crc = crc;
                memcpy(h.coeff, coeff_a + (size_t)j * BATS_M, BATS_M);
                int len = pack_hdr(pkt, &h, pay_a + (size_t)j * (size_t)T);
                if (len < 0) {
                    goto fail;
                }
                if (send_udp(fd1, peer1, pkt, len) != 0) {
                    goto fail;
                }
                (*sent_a)++;

                if (has_b) {
                    h.batch = (uint16_t)(b + 1);
                    memcpy(h.coeff, coeff_b + (size_t)j * BATS_M, BATS_M);
                    len = pack_hdr(pkt, &h, pay_b + (size_t)j * (size_t)T);
                    if (len < 0) {
                        goto fail;
                    }
                    if (send_udp(fd2, peer2, pkt, len) != 0) {
                        goto fail;
                    }
                    (*sent_b)++;
                }
            }
        }
    }

    free(coeff_a);
    free(pay_a);
    free(coeff_b);
    free(pay_b);
    free(pkt);
    return 0;

fail:
    free(coeff_a);
    free(pay_a);
    free(coeff_b);
    free(pay_b);
    free(pkt);
    return -1;
}

static void send_end_burst(int fd1, const struct sockaddr_in *peer1,
                           int fd2, const struct sockaddr_in *peer2, int dual,
                           uint16_t flow, uint32_t total_gens, uint32_t pts_ms)
{
    uint8_t pkt[BLMP_HDR_LEN];
    BlmpHdr h;
    memset(&h, 0, sizeof(h));
    h.type = BLMP_TYPE_END;
    h.flow = flow;
    h.gen = total_gens;
    h.pts_ms = pts_ms;
    int len = pack_hdr(pkt, &h, NULL);
    for (int i = 0; i < 6; i++) {
        (void)send_udp(fd1, peer1, pkt, len);
        if (dual) {
            (void)send_udp(fd2, peer2, pkt, len);
        }
        struct timespec ts = {0, 5000000}; /* 5 ms */
        nanosleep(&ts, NULL);
    }
}

static int run_source(const Config *cfg) {
    if (!cfg->to_str) {
        log_msg("source requires --to IP:PORT");
        return 1;
    }
    if (!cfg->ts_file && cfg->udp_in_port <= 0) {
        log_msg("source requires --ts-file PATH or --udp-in PORT");
        return 1;
    }
    if (cfg->K < 1 || cfg->K > BLMP_MAX_K || cfg->T < 1 || cfg->T > BLMP_MAX_T) {
        log_msg("invalid K=%d or T=%d", cfg->K, cfg->T);
        return 1;
    }
    if (install_psi(cfg->psi_path) != 0) {
        return 1;
    }

    struct sockaddr_in peer1, peer2;
    if (parse_hostport(cfg->to_str, &peer1) != 0) {
        log_msg("invalid --to %s", cfg->to_str);
        return 1;
    }
    int dual = 0;
    if (cfg->to2_str) {
        if (parse_hostport(cfg->to2_str, &peer2) != 0) {
            log_msg("invalid --to2 %s", cfg->to2_str);
            return 1;
        }
        dual = 1;
    }

    int fd1 = open_udp_sock(cfg->tx_bind_ip, 0, cfg->tos, 0);
    if (fd1 < 0) {
        return 1;
    }
    int fd2 = -1;
    if (dual) {
        fd2 = open_udp_sock(cfg->tx_bind_ip, 0, cfg->tos2, 0);
        if (fd2 < 0) {
            close(fd1);
            return 1;
        }
    }

    int n_batches = cfg->n_batches > 0 ? cfg->n_batches : ((cfg->K + cfg->K / 4 + BATS_M - 1) / BATS_M);
    size_t gen_bytes = (size_t)cfg->K * (size_t)cfg->T;
    uint8_t *buf = (uint8_t *)xcalloc(1, gen_bytes);

    log_msg("role=source paths=%d K=%d T=%d batches=%d gen_bytes=%zu rate_kbps=%d tos=0x%x tos2=0x%x",
            dual ? 2 : 1, cfg->K, cfg->T, n_batches, gen_bytes, cfg->rate_kbps,
            cfg->tos >= 0 ? cfg->tos : 0, cfg->tos2 >= 0 ? cfg->tos2 : 0);

    uint64_t t0_us = now_us();
    uint64_t sent_a = 0, sent_b = 0;
    uint64_t total_bytes = 0;
    uint32_t gen = 0;
    uint32_t last_pts = 0;

    if (cfg->ts_file) {
        FILE *fp = fopen(cfg->ts_file, "rb");
        if (!fp) {
            perror("fopen ts-file");
            free(buf);
            close(fd1);
            if (fd2 >= 0) close(fd2);
            return 1;
        }
        double rate_kbps = cfg->rate_kbps > 0 ? (double)cfg->rate_kbps : 2500.0;
        uint64_t gen_dur_us = (uint64_t)((double)gen_bytes * 8.0 * 1000.0 / rate_kbps);
        if (gen_dur_us < 20000ull) gen_dur_us = 20000ull;
        uint64_t pace_span_us = (gen_dur_us * 65ull) / 100ull;

        while (!g_stop) {
            if (cfg->duration_sec > 0 && (now_us() - t0_us) >= (uint64_t)cfg->duration_sec * 1000000ull) {
                break;
            }
            size_t got = 0;
            while (got < gen_bytes && !g_stop) {
                size_t r = fread(buf + got, 1, gen_bytes - got, fp);
                if (r > 0) {
                    got += r;
                    continue;
                }
                if (cfg->loop) {
                    clearerr(fp);
                    fseek(fp, 0, SEEK_SET);
                    /* Keep TS packet alignment on loop boundary */
                    size_t rem = got % TS_PKT_SIZE;
                    if (rem != 0) {
                        got -= rem;
                    }
                    if (r == 0 && feof(fp)) {
                        break;
                    }
                } else {
                    break;
                }
            }
            if (got == 0) {
                break;
            }
            if (got < gen_bytes) {
                memset(buf + got, 0, gen_bytes - got);
            }

            uint64_t sched_us = t0_us + (uint64_t)gen * gen_dur_us;
            sleep_until_us(sched_us);
            if (g_stop) {
                break;
            }
            uint32_t pts_ms = (uint32_t)(((uint64_t)gen * gen_dur_us) / 1000ull);
            last_pts = pts_ms;
            if (send_generation(fd1, &peer1, fd2, &peer2, dual, buf, (uint32_t)got,
                                cfg->K, cfg->T, n_batches, cfg->seed, gen, pts_ms, cfg->flow,
                                sched_us, pace_span_us, &sent_a, &sent_b) != 0) {
                log_msg("send_generation failed at gen=%u", gen);
                break;
            }
            total_bytes += got;
            if (!cfg->quiet && (gen < 5 || gen % 10 == 0)) {
                log_msg("sent gen=%u pts=%ums bytes=%zu pkts_a=%" PRIu64 " pkts_b=%" PRIu64,
                        gen, pts_ms, got, sent_a, sent_b);
            }
            gen++;
        }
        fclose(fp);
    } else {
        /* Live UDP MPEG-TS input mode (--udp-in PORT) */
        int in_fd = open_udp_sock("127.0.0.1", cfg->udp_in_port, -1, 1);
        if (in_fd < 0) {
            free(buf);
            close(fd1);
            if (fd2 >= 0) close(fd2);
            return 1;
        }
        log_msg("listening for live MPEG-TS on 127.0.0.1:%d", cfg->udp_in_port);
        int chunk_ms = cfg->chunk_ms > 0 ? cfg->chunk_ms : 250;
        size_t fill = 0;
        uint64_t chunk_start_ms = 0;
        uint8_t tmp[4096];

        while (!g_stop) {
            if (cfg->duration_sec > 0 && gen > 0 &&
                (now_us() - t0_us) >= (uint64_t)cfg->duration_sec * 1000000ull) {
                break;
            }
            struct pollfd pfd;
            pfd.fd = in_fd;
            pfd.events = POLLIN;
            int wait = 20;
            if (fill > 0) {
                uint64_t elapsed = now_ms() - chunk_start_ms;
                wait = elapsed >= (uint64_t)chunk_ms ? 0 : (int)((uint64_t)chunk_ms - elapsed);
                if (wait > 20) wait = 20;
            }
            int pr = poll(&pfd, 1, wait);
            if (pr > 0 && (pfd.revents & POLLIN)) {
                for (;;) {
                    ssize_t r = recv(in_fd, tmp, sizeof(tmp), 0);
                    if (r <= 0) {
                        break;
                    }
                    if (fill == 0) {
                        if (gen == 0) t0_us = now_us();
                        chunk_start_ms = now_ms();
                    }
                    size_t off = 0;
                    while (off < (size_t)r) {
                        size_t take = (size_t)r - off;
                        if (take > gen_bytes - fill) {
                            take = gen_bytes - fill;
                        }
                        memcpy(buf + fill, tmp + off, take);
                        fill += take;
                        off += take;
                        if (fill == gen_bytes) {
                            uint32_t pts_ms = (uint32_t)((now_us() - t0_us) / 1000ull);
                            last_pts = pts_ms;
                            send_generation(fd1, &peer1, fd2, &peer2, dual, buf, (uint32_t)fill,
                                            cfg->K, cfg->T, n_batches, cfg->seed, gen, pts_ms,
                                            cfg->flow, now_us(), 15000ull, &sent_a, &sent_b);
                            total_bytes += fill;
                            gen++;
                            fill = 0;
                            chunk_start_ms = now_ms();
                        }
                    }
                }
            }
            if (fill >= TS_PKT_SIZE && (now_ms() - chunk_start_ms) >= (uint64_t)chunk_ms) {
                size_t valid = (fill / TS_PKT_SIZE) * TS_PKT_SIZE;
                memset(buf + valid, 0, gen_bytes - valid);
                uint32_t pts_ms = (uint32_t)((now_us() - t0_us) / 1000ull);
                last_pts = pts_ms;
                send_generation(fd1, &peer1, fd2, &peer2, dual, buf, (uint32_t)valid,
                                cfg->K, cfg->T, n_batches, cfg->seed, gen, pts_ms,
                                cfg->flow, now_us(), 10000ull, &sent_a, &sent_b);
                total_bytes += valid;
                gen++;
                if (fill > valid) {
                    memmove(buf, buf + valid, fill - valid);
                    fill -= valid;
                    chunk_start_ms = now_ms();
                } else {
                    fill = 0;
                }
            }
        }
        close(in_fd);
    }

    send_end_burst(fd1, &peer1, fd2, &peer2, dual, cfg->flow, gen, last_pts);
    uint64_t elapsed_ms = (now_us() - t0_us) / 1000ull;
    log_msg("SOURCE_SUMMARY gens=%u bytes=%" PRIu64 " pkts_a=%" PRIu64 " pkts_b=%" PRIu64 " elapsed_ms=%" PRIu64,
            gen, total_bytes, sent_a, sent_b, elapsed_ms);

    free(buf);
    close(fd1);
    if (fd2 >= 0) close(fd2);
    return 0;
}

/* ============================================================================
 * RELAY (hop-by-hop bats_recode)
 * ============================================================================ */
typedef struct {
    int used;
    uint16_t flow;
    uint32_t gen;
    uint16_t batch;
    uint16_t K;
    uint16_t T;
    uint16_t n_batches;
    uint32_t payload_bytes;
    uint32_t pts_ms;
    uint32_t crc;
    int n;
    int sent_n;
    int forwards;
    uint64_t last_rx_ms;
    uint8_t coeff[BATS_M * BATS_M];
    uint8_t *payload; /* BATS_M * T */
} Bucket;

typedef struct {
    Bucket *buckets;
    int cap;
    int flush_ms;
    int window;
    uint64_t recode_state;
    uint32_t max_gen;
    int has_gen;
    uint64_t rx_pkts;
    uint64_t tx_pkts;
    uint64_t recoded_batches;
    int tx_fd;
    struct sockaddr_in peer;
} RelayState;

static void bucket_clear(Bucket *b) {
    free(b->payload);
    memset(b, 0, sizeof(*b));
}

static int relay_forward(RelayState *r, Bucket *b) {
    if (b->n <= b->sent_n || b->n <= 0 || b->forwards >= 2) {
        b->sent_n = b->n;
        return 0;
    }
    uint8_t coeff_out[BATS_M * BATS_M];
    uint8_t *pay_out = (uint8_t *)xcalloc(BATS_M, b->T);
    uint8_t *pkt = (uint8_t *)xcalloc(1, (size_t)BLMP_HDR_LEN + b->T);
    int n_out = 0;

    int rc = bats_recode(b->coeff, b->payload, b->n, b->T, &r->recode_state,
                         coeff_out, pay_out, &n_out);
    if (rc != 0 || n_out != BATS_M) {
        free(pay_out);
        free(pkt);
        return -1;
    }
    for (int j = 0; j < n_out; j++) {
        BlmpHdr h;
        memset(&h, 0, sizeof(h));
        h.type = BLMP_TYPE_DATA;
        h.flow = b->flow;
        h.gen = b->gen;
        h.batch = b->batch;
        h.K = b->K;
        h.T = b->T;
        h.n_batches = b->n_batches;
        h.payload_bytes = b->payload_bytes;
        h.pts_ms = b->pts_ms;
        h.crc = b->crc;
        memcpy(h.coeff, coeff_out + (size_t)j * BATS_M, BATS_M);
        int len = pack_hdr(pkt, &h, pay_out + (size_t)j * b->T);
        if (len > 0) {
            (void)send_udp(r->tx_fd, &r->peer, pkt, len);
            r->tx_pkts++;
        }
    }
    b->sent_n = b->n;
    b->forwards++;
    r->recoded_batches++;
    free(pay_out);
    free(pkt);
    return 0;
}

static Bucket *relay_find_bucket(RelayState *r, uint16_t flow, uint32_t gen, uint16_t batch) {
    int free_idx = -1;
    int old_idx = -1;
    uint64_t oldest = UINT64_MAX;
    for (int i = 0; i < r->cap; i++) {
        Bucket *b = &r->buckets[i];
        if (b->used) {
            if (b->flow == flow && b->gen == gen && b->batch == batch) {
                return b;
            }
            if (b->last_rx_ms < oldest) {
                oldest = b->last_rx_ms;
                old_idx = i;
            }
        } else if (free_idx < 0) {
            free_idx = i;
        }
    }
    int idx = free_idx;
    if (idx < 0) {
        if (r->cap < 4096) {
            int ncap = r->cap ? r->cap * 2 : 256;
            r->buckets = (Bucket *)realloc(r->buckets, (size_t)ncap * sizeof(Bucket));
            if (!r->buckets) {
                exit(1);
            }
            memset(r->buckets + r->cap, 0, (size_t)(ncap - r->cap) * sizeof(Bucket));
            idx = r->cap;
            r->cap = ncap;
        } else {
            idx = old_idx >= 0 ? old_idx : 0;
            bucket_clear(&r->buckets[idx]);
        }
    }
    Bucket *b = &r->buckets[idx];
    b->used = 1;
    b->flow = flow;
    b->gen = gen;
    b->batch = batch;
    return b;
}

static void relay_expire(RelayState *r) {
    if (!r->has_gen || r->max_gen < (uint32_t)r->window) {
        return;
    }
    uint32_t cut = r->max_gen - (uint32_t)r->window;
    for (int i = 0; i < r->cap; i++) {
        if (r->buckets[i].used && r->buckets[i].gen < cut) {
            bucket_clear(&r->buckets[i]);
        }
    }
}

static int run_relay(const Config *cfg) {
    if (cfg->listen_port <= 0 || !cfg->to_str) {
        log_msg("relay requires --listen PORT and --to IP:PORT");
        return 1;
    }
    RelayState r;
    memset(&r, 0, sizeof(r));
    r.flush_ms = cfg->flush_ms > 0 ? cfg->flush_ms : 4;
    r.window = cfg->window > 0 ? cfg->window : 32;
    r.recode_state = cfg->recode_seed ? cfg->recode_seed : 0xB175E1ull;
    if (parse_hostport(cfg->to_str, &r.peer) != 0) {
        log_msg("invalid --to %s", cfg->to_str);
        return 1;
    }
    int rx_fd = open_udp_sock(cfg->bind_ip, cfg->listen_port, -1, 1);
    if (rx_fd < 0) {
        return 1;
    }
    /* TX socket stays unbound unless --tx-bind is specified so Linux picks outbound NIC */
    r.tx_fd = open_udp_sock(cfg->tx_bind_ip, 0, cfg->tos, 0);
    if (r.tx_fd < 0) {
        close(rx_fd);
        return 1;
    }

    log_msg("listening role=relay bind=%s:%d next=%s tos=0x%x flush_ms=%d",
            cfg->bind_ip ? cfg->bind_ip : "0.0.0.0", cfg->listen_port, cfg->to_str,
            cfg->tos >= 0 ? cfg->tos : 0, r.flush_ms);

    uint8_t buf[BLMP_HDR_LEN + BLMP_MAX_T + 64];
    uint64_t last_rx = 0;

    while (!g_stop) {
        uint64_t now = now_ms();
        int wait = 20;
        for (int i = 0; i < r.cap; i++) {
            Bucket *b = &r.buckets[i];
            if (b->used && b->n > b->sent_n && b->forwards < 2) {
                uint64_t due = b->last_rx_ms + (uint64_t)r.flush_ms;
                int w = due <= now ? 0 : (int)(due - now);
                if (w < wait) wait = w;
            }
        }
        if (cfg->idle_sec > 0 && last_rx > 0 && now >= last_rx + (uint64_t)cfg->idle_sec * 1000ull) {
            break;
        }

        struct pollfd pfd = { .fd = rx_fd, .events = POLLIN, .revents = 0 };
        int pr = poll(&pfd, 1, wait);
        now = now_ms();
        if (pr > 0 && (pfd.revents & POLLIN)) {
            for (;;) {
                ssize_t n = recv(rx_fd, buf, sizeof(buf), 0);
                if (n <= 0) {
                    break;
                }
                BlmpHdr h;
                const uint8_t *payload = NULL;
                if (unpack_pkt(buf, (int)n, &h, &payload) != 0) {
                    continue;
                }
                last_rx = now;
                r.rx_pkts++;
                if (h.type == BLMP_TYPE_END) {
                    /* Flush all pending partial buckets before forwarding END */
                    for (int i = 0; i < r.cap; i++) {
                        if (r.buckets[i].used && r.buckets[i].n > r.buckets[i].sent_n) {
                            (void)relay_forward(&r, &r.buckets[i]);
                        }
                    }
                    (void)send_udp(r.tx_fd, &r.peer, buf, (int)n);
                    r.tx_pkts++;
                    continue;
                }
                if (!r.has_gen || h.gen > r.max_gen) {
                    r.max_gen = h.gen;
                    r.has_gen = 1;
                    relay_expire(&r);
                }
                if (r.max_gen >= (uint32_t)r.window && h.gen < r.max_gen - (uint32_t)r.window) {
                    continue;
                }
                Bucket *b = relay_find_bucket(&r, h.flow, h.gen, h.batch);
                if (!b->payload) {
                    b->K = h.K;
                    b->T = h.T;
                    b->n_batches = h.n_batches;
                    b->payload_bytes = h.payload_bytes;
                    b->pts_ms = h.pts_ms;
                    b->crc = h.crc;
                    b->payload = (uint8_t *)xcalloc(BATS_M, h.T);
                }
                if (b->n < BATS_M) {
                    int dup = 0;
                    for (int k = 0; k < b->n; k++) {
                        if (memcmp(b->coeff + (size_t)k * BATS_M, h.coeff, BATS_M) == 0) {
                            dup = 1;
                            break;
                        }
                    }
                    if (!dup) {
                        memcpy(b->coeff + (size_t)b->n * BATS_M, h.coeff, BATS_M);
                        memcpy(b->payload + (size_t)b->n * b->T, payload, b->T);
                        b->n++;
                        b->last_rx_ms = now;
                        if (b->n >= BATS_M) {
                            (void)relay_forward(&r, b);
                        }
                    }
                }
            }
        }
        now = now_ms();
        for (int i = 0; i < r.cap; i++) {
            Bucket *b = &r.buckets[i];
            if (b->used && b->n > b->sent_n && b->forwards < 2 &&
                now >= b->last_rx_ms + (uint64_t)r.flush_ms) {
                (void)relay_forward(&r, b);
            }
        }
    }

    log_msg("RELAY_SUMMARY rx_pkts=%" PRIu64 " tx_pkts=%" PRIu64 " recoded_batches=%" PRIu64,
            r.rx_pkts, r.tx_pkts, r.recoded_batches);
    for (int i = 0; i < r.cap; i++) {
        bucket_clear(&r.buckets[i]);
    }
    free(r.buckets);
    close(rx_fd);
    close(r.tx_fd);
    return 0;
}

/* ============================================================================
 * DESTINATION (bats_decode + smooth MPEG-TS UDP emitter + CSV stats)
 * ============================================================================ */
#define EMIT_Q_CAP 32

typedef struct {
    uint8_t *data;
    uint32_t len;
    uint32_t dur_ms;
} EmitItem;

typedef struct {
    int fd1;
    struct sockaddr_in peer1;
    int has_out1;
    int fd2;
    struct sockaddr_in peer2;
    int has_out2;
    EmitItem q[EMIT_Q_CAP];
    int head, tail, count;
    int stop;
    pthread_mutex_t mu;
    pthread_cond_t cv;
    pthread_t th;
    int started;
} UdpPacer;

static void *pacer_thread(void *arg) {
    UdpPacer *p = (UdpPacer *)arg;
    for (;;) {
        pthread_mutex_lock(&p->mu);
        while (p->count == 0 && !p->stop) {
            pthread_cond_wait(&p->cv, &p->mu);
        }
        if (p->count == 0 && p->stop) {
            pthread_mutex_unlock(&p->mu);
            break;
        }
        EmitItem it = p->q[p->head];
        p->head = (p->head + 1) % EMIT_Q_CAP;
        p->count--;
        pthread_mutex_unlock(&p->mu);

        /* Pace 1316-byte MPEG-TS datagrams smoothly over ~80% of generation duration */
        uint32_t n_chunks = (it.len + TS_UDP_CHUNK - 1u) / TS_UDP_CHUNK;
        uint64_t span_us = (uint64_t)(it.dur_ms > 20 ? it.dur_ms : 20) * 800ull; /* 80% */
        uint64_t t0 = now_us();
        uint32_t off = 0;
        for (uint32_t i = 0; i < n_chunks && off < it.len; i++) {
            uint32_t sz = it.len - off;
            if (sz > TS_UDP_CHUNK) sz = TS_UDP_CHUNK;
            if (p->has_out1) {
                (void)send_udp(p->fd1, &p->peer1, it.data + off, (int)sz);
            }
            if (p->has_out2) {
                (void)send_udp(p->fd2, &p->peer2, it.data + off, (int)sz);
            }
            off += sz;
            if (n_chunks > 1 && i + 1 < n_chunks) {
                uint64_t tgt = t0 + (span_us * (uint64_t)(i + 1)) / (uint64_t)n_chunks;
                uint64_t cur = now_us();
                if (tgt > cur + 150ull) {
                    struct timespec ts;
                    uint64_t d = tgt - cur;
                    ts.tv_sec = (time_t)(d / 1000000ull);
                    ts.tv_nsec = (long)((d % 1000000ull) * 1000ull);
                    nanosleep(&ts, NULL);
                }
            }
        }
        free(it.data);
    }
    return NULL;
}

static void pacer_push(UdpPacer *p, const uint8_t *data, uint32_t len, uint32_t dur_ms) {
    if (!p->started || (!p->has_out1 && !p->has_out2) || len == 0) {
        return;
    }
    uint8_t *copy = (uint8_t *)xcalloc(1, len);
    memcpy(copy, data, len);
    pthread_mutex_lock(&p->mu);
    if (p->count == EMIT_Q_CAP) {
        /* Drop oldest to prevent unbounded lag in real-time playback */
        free(p->q[p->head].data);
        p->head = (p->head + 1) % EMIT_Q_CAP;
        p->count--;
    }
    p->q[p->tail].data = copy;
    p->q[p->tail].len = len;
    p->q[p->tail].dur_ms = dur_ms;
    p->tail = (p->tail + 1) % EMIT_Q_CAP;
    p->count++;
    pthread_cond_signal(&p->cv);
    pthread_mutex_unlock(&p->mu);
}

typedef struct {
    uint16_t batch_id;
    uint8_t coeff[BATS_M];
    uint8_t *payload;
} DestSym;

typedef struct {
    int used;
    uint32_t id;
    uint16_t K;
    uint16_t T;
    uint16_t n_batches;
    uint32_t payload_bytes;
    uint32_t pts_ms;
    uint32_t crc;
    uint64_t first_rx_ms;
    uint64_t last_rx_ms;
    uint64_t playout_ms;
    uint64_t decoded_ms;
    int dirty;
    int decoded;
    int failed;
    uint32_t pkts_a;
    uint32_t pkts_b;
    DestSym *syms;
    int n_sym;
    int cap_sym;
    uint8_t *image;
} DestGen;

typedef struct {
    DestGen *gens;
    int ngen;
    int cap_gen;
    uint32_t next_id;
    int have_base;
    uint64_t base_local_ms;
    uint32_t base_pts_ms;
    uint32_t est_gen_dur_ms;
    int delay_ms;
    int coalesce_ms;
    int window;
    uint16_t flow;
    uint64_t seed;
    int quiet;
    int paths;
    int end_seen;
    uint32_t end_total_gens;
    uint64_t end_seen_ms;
    uint64_t emitted;
    uint64_t dropped;
    uint64_t cur_stall;
    uint64_t max_stall;
    uint64_t bytes_ok;
    uint64_t total_pkts_rx;
    uint64_t total_pkts_a;
    uint64_t total_pkts_b;
    uint64_t lat_sum_ms;
    uint64_t lat_cnt;
    FILE *save_fp;
    FILE *csv_fp;
    UdpPacer pacer;
} DestState;

static void dest_gen_clear_syms(DestGen *g) {
    for (int i = 0; i < g->n_sym; i++) {
        free(g->syms[i].payload);
    }
    free(g->syms);
    g->syms = NULL;
    g->n_sym = 0;
    g->cap_sym = 0;
}

static void dest_gen_free(DestGen *g) {
    dest_gen_clear_syms(g);
    free(g->image);
    memset(g, 0, sizeof(*g));
}

static int dest_find_idx(DestState *d, uint32_t id) {
    for (int i = 0; i < d->ngen; i++) {
        if (d->gens[i].used && d->gens[i].id == id) {
            return i;
        }
    }
    return -1;
}

static int dest_try_decode(DestState *d, DestGen *g, uint64_t now) {
    if (g->decoded || g->failed) {
        return g->decoded ? 1 : -1;
    }
    if (g->n_sym < g->K) {
        return 0;
    }
    BatsSymbol *view = (BatsSymbol *)xcalloc((size_t)g->n_sym, sizeof(BatsSymbol));
    uint8_t *dst = (uint8_t *)xcalloc(g->K, g->T);
    for (int i = 0; i < g->n_sym; i++) {
        view[i].batch_id = g->syms[i].batch_id;
        memcpy(view[i].coeff, g->syms[i].coeff, BATS_M);
        view[i].payload = g->syms[i].payload;
    }
    int ok = bats_decode(view, g->n_sym, g->K, g->T, d->seed, dst, NULL, NULL);
    free(view);
    if (ok <= 0) {
        free(dst);
        return 0;
    }
    if (crc32_ieee(dst, g->payload_bytes) != g->crc) {
        free(dst);
        g->failed = 1;
        dest_gen_clear_syms(g);
        return -1;
    }
    g->image = (uint8_t *)xcalloc(1, g->payload_bytes);
    memcpy(g->image, dst, g->payload_bytes);
    free(dst);
    dest_gen_clear_syms(g);
    g->decoded = 1;
    g->decoded_ms = now;
    return 1;
}

static void dest_record_gen(DestState *d, uint32_t gen_id, uint32_t pts_ms,
                            uint16_t K, uint16_t T, uint16_t n_batches,
                            uint32_t pkts_a, uint32_t pkts_b, int ok,
                            int64_t lat_ms, uint32_t out_bytes)
{
    if (ok) {
        d->emitted++;
        d->cur_stall = 0;
        d->bytes_ok += out_bytes;
        if (lat_ms >= 0) {
            d->lat_sum_ms += (uint64_t)lat_ms;
            d->lat_cnt++;
        }
    } else {
        d->dropped++;
        d->cur_stall++;
        if (d->cur_stall > d->max_stall) {
            d->max_stall = d->cur_stall;
        }
    }
    if (d->csv_fp) {
        fprintf(d->csv_fp, "%u,%u,%u,%u,%u,%u,%u,%u,%d,%" PRId64 ",%u\n",
                gen_id, pts_ms, K, T, n_batches, pkts_a + pkts_b, pkts_a, pkts_b,
                ok, lat_ms, out_bytes);
        fflush(d->csv_fp);
    }
}

static void dest_pump(DestState *d, uint64_t now) {
    /* Try decoding quiet generations first */
    for (int i = 0; i < d->ngen; i++) {
        DestGen *g = &d->gens[i];
        if (!g->used || !g->dirty || g->decoded || g->failed) {
            continue;
        }
        if (g->n_sym >= (int)g->n_batches * BATS_M ||
            now >= g->last_rx_ms + (uint64_t)d->coalesce_ms) {
            dest_try_decode(d, g, now);
            g->dirty = 0;
        }
    }

    for (;;) {
        int idx = dest_find_idx(d, d->next_id);
        if (idx < 0) {
            /* Check if a later generation has already reached its playout deadline */
            int later_idx = -1;
            for (int i = 0; i < d->ngen; i++) {
                if (d->gens[i].used && d->gens[i].id > d->next_id) {
                    if (later_idx < 0 || d->gens[i].id < d->gens[later_idx].id) {
                        later_idx = i;
                    }
                }
            }
            if (later_idx < 0 || now < d->gens[later_idx].playout_ms) {
                break;
            }
            /* Record absent generations as dropped */
            while (d->next_id < d->gens[later_idx].id) {
                dest_record_gen(d, d->next_id, 0, 0, 0, 0, 0, 0, 0, -1, 0);
                d->next_id++;
            }
            continue;
        }

        DestGen *g = &d->gens[idx];
        if (now < g->playout_ms) {
            break;
        }
        if (!g->decoded && !g->failed) {
            dest_try_decode(d, g, now);
        }
        if (g->decoded) {
            int64_t lat = (int64_t)(g->decoded_ms >= g->first_rx_ms ? g->decoded_ms - g->first_rx_ms : 0);
            if (d->save_fp) {
                (void)fwrite(g->image, 1, g->payload_bytes, d->save_fp);
                fflush(d->save_fp);
            }
            pacer_push(&d->pacer, g->image, g->payload_bytes, d->est_gen_dur_ms);
            dest_record_gen(d, g->id, g->pts_ms, g->K, g->T, g->n_batches,
                            g->pkts_a, g->pkts_b, 1, lat, g->payload_bytes);
            if (!d->quiet && (g->id < 5 || g->id % 10 == 0)) {
                log_msg("emit gen=%u pts=%ums ok=1 pkts=%u(A=%u,B=%u) lat=%" PRId64 "ms",
                        g->id, g->pts_ms, g->pkts_a + g->pkts_b, g->pkts_a, g->pkts_b, lat);
            }
        } else {
            dest_record_gen(d, g->id, g->pts_ms, g->K, g->T, g->n_batches,
                            g->pkts_a, g->pkts_b, 0, -1, 0);
            if (!d->quiet) {
                log_msg("drop gen=%u pts=%ums ok=0 pkts=%u(A=%u,B=%u) K=%u",
                        g->id, g->pts_ms, g->pkts_a + g->pkts_b, g->pkts_a, g->pkts_b, g->K);
            }
        }

        dest_gen_free(g);
        if (idx != d->ngen - 1) {
            d->gens[idx] = d->gens[d->ngen - 1];
        }
        memset(&d->gens[d->ngen - 1], 0, sizeof(DestGen));
        d->ngen--;
        d->next_id++;
    }
}

static int run_dest(const Config *cfg) {
    if (cfg->listen_port <= 0) {
        log_msg("dest requires --listen PORT");
        return 1;
    }
    if (install_psi(cfg->psi_path) != 0) {
        return 1;
    }

    DestState d;
    memset(&d, 0, sizeof(d));
    d.delay_ms = cfg->delay_ms > 0 ? cfg->delay_ms : 350;
    d.coalesce_ms = cfg->coalesce_ms > 0 ? cfg->coalesce_ms : 6;
    d.window = cfg->window > 0 ? cfg->window : 64;
    d.flow = cfg->flow;
    d.seed = cfg->seed;
    d.quiet = cfg->quiet;
    d.paths = cfg->paths > 0 ? cfg->paths : 2;
    d.est_gen_dur_ms = cfg->rate_kbps > 0
        ? (uint32_t)((double)cfg->K * (double)cfg->T * 8.0 / (double)cfg->rate_kbps)
        : 350u;
    if (d.est_gen_dur_ms < 50u) d.est_gen_dur_ms = 50u;

    d.pacer.fd1 = -1;
    d.pacer.fd2 = -1;
    if (cfg->udp_out_str) {
        if (parse_hostport(cfg->udp_out_str, &d.pacer.peer1) != 0) {
            log_msg("invalid --udp-out %s", cfg->udp_out_str);
            return 1;
        }
        d.pacer.fd1 = open_udp_sock(NULL, 0, -1, 0);
        if (d.pacer.fd1 < 0) return 1;
        d.pacer.has_out1 = 1;
    }
    if (cfg->udp_out2_str) {
        if (parse_hostport(cfg->udp_out2_str, &d.pacer.peer2) != 0) {
            log_msg("invalid --udp-out2 %s", cfg->udp_out2_str);
            return 1;
        }
        d.pacer.fd2 = open_udp_sock(NULL, 0, -1, 0);
        if (d.pacer.fd2 < 0) return 1;
        d.pacer.has_out2 = 1;
    }
    if (d.pacer.has_out1 || d.pacer.has_out2) {
        pthread_mutex_init(&d.pacer.mu, NULL);
        pthread_cond_init(&d.pacer.cv, NULL);
        if (pthread_create(&d.pacer.th, NULL, pacer_thread, &d.pacer) != 0) {
            log_msg("failed to start UDP pacer thread");
            return 1;
        }
        d.pacer.started = 1;
    }

    if (cfg->save_ts) {
        d.save_fp = fopen(cfg->save_ts, "wb");
        if (!d.save_fp) {
            perror("fopen save-ts");
            return 1;
        }
    }
    if (cfg->stats_csv) {
        d.csv_fp = fopen(cfg->stats_csv, "w");
        if (!d.csv_fp) {
            perror("fopen stats-csv");
            return 1;
        }
        fprintf(d.csv_fp, "gen,pts_ms,k,t,n_batches,recv_pkts,pkts_a,pkts_b,ok,decode_ms,out_bytes\n");
        fflush(d.csv_fp);
    }

    int rx_fd = open_udp_sock(cfg->bind_ip, cfg->listen_port, -1, 1);
    if (rx_fd < 0) {
        return 1;
    }

    log_msg("listening role=dest bind=%s:%d delay_ms=%d udp_out=%s save_ts=%s",
            cfg->bind_ip ? cfg->bind_ip : "0.0.0.0", cfg->listen_port, d.delay_ms,
            cfg->udp_out_str ? cfg->udp_out_str : "none",
            cfg->save_ts ? cfg->save_ts : "none");

    uint8_t buf[BLMP_HDR_LEN + BLMP_MAX_T + 64];
    uint64_t first_rx_all = 0;
    uint64_t last_rx_all = 0;

    while (!g_stop) {
        uint64_t now = now_ms();
        dest_pump(&d, now);

        if (d.end_seen) {
            if (d.next_id >= d.end_total_gens ||
                now >= d.end_seen_ms + (uint64_t)d.delay_ms + 300ull) {
                /* Flush any remaining missing gens up to end_total_gens */
                while (d.next_id < d.end_total_gens) {
                    int idx = dest_find_idx(&d, d.next_id);
                    if (idx >= 0) {
                        d.gens[idx].playout_ms = 0;
                        dest_pump(&d, now);
                    } else {
                        dest_record_gen(&d, d.next_id, 0, 0, 0, 0, 0, 0, 0, -1, 0);
                        d.next_id++;
                    }
                }
                break;
            }
        }
        if (cfg->idle_sec > 0 && last_rx_all > 0 &&
            now >= last_rx_all + (uint64_t)cfg->idle_sec * 1000ull) {
            break;
        }

        int wait = 10;
        struct pollfd pfd = { .fd = rx_fd, .events = POLLIN, .revents = 0 };
        int pr = poll(&pfd, 1, wait);
        now = now_ms();
        if (pr > 0 && (pfd.revents & POLLIN)) {
            for (;;) {
                ssize_t n = recv(rx_fd, buf, sizeof(buf), 0);
                if (n <= 0) {
                    break;
                }
                BlmpHdr h;
                const uint8_t *payload = NULL;
                if (unpack_pkt(buf, (int)n, &h, &payload) != 0) {
                    continue;
                }
                if (h.flow != d.flow) {
                    continue;
                }
                if (!first_rx_all) first_rx_all = now;
                last_rx_all = now;
                if (h.type == BLMP_TYPE_END) {
                    if (!d.end_seen) {
                        d.end_seen = 1;
                        d.end_total_gens = h.gen;
                        d.end_seen_ms = now;
                    }
                    continue;
                }
                d.total_pkts_rx++;
                if (d.paths == 1 || (h.batch & 1u) == 0u) d.total_pkts_a++;
                else d.total_pkts_b++;

                if (h.gen < d.next_id) {
                    continue;
                }
                /* Slide window if far ahead */
                if (h.gen >= d.next_id + (uint32_t)d.window) {
                    uint32_t keep = h.gen - (uint32_t)d.window + 1u;
                    for (int i = 0; i < d.ngen; ) {
                        if (d.gens[i].used && d.gens[i].id < keep) {
                            dest_gen_free(&d.gens[i]);
                            if (i != d.ngen - 1) d.gens[i] = d.gens[d.ngen - 1];
                            memset(&d.gens[d.ngen - 1], 0, sizeof(DestGen));
                            d.ngen--;
                        } else {
                            i++;
                        }
                    }
                    while (d.next_id < keep) {
                        dest_record_gen(&d, d.next_id, 0, 0, 0, 0, 0, 0, 0, -1, 0);
                        d.next_id++;
                    }
                }

                if (!d.have_base) {
                    d.have_base = 1;
                    d.base_local_ms = now;
                    d.base_pts_ms = h.pts_ms;
                }

                int idx = dest_find_idx(&d, h.gen);
                DestGen *g = NULL;
                if (idx >= 0) {
                    g = &d.gens[idx];
                } else {
                    if (d.ngen == d.cap_gen) {
                        int ncap = d.cap_gen ? d.cap_gen * 2 : 64;
                        d.gens = (DestGen *)realloc(d.gens, (size_t)ncap * sizeof(DestGen));
                        if (!d.gens) exit(1);
                        d.cap_gen = ncap;
                    }
                    g = &d.gens[d.ngen++];
                    memset(g, 0, sizeof(*g));
                    g->used = 1;
                    g->id = h.gen;
                    g->K = h.K;
                    g->T = h.T;
                    g->n_batches = h.n_batches;
                    g->payload_bytes = h.payload_bytes;
                    g->pts_ms = h.pts_ms;
                    g->crc = h.crc;
                    g->first_rx_ms = now;
                    g->last_rx_ms = now;
                    if (h.pts_ms >= d.base_pts_ms) {
                        g->playout_ms = d.base_local_ms + (uint64_t)(h.pts_ms - d.base_pts_ms) + (uint64_t)d.delay_ms;
                    } else {
                        g->playout_ms = now + (uint64_t)d.delay_ms;
                    }
                    if (g->id > 0 && h.pts_ms > d.base_pts_ms) {
                        d.est_gen_dur_ms = (h.pts_ms - d.base_pts_ms) / g->id;
                        if (d.est_gen_dur_ms < 50u) d.est_gen_dur_ms = 50u;
                    }
                }
                if (d.paths == 1 || (h.batch & 1u) == 0u) g->pkts_a++;
                else g->pkts_b++;

                if (g->decoded || g->failed || g->n_sym >= BLMP_MAX_SYMS) {
                    continue;
                }
                int dup = 0;
                for (int i = 0; i < g->n_sym; i++) {
                    if (g->syms[i].batch_id == h.batch &&
                        memcmp(g->syms[i].coeff, h.coeff, BATS_M) == 0) {
                        dup = 1;
                        break;
                    }
                }
                if (dup) {
                    continue;
                }
                if (g->n_sym == g->cap_sym) {
                    int ncap = g->cap_sym ? g->cap_sym * 2 : 64;
                    g->syms = (DestSym *)realloc(g->syms, (size_t)ncap * sizeof(DestSym));
                    if (!g->syms) exit(1);
                    g->cap_sym = ncap;
                }
                uint8_t *copy = (uint8_t *)xcalloc(1, h.T);
                memcpy(copy, payload, h.T);
                g->syms[g->n_sym].batch_id = h.batch;
                memcpy(g->syms[g->n_sym].coeff, h.coeff, BATS_M);
                g->syms[g->n_sym].payload = copy;
                g->n_sym++;
                g->last_rx_ms = now;
                g->dirty = 1;
            }
        }
    }

    /* Shut down pacer cleanly */
    if (d.pacer.started) {
        pthread_mutex_lock(&d.pacer.mu);
        d.pacer.stop = 1;
        pthread_cond_broadcast(&d.pacer.cv);
        pthread_mutex_unlock(&d.pacer.mu);
        pthread_join(d.pacer.th, NULL);
        pthread_mutex_destroy(&d.pacer.mu);
        pthread_cond_destroy(&d.pacer.cv);
    }
    if (d.pacer.fd1 >= 0) close(d.pacer.fd1);
    if (d.pacer.fd2 >= 0) close(d.pacer.fd2);
    if (d.save_fp) fclose(d.save_fp);
    if (d.csv_fp) fclose(d.csv_fp);
    close(rx_fd);

    uint64_t total_gens = d.emitted + d.dropped;
    double decode_pct = total_gens > 0 ? (100.0 * (double)d.emitted / (double)total_gens) : 0.0;
    double avg_lat = d.lat_cnt > 0 ? ((double)d.lat_sum_ms / (double)d.lat_cnt) : 0.0;
    uint64_t elapsed_ms = (first_rx_all > 0 && last_rx_all >= first_rx_all) ? (last_rx_all - first_rx_all) : 0;

    log_msg("DEST_SUMMARY gens_total=%" PRIu64 " gens_ok=%" PRIu64 " gens_drop=%" PRIu64
            " decode_pct=%.2f max_stall_gens=%" PRIu64 " bytes_ok=%" PRIu64
            " pkts_rx=%" PRIu64 " pkts_a=%" PRIu64 " pkts_b=%" PRIu64
            " avg_lat_ms=%.1f elapsed_ms=%" PRIu64,
            total_gens, d.emitted, d.dropped, decode_pct, d.max_stall, d.bytes_ok,
            d.total_pkts_rx, d.total_pkts_a, d.total_pkts_b, avg_lat, elapsed_ms);

    for (int i = 0; i < d.ngen; i++) {
        dest_gen_free(&d.gens[i]);
    }
    free(d.gens);
    return 0;
}

static void usage(void) {
    fprintf(stderr,
        "Usage: bats_live_mp --role source|relay|dest [options]\n"
        "  Common: --flow N --k 256 --t 564 --seed 0xb1d2 --psi FILE --quiet\n"
        "  Source: --ts-file FILE --rate-kbps R [--loop] [--duration-sec S] | --udp-in PORT [--chunk-ms 250]\n"
        "          --to IP:PORT [--tos 0x28] [--to2 IP:PORT --tos2 0x30] [--tx-bind IP] [--batches N]\n"
        "  Relay:  --bind IP --listen PORT --to IP:PORT [--tx-bind IP] [--tos 0x28] [--flush-ms 4] [--recode-seed N] [--idle-sec N]\n"
        "  Dest:   --bind IP --listen PORT [--delay-ms 350] [--coalesce-ms 6] [--udp-out IP:PORT] [--udp-out2 IP:PORT]\n"
        "          [--save-ts FILE] [--stats-csv FILE] [--rate-kbps R] [--idle-sec N]\n");
}

int main(int argc, char **argv) {
    Config cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.K = 256;
    cfg.T = 564; /* 3 x 188B MPEG-TS packets */
    cfg.n_batches = 0;
    cfg.rate_kbps = 2500;
    cfg.chunk_ms = 250;
    cfg.flush_ms = 4;
    cfg.delay_ms = 350;
    cfg.coalesce_ms = 6;
    cfg.window = 64;
    cfg.idle_sec = 0;
    cfg.seed = 0xb1d2ull;
    cfg.recode_seed = 0xB175E1ull;
    cfg.tos = -1;
    cfg.tos2 = -1;

    for (int i = 1; i < argc; i++) {
        const char *a = argv[i];
        const char *v = (i + 1 < argc) ? argv[i + 1] : NULL;
        if (strcmp(a, "--role") == 0 && v) { cfg.role = v; i++; }
        else if (strcmp(a, "--bind") == 0 && v) { cfg.bind_ip = v; i++; }
        else if (strcmp(a, "--tx-bind") == 0 && v) { cfg.tx_bind_ip = v; i++; }
        else if (strcmp(a, "--listen") == 0 && v) { cfg.listen_port = atoi(v); i++; }
        else if (strcmp(a, "--to") == 0 && v) { cfg.to_str = v; i++; }
        else if (strcmp(a, "--to2") == 0 && v) { cfg.to2_str = v; i++; }
        else if (strcmp(a, "--tos") == 0 && v) { cfg.tos = (int)strtol(v, NULL, 0); i++; }
        else if (strcmp(a, "--tos2") == 0 && v) { cfg.tos2 = (int)strtol(v, NULL, 0); i++; }
        else if (strcmp(a, "--ts-file") == 0 && v) { cfg.ts_file = v; i++; }
        else if (strcmp(a, "--udp-in") == 0 && v) { cfg.udp_in_port = atoi(v); i++; }
        else if (strcmp(a, "--udp-out") == 0 && v) { cfg.udp_out_str = v; i++; }
        else if (strcmp(a, "--udp-out2") == 0 && v) { cfg.udp_out2_str = v; i++; }
        else if (strcmp(a, "--save-ts") == 0 && v) { cfg.save_ts = v; i++; }
        else if (strcmp(a, "--stats-csv") == 0 && v) { cfg.stats_csv = v; i++; }
        else if (strcmp(a, "--psi") == 0 && v) { cfg.psi_path = v; i++; }
        else if (strcmp(a, "--k") == 0 && v) { cfg.K = atoi(v); i++; }
        else if (strcmp(a, "--t") == 0 && v) { cfg.T = atoi(v); i++; }
        else if (strcmp(a, "--batches") == 0 && v) { cfg.n_batches = atoi(v); i++; }
        else if (strcmp(a, "--rate-kbps") == 0 && v) { cfg.rate_kbps = atoi(v); i++; }
        else if (strcmp(a, "--chunk-ms") == 0 && v) { cfg.chunk_ms = atoi(v); i++; }
        else if (strcmp(a, "--loop") == 0) { cfg.loop = 1; }
        else if (strcmp(a, "--duration-sec") == 0 && v) { cfg.duration_sec = atoi(v); i++; }
        else if (strcmp(a, "--flush-ms") == 0 && v) { cfg.flush_ms = atoi(v); i++; }
        else if (strcmp(a, "--delay-ms") == 0 && v) { cfg.delay_ms = atoi(v); i++; }
        else if (strcmp(a, "--coalesce-ms") == 0 && v) { cfg.coalesce_ms = atoi(v); i++; }
        else if (strcmp(a, "--window") == 0 && v) { cfg.window = atoi(v); i++; }
        else if (strcmp(a, "--idle-sec") == 0 && v) { cfg.idle_sec = atoi(v); i++; }
        else if (strcmp(a, "--flow") == 0 && v) { cfg.flow = (uint16_t)atoi(v); i++; }
        else if (strcmp(a, "--seed") == 0 && v) { cfg.seed = strtoull(v, NULL, 0); i++; }
        else if (strcmp(a, "--recode-seed") == 0 && v) { cfg.recode_seed = strtoull(v, NULL, 0); i++; }
        else if (strcmp(a, "--quiet") == 0) { cfg.quiet = 1; }
        else if (strcmp(a, "--paths") == 0 && v) { cfg.paths = atoi(v); i++; }
        else if (strcmp(a, "--help") == 0) { usage(); return 0; }
        else { log_msg("unknown arg: %s", a); usage(); return 1; }
    }
    if (!cfg.role) {
        usage();
        return 1;
    }

    signal(SIGINT, on_sig);
    signal(SIGTERM, on_sig);
    signal(SIGPIPE, SIG_IGN);
    bats_init();

    if (strcmp(cfg.role, "source") == 0) return run_source(&cfg);
    if (strcmp(cfg.role, "relay") == 0) return run_relay(&cfg);
    if (strcmp(cfg.role, "dest") == 0) return run_dest(&cfg);
    usage();
    return 1;
}
