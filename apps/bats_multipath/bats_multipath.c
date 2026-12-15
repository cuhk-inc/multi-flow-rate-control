/*
 * BATS 双路径多跳网（1 -> 16，两条不相交 6 跳路径）：
 *   Path A (XY): m3001 -> m3002 -> m3003 -> m3004 -> m3008 -> m3012 -> m3016
 *   Path B (YX): m3001 -> m3005 -> m3009 -> m3013 -> m3014 -> m3015 -> m3016
 *
 * 新建文件，不修改原有 bats_line.c。
 * 底层编码仍调用 ../bats 的 bats_encode / bats_recode / bats_decode。
 *
 * 与单路径 4 节点 bats_line 的核心差异：
 *   1. 源端支持双下一跳（--next / --next2），支持按 batch 切分（默认，单流也能并发走双路径，
 *      且同一 batch 的 8 个包留在同一路径以保持中继满秩重编码）或按 flow 切分（--split-mode flow）。
 *   2. 中继端支持 --tx-bind（未指定时由内核按路由选出接口，适配多网卡 VM），支持 --paths / --path-id
 *      精确计算本路径应看到的 batch 数，避免把另一路径的 batch 误判为缺包/空批。
 *   3. 适配 6 跳（5 中继）与双路径到达时差：--relays 控制超时与目的端等待窗口，--end-flush-ms
 *      在收到 END 后快速清空剩余半成品 batch，不再让 5 台中继串行干等 idle-sec。
 *   4. 目的端从双路径聚合同一 (flow_id, gen) 的 batch，追踪双路径 END 掩码与分路径统计。
 *   5. 适配 1.2 GiB 内存 VM：环形缓冲改为 --ring-mb 可配（默认 32 MiB）。
 */

#define _GNU_SOURCE

#include "bats_internal.h"
#include "psi_default.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <netinet/udp.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include "circular_buffer.h"

#define BATS_LINE_MAGIC 0x42415453u
#define BATS_LINE_VERSION 1u
#define BATS_LINE_DATA 1u
#define BATS_LINE_END 2u
#define BATS_LINE_NACK 3u
#define BATS_LINE_HDR 44
/* 每个 generation 预留的补发 batch。一次 NACK 要 2 个，最多两轮。 */
#define NACK_SPARE 6u
#define NACK_ASK 2u
#define NACK_PROBE_NS 25000000ull
#define NACK_REPEAT_NS 5000000ull
#define NACK_HOLD_NS 30000000ull
/* 两台中继的交错发送会把一批包再留几毫秒。目的端留够这段，避免把还在路上的包丢掉。 */
#define NACK_REPAIR_NS 30000000ull
#define NACK_COPIES 2
#define BATS_LINE_MAX_T 4096
#define BATS_MAX_FLOWS 1024

/* --copy：仍按 generation/batch 走同一条四跳，三步都改成 memcpy。
   再加 --add1 时，encode 每个载荷字节加 1，中继仍拷贝，decode 减 1。 */
static int line_copy;
static int line_add1;
static int line_fit_psi;
static int line_nack;
static struct sockaddr_in line_prev;
static int line_have_prev;
static struct sockaddr_in line_nack_listen;
static int line_have_nack_listen;
static const char *line_fit_path;
static const char *line_psi_path;

#define SPLIT_BATCH 0
#define SPLIT_FLOW 1

/* 多路径 / 6 跳 / 小内存 VM 运行参数 */
static int mp_n_paths = 1;
static int mp_path_id = 0;
static int mp_split_mode = SPLIT_BATCH;
static int mp_relays = 5;
static int mp_end_flush_ms = 150;
static size_t mp_ring_bytes = 32u * 1024u * 1024u;
static int mp_tos_a = -1;
static int mp_tos_b = -1;
static int mp_no_precode = 0;

#define PSI_NETWORK_FILE "psi_network.txt"

int psi_load(const char *path);
int psi_optimize(const int *counts, int ncounts, int max_degree, double eta_bar, int samples,
                 double q, int scale, int *weights_out, int weights_cap, int *D_out,
                 const char *weights_path);

static void payload_add1(uint8_t *p, size_t n)
{
    size_t i;

    for (i = 0; i < n; i++) {
        p[i] = (uint8_t)(p[i] + 1u);
    }
}

static void payload_sub1(uint8_t *p, size_t n)
{
    size_t i;

    for (i = 0; i < n; i++) {
        p[i] = (uint8_t)(p[i] - 1u);
    }
}

typedef struct {
    int fd;
    int fd2;
    struct sockaddr_in next;
    int loss_percent;
    uint64_t loss_state;
    int rate_mbps;
    uint64_t pace_origin_ns;
    uint64_t pace_bytes;
    uint64_t pace_intent_ns;
    uint64_t pace_actual_ns;
    uint64_t pace_sleeps;
    uint64_t pace_skips;
    uint64_t pace_burst;
    uint64_t sent;
    uint64_t dropped;
    uint64_t wire_bytes;
    uint8_t *pkt;
    size_t pkt_cap;
    int gso_off;
    struct RxQueue *outq;
    struct TxStripe *stripe;
    /* split_flow 是交给 next2 的第一条流（中继模式），或源端第二路径。 */
    struct sockaddr_in next2;
    int have_next2;
    unsigned split_flow;
    uint64_t path_sent[2];
    uint64_t path_bytes[2];
} Tx;

typedef struct RxQueue RxQueue;

static int queue_push(RxQueue *q, const uint8_t *pkt, uint32_t len, int is_data);

#ifndef UDP_SEGMENT
#define UDP_SEGMENT 103
#endif
#ifndef UDP_GRO
#define UDP_GRO 104
#endif

static void die(const char *msg)
{
    fprintf(stderr, "bats-line: %s\n", msg);
    exit(1);
}

static uint64_t mono_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

/* 收包线程可能在 now 取样之后才写下时间戳。无符号相减会绕回，把刚到的包看成已经静默很久。 */
static uint64_t since_ns(uint64_t now, uint64_t then)
{
    if (then > now) {
        return 0;
    }
    return now - then;
}

static void put_u16(uint8_t *p, unsigned v)
{
    p[0] = (uint8_t)(v >> 8);
    p[1] = (uint8_t)v;
}

static void put_u32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v >> 24);
    p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);
    p[3] = (uint8_t)v;
}

static unsigned get_u16(const uint8_t *p)
{
    return ((unsigned)p[0] << 8) | p[1];
}

static uint32_t get_u32(const uint8_t *p)
{
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8) | p[3];
}

/* 包头第 6 字节起是 flow_id。第二目的只在中继发送线程上生效。 */
static struct sockaddr_in *tx_hop(Tx *tx, const uint8_t *pkt)
{
    if (!tx->have_next2) {
        return &tx->next;
    }
    if (get_u16(pkt + 6) >= tx->split_flow) {
        return &tx->next2;
    }
    return &tx->next;
}

static int parse_u32(const char *s, uint32_t *out)
{
    char *end = NULL;
    unsigned long v;

    errno = 0;
    v = strtoul(s, &end, 0);
    if (errno != 0 || end == s || *end != '\0' || v > 0xfffffffful) {
        return -1;
    }
    *out = (uint32_t)v;
    return 0;
}

static int parse_u64(const char *s, uint64_t *out)
{
    char *end = NULL;

    errno = 0;
    *out = strtoull(s, &end, 0);
    if (errno != 0 || end == s || *end != '\0') {
        return -1;
    }
    return 0;
}

static int parse_hostport(const char *s, struct sockaddr_in *addr)
{
    char buf[128];
    char *colon;
    unsigned port;

    if (strlen(s) >= sizeof(buf)) {
        return -1;
    }
    memcpy(buf, s, strlen(s) + 1);
    colon = strrchr(buf, ':');
    if (colon == NULL || colon == buf) {
        return -1;
    }
    *colon = '\0';
    port = (unsigned)strtoul(colon + 1, NULL, 10);
    if (port == 0 || port > 65535) {
        return -1;
    }
    memset(addr, 0, sizeof(*addr));
    addr->sin_family = AF_INET;
    addr->sin_port = htons((uint16_t)port);
    if (inet_aton(buf, &addr->sin_addr) == 0) {
        return -1;
    }
    return 0;
}

static void enlarge_buffers(int fd)
{
    int sz = 32 * 1024 * 1024;

    (void)setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof(sz));
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sz, sizeof(sz));
}

static int open_udp(const char *bind_ip, uint16_t port, int do_bind)
{
    int fd;
    int one = 1;
    struct sockaddr_in addr;

    fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("bats-line: socket");
        exit(1);
    }
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    enlarge_buffers(fd);
    /* 监听套接字打开 GRO。发送端用 UDP_SEGMENT 时，内核会把多个等长数据报合成一次读取。
       拆包按 cmsg 里的段长；没有 cmsg 时，只要总长是单包的整数倍，仍按单包切开。 */
    if (do_bind && port != 0) {
        int gro = 1;

        if (setsockopt(fd, IPPROTO_UDP, UDP_GRO, &gro, sizeof(gro)) != 0) {
            fprintf(stderr, "bats-line: UDP_GRO 未打开 errno=%d\n", errno);
        }
    }
    if (do_bind) {
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        if (bind_ip != NULL && inet_aton(bind_ip, &addr.sin_addr) == 0) {
            die("bind 地址不是 IPv4");
        }
        if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
            perror("bats-line: bind");
            exit(1);
        }
    }
    return fd;
}

static int drop_data(Tx *tx)
{
    if (tx->loss_percent <= 0) {
        return 0;
    }
    tx->loss_state = tx->loss_state * 6364136223846793005ull +
                     1442695040888963407ull;
    return (int)(tx->loss_state % 100ull) < tx->loss_percent;
}

/* 领先达到 2ms 才用绝对时间睡眠。更短的 nanosleep 在虚拟机里会被拉长，空转又会占满一个核。
   不到 2ms 就继续发，攒到一次真正的睡眠。调用前 due > now。睡完后这一串从当前这次的字节重新计。 */
static void pace_wait(Tx *tx, uint64_t due, uint64_t now, size_t nbytes)
{
    struct timespec ts;
    uint64_t t0 = now;
    uint64_t lead = due - now;

    if (lead < 2000000ull) {
        tx->pace_skips++;
        return;
    }
    tx->pace_intent_ns += lead;
    tx->pace_sleeps++;
    ts.tv_sec = (time_t)(due / 1000000000ull);
    ts.tv_nsec = (long)(due % 1000000000ull);
    while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL) == EINTR) {
    }
    tx->pace_actual_ns += mono_ns() - t0;
    tx->pace_burst = nbytes;
}

static void pace(Tx *tx, size_t nbytes)
{
    uint64_t now;
    uint64_t due;

    if (tx->rate_mbps <= 0 || nbytes == 0) {
        return;
    }
    now = mono_ns();
    if (tx->pace_origin_ns == 0) {
        tx->pace_origin_ns = now;
    }
    tx->pace_bytes += nbytes;
    tx->pace_burst += nbytes;
    due = tx->pace_origin_ns + tx->pace_bytes * 8000ull / (uint64_t)tx->rate_mbps;
    /* 落后不补睡。领先不到 2ms 继续发，避免空转。 */
    if (due <= now) {
        tx->pace_burst = nbytes;
        tx->pace_skips++;
        return;
    }
    if (due < now + 2000000ull) {
        tx->pace_skips++;
        return;
    }
    pace_wait(tx, due, now, nbytes);
}

/* 发送和接收是同一个套接字。阻塞的 send 会占着套接字锁，收包线程就读不到，
   内核把还没读走的包丢掉。这里遇 EAGAIN 就让出，锁马上放开。 */
static int send_wait_out(int fd)
{
    struct pollfd pfd;

    pfd.fd = fd;
    pfd.events = POLLOUT;
    for (;;) {
        int pr = poll(&pfd, 1, 5);

        if (pr < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        return 0;
    }
}

static void pin_core(int cpu)
{
    cpu_set_t set;
    long nproc;

    if (cpu < 0) {
        return;
    }
    nproc = sysconf(_SC_NPROCESSORS_ONLN);
    if (nproc <= 0 || cpu >= nproc) {
        return;
    }
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    if (pthread_setaffinity_np(pthread_self(), sizeof(set), &set) != 0) {
        fprintf(stderr, "bats-line: 绑核 %d 失败\n", cpu);
    }
}

static void set_socket_tos(int fd, int tos)
{
    if (tos < 0 || fd < 0) {
        return;
    }
    if (setsockopt(fd, IPPROTO_IP, IP_TOS, &tos, sizeof(tos)) != 0) {
        fprintf(stderr, "bats-mp: setsockopt(IP_TOS=0x%x) 失败 errno=%d\n", (unsigned)tos, errno);
    }
}

static int tx_fd_for(const Tx *tx, int path_idx)
{
    if ((path_idx & 1) != 0 && tx->fd2 >= 0) {
        return tx->fd2;
    }
    return tx->fd;
}

static int send_bytes_socket_to(Tx *tx, const uint8_t *buf, size_t len, int is_data,
                                const struct sockaddr_in *to, int path_idx)
{
    int sfd = tx_fd_for(tx, path_idx);

    pace(tx, len);
    for (;;) {
        ssize_t n = sendto(sfd, buf, len, MSG_DONTWAIT, (const struct sockaddr *)to,
                           sizeof(*to));

        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
            if (send_wait_out(sfd) != 0) {
                perror("bats-mp: poll");
                return -1;
            }
            continue;
        }
        if (n < 0 || (size_t)n != len) {
            perror("bats-mp: sendto");
            return -1;
        }
        tx->sent++;
        if (is_data) {
            tx->wire_bytes += len;
        }
        return 0;
    }
}

static int file_exists(const char *path)
{
    FILE *f = fopen(path, "rb");

    if (f == NULL) {
        return 0;
    }
    fclose(f);
    return 1;
}

static void install_line_psi(const char *explicit_path)
{
    const char *path = explicit_path;

    if (path == NULL && file_exists(PSI_NETWORK_FILE)) {
        path = PSI_NETWORK_FILE;
    }
    if (path != NULL) {
        if (!psi_load(path)) {
            die("无法装入度数分布");
        }
        fprintf(stderr, "bats-line: 装入度数 %s\n", path);
        return;
    }
    if (!psi_set(psi_line_w, psi_line_D)) {
        die("无法装入优化后的度数分布");
    }
    fprintf(stderr, "bats-line: 使用内置 psi_line.h\n");
}

/* η≈0.98：每 K 个源包补 ceil(K*0.02/0.98) 个校验包。校验包也进入后面的 batch。 */
static int precode_parity_count(int K)
{
    int p;

    if (mp_no_precode || K < 1) {
        return 0;
    }
    p = (K * 2 + 97) / 98;
    if (p < 1) {
        p = 1;
    }
    return p;
}

static int precode_k(int K)
{
    return K + precode_parity_count(K);
}

static uint8_t precode_coeff(uint64_t seed, int parity, int info)
{
    uint64_t x = seed ^ (0x9E3779B97F4A7C15ull * (uint64_t)(parity + 1));

    x ^= (uint64_t)info * 0xBF58476D1CE4E5B9ull;
    x *= 0x94D049BB133111EBull;
    x ^= x >> 31;
    return (uint8_t)(x | 1u);
}

/* block 前 K*T 字节是源包，函数把后面 P 个校验包写上。 */
static void precode_apply(uint8_t *block, int K, int T, uint64_t seed)
{
    int P = precode_parity_count(K);
    int p;

    for (p = 0; p < P; p++) {
        uint8_t *dst = block + (size_t)(K + p) * (size_t)T;
        int i;

        memset(dst, 0, (size_t)T);
        for (i = 0; i < K; i++) {
            gf_axpy(dst, block + (size_t)i * (size_t)T, precode_coeff(seed, p, i), (size_t)T);
        }
    }
}

static int precode_matches(const uint8_t *block, int K, int T, uint64_t seed)
{
    int P = precode_parity_count(K);
    uint8_t *tmp;
    int p;
    int ok = 1;

    if (P == 0) {
        return 1;
    }
    tmp = malloc((size_t)P * (size_t)T);

    if (tmp == NULL) {
        return 0;
    }
    for (p = 0; p < P; p++) {
        uint8_t *dst = tmp + (size_t)p * (size_t)T;
        int i;

        memset(dst, 0, (size_t)T);
        for (i = 0; i < K; i++) {
            gf_axpy(dst, block + (size_t)i * (size_t)T, precode_coeff(seed, p, i), (size_t)T);
        }
        if (memcmp(dst, block + (size_t)(K + p) * (size_t)T, (size_t)T) != 0) {
            ok = 0;
            break;
        }
    }
    free(tmp);
    return ok;
}

static uint32_t batches_line(int K, int loss_percent)
{
    int n;

    /* 0% 丢包下与线性版相同；开启人工丢包时按中继跳数留足冗余。
       双路径按 batch 切分时向上取偶数，保证两条路径每代分摊相同 batch 数。 */
    n = (K * 19 + 127) / 128;
    if (n < 8) {
        n = 8;
    }
    if (loss_percent > 0) {
        int extra = (n * loss_percent * (mp_relays + 4) + 149) / 150;

        if (extra < 4) {
            extra = 4;
        }
        n += extra;
    }
    if (mp_n_paths == 2 && mp_split_mode == SPLIT_BATCH && (n & 1) != 0) {
        n++;
    }
    return (uint32_t)n;
}

static uint64_t mbps_of(uint64_t bytes, uint64_t elapsed_ns)
{
    if (elapsed_ns == 0) {
        return 0;
    }
    return bytes * 8000ull / elapsed_ns;
}

/* 一个 batch 的若干包一次 sendmmsg。返回实际发出的包数，失败返回 -1。丢弃的包不计入返回值。 */
#define RELAY_STRIPE_BATCHES 8
/* 少于这么多个 batch 时继续等后面的 batch 一起交错。
   只剩一个 batch 时，8 个包会连着发出，一次大约 5 个包的突发就能抹掉整个 batch。 */
#define RELAY_STRIPE_MIN 4
#define RELAY_STRIPE_HOLD_NS 8000000ull
/* 补发常常只有 2 个 batch。凑不满 4 个时不能一直等到 END，否则目的端已经译完。
   两个及以上先交错发出；只剩 1 个再多等一会儿，避免文件中途把单个 batch 连着冲出去。 */
#define RELAY_STRIPE_PAIR_NS 3000000ull
#define RELAY_STRIPE_ORPHAN_NS 12000000ull

struct TxStripe {
    int n;
    int n_pkts[RELAY_STRIPE_BATCHES];
    uint32_t len;
    uint64_t t0_ns;
    uint8_t *pkt;
};

static int tx_stripe_flush(Tx *tx)
{
    struct TxStripe *st = tx->stripe;
    int b;
    int j;
    size_t stride_max = (size_t)BATS_LINE_HDR + BATS_LINE_MAX_T;

    if (st == NULL || st->n <= 0) {
        return 0;
    }
    for (j = 0; j < BATS_M; j++) {
        for (b = 0; b < st->n; b++) {
            if (j >= st->n_pkts[b]) {
                continue;
            }
            if (queue_push(tx->outq,
                           st->pkt + ((size_t)b * (size_t)BATS_M + (size_t)j) * stride_max,
                           st->len, 1) != 0) {
                return -1;
            }
        }
    }
    st->n = 0;
    st->t0_ns = 0;
    return 0;
}

/* 该把积着的 batch 发出去时返回 0，还要再等则返回剩余毫秒，没有积包返回 -1。 */
static int tx_stripe_wait_ms(const Tx *tx)
{
    const struct TxStripe *st = tx->stripe;
    uint64_t age;
    int left;

    if (st == NULL || st->n <= 0) {
        return -1;
    }
    age = since_ns(mono_ns(), st->t0_ns);
    if (st->n >= RELAY_STRIPE_MIN) {
        if (age >= RELAY_STRIPE_HOLD_NS) {
            return 0;
        }
        left = (int)((RELAY_STRIPE_HOLD_NS - age) / 1000000ull);
    } else if (st->n >= 2) {
        if (age >= RELAY_STRIPE_PAIR_NS) {
            return 0;
        }
        left = (int)((RELAY_STRIPE_PAIR_NS - age) / 1000000ull);
    } else {
        if (age >= RELAY_STRIPE_ORPHAN_NS) {
            return 0;
        }
        left = (int)((RELAY_STRIPE_ORPHAN_NS - age) / 1000000ull);
    }
    if (left < 1) {
        left = 1;
    }
    return left;
}

static int send_coded(Tx *tx, uint16_t flow_id, uint32_t gen, uint32_t batch, unsigned T,
                      const uint8_t *coeff, const uint8_t *payload, int n_pkts,
                      uint32_t file_size, uint32_t k_pkts, uint32_t n_batches, uint32_t n_gens)
{
    struct mmsghdr msgs[BATS_M];
    struct iovec iov[BATS_M * 2];
    uint8_t hdr[BATS_M][BATS_LINE_HDR];
    int nmsg = 0;
    int j;
    int sent;
    size_t stride;
    size_t bytes = 0;

    if (n_pkts < 1 || n_pkts > BATS_M || T < 1 || T > BATS_LINE_MAX_T) {
        return -1;
    }
    stride = (size_t)BATS_LINE_HDR + T;
    if (tx->outq != NULL) {
        uint8_t pkt[BATS_LINE_HDR + BATS_LINE_MAX_T];
        int queued = 0;
        struct TxStripe *st = tx->stripe;
        size_t stride_max = (size_t)BATS_LINE_HDR + BATS_LINE_MAX_T;

        if (st != NULL) {
            int slot = st->n;

            if (slot >= RELAY_STRIPE_BATCHES && tx_stripe_flush(tx) != 0) {
                return -1;
            }
            slot = st->n;
            for (j = 0; j < n_pkts; j++) {
                uint8_t *dst = st->pkt + ((size_t)slot * (size_t)BATS_M + (size_t)j) * stride_max;

                memset(dst, 0, BATS_LINE_HDR);
                put_u32(dst + 0, BATS_LINE_MAGIC);
                dst[4] = BATS_LINE_VERSION;
                dst[5] = BATS_LINE_DATA;
                put_u16(dst + 6, flow_id);
                put_u32(dst + 8, gen);
                put_u32(dst + 12, batch);
                put_u16(dst + 16, (unsigned)j);
                put_u16(dst + 18, T);
                put_u32(dst + 20, file_size);
                put_u32(dst + 24, k_pkts);
                put_u32(dst + 28, n_batches);
                put_u32(dst + 32, n_gens);
                memcpy(dst + 36, coeff + (size_t)j * BATS_M, BATS_M);
                memcpy(dst + BATS_LINE_HDR, payload + (size_t)j * T, T);
            }
            if (st->n == 0) {
                st->t0_ns = mono_ns();
            }
            st->n_pkts[slot] = n_pkts;
            st->len = (uint32_t)stride;
            st->n++;
            if (st->n >= RELAY_STRIPE_BATCHES && tx_stripe_flush(tx) != 0) {
                return -1;
            }
            return n_pkts;
        }
        for (j = 0; j < n_pkts; j++) {
            memset(pkt, 0, BATS_LINE_HDR);
            put_u32(pkt + 0, BATS_LINE_MAGIC);
            pkt[4] = BATS_LINE_VERSION;
            pkt[5] = BATS_LINE_DATA;
            put_u16(pkt + 6, flow_id);
            put_u32(pkt + 8, gen);
            put_u32(pkt + 12, batch);
            put_u16(pkt + 16, (unsigned)j);
            put_u16(pkt + 18, T);
            put_u32(pkt + 20, file_size);
            put_u32(pkt + 24, k_pkts);
            put_u32(pkt + 28, n_batches);
            put_u32(pkt + 32, n_gens);
            memcpy(pkt + 36, coeff + (size_t)j * BATS_M, BATS_M);
            memcpy(pkt + BATS_LINE_HDR, payload + (size_t)j * T, T);
            if (queue_push(tx->outq, pkt, (uint32_t)stride, 1) != 0) {
                return -1;
            }
            queued++;
        }
        return queued;
    }
    memset(msgs, 0, sizeof(msgs));
    for (j = 0; j < n_pkts; j++) {
        if (drop_data(tx)) {
            tx->dropped++;
            continue;
        }
        memset(hdr[nmsg], 0, BATS_LINE_HDR);
        put_u32(hdr[nmsg] + 0, BATS_LINE_MAGIC);
        hdr[nmsg][4] = BATS_LINE_VERSION;
        hdr[nmsg][5] = BATS_LINE_DATA;
        put_u16(hdr[nmsg] + 6, flow_id);
        put_u32(hdr[nmsg] + 8, gen);
        put_u32(hdr[nmsg] + 12, batch);
        put_u16(hdr[nmsg] + 16, (unsigned)j);
        put_u16(hdr[nmsg] + 18, T);
        put_u32(hdr[nmsg] + 20, file_size);
        put_u32(hdr[nmsg] + 24, k_pkts);
        put_u32(hdr[nmsg] + 28, n_batches);
        put_u32(hdr[nmsg] + 32, n_gens);
        memcpy(hdr[nmsg] + 36, coeff + (size_t)j * BATS_M, BATS_M);
        iov[nmsg * 2].iov_base = hdr[nmsg];
        iov[nmsg * 2].iov_len = BATS_LINE_HDR;
        iov[nmsg * 2 + 1].iov_base = (void *)(payload + (size_t)j * T);
        iov[nmsg * 2 + 1].iov_len = T;
        msgs[nmsg].msg_hdr.msg_name = &tx->next;
        msgs[nmsg].msg_hdr.msg_namelen = sizeof(tx->next);
        msgs[nmsg].msg_hdr.msg_iov = &iov[nmsg * 2];
        msgs[nmsg].msg_hdr.msg_iovlen = 2;
        bytes += stride;
        nmsg++;
    }
    if (nmsg == 0) {
        return 0;
    }
    pace(tx, bytes);
    {
        struct mmsghdr *cur = msgs;
        unsigned left = (unsigned)nmsg;

        while (left > 0) {
            sent = sendmmsg(tx->fd, cur, left, MSG_DONTWAIT);
            if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
                if (send_wait_out(tx->fd) != 0) {
                    perror("bats-line: poll");
                    return -1;
                }
                continue;
            }
            if (sent < 0) {
                perror("bats-line: sendmmsg");
                return -1;
            }
            if (sent == 0) {
                if (send_wait_out(tx->fd) != 0) {
                    perror("bats-line: poll");
                    return -1;
                }
                continue;
            }
            cur += sent;
            left -= (unsigned)sent;
        }
    }
    tx->sent += (uint64_t)nmsg;
    tx->wire_bytes += bytes;
    return nmsg;
}

/* 整段已经排好的 UDP 载荷一次送进内核，由 UDP_SEGMENT 切成 stride 字节的数据报。
   成功返回 0。一个字节都没送出返回 -1，调用方可以改走 sendmmsg。送出了一部分返回 -2。 */
static int send_gso_fd(Tx *tx, int sfd, const uint8_t *data, int n_pkts, size_t stride,
                       struct sockaddr_in *to)
{
    struct msghdr msg;
    struct iovec iov;
    char control[CMSG_SPACE(sizeof(uint16_t))];
    struct cmsghdr *cmsg;
    uint16_t seg;
    int any = 0;

    if (n_pkts < 1 || stride == 0 || stride > 65535u) {
        return -1;
    }
    seg = (uint16_t)stride;
    memset(&msg, 0, sizeof(msg));
    memset(control, 0, sizeof(control));
    iov.iov_base = (void *)data;
    iov.iov_len = (size_t)n_pkts * stride;
    if (to == NULL) {
        to = &tx->next;
    }
    msg.msg_name = to;
    msg.msg_namelen = sizeof(*to);
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);
    cmsg = CMSG_FIRSTHDR(&msg);
    cmsg->cmsg_level = SOL_UDP;
    cmsg->cmsg_type = UDP_SEGMENT;
    cmsg->cmsg_len = CMSG_LEN(sizeof(seg));
    memcpy(CMSG_DATA(cmsg), &seg, sizeof(seg));
    pace(tx, iov.iov_len);
    while (iov.iov_len > 0) {
        ssize_t n = sendmsg(sfd, &msg, MSG_DONTWAIT);

        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
            if (send_wait_out(sfd) != 0) {
                perror("bats-line: poll");
                return any ? -2 : -1;
            }
            continue;
        }
        if (n < 0) {
            if (!any) {
                fprintf(stderr, "bats-line: udp gso 不可用 errno=%d\n", errno);
            }
            return any ? -2 : -1;
        }
        if (n == 0) {
            if (send_wait_out(sfd) != 0) {
                perror("bats-line: poll");
                return any ? -2 : -1;
            }
            continue;
        }
        /* 半个数据报不能接着切，否则后面的包会错位。 */
        if ((size_t)n % stride != 0) {
            fprintf(stderr, "bats-line: udp gso 写出半包\n");
            return -2;
        }
        any = 1;
        iov.iov_base = (uint8_t *)iov.iov_base + n;
        iov.iov_len -= (size_t)n;
    }
    tx->sent += (uint64_t)n_pkts;
    tx->wire_bytes += (uint64_t)n_pkts * stride;
    return 0;
}

static int send_gso(Tx *tx, const uint8_t *data, int n_pkts, size_t stride, struct sockaddr_in *to)
{
    return send_gso_fd(tx, tx->fd, data, n_pkts, stride, to);
}

/* 编码线程已经写好整段 UDP 包。这里按批 sendmmsg，丢包仍然发生在发送前。 */
static int send_burst_to(Tx *tx, const uint8_t *pkts, int n_pkts, size_t stride,
                         struct sockaddr_in *to, int path_idx)
{
    enum { SEND_IOV = 128 };
    struct mmsghdr msgs[SEND_IOV];
    struct iovec iov[SEND_IOV];
    int sfd = tx_fd_for(tx, path_idx);
    int i = 0;

    if (n_pkts < 0 || stride == 0) {
        return -1;
    }
    while (i < n_pkts) {
        int nmsg = 0;
        size_t bytes = 0;
        struct mmsghdr *cur;
        unsigned left;

        if (!tx->gso_off && tx->loss_percent <= 0) {
            int n = n_pkts - i;
            int gr;
            int cap = (int)(60000u / stride);

            /* 虚拟网卡一次 GSO 不能超过约 64KB，再大内核返回 EMSGSIZE。 */
            if (cap < 1) {
                cap = 1;
            }
            if (n > cap) {
                n = cap;
            }
            gr = send_gso_fd(tx, sfd, pkts + (size_t)i * stride, n, stride, to);
            if (gr == 0) {
                tx->path_sent[path_idx & 1] += (uint64_t)n;
                tx->path_bytes[path_idx & 1] += (uint64_t)n * stride;
                i += n;
                continue;
            }
            if (gr == -2) {
                return -1;
            }
            tx->gso_off = 1;
        }
        memset(msgs, 0, sizeof(msgs));
        while (i < n_pkts && nmsg < SEND_IOV) {
            if (drop_data(tx)) {
                tx->dropped++;
                i++;
                continue;
            }
            iov[nmsg].iov_base = (void *)(pkts + (size_t)i * stride);
            iov[nmsg].iov_len = stride;
            msgs[nmsg].msg_hdr.msg_name = to;
            msgs[nmsg].msg_hdr.msg_namelen = sizeof(*to);
            msgs[nmsg].msg_hdr.msg_iov = &iov[nmsg];
            msgs[nmsg].msg_hdr.msg_iovlen = 1;
            bytes += stride;
            nmsg++;
            i++;
        }
        if (nmsg == 0) {
            continue;
        }
        pace(tx, bytes);
        cur = msgs;
        left = (unsigned)nmsg;
        while (left > 0) {
            int sent = sendmmsg(sfd, cur, left, MSG_DONTWAIT);

            if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
                if (send_wait_out(sfd) != 0) {
                    perror("bats-mp: poll");
                    return -1;
                }
                continue;
            }
            if (sent < 0) {
                perror("bats-mp: sendmmsg");
                return -1;
            }
            if (sent == 0) {
                if (send_wait_out(sfd) != 0) {
                    perror("bats-mp: poll");
                    return -1;
                }
                continue;
            }
            cur += sent;
            left -= (unsigned)sent;
        }
        tx->sent += (uint64_t)nmsg;
        tx->wire_bytes += bytes;
        tx->path_sent[path_idx & 1] += (uint64_t)nmsg;
        tx->path_bytes[path_idx & 1] += bytes;
    }
    return 0;
}

static int send_end_to(Tx *tx, const struct sockaddr_in *to, uint8_t path_id, uint8_t n_paths,
                       uint8_t split_mode, uint16_t flow_id, uint32_t file_size, uint32_t k_pkts,
                       uint32_t n_batches, uint32_t n_gens)
{
    uint8_t buf[BATS_LINE_HDR];
    static const int delay_ms[] = {0, 25};
    uint64_t t0;
    int round;

    memset(buf, 0, sizeof(buf));
    put_u32(buf + 0, BATS_LINE_MAGIC);
    buf[4] = BATS_LINE_VERSION;
    buf[5] = BATS_LINE_END;
    put_u16(buf + 6, flow_id);
    put_u32(buf + 20, file_size);
    put_u32(buf + 24, k_pkts);
    put_u32(buf + 28, n_batches);
    put_u32(buf + 32, n_gens);
    buf[36] = path_id;
    buf[37] = n_paths;
    buf[38] = split_mode;
    t0 = mono_ns();
    for (round = 0; round < (int)(sizeof(delay_ms) / sizeof(delay_ms[0])); round++) {
        uint64_t due = t0 + (uint64_t)delay_ms[round] * 1000000ull;
        uint64_t now = mono_ns();
        int i;

        if (now < due) {
            struct timespec ts;

            ts.tv_sec = (time_t)(due / 1000000000ull);
            ts.tv_nsec = (long)(due % 1000000000ull);
            while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL) == EINTR) {
            }
        }
        for (i = 0; i < 3; i++) {
            if (tx->outq != NULL) {
                if (queue_push(tx->outq, buf, (uint32_t)sizeof(buf), 0) != 0) {
                    return -1;
                }
            } else {
                if (send_bytes_socket_to(tx, buf, sizeof(buf), 0, to, (int)(path_id & 1u)) != 0) {
                    return -1;
                }
            }
        }
    }
    return 0;
}

static int coeff_is_unit_column(const uint8_t *coeff, int j)
{
    int m;

    for (m = 0; m < BATS_M; m++) {
        if (coeff[m] != (uint8_t)(m == j ? 1 : 0)) {
            return 0;
        }
    }
    return 1;
}

static int coeff_nnz(const uint8_t *coeff)
{
    int i;
    int n = 0;

    for (i = 0; i < BATS_M; i++) {
        if (coeff[i] != 0) {
            n++;
        }
    }
    return n;
}

#define SRC_WIN 32

typedef struct {
    int state;
    uint32_t gen;
    uint16_t flow_id;
    int unit_ok;
    uint8_t *pkts;
} SrcSlot;

typedef struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int file_fd;
    long file_size;
    int K;
    int T;
    int coded_k;
    uint64_t seed;
    uint32_t n_gens;
    uint32_t n_batches;
    uint32_t hdr_batches;
    uint32_t k_pkts;
    uint16_t flow_base;
    int n_flows;
    size_t stride;
    size_t gen_bytes;
    size_t coded_bytes;
    uint32_t next_claim;
    uint32_t released;
    int failed;
    SrcSlot slot[SRC_WIN];
} SrcPipe;

static int pread_all(int fd, uint8_t *buf, size_t n, off_t off)
{
    while (n > 0) {
        ssize_t r = pread(fd, buf, n, off);

        if (r < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (r == 0) {
            return -1;
        }
        buf += r;
        n -= (size_t)r;
        off += r;
    }
    return 0;
}

static int src_encode_gen(SrcPipe *p, uint32_t gen, SrcSlot *slot, uint8_t *block,
                          uint8_t *payload)
{
    size_t off;
    size_t n;
    uint32_t batch;
    int unit_ok = 1;

    off = (size_t)gen * p->gen_bytes;
    n = p->gen_bytes;
    if (off >= (size_t)p->file_size) {
        return -1;
    }
    if (n > (size_t)p->file_size - off) {
        n = (size_t)p->file_size - off;
    }
    memset(block, 0, p->coded_bytes);
    if (n > 0 && pread_all(p->file_fd, block, n, (off_t)off) != 0) {
        return -1;
    }
    if (!line_copy) {
        precode_apply(block, p->K, p->T, p->seed);
    }
    for (batch = 0; batch < p->n_batches; batch++) {
        uint8_t coeff[BATS_M * BATS_M];
        int j;

        if (line_copy) {
            memset(coeff, 0, sizeof(coeff));
            for (j = 0; j < BATS_M; j++) {
                unsigned pno = batch * (unsigned)BATS_M + (unsigned)j;
                unsigned sym = pno < (unsigned)p->K ? pno : pno % (unsigned)p->K;

                coeff[(size_t)j * BATS_M + (size_t)j] = 1;
                memcpy(payload + (size_t)j * (size_t)p->T, block + (size_t)sym * (size_t)p->T,
                       (size_t)p->T);
                if (line_add1) {
                    payload_add1(payload + (size_t)j * (size_t)p->T, (size_t)p->T);
                }
            }
        } else if (bats_encode(block, p->coded_k, p->T, p->seed, batch, coeff, payload) != 0) {
            return -1;
        }
        for (j = 0; j < BATS_M; j++) {
            uint8_t *buf = slot->pkts + ((size_t)batch * BATS_M + (size_t)j) * p->stride;

            if (!coeff_is_unit_column(coeff + (size_t)j * BATS_M, j)) {
                unit_ok = 0;
            }
            memset(buf, 0, BATS_LINE_HDR);
            put_u32(buf + 0, BATS_LINE_MAGIC);
            buf[4] = BATS_LINE_VERSION;
            buf[5] = BATS_LINE_DATA;
            put_u16(buf + 6, slot->flow_id);
            put_u32(buf + 8, gen);
            put_u32(buf + 12, batch);
            put_u16(buf + 16, (unsigned)j);
            put_u16(buf + 18, (unsigned)p->T);
            put_u32(buf + 20, (uint32_t)p->file_size);
            put_u32(buf + 24, p->k_pkts);
            put_u32(buf + 28, p->hdr_batches);
            put_u32(buf + 32, p->n_gens);
            memcpy(buf + 36, coeff + (size_t)j * BATS_M, BATS_M);
            memcpy(buf + BATS_LINE_HDR, payload + (size_t)j * (size_t)p->T, (size_t)p->T);
        }
    }
    slot->unit_ok = unit_ok;
    return 0;
}

static void *src_worker(void *arg)
{
    SrcPipe *p = arg;

    pthread_setname_np(pthread_self(), "src-enc");
    uint8_t *block;
    uint8_t *payload;

    block = malloc(p->coded_bytes == 0 ? 1 : p->coded_bytes);
    payload = malloc((size_t)BATS_M * (size_t)(p->T > 0 ? p->T : 1));
    if (block == NULL || payload == NULL) {
        free(block);
        free(payload);
        pthread_mutex_lock(&p->mu);
        p->failed = 1;
        pthread_cond_broadcast(&p->cv);
        pthread_mutex_unlock(&p->mu);
        return NULL;
    }
    for (;;) {
        uint32_t gen;
        uint32_t job;
        uint32_t n_jobs;
        int si;
        int rc;

        pthread_mutex_lock(&p->mu);
        n_jobs = p->n_flows > 0 ? (uint32_t)p->n_flows * p->n_gens : p->n_gens;
        while (!p->failed && p->next_claim < n_jobs &&
               p->next_claim >= p->released + (uint32_t)SRC_WIN) {
            pthread_cond_wait(&p->cv, &p->mu);
        }
        if (p->failed || p->next_claim >= n_jobs) {
            pthread_mutex_unlock(&p->mu);
            free(block);
            free(payload);
            return NULL;
        }
        job = p->next_claim++;
        gen = p->n_flows > 0 ? job / (uint32_t)p->n_flows : job;
        si = (int)(job % SRC_WIN);
        while (p->slot[si].state != 0 && !p->failed) {
            pthread_cond_wait(&p->cv, &p->mu);
        }
        if (p->failed) {
            pthread_mutex_unlock(&p->mu);
            free(block);
            free(payload);
            return NULL;
        }
        p->slot[si].state = 1;
        p->slot[si].gen = gen;
        p->slot[si].flow_id =
            (uint16_t)(p->flow_base + (p->n_flows > 0 ? job % (uint32_t)p->n_flows : 0));
        pthread_mutex_unlock(&p->mu);

        rc = src_encode_gen(p, gen, &p->slot[si], block, payload);

        pthread_mutex_lock(&p->mu);
        if (rc != 0) {
            p->failed = 1;
            p->slot[si].state = 0;
        } else {
            p->slot[si].state = 2;
        }
        pthread_cond_broadcast(&p->cv);
        pthread_mutex_unlock(&p->mu);
        if (rc != 0) {
            free(block);
            free(payload);
            return NULL;
        }
    }
}

/* 同一代按包序号交错。支持单路径、按 flow 双路径、按 batch 双路径。
   按 batch 双路径时：偶数 batch_id 走 next (Path A)，奇数 batch_id 走 next2 (Path B)；
   每个包序号 j 交替往两条路径发，既保证同路径内跨 batch 交错，又让两条 6 跳流水线同时满载。 */
static int send_striped_dual(Tx *tx, const uint8_t *pkts, uint32_t batch_offset,
                             uint32_t n_batches, size_t stride, uint8_t *scratch,
                             uint16_t flow_id)
{
    uint32_t j;
    uint32_t batch;
    size_t n_pkts;

    if (n_batches == 0 || stride == 0) {
        return -1;
    }
    if (!tx->have_next2) {
        n_pkts = (size_t)n_batches * (size_t)BATS_M;
        if (n_batches == 1) {
            return send_burst_to(tx, pkts, (int)n_pkts, stride, &tx->next, 0);
        }
        for (j = 0; j < (uint32_t)BATS_M; j++) {
            for (batch = 0; batch < n_batches; batch++) {
                size_t src = ((size_t)batch * (size_t)BATS_M + (size_t)j) * stride;
                size_t dst = ((size_t)j * (size_t)n_batches + (size_t)batch) * stride;

                memcpy(scratch + dst, pkts + src, stride);
            }
        }
        return send_burst_to(tx, scratch, (int)n_pkts, stride, &tx->next, 0);
    }
    if (mp_split_mode == SPLIT_FLOW) {
        int pid = (int)(flow_id & 1u);
        struct sockaddr_in *to = pid == 0 ? &tx->next : &tx->next2;

        n_pkts = (size_t)n_batches * (size_t)BATS_M;
        if (n_batches == 1) {
            return send_burst_to(tx, pkts, (int)n_pkts, stride, to, pid);
        }
        for (j = 0; j < (uint32_t)BATS_M; j++) {
            for (batch = 0; batch < n_batches; batch++) {
                size_t src = ((size_t)batch * (size_t)BATS_M + (size_t)j) * stride;
                size_t dst = ((size_t)j * (size_t)n_batches + (size_t)batch) * stride;

                memcpy(scratch + dst, pkts + src, stride);
            }
        }
        return send_burst_to(tx, scratch, (int)n_pkts, stride, to, pid);
    }
    /* SPLIT_BATCH: 按包序号 j 交替发往 Path A (偶 batch) 与 Path B (奇 batch) */
    for (j = 0; j < (uint32_t)BATS_M; j++) {
        uint32_t na = 0;
        uint32_t nb = 0;

        for (batch = 0; batch < n_batches; batch++) {
            uint32_t bid = batch_offset + batch;
            size_t src = ((size_t)batch * (size_t)BATS_M + (size_t)j) * stride;

            if ((bid & 1u) == 0u) {
                memcpy(scratch + (size_t)na * stride, pkts + src, stride);
                na++;
            }
        }
        if (na > 0 && send_burst_to(tx, scratch, (int)na, stride, &tx->next, 0) != 0) {
            return -1;
        }
        for (batch = 0; batch < n_batches; batch++) {
            uint32_t bid = batch_offset + batch;
            size_t src = ((size_t)batch * (size_t)BATS_M + (size_t)j) * stride;

            if ((bid & 1u) != 0u) {
                memcpy(scratch + (size_t)nb * stride, pkts + src, stride);
                nb++;
            }
        }
        if (nb > 0 && send_burst_to(tx, scratch, (int)nb, stride, &tx->next2, 1) != 0) {
            return -1;
        }
    }
    return 0;
}

typedef struct {
    uint16_t flow;
    uint32_t gen;
    uint32_t want;
} NackReq;

typedef struct {
    pthread_mutex_t mu;
    int fd;
    volatile int stop;
    NackReq q[64];
    int n;
    uint64_t rx;
    uint64_t overflow;
} NackRx;

static void *nack_rx_main(void *arg)
{
    NackRx *nx = arg;

    pthread_setname_np(pthread_self(), "src-nack");
    while (!nx->stop) {
        struct pollfd pfd;
        uint8_t buf[BATS_LINE_HDR];
        ssize_t n;
        int pr;

        pfd.fd = nx->fd;
        pfd.events = POLLIN;
        pr = poll(&pfd, 1, 20);
        if (pr < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (pr == 0 || (pfd.revents & POLLIN) == 0) {
            continue;
        }
        n = recv(nx->fd, buf, sizeof(buf), MSG_DONTWAIT);
        if (n < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
                continue;
            }
            break;
        }
        if (n < (ssize_t)BATS_LINE_HDR || get_u32(buf) != BATS_LINE_MAGIC ||
            buf[4] != BATS_LINE_VERSION || buf[5] != BATS_LINE_NACK) {
            continue;
        }
        pthread_mutex_lock(&nx->mu);
        nx->rx++;
        {
            uint16_t flow = (uint16_t)get_u16(buf + 6);
            uint32_t gen = get_u32(buf + 8);
            uint32_t want = get_u32(buf + 12);
            int qi;
            int found = 0;

            if (want == 0) {
                want = NACK_ASK;
            }
            for (qi = 0; qi < nx->n; qi++) {
                if (nx->q[qi].flow == flow && nx->q[qi].gen == gen) {
                    if (want > nx->q[qi].want) {
                        nx->q[qi].want = want;
                    }
                    found = 1;
                    break;
                }
            }
            if (!found) {
                if (nx->n < (int)(sizeof(nx->q) / sizeof(nx->q[0]))) {
                    nx->q[nx->n].flow = flow;
                    nx->q[nx->n].gen = gen;
                    nx->q[nx->n].want = want;
                    nx->n++;
                } else {
                    nx->overflow++;
                }
            }
        }
        pthread_mutex_unlock(&nx->mu);
    }
    return NULL;
}

static int src_pop_nacks(NackRx *nx, NackReq *out, int cap)
{
    int n;

    pthread_mutex_lock(&nx->mu);
    n = nx->n < cap ? nx->n : cap;
    if (n > 0) {
        memcpy(out, nx->q, (size_t)n * sizeof(NackReq));
        if (nx->n > n) {
            memmove(nx->q, nx->q + n, (size_t)(nx->n - n) * sizeof(NackReq));
        }
        nx->n -= n;
    }
    pthread_mutex_unlock(&nx->mu);
    return n;
}

/* 按 NACK 补发还没发过的 batch_id。编号从基线个数接着往后，不超过预留的空号。 */
static int src_send_repair(Tx *tx, int file_fd, long file_size, int K, int T,
                           int coded_k, uint64_t seed, uint32_t gen, uint16_t flow,
                           uint32_t batch0, uint32_t nbatch, uint32_t hdr_batches,
                           uint32_t n_gens)
{
    size_t gen_bytes = (size_t)K * (size_t)T;
    size_t coded_bytes = (size_t)coded_k * (size_t)T;
    size_t stride = (size_t)BATS_LINE_HDR + (size_t)T;
    size_t off;
    size_t ncopy;
    uint8_t *block;
    uint8_t *payload;
    uint8_t *pkts;
    uint8_t *stripe;
    uint32_t batch;
    int rc = -1;

    if (nbatch == 0 || batch0 + nbatch > hdr_batches) {
        return -1;
    }
    off = (size_t)gen * gen_bytes;
    if (off >= (size_t)file_size) {
        return -1;
    }
    ncopy = gen_bytes;
    if (ncopy > (size_t)file_size - off) {
        ncopy = (size_t)file_size - off;
    }
    block = calloc(1, coded_bytes == 0 ? 1 : coded_bytes);
    payload = malloc((size_t)BATS_M * (size_t)T);
    pkts = malloc((size_t)nbatch * (size_t)BATS_M * stride);
    stripe = malloc((size_t)nbatch * (size_t)BATS_M * stride);
    if (block == NULL || payload == NULL || pkts == NULL || stripe == NULL) {
        goto out;
    }
    if (ncopy > 0 && pread_all(file_fd, block, ncopy, (off_t)off) != 0) {
        goto out;
    }
    if (!line_copy) {
        precode_apply(block, K, T, seed);
    }
    for (batch = 0; batch < nbatch; batch++) {
        uint8_t coeff[BATS_M * BATS_M];
        uint32_t id = batch0 + batch;
        int j;

        if (line_copy) {
            goto out;
        }
        if (bats_encode(block, coded_k, T, seed, id, coeff, payload) != 0) {
            goto out;
        }
        for (j = 0; j < BATS_M; j++) {
            uint8_t *buf = pkts + ((size_t)batch * BATS_M + (size_t)j) * stride;

            memset(buf, 0, BATS_LINE_HDR);
            put_u32(buf + 0, BATS_LINE_MAGIC);
            buf[4] = BATS_LINE_VERSION;
            buf[5] = BATS_LINE_DATA;
            put_u16(buf + 6, flow);
            put_u32(buf + 8, gen);
            put_u32(buf + 12, id);
            put_u16(buf + 16, (unsigned)j);
            put_u16(buf + 18, (unsigned)T);
            put_u32(buf + 20, (uint32_t)file_size);
            put_u32(buf + 24, (uint32_t)coded_k);
            put_u32(buf + 28, hdr_batches);
            put_u32(buf + 32, n_gens);
            memcpy(buf + 36, coeff + (size_t)j * BATS_M, BATS_M);
            memcpy(buf + BATS_LINE_HDR, payload + (size_t)j * (size_t)T, (size_t)T);
        }
    }
    rc = send_striped_dual(tx, pkts, batch0, nbatch, stride, stripe, flow);
out:
    free(block);
    free(payload);
    free(pkts);
    free(stripe);
    return rc;
}

static int src_serve_nacks(NackRx *nx, Tx *tx, int file_fd, long file_size, int K, int T,
                           int coded_k, uint64_t seed, uint16_t flow_base, int n_flows,
                           uint32_t n_gens, uint32_t n_batches, uint32_t hdr_batches,
                           uint8_t *repair_sent, uint64_t *packets, uint64_t *batches)
{
    NackReq req[16];
    int n;
    int i;

    n = src_pop_nacks(nx, req, (int)(sizeof(req) / sizeof(req[0])));
    for (i = 0; i < n; i++) {
        uint32_t fi;
        uint8_t *sent;
        uint32_t room;
        uint32_t take;

        if (req[i].flow < flow_base) {
            continue;
        }
        fi = (uint32_t)req[i].flow - (uint32_t)flow_base;
        if (fi >= (uint32_t)n_flows || req[i].gen >= n_gens) {
            continue;
        }
        sent = &repair_sent[(size_t)fi * n_gens + req[i].gen];
        if (*sent >= NACK_SPARE) {
            continue;
        }
        /* want 是这一代总共要有的补发 batch。重复的 NACK 不会再往上加。 */
        room = NACK_SPARE;
        take = req[i].want == 0 ? NACK_ASK : req[i].want;
        if (take > room) {
            take = room;
        }
        if (take <= *sent) {
            continue;
        }
        take -= *sent;
        if (take == 0) {
            continue;
        }
        if (src_send_repair(tx, file_fd, file_size, K, T, coded_k, seed, req[i].gen, req[i].flow,
                            n_batches + *sent, take, hdr_batches, n_gens) != 0) {
            return -1;
        }
        *sent = (uint8_t)(*sent + take);
        *batches += take;
        *packets += (uint64_t)take * (uint64_t)BATS_M;
    }
    return n;
}

static int run_source(const char *path, Tx *tx, int K, int T, uint64_t seed,
                      uint32_t n_batches_arg, uint16_t flow_id, int n_flows, int worker_arg)
{
    int file_fd;
    struct stat st;
    long file_size;
    size_t gen_bytes;
    size_t coded_bytes;
    int coded_k;
    uint32_t n_gens;
    uint32_t n_batches;
    int unit_ok = 1;
    uint64_t data_packets = 0;
    uint64_t t0;
    SrcPipe pipe;
    pthread_t workers[SRC_WIN];
    int nworkers;
    int started = 0;
    int i;
    long nproc;

    if (K < 1 || T < 1 || T > BATS_LINE_MAX_T) {
        die("K 或 T 不合法");
    }
    file_fd = open(path, O_RDONLY);
    if (file_fd < 0) {
        perror("bats-mp: open");
        return 1;
    }
    if (fstat(file_fd, &st) != 0 || st.st_size < 0 || st.st_size > 0x7fffffffL) {
        close(file_fd);
        die("文件大小不合法");
    }
    file_size = (long)st.st_size;

    gen_bytes = (size_t)K * (size_t)T;
    coded_k = precode_k(K);
    coded_bytes = (size_t)coded_k * (size_t)T;
    n_gens = file_size == 0
                 ? 0u
                 : (uint32_t)(((size_t)file_size + gen_bytes - 1u) / gen_bytes);
    n_batches = n_batches_arg == 0 ? batches_line(coded_k, tx->loss_percent) : n_batches_arg;
    if (n_batches < 1u) {
        n_batches = 1u;
    }
    {
        uint32_t hdr_batches = n_batches;

        if (line_nack) {
            if (n_batches > 65535u / (unsigned)BATS_M - NACK_SPARE) {
                die("batch 数加上补发空号超出包头");
            }
            hdr_batches = n_batches + NACK_SPARE;
        }
        n_batches_arg = hdr_batches;
    }

    fprintf(stderr,
            "bats-line: role=source api=bats_encode M=%d K=%d precode=%d K_bats=%d T=%d "
            "gens=%u batches_per_gen=%u hdr_batches=%u file_bytes=%ld seed=%" PRIu64 " flow=%u flows=%d "
            "g_on_wire=0 coeff_bytes=%d psi=line copy=%s nack=%d\n",
            BATS_M, K, coded_k - K, coded_k, T, n_gens, n_batches, n_batches_arg, file_size, seed,
            (unsigned)flow_id, n_flows, BATS_M, line_add1 ? "add1" : (line_copy ? "copy" : "0"),
            line_nack);

    memset(&pipe, 0, sizeof(pipe));
    pipe.file_fd = file_fd;
    pipe.file_size = file_size;
    pipe.K = K;
    pipe.T = T;
    pipe.coded_k = coded_k;
    pipe.seed = seed;
    pipe.n_gens = n_gens;
    pipe.n_batches = n_batches;
    pipe.hdr_batches = n_batches_arg;
    pipe.k_pkts = (uint32_t)coded_k;
    pipe.flow_base = flow_id;
    pipe.n_flows = n_flows < 1 ? 1 : n_flows;
    if ((uint32_t)pipe.flow_base + (uint32_t)pipe.n_flows - 1u > 65535u) {
        die("flow-id 与 flows 超出 65535");
    }
    pipe.stride = (size_t)BATS_LINE_HDR + (size_t)T;
    pipe.gen_bytes = gen_bytes;
    pipe.coded_bytes = coded_bytes;
    for (i = 0; i < SRC_WIN; i++) {
        size_t pkt_n = (size_t)n_batches * BATS_M * pipe.stride;

        pipe.slot[i].pkts = malloc(pkt_n == 0 ? 1 : pkt_n);
        if (pipe.slot[i].pkts == NULL) {
            die("内存不足");
        }
    }
    if (pthread_mutex_init(&pipe.mu, NULL) != 0 || pthread_cond_init(&pipe.cv, NULL) != 0) {
        die("无法创建编码线程");
    }
    nproc = sysconf(_SC_NPROCESSORS_ONLN);
    if (worker_arg > 0) {
        nworkers = worker_arg;
    } else {
        nworkers = nproc > 1 ? (int)nproc - 1 : 1;
    }
    if (nworkers > SRC_WIN) {
        nworkers = SRC_WIN;
    }
    if (n_gens > 0 && (uint32_t)nworkers > (uint32_t)pipe.n_flows * n_gens) {
        nworkers = (int)((uint32_t)pipe.n_flows * n_gens);
    }
    if (n_gens == 0) {
        nworkers = 0;
    }
    t0 = mono_ns();
    pthread_setname_np(pthread_self(), "src-send");
    for (i = 0; i < nworkers; i++) {
        if (pthread_create(&workers[i], NULL, src_worker, &pipe) != 0) {
            pipe.failed = 1;
            break;
        }
        started++;
    }
    {
        uint32_t gen;
        uint8_t *stripe;
        size_t stripe_bytes = (size_t)n_batches * (size_t)BATS_M * pipe.stride;
        NackRx nrx;
        pthread_t nrx_th;
        int nrx_started = 0;
        uint8_t *repair_sent = NULL;
        uint64_t repair_packets = 0;
        uint64_t repair_batches = 0;

        stripe = malloc(stripe_bytes == 0 ? 1 : stripe_bytes);
        if (stripe == NULL) {
            pipe.failed = 1;
            die("交错发送的缓冲区不足");
        }
        if (line_nack) {
            size_t nrepair = (size_t)pipe.n_flows * (n_gens == 0 ? 1u : n_gens);

            repair_sent = calloc(nrepair, 1u);
            if (repair_sent == NULL) {
                die("补发记录内存不足");
            }
            memset(&nrx, 0, sizeof(nrx));
            nrx.fd = tx->fd;
            if (pthread_mutex_init(&nrx.mu, NULL) != 0 ||
                pthread_create(&nrx_th, NULL, nack_rx_main, &nrx) != 0) {
                die("无法接收 NACK");
            }
            nrx_started = 1;
        }
        for (gen = 0; gen < n_gens && !pipe.failed; gen++) {
            int base;

            for (base = 0; base < pipe.n_flows && !pipe.failed;) {
                int group = pipe.n_flows - base;
                int k;
                uint32_t batch;

                if (group > SRC_WIN) {
                    group = SRC_WIN;
                }
                for (k = 0; k < group; k++) {
                    uint32_t job = gen * (uint32_t)pipe.n_flows + (uint32_t)base + (uint32_t)k;
                    int si = (int)(job % SRC_WIN);
                    uint16_t fid = (uint16_t)(pipe.flow_base + base + k);

                    pthread_mutex_lock(&pipe.mu);
                    while ((pipe.slot[si].state != 2 || pipe.slot[si].gen != gen ||
                            pipe.slot[si].flow_id != fid) &&
                           !pipe.failed) {
                        pthread_cond_wait(&pipe.cv, &pipe.mu);
                    }
                    if (!pipe.failed && !pipe.slot[si].unit_ok) {
                        unit_ok = 0;
                    }
                    pthread_mutex_unlock(&pipe.mu);
                }
                if (pipe.failed) {
                    break;
                }
                /* 一代内部按包序号交错。多条流仍按 batch 组轮流，组内同样交错。 */
                if (group == 1) {
                    uint32_t job = gen * (uint32_t)pipe.n_flows + (uint32_t)base;
                    int si = (int)(job % SRC_WIN);
                    uint16_t fid = (uint16_t)(pipe.flow_base + base);

                    if (send_striped_dual(tx, pipe.slot[si].pkts, 0u, n_batches, pipe.stride,
                                          stripe, fid) != 0) {
                        pthread_mutex_lock(&pipe.mu);
                        pipe.failed = 1;
                        pthread_cond_broadcast(&pipe.cv);
                        pthread_mutex_unlock(&pipe.mu);
                    } else {
                        data_packets += (uint64_t)n_batches * (uint64_t)BATS_M;
                    }
                } else {
                    for (batch = 0; batch < n_batches && !pipe.failed;) {
                        /* 6 个 batch（双路径每条 3 个），40 包内低于 GSO 上限且偶奇均衡。 */
                        uint32_t step = n_batches - batch;

                        if (step > 6u) {
                            step = 6u;
                        }
                        for (k = 0; k < group && !pipe.failed; k++) {
                            uint32_t job =
                                gen * (uint32_t)pipe.n_flows + (uint32_t)base + (uint32_t)k;
                            int si = (int)(job % SRC_WIN);
                            uint16_t fid = (uint16_t)(pipe.flow_base + base + k);
                            uint8_t *pkts = pipe.slot[si].pkts +
                                            (size_t)batch * (size_t)BATS_M * pipe.stride;

                            if (send_striped_dual(tx, pkts, batch, step, pipe.stride, stripe,
                                                  fid) != 0) {
                                pthread_mutex_lock(&pipe.mu);
                                pipe.failed = 1;
                                pthread_cond_broadcast(&pipe.cv);
                                pthread_mutex_unlock(&pipe.mu);
                            } else {
                                data_packets += (uint64_t)step * (uint64_t)BATS_M;
                            }
                        }
                        batch += step;
                    }
                }
                pthread_mutex_lock(&pipe.mu);
                for (k = 0; k < group; k++) {
                    uint32_t job = gen * (uint32_t)pipe.n_flows + (uint32_t)base + (uint32_t)k;
                    int si = (int)(job % SRC_WIN);

                    pipe.slot[si].state = 0;
                }
                pipe.released += (uint32_t)group;
                pthread_cond_broadcast(&pipe.cv);
                pthread_mutex_unlock(&pipe.mu);
                base += group;
            }
            if (line_nack && !pipe.failed &&
                src_serve_nacks(&nrx, tx, file_fd, file_size, K, T, coded_k, seed, pipe.flow_base,
                                pipe.n_flows, n_gens, n_batches, pipe.hdr_batches, repair_sent,
                                &repair_packets, &repair_batches) < 0) {
                pipe.failed = 1;
            }
        }
        if (line_nack && !pipe.failed) {
            uint64_t sent_ns = mono_ns() - t0;
            uint64_t quiet = mono_ns() + 80000000ull;
            uint64_t deadline = mono_ns() + 250000000ull;

            while (mono_ns() < deadline) {
                int served = src_serve_nacks(&nrx, tx, file_fd, file_size, K, T, coded_k, seed,
                                             pipe.flow_base, pipe.n_flows, n_gens, n_batches,
                                             pipe.hdr_batches, repair_sent, &repair_packets,
                                             &repair_batches);
                struct pollfd pfd;

                if (served < 0) {
                    pipe.failed = 1;
                    break;
                }
                if (served > 0) {
                    quiet = mono_ns() + 80000000ull;
                    continue;
                }
                if (mono_ns() >= quiet) {
                    break;
                }
                pfd.fd = tx->fd;
                pfd.events = 0;
                poll(&pfd, 1, 5);
            }
            data_packets += repair_packets;
            fprintf(stderr,
                    "bats-line: role=source nack_rx=%" PRIu64 " nack_overflow=%" PRIu64
                    " repair_batches=%" PRIu64 " repair_packets=%" PRIu64
                    " sent_ms=%" PRIu64 "\n",
                    nrx.rx, nrx.overflow, repair_batches, repair_packets,
                    (uint64_t)(sent_ns / 1000000ull));
        }
        if (nrx_started) {
            nrx.stop = 1;
            pthread_join(nrx_th, NULL);
            pthread_mutex_destroy(&nrx.mu);
        }
        free(repair_sent);
        free(stripe);
    }
    pthread_mutex_lock(&pipe.mu);
    pthread_cond_broadcast(&pipe.cv);
    pthread_mutex_unlock(&pipe.mu);
    for (i = 0; i < started; i++) {
        pthread_join(workers[i], NULL);
    }
    for (i = 0; i < SRC_WIN; i++) {
        free(pipe.slot[i].pkts);
    }
    pthread_cond_destroy(&pipe.cv);
    pthread_mutex_destroy(&pipe.mu);
    close(file_fd);
    if (pipe.failed) {
        return 1;
    }
    if (!unit_ok) {
        die("源系数不是 I_M 的列，编码结果不符合 BATS");
    }
    {
        uint64_t elapsed_ns = mono_ns() - t0;
        int fi;

        for (fi = 0; fi < pipe.n_flows; fi++) {
            uint16_t fid = (uint16_t)(pipe.flow_base + fi);

            if (!tx->have_next2) {
                if (send_end_to(tx, &tx->next, 0u, 1u, SPLIT_BATCH, fid, (uint32_t)file_size,
                                (uint32_t)coded_k, pipe.hdr_batches, n_gens) != 0) {
                    return 1;
                }
            } else if (mp_split_mode == SPLIT_FLOW) {
                uint8_t pid = (uint8_t)(fid & 1u);
                const struct sockaddr_in *to = pid == 0 ? &tx->next : &tx->next2;

                if (send_end_to(tx, to, pid, 1u, SPLIT_FLOW, fid, (uint32_t)file_size,
                                (uint32_t)coded_k, pipe.hdr_batches, n_gens) != 0) {
                    return 1;
                }
            } else {
                if (send_end_to(tx, &tx->next, 0u, 2u, SPLIT_BATCH, fid, (uint32_t)file_size,
                                (uint32_t)coded_k, pipe.hdr_batches, n_gens) != 0) {
                    return 1;
                }
                if (send_end_to(tx, &tx->next2, 1u, 2u, SPLIT_BATCH, fid, (uint32_t)file_size,
                                (uint32_t)coded_k, pipe.hdr_batches, n_gens) != 0) {
                    return 1;
                }
            }
        }
        fprintf(stderr,
                "bats-line: role=source unit_coeff_ok=1 flows=%d workers=%d data_packets=%" PRIu64
                " path0_pkts=%" PRIu64 " path1_pkts=%" PRIu64
                " path0_bytes=%" PRIu64 " path1_bytes=%" PRIu64
                " loss_drops=%" PRIu64 " wire_bytes=%" PRIu64
                " elapsed_ms=%" PRIu64 " achieved_mbps=%" PRIu64
                " raw_bytes=%" PRIu64 " raw_mbps=%" PRIu64
                " target_mbps=%d pace_intent_us=%" PRIu64
                " pace_actual_us=%" PRIu64 " pace_sleeps=%" PRIu64
                " pace_skips=%" PRIu64 "\n",
                pipe.n_flows, started, data_packets, tx->path_sent[0], tx->path_sent[1],
                tx->path_bytes[0], tx->path_bytes[1], tx->dropped, tx->wire_bytes,
                (uint64_t)(elapsed_ns / 1000000ull),
                mbps_of(tx->wire_bytes, elapsed_ns),
                (uint64_t)file_size * (uint64_t)pipe.n_flows,
                mbps_of((uint64_t)file_size * (uint64_t)pipe.n_flows, elapsed_ns),
                tx->rate_mbps,
                (uint64_t)(tx->pace_intent_ns / 1000u),
                (uint64_t)(tx->pace_actual_ns / 1000u),
                tx->pace_sleeps, tx->pace_skips);
    }
    return 0;
}

#define RELAY_SLOTS 2048
/* 未完成的 generation 超过这个数就先译最老的。22 个 batch 一代大约 250KB，
   32 代约 8MB。目的端等待两倍 reorder-ms；10ms 时等 20ms，32 代能盖住
   2 Gbit/s 以上，由等待时间关代，而不是这个上限。 */
#define DEST_INFLIGHT_CAP 512
#define GEN_FILLING 1
#define GEN_QUEUED 2
#define GEN_DECODING 3

typedef struct {
    int used;
    uint16_t flow_id;
    uint32_t gen_id;
    uint32_t batch_id;
    uint16_t T;
    int n;
    uint8_t seen[BATS_M];
    uint8_t coeff[BATS_M * BATS_M];
    uint8_t *payload;
    uint64_t last_ns;
} RelaySlot;

typedef struct {
    uint8_t *bits;
    uint32_t n_gens;
    uint32_t stride;
} FlowFlush;

/* 按 flow_id、generation 直接定位。流号不小于 BATS_MAX_FLOWS 时退回线性表。 */
typedef struct {
    FlowFlush flow[BATS_MAX_FLOWS];
    struct FlushedGen *extra;
    int nextra;
} FlushSet;

typedef struct FlushedGen {
    uint16_t flow_id;
    uint32_t gen_id;
    uint8_t *bits;
    size_t nbytes;
} FlushedGen;

typedef struct {
    int used;
    uint16_t flow_id;
    int end_seen;
    int have_meta;
    uint32_t file_size;
    uint32_t k_pkts;
    uint32_t n_batches;
    uint32_t n_gens;
    uint64_t recode_state;
    uint64_t full_n;
    uint64_t batch_n;
    uint32_t high_gen;
    int have_high;
    int end_pkt;
    uint8_t path_id;
    uint8_t n_paths;
    uint8_t split_mode;
} FlowRx;

typedef struct {
    uint64_t last_ns;
    uint64_t data_pkts;
    uint64_t recode_seed;
    int expect_flows;
    int n_flows;
    int reorder_ms;
    int16_t flow_at[BATS_MAX_FLOWS];
    FlowRx flow[BATS_MAX_FLOWS];
} RxMeta;

typedef struct GenBuf {
    int used;
    int phase;
    uint16_t flow_id;
    int flow_i;
    uint32_t gen_id;
    uint64_t last_ns;
    size_t n;
    size_t cap;
    int attempt;
    int nack_rounds;
    int nack_due;
    uint32_t nack_want;
    uint64_t nack_ns;
    uint32_t *batch_id;
    uint16_t *index;
    uint16_t *place;
    uint8_t *coeff;
    uint8_t *pay;
    struct GenBuf *next;
} GenBuf;

typedef struct {
    int used;
    uint16_t flow_id;
    int fd;
    int have_meta;
    int end_seen;
    uint32_t file_size;
    uint32_t k_pkts;
    uint32_t n_batches;
    uint32_t n_gens;
    uint64_t data_pkts;
    uint64_t last_ns;
    int n_done;
    unsigned char *touched;
    unsigned char *finished;
    unsigned char *ranked;
    uint32_t high_gen;
    int have_high;
    uint8_t end_path_mask;
    uint8_t expected_paths;
} DestFlow;

typedef struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    GenBuf *gens;
    DestFlow flows[BATS_MAX_FLOWS];
    int16_t flow_at[BATS_MAX_FLOWS];
    int n_flows;
    int expect_flows;
    const char *out_path;
    int spare_fd;
    uint64_t last_rx_ns;
    int K;
    int T;
    uint64_t seed;
    int stop;
    int failed;
    int n_done;
    uint64_t dense;
    uint64_t symbols;
    int bp_sum;
    int inact_sum;
    int bad_gens;
    int fit_psi;
    int reorder_ms;
    int nack;
    int nack_fd;
    struct sockaddr_in nack_to;
    uint64_t nack_pkts;
    uint64_t probe_ok;
    uint64_t probe_fail;
    uint64_t repair_pkts;
    uint64_t drop_late;
    uint64_t path0_pkts;
    uint64_t path1_pkts;
    int nack_pending;
    int rank_hist[BATS_M + 1];
} DestPool;

static int flows_all_ended(const RxMeta *rx)
{
    int i;
    int n = 0;
    int expect = rx->expect_flows > 0 ? rx->expect_flows : 1;

    for (i = 0; i < rx->n_flows; i++) {
        if (!rx->flow[i].used) {
            continue;
        }
        n++;
        if (!rx->flow[i].end_seen) {
            return 0;
        }
    }
    return n >= expect;
}

static int flows_all_end_pkt(const RxMeta *rx)
{
    int i;
    int n = 0;
    int expect = rx->expect_flows > 0 ? rx->expect_flows : 1;

    for (i = 0; i < rx->n_flows; i++) {
        if (!rx->flow[i].used) {
            continue;
        }
        n++;
        if (!rx->flow[i].end_pkt) {
            return 0;
        }
    }
    return n >= expect;
}

static FlowRx *flow_get(RxMeta *rx, uint16_t flow_id, int create)
{
    int i;
    FlowRx *f;

    if (flow_id < BATS_MAX_FLOWS) {
        int at = rx->flow_at[flow_id];

        if (at >= 0 && at < rx->n_flows && rx->flow[at].used && rx->flow[at].flow_id == flow_id) {
            return &rx->flow[at];
        }
    } else {
        for (i = 0; i < rx->n_flows; i++) {
            if (rx->flow[i].used && rx->flow[i].flow_id == flow_id) {
                return &rx->flow[i];
            }
        }
    }
    if (!create) {
        return NULL;
    }
    if (rx->n_flows >= BATS_MAX_FLOWS) {
        return NULL;
    }
    f = &rx->flow[rx->n_flows];
    memset(f, 0, sizeof(*f));
    f->used = 1;
    f->flow_id = flow_id;
    f->path_id = (uint8_t)mp_path_id;
    f->n_paths = (uint8_t)(mp_n_paths > 0 ? mp_n_paths : 1);
    f->split_mode = (uint8_t)mp_split_mode;
    f->recode_state = rx->recode_seed + (uint64_t)flow_id * 0x9E3779B97F4A7C15ull;
    if (f->recode_state == 0) {
        f->recode_state = 1;
    }
    if (flow_id < BATS_MAX_FLOWS) {
        rx->flow_at[flow_id] = (int16_t)rx->n_flows;
    }
    rx->n_flows++;
    return f;
}

static void flow_note_meta(FlowRx *f, const uint8_t *buf)
{
    uint32_t k = get_u32(buf + 24);

    if (k == 0) {
        return;
    }
    f->file_size = get_u32(buf + 20);
    f->k_pkts = k;
    f->n_batches = get_u32(buf + 28);
    f->n_gens = get_u32(buf + 32);
    f->have_meta = 1;
}

static uint64_t relay_expected_batches(const FlowRx *f)
{
    uint32_t per_gen;

    if (f == NULL || !f->have_meta || f->n_gens == 0 || f->n_batches == 0) {
        return 0;
    }
    if (f->n_paths == 2u && f->split_mode == SPLIT_BATCH) {
        uint32_t pid = (uint32_t)(f->path_id & 1u);

        per_gen = (f->n_batches + 1u - pid) / 2u;
    } else {
        per_gen = f->n_batches;
    }
    return (uint64_t)f->n_gens * (uint64_t)per_gen;
}

static void flow_note_complete(FlowRx *f)
{
    uint64_t expect;

    if (f->end_seen || !f->have_meta) {
        return;
    }
    expect = relay_expected_batches(f);
    if (expect > 0 && f->full_n >= expect) {
        f->end_seen = 1;
    }
}

static int batch_bit(const uint8_t *bits, size_t nbytes, uint32_t batch)
{
    size_t byte = (size_t)batch >> 3;

    if (bits == NULL || byte >= nbytes) {
        return 0;
    }
    return (bits[byte] >> (batch & 7u)) & 1;
}

static int batch_was_flushed(const FlushSet *set, uint16_t flow_id, uint32_t gen, uint32_t batch)
{
    const FlowFlush *f;
    size_t byte;
    int i;

    if (flow_id < BATS_MAX_FLOWS) {
        f = &set->flow[flow_id];
        byte = (size_t)batch >> 3;
        if (gen >= f->n_gens || byte >= f->stride) {
            return 0;
        }
        return batch_bit(f->bits + (size_t)gen * f->stride, f->stride, batch);
    }
    for (i = 0; i < set->nextra; i++) {
        if (set->extra[i].flow_id == flow_id && set->extra[i].gen_id == gen) {
            return batch_bit(set->extra[i].bits, set->extra[i].nbytes, batch);
        }
    }
    return 0;
}

static int mark_extra(FlushSet *set, uint16_t flow_id, uint32_t gen, uint32_t batch)
{
    int i;
    FlushedGen *m = NULL;
    size_t byte = (size_t)batch >> 3;
    size_t need = byte + 1;
    uint8_t *nb;
    FlushedGen *nv;

    for (i = 0; i < set->nextra; i++) {
        if (set->extra[i].flow_id == flow_id && set->extra[i].gen_id == gen) {
            m = &set->extra[i];
            break;
        }
    }
    if (m == NULL) {
        nv = realloc(set->extra, (size_t)(set->nextra + 1) * sizeof(FlushedGen));
        if (nv == NULL) {
            return -1;
        }
        set->extra = nv;
        m = &nv[set->nextra];
        memset(m, 0, sizeof(*m));
        m->flow_id = flow_id;
        m->gen_id = gen;
        set->nextra++;
    }
    if (m->nbytes < need) {
        nb = realloc(m->bits, need);
        if (nb == NULL) {
            return -1;
        }
        memset(nb + m->nbytes, 0, need - m->nbytes);
        m->bits = nb;
        m->nbytes = need;
    }
    m->bits[byte] |= (uint8_t)(1u << (batch & 7u));
    return 0;
}

static int mark_flushed(FlushSet *set, uint16_t flow_id, uint32_t gen, uint32_t batch)
{
    FlowFlush *f;
    size_t byte = (size_t)batch >> 3;
    uint32_t stride;
    uint32_t n_gens;
    uint8_t *nb;
    uint32_t g;

    if (flow_id >= BATS_MAX_FLOWS) {
        return mark_extra(set, flow_id, gen, batch);
    }
    f = &set->flow[flow_id];
    stride = f->stride == 0 ? (uint32_t)byte + 1u : f->stride;
    if ((uint32_t)byte + 1u > stride) {
        stride = (uint32_t)byte + 1u;
    }
    n_gens = f->n_gens;
    if (gen >= n_gens) {
        n_gens = gen + 1u;
        if (n_gens < f->n_gens * 2u) {
            n_gens = f->n_gens * 2u;
        }
        if (n_gens < 16u) {
            n_gens = 16u;
        }
    }
    if (n_gens != f->n_gens || stride != f->stride) {
        nb = calloc((size_t)n_gens * stride, 1u);
        if (nb == NULL) {
            return -1;
        }
        for (g = 0; g < f->n_gens; g++) {
            memcpy(nb + (size_t)g * stride, f->bits + (size_t)g * f->stride, f->stride);
        }
        free(f->bits);
        f->bits = nb;
        f->n_gens = n_gens;
        f->stride = stride;
    }
    f->bits[(size_t)gen * f->stride + byte] |= (uint8_t)(1u << (batch & 7u));
    return 0;
}

static void free_flushed(FlushSet *set)
{
    int i;

    for (i = 0; i < BATS_MAX_FLOWS; i++) {
        free(set->flow[i].bits);
        set->flow[i].bits = NULL;
    }
    for (i = 0; i < set->nextra; i++) {
        free(set->extra[i].bits);
    }
    free(set->extra);
    set->extra = NULL;
    set->nextra = 0;
}

static void slot_clear(RelaySlot *s)
{
    free(s->payload);
    memset(s, 0, sizeof(*s));
}

static int slot_ready(const RelaySlot *s, const RxMeta *rx, int force)
{
    int i;

    if (!s->used || s->n <= 0) {
        return 0;
    }
    if (force || s->n == BATS_M) {
        return 1;
    }
    /* 同一条流已经出现更新的 generation，缺包 batch 再留 reorder-ms。
       这窗口只盖住时延抖动里晚到的包。reorder-ms 为 0 时立刻重编码，
       避免缺包 batch 一直占到 2048 个槽满。 */
    if (rx == NULL) {
        return 0;
    }
    for (i = 0; i < rx->n_flows; i++) {
        const FlowRx *f = &rx->flow[i];

        if (f->used && f->flow_id == s->flow_id && f->have_high && s->gen_id < f->high_gen) {
            uint64_t need;

            if (rx->reorder_ms <= 0) {
                return 1;
            }
            need = (uint64_t)rx->reorder_ms * 1000000ull;
            if (since_ns(mono_ns(), s->last_ns) >= need) {
                return 1;
            }
        }
    }
    return 0;
}

static int flush_slot(RelaySlot *s, RxMeta *rx, Tx *tx, FlushSet *flushed,
                      uint64_t *partial, uint64_t *full, uint64_t *recoded, uint64_t *data_out,
                      int *hist, uint64_t *busy_ns)
{
    uint8_t coeff_in[BATS_M * BATS_M];
    uint8_t coeff_out[BATS_M * BATS_M];
    uint8_t stack_in[BATS_M * 2048];
    uint8_t stack_out[BATS_M * 2048];
    uint8_t *payload_in = NULL;
    uint8_t *payload_out;
    const uint8_t *coeff_src;
    int heap_in = 0;
    int heap_out = 0;
    int direct;
    int n_in = 0;
    int n_out = 0;
    int j;
    int rc;
    unsigned T = s->T;
    uint64_t t0;
    FlowRx *f = flow_get(rx, s->flow_id, 0);

    if (f == NULL) {
        return -1;
    }

    direct = s->n == BATS_M;
    if (direct) {
        for (j = 0; j < BATS_M; j++) {
            if (!s->seen[j]) {
                direct = 0;
                break;
            }
        }
    }
    if (T > 2048u) {
        payload_out = malloc((size_t)BATS_M * T);
        heap_out = 1;
        if (!direct) {
            payload_in = malloc((size_t)BATS_M * T);
            heap_in = 1;
        }
        if (payload_out == NULL || (heap_in && payload_in == NULL)) {
            free(payload_in);
            free(payload_out);
            return -1;
        }
    } else {
        payload_out = stack_out;
        if (!direct) {
            payload_in = stack_in;
        }
    }
    if (direct) {
        coeff_src = s->coeff;
        payload_in = s->payload;
        n_in = BATS_M;
    } else {
        coeff_src = coeff_in;
        for (j = 0; j < BATS_M; j++) {
            if (!s->seen[j]) {
                continue;
            }
            memcpy(coeff_in + (size_t)n_in * BATS_M, s->coeff + (size_t)j * BATS_M, BATS_M);
            memcpy(payload_in + (size_t)n_in * T, s->payload + (size_t)j * T, T);
            n_in++;
        }
    }
    if (n_in <= 0) {
        if (heap_in) {
            free(payload_in);
        }
        if (heap_out) {
            free(payload_out);
        }
        slot_clear(s);
        return 0;
    }
    t0 = mono_ns();
    if (line_copy) {
        memset(coeff_out, 0, sizeof(coeff_out));
        memset(payload_out, 0, (size_t)BATS_M * T);
        n_in = 0;
        for (j = 0; j < BATS_M; j++) {
            if (!s->seen[j]) {
                continue;
            }
            memcpy(coeff_out + (size_t)j * BATS_M, s->coeff + (size_t)j * BATS_M, BATS_M);
            memcpy(payload_out + (size_t)j * T, s->payload + (size_t)j * T, T);
            n_in++;
        }
        n_out = BATS_M;
        rc = 0;
    } else {
        rc = bats_recode(coeff_src, payload_in, n_in, (int)T, &f->recode_state, coeff_out,
                         payload_out, &n_out);
    }
    if (rc != 0 || n_out != BATS_M) {
        if (heap_in) {
            free(payload_in);
        }
        if (heap_out) {
            free(payload_out);
        }
        return -1;
    }
    if (send_coded(tx, f->flow_id, s->gen_id, s->batch_id, T, coeff_out, payload_out, BATS_M,
                   f->file_size, f->k_pkts, f->n_batches, f->n_gens) < 0) {
        if (heap_in) {
            free(payload_in);
        }
        if (heap_out) {
            free(payload_out);
        }
        return -1;
    }
    *busy_ns += mono_ns() - t0;
    if (n_in < BATS_M) {
        (*partial)++;
    } else {
        (*full)++;
        f->full_n++;
    }
    f->batch_n++;
    flow_note_complete(f);
    (*recoded)++;
    *data_out += (uint64_t)BATS_M;
    hist[n_in]++;
    if (heap_in) {
        free(payload_in);
    }
    if (heap_out) {
        free(payload_out);
    }
    if (mark_flushed(flushed, s->flow_id, s->gen_id, s->batch_id) != 0) {
        slot_clear(s);
        return -1;
    }
    slot_clear(s);
    return 0;
}

static int flush_ready(RelaySlot *slots, RxMeta *rx, Tx *tx, FlushSet *flushed,
                       uint64_t *partial, uint64_t *full, uint64_t *recoded, uint64_t *data_out,
                       int *hist, uint64_t *busy_ns, int force)
{
    for (;;) {
        int best = -1;
        int i;

        for (i = 0; i < RELAY_SLOTS; i++) {
            if (!slot_ready(&slots[i], rx, force)) {
                continue;
            }
            if (best < 0 || slots[i].gen_id < slots[best].gen_id ||
                (slots[i].gen_id == slots[best].gen_id &&
                 slots[i].batch_id < slots[best].batch_id)) {
                best = i;
            }
        }
        if (best < 0) {
            return 0;
        }
        if (flush_slot(&slots[best], rx, tx, flushed, partial, full, recoded, data_out, hist,
                       busy_ns) != 0) {
            return -1;
        }
    }
}

static int flush_oldest_slot(RelaySlot *slots, RxMeta *rx, Tx *tx, FlushSet *flushed,
                             uint64_t *partial, uint64_t *full, uint64_t *recoded,
                             uint64_t *data_out, int *hist, uint64_t *busy_ns)
{
    int best = -1;
    int i;

    for (i = 0; i < RELAY_SLOTS; i++) {
        if (!slots[i].used || slots[i].n <= 0) {
            continue;
        }
        if (best < 0 || slots[i].last_ns < slots[best].last_ns) {
            best = i;
        }
    }
    if (best < 0) {
        return -1;
    }
    return flush_slot(&slots[best], rx, tx, flushed, partial, full, recoded, data_out, hist,
                      busy_ns);
}

static int take_slot(RelaySlot *slots, RxMeta *rx, Tx *tx, FlushSet *flushed,
                     uint64_t *partial, uint64_t *full, uint64_t *recoded, uint64_t *data_out,
                     int *hist, uint64_t *busy_ns, uint16_t flow_id, uint32_t gen, uint32_t batch)
{
    int i;
    int free_i = -1;

    for (i = 0; i < RELAY_SLOTS; i++) {
        if (slots[i].used && slots[i].flow_id == flow_id && slots[i].gen_id == gen &&
            slots[i].batch_id == batch) {
            return i;
        }
        if (!slots[i].used && free_i < 0) {
            free_i = i;
        }
    }
    if (free_i >= 0) {
        return free_i;
    }
    if (flush_ready(slots, rx, tx, flushed, partial, full, recoded, data_out, hist, busy_ns,
                    0) != 0) {
        return -2;
    }
    for (i = 0; i < RELAY_SLOTS; i++) {
        if (!slots[i].used && free_i < 0) {
            free_i = i;
        }
    }
    if (free_i >= 0) {
        return free_i;
    }
    /* 丢包后缺一块的 batch 会一直占着槽，直到空闲超时。
       1000 条流很快占满 2048 槽，之后每个新包都进 held，内存不设上限。
       槽满时先把最久没更新的那一只部分 batch 发出去，腾出一个槽。 */
    if (flush_oldest_slot(slots, rx, tx, flushed, partial, full, recoded, data_out, hist,
                          busy_ns) != 0) {
        return -2;
    }
    for (i = 0; i < RELAY_SLOTS; i++) {
        if (!slots[i].used) {
            return i;
        }
    }
    return -3;
}

static void relay_nack_note(uint16_t flow, uint32_t gen, uint32_t hdr_batches);

static int relay_on_data(RelaySlot *slots, RxMeta *rx, Tx *tx, FlushSet *flushed,
                         uint64_t *partial, uint64_t *full, uint64_t *recoded, uint64_t *data_out,
                         int *hist, uint64_t *busy_ns, const uint8_t *buf, size_t len)
{
    uint32_t gen;
    uint32_t batch;
    uint16_t flow_id;
    unsigned index;
    unsigned T;
    int si;
    RelaySlot *s;
    FlowRx *f;

    if (len < BATS_LINE_HDR) {
        return 0;
    }
    T = get_u16(buf + 18);
    index = get_u16(buf + 16);
    if (T < 1 || T > BATS_LINE_MAX_T || index >= BATS_M ||
        len < (size_t)BATS_LINE_HDR + T) {
        return 0;
    }
    flow_id = (uint16_t)get_u16(buf + 6);
    gen = get_u32(buf + 8);
    batch = get_u32(buf + 12);
    f = flow_get(rx, flow_id, 1);
    if (f == NULL) {
        return -1;
    }
    flow_note_meta(f, buf);
    if (!f->have_high || gen > f->high_gen) {
        f->high_gen = gen;
        f->have_high = 1;
    }
    if (batch_was_flushed(flushed, flow_id, gen, batch)) {
        rx->data_pkts++;
        return 0;
    }
    si = take_slot(slots, rx, tx, flushed, partial, full, recoded, data_out, hist, busy_ns,
                   flow_id, gen, batch);
    if (si == -3) {
        return -3;
    }
    if (si < 0) {
        return -1;
    }
    rx->data_pkts++;
    s = &slots[si];
    if (s->used && (s->T != (uint16_t)T || s->flow_id != flow_id)) {
        return 0;
    }
    if (s->used && s->seen[index]) {
        return 0;
    }
    if (!s->used) {
        memset(s, 0, sizeof(*s));
        s->payload = malloc((size_t)BATS_M * T);
        if (s->payload == NULL) {
            return -1;
        }
        s->used = 1;
        s->flow_id = flow_id;
        s->gen_id = gen;
        s->batch_id = batch;
        s->T = (uint16_t)T;
    }
    memcpy(s->coeff + (size_t)index * BATS_M, buf + 36, BATS_M);
    memcpy(s->payload + (size_t)index * T, buf + BATS_LINE_HDR, T);
    s->seen[index] = 1;
    s->n++;
    s->last_ns = mono_ns();
    relay_nack_note(flow_id, gen, get_u32(buf + 28));
    return 0;
}

static int relay_has_partial(const RelaySlot *slots);

/* 还没看到 END 时，失败期限要盖住整条路径上的所有中继。 */
static uint64_t idle_deadline_ms(int idle_sec, int ended)
{
    uint64_t one;
    uint64_t mult;

    if (idle_sec <= 0) {
        return 0;
    }
    one = (uint64_t)idle_sec * 1000ull;
    mult = (uint64_t)(mp_relays > 0 ? mp_relays + 1 : 3);
    return ended ? one : one * mult;
}

/* 缺包 batch 还在等 reorder-ms 时，不要睡到 idle 超时才醒。返回剩余毫秒，没有这样的 batch 返回 -1。 */
static int relay_reorder_wait_ms(const RelaySlot *slots, const RxMeta *rx)
{
    int i;
    int wait = -1;
    uint64_t now;
    uint64_t need;

    if (rx->reorder_ms <= 0) {
        return -1;
    }
    now = mono_ns();
    need = (uint64_t)rx->reorder_ms * 1000000ull;
    for (i = 0; i < RELAY_SLOTS; i++) {
        const RelaySlot *s = &slots[i];
        int fi;
        int newer = 0;
        uint64_t age;
        int left;

        if (!s->used || s->n <= 0 || s->n >= BATS_M) {
            continue;
        }
        for (fi = 0; fi < rx->n_flows; fi++) {
            const FlowRx *f = &rx->flow[fi];

            if (f->used && f->flow_id == s->flow_id && f->have_high && s->gen_id < f->high_gen) {
                newer = 1;
                break;
            }
        }
        if (!newer) {
            continue;
        }
        age = since_ns(now, s->last_ns);
        if (age >= need) {
            return 1;
        }
        left = (int)((need - age) / 1000000ull);
        if (left < 1) {
            left = 1;
        }
        if (wait < 0 || left < wait) {
            wait = left;
        }
    }
    return wait;
}

static int relay_wait_ms(const RxMeta *rx, int idle_sec)
{
    uint64_t elapsed_ms = since_ns(mono_ns(), rx->last_ns) / 1000000ull;
    uint64_t idle_ms = idle_deadline_ms(idle_sec, flows_all_ended(rx));
    int wait = 200;

    if (mp_end_flush_ms > 0 && flows_all_end_pkt(rx)) {
        uint64_t flush_ms = (uint64_t)mp_end_flush_ms;

        if (rx->reorder_ms > 0 && flush_ms < (uint64_t)rx->reorder_ms * 2ull) {
            flush_ms = (uint64_t)rx->reorder_ms * 2ull;
        }
        if (elapsed_ms >= flush_ms) {
            return 1;
        }
        if (flush_ms - elapsed_ms < (uint64_t)wait) {
            wait = (int)(flush_ms - elapsed_ms);
        }
    }
    if (idle_sec > 0) {
        if (elapsed_ms >= idle_ms) {
            return -1;
        }
        if (idle_ms - elapsed_ms < (uint64_t)wait) {
            wait = (int)(idle_ms - elapsed_ms);
        }
    }
    if (wait < 1) {
        wait = 1;
    }
    return wait;
}

static int relay_has_partial(const RelaySlot *slots)
{
    int i;

    for (i = 0; i < RELAY_SLOTS; i++) {
        if (slots[i].used && slots[i].n > 0 && slots[i].n < BATS_M) {
            return 1;
        }
    }
    return 0;
}

/* 每台中继有收、发两个环。虚拟机大约 2.8GB 内存，512MB 一个环会把机器推进 swap。
   128MB 在 1.2Gbit/s 下大约能存 0.8 秒。 */
#define RELAY_RING_BYTES (128u * 1024u * 1024u)
#define RELAY_SLOT_HDR 16u

typedef struct RxQueue {
    int fd;
    int pkt_T;
    int core;
    CircularBuffer *ring;
    pthread_mutex_t mu;
    pthread_cond_t data_cv;
    pthread_cond_t space_cv;
    size_t slot;
    int stop;
    int ready;
    int failed;
    uint32_t rx_ovfl;
    uint64_t enqueued;
    uint64_t rx_bytes;
    uint64_t first_rx_ns;
    uint64_t last_rx_ns;
} RxQueue;

static void put_u64_raw(uint8_t *p, uint64_t v)
{
    memcpy(p, &v, sizeof(v));
}

static uint64_t get_u64_raw(const uint8_t *p)
{
    uint64_t v;

    memcpy(&v, p, sizeof(v));
    return v;
}

static void queue_wait_ms(RxQueue *q, int ms)
{
    struct timespec ts;

    if (ms < 1) {
        ms = 1;
    }
    clock_gettime(CLOCK_MONOTONIC, &ts);
    ts.tv_sec += ms / 1000;
    ts.tv_nsec += (long)(ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec++;
        ts.tv_nsec -= 1000000000L;
    }
    pthread_mutex_lock(&q->mu);
    if (q->ring->size < q->slot && !q->stop) {
        (void)pthread_cond_timedwait(&q->data_cv, &q->mu, &ts);
    }
    pthread_mutex_unlock(&q->mu);
}

static int queue_pop(RxQueue *q, uint8_t *slotbuf, uint32_t *len, uint64_t *arrival)
{
    pthread_mutex_lock(&q->mu);
    if (q->ring->size < q->slot) {
        pthread_mutex_unlock(&q->mu);
        return 0;
    }
    if (Buffer_Read(q->ring, slotbuf, q->slot) != CB_OK) {
        q->failed = 1;
        pthread_mutex_unlock(&q->mu);
        return -1;
    }
    pthread_cond_signal(&q->space_cv);
    pthread_mutex_unlock(&q->mu);
    *len = get_u32(slotbuf);
    *arrival = get_u64_raw(slotbuf + 8);
    return 1;
}

static int queue_push(RxQueue *q, const uint8_t *pkt, uint32_t len, int is_data)
{
    uint8_t scratch[RELAY_SLOT_HDR + BATS_LINE_HDR + BATS_LINE_MAX_T];

    if (q == NULL || pkt == NULL || len == 0 || RELAY_SLOT_HDR + (size_t)len > q->slot ||
        q->slot > sizeof(scratch)) {
        return -1;
    }
    put_u32(scratch, len);
    scratch[4] = is_data ? 1 : 0;
    memset(scratch + 5, 0, RELAY_SLOT_HDR - 5);
    memcpy(scratch + RELAY_SLOT_HDR, pkt, len);
    pthread_mutex_lock(&q->mu);
    while (q->ring->size + q->slot > q->ring->capacity && !q->stop && !q->failed) {
        pthread_cond_wait(&q->space_cv, &q->mu);
    }
    if (q->stop || q->failed) {
        pthread_mutex_unlock(&q->mu);
        return -1;
    }
    if (Buffer_Write(q->ring, scratch, q->slot) != CB_OK) {
        q->failed = 1;
        pthread_cond_signal(&q->data_cv);
        pthread_mutex_unlock(&q->mu);
        return -1;
    }
    q->enqueued++;
    pthread_cond_signal(&q->data_cv);
    pthread_mutex_unlock(&q->mu);
    return 0;
}

typedef struct {
    Tx *tx;
    RxQueue *q;
} RelaySend;

static void relay_recv_fail(RxQueue *q);

/* 已经排好的等长数据报，一次 sendmmsg。每个 iovec 仍是一个独立的 UDP 包。 */
static int send_datagrams(Tx *tx, const uint8_t *pkts, int n_pkts, size_t stride, int is_data)
{
    enum { SEND_IOV = 64 };
    struct mmsghdr msgs[SEND_IOV];
    struct iovec iov[SEND_IOV];
    int i = 0;

    if (n_pkts < 1 || stride == 0) {
        return -1;
    }
    while (i < n_pkts) {
        int nmsg = 0;
        size_t bytes = 0;
        struct mmsghdr *cur;
        unsigned left;

        memset(msgs, 0, sizeof(msgs));
        while (i < n_pkts && nmsg < SEND_IOV) {
            iov[nmsg].iov_base = (void *)(pkts + (size_t)i * stride);
            iov[nmsg].iov_len = stride;
            msgs[nmsg].msg_hdr.msg_name = tx_hop(tx, pkts + (size_t)i * stride);
            msgs[nmsg].msg_hdr.msg_namelen = sizeof(tx->next);
            msgs[nmsg].msg_hdr.msg_iov = &iov[nmsg];
            msgs[nmsg].msg_hdr.msg_iovlen = 1;
            bytes += stride;
            nmsg++;
            i++;
        }
        pace(tx, bytes);
        cur = msgs;
        left = (unsigned)nmsg;
        while (left > 0) {
            int sent = sendmmsg(tx->fd, cur, left, MSG_DONTWAIT);

            if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
                if (send_wait_out(tx->fd) != 0) {
                    perror("bats-line: poll");
                    return -1;
                }
                continue;
            }
            if (sent < 0) {
                perror("bats-line: sendmmsg");
                return -1;
            }
            if (sent == 0) {
                if (send_wait_out(tx->fd) != 0) {
                    perror("bats-line: poll");
                    return -1;
                }
                continue;
            }
            cur += sent;
            left -= (unsigned)sent;
        }
        tx->sent += (uint64_t)nmsg;
        if (is_data) {
            tx->wire_bytes += bytes;
        }
    }
    return 0;
}

/* 等长 DATA 优先走 UDP_SEGMENT，一次系统调用切成多个数据报。切不开就退回 sendmmsg。 */
static int send_train(Tx *tx, uint8_t *pkts, int n, size_t stride, int is_data, struct sockaddr_in *to)
{
    int cap;
    int off = 0;

    if (!is_data || tx->gso_off || tx->loss_percent > 0) {
        return send_datagrams(tx, pkts, n, stride, is_data);
    }
    cap = (int)(60000u / stride);
    if (cap < 1) {
        cap = 1;
    }
    while (off < n) {
        int chunk = n - off;
        int gr;

        if (chunk > cap) {
            chunk = cap;
        }
        gr = send_gso(tx, pkts + (size_t)off * stride, chunk, stride, to);
        if (gr == 0) {
            off += chunk;
            continue;
        }
        tx->gso_off = 1;
        if (gr == -2) {
            fprintf(stderr, "bats-line: udp gso 只写出一部分，停止转发\n");
            return -1;
        }
        return send_datagrams(tx, pkts + (size_t)off * stride, n - off, stride, is_data);
    }
    return 0;
}

#define RELAY_TX_BATCH 40

static void *relay_send_main(void *arg)
{
    RelaySend *rs = arg;
    Tx *tx = rs->tx;
    RxQueue *q = rs->q;
    uint8_t *slotbuf = NULL;
    uint8_t *batch = NULL;
    uint8_t *stash = NULL;
    uint32_t stash_len = 0;
    int stash_data = 0;
    int have_stash = 0;
    size_t stride_max = (size_t)BATS_LINE_HDR + BATS_LINE_MAX_T;

    pin_core(2);
    pthread_setname_np(pthread_self(), "rly-send");
    slotbuf = malloc(q->slot);
    batch = malloc(RELAY_TX_BATCH * stride_max);
    stash = malloc(stride_max);
    if (slotbuf == NULL || batch == NULL || stash == NULL) {
        free(slotbuf);
        free(batch);
        free(stash);
        relay_recv_fail(q);
        return NULL;
    }
    for (;;) {
        int n = 0;
        uint32_t stride = 0;
        int is_data = 0;
        int stop;
        struct sockaddr_in *hop = NULL;

        if (have_stash) {
            memcpy(batch, stash, stash_len);
            stride = stash_len;
            is_data = stash_data;
            hop = tx_hop(tx, stash);
            n = 1;
            have_stash = 0;
        }
        while (n < RELAY_TX_BATCH) {
            uint32_t len = 0;
            uint64_t arrival = 0;
            int popped;
            int data;
            struct sockaddr_in *ph;

            popped = queue_pop(q, slotbuf, &len, &arrival);
            if (popped < 0) {
                relay_recv_fail(q);
                goto done;
            }
            if (popped == 0) {
                break;
            }
            if (len == 0 || (size_t)len > stride_max || len < BATS_LINE_HDR) {
                relay_recv_fail(q);
                goto done;
            }
            data = slotbuf[4] ? 1 : 0;
            if (data && drop_data(tx)) {
                tx->dropped++;
                continue;
            }
            ph = tx_hop(tx, slotbuf + RELAY_SLOT_HDR);
            if (n > 0 && (len != stride || data != is_data || ph != hop)) {
                memcpy(stash, slotbuf + RELAY_SLOT_HDR, len);
                stash_len = len;
                stash_data = data;
                have_stash = 1;
                break;
            }
            if (n == 0) {
                stride = len;
                is_data = data;
                hop = ph;
            }
            memcpy(batch + (size_t)n * stride, slotbuf + RELAY_SLOT_HDR, len);
            n++;
        }
        if (n > 0) {
            if (send_train(tx, batch, n, stride, is_data, hop) != 0) {
                relay_recv_fail(q);
                break;
            }
            continue;
        }
        pthread_mutex_lock(&q->mu);
        stop = q->stop && q->ring->size < q->slot;
        pthread_mutex_unlock(&q->mu);
        if (stop && !have_stash) {
            break;
        }
        queue_wait_ms(q, 20);
    }
done:
    free(slotbuf);
    free(batch);
    free(stash);
    return NULL;
}

static uint64_t queue_last_rx(RxQueue *q)
{
    uint64_t v;

    pthread_mutex_lock(&q->mu);
    v = q->last_rx_ns;
    pthread_mutex_unlock(&q->mu);
    return v;
}

/* 调用时已持有 q->mu。只计 DATA，END 不进译码前速率。 */
static void queue_note_rx(RxQueue *q, uint32_t len, uint64_t arrival, int is_data)
{
    if (!is_data || len == 0) {
        return;
    }
    if (q->rx_bytes == 0) {
        q->first_rx_ns = arrival != 0 ? arrival : mono_ns();
    }
    q->rx_bytes += len;
}

#define RELAY_RX_BATCH 64

static void relay_note_ovfl(RxQueue *q, struct msghdr *hdr)
{
    struct cmsghdr *cmsg;

    for (cmsg = CMSG_FIRSTHDR(hdr); cmsg != NULL; cmsg = CMSG_NXTHDR(hdr, cmsg)) {
        uint32_t v;

        if (cmsg->cmsg_level != SOL_SOCKET || cmsg->cmsg_type != SO_RXQ_OVFL ||
            cmsg->cmsg_len < CMSG_LEN(sizeof(v))) {
            continue;
        }
        memcpy(&v, CMSG_DATA(cmsg), sizeof(v));
        if (v > q->rx_ovfl) {
            q->rx_ovfl = v;
        }
    }
}

static unsigned udp_gro_seg(struct msghdr *hdr)
{
    struct cmsghdr *cmsg;

    for (cmsg = CMSG_FIRSTHDR(hdr); cmsg != NULL; cmsg = CMSG_NXTHDR(hdr, cmsg)) {
        uint16_t v;

        if (cmsg->cmsg_level != SOL_UDP || cmsg->cmsg_type != UDP_GRO ||
            cmsg->cmsg_len < CMSG_LEN(sizeof(v))) {
            continue;
        }
        memcpy(&v, CMSG_DATA(cmsg), sizeof(v));
        return v;
    }
    return 0;
}

static int relay_pkt_ok(const uint8_t *buf, unsigned n, size_t max_len)
{
    return n >= BATS_LINE_HDR && (size_t)n <= max_len && get_u32(buf) == BATS_LINE_MAGIC &&
           buf[4] == BATS_LINE_VERSION && (buf[5] == BATS_LINE_DATA || buf[5] == BATS_LINE_END);
}

static void relay_recv_fail(RxQueue *q)
{
    pthread_mutex_lock(&q->mu);
    q->failed = 1;
    q->ready = 1;
    pthread_cond_broadcast(&q->data_cv);
    pthread_cond_broadcast(&q->space_cv);
    pthread_mutex_unlock(&q->mu);
}

/* 用户态环放不下时，先把内核套接字里的包拷到这里，再等环空出位置。
   上限大约是一只套接字缓冲；再多说明重编码已经掉队，继续堆只会把内存吃光。 */
#define RELAY_SPILL_MAX (64u * 1024u * 1024u)
#define RELAY_SPILL_HARD (RELAY_SPILL_MAX + 32u * 1024u * 1024u)

typedef struct {
    uint8_t *buf;
    size_t rd;
    size_t n;
    size_t cap;
} Spill;

static void spill_free(Spill *sp)
{
    free(sp->buf);
    sp->buf = NULL;
    sp->rd = 0;
    sp->n = 0;
    sp->cap = 0;
}

static size_t spill_live(const Spill *sp)
{
    return sp->n - sp->rd;
}

/* 只由收包线程调用，而且不能拿着队列锁。已读前缀留在原处，避免每写几百个槽就把整块缓存搬一次。 */
static void spill_compact(Spill *sp)
{
    size_t live;

    if (sp->rd == 0) {
        return;
    }
    live = sp->n - sp->rd;
    if (live > 0) {
        memmove(sp->buf, sp->buf + sp->rd, live);
    }
    sp->n = live;
    sp->rd = 0;
}

static int spill_push(Spill *sp, size_t slot, uint32_t len, uint64_t arrival, const uint8_t *pkt)
{
    uint8_t *d;
    uint8_t *nb;
    size_t need;
    size_t ncap;

    /* 返回 1：前面已经读过的空间够用，调用方先在锁外整理再重试。 */
    if (sp->rd > 0 && sp->n + slot > sp->cap) {
        if (spill_live(sp) + slot > RELAY_SPILL_HARD) {
            return -1;
        }
        return 1;
    }
    need = sp->n + slot;
    if (need > RELAY_SPILL_HARD) {
        return -1;
    }
    if (need > sp->cap) {
        ncap = sp->cap == 0 ? (1024u * 1024u) : sp->cap * 2u;
        if (ncap < need) {
            ncap = need;
        }
        if (ncap > RELAY_SPILL_HARD) {
            ncap = RELAY_SPILL_HARD;
        }
        nb = realloc(sp->buf, ncap);
        if (nb == NULL) {
            return -1;
        }
        sp->buf = nb;
        sp->cap = ncap;
    }
    d = sp->buf + sp->n;
    put_u32(d, len);
    memset(d + 4, 0, RELAY_SLOT_HDR - 4);
    put_u64_raw(d + 8, arrival);
    memcpy(d + RELAY_SLOT_HDR, pkt, len);
    sp->n += slot;
    return 0;
}

static void relay_prep_msgs(struct mmsghdr *msgs, struct iovec *iov, uint8_t *gro, size_t gro_cap,
                            uint8_t *ctrl, size_t ctrl_stride)
{
    int i;

    for (i = 0; i < RELAY_RX_BATCH; i++) {
        iov[i].iov_base = gro + (size_t)i * gro_cap;
        iov[i].iov_len = gro_cap;
        msgs[i].msg_hdr.msg_name = NULL;
        msgs[i].msg_hdr.msg_namelen = 0;
        msgs[i].msg_hdr.msg_iov = &iov[i];
        msgs[i].msg_hdr.msg_iovlen = 1;
        msgs[i].msg_hdr.msg_control = ctrl + (size_t)i * ctrl_stride;
        msgs[i].msg_hdr.msg_controllen = ctrl_stride;
        msgs[i].msg_hdr.msg_flags = 0;
        msgs[i].msg_len = 0;
    }
}

/* 返回 0 表示这一个合并包不能用。截断、拆不开、段长不对都算。 */
static unsigned relay_resolve_seg(struct msghdr *hdr, unsigned total, size_t max_len)
{
    static int warned_split;
    static int warned_seg;
    unsigned seg;

    if ((hdr->msg_flags & MSG_TRUNC) != 0 || total == 0) {
        return 0;
    }
    seg = udp_gro_seg(hdr);
    if (seg == 0) {
        if (total <= max_len) {
            return total;
        }
        if (max_len > 0 && total % (unsigned)max_len == 0) {
            return (unsigned)max_len;
        }
        if (!warned_split) {
            fprintf(stderr, "bats-line: 无法拆开合并包 total=%u\n", total);
            warned_split = 1;
        }
        return 0;
    }
    if (seg > max_len) {
        if (!warned_seg) {
            fprintf(stderr, "bats-line: GRO 段长 %u 超过单包 %zu\n", seg, max_len);
            warned_seg = 1;
        }
        return 0;
    }
    return seg;
}

/* 不持有 q->mu。把套接字里已经排队的包读进 spill，直到 EAGAIN，或 spill 达到上限。
   返回 0 表示套接字已空，1 表示 spill 满了先停，-1 表示读失败或内存不足。 */
static int relay_drain_socket(RxQueue *q, Spill *sp, struct mmsghdr *msgs, struct iovec *iov,
                              uint8_t *gro, size_t gro_cap, uint8_t *ctrl, size_t ctrl_stride,
                              size_t max_len, uint32_t *ovfl)
{
    for (;;) {
        int nmsg;
        int i;
        uint64_t arrival;

        if (spill_live(sp) >= RELAY_SPILL_MAX) {
            return 1;
        }
        relay_prep_msgs(msgs, iov, gro, gro_cap, ctrl, ctrl_stride);
        nmsg = recvmmsg(q->fd, msgs, RELAY_RX_BATCH, MSG_DONTWAIT, NULL);
        if (nmsg < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return 0;
            }
            perror("bats-line: recvmmsg");
            return -1;
        }
        if (nmsg == 0) {
            return 0;
        }
        arrival = mono_ns();
        for (i = 0; i < nmsg; i++) {
            unsigned total = msgs[i].msg_len;
            unsigned seg = relay_resolve_seg(&msgs[i].msg_hdr, total, max_len);
            unsigned off = 0;
            uint8_t *base = gro + (size_t)i * gro_cap;
            uint32_t v;

            v = 0;
            {
                struct cmsghdr *cmsg;

                for (cmsg = CMSG_FIRSTHDR(&msgs[i].msg_hdr); cmsg != NULL;
                     cmsg = CMSG_NXTHDR(&msgs[i].msg_hdr, cmsg)) {
                    uint32_t one;

                    if (cmsg->cmsg_level != SOL_SOCKET || cmsg->cmsg_type != SO_RXQ_OVFL ||
                        cmsg->cmsg_len < CMSG_LEN(sizeof(one))) {
                        continue;
                    }
                    memcpy(&one, CMSG_DATA(cmsg), sizeof(one));
                    if (one > v) {
                        v = one;
                    }
                }
            }
            if (v > *ovfl) {
                *ovfl = v;
            }
            if (seg == 0) {
                continue;
            }
            while (off < total) {
                unsigned n = seg;

                if (total - off < n) {
                    n = total - off;
                }
                if (n == 0) {
                    break;
                }
                if (relay_pkt_ok(base + off, n, max_len)) {
                    int pr = spill_push(sp, q->slot, n, arrival, base + off);

                    if (pr == 1) {
                        spill_compact(sp);
                        pr = spill_push(sp, q->slot, n, arrival, base + off);
                    }
                    if (pr != 0) {
                        return -1;
                    }
                }
                off += n;
            }
        }
    }
}

/* 持有 q->mu。把 spill 写入环。环满之前先放开锁，把内核套接字读空，再等空位。
   成功返回 0，失败或停止返回 -1。返回时仍持有锁。 */
static int spill_into_ring(RxQueue *q, Spill *sp, struct mmsghdr *msgs, struct iovec *iov,
                           uint8_t *gro, size_t gro_cap, uint8_t *ctrl, size_t ctrl_stride,
                           size_t max_len)
{
    int since_drain = 256;
    int wrote = 0;

    for (;;) {
        if (sp->rd >= sp->n) {
            if (wrote) {
                pthread_cond_signal(&q->data_cv);
            }
            sp->rd = 0;
            sp->n = 0;
            return 0;
        }
        if (q->stop) {
            return -1;
        }
        if (q->ring->size + q->slot > q->ring->capacity || since_drain >= 256) {
            int dr;
            uint32_t extra = 0;

            since_drain = 0;
            if (wrote) {
                pthread_cond_signal(&q->data_cv);
                wrote = 0;
            }
            pthread_mutex_unlock(&q->mu);
            /* 读指针超过剩余数据时再整理。整理发生在锁外，重编码线程可以继续取走环里的包。 */
            if (sp->rd >= 256u * 1024u && sp->rd > spill_live(sp)) {
                spill_compact(sp);
            }
            dr = relay_drain_socket(q, sp, msgs, iov, gro, gro_cap, ctrl, ctrl_stride, max_len,
                                    &extra);
            pthread_mutex_lock(&q->mu);
            if (extra > q->rx_ovfl) {
                q->rx_ovfl = extra;
            }
            if (dr < 0) {
                q->failed = 1;
                q->ready = 1;
                pthread_cond_signal(&q->data_cv);
                return -1;
            }
            if (q->stop) {
                return -1;
            }
            if (q->ring->size + q->slot > q->ring->capacity) {
                pthread_cond_wait(&q->space_cv, &q->mu);
            }
            continue;
        }
        if (Buffer_Write(q->ring, sp->buf + sp->rd, q->slot) != CB_OK) {
            q->failed = 1;
            q->ready = 1;
            pthread_cond_signal(&q->data_cv);
            return -1;
        }
        q->last_rx_ns = get_u64_raw(sp->buf + sp->rd + 8);
        queue_note_rx(q, get_u32(sp->buf + sp->rd), q->last_rx_ns,
                      sp->buf[sp->rd + RELAY_SLOT_HDR + 5] == BATS_LINE_DATA);
        q->enqueued++;
        sp->rd += q->slot;
        since_drain++;
        wrote = 1;
    }
}

static void *relay_recv_main(void *arg)
{
    RxQueue *q = arg;
    struct mmsghdr *msgs = NULL;
    struct iovec *iov = NULL;
    uint8_t *gro = NULL;
    uint8_t *scratch = NULL;
    uint8_t *ctrl = NULL;
    size_t max_len = (size_t)BATS_LINE_HDR + (size_t)q->pkt_T;
    /* 内核一次最多合并约 64KB。按 64 个包留空，避免 MSG_TRUNC 把一整串丢掉。 */
    size_t gro_cap = 64u * max_len;
    size_t ctrl_stride = 256;
    Spill spill;
    int i;

    memset(&spill, 0, sizeof(spill));
    msgs = calloc(RELAY_RX_BATCH, sizeof(*msgs));
    iov = calloc(RELAY_RX_BATCH, sizeof(*iov));
    gro = malloc(RELAY_RX_BATCH * gro_cap);
    scratch = malloc(q->slot);
    ctrl = malloc(RELAY_RX_BATCH * ctrl_stride);
    if (msgs == NULL || iov == NULL || gro == NULL || scratch == NULL || ctrl == NULL) {
        free(msgs);
        free(iov);
        free(gro);
        free(scratch);
        free(ctrl);
        relay_recv_fail(q);
        return NULL;
    }
    if (q->core >= 0) {
        pin_core(q->core);
        pthread_setname_np(pthread_self(), "rly-recv");
    } else {
        pthread_setname_np(pthread_self(), "dst-recv");
    }
    (void)setpriority(PRIO_PROCESS, (id_t)syscall(SYS_gettid), -10);
    pthread_mutex_lock(&q->mu);
    q->ready = 1;
    pthread_cond_signal(&q->data_cv);
    pthread_mutex_unlock(&q->mu);
    for (;;) {
        struct pollfd pfd;
        int pr;
        int stop;

        pthread_mutex_lock(&q->mu);
        stop = q->stop;
        pthread_mutex_unlock(&q->mu);
        if (stop) {
            break;
        }
        pfd.fd = q->fd;
        pfd.events = POLLIN;
        pr = poll(&pfd, 1, 50);
        if (pr < 0) {
            if (errno == EINTR) {
                continue;
            }
            perror("bats-line: poll");
            relay_recv_fail(q);
            break;
        }
        if (pr == 0) {
            continue;
        }
        for (;;) {
            int nmsg;
            int nvalid = 0;
            int spilled = 0;
            uint64_t arrival;

            relay_prep_msgs(msgs, iov, gro, gro_cap, ctrl, ctrl_stride);
            nmsg = recvmmsg(q->fd, msgs, RELAY_RX_BATCH, MSG_DONTWAIT, NULL);
            if (nmsg < 0) {
                if (errno == EINTR) {
                    continue;
                }
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    break;
                }
                perror("bats-line: recvmmsg");
                relay_recv_fail(q);
                goto done;
            }
            if (nmsg == 0) {
                break;
            }
            arrival = mono_ns();
            pthread_mutex_lock(&q->mu);
            for (i = 0; i < nmsg; i++) {
                unsigned total = msgs[i].msg_len;
                unsigned seg = relay_resolve_seg(&msgs[i].msg_hdr, total, max_len);
                unsigned off = 0;
                uint8_t *base = gro + (size_t)i * gro_cap;

                relay_note_ovfl(q, &msgs[i].msg_hdr);
                if (seg == 0) {
                    continue;
                }
                while (off < total) {
                    unsigned n = seg;

                    if (total - off < n) {
                        n = total - off;
                    }
                    if (n == 0) {
                        break;
                    }
                    if (!relay_pkt_ok(base + off, n, max_len)) {
                        off += n;
                        continue;
                    }
                    /* 环满时不能停在这里等。先把已经读出的包和套接字里剩下的包放进 spill，
                       再等空位，否则内核队列会在等待期间满掉。 */
                    if (spilled || q->ring->size + q->slot > q->ring->capacity) {
                        int pr = spill_push(&spill, q->slot, n, arrival, base + off);

                        if (pr == 1) {
                            pthread_mutex_unlock(&q->mu);
                            spill_compact(&spill);
                            pthread_mutex_lock(&q->mu);
                            pr = spill_push(&spill, q->slot, n, arrival, base + off);
                        }
                        if (pr != 0) {
                            q->failed = 1;
                            q->ready = 1;
                            pthread_cond_signal(&q->data_cv);
                            pthread_mutex_unlock(&q->mu);
                            goto done;
                        }
                        spilled = 1;
                    } else {
                        put_u32(scratch, n);
                        put_u64_raw(scratch + 8, arrival);
                        memcpy(scratch + RELAY_SLOT_HDR, base + off, n);
                        if (Buffer_Write(q->ring, scratch, q->slot) != CB_OK) {
                            q->failed = 1;
                            q->ready = 1;
                            pthread_cond_signal(&q->data_cv);
                            pthread_mutex_unlock(&q->mu);
                            goto done;
                        }
                        q->last_rx_ns = arrival;
                        queue_note_rx(q, n, arrival, base[off + 5] == BATS_LINE_DATA);
                        q->enqueued++;
                        nvalid++;
                    }
                    off += n;
                }
            }
            if (nvalid > 0) {
                pthread_cond_signal(&q->data_cv);
            }
            if (spilled &&
                spill_into_ring(q, &spill, msgs, iov, gro, gro_cap, ctrl, ctrl_stride, max_len) !=
                    0) {
                pthread_mutex_unlock(&q->mu);
                goto done;
            }
            pthread_mutex_unlock(&q->mu);
        }
    }
done:
    spill_free(&spill);
    free(msgs);
    free(iov);
    free(gro);
    free(scratch);
    free(ctrl);
    return NULL;
}

typedef struct {
    uint8_t *data;
    uint32_t len;
} HeldPkt;

static int held_push(HeldPkt **arr, int *n, int *cap, const uint8_t *pkt, uint32_t len)
{
    HeldPkt *nv;
    uint8_t *copy;
    int ncap;

    if (len == 0 || *n >= 8192) {
        return -1;
    }
    if (*n == *cap) {
        ncap = *cap == 0 ? 64 : *cap * 2;
        nv = realloc(*arr, (size_t)ncap * sizeof(HeldPkt));
        if (nv == NULL) {
            return -1;
        }
        *arr = nv;
        *cap = ncap;
    }
    copy = malloc(len);
    if (copy == NULL) {
        return -1;
    }
    memcpy(copy, pkt, len);
    (*arr)[*n].data = copy;
    (*arr)[*n].len = len;
    (*n)++;
    return 0;
}

static void held_drop(HeldPkt *arr, int *n, int i)
{
    free(arr[i].data);
    if (i + 1 < *n) {
        memmove(&arr[i], &arr[i + 1], (size_t)(*n - i - 1) * sizeof(HeldPkt));
    }
    (*n)--;
}

static void held_free(HeldPkt *arr, int n)
{
    int i;

    for (i = 0; i < n; i++) {
        free(arr[i].data);
    }
    free(arr);
}

typedef struct {
    int used;
    uint16_t flow;
    uint32_t gen;
    uint32_t pkts;
    uint32_t hdr_batches;
    uint64_t last_ns;
    int asked;
} RelayNackSlot;

#define RELAY_NACK_WIN 128
static RelayNackSlot *relay_nack_win;

static void relay_nack_note(uint16_t flow, uint32_t gen, uint32_t hdr_batches)
{
    RelayNackSlot *s;

    if (relay_nack_win == NULL) {
        return;
    }
    s = &relay_nack_win[gen % RELAY_NACK_WIN];
    if (!s->used || s->flow != flow || s->gen != gen) {
        memset(s, 0, sizeof(*s));
        s->used = 1;
        s->flow = flow;
        s->gen = gen;
    }
    s->pkts++;
    s->hdr_batches = hdr_batches;
    s->last_ns = mono_ns();
}

typedef struct {
    int fd;
    int send_fd;
    struct sockaddr_in prev;
    volatile int stop;
    uint64_t fwd;
} NackFwd;

static int nack_send_copies(int fd, const struct sockaddr_in *to, uint16_t flow, uint32_t gen,
                            uint32_t want, int copies)
{
    uint8_t buf[BATS_LINE_HDR];
    int c;
    int ok = 0;

    if (copies < 1) {
        copies = 1;
    }
    memset(buf, 0, sizeof(buf));
    put_u32(buf + 0, BATS_LINE_MAGIC);
    buf[4] = BATS_LINE_VERSION;
    buf[5] = BATS_LINE_NACK;
    put_u16(buf + 6, flow);
    put_u32(buf + 8, gen);
    put_u32(buf + 12, want);
    for (c = 0; c < copies; c++) {
        if (sendto(fd, buf, sizeof(buf), MSG_DONTWAIT, (struct sockaddr *)to, sizeof(*to)) ==
            (ssize_t)sizeof(buf)) {
            ok = 1;
        }
    }
    return ok ? 0 : -1;
}

/* 下一代已经出现、这一代也安静了，包数仍明显少于基线，就立刻向源要 2 个 batch。 */
static void relay_nack_origin(RxMeta *rx, NackFwd *fwd, uint64_t *origin)
{
    int i;
    uint64_t now;

    /* 只有直接连着源的那一跳发。下一跳看到的是重编码后的 8 个包，尾部还在上一跳的交错里。 */
    if (relay_nack_win == NULL || fwd == NULL || fwd->send_fd < 0 ||
        fwd->prev.sin_port != htons(19010)) {
        return;
    }
    now = mono_ns();
    for (i = 0; i < RELAY_NACK_WIN; i++) {
        RelayNackSlot *s = &relay_nack_win[i];
        uint32_t base;
        uint32_t need;
        int fi;
        int newer = 0;

        if (!s->used || s->asked) {
            continue;
        }
        for (fi = 0; fi < rx->n_flows; fi++) {
            FlowRx *f = &rx->flow[fi];

            if (f->used && f->flow_id == s->flow && f->have_high && s->gen < f->high_gen) {
                newer = 1;
                break;
            }
        }
        if (!newer || since_ns(now, s->last_ns) < 8000000ull) {
            continue;
        }
        base = s->hdr_batches > NACK_SPARE ? s->hdr_batches - NACK_SPARE : s->hdr_batches;
        need = base * (uint32_t)BATS_M;
        s->asked = 1;
        if (base == 0 || s->pkts + 12 >= need) {
            continue;
        }
        if (nack_send_copies(fwd->send_fd, &fwd->prev, s->flow, s->gen, NACK_ASK, NACK_COPIES) ==
            0) {
            (*origin)++;
        }
    }
}

static void *nack_fwd_main(void *arg)
{
    NackFwd *fwd = arg;

    pthread_setname_np(pthread_self(), "rly-nack");
    while (!fwd->stop) {
        struct pollfd pfd;
        uint8_t buf[2048];
        ssize_t n;
        int pr;

        pfd.fd = fwd->fd;
        pfd.events = POLLIN;
        pr = poll(&pfd, 1, 20);
        if (pr < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (pr == 0 || (pfd.revents & POLLIN) == 0) {
            continue;
        }
        n = recv(fwd->fd, buf, sizeof(buf), MSG_DONTWAIT);
        if (n < (ssize_t)BATS_LINE_HDR) {
            continue;
        }
        if (get_u32(buf) != BATS_LINE_MAGIC || buf[4] != BATS_LINE_VERSION ||
            buf[5] != BATS_LINE_NACK) {
            continue;
        }
        if (nack_send_copies(fwd->send_fd, &fwd->prev, (uint16_t)get_u16(buf + 6), get_u32(buf + 8),
                             get_u32(buf + 12), 1) == 0) {
            fwd->fwd++;
        }
    }
    return NULL;
}

static int open_bound(const struct sockaddr_in *addr)
{
    int fd;
    int one = 1;

    fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("bats-line: socket");
        exit(1);
    }
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    enlarge_buffers(fd);
    if (bind(fd, (struct sockaddr *)addr, sizeof(*addr)) != 0) {
        perror("bats-line: bind nack");
        exit(1);
    }
    return fd;
}

static int run_relay(int fd, Tx *tx, uint64_t recode_seed, int reorder_ms, int idle_sec,
                     int pkt_T, int expect_flows)
{
    tx->stripe = NULL;
    RelaySlot *slots = NULL;
    FlushSet flush;
    RxMeta rx;
    RxQueue q;
    RxQueue sq;
    RelaySend send_arg;
    pthread_t recv_th;
    pthread_t send_th;
    int send_started = 0;
    pthread_condattr_t attr;
    uint8_t *slotbuf = NULL;
    uint64_t partial = 0;
    uint64_t full = 0;
    uint64_t empty = 0;
    uint64_t recoded = 0;
    uint64_t data_out = 0;
    uint64_t busy_ns = 0;
    uint64_t rx_t0 = 0;
    int hist[BATS_M + 1];
    int rc = 1;
    int started = 0;
    int failed = 0;
    uint32_t socket_drops = 0;
    uint64_t rx_bytes = 0;
    size_t block = 256u * 1024u;
    size_t blocks;
    HeldPkt *held = NULL;
    int nheld = 0;
    int capheld = 0;
    NackFwd nfwd;
    pthread_t nfwd_th;
    int nfwd_started = 0;
    uint64_t nack_origin = 0;

    if (pkt_T < 1 || pkt_T > BATS_LINE_MAX_T) {
        die("relay 的 T 不合法");
    }
    memset(&flush, 0, sizeof(flush));
    memset(&rx, 0, sizeof(rx));
    rx.reorder_ms = reorder_ms;
    rx.recode_seed = recode_seed ? recode_seed : 1;
    tx->stripe = calloc(1, sizeof(*tx->stripe));
    if (tx->stripe == NULL) {
        die("relay 交错发送的缓冲区不足");
    }
    tx->stripe->pkt = malloc(RELAY_STRIPE_BATCHES * (size_t)BATS_M *
                             ((size_t)BATS_LINE_HDR + BATS_LINE_MAX_T));
    if (tx->stripe->pkt == NULL) {
        die("relay 交错发送的缓冲区不足");
    }
    rx.expect_flows = expect_flows > 0 ? expect_flows : 1;
    memset(hist, 0, sizeof(hist));
    memset(&q, 0, sizeof(q));
    memset(&sq, 0, sizeof(sq));
    slots = calloc(RELAY_SLOTS, sizeof(*slots));
    if (slots == NULL) {
        die("relay 槽内存不足");
    }
    q.fd = fd;
    q.pkt_T = pkt_T;
    q.core = 0;
    q.slot = RELAY_SLOT_HDR + (size_t)BATS_LINE_HDR + (size_t)pkt_T;
    q.last_rx_ns = mono_ns();
    blocks = mp_ring_bytes / block;
    if (blocks < 1 || q.slot > block) {
        die("relay 队列参数不合法");
    }
    if (Buffer_Init(&q.ring, blocks, block, CB_OVERFLOW_REJECT) != CB_OK) {
        die("relay 队列内存不足");
    }
    pthread_mutex_init(&q.mu, NULL);
    pthread_condattr_init(&attr);
    pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    pthread_cond_init(&q.data_cv, &attr);
    pthread_cond_init(&q.space_cv, &attr);
    pthread_condattr_destroy(&attr);
    slotbuf = calloc(1, q.slot);
    if (slotbuf == NULL) {
        die("relay 队列内存不足");
    }
    {
        int on = 1;

        (void)setsockopt(fd, SOL_SOCKET, SO_RXQ_OVFL, &on, sizeof(on));
    }
    if (pthread_create(&recv_th, NULL, relay_recv_main, &q) != 0) {
        die("无法创建收包线程");
    }
    started = 1;
    pthread_mutex_lock(&q.mu);
    while (!q.ready && !q.failed) {
        pthread_cond_wait(&q.data_cv, &q.mu);
    }
    failed = q.failed;
    pthread_mutex_unlock(&q.mu);
    if (failed) {
        fprintf(stderr, "bats-line: 收包线程失败\n");
        goto out;
    }
    {
        int rcvbuf = 0;
        socklen_t sl = sizeof(rcvbuf);

        if (getsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf, &sl) != 0) {
            rcvbuf = -1;
        }
        fprintf(stderr, "bats-line: listening\n");
        fprintf(stderr, "bats-line: relay queue_mb=%u slot=%zu rcvbuf=%d cores=recv0,calc1,send2 slots=%d flows_cap=%d paths=%d path_id=%d\n",
                (unsigned)(mp_ring_bytes / (1024u * 1024u)), q.slot, rcvbuf, RELAY_SLOTS,
                BATS_MAX_FLOWS, mp_n_paths, mp_path_id);
    }
    if (line_nack) {
        if (!line_have_prev || !line_have_nack_listen) {
            die("relay 的 --nack 需要 --prev 和 --nack-listen");
        }
        memset(&nfwd, 0, sizeof(nfwd));
        nfwd.fd = open_bound(&line_nack_listen);
        /* 用数据监听套接字回送，源地址才落在面向上一跳的那块网卡上。 */
        nfwd.send_fd = fd;
        nfwd.prev = line_prev;
        if (pthread_create(&nfwd_th, NULL, nack_fwd_main, &nfwd) != 0) {
            die("无法转发 NACK");
        }
        nfwd_started = 1;
        relay_nack_win = calloc(RELAY_NACK_WIN, sizeof(*relay_nack_win));
        if (relay_nack_win == NULL) {
            die("中继 NACK 记录内存不足");
        }
        fprintf(stderr, "bats-line: nack listen ready\n");
    }
    sq.core = -1;
    sq.slot = q.slot;
    sq.pkt_T = pkt_T;
    blocks = mp_ring_bytes / block;
    if (Buffer_Init(&sq.ring, blocks, block, CB_OVERFLOW_REJECT) != CB_OK) {
        die("relay 发送队列内存不足");
    }
    pthread_mutex_init(&sq.mu, NULL);
    pthread_condattr_init(&attr);
    pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    pthread_cond_init(&sq.data_cv, &attr);
    pthread_cond_init(&sq.space_cv, &attr);
    pthread_condattr_destroy(&attr);
    send_arg.tx = tx;
    send_arg.q = &sq;
    tx->outq = &sq;
    if (pthread_create(&send_th, NULL, relay_send_main, &send_arg) != 0) {
        die("无法创建发送线程");
    }
    send_started = 1;
    pin_core(1);
    pthread_setname_np(pthread_self(), "rly-calc");
    rx.last_ns = q.last_rx_ns;
    for (;;) {
        uint32_t len = 0;
        uint64_t arrival = 0;
        int popped;
        uint64_t now;
        uint64_t last_rx;
        uint64_t elapsed_ms;
        int wait;
        uint64_t enqueued;
        uint32_t ovfl;

        if (nfwd_started) {
            relay_nack_origin(&rx, &nfwd, &nack_origin);
        }
        popped = queue_pop(&q, slotbuf, &len, &arrival);
        if (popped < 0) {
            fprintf(stderr, "bats-line: 队列读取失败\n");
            goto out;
        }
        if (popped > 0) {
            const uint8_t *pkt = slotbuf + RELAY_SLOT_HDR;

            if (rx_t0 == 0) {
                rx_t0 = arrival != 0 ? arrival : mono_ns();
            }
            if (len < BATS_LINE_HDR || get_u32(pkt) != BATS_LINE_MAGIC ||
                pkt[4] != BATS_LINE_VERSION) {
                continue;
            }
            if (pkt[5] == BATS_LINE_END) {
                FlowRx *f = flow_get(&rx, (uint16_t)get_u16(pkt + 6), 1);

                if (f == NULL) {
                    fprintf(stderr, "bats-line: 流数量超过 %d\n", BATS_MAX_FLOWS);
                    goto out;
                }
                flow_note_meta(f, pkt);
                if (pkt[37] >= 1u && pkt[37] <= 2u) {
                    f->path_id = pkt[36] & 1u;
                    f->n_paths = pkt[37];
                    f->split_mode = pkt[38];
                }
                f->end_seen = 1;
                f->end_pkt = 1;
                continue;
            }
            if (pkt[5] != BATS_LINE_DATA) {
                continue;
            }
            (void)arrival;
            {
                int prc = relay_on_data(slots, &rx, tx, &flush, &partial, &full, &recoded,
                                        &data_out, hist, &busy_ns, pkt, len);

                if (prc == -3) {
                    while (held_push(&held, &nheld, &capheld, pkt, len) != 0) {
                        int hi = 0;
                        int placed = 0;

                        while (hi < nheld) {
                            int hrc = relay_on_data(slots, &rx, tx, &flush, &partial, &full,
                                                    &recoded, &data_out, hist, &busy_ns,
                                                    held[hi].data, held[hi].len);

                            if (hrc == -3) {
                                hi++;
                                continue;
                            }
                            if (hrc != 0 ||
                                flush_ready(slots, &rx, tx, &flush, &partial, &full,
                                            &recoded, &data_out, hist, &busy_ns, 0) != 0) {
                                fprintf(stderr, "bats-line: bats_recode 失败\n");
                                goto out;
                            }
                            held_drop(held, &nheld, hi);
                            placed = 1;
                        }
                        if (!placed) {
                            queue_wait_ms(&q, 1);
                        }
                    }
                    continue;
                }
                if (prc != 0 ||
                    flush_ready(slots, &rx, tx, &flush, &partial, &full, &recoded,
                                &data_out, hist, &busy_ns, 0) != 0) {
                    fprintf(stderr, "bats-line: bats_recode 失败\n");
                    goto out;
                }
            }
            continue;
        }
        pthread_mutex_lock(&q.mu);
        failed = q.failed;
        enqueued = q.enqueued;
        ovfl = q.rx_ovfl;
        pthread_mutex_unlock(&q.mu);
        if (failed) {
            fprintf(stderr, "bats-line: 收包线程失败\n");
            goto out;
        }
        if (nheld > 0) {
            int hi = 0;

            while (hi < nheld) {
                int hrc = relay_on_data(slots, &rx, tx, &flush, &partial, &full, &recoded,
                                        &data_out, hist, &busy_ns, held[hi].data, held[hi].len);

                if (hrc == -3) {
                    hi++;
                    continue;
                }
                if (hrc != 0 ||
                    flush_ready(slots, &rx, tx, &flush, &partial, &full, &recoded,
                                &data_out, hist, &busy_ns, 0) != 0) {
                    fprintf(stderr, "bats-line: bats_recode 失败\n");
                    goto out;
                }
                held_drop(held, &nheld, hi);
            }
            if (nheld == 0) {
                continue;
            }
        }
        now = mono_ns();
        last_rx = queue_last_rx(&q);
        rx.last_ns = last_rx;
        elapsed_ms = since_ns(now, last_rx) / 1000000ull;
        /* 每条流的 batch 都已收齐时不必再等 END。END 在队尾，套接字溢出时会先被丢掉。 */
        {
            int fi;

            for (fi = 0; fi < rx.n_flows; fi++) {
                flow_note_complete(&rx.flow[fi]);
            }
        }
        if (flush_ready(slots, &rx, tx, &flush, &partial, &full, &recoded, &data_out, hist,
                        &busy_ns, 0) != 0) {
            fprintf(stderr, "bats-line: bats_recode 失败\n");
            goto out;
        }
        if (nheld > 0 && !relay_has_partial(slots)) {
            continue;
        }
        if (nheld == 0 && flows_all_ended(&rx) && !relay_has_partial(slots)) {
            int fi;
            int missing = 0;

            for (fi = 0; fi < rx.n_flows; fi++) {
                FlowRx *f = &rx.flow[fi];
                uint64_t expect;

                if (!f->used || !f->have_meta) {
                    continue;
                }
                expect = relay_expected_batches(f);
                if (expect > 0 && f->batch_n < expect) {
                    missing = 1;
                    break;
                }
            }
            if (!missing) {
                break;
            }
        }
        /* 收到所有流的 END 后，安静满 end_flush_ms 即强制冲刷残缺 batch 并转发 END，
           避免 5 跳中继在末尾代丢包时串行等待 5 * idle-sec。 */
        if (mp_end_flush_ms > 0 && nheld == 0 && flows_all_end_pkt(&rx)) {
            uint64_t flush_ms = (uint64_t)mp_end_flush_ms;

            if (rx.reorder_ms > 0 && flush_ms < (uint64_t)rx.reorder_ms * 2ull) {
                flush_ms = (uint64_t)rx.reorder_ms * 2ull;
            }
            if (elapsed_ms >= flush_ms) {
                if (flush_ready(slots, &rx, tx, &flush, &partial, &full, &recoded, &data_out,
                                hist, &busy_ns, 1) != 0) {
                    fprintf(stderr, "bats-line: bats_recode 失败\n");
                    goto out;
                }
                break;
            }
        }
        /* 补发空号不会每代都用满。END 到了、槽里也没有半成品，就不要再等满头里的 batch 数。 */
        if (line_nack && nheld == 0 && flows_all_end_pkt(&rx) && !relay_has_partial(slots)) {
            break;
        }
        if (idle_sec > 0 &&
            elapsed_ms >= idle_deadline_ms(idle_sec, flows_all_ended(&rx))) {
            int hi;

            if (!flows_all_ended(&rx)) {
                fprintf(stderr,
                        "bats-line: idle timeout before END packets=%" PRIu64
                        " enqueued=%" PRIu64 " socket_drops=%u\n",
                        rx.data_pkts, enqueued, ovfl);
                goto out;
            }
            if (flush_ready(slots, &rx, tx, &flush, &partial, &full, &recoded, &data_out,
                            hist, &busy_ns, 1) != 0) {
                fprintf(stderr, "bats-line: bats_recode 失败\n");
                goto out;
            }
            hi = 0;
            while (hi < nheld) {
                int hrc = relay_on_data(slots, &rx, tx, &flush, &partial, &full, &recoded,
                                        &data_out, hist, &busy_ns, held[hi].data, held[hi].len);

                if (hrc == -3) {
                    hi++;
                    continue;
                }
                if (hrc != 0) {
                    fprintf(stderr, "bats-line: bats_recode 失败\n");
                    goto out;
                }
                held_drop(held, &nheld, hi);
            }
            if (flush_ready(slots, &rx, tx, &flush, &partial, &full, &recoded, &data_out,
                            hist, &busy_ns, 1) != 0) {
                fprintf(stderr, "bats-line: bats_recode 失败\n");
                goto out;
            }
            if (nheld != 0) {
                fprintf(stderr, "bats-line: 中继槽已满\n");
                goto out;
            }
            break;
        }
        wait = relay_wait_ms(&rx, idle_sec);
        {
            int reorder_wait = relay_reorder_wait_ms(slots, &rx);

            if (reorder_wait > 0 && (wait < 0 || reorder_wait < wait)) {
                wait = reorder_wait;
            }
        }
        if (wait < 0) {
            fprintf(stderr,
                    "bats-line: idle timeout before END packets=%" PRIu64
                    " enqueued=%" PRIu64 " socket_drops=%u\n",
                    rx.data_pkts, enqueued, ovfl);
            goto out;
        }
        {
            int stripe_wait = tx_stripe_wait_ms(tx);

            if (stripe_wait == 0) {
                if (tx_stripe_flush(tx) != 0) {
                    fprintf(stderr, "bats-line: bats_recode 失败\n");
                    goto out;
                }
                continue;
            }
            if (stripe_wait > 0 && stripe_wait < wait) {
                wait = stripe_wait;
            }
        }
        queue_wait_ms(&q, wait);
    }
    {
        int fi;
        uint64_t expected = 0;
        uint64_t seen = 0;

        if (tx_stripe_flush(tx) != 0) {
            fprintf(stderr, "bats-line: bats_recode 失败\n");
            goto out;
        }

        for (fi = 0; fi < rx.n_flows; fi++) {
            if (!rx.flow[fi].have_meta) {
                continue;
            }
            expected += relay_expected_batches(&rx.flow[fi]);
            seen += rx.flow[fi].batch_n;
        }
        if (expected > seen) {
            empty = expected - seen;
            if (empty > 0x7fffffffull) {
                hist[0] += 0x7fffffff;
            } else {
                hist[0] += (int)empty;
            }
        }
        for (fi = 0; fi < rx.n_flows; fi++) {
            FlowRx *f = &rx.flow[fi];

            if (!f->used || !f->have_meta) {
                continue;
            }
            if (send_end_to(tx, &tx->next, f->path_id, f->n_paths, f->split_mode, f->flow_id,
                            f->file_size, f->k_pkts, f->n_batches, f->n_gens) != 0) {
                goto out;
            }
        }
    }
    pthread_mutex_lock(&q.mu);
    socket_drops = q.rx_ovfl;
    rx_bytes = q.rx_bytes;
    pthread_mutex_unlock(&q.mu);
    if (send_started) {
        pthread_mutex_lock(&sq.mu);
        sq.stop = 1;
        pthread_cond_broadcast(&sq.data_cv);
        pthread_cond_broadcast(&sq.space_cv);
        pthread_mutex_unlock(&sq.mu);
        pthread_join(send_th, NULL);
        send_started = 0;
        tx->outq = NULL;
    }
    {
        uint64_t wall_ns = rx_t0 == 0 ? busy_ns : mono_ns() - rx_t0;

        fprintf(stderr,
                "bats-line: role=relay api=bats_recode flows=%d batches_recoded=%" PRIu64
                " partial_batches=%" PRIu64 " empty_batches=%" PRIu64
                " full_batches=%" PRIu64 " packets_in=%" PRIu64
                " packets_out=%" PRIu64 " loss_drops=%" PRIu64
                " wire_bytes=%" PRIu64 " rx_bytes=%" PRIu64 " elapsed_ms=%" PRIu64
                " forward_ms=%" PRIu64 " achieved_mbps=%" PRIu64
                " rx_mbps=%" PRIu64 " busy_mbps=%" PRIu64
                " recv_hist=%d,%d,%d,%d,%d,%d,%d,%d,%d socket_drops=%u"
                " pace_intent_us=%" PRIu64 " pace_actual_us=%" PRIu64
                " pace_sleeps=%" PRIu64 " pace_skips=%" PRIu64 "\n",
                rx.n_flows, recoded, partial, empty, full, rx.data_pkts, data_out, tx->dropped,
                tx->wire_bytes, rx_bytes, (uint64_t)(wall_ns / 1000000ull),
                (uint64_t)(busy_ns / 1000000ull),
                mbps_of(tx->wire_bytes, wall_ns), mbps_of(rx_bytes, wall_ns),
                mbps_of(tx->wire_bytes, busy_ns), hist[0],
                hist[1], hist[2], hist[3], hist[4], hist[5], hist[6], hist[7], hist[8],
                socket_drops, (uint64_t)(tx->pace_intent_ns / 1000u),
                (uint64_t)(tx->pace_actual_ns / 1000u),                 tx->pace_sleeps, tx->pace_skips);
        if (nfwd_started) {
            fprintf(stderr, "bats-line: role=relay nack_fwd=%" PRIu64 " nack_origin=%" PRIu64 "\n",
                    nfwd.fwd, nack_origin);
        }
    }
    rc = 0;
out:
    free(relay_nack_win);
    relay_nack_win = NULL;
    if (nfwd_started) {
        nfwd.stop = 1;
        pthread_join(nfwd_th, NULL);
        close(nfwd.fd);
        nfwd_started = 0;
    }
    if (tx->stripe != NULL) {
        free(tx->stripe->pkt);
        free(tx->stripe);
        tx->stripe = NULL;
    }
    tx->outq = NULL;
    if (send_started) {
        pthread_mutex_lock(&sq.mu);
        sq.stop = 1;
        pthread_cond_broadcast(&sq.data_cv);
        pthread_cond_broadcast(&sq.space_cv);
        pthread_mutex_unlock(&sq.mu);
        pthread_join(send_th, NULL);
        send_started = 0;
    }
    if (started) {
        pthread_mutex_lock(&q.mu);
        q.stop = 1;
        pthread_cond_broadcast(&q.data_cv);
        pthread_cond_broadcast(&q.space_cv);
        pthread_mutex_unlock(&q.mu);
        pthread_join(recv_th, NULL);
    }
    {
        int i;

        if (slots != NULL) {
            for (i = 0; i < RELAY_SLOTS; i++) {
                slot_clear(&slots[i]);
            }
        }
    }
    free(slots);
    free(slotbuf);
    if (q.ring != NULL) {
        Buffer_Destroy(&q.ring);
    }
    if (sq.ring != NULL) {
        Buffer_Destroy(&sq.ring);
        pthread_cond_destroy(&sq.data_cv);
        pthread_cond_destroy(&sq.space_cv);
        pthread_mutex_destroy(&sq.mu);
    }
    if (started || q.ring != NULL) {
        pthread_cond_destroy(&q.data_cv);
        pthread_cond_destroy(&q.space_cv);
        pthread_mutex_destroy(&q.mu);
    }
    free_flushed(&flush);
    held_free(held, nheld);
    return rc;
}

static void gen_clear(GenBuf *g)
{
    free(g->batch_id);
    free(g->index);
    free(g->place);
    free(g->coeff);
    free(g->pay);
    memset(g, 0, sizeof(*g));
}

static void dest_unlink(DestPool *pool, GenBuf *target)
{
    GenBuf **pp;

    for (pp = &pool->gens; *pp != NULL; pp = &(*pp)->next) {
        if (*pp == target) {
            *pp = target->next;
            target->next = NULL;
            return;
        }
    }
}

static GenBuf *gen_find(DestPool *pool, uint16_t flow_id, uint32_t gen, int create)
{
    GenBuf *g;

    for (g = pool->gens; g != NULL; g = g->next) {
        if (g->used && g->flow_id == flow_id && g->gen_id == gen) {
            return g;
        }
    }
    if (!create) {
        return NULL;
    }
    g = calloc(1, sizeof(*g));
    if (g == NULL) {
        return NULL;
    }
    g->used = 1;
    g->phase = GEN_FILLING;
    g->flow_id = flow_id;
    g->gen_id = gen;
    g->flow_i = -1;
    g->next = pool->gens;
    pool->gens = g;
    return g;
}

/* 0 已在 g->n 留下空位，1 是重复包，-1 内存不足。载荷由调用者在放开锁之后写入。
   槽位是 batch * BATS_M + index，第一次按 batch 数一次分好，之后查重只看这一格。 */
static int gen_reserve(GenBuf *g, uint32_t n_batches, uint32_t batch, unsigned index, int T,
                       const uint8_t *coeff, size_t *slot)
{
    size_t nslots;
    size_t pos;
    size_t i;

    if (n_batches == 0 || n_batches > 65535u / (unsigned)BATS_M || index >= BATS_M ||
        batch >= n_batches) {
        return -1;
    }
    nslots = (size_t)n_batches * (size_t)BATS_M;
    pos = (size_t)batch * (size_t)BATS_M + index;
    if (g->cap == 0) {
        g->batch_id = malloc(nslots * sizeof(uint32_t));
        g->index = malloc(nslots * sizeof(uint16_t));
        g->place = malloc(nslots * sizeof(uint16_t));
        g->coeff = malloc(nslots * BATS_M);
        g->pay = malloc(nslots * (size_t)T == 0 ? 1 : nslots * (size_t)T);
        if (g->batch_id == NULL || g->index == NULL || g->place == NULL || g->coeff == NULL ||
            g->pay == NULL) {
            return -1;
        }
        for (i = 0; i < nslots; i++) {
            g->place[i] = 0xffffu;
        }
        g->cap = nslots;
    }
    if (pos >= g->cap || g->place == NULL) {
        return -1;
    }
    if (g->place[pos] != 0xffffu) {
        return 1;
    }
    if (g->n >= g->cap) {
        return -1;
    }
    g->place[pos] = (uint16_t)g->n;
    g->batch_id[g->n] = batch;
    g->index[g->n] = (uint16_t)index;
    memcpy(g->coeff + g->n * BATS_M, coeff, BATS_M);
    *slot = g->n;
    return 0;
}

static int pwrite_all(int fd, const uint8_t *buf, size_t n, off_t off)
{
    while (n > 0) {
        ssize_t w = pwrite(fd, buf, n, off);

        if (w < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (w == 0) {
            return -1;
        }
        buf += w;
        n -= (size_t)w;
        off += w;
    }
    return 0;
}

static void tally_gen_ranks(const GenBuf *g, uint32_t n_batches, int hist[BATS_M + 1])
{
    uint32_t b;

    if (g == NULL || n_batches == 0) {
        return;
    }
    for (b = 0; b < n_batches; b++) {
        size_t i;
        int n = 0;
        int filled = 0;
        int rank;
        uint8_t *A;

        for (i = 0; i < g->n; i++) {
            if (g->batch_id[i] == b) {
                n++;
            }
        }
        if (n == 0) {
            hist[0]++;
            continue;
        }
        A = malloc((size_t)n * BATS_M);
        if (A == NULL) {
            die("内存不足");
        }
        for (i = 0; i < g->n; i++) {
            if (g->batch_id[i] != b) {
                continue;
            }
            memcpy(A + (size_t)filled * BATS_M, g->coeff + i * BATS_M, BATS_M);
            filled++;
        }
        rank = coeff_rank_matrix(A, filled);
        free(A);
        if (rank < 0) {
            rank = 0;
        }
        if (rank > BATS_M) {
            rank = BATS_M;
        }
        hist[rank]++;
    }
}

static void dest_note_fail(uint32_t gen, int ok, int bp, int inact, size_t symbols)
{
    static int shown;

    if (shown >= 8) {
        return;
    }
    shown++;
    fprintf(stderr,
            "bats-line: role=dest api=bats_decode gen=%u ok=%d bp=%d inact=%d symbols=%zu\n",
            gen, ok, bp, inact, symbols);
}

static int decode_gen(GenBuf *g, int K, int T, uint64_t seed, int out_fd, uint32_t file_size,
                      uint64_t *dense, uint64_t *symbols, int *bp_sum, int *inact_sum,
                      int *rank_hist, uint32_t n_batches, int report_fail)
{
    BatsSymbol *syms;
    uint8_t *dst;
    size_t i;
    size_t gen_bytes;
    size_t coded_bytes;
    size_t off;
    size_t chunk;
    int coded_k;
    int bp = 0;
    int inact = 0;
    int ok;

    if (rank_hist != NULL) {
        tally_gen_ranks(g, n_batches, rank_hist);
    }
    gen_bytes = (size_t)K * (size_t)T;
    coded_k = precode_k(K);
    coded_bytes = (size_t)coded_k * (size_t)T;
    if (line_copy) {
        uint8_t *got = calloc((size_t)K, 1);

        dst = calloc(1, gen_bytes == 0 ? 1 : gen_bytes);
        if (dst == NULL || got == NULL) {
            free(got);
            free(dst);
            fprintf(stderr, "bats-line: 内存不足\n");
            return -1;
        }
        for (i = 0; i < g->n; i++) {
            unsigned pno = g->batch_id[i] * (unsigned)BATS_M + g->index[i];

            if (pno >= (unsigned)K) {
                continue;
            }
            memcpy(dst + (size_t)pno * (size_t)T, g->pay + i * (size_t)T, (size_t)T);
            if (line_add1) {
                payload_sub1(dst + (size_t)pno * (size_t)T, (size_t)T);
            }
            got[pno] = 1;
        }
        for (i = 0; i < (size_t)K; i++) {
            if (!got[i]) {
                free(got);
                free(dst);
                if (report_fail) {
                    dest_note_fail(g->gen_id, 0, 0, 0, g->n);
                }
                return -1;
            }
        }
        free(got);
        off = (size_t)g->gen_id * gen_bytes;
        chunk = gen_bytes;
        if (off >= file_size) {
            chunk = 0;
        } else if (chunk > (size_t)file_size - off) {
            chunk = (size_t)file_size - off;
        }
        if (chunk > 0 && pwrite_all(out_fd, dst, chunk, (off_t)off) != 0) {
            free(dst);
            fprintf(stderr, "bats-line: 写输出失败\n");
            return -1;
        }
        free(dst);
        return 0;
    }
    syms = calloc(g->n == 0 ? 1 : g->n, sizeof(BatsSymbol));
    dst = calloc(1, coded_bytes == 0 ? 1 : coded_bytes);
    if (syms == NULL || dst == NULL) {
        free(syms);
        free(dst);
        fprintf(stderr, "bats-line: 内存不足\n");
        return -1;
    }
    for (i = 0; i < g->n; i++) {
        syms[i].batch_id = g->batch_id[i];
        memcpy(syms[i].coeff, g->coeff + i * BATS_M, BATS_M);
        syms[i].payload = g->pay + i * (size_t)T;
        if (coeff_nnz(syms[i].coeff) > 1) {
            (*dense)++;
        }
        (*symbols)++;
    }
    ok = bats_decode(syms, (int)g->n, coded_k, T, seed, dst, &bp, &inact);
    free(syms);
    if (ok != 1 || bp + inact != coded_k || !precode_matches(dst, K, T, seed)) {
        if (report_fail) {
            dest_note_fail(g->gen_id, ok, bp, inact, g->n);
        }
        free(dst);
        return -1;
    }
    off = (size_t)g->gen_id * gen_bytes;
    chunk = gen_bytes;
    if (off >= file_size) {
        chunk = 0;
    } else if (chunk > (size_t)file_size - off) {
        chunk = (size_t)file_size - off;
    }
    if (chunk > 0 && pwrite_all(out_fd, dst, chunk, (off_t)off) != 0) {
        free(dst);
        fprintf(stderr, "bats-line: 写输出失败\n");
        return -1;
    }
    free(dst);
    *bp_sum += bp;
    *inact_sum += inact;
    return 0;
}

static void *dest_worker(void *arg)
{
    DestPool *pool = arg;

    pthread_setname_np(pthread_self(), "dst-dec");

    for (;;) {
        GenBuf *g = NULL;
        int fi;
        DestFlow *flow;
        int K;
        int T;
        int fd;
        uint32_t file_size;
        uint32_t gen_id;
        uint64_t seed;
        uint64_t dense = 0;
        uint64_t symbols = 0;
        uint32_t n_batches = 0;
        int fitting;
        int local_hist[BATS_M + 1];
        int bp = 0;
        int inact = 0;
        int rc;
        int attempt = 2;

        pthread_mutex_lock(&pool->mu);
        for (;;) {
            if (pool->stop || pool->failed) {
                pthread_mutex_unlock(&pool->mu);
                return NULL;
            }
            for (g = pool->gens; g != NULL; g = g->next) {
                if (g->used && g->phase == GEN_QUEUED) {
                    g->phase = GEN_DECODING;
                    break;
                }
            }
            if (g != NULL) {
                break;
            }
            pthread_cond_wait(&pool->cv, &pool->mu);
        }
        K = pool->K;
        T = pool->T;
        fi = g->flow_i;
        flow = (fi >= 0 && fi < pool->n_flows) ? &pool->flows[fi] : NULL;
        fd = flow != NULL ? flow->fd : -1;
        file_size = flow != NULL ? flow->file_size : 0;
        seed = pool->seed;
        gen_id = g->gen_id;
        fitting = pool->fit_psi && g->attempt == 2;
        attempt = g->attempt == 0 ? 2 : g->attempt;
        if (flow != NULL) {
            n_batches = flow->n_batches;
        }
        pthread_mutex_unlock(&pool->mu);

        if (fitting) {
            memset(local_hist, 0, sizeof(local_hist));
        }
        rc = decode_gen(g, K, T, seed, fd, file_size, &dense, &symbols, &bp, &inact,
                        fitting ? local_hist : NULL, n_batches, attempt == 2);

        pthread_mutex_lock(&pool->mu);
        if (rc != 0 && attempt != 2) {
            pool->probe_fail++;
            g->phase = GEN_FILLING;
            g->attempt = attempt;
            g->nack_due = 1;
            g->nack_ns = mono_ns();
            if (attempt == 1 && g->nack_rounds < 2) {
                g->nack_rounds = g->nack_rounds < 1 ? 1 : 2;
            } else {
                g->nack_rounds = 2;
            }
            g->nack_want = (uint32_t)g->nack_rounds * NACK_ASK;
            pool->nack_pending = 1;
            pthread_cond_broadcast(&pool->cv);
            pthread_mutex_unlock(&pool->mu);
            continue;
        }
        if (attempt != 2 && rc == 0) {
            pool->probe_ok++;
        }
        if (fitting) {
            int r;

            for (r = 0; r <= BATS_M; r++) {
                pool->rank_hist[r] += local_hist[r];
            }
            if (flow != NULL && flow->ranked != NULL && gen_id < flow->n_gens) {
                flow->ranked[gen_id] = 1;
            }
        }
        if (rc != 0) {
            pool->bad_gens++;
        } else {
            pool->dense += dense;
            pool->symbols += symbols;
            pool->bp_sum += bp;
            pool->inact_sum += inact;
        }
        pool->n_done++;
        if (flow != NULL) {
            flow->n_done++;
            if (flow->finished != NULL && gen_id < flow->n_gens) {
                flow->finished[gen_id] = 1;
            }
        }
        dest_unlink(pool, g);
        gen_clear(g);
        free(g);
        pthread_cond_broadcast(&pool->cv);
        pthread_mutex_unlock(&pool->mu);
    }
}

static int dest_inflight(const DestPool *pool)
{
    const GenBuf *g;

    for (g = pool->gens; g != NULL; g = g->next) {
        if (g->used && (g->phase == GEN_QUEUED || g->phase == GEN_DECODING)) {
            return 1;
        }
    }
    return 0;
}

static int dest_open_flow(DestPool *pool, DestFlow *f)
{
    char path[1024];
    int n;

    if (f->flow_id == 0 && pool->spare_fd >= 0) {
        f->fd = pool->spare_fd;
        pool->spare_fd = -1;
        return 0;
    }
    if (f->flow_id == 0) {
        n = snprintf(path, sizeof(path), "%s", pool->out_path);
    } else {
        n = snprintf(path, sizeof(path), "%s.%u", pool->out_path, (unsigned)f->flow_id);
    }
    if (n < 0 || (size_t)n >= sizeof(path)) {
        return -1;
    }
    f->fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    return f->fd < 0 ? -1 : 0;
}

static DestFlow *dest_flow_get(DestPool *pool, uint16_t flow_id)
{
    int i;
    DestFlow *f;

    if (flow_id < BATS_MAX_FLOWS) {
        int at = pool->flow_at[flow_id];

        if (at >= 0 && at < pool->n_flows && pool->flows[at].used &&
            pool->flows[at].flow_id == flow_id) {
            return &pool->flows[at];
        }
    } else {
        for (i = 0; i < pool->n_flows; i++) {
            if (pool->flows[i].used && pool->flows[i].flow_id == flow_id) {
                return &pool->flows[i];
            }
        }
    }
    if (pool->n_flows >= BATS_MAX_FLOWS) {
        return NULL;
    }
    f = &pool->flows[pool->n_flows];
    memset(f, 0, sizeof(*f));
    f->used = 1;
    f->flow_id = flow_id;
    f->fd = -1;
    f->last_ns = mono_ns();
    if (dest_open_flow(pool, f) != 0) {
        return NULL;
    }
    if (flow_id < BATS_MAX_FLOWS) {
        pool->flow_at[flow_id] = (int16_t)pool->n_flows;
    }
    pool->n_flows++;
    return f;
}

static void dest_bind_meta(DestFlow *f, const uint8_t *buf)
{
    uint32_t k = get_u32(buf + 24);

    if (k == 0 || f->have_meta) {
        return;
    }
    f->file_size = get_u32(buf + 20);
    f->k_pkts = k;
    f->n_batches = get_u32(buf + 28);
    f->n_gens = get_u32(buf + 32);
    f->have_meta = 1;
    if (f->n_gens == 0) {
        return;
    }
    f->touched = calloc(f->n_gens, 1);
    f->finished = calloc(f->n_gens, 1);
    f->ranked = calloc(f->n_gens, 1);
    if (f->touched == NULL || f->finished == NULL || f->ranked == NULL) {
        die("内存不足");
    }
}

static int dest_all_done(const DestPool *pool)
{
    int i;
    int n = 0;
    int expect = pool->expect_flows > 0 ? pool->expect_flows : 1;

    for (i = 0; i < pool->n_flows; i++) {
        const DestFlow *f = &pool->flows[i];

        if (!f->used) {
            continue;
        }
        n++;
        if (!f->have_meta || f->n_done != (int)f->n_gens) {
            return 0;
        }
    }
    return n >= expect;
}

static void dest_queue(DestPool *pool, GenBuf *g)
{
    g->attempt = 2;
    g->phase = GEN_QUEUED;
    pthread_cond_broadcast(&pool->cv);
}

/* 覆盖整条路径上的所有中继加上双路径时差。双路径下预留 120ms 防止慢路径包被误判为 drop_late，同时避免 500ms 译码启动空等。 */
static uint64_t dest_reorder_ns(const DestPool *pool)
{
    uint64_t ns = 0;
    uint64_t mult = (uint64_t)(mp_relays > 0 ? mp_relays + 1 : 2);

    if (pool->reorder_ms > 0) {
        ns = (uint64_t)pool->reorder_ms * mult * 1000000ull;
    }
    if (mp_n_paths == 2 && mp_split_mode == SPLIT_BATCH && ns < 120000000ull) {
        ns = 120000000ull;
    }
    /* 补发要走回源再回来。最终译码多留到 30ms，试译本身更早。 */
    if (pool->nack && ns < NACK_HOLD_NS) {
        ns = NACK_HOLD_NS;
    }
    return ns;
}
static int nack_waiting(const GenBuf *g, uint64_t now)
{
    if (g->nack_rounds <= 0 || g->nack_ns == 0) {
        return 0;
    }
    /* 补发包刚到时再留几毫秒，把这一小串收齐再做最终译码。 */
    if (g->last_ns > g->nack_ns && since_ns(now, g->last_ns) < 8000000ull) {
        return 1;
    }
    return since_ns(now, g->nack_ns) < NACK_REPAIR_NS;
}

static void dest_submit_older(DestPool *pool, uint16_t flow_id, uint32_t gen)
{
    GenBuf *g;
    uint64_t now;
    uint64_t need;

    now = mono_ns();
    need = dest_reorder_ns(pool);
    for (g = pool->gens; g != NULL; g = g->next) {
        if (!g->used || g->phase != GEN_FILLING || g->flow_id != flow_id || g->gen_id >= gen) {
            continue;
        }
        if (nack_waiting(g, now)) {
            continue;
        }
        /* 还没试译过的代先留给 NACK，不要按空闲时间直接译掉。 */
        if (pool->nack && g->nack_rounds == 0 && g->attempt == 0) {
            continue;
        }
        if (pool->reorder_ms <= 0) {
            if (gen >= 2 && g->gen_id + 1 < gen) {
                dest_queue(pool, g);
            }
            continue;
        }
        if (since_ns(now, g->last_ns) >= need) {
            dest_queue(pool, g);
        }
    }
    if (pool->reorder_ms <= 0) {
        return;
    }
    for (;;) {
        GenBuf *oldest = NULL;
        int pending = 0;

        for (g = pool->gens; g != NULL; g = g->next) {
            if (!g->used || g->phase != GEN_FILLING || g->flow_id != flow_id || g->gen_id >= gen) {
                continue;
            }
            if (nack_waiting(g, now)) {
                continue;
            }
            if (pool->nack && g->nack_rounds == 0 && g->attempt == 0) {
                continue;
            }
            pending++;
            if (oldest == NULL || g->gen_id < oldest->gen_id) {
                oldest = g;
            }
        }
        if (pending <= DEST_INFLIGHT_CAP || oldest == NULL) {
            return;
        }
        dest_queue(pool, oldest);
    }
}

static void dest_submit_quiet(DestPool *pool)
{
    int i;

    for (i = 0; i < pool->n_flows; i++) {
        DestFlow *f = &pool->flows[i];

        if (f->used && f->have_high) {
            dest_submit_older(pool, f->flow_id, f->high_gen);
        }
    }
}

/* 安静够久就先试译。译不动由译码线程记下一次 NACK。补发包到了再试一次，否则 5ms 后原样再要一次。 */
static void dest_arm_nacks(DestPool *pool)
{
    GenBuf *g;
    uint64_t now;

    if (!pool->nack) {
        return;
    }
    now = mono_ns();
    for (g = pool->gens; g != NULL; g = g->next) {
        DestFlow *f;
        uint64_t age;
        int newer;

        if (!g->used || g->phase != GEN_FILLING || g->flow_i < 0 || g->n == 0) {
            continue;
        }
        f = &pool->flows[g->flow_i];
        age = since_ns(now, g->last_ns);
        newer = f->have_high && g->gen_id < f->high_gen;
        if (g->nack_rounds == 0 && g->attempt == 0) {
            uint32_t base = f->n_batches > NACK_SPARE ? f->n_batches - NACK_SPARE : f->n_batches;
            int shortg = base > 0 && g->n + 12 < (size_t)base * (size_t)BATS_M;

            /* 少了至少 12 个包再要。尾部还在中继的交错发送里，先等 8ms。 */
            if (shortg && newer && age >= 8000000ull) {
                g->nack_rounds = 1;
                g->nack_due = 1;
                g->nack_want = NACK_ASK;
                g->nack_ns = now;
                pool->nack_pending = 1;
            } else if ((newer && age >= NACK_PROBE_NS) || age >= NACK_PROBE_NS + 2000000ull) {
                g->attempt = 1;
                g->phase = GEN_QUEUED;
                pthread_cond_broadcast(&pool->cv);
            }
        } else if (g->nack_rounds == 1 && g->attempt == 0 &&
                   since_ns(now, g->nack_ns) >= 20000000ull && age >= 2000000ull) {
            g->attempt = 1;
            g->phase = GEN_QUEUED;
            pthread_cond_broadcast(&pool->cv);
        } else if (g->nack_rounds == 1 && g->attempt == 1 &&
                   since_ns(now, g->nack_ns) >= NACK_REPEAT_NS) {
            if (g->last_ns > g->nack_ns && age >= 2000000ull) {
                g->attempt = 3;
                g->phase = GEN_QUEUED;
                pthread_cond_broadcast(&pool->cv);
            } else if (g->last_ns <= g->nack_ns) {
                g->nack_rounds = 2;
                g->nack_due = 1;
                g->nack_want = 2u * NACK_ASK;
                g->nack_ns = now;
                pool->nack_pending = 1;
            }
        }
    }
}

static int dest_send_nack(DestPool *pool, uint16_t flow, uint32_t gen, uint32_t want, uint32_t have)
{
    (void)have;
    if (nack_send_copies(pool->nack_fd, &pool->nack_to, flow, gen, want, NACK_COPIES) != 0) {
        return -1;
    }
    pool->nack_pkts++;
    return 0;
}

static void dest_flush_nacks(DestPool *pool)
{
    struct {
        uint16_t flow;
        uint32_t gen;
        uint32_t want;
        uint32_t have;
    } req[32];
    int n = 0;
    int i;
    GenBuf *g;

    if (!pool->nack) {
        return;
    }
    pthread_mutex_lock(&pool->mu);
    pool->nack_pending = 0;
    for (g = pool->gens; g != NULL && n < (int)(sizeof(req) / sizeof(req[0])); g = g->next) {
        if (!g->used || !g->nack_due) {
            continue;
        }
        req[n].flow = g->flow_id;
        req[n].gen = g->gen_id;
        req[n].want = g->nack_want == 0 ? NACK_ASK : g->nack_want;
        req[n].have = g->n > 0xffffffffu ? 0xffffffffu : (uint32_t)g->n;
        g->nack_due = 0;
        n++;
    }
    pthread_mutex_unlock(&pool->mu);
    for (i = 0; i < n; i++) {
        if (dest_send_nack(pool, req[i].flow, req[i].gen, req[i].want, req[i].have) != 0) {
            fprintf(stderr, "bats-line: NACK 发送失败 errno=%d\n", errno);
        }
    }
}

static void dest_submit(DestPool *pool, int give_up)
{
    GenBuf *g;

    for (g = pool->gens; g != NULL; g = g->next) {
        DestFlow *f;
        int complete;

        if (!g->used || g->phase != GEN_FILLING || g->flow_i < 0) {
            continue;
        }
        f = &pool->flows[g->flow_i];
        complete = !pool->nack && f->n_batches > 0 &&
                   g->n >= (size_t)f->n_batches * (size_t)BATS_M;
        if (complete || give_up) {
            dest_queue(pool, g);
        }
    }
}

static int dest_flows_ended(const DestPool *pool)
{
    int i;
    int n = 0;
    int expect = pool->expect_flows > 0 ? pool->expect_flows : 1;

    for (i = 0; i < pool->n_flows; i++) {
        if (!pool->flows[i].used) {
            continue;
        }
        n++;
        if (!pool->flows[i].end_seen) {
            return 0;
        }
    }
    return n >= expect;
}

static int dest_wait_ms(const DestPool *pool, int idle_sec)
{
    int ended = dest_flows_ended(pool);
    uint64_t elapsed_ms = since_ns(mono_ns(), pool->last_rx_ns) / 1000000ull;
    uint64_t idle_ms = idle_deadline_ms(idle_sec, ended);
    int wait = 200;
    const GenBuf *g;
    uint64_t now = mono_ns();
    uint64_t need = dest_reorder_ns(pool);

    if (dest_inflight(pool)) {
        return 1;
    }
    for (g = pool->gens; g != NULL; g = g->next) {
        const DestFlow *f;

        if (!g->used || g->flow_i < 0) {
            continue;
        }
        if (g->nack_due) {
            return 1;
        }
        if (g->phase != GEN_FILLING) {
            continue;
        }
        f = &pool->flows[g->flow_i];
        if (f->n_batches > 0 && g->n >= (size_t)f->n_batches * (size_t)BATS_M) {
            return 1;
        }
        if (pool->nack && g->n > 0 && g->nack_rounds == 0 && g->attempt == 0) {
            int newer = f->have_high && g->gen_id < f->high_gen;
            uint64_t probe_need = newer ? NACK_PROBE_NS : NACK_PROBE_NS + 4000000ull;
            uint64_t age = since_ns(now, g->last_ns);

            if (age >= probe_need) {
                return 1;
            }
            if ((probe_need - age) / 1000000ull < (uint64_t)wait) {
                wait = (int)((probe_need - age) / 1000000ull);
                if (wait < 1) {
                    wait = 1;
                }
            }
        }
        if (pool->nack && g->nack_rounds == 1 && g->nack_ns != 0) {
            uint64_t age = since_ns(now, g->nack_ns);

            if (age >= NACK_REPEAT_NS) {
                return 1;
            }
            if ((NACK_REPEAT_NS - age) / 1000000ull < (uint64_t)wait) {
                wait = (int)((NACK_REPEAT_NS - age) / 1000000ull);
                if (wait < 1) {
                    wait = 1;
                }
            }
        }
        if (need > 0 && f->have_high && g->gen_id < f->high_gen) {
            uint64_t age = since_ns(now, g->last_ns);

            if (age >= need) {
                return 1;
            }
            if ((need - age) / 1000000ull < (uint64_t)wait) {
                wait = (int)((need - age) / 1000000ull);
                if (wait < 1) {
                    wait = 1;
                }
            }
        }
    }
    if (ended && mp_end_flush_ms > 0) {
        uint64_t flush_ms = (uint64_t)mp_end_flush_ms;
        uint64_t reo_ms = need / 1000000ull;

        if (flush_ms < reo_ms) {
            flush_ms = reo_ms;
        }
        if (elapsed_ms >= flush_ms) {
            return 1;
        }
        if (flush_ms - elapsed_ms < (uint64_t)wait) {
            wait = (int)(flush_ms - elapsed_ms);
        }
    }
    if (idle_sec > 0) {
        if (elapsed_ms >= idle_ms) {
            return -1;
        }
        if (idle_ms - elapsed_ms < (uint64_t)wait) {
            wait = (int)(idle_ms - elapsed_ms);
        }
    }
    if (wait < 1) {
        wait = 1;
    }
    return wait;
}

/* 返回 0 已处理，-1 失败且 *locked 可能为 1。 */
static int dest_on_packet(DestPool *pool, const uint8_t *buf, size_t n, int K, int T, int *locked)
{
    unsigned Tpkt;
    unsigned index;
    uint32_t gen;
    uint16_t flow_id;
    GenBuf *g;
    DestFlow *flow;

    *locked = 0;
    if (n < BATS_LINE_HDR || get_u32(buf) != BATS_LINE_MAGIC || buf[4] != BATS_LINE_VERSION) {
        return 0;
    }
    pool->last_rx_ns = mono_ns();
    pthread_mutex_lock(&pool->mu);
    *locked = 1;
    flow_id = (uint16_t)get_u16(buf + 6);
    flow = dest_flow_get(pool, flow_id);
    if (flow == NULL) {
        fprintf(stderr, "bats-line: 流数量超过 %d\n", BATS_MAX_FLOWS);
        pool->failed = 1;
        return -1;
    }
    if (buf[5] == BATS_LINE_END) {
        uint8_t pid = buf[36] & 1u;
        uint8_t np = (buf[37] >= 1u && buf[37] <= 2u) ? buf[37] : (uint8_t)mp_n_paths;
        uint8_t sm = buf[38];
        uint8_t want_mask;

        dest_bind_meta(flow, buf);
        if (sm == SPLIT_FLOW) {
            np = 1u;
        }
        if (np < 1u) {
            np = 1u;
        }
        flow->expected_paths = np;
        flow->end_path_mask |= (uint8_t)(1u << pid);
        want_mask = (np == 2u) ? 0x3u : (uint8_t)(1u << pid);
        if ((flow->end_path_mask & want_mask) == want_mask) {
            flow->end_seen = 1;
        }
        flow->last_ns = pool->last_rx_ns;
        if (flow->have_meta && (int)flow->k_pkts != precode_k(K)) {
            fprintf(stderr,
                    "bats-line: role=dest api=bats_decode ok=0 header_K=%u local_K=%d\n",
                    flow->k_pkts, precode_k(K));
            pool->failed = 1;
            return -1;
        }
        pthread_mutex_unlock(&pool->mu);
        *locked = 0;
        return 0;
    }
    if (buf[5] != BATS_LINE_DATA) {
        pthread_mutex_unlock(&pool->mu);
        *locked = 0;
        return 0;
    }
    Tpkt = get_u16(buf + 18);
    index = get_u16(buf + 16);
    if (Tpkt != (unsigned)T || index >= BATS_M || n < (size_t)BATS_LINE_HDR + Tpkt) {
        pthread_mutex_unlock(&pool->mu);
        *locked = 0;
        return 0;
    }
    dest_bind_meta(flow, buf);
    if (flow->have_meta && (int)flow->k_pkts != precode_k(K)) {
        fprintf(stderr, "bats-line: role=dest api=bats_decode ok=0 header_K=%u local_K=%d\n",
                flow->k_pkts, precode_k(K));
        pool->failed = 1;
        return -1;
    }
    gen = get_u32(buf + 8);
    if (!flow->have_high || gen > flow->high_gen) {
        dest_submit_older(pool, flow_id, gen);
        flow->high_gen = gen;
        flow->have_high = 1;
    }
    if (flow->finished != NULL && gen < flow->n_gens && flow->finished[gen]) {
        flow->data_pkts++;
        pool->drop_late++;
        pthread_mutex_unlock(&pool->mu);
        *locked = 0;
        return 0;
    }
    if (flow->n_gens > 0 && gen >= flow->n_gens) {
        flow->data_pkts++;
        pthread_mutex_unlock(&pool->mu);
        *locked = 0;
        return 0;
    }
    g = gen_find(pool, flow_id, gen, 1);
    if (g == NULL) {
        fprintf(stderr, "bats-line: 内存不足\n");
        pool->failed = 1;
        return -1;
    }
    /* 试译还在排队时又来了包，取消这次试译，把包收进缓冲。 */
    if (g->phase == GEN_QUEUED && g->attempt != 2) {
        g->phase = GEN_FILLING;
    }
    if (g->phase != GEN_FILLING) {
        flow->data_pkts++;
        pool->drop_late++;
        pthread_mutex_unlock(&pool->mu);
        *locked = 0;
        return 0;
    }
    flow->data_pkts++;
    flow->last_ns = pool->last_rx_ns;
    g->flow_i = (int)(flow - pool->flows);
    if (flow->touched != NULL && gen < flow->n_gens) {
        flow->touched[gen] = 1;
    }
    g->last_ns = pool->last_rx_ns;
    {
        size_t slot = 0;
        uint8_t *dst;
        uint32_t batch_id = get_u32(buf + 12);
        uint32_t slot_batches = flow->n_batches;

        if (pool->nack) {
            slot_batches += NACK_SPARE;
        }
        int reserved = gen_reserve(g, slot_batches, batch_id, index, T, buf + 36, &slot);

        if (reserved < 0) {
            die("内存不足");
        }
        if (reserved == 0) {
            if (mp_split_mode == SPLIT_FLOW) {
                if ((flow_id & 1u) == 0u) {
                    pool->path0_pkts++;
                } else {
                    pool->path1_pkts++;
                }
            } else {
                if ((batch_id & 1u) == 0u) {
                    pool->path0_pkts++;
                } else {
                    pool->path1_pkts++;
                }
            }
            dst = g->pay + slot * (size_t)T;
            pthread_mutex_unlock(&pool->mu);
            *locked = 0;
            memcpy(dst, buf + BATS_LINE_HDR, (size_t)T);
            pthread_mutex_lock(&pool->mu);
            *locked = 1;
            g->n++;
            g->last_ns = mono_ns();
            if (pool->nack && flow->n_batches > NACK_SPARE &&
                batch_id >= flow->n_batches - NACK_SPARE) {
                pool->repair_pkts++;
            }
            if (!pool->nack && flow->n_batches > 0 &&
                g->n >= (size_t)flow->n_batches * (size_t)BATS_M) {
                dest_queue(pool, g);
            }
        }
    }
    if (pool->nack) {
        dest_arm_nacks(pool);
    }
    pthread_mutex_unlock(&pool->mu);
    *locked = 0;
    return 0;
}

static int fit_write(DestPool *pool, int K)
{
    const char *path = line_fit_path != NULL ? line_fit_path : PSI_NETWORK_FILE;
    GenBuf *g;
    int fi;
    int r;
    int cap;
    long long total = 0;

    for (g = pool->gens; g != NULL; g = g->next) {
        DestFlow *flow = NULL;
        uint32_t nb = 0;

        if (!g->used) {
            continue;
        }
        if (g->flow_i >= 0 && g->flow_i < pool->n_flows) {
            flow = &pool->flows[g->flow_i];
            nb = flow->n_batches;
        }
        tally_gen_ranks(g, nb, pool->rank_hist);
        if (flow != NULL && flow->ranked != NULL && g->gen_id < flow->n_gens) {
            flow->ranked[g->gen_id] = 1;
        }
    }
    for (fi = 0; fi < pool->n_flows; fi++) {
        DestFlow *flow = &pool->flows[fi];
        uint32_t gen;

        if (!flow->used || !flow->end_seen || flow->ranked == NULL) {
            continue;
        }
        for (gen = 0; gen < flow->n_gens; gen++) {
            if (!flow->ranked[gen]) {
                pool->rank_hist[0] += (int)flow->n_batches;
            }
        }
    }
    fprintf(stderr, "bats-line: 目的端秩个数（秩 0 到 %d）:", BATS_M);
    for (r = 0; r <= BATS_M; r++) {
        fprintf(stderr, " %d", pool->rank_hist[r]);
        total += pool->rank_hist[r];
    }
    fprintf(stderr, "\n");
    if (total <= 0) {
        fprintf(stderr, "bats-line: 没有测到 batch，未写度数\n");
        return -1;
    }
    cap = precode_k(K);
    if (cap > 128) {
        cap = 128;
    }
    if (cap < 1) {
        cap = 1;
    }
    if (!psi_optimize(pool->rank_hist, BATS_M + 1, cap, 0.98, 100, 256.0, 1000000, NULL, 0, NULL,
                      path)) {
        fprintf(stderr, "bats-line: 度数优化失败\n");
        return -1;
    }
    if (strcmp(path, PSI_NETWORK_FILE) == 0) {
        fprintf(stderr,
                "bats-line: 度数已写入 %s。把这个文件放到源的工作目录后再跑下一轮；"
                "源和目的都会自动装上它。这一轮用的仍是测量前的度数。\n",
                path);
    } else {
        fprintf(stderr,
                "bats-line: 度数已写入 %s。下一轮源和目的都加上 --psi %s。"
                "这一轮用的仍是测量前的度数。\n",
                path, path);
    }
    return 0;
}

static void raise_nofile(int need)
{
    struct rlimit rl;

    if (need < 1 || getrlimit(RLIMIT_NOFILE, &rl) != 0) {
        return;
    }
    if (rl.rlim_cur >= (rlim_t)need) {
        return;
    }
    if ((rlim_t)need > rl.rlim_max) {
        need = (int)rl.rlim_max;
    }
    rl.rlim_cur = (rlim_t)need;
    (void)setrlimit(RLIMIT_NOFILE, &rl);
}

static int run_dest(int fd, const char *path, int K, int T, uint64_t seed, int reorder_ms,
                    int idle_sec, int expect_flows, int worker_arg)
{
    DestPool pool;
    pthread_t workers[32];
    long nproc;
    int nworkers;
    int started = 0;
    int locked = 0;
    int rc = 1;
    int i;
    int recv_started = 0;
    int queue_inited = 0;
    RxQueue q;
    pthread_t recv_th;
    pthread_condattr_t attr;
    uint8_t *slotbuf = NULL;

    raise_nofile((expect_flows > 0 ? expect_flows : 1) + 128);
    memset(&pool, 0, sizeof(pool));
    pool.reorder_ms = reorder_ms;
    pool.fit_psi = line_fit_psi;
    pool.nack = line_nack;
    pool.nack_fd = fd;
    if (line_nack) {
        if (!line_have_prev) {
            die("dest 的 --nack 需要 --prev");
        }
        pool.nack_to = line_prev;
    }
    memset(&q, 0, sizeof(q));
    q.core = -1;
    pool.last_rx_ns = mono_ns();
    pool.K = K;
    pool.T = T;
    pool.seed = seed;
    pool.out_path = path;
    pool.expect_flows = expect_flows > 0 ? expect_flows : 1;
    pool.spare_fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (pool.spare_fd < 0) {
        perror("bats-line: open");
        return 1;
    }
    if (pthread_mutex_init(&pool.mu, NULL) != 0 || pthread_cond_init(&pool.cv, NULL) != 0) {
        die("无法创建译码线程");
    }
    nproc = sysconf(_SC_NPROCESSORS_ONLN);
    if (worker_arg > 0) {
        nworkers = worker_arg;
    } else {
        nworkers = nproc > 0 ? (int)nproc : 1;
    }
    if (nworkers > 32) {
        nworkers = 32;
    }
    for (i = 0; i < nworkers; i++) {
        if (pthread_create(&workers[i], NULL, dest_worker, &pool) != 0) {
            die("无法创建译码线程");
        }
        started++;
    }
    q.fd = fd;
    q.pkt_T = T;
    q.slot = RELAY_SLOT_HDR + (size_t)BATS_LINE_HDR + (size_t)T;
    q.last_rx_ns = mono_ns();
    {
        size_t block = 256u * 1024u;
        size_t blocks = mp_ring_bytes / block;
        int on = 1;

        if (blocks < 1 || q.slot > block) {
            die("dest 队列参数不合法");
        }
        if (Buffer_Init(&q.ring, blocks, block, CB_OVERFLOW_REJECT) != CB_OK) {
            die("dest 队列内存不足");
        }
        pthread_mutex_init(&q.mu, NULL);
        pthread_condattr_init(&attr);
        pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
        pthread_cond_init(&q.data_cv, &attr);
        pthread_cond_init(&q.space_cv, &attr);
        pthread_condattr_destroy(&attr);
        queue_inited = 1;
        slotbuf = calloc(1, q.slot);
        if (slotbuf == NULL) {
            die("dest 队列内存不足");
        }
        (void)setsockopt(fd, SOL_SOCKET, SO_RXQ_OVFL, &on, sizeof(on));
        if (pthread_create(&recv_th, NULL, relay_recv_main, &q) != 0) {
            die("无法创建收包线程");
        }
        recv_started = 1;
        pthread_mutex_lock(&q.mu);
        while (!q.ready && !q.failed) {
            pthread_cond_wait(&q.data_cv, &q.mu);
        }
        if (q.failed) {
            pthread_mutex_unlock(&q.mu);
            fprintf(stderr, "bats-line: 收包线程失败\n");
            goto out;
        }
        pthread_mutex_unlock(&q.mu);
    }
    fprintf(stderr, "bats-line: listening\n");
    pthread_setname_np(pthread_self(), "dst-main");
    for (;;) {
        uint32_t len = 0;
        uint64_t arrival = 0;
        int popped;
        uint64_t now;
        int wait;

        popped = queue_pop(&q, slotbuf, &len, &arrival);
        if (popped < 0) {
            fprintf(stderr, "bats-line: 队列读取失败\n");
            goto out;
        }
        if (popped > 0) {
            const uint8_t *pkt = slotbuf + RELAY_SLOT_HDR;
            int prc = dest_on_packet(&pool, pkt, len, K, T, &locked);

            (void)arrival;
            if (prc == -1) {
                goto out;
            }
            if (pool.nack_pending) {
                dest_flush_nacks(&pool);
            }
            continue;
        }
        pthread_mutex_lock(&q.mu);
        if (q.failed) {
            pthread_mutex_unlock(&q.mu);
            fprintf(stderr, "bats-line: 收包线程失败\n");
            goto out;
        }
        pthread_mutex_unlock(&q.mu);
        {
            int fi;

            for (fi = 0; fi < pool.n_flows; fi++) {
                DestFlow *f = &pool.flows[fi];
                uint64_t expect_pkts;

                if (f->end_seen || !f->have_meta) {
                    continue;
                }
                expect_pkts = (uint64_t)f->n_gens * (uint64_t)f->n_batches * (uint64_t)BATS_M;
                if (expect_pkts > 0 && f->data_pkts >= expect_pkts) {
                    f->end_seen = 1;
                }
            }
        }
        pool.last_rx_ns = queue_last_rx(&q);
        now = mono_ns();
        pthread_mutex_lock(&pool.mu);
        locked = 1;
        {
            int ended = dest_flows_ended(&pool);
            uint64_t elapsed_ms = since_ns(now, pool.last_rx_ns) / 1000000ull;
            int due = idle_sec > 0 && elapsed_ms >= idle_deadline_ms(idle_sec, ended);
            uint64_t end_give_up_ms = (uint64_t)idle_sec * 1000ull;

            if (mp_end_flush_ms > 0) {
                uint64_t fms = (uint64_t)mp_end_flush_ms;
                uint64_t reo_ms = dest_reorder_ns(&pool) / 1000000ull;

                if (fms < reo_ms) {
                    fms = reo_ms;
                }
                if (end_give_up_ms == 0 || fms < end_give_up_ms) {
                    end_give_up_ms = fms;
                }
            }

            dest_arm_nacks(&pool);
            dest_submit(&pool, ended && elapsed_ms >= end_give_up_ms);
            dest_submit_quiet(&pool);
            if (pool.failed) {
                goto out;
            }
            if (dest_all_done(&pool)) {
                rc = 0;
            } else if (due && !ended) {
                fprintf(stderr,
                        "bats-line: idle timeout before END data_pkts=%" PRIu64 " gens_done=%d\n",
                        pool.n_flows > 0 ? pool.flows[0].data_pkts : 0, pool.n_done);
                goto out;
            } else if (due && ended) {
                int fi;
                int seen = 0;
                int ended = 0;
                int expect = pool.expect_flows > 0 ? pool.expect_flows : 1;

                for (fi = 0; fi < pool.n_flows; fi++) {
                    DestFlow *f = &pool.flows[fi];
                    uint32_t g;

                    if (!f->used) {
                        continue;
                    }
                    seen++;
                    if (!f->end_seen) {
                        continue;
                    }
                    ended++;
                    if (f->touched == NULL) {
                        continue;
                    }
                    for (g = 0; g < f->n_gens; g++) {
                        if (!f->touched[g]) {
                            fprintf(stderr,
                                    "bats-line: role=dest api=bats_decode flow=%u gen=%u ok=0 "
                                    "bp=0 inact=0 symbols=0\n",
                                    (unsigned)f->flow_id, g);
                            pool.failed = 1;
                            goto out;
                        }
                    }
                }
                if (seen < expect || ended < expect) {
                    fprintf(stderr, "bats-line: idle timeout before END\n");
                    goto out;
                }
            }
        }
        pthread_mutex_unlock(&pool.mu);
        locked = 0;
        dest_flush_nacks(&pool);
        if (rc == 0) {
            break;
        }
        wait = dest_wait_ms(&pool, idle_sec);
        if (wait < 0) {
            continue;
        }
        queue_wait_ms(&q, wait);
    }
out:
    if (locked) {
        pthread_mutex_unlock(&pool.mu);
        locked = 0;
    }
    pthread_mutex_lock(&pool.mu);
    pool.stop = 1;
    pthread_cond_broadcast(&pool.cv);
    pthread_mutex_unlock(&pool.mu);
    for (i = 0; i < started; i++) {
        pthread_join(workers[i], NULL);
    }
    {
        uint64_t rx_bytes = 0;
        uint64_t first_rx = 0;
        uint64_t wall_ns;
        uint64_t file_bytes = 0;
        int fi;
        int ok;

        if (queue_inited) {
            pthread_mutex_lock(&q.mu);
            rx_bytes = q.rx_bytes;
            first_rx = q.first_rx_ns;
            pthread_mutex_unlock(&q.mu);
        }
        wall_ns = first_rx == 0 ? 0 : mono_ns() - first_rx;
        pthread_mutex_lock(&pool.mu);
        ok = rc == 0 && !pool.failed && pool.bad_gens == 0;
        for (fi = 0; fi < pool.n_flows; fi++) {
            file_bytes += pool.flows[fi].file_size;
        }
        fprintf(stderr,
                "bats-line: role=dest api=bats_decode flows=%d gens_ok=%d ok=%d file_bytes=%" PRIu64
                " symbols=%" PRIu64 " path0_pkts=%" PRIu64 " path1_pkts=%" PRIu64
                " dense_coeff_packets=%" PRIu64
                " bp=%d inact=%d bad_gens=%d elapsed_ms=%" PRIu64
                " rx_bytes=%" PRIu64 " rx_mbps=%" PRIu64 " decoded_mbps=%" PRIu64
                " nacks=%" PRIu64 " probe_ok=%" PRIu64 " probe_fail=%" PRIu64
                " repair_pkts=%" PRIu64 " drop_late=%" PRIu64 "\n",
                pool.n_flows, pool.n_done, ok, file_bytes, pool.symbols, pool.path0_pkts,
                pool.path1_pkts, pool.dense, pool.bp_sum,
                pool.inact_sum, pool.bad_gens, (uint64_t)(wall_ns / 1000000ull), rx_bytes,
                mbps_of(rx_bytes, wall_ns), ok ? mbps_of(file_bytes, wall_ns) : 0, pool.nack_pkts,
                pool.probe_ok, pool.probe_fail, pool.repair_pkts, pool.drop_late);
        if (!ok) {
            rc = 1;
        }
        pthread_mutex_unlock(&pool.mu);
    }
    if (pool.fit_psi && fit_write(&pool, pool.K) != 0) {
        rc = 1;
    }
    if (pool.spare_fd >= 0) {
        close(pool.spare_fd);
    }
    for (i = 0; i < pool.n_flows; i++) {
        if (pool.flows[i].fd >= 0) {
            close(pool.flows[i].fd);
        }
        free(pool.flows[i].touched);
        free(pool.flows[i].finished);
        free(pool.flows[i].ranked);
    }
    while (pool.gens != NULL) {
        GenBuf *g = pool.gens;

        pool.gens = g->next;
        gen_clear(g);
        free(g);
    }
    pthread_cond_destroy(&pool.cv);
    pthread_mutex_destroy(&pool.mu);
    if (recv_started) {
        pthread_mutex_lock(&q.mu);
        q.stop = 1;
        pthread_cond_broadcast(&q.data_cv);
        pthread_cond_broadcast(&q.space_cv);
        pthread_mutex_unlock(&q.mu);
        pthread_join(recv_th, NULL);
    }
    fprintf(stderr, "bats-line: dest socket_drops=%u enqueued=%" PRIu64 "\n", q.rx_ovfl,
            q.enqueued);
    free(slotbuf);
    if (q.ring != NULL) {
        Buffer_Destroy(&q.ring);
    }
    if (queue_inited) {
        pthread_cond_destroy(&q.data_cv);
        pthread_cond_destroy(&q.space_cv);
        pthread_mutex_destroy(&q.mu);
    }
    return rc;
}

static void usage(void)
{
    fprintf(stderr,
            "用法: bats_multipath --role source|relay|dest [选项]\n"
            "  --next HOST:PORT      下一跳（source Path A / relay）\n"
            "  --next2 HOST:PORT     第二路径下一跳（source Path B；或中继配合 --split-flow）\n"
            "  --split-mode MODE     source 双路径切分方式：batch（默认，偶/奇 batch 分路径）或 flow\n"
            "  --paths N             路径总数（1 或 2；source 给出 --next2 时自动为 2）\n"
            "  --path-id ID          本中继所属路径号（0=Path A, 1=Path B）\n"
            "  --relays N            单条路径的中继跳数（默认 5，适配 1->16 6 跳路径）\n"
            "  --end-flush-ms N      收到 END 后安静 N 毫秒即冲刷半成品并转发 END（默认 150，0 关闭）\n"
            "  --ring-mb N           每个环形缓冲大小（MiB，默认 32，适配 1.2GB VM）\n"
            "  --split-flow N        中继模式：flow_id >= N 的包发往 --next2，其余发往 --next\n"
            "  --listen PORT         监听端口（relay、dest）\n"
            "  --bind ADDR           接收端绑定 IPv4，默认 0.0.0.0\n"
            "  --tx-bind ADDR        发送套接字绑定 IPv4（不指定时由内核按路由选出接口）\n"
            "  --input PATH          源文件\n"
            "  --output PATH         目的文件。flow 0 写这个路径，其余写 PATH.<flow_id>\n"
            "  --flow-id N           源的第一条流编号，默认 0\n"
            "  --flows N             源同时发出 N 条流，1..1024，默认 1\n"
            "  --workers N           源编码/目的译码线程数，0 表示按 CPU 数，最大 32\n"
            "  --k N                 每个 generation 的源包数（默认 128）\n"
            "  --t N                 每个源包字节数（默认 4096）\n"
            "  --seed N              源和目的共用的 code_seed\n"
            "  --recode-seed N       这一跳的 recode_state 初值（默认 1）\n"
            "  --batches N           每个 generation 的 batch 数，0 表示自动取值\n"
            "  --loss-percent N      发送 DATA 前人工丢包，0..100\n"
            "  --loss-seed N\n"
            "  --rate-mbps N         0 表示不限速\n"
            "  --reorder-ms N        看到更新的 generation 后，缺包 batch 再留 N 毫秒\n"
            "  --gso-off             每个 UDP 包单独送出\n"
            "  --no-precode          关闭 2% 哑校验预编码（搭配高 eta_bar 度数分布进一步压低冗余 y%）\n"
            "  --tos HEX             发送套接字 IP_TOS（中继或单路径，如 0x28=DSCP10, 0x30=DSCP12）\n"
            "  --tos-a HEX           源端 Path A 的 IP_TOS（如 0x28）\n"
            "  --tos-b HEX           源端 Path B 的 IP_TOS（如 0x30）\n"
            "  --idle-sec N          空闲超时秒数\n"
            "  --copy                不调用 encode/recode/decode，载荷按符号 memcpy\n"
            "  --add1                和 --copy 一起用：encode 每字节加 1，decode 减 1\n"
            "  --psi PATH            源和目的装入这份度数\n"
            "  --fit-psi [PATH]      只在目的端：按本轮秩分布写出度数\n"
            "  --nack                开启 NACK 补发\n"
            "  --prev HOST:PORT      NACK 发往上一跳\n"
            "  --nack-listen IP:PORT 中继在面向下游的地址上收 NACK\n");
}

int main(int argc, char **argv)
{
    const char *role = NULL;
    const char *bind_ip = NULL;
    const char *tx_bind_ip = NULL;
    const char *input = NULL;
    const char *output = NULL;
    const char *next = NULL;
    const char *next2 = NULL;
    uint32_t listen_port = 0;
    uint32_t K = 128;
    uint32_t T = 4096;
    uint32_t batches = 0;
    uint32_t loss_percent = 0;
    uint32_t rate_mbps = 0;
    uint32_t reorder_ms = 10;
    uint32_t idle_sec = 15;
    uint32_t flow_id = 0;
    uint32_t split_flow = 0;
    uint32_t n_flows = 1;
    uint32_t n_workers = 0;
    uint32_t paths_arg = 0;
    uint32_t path_id_arg = 0;
    uint32_t relays_arg = 5;
    uint32_t end_flush_arg = 150;
    uint32_t ring_mb_arg = 32;
    uint64_t seed = 0xB175ull;
    uint64_t recode_seed = 1;
    uint64_t loss_seed = 1;
    int gso_off = 0;
    Tx tx;
    int fd;
    int i;

    for (i = 1; i < argc; i++) {
        const char *a = argv[i];
        const char *val = (i + 1 < argc) ? argv[i + 1] : NULL;

        if (strcmp(a, "--role") == 0 && val) {
            role = val;
            i++;
        } else if (strcmp(a, "--bind") == 0 && val) {
            bind_ip = val;
            i++;
        } else if (strcmp(a, "--tx-bind") == 0 && val) {
            tx_bind_ip = val;
            i++;
        } else if (strcmp(a, "--listen") == 0 && val) {
            if (parse_u32(val, &listen_port) != 0 || listen_port > 65535u) {
                die("--listen 不合法");
            }
            i++;
        } else if (strcmp(a, "--next") == 0 && val) {
            next = val;
            i++;
        } else if (strcmp(a, "--next2") == 0 && val) {
            next2 = val;
            i++;
        } else if (strcmp(a, "--split-mode") == 0 && val) {
            if (strcmp(val, "batch") == 0) {
                mp_split_mode = SPLIT_BATCH;
            } else if (strcmp(val, "flow") == 0) {
                mp_split_mode = SPLIT_FLOW;
            } else {
                die("--split-mode 应为 batch 或 flow");
            }
            i++;
        } else if (strcmp(a, "--paths") == 0 && val) {
            if (parse_u32(val, &paths_arg) != 0 || paths_arg < 1u || paths_arg > 2u) {
                die("--paths 应为 1 或 2");
            }
            i++;
        } else if (strcmp(a, "--path-id") == 0 && val) {
            if (parse_u32(val, &path_id_arg) != 0 || path_id_arg > 1u) {
                die("--path-id 应为 0 或 1");
            }
            i++;
        } else if (strcmp(a, "--relays") == 0 && val) {
            if (parse_u32(val, &relays_arg) != 0 || relays_arg < 1u || relays_arg > 16u) {
                die("--relays 应为 1..16");
            }
            i++;
        } else if (strcmp(a, "--end-flush-ms") == 0 && val) {
            if (parse_u32(val, &end_flush_arg) != 0 || end_flush_arg > 60000u) {
                die("--end-flush-ms 不合法");
            }
            i++;
        } else if (strcmp(a, "--ring-mb") == 0 && val) {
            if (parse_u32(val, &ring_mb_arg) != 0 || ring_mb_arg < 4u || ring_mb_arg > 512u) {
                die("--ring-mb 应为 4..512");
            }
            i++;
        } else if (strcmp(a, "--split-flow") == 0 && val) {
            if (parse_u32(val, &split_flow) != 0 || split_flow < 1u || split_flow > 65535u) {
                die("--split-flow 不合法");
            }
            i++;
        } else if (strcmp(a, "--input") == 0 && val) {
            input = val;
            i++;
        } else if (strcmp(a, "--output") == 0 && val) {
            output = val;
            i++;
        } else if (strcmp(a, "--k") == 0 && val) {
            if (parse_u32(val, &K) != 0) {
                die("--k 不合法");
            }
            i++;
        } else if (strcmp(a, "--t") == 0 && val) {
            if (parse_u32(val, &T) != 0) {
                die("--t 不合法");
            }
            i++;
        } else if (strcmp(a, "--seed") == 0 && val) {
            if (parse_u64(val, &seed) != 0) {
                die("--seed 不合法");
            }
            i++;
        } else if (strcmp(a, "--recode-seed") == 0 && val) {
            if (parse_u64(val, &recode_seed) != 0) {
                die("--recode-seed 不合法");
            }
            i++;
        } else if (strcmp(a, "--batches") == 0 && val) {
            if (parse_u32(val, &batches) != 0) {
                die("--batches 不合法");
            }
            i++;
        } else if (strcmp(a, "--loss-percent") == 0 && val) {
            if (parse_u32(val, &loss_percent) != 0 || loss_percent > 100u) {
                die("--loss-percent 不合法");
            }
            i++;
        } else if (strcmp(a, "--loss-seed") == 0 && val) {
            if (parse_u64(val, &loss_seed) != 0) {
                die("--loss-seed 不合法");
            }
            i++;
        } else if (strcmp(a, "--rate-mbps") == 0 && val) {
            if (parse_u32(val, &rate_mbps) != 0) {
                die("--rate-mbps 不合法");
            }
            i++;
        } else if (strcmp(a, "--reorder-ms") == 0 && val) {
            if (parse_u32(val, &reorder_ms) != 0) {
                die("--reorder-ms 不合法");
            }
            i++;
        } else if (strcmp(a, "--idle-sec") == 0 && val) {
            if (parse_u32(val, &idle_sec) != 0) {
                die("--idle-sec 不合法");
            }
            i++;
        } else if (strcmp(a, "--flow-id") == 0 && val) {
            if (parse_u32(val, &flow_id) != 0 || flow_id > 65535u) {
                die("--flow-id 不合法");
            }
            i++;
        } else if (strcmp(a, "--flows") == 0 && val) {
            if (parse_u32(val, &n_flows) != 0 || n_flows < 1u || n_flows > BATS_MAX_FLOWS) {
                die("--flows 不合法");
            }
            i++;
        } else if (strcmp(a, "--workers") == 0 && val) {
            if (parse_u32(val, &n_workers) != 0 || n_workers > 32u) {
                die("--workers 不合法");
            }
            i++;
        } else if (strcmp(a, "--psi") == 0 && val) {
            line_psi_path = val;
            i++;
        } else if (strcmp(a, "--fit-psi") == 0) {
            line_fit_psi = 1;
            if (val != NULL && val[0] != '-') {
                line_fit_path = val;
                i++;
            }
        } else if (strcmp(a, "--copy") == 0) {
            line_copy = 1;
        } else if (strcmp(a, "--add1") == 0) {
            line_copy = 1;
            line_add1 = 1;
        } else if (strcmp(a, "--gso-off") == 0) {
            gso_off = 1;
        } else if (strcmp(a, "--no-precode") == 0) {
            mp_no_precode = 1;
        } else if ((strcmp(a, "--tos") == 0 || strcmp(a, "--tos-a") == 0) && val) {
            uint32_t tv = 0;

            if (parse_u32(val, &tv) != 0 || tv > 255u) {
                die("--tos 不合法");
            }
            mp_tos_a = (int)tv;
            i++;
        } else if (strcmp(a, "--tos-b") == 0 && val) {
            uint32_t tv = 0;

            if (parse_u32(val, &tv) != 0 || tv > 255u) {
                die("--tos-b 不合法");
            }
            mp_tos_b = (int)tv;
            i++;
        } else if (strcmp(a, "--nack") == 0) {
            line_nack = 1;
        } else if (strcmp(a, "--prev") == 0 && val) {
            if (parse_hostport(val, &line_prev) != 0) {
                die("--prev 应为 IPv4:PORT");
            }
            line_have_prev = 1;
            i++;
        } else if (strcmp(a, "--nack-listen") == 0 && val) {
            if (parse_hostport(val, &line_nack_listen) != 0) {
                die("--nack-listen 应为 IPv4:PORT");
            }
            line_have_nack_listen = 1;
            i++;
        } else if (strcmp(a, "--help") == 0) {
            usage();
            return 0;
        } else {
            usage();
            return 1;
        }
    }
    if (role == NULL) {
        usage();
        return 1;
    }
    mp_relays = (int)relays_arg;
    mp_end_flush_ms = (int)end_flush_arg;
    mp_ring_bytes = (size_t)ring_mb_arg * 1024u * 1024u;
    mp_path_id = (int)path_id_arg;
    if (paths_arg > 0) {
        mp_n_paths = (int)paths_arg;
    } else if (strcmp(role, "source") == 0 && next2 != NULL) {
        mp_n_paths = 2;
    } else {
        mp_n_paths = 1;
    }

    if (line_fit_psi && strcmp(role, "dest") != 0) {
        die("--fit-psi 只在目的端使用");
    }
    if (line_fit_psi && line_copy) {
        die("--fit-psi 不能和 --copy 一起用");
    }
    if (line_psi_path != NULL && strcmp(role, "relay") == 0) {
        die("--psi 只给源和目的");
    }
    if (line_nack && line_copy) {
        die("--nack 不能和 --copy 一起用");
    }

    setvbuf(stderr, NULL, _IOLBF, 0);
    bats_init();
    if (strcmp(role, "source") == 0 || strcmp(role, "dest") == 0) {
        install_line_psi(line_psi_path);
    }
    memset(&tx, 0, sizeof(tx));
    tx.fd = -1;
    tx.fd2 = -1;
    tx.gso_off = gso_off;
    tx.loss_percent = (int)loss_percent;
    tx.loss_state = loss_seed ? loss_seed : 1;
    tx.rate_mbps = (int)rate_mbps;

    if (split_flow != 0 && strcmp(role, "relay") != 0) {
        die("--split-flow 只在中继上使用");
    }
    if (strcmp(role, "source") == 0) {
        const char *src_bind = tx_bind_ip != NULL ? tx_bind_ip : bind_ip;

        if (input == NULL || next == NULL) {
            die("source 需要 --input 和 --next");
        }
        if (parse_hostport(next, &tx.next) != 0) {
            die("--next 应为 IPv4:PORT");
        }
        if (next2 != NULL) {
            if (parse_hostport(next2, &tx.next2) != 0) {
                die("--next2 应为 IPv4:PORT");
            }
            tx.have_next2 = 1;
            mp_n_paths = 2;
        }
        if (line_nack && listen_port == 0) {
            die("source 的 --nack 需要 --listen，用来接补发请求");
        }
        fd = open_udp(src_bind, (uint16_t)listen_port, src_bind != NULL || listen_port != 0);
        tx.fd = fd;
        set_socket_tos(tx.fd, mp_tos_a);
        if (tx.have_next2 && mp_tos_b >= 0) {
            tx.fd2 = open_udp(src_bind, 0, src_bind != NULL);
            set_socket_tos(tx.fd2, mp_tos_b);
        }
        return run_source(input, &tx, (int)K, (int)T, seed, batches, (uint16_t)flow_id,
                          (int)n_flows, (int)n_workers);
    }
    if (strcmp(role, "relay") == 0) {
        if (listen_port == 0 || next == NULL) {
            die("relay 需要 --listen 和 --next");
        }
        if (parse_hostport(next, &tx.next) != 0) {
            die("--next 应为 IPv4:PORT");
        }
        if ((next2 == NULL) != (split_flow == 0)) {
            die("中继上 --next2 和 --split-flow 要一起给出");
        }
        if (next2 != NULL) {
            if (parse_hostport(next2, &tx.next2) != 0) {
                die("--next2 应为 IPv4:PORT");
            }
            tx.have_next2 = 1;
            tx.split_flow = split_flow;
        }
        fd = open_udp(bind_ip, (uint16_t)listen_port, 1);
        /* 发送套接字仅在显式给定 --tx-bind 时绑定，否则交由内核按路由选出接口（适配多网卡 VM）。 */
        tx.fd = open_udp(tx_bind_ip, 0, tx_bind_ip != NULL);
        set_socket_tos(tx.fd, mp_tos_a);
        fprintf(stderr,
                "bats-line: role=relay recode_seed=%" PRIu64 " loss=%u%% split_flow=%u paths=%d path_id=%d relays=%d tos=0x%x\n",
                recode_seed, loss_percent, tx.split_flow, mp_n_paths, mp_path_id, mp_relays,
                mp_tos_a >= 0 ? (unsigned)mp_tos_a : 0u);
        return run_relay(fd, &tx, recode_seed, (int)reorder_ms, (int)idle_sec, (int)T,
                         (int)n_flows);
    }
    if (strcmp(role, "dest") == 0) {
        if (listen_port == 0 || output == NULL) {
            die("dest 需要 --listen 和 --output");
        }
        fd = open_udp(bind_ip, (uint16_t)listen_port, 1);
        fprintf(stderr, "bats-line: role=dest api=bats_decode K=%u T=%u flows=%u paths=%d relays=%d\n",
                K, T, n_flows, mp_n_paths, mp_relays);
        return run_dest(fd, output, (int)K, (int)T, seed, (int)reorder_ms, (int)idle_sec,
                        (int)n_flows, (int)n_workers);
    }
    usage();
    return 1;
}
