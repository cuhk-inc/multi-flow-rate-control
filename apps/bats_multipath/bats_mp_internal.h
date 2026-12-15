#ifndef BATS_MP_INTERNAL_H
#define BATS_MP_INTERNAL_H

#define _GNU_SOURCE

#include "bats_internal.h"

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

#define SPLIT_BATCH 0
#define SPLIT_FLOW 1

#define PSI_NETWORK_FILE "psi_network.txt"

#ifndef UDP_SEGMENT
#define UDP_SEGMENT 103
#endif
#ifndef UDP_GRO
#define UDP_GRO 104
#endif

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

/* 每台中继有收、发两个环。虚拟机大约 2.8GB 内存，512MB 一个环会把机器推进 swap。
   128MB 在 1.2Gbit/s 下大约能存 0.8 秒。 */
#define RELAY_RING_BYTES (128u * 1024u * 1024u)
#define RELAY_SLOT_HDR 16u

/* 全局运行选项（定义于 bats_multipath.c） */
extern int line_copy;
extern int line_add1;
extern int line_fit_psi;
extern int line_nack;
extern struct sockaddr_in line_prev;
extern int line_have_prev;
extern struct sockaddr_in line_nack_listen;
extern int line_have_nack_listen;
extern const char *line_fit_path;
extern const char *line_psi_path;

extern int mp_n_paths;
extern int mp_path_id;
extern int mp_split_mode;
extern int mp_relays;
extern int mp_end_flush_ms;
extern size_t mp_ring_bytes;
extern int mp_tos_a;
extern int mp_tos_b;
extern int mp_no_precode;

int psi_load(const char *path);
int psi_optimize(const int *counts, int ncounts, int max_degree, double eta_bar, int samples,
                 double q, int scale, int *weights_out, int weights_cap, int *D_out,
                 const char *weights_path);

typedef struct RxQueue RxQueue;

struct TxStripe {
    int n;
    int n_pkts[RELAY_STRIPE_BATCHES];
    uint32_t len;
    uint64_t t0_ns;
    uint8_t *pkt;
};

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

struct RxQueue {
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
};

typedef struct {
    Tx *tx;
    RxQueue *q;
} RelaySend;

/* bats_mp_net.c */
void payload_add1(uint8_t *p, size_t n);
void payload_sub1(uint8_t *p, size_t n);
void die(const char *msg);
uint64_t mono_ns(void);
uint64_t since_ns(uint64_t now, uint64_t then);
void put_u16(uint8_t *p, unsigned v);
void put_u32(uint8_t *p, uint32_t v);
unsigned get_u16(const uint8_t *p);
uint32_t get_u32(const uint8_t *p);
struct sockaddr_in *tx_hop(Tx *tx, const uint8_t *pkt);
int parse_u32(const char *s, uint32_t *out);
int parse_u64(const char *s, uint64_t *out);
int parse_hostport(const char *s, struct sockaddr_in *addr);
void enlarge_buffers(int fd);
int open_udp(const char *bind_ip, uint16_t port, int do_bind);
int open_bound(const struct sockaddr_in *addr);
int drop_data(Tx *tx);
void pace(Tx *tx, size_t nbytes);
int send_wait_out(int fd);
void pin_core(int cpu);
void set_socket_tos(int fd, int tos);
int tx_fd_for(const Tx *tx, int path_idx);
int send_bytes_socket_to(Tx *tx, const uint8_t *buf, size_t len, int is_data,
                         const struct sockaddr_in *to, int path_idx);
uint64_t mbps_of(uint64_t bytes, uint64_t elapsed_ns);
int tx_stripe_flush(Tx *tx);
int tx_stripe_wait_ms(const Tx *tx);
int send_coded(Tx *tx, uint16_t flow_id, uint32_t gen, uint32_t batch, unsigned T,
               const uint8_t *coeff, const uint8_t *payload, int n_pkts, uint32_t file_size,
               uint32_t k_pkts, uint32_t n_batches, uint32_t n_gens);
int send_gso_fd(Tx *tx, int sfd, const uint8_t *data, int n_pkts, size_t stride,
                struct sockaddr_in *to);
int send_gso(Tx *tx, const uint8_t *data, int n_pkts, size_t stride, struct sockaddr_in *to);
int send_burst_to(Tx *tx, const uint8_t *pkts, int n_pkts, size_t stride,
                  struct sockaddr_in *to, int path_idx);
int send_end_to(Tx *tx, const struct sockaddr_in *to, uint8_t path_id, uint8_t n_paths,
                uint8_t split_mode, uint16_t flow_id, uint32_t file_size, uint32_t k_pkts,
                uint32_t n_batches, uint32_t n_gens);
int coeff_is_unit_column(const uint8_t *coeff, int j);
int coeff_nnz(const uint8_t *coeff);
uint64_t idle_deadline_ms(int idle_sec, int ended);
int nack_send_copies(int fd, const struct sockaddr_in *to, uint16_t flow, uint32_t gen,
                     uint32_t want, int copies);

/* bats_mp_precode.c */
void install_line_psi(const char *explicit_path);
int precode_k(int K);
void precode_apply(uint8_t *block, int K, int T, uint64_t seed);
int precode_matches(const uint8_t *block, int K, int T, uint64_t seed);
uint32_t batches_line(int K, int loss_percent);

/* bats_mp_relay_io.c */
void queue_wait_ms(RxQueue *q, int ms);
int queue_pop(RxQueue *q, uint8_t *slotbuf, uint32_t *len, uint64_t *arrival);
int queue_push(RxQueue *q, const uint8_t *pkt, uint32_t len, int is_data);
uint64_t queue_last_rx(RxQueue *q);
void *relay_send_main(void *arg);
void *relay_recv_main(void *arg);

/* bats_mp_source.c */
int run_source(const char *path, Tx *tx, int K, int T, uint64_t seed, uint32_t n_batches_arg,
               uint16_t flow_id, int n_flows, int worker_arg);

/* bats_mp_relay.c */
int run_relay(int fd, Tx *tx, uint64_t recode_seed, int reorder_ms, int idle_sec, int pkt_T,
              int expect_flows);

/* bats_mp_dest.c */
int run_dest(int fd, const char *path, int K, int T, uint64_t seed, int reorder_ms, int idle_sec,
             int expect_flows, int worker_arg);

#endif
