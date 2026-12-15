#include "bats_line_internal.h"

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

void queue_wait_ms(RxQueue *q, int ms)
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

int queue_pop(RxQueue *q, uint8_t *slotbuf, uint32_t *len, uint64_t *arrival)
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

int queue_push(RxQueue *q, const uint8_t *pkt, uint32_t len, int is_data)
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

void *relay_send_main(void *arg)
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

uint64_t queue_last_rx(RxQueue *q)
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

void *relay_recv_main(void *arg)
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
