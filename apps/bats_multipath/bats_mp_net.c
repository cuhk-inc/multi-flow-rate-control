#include "bats_mp_internal.h"

void payload_add1(uint8_t *p, size_t n)
{
    size_t i;

    for (i = 0; i < n; i++) {
        p[i] = (uint8_t)(p[i] + 1u);
    }
}

void payload_sub1(uint8_t *p, size_t n)
{
    size_t i;

    for (i = 0; i < n; i++) {
        p[i] = (uint8_t)(p[i] - 1u);
    }
}

void die(const char *msg)
{
    fprintf(stderr, "bats-line: %s\n", msg);
    exit(1);
}

uint64_t mono_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

/* 收包线程可能在 now 取样之后才写下时间戳。无符号相减会绕回，把刚到的包看成已经静默很久。 */
uint64_t since_ns(uint64_t now, uint64_t then)
{
    if (then > now) {
        return 0;
    }
    return now - then;
}

void put_u16(uint8_t *p, unsigned v)
{
    p[0] = (uint8_t)(v >> 8);
    p[1] = (uint8_t)v;
}

void put_u32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v >> 24);
    p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);
    p[3] = (uint8_t)v;
}

unsigned get_u16(const uint8_t *p)
{
    return ((unsigned)p[0] << 8) | p[1];
}

uint32_t get_u32(const uint8_t *p)
{
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8) | p[3];
}

/* 包头第 6 字节起是 flow_id。第二目的只在中继发送线程上生效。 */
struct sockaddr_in *tx_hop(Tx *tx, const uint8_t *pkt)
{
    if (!tx->have_next2) {
        return &tx->next;
    }
    if (get_u16(pkt + 6) >= tx->split_flow) {
        return &tx->next2;
    }
    return &tx->next;
}

int parse_u32(const char *s, uint32_t *out)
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

int parse_u64(const char *s, uint64_t *out)
{
    char *end = NULL;

    errno = 0;
    *out = strtoull(s, &end, 0);
    if (errno != 0 || end == s || *end != '\0') {
        return -1;
    }
    return 0;
}

int parse_hostport(const char *s, struct sockaddr_in *addr)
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

void enlarge_buffers(int fd)
{
    int sz = 32 * 1024 * 1024;

    (void)setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof(sz));
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sz, sizeof(sz));
}

int open_udp(const char *bind_ip, uint16_t port, int do_bind)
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

int drop_data(Tx *tx)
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

void pace(Tx *tx, size_t nbytes)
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
int send_wait_out(int fd)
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

void pin_core(int cpu)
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

void set_socket_tos(int fd, int tos)
{
    if (tos < 0 || fd < 0) {
        return;
    }
    if (setsockopt(fd, IPPROTO_IP, IP_TOS, &tos, sizeof(tos)) != 0) {
        fprintf(stderr, "bats-mp: setsockopt(IP_TOS=0x%x) 失败 errno=%d\n", (unsigned)tos, errno);
    }
}

int tx_fd_for(const Tx *tx, int path_idx)
{
    if ((path_idx & 1) != 0 && tx->fd2 >= 0) {
        return tx->fd2;
    }
    return tx->fd;
}

int send_bytes_socket_to(Tx *tx, const uint8_t *buf, size_t len, int is_data,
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

uint64_t mbps_of(uint64_t bytes, uint64_t elapsed_ns)
{
    if (elapsed_ns == 0) {
        return 0;
    }
    return bytes * 8000ull / elapsed_ns;
}

int tx_stripe_flush(Tx *tx)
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
int tx_stripe_wait_ms(const Tx *tx)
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

int send_coded(Tx *tx, uint16_t flow_id, uint32_t gen, uint32_t batch, unsigned T,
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
int send_gso_fd(Tx *tx, int sfd, const uint8_t *data, int n_pkts, size_t stride,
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

int send_gso(Tx *tx, const uint8_t *data, int n_pkts, size_t stride, struct sockaddr_in *to)
{
    return send_gso_fd(tx, tx->fd, data, n_pkts, stride, to);
}

/* 编码线程已经写好整段 UDP 包。这里按批 sendmmsg，丢包仍然发生在发送前。 */
int send_burst_to(Tx *tx, const uint8_t *pkts, int n_pkts, size_t stride,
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

int send_end_to(Tx *tx, const struct sockaddr_in *to, uint8_t path_id, uint8_t n_paths,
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

int coeff_is_unit_column(const uint8_t *coeff, int j)
{
    int m;

    for (m = 0; m < BATS_M; m++) {
        if (coeff[m] != (uint8_t)(m == j ? 1 : 0)) {
            return 0;
        }
    }
    return 1;
}

int coeff_nnz(const uint8_t *coeff)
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

/* 还没看到 END 时，失败期限要盖住整条路径上的所有中继。 */
uint64_t idle_deadline_ms(int idle_sec, int ended)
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

int nack_send_copies(int fd, const struct sockaddr_in *to, uint16_t flow, uint32_t gen,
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

int open_bound(const struct sockaddr_in *addr)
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
