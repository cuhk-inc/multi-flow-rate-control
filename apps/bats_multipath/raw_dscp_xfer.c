/*
 * Dual-path DSCP (Path A = DSCP 10 / TOS 0x28, Path B = DSCP 12 / TOS 0x30)
 * raw file transfer baseline supporting both TCP and UDP over the 4x4 mesh.
 *
 * Standalone file in apps/bats_multipath/; does not modify any existing files.
 */
#define _GNU_SOURCE

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define RAW_MAGIC 0x52415731u
#define RAW_DATA 1u
#define RAW_END 2u
#define TCP_HDR_LEN 24
#define UDP_HDR_LEN 24

static uint64_t mono_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static void put_u32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v >> 24);
    p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);
    p[3] = (uint8_t)v;
}

static void put_u64(uint8_t *p, uint64_t v)
{
    put_u32(p, (uint32_t)(v >> 32));
    put_u32(p + 4, (uint32_t)v);
}

static uint32_t get_u32(const uint8_t *p)
{
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8) | (uint32_t)p[3];
}

static uint64_t get_u64(const uint8_t *p)
{
    return ((uint64_t)get_u32(p) << 32) | (uint64_t)get_u32(p + 4);
}

static int set_tos(int fd, int tos)
{
    if (tos >= 0 && setsockopt(fd, IPPROTO_IP, IP_TOS, &tos, sizeof(tos)) != 0) {
        perror("setsockopt(IP_TOS)");
        return -1;
    }
    return 0;
}

static void enlarge_sockbuf(int fd)
{
    int sz = 32 * 1024 * 1024;
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof(sz));
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sz, sizeof(sz));
}

static int pread_all(int fd, uint8_t *buf, size_t n, off_t off)
{
    while (n > 0) {
        ssize_t r = pread(fd, buf, n, off);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) return -1;
        buf += r;
        n -= (size_t)r;
        off += r;
    }
    return 0;
}

static int pwrite_all(int fd, const uint8_t *buf, size_t n, off_t off)
{
    while (n > 0) {
        ssize_t w = pwrite(fd, buf, n, off);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (w == 0) return -1;
        buf += w;
        n -= (size_t)w;
        off += w;
    }
    return 0;
}

static int send_all(int fd, const uint8_t *buf, size_t n)
{
    while (n > 0) {
        ssize_t w = send(fd, buf, n, 0);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (w == 0) return -1;
        buf += w;
        n -= (size_t)w;
    }
    return 0;
}

static int recv_all(int fd, uint8_t *buf, size_t n)
{
    while (n > 0) {
        ssize_t r = recv(fd, buf, n, 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) return -1;
        buf += r;
        n -= (size_t)r;
    }
    return 0;
}

/* ==================== TCP Dual-Path ==================== */

typedef struct {
    const char *dst_ip;
    uint16_t port;
    int tos;
    int file_fd;
    uint64_t total_size;
    uint64_t offset;
    uint64_t len;
    uint64_t sent_bytes;
    uint64_t elapsed_ns;
    int rc;
} TcpSendArg;

static void *tcp_send_worker(void *arg)
{
    TcpSendArg *a = arg;
    int fd = -1;
    struct sockaddr_in addr;
    uint8_t hdr[TCP_HDR_LEN];
    uint8_t *buf = NULL;
    uint8_t ack[4];
    size_t buf_sz = 256u * 1024u;
    uint64_t done = 0;
    uint64_t t0;
    int one = 1;

    a->rc = -1;
    buf = malloc(buf_sz);
    if (!buf) goto out;

    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("tcp socket");
        goto out;
    }
    enlarge_sockbuf(fd);
    (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (set_tos(fd, a->tos) != 0) goto out;

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(a->port);
    if (inet_aton(a->dst_ip, &addr.sin_addr) == 0) goto out;

    t0 = mono_ns();
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        perror("tcp connect");
        goto out;
    }
    put_u32(hdr + 0, RAW_MAGIC);
    put_u32(hdr + 4, (uint32_t)a->len);
    put_u64(hdr + 8, a->total_size);
    put_u64(hdr + 16, a->offset);
    if (send_all(fd, hdr, sizeof(hdr)) != 0) {
        perror("tcp send hdr");
        goto out;
    }
    while (done < a->len) {
        size_t chunk = a->len - done > buf_sz ? buf_sz : (size_t)(a->len - done);
        if (pread_all(a->file_fd, buf, chunk, (off_t)(a->offset + done)) != 0) {
            perror("pread");
            goto out;
        }
        if (send_all(fd, buf, chunk) != 0) {
            perror("tcp send");
            goto out;
        }
        done += chunk;
    }
    /* Wait for receiver's 4-byte DONE confirmation so completion time covers full RX. */
    if (recv_all(fd, ack, 4) != 0 || memcmp(ack, "DONE", 4) != 0) {
        fprintf(stderr, "raw-xfer: tcp ack failed on port %u\n", (unsigned)a->port);
        goto out;
    }
    a->elapsed_ns = mono_ns() - t0;
    a->sent_bytes = done;
    a->rc = 0;
out:
    if (fd >= 0) close(fd);
    free(buf);
    return NULL;
}

typedef struct {
    int listen_fd;
    int out_fd;
    pthread_mutex_t *mu;
    uint64_t *total_size_out;
    uint64_t *first_rx_ns;
    uint64_t recv_bytes;
    int rc;
} TcpRecvArg;

static void *tcp_recv_worker(void *arg)
{
    TcpRecvArg *a = arg;
    int cfd = -1;
    uint8_t hdr[TCP_HDR_LEN];
    uint8_t *buf = NULL;
    size_t buf_sz = 256u * 1024u;
    uint64_t len, total_size, offset, done = 0;

    a->rc = -1;
    buf = malloc(buf_sz);
    if (!buf) goto out;

    cfd = accept(a->listen_fd, NULL, NULL);
    if (cfd < 0) {
        perror("tcp accept");
        goto out;
    }
    enlarge_sockbuf(cfd);
    if (recv_all(cfd, hdr, sizeof(hdr)) != 0 || get_u32(hdr) != RAW_MAGIC) {
        fprintf(stderr, "raw-xfer: bad tcp header\n");
        goto out;
    }
    len = (uint64_t)get_u32(hdr + 4);
    total_size = get_u64(hdr + 8);
    offset = get_u64(hdr + 16);

    pthread_mutex_lock(a->mu);
    if (*a->first_rx_ns == 0) *a->first_rx_ns = mono_ns();
    if (*a->total_size_out == 0) *a->total_size_out = total_size;
    pthread_mutex_unlock(a->mu);

    while (done < len) {
        size_t want = len - done > buf_sz ? buf_sz : (size_t)(len - done);
        ssize_t r = recv(cfd, buf, want, 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            perror("tcp recv");
            goto out;
        }
        if (r == 0) {
            fprintf(stderr, "raw-xfer: tcp unexpected EOF\n");
            goto out;
        }
        if (pwrite_all(a->out_fd, buf, (size_t)r, (off_t)(offset + done)) != 0) {
            perror("pwrite");
            goto out;
        }
        done += (uint64_t)r;
    }
    (void)send_all(cfd, (const uint8_t *)"DONE", 4);
    a->recv_bytes = done;
    a->rc = 0;
out:
    if (cfd >= 0) close(cfd);
    free(buf);
    return NULL;
}

static int open_tcp_listen(const char *bind_ip, uint16_t port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    struct sockaddr_in addr;

    if (fd < 0) {
        perror("tcp listen socket");
        return -1;
    }
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    enlarge_sockbuf(fd);
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind_ip && inet_aton(bind_ip, &addr.sin_addr) == 0) {
        close(fd);
        return -1;
    }
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        perror("tcp bind");
        close(fd);
        return -1;
    }
    if (listen(fd, 4) != 0) {
        perror("tcp listen");
        close(fd);
        return -1;
    }
    return fd;
}

static int run_tcp_send(const char *path, const char *dst_ip, uint16_t port_a, uint16_t port_b,
                        int tos_a, int tos_b)
{
    int file_fd = open(path, O_RDONLY);
    struct stat st;
    uint64_t total_size, half;
    TcpSendArg a, b;
    pthread_t ta, tb;
    uint64_t t0, wall_ns;

    if (file_fd < 0) {
        perror("open input");
        return 1;
    }
    if (fstat(file_fd, &st) != 0 || st.st_size <= 0) {
        close(file_fd);
        fprintf(stderr, "raw-xfer: invalid file size\n");
        return 1;
    }
    total_size = (uint64_t)st.st_size;
    half = total_size / 2u;

    memset(&a, 0, sizeof(a));
    memset(&b, 0, sizeof(b));
    a.dst_ip = dst_ip; a.port = port_a; a.tos = tos_a; a.file_fd = file_fd;
    a.total_size = total_size; a.offset = 0; a.len = half;
    b.dst_ip = dst_ip; b.port = port_b; b.tos = tos_b; b.file_fd = file_fd;
    b.total_size = total_size; b.offset = half; b.len = total_size - half;

    t0 = mono_ns();
    pthread_create(&ta, NULL, tcp_send_worker, &a);
    pthread_create(&tb, NULL, tcp_send_worker, &b);
    pthread_join(ta, NULL);
    pthread_join(tb, NULL);
    wall_ns = mono_ns() - t0;
    close(file_fd);

    if (a.rc != 0 || b.rc != 0) {
        return 1;
    }
    fprintf(stderr,
            "raw-xfer: role=send proto=tcp ok=1 file_bytes=%" PRIu64
            " path0_bytes=%" PRIu64 " path1_bytes=%" PRIu64
            " path0_ms=%" PRIu64 " path1_ms=%" PRIu64
            " elapsed_ms=%" PRIu64 " goodput_mbps=%.2f\n",
            total_size, a.sent_bytes, b.sent_bytes,
            a.elapsed_ns / 1000000ull, b.elapsed_ns / 1000000ull,
            wall_ns / 1000000ull,
            wall_ns > 0 ? ((double)total_size * 8000.0 / (double)wall_ns) : 0.0);
    return 0;
}

static int run_tcp_recv(const char *out_path, const char *bind_ip, uint16_t port_a, uint16_t port_b)
{
    int lfa, lfb, out_fd;
    pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
    uint64_t total_size = 0, first_rx_ns = 0, wall_ns;
    TcpRecvArg a, b;
    pthread_t ta, tb;

    out_fd = open(out_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (out_fd < 0) {
        perror("open output");
        return 1;
    }
    lfa = open_tcp_listen(bind_ip, port_a);
    lfb = open_tcp_listen(bind_ip, port_b);
    if (lfa < 0 || lfb < 0) {
        if (lfa >= 0) close(lfa);
        if (lfb >= 0) close(lfb);
        close(out_fd);
        return 1;
    }
    memset(&a, 0, sizeof(a));
    memset(&b, 0, sizeof(b));
    a.listen_fd = lfa; a.out_fd = out_fd; a.mu = &mu;
    a.total_size_out = &total_size; a.first_rx_ns = &first_rx_ns;
    b.listen_fd = lfb; b.out_fd = out_fd; b.mu = &mu;
    b.total_size_out = &total_size; b.first_rx_ns = &first_rx_ns;

    fprintf(stderr, "raw-xfer: listening\n");
    pthread_create(&ta, NULL, tcp_recv_worker, &a);
    pthread_create(&tb, NULL, tcp_recv_worker, &b);
    pthread_join(ta, NULL);
    pthread_join(tb, NULL);
    wall_ns = first_rx_ns > 0 ? (mono_ns() - first_rx_ns) : 0;
    close(lfa);
    close(lfb);
    close(out_fd);

    if (a.rc != 0 || b.rc != 0) return 1;
    fprintf(stderr,
            "raw-xfer: role=recv proto=tcp ok=1 file_bytes=%" PRIu64
            " recv_bytes=%" PRIu64 " path0_bytes=%" PRIu64 " path1_bytes=%" PRIu64
            " delivery_pct=100.00 elapsed_ms=%" PRIu64 " goodput_mbps=%.2f\n",
            total_size, a.recv_bytes + b.recv_bytes, a.recv_bytes, b.recv_bytes,
            wall_ns / 1000000ull,
            wall_ns > 0 ? ((double)total_size * 8000.0 / (double)wall_ns) : 0.0);
    return 0;
}

/* ==================== UDP Dual-Path ==================== */

static void udp_pace(uint64_t *origin_ns, uint64_t *bytes_sent, size_t nbytes, int rate_mbps)
{
    uint64_t now, due;
    if (rate_mbps <= 0) return;
    now = mono_ns();
    if (*origin_ns == 0) *origin_ns = now;
    *bytes_sent += nbytes;
    due = *origin_ns + (*bytes_sent * 8000ull) / (uint64_t)rate_mbps;
    if (due > now + 1000000ull) {
        struct timespec ts;
        ts.tv_sec = (time_t)(due / 1000000000ull);
        ts.tv_nsec = (long)(due % 1000000000ull);
        while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL) == EINTR) {}
    }
}

static int run_udp_send(const char *path, const char *dst_ip, uint16_t port_a, uint16_t port_b,
                        int tos_a, int tos_b, int pkt_T, int rate_mbps)
{
    int file_fd = open(path, O_RDONLY);
    struct stat st;
    uint64_t total_size, seq = 0, off = 0;
    int fda = -1, fdb = -1;
    struct sockaddr_in addra, addrb;
    uint8_t *pkt = NULL;
    uint64_t origin_ns = 0, paced_bytes = 0, t0, wall_ns;
    uint64_t p0_pkts = 0, p1_pkts = 0, p0_bytes = 0, p1_bytes = 0;

    if (file_fd < 0) {
        perror("open input");
        return 1;
    }
    if (fstat(file_fd, &st) != 0 || st.st_size <= 0) {
        close(file_fd);
        return 1;
    }
    total_size = (uint64_t)st.st_size;
    pkt = malloc((size_t)UDP_HDR_LEN + (size_t)pkt_T);
    if (!pkt) {
        close(file_fd);
        return 1;
    }

    fda = socket(AF_INET, SOCK_DGRAM, 0);
    fdb = socket(AF_INET, SOCK_DGRAM, 0);
    if (fda < 0 || fdb < 0) {
        perror("udp socket");
        goto fail;
    }
    enlarge_sockbuf(fda);
    enlarge_sockbuf(fdb);
    set_tos(fda, tos_a);
    set_tos(fdb, tos_b);

    memset(&addra, 0, sizeof(addra));
    addra.sin_family = AF_INET;
    addra.sin_port = htons(port_a);
    inet_aton(dst_ip, &addra.sin_addr);

    memset(&addrb, 0, sizeof(addrb));
    addrb.sin_family = AF_INET;
    addrb.sin_port = htons(port_b);
    inet_aton(dst_ip, &addrb.sin_addr);

    t0 = mono_ns();
    while (off < total_size) {
        size_t chunk = (total_size - off) > (uint64_t)pkt_T ? (size_t)pkt_T : (size_t)(total_size - off);
        int is_b = (int)(seq & 1ull);
        int sfd = is_b ? fdb : fda;
        struct sockaddr_in *to = is_b ? &addrb : &addra;
        size_t wire_len = (size_t)UDP_HDR_LEN + chunk;

        put_u32(pkt + 0, RAW_MAGIC);
        put_u32(pkt + 4, RAW_DATA);
        put_u64(pkt + 8, total_size);
        put_u64(pkt + 16, off);
        if (pread_all(file_fd, pkt + UDP_HDR_LEN, chunk, (off_t)off) != 0) {
            perror("pread");
            goto fail;
        }
        udp_pace(&origin_ns, &paced_bytes, wire_len, rate_mbps);
        for (;;) {
            ssize_t w = sendto(sfd, pkt, wire_len, 0, (struct sockaddr *)to, sizeof(*to));
            if (w < 0 && errno == EINTR) continue;
            if (w < 0) {
                perror("udp sendto");
                goto fail;
            }
            break;
        }
        if (is_b) {
            p1_pkts++;
            p1_bytes += chunk;
        } else {
            p0_pkts++;
            p0_bytes += chunk;
        }
        off += chunk;
        seq++;
    }
    /* Send redundant END markers on both paths */
    for (int r = 0; r < 6; r++) {
        uint8_t endpkt[UDP_HDR_LEN];
        put_u32(endpkt + 0, RAW_MAGIC);
        put_u32(endpkt + 4, RAW_END);
        put_u64(endpkt + 8, total_size);
        put_u64(endpkt + 16, seq);
        (void)sendto(fda, endpkt, sizeof(endpkt), 0, (struct sockaddr *)&addra, sizeof(addra));
        (void)sendto(fdb, endpkt, sizeof(endpkt), 0, (struct sockaddr *)&addrb, sizeof(addrb));
        usleep(10000);
    }
    wall_ns = mono_ns() - t0;
    fprintf(stderr,
            "raw-xfer: role=send proto=udp ok=1 file_bytes=%" PRIu64
            " path0_pkts=%" PRIu64 " path1_pkts=%" PRIu64
            " path0_bytes=%" PRIu64 " path1_bytes=%" PRIu64
            " elapsed_ms=%" PRIu64 " tx_mbps=%.2f\n",
            total_size, p0_pkts, p1_pkts, p0_bytes, p1_bytes,
            wall_ns / 1000000ull,
            wall_ns > 0 ? ((double)total_size * 8000.0 / (double)wall_ns) : 0.0);
    close(fda);
    close(fdb);
    close(file_fd);
    free(pkt);
    return 0;
fail:
    if (fda >= 0) close(fda);
    if (fdb >= 0) close(fdb);
    close(file_fd);
    free(pkt);
    return 1;
}

static int open_udp_bind(const char *bind_ip, uint16_t port)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    int one = 1;
    struct sockaddr_in addr;

    if (fd < 0) return -1;
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    enlarge_sockbuf(fd);
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind_ip && inet_aton(bind_ip, &addr.sin_addr) == 0) {
        close(fd);
        return -1;
    }
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        perror("udp bind");
        close(fd);
        return -1;
    }
    return fd;
}

static int run_udp_recv(const char *out_path, const char *bind_ip, uint16_t port_a, uint16_t port_b,
                        int idle_sec)
{
    int fda = open_udp_bind(bind_ip, port_a);
    int fdb = open_udp_bind(bind_ip, port_b);
    int out_fd = open(out_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    uint8_t buf[65536];
    struct pollfd pfds[2];
    uint64_t total_size = 0, expect_pkts = 0;
    uint64_t recv_bytes = 0, p0_bytes = 0, p1_bytes = 0;
    uint64_t p0_pkts = 0, p1_pkts = 0;
    uint64_t first_rx_ns = 0, last_rx_ns = mono_ns(), end_rx_ns = 0;
    int end_mask = 0;
    int truncated = 0;

    if (fda < 0 || fdb < 0 || out_fd < 0) {
        if (fda >= 0) close(fda);
        if (fdb >= 0) close(fdb);
        if (out_fd >= 0) close(out_fd);
        return 1;
    }
    pfds[0].fd = fda; pfds[0].events = POLLIN;
    pfds[1].fd = fdb; pfds[1].events = POLLIN;

    fprintf(stderr, "raw-xfer: listening\n");
    for (;;) {
        int pr = poll(pfds, 2, 50);
        uint64_t now = mono_ns();
        if (pr > 0) {
            for (int k = 0; k < 2; k++) {
                if (!(pfds[k].revents & POLLIN)) continue;
                for (;;) {
                    ssize_t n = recv(pfds[k].fd, buf, sizeof(buf), MSG_DONTWAIT);
                    if (n < 0) {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        if (errno == EINTR) continue;
                        break;
                    }
                    if (n < UDP_HDR_LEN || get_u32(buf) != RAW_MAGIC) continue;
                    now = mono_ns();
                    if (first_rx_ns == 0) first_rx_ns = now;
                    last_rx_ns = now;
                    uint32_t type = get_u32(buf + 4);
                    uint64_t fsz = get_u64(buf + 8);
                    uint64_t v = get_u64(buf + 16);
                    if (total_size == 0 && fsz > 0) {
                        total_size = fsz;
                        if (!truncated) {
                            (void)ftruncate(out_fd, (off_t)total_size);
                            truncated = 1;
                        }
                    }
                    if (type == RAW_END) {
                        end_mask |= (1 << k);
                        if (v > expect_pkts) expect_pkts = v;
                        if (end_mask == 3 && end_rx_ns == 0) end_rx_ns = now;
                    } else if (type == RAW_DATA) {
                        size_t plen = (size_t)(n - UDP_HDR_LEN);
                        if (pwrite_all(out_fd, buf + UDP_HDR_LEN, plen, (off_t)v) != 0) {
                            perror("pwrite");
                        }
                        recv_bytes += plen;
                        if (k == 0) {
                            p0_pkts++;
                            p0_bytes += plen;
                        } else {
                            p1_pkts++;
                            p1_bytes += plen;
                        }
                    }
                }
            }
        }
        now = mono_ns();
        if (end_mask == 3 && now - last_rx_ns >= 300000000ull) {
            break;
        }
        if (first_rx_ns > 0 && end_mask != 0 && now - last_rx_ns >= 1500000000ull) {
            break;
        }
        if (idle_sec > 0 && now - last_rx_ns >= (uint64_t)idle_sec * 1000000000ull) {
            break;
        }
    }
    uint64_t wall_ns = (first_rx_ns > 0 && last_rx_ns >= first_rx_ns) ? (last_rx_ns - first_rx_ns) : 0;
    double pct = total_size > 0 ? (100.0 * (double)recv_bytes / (double)total_size) : 0.0;
    int complete = (total_size > 0 && recv_bytes == total_size);
    fprintf(stderr,
            "raw-xfer: role=recv proto=udp ok=%d file_bytes=%" PRIu64
            " recv_bytes=%" PRIu64 " path0_pkts=%" PRIu64 " path1_pkts=%" PRIu64
            " path0_bytes=%" PRIu64 " path1_bytes=%" PRIu64
            " expect_pkts=%" PRIu64 " delivery_pct=%.2f elapsed_ms=%" PRIu64
            " goodput_mbps=%.2f\n",
            complete, total_size, recv_bytes, p0_pkts, p1_pkts, p0_bytes, p1_bytes,
            expect_pkts, pct, wall_ns / 1000000ull,
            wall_ns > 0 ? ((double)recv_bytes * 8000.0 / (double)wall_ns) : 0.0);
    close(fda);
    close(fdb);
    close(out_fd);
    return 0;
}

int main(int argc, char **argv)
{
    const char *role = NULL;
    const char *proto = "tcp";
    const char *dst_ip = "10.255.0.16";
    const char *bind_ip = "0.0.0.0";
    const char *input = NULL;
    const char *output = NULL;
    uint16_t port_a = 19101;
    uint16_t port_b = 19102;
    int tos_a = 0x28;
    int tos_b = 0x30;
    int pkt_T = 1370;
    int rate_mbps = 0;
    int idle_sec = 20;

    for (int i = 1; i < argc; i++) {
        const char *a = argv[i];
        const char *v = (i + 1 < argc) ? argv[i + 1] : NULL;
        if (strcmp(a, "--role") == 0 && v) { role = v; i++; }
        else if (strcmp(a, "--proto") == 0 && v) { proto = v; i++; }
        else if (strcmp(a, "--dst") == 0 && v) { dst_ip = v; i++; }
        else if (strcmp(a, "--bind") == 0 && v) { bind_ip = v; i++; }
        else if (strcmp(a, "--input") == 0 && v) { input = v; i++; }
        else if (strcmp(a, "--output") == 0 && v) { output = v; i++; }
        else if (strcmp(a, "--port-a") == 0 && v) { port_a = (uint16_t)strtoul(v, NULL, 0); i++; }
        else if (strcmp(a, "--port-b") == 0 && v) { port_b = (uint16_t)strtoul(v, NULL, 0); i++; }
        else if (strcmp(a, "--tos-a") == 0 && v) { tos_a = (int)strtol(v, NULL, 0); i++; }
        else if (strcmp(a, "--tos-b") == 0 && v) { tos_b = (int)strtol(v, NULL, 0); i++; }
        else if (strcmp(a, "--t") == 0 && v) { pkt_T = (int)strtol(v, NULL, 0); i++; }
        else if (strcmp(a, "--rate-mbps") == 0 && v) { rate_mbps = (int)strtol(v, NULL, 0); i++; }
        else if (strcmp(a, "--idle-sec") == 0 && v) { idle_sec = (int)strtol(v, NULL, 0); i++; }
    }
    setvbuf(stderr, NULL, _IOLBF, 0);
    if (!role) {
        fprintf(stderr, "usage: raw_dscp_xfer --role send|recv --proto tcp|udp [opts]\n");
        return 1;
    }
    if (strcmp(proto, "tcp") == 0) {
        if (strcmp(role, "send") == 0) {
            if (!input) return 1;
            return run_tcp_send(input, dst_ip, port_a, port_b, tos_a, tos_b);
        }
        if (strcmp(role, "recv") == 0) {
            if (!output) return 1;
            return run_tcp_recv(output, bind_ip, port_a, port_b);
        }
    } else if (strcmp(proto, "udp") == 0) {
        if (strcmp(role, "send") == 0) {
            if (!input) return 1;
            return run_udp_send(input, dst_ip, port_a, port_b, tos_a, tos_b, pkt_T, rate_mbps);
        }
        if (strcmp(role, "recv") == 0) {
            if (!output) return 1;
            return run_udp_recv(output, bind_ip, port_a, port_b, idle_sec);
        }
    }
    return 1;
}
