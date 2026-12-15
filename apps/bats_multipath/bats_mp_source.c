#include "bats_mp_internal.h"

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

int run_source(const char *path, Tx *tx, int K, int T, uint64_t seed,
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
