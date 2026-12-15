#include "bats_mp_internal.h"

/* 未完成的 generation 超过这个数就先译最老的。22 个 batch 一代大约 250KB，
   32 代约 8MB。目的端等待两倍 reorder-ms；10ms 时等 20ms，32 代能盖住
   2 Gbit/s 以上，由等待时间关代，而不是这个上限。 */
#define DEST_INFLIGHT_CAP 512
#define GEN_FILLING 1
#define GEN_QUEUED 2
#define GEN_DECODING 3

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

int run_dest(int fd, const char *path, int K, int T, uint64_t seed, int reorder_ms,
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
