#include "bats_mp_internal.h"

#define RELAY_SLOTS 2048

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

int run_relay(int fd, Tx *tx, uint64_t recode_seed, int reorder_ms, int idle_sec,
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
