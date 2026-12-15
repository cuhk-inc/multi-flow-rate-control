#include "bats_line_internal.h"
#include "psi_line.h"

static int file_exists(const char *path)
{
    FILE *f = fopen(path, "rb");

    if (f == NULL) {
        return 0;
    }
    fclose(f);
    return 1;
}

void install_line_psi(const char *explicit_path)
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

    if (K < 1) {
        return 0;
    }
    p = (K * 2 + 97) / 98;
    if (p < 1) {
        p = 1;
    }
    return p;
}

int precode_k(int K)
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
void precode_apply(uint8_t *block, int K, int T, uint64_t seed)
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

int precode_matches(const uint8_t *block, int K, int T, uint64_t seed)
{
    int P = precode_parity_count(K);
    uint8_t *tmp = malloc((size_t)P * (size_t)T);
    int p;
    int ok = 1;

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

uint32_t batches_line(int K, int loss_percent)
{
    int n;

    /* 优化后的 Ψ 在 K=128、两跳、0% 和 5% 丢包下 18 个 batch 就能还原。
       预编码后大约按每个中间包 0.15 个 batch，K=131 得到 20。
       源和两台中继各丢一次时，20 个 batch 在 6000 代里仍有 3 代失活方程组解不开。
       丢包打开后再留 4 个 batch。0% 仍用 20，不增加零丢包的线上开销。 */
    n = (K * 19 + 127) / 128;
    if (n < 8) {
        n = 8;
    }
    if (loss_percent > 0) {
        n += 4;
    }
    return (uint32_t)n;
}
