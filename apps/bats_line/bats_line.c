/*
 * BATS 四跳线网：源 → 中继1 → 中继2 → 目的。
 *
 * 跑的是 ../bats 的 bats_encode / bats_recode / bats_decode，不是
 * wire_relay --bats-recoder identity（那只是 RS 代的单位阵乘法）。
 *
 * 原理与内存仿真一致：
 *   每个 batch 从 Ψ 抽度数，选 d 个源包，乘 d×M 的 G。G 不进包。
 *   源发出的第 j 个包，系数是 I_M 的第 j 列，载荷是 (BG) 的第 j 列。
 *   中继只混合同一个 (flow_id, generation, batch_id) 里已经收到的包；
 *   没收齐也 recode，一个都没收到就不发。系数和载荷乘同一组随机系数。
 *   同一跳、同一条流上的 recode_state 跨 batch 保持。目的端不 recode，
 *   用同一个 code_seed 和 batch_id 复原 G，再 BP，解不动再 inactivation。
 *
 * 一个 generation 是 K 个长 T 的源包。文件按这个切，最后一块用 0 补齐。
 * batch_id 在每个 generation 内从 0 重新编号；中继和目的用 flow_id 和 generation 分开。
 *
 * UDP 只多了传输需要的头：flow_id、generation、batch_id、8 字节系数、T 字节载荷。
 * 每个 DATA 都带上 file_size、K、batch 数和 generation 数。
 * 同一代里按包序号交错发送：先发每个 batch 的第 0 个包，再发第 1 个。
 * 连续丢包因此打进不同的 batch，而不是打穿同一个 batch。
 * 中继收齐一个 batch 就 bats_recode 并转发。收包、重编码、发送各是一个线程，
 * 并分别绑在三个核上。缺包的 batch 在看到更新的 generation 之后，再留
 * reorder-ms 等晚到的包，然后才重编码。目的端对缺包的 generation 同样等。
 * 收齐的 generation 立即译。一直等不到的，空闲达到 idle-sec 再译。
 * 一代的缓冲在第一个包到达时分配，译完释放。各代并行译。
 * 丢包只作用在 DATA 上，发生在 sendmmsg 之前。END 不丢。
 *
 * --nack：平时只发 --batches 个 batch。包头里的 batch 数多留 6 个空号。
 * 目的端在这一代安静之后先试译，译不动就沿反向发一个 NACK，一次要 2 个
 * 新 batch，5ms 后再要一次。中继只把 NACK 交回上一跳。新 batch 只能由源
 * 用文件和同一个 seed 编出来，中继手里的混合包编不出新的 batch_id。
 *
 * 度数：源和目的启动时若工作目录有 psi_network.txt 就装上它，否则用 psi_line.h。
 * 目的端加 --fit-psi，这一轮仍用测量前的度数；跑完按目的端秩分布写出新的
 * psi_network.txt。把该文件放到源的工作目录后再跑，两端才一起换上新度数。
 */

#include "bats_line_internal.h"

/* --copy：仍按 generation/batch 走同一条四跳，三步都改成 memcpy。
   再加 --add1 时，encode 每个载荷字节加 1，中继仍拷贝，decode 减 1。 */
int line_copy;
int line_add1;
int line_fit_psi;
int line_nack;
struct sockaddr_in line_prev;
int line_have_prev;
struct sockaddr_in line_nack_listen;
int line_have_nack_listen;
const char *line_fit_path;
const char *line_psi_path;

static void usage(void)
{
    fprintf(stderr,
            "用法: bats_line --role source|relay|dest [选项]\n"
            "  --next HOST:PORT     下一跳（source、relay）\n"
            "  --next2 HOST:PORT    中继的第二目的。要和 --split-flow 一起用\n"
            "  --split-flow N       flow_id >= N 的包发往 --next2，其余发往 --next\n"
            "  --listen PORT        监听端口（relay、dest）\n"
            "  --bind ADDR          绑定 IPv4，默认 0.0.0.0\n"
            "  --input PATH         源文件\n"
            "  --output PATH        目的文件。flow 0 写这个路径，其余写 PATH.<flow_id>\n"
            "  --flow-id N          源的第一条流编号，默认 0\n"
            "  --flows N            源同时发出 N 条流，按 batch 交错。中继和目的要等齐 N 条。1..1024，默认 1\n"
            "  --workers N          源的编码线程或目的的译码线程，0 表示按 CPU 数，最大 32。中继固定为收、算、发三个线程\n"
            "  --k N                每个 generation 的源包数（默认 128）\n"
            "  --t N                每个源包字节数（默认 4096）\n"
            "  --seed N             源和目的共用的 code_seed\n"
            "  --recode-seed N      这一跳的 recode_state 初值（默认 1）\n"
            "  --batches N          每个 generation 的 batch 数，0 表示按优化后的度数分布取值\n"
            "  --loss-percent N     发送 DATA 前丢包，0..100\n"
            "  --loss-seed N\n"
            "  --rate-mbps N        0 表示不限速\n"
            "  --reorder-ms N       看到更新的 generation 后，缺包的 batch 再留 N 毫秒\n"
            "  --gso-off            每个 UDP 包单独送出，方便链路上的 tc 按包丢\n"
            "  --idle-sec N         空闲这么久仍缺包就 recode 或译码；一直等不到 END 也在这时失败\n"
            "  --copy               不调用 encode/recode/decode，载荷按符号 memcpy\n"
            "  --add1               和 --copy 一起用：encode 每字节加 1，decode 减 1，中继仍拷贝\n"
            "  --psi PATH           源和目的装入这份度数；不给则有 psi_network.txt 就用它，否则用 psi_line.h\n"
            "  --fit-psi [PATH]     只在目的端：按本轮目的端秩分布写出度数，默认 psi_network.txt\n"
            "  --nack               先按 --batches 发，译不动再向 --prev 要新的 batch\n"
            "  --prev HOST:PORT     NACK 发往上一跳\n"
            "  --nack-listen IP:PORT 中继在面向下游的地址上收 NACK\n");
}

int main(int argc, char **argv)
{
    const char *role = NULL;
    const char *bind_ip = NULL;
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
    tx.gso_off = gso_off;
    tx.loss_percent = (int)loss_percent;
    tx.loss_state = loss_seed ? loss_seed : 1;
    tx.rate_mbps = (int)rate_mbps;

    if (next2 != NULL || split_flow != 0) {
        if (strcmp(role, "relay") != 0) {
            die("--next2 和 --split-flow 只在中继上使用");
        }
    }
    if (strcmp(role, "source") == 0) {
        if (input == NULL || next == NULL) {
            die("source 需要 --input 和 --next");
        }
        if (parse_hostport(next, &tx.next) != 0) {
            die("--next 应为 IPv4:PORT");
        }
        if (line_nack && listen_port == 0) {
            die("source 的 --nack 需要 --listen，用来接补发请求");
        }
        fd = open_udp(bind_ip, (uint16_t)listen_port, bind_ip != NULL || listen_port != 0);
        tx.fd = fd;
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
            die("--next2 和 --split-flow 要一起给出");
        }
        if (next2 != NULL) {
            if (parse_hostport(next2, &tx.next2) != 0) {
                die("--next2 应为 IPv4:PORT");
            }
            tx.have_next2 = 1;
            tx.split_flow = split_flow;
        }
        fd = open_udp(bind_ip, (uint16_t)listen_port, 1);
        /* 发送用另一只套接字。同一只上阻塞 send 会占着套接字锁，收包线程读不到。 */
        tx.fd = open_udp(bind_ip, 0, bind_ip != NULL);
        fprintf(stderr,
                "bats-line: role=relay recode_seed=%" PRIu64 " loss=%u%% split_flow=%u\n",
                recode_seed, loss_percent, tx.split_flow);
        return run_relay(fd, &tx, recode_seed, (int)reorder_ms, (int)idle_sec, (int)T,
                         (int)n_flows);
    }
    if (strcmp(role, "dest") == 0) {
        if (listen_port == 0 || output == NULL) {
            die("dest 需要 --listen 和 --output");
        }
        fd = open_udp(bind_ip, (uint16_t)listen_port, 1);
        fprintf(stderr, "bats-line: role=dest api=bats_decode K=%u T=%u flows=%u\n", K, T,
                n_flows);
        return run_dest(fd, output, (int)K, (int)T, seed, (int)reorder_ms, (int)idle_sec,
                        (int)n_flows, (int)n_workers);
    }
    usage();
    return 1;
}
