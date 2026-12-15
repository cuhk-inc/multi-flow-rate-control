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

#include "bats_mp_internal.h"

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

/* 多路径 / 6 跳 / 小内存 VM 运行参数 */
int mp_n_paths = 1;
int mp_path_id = 0;
int mp_split_mode = SPLIT_BATCH;
int mp_relays = 5;
int mp_end_flush_ms = 150;
size_t mp_ring_bytes = 32u * 1024u * 1024u;
int mp_tos_a = -1;
int mp_tos_b = -1;
int mp_no_precode = 0;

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
