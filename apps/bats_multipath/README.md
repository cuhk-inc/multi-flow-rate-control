# `bats_multipath` — BATS Dual-Path (1 -> 16) on 4x4 VM Mesh

Standalone dual-path BATS implementation built alongside (and without modifying) `apps/bats_line/bats_line.c`.

## Topology (`m3001` -> `m3016`, Two Disjoint 6-Hop Paths)

- **Path A (XY, 5 relays / 6 hops)**:
  `m3001 (10.1.1.1)` -> `m3002 (10.1.1.3 / 10.1.2.1)` -> `m3003 (10.1.2.3 / 10.1.3.1)` -> `m3004 (10.1.3.3 / 10.1.4.1)` -> `m3008 (10.1.4.2 / 10.2.4.1)` -> `m3012 (10.2.4.2 / 10.3.4.1)` -> `m3016 (10.3.4.2 on enp6s20)`
- **Path B (YX, 5 relays / 6 hops)**:
  `m3001 (10.1.1.1)` -> `m3005 (10.1.1.2 / 10.2.1.1)` -> `m3009 (10.2.1.2 / 10.3.1.1)` -> `m3013 (10.3.1.2 / 10.4.1.1)` -> `m3014 (10.4.1.3 / 10.4.2.1)` -> `m3015 (10.4.2.3 / 10.4.3.1)` -> `m3016 (10.4.3.3 on enp6s21)`

Every intermediate VM runs real `bats_recode` hop-by-hop; `m3001` runs `bats_encode` and `m3016` runs `bats_decode`.

## Key Differences from Linear `bats_line`

1. **Dual-path source striping (`--next`, `--next2`, `--split-mode batch|flow`)**:
   - Default `batch` mode sends even `batch_id`s along Path A and odd `batch_id`s along Path B, keeping all 8 packets of each batch on the same path so every relay recodes full-rank batches, while interleaving packet index `j` across both paths concurrently.
   - `flow` mode assigns even `flow_id`s to Path A and odd `flow_id`s to Path B.
2. **Multi-NIC relay TX binding (`--tx-bind`)**:
   - `--bind` binds only the RX socket; the TX socket stays unbound unless `--tx-bind` is explicitly passed, so the Linux routing table picks the right outbound NIC (`enp6s19`) on every relay VM.
3. **Per-path batch accounting & dual-path END convergence (`--paths`, `--path-id`)**:
   - Each relay knows its half of batches (`relay_expected_batches`) instead of mistaking the other path's batches for missing/empty batches.
   - `m3016` tracks `END` arrival from both paths (`end_path_mask`) before marking a flow ended.
4. **6-hop depth & fast tail flush (`--relays 5`, `--end-flush-ms 150`)**:
   - Timeouts and destination reorder windows scale with `--relays`, and relays flush remaining partial batches quickly after receiving `END` instead of stalling `5 * idle-sec`.
5. **1.2 GiB VM memory budget (`--ring-mb 32`)**:
   - Configurable ring buffer size defaults to 32 MiB (64 MiB per relay vs 256 MiB in `bats_line`).

## Quick Start

From the repo root (requires SSH access to `be0` and `m3001`–`m3016`):

```bash
# Lossless dual-path single-flow (default batch-level split across Path A & Path B)
python3 scripts/local/run_bats_mesh_1_16.py

# 5% per-hop loss across both 6-hop paths
BATS_LOSS=5 BATS_BYTES=524288 python3 scripts/local/run_bats_mesh_1_16.py

# Multi-flow batch-split or flow-split
BATS_FLOWS=4 BATS_BYTES=524288 python3 scripts/local/run_bats_mesh_1_16.py
BATS_SPLIT_MODE=flow BATS_FLOWS=2 BATS_BYTES=524288 python3 scripts/local/run_bats_mesh_1_16.py
```
