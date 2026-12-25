# Sharding & Consistent Hashing Benchmark Report

- **Workload**: `500000` keys / requests across `16` nodes
- **Ring Config**: `vnodes = 150`, Bounded-Load capacity factor `c = 1.25`
- **Skew Model**: Zipfian `s = 1.10` over `10000` distinct keys + 30% single viral hot-key spike

## 1. Topology Churn (Key Movement on Resize)

Theoretical optimal movement: **6.25%** on 1-node failure (`16 -> 15`) and **5.88%** on 1-node add (`16 -> 17`).

| Router | 1-Node Fail (16 -> 15) | Keys Moved | 1-Node Add (16 -> 17) | Keys Moved | Throughput (M ops/s) |
|---|---:|---:|---:|---:|---:|
| Modulo (hash % N) | 93.79% | 468954 | 94.05% | 470264 | 92.48 |
| Consistent Hash Ring (v=150) | 6.37% | 31860 | 6.33% | 31634 | 46.07 |
| Bounded-Load Ring (c=1.25) | 6.37% | 31860 | 6.33% | 31634 | 32.79 |
| Rendezvous (HRW) | 6.19% | 30971 | 5.86% | 29280 | 18.13 |

## 2. Load Balance: Uniform vs. Zipfian (`s = 1.1`) vs. 30% Viral Hot-Key Spike

| Router | Uniform Max/Mean | Uniform CV | Zipf (`s=1.1`) Max/Mean | Zipf Max Shard | 30% Spike Max/Mean | Spike Max Shard |
|---|---:|---:|---:|---:|---:|---:|
| Modulo (hash % N) | 1.006x | 0.40% | 4.344x | 135747 | 5.495x | 171707 |
| Consistent Hash Ring (v=150) | 1.246x | 10.04% | 2.994x | 93548 | 5.566x | 173949 |
| Bounded-Load Ring (c=1.25) | 1.245x | 10.02% | 1.250x | 39063 | 1.250x | 39063 |
| Rendezvous (HRW) | 1.017x | 0.74% | 3.554x | 111063 | 5.513x | 172267 |

## 3. Weighted Node Heterogeneity (12x `1x` Nodes + 4x `2x` Nodes)

Ideal traffic share: `5.00%` per `1x` node, `10.00%` per `2x` node (`2.00x` ratio).

| Router | Avg `1x` Node Share | Avg `2x` Node Share | Observed `2x / 1x` Ratio |
|---|---:|---:|---:|
| Modulo (hash % N) | 5.00% | 10.00% | 2.000x |
| Consistent Hash Ring (v=150) | 4.92% | 10.24% | 2.081x |
| Rendezvous (HRW) | 4.99% | 10.04% | 2.012x |
| Bounded-Load Ring (c=1.25) | 4.92% | 10.24% | 2.081x |

## 4. Zero-Downtime Live Dual-Write Rebalance Verification

| Transition | Initial Keys | Keys Migrated | Movement % | Live Writes | Oracle Reads Checked | Dropped Writes | Stale Reads | Version-Guard Saves |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Scale-Out (16 -> 17) | 25000 | 1547 | 6.19% | 1725 | 26850 | 0 | 0 | 311 |
| Graceful Drain (17 -> 16) | 25125 | 1749 | 6.96% | 1725 | 26975 | 0 | 0 | 353 |
