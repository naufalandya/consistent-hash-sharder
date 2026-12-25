# consistent-hash-sharder

Pure-Rust (`std`-only, zero external dependencies) library and benchmark harness for Bounded-Load Consistent Hashing, Rendezvous (HRW) routing, and zero-downtime live shard rebalancing.

## The Problem

Distributed caches, state stores, and request routers (Memcached, Redis clusters, CDN origin shields, real-time messaging routers at Vimeo and Discord scale) routinely fail in two predictable ways:

1. **Cache-Miss Avalanches on Resize**: Naive `hash(key) % N` partitioning remaps `~(N - 1) / N` of the entire keyspace whenever a single node joins or fails (`93.8%` on a 16-node cluster). A single dead cache node triggers a simultaneous backend thundering herd.
2. **Hot-Shard Meltdowns under Zipfian Skew**: Standard consistent hashing solves topology churn (`~1/N` key movement), but it cannot stop a single viral key (a breaking news post, celebrity profile, or live event room) from hammering one shard with `3x–6x` mean traffic until that shard OOMs or times out and cascades failures across the ring.
3. **Inconsistent Live Rebalances**: Adding capacity (`N -> N + 1`) or draining a node (`N -> N - 1`) without coordinated dual-writes and version-guarded backfills drops in-flight updates or serves stale reads during cutover.

`consistent-hash-sharder` implements four shard routers behind a single `ShardRouter` trait alongside a version-guarded dual-write rebalancer so you can benchmark, verify, and deploy the exact routing and migration strategy your workload requires.

## Algorithms & Architecture

### Routing Algorithms (`src/routers.rs`)

| Algorithm | Lookup Time | Ring Memory | Resize Churn (`16 -> 15`) | Skew Protection | Weighted Nodes |
|---|---|---|---|---|---|
| `ModuloRouter` | `O(1)` / `O(log N)` | `O(N)` | `~93.8%` (catastrophic) | None | Exact prefix slots |
| `ConsistentHashRing` | `O(log(N * V))` | `O(N * V)` | `~6.25%` (`1/N`) | None | `weight * vnodes` |
| `BoundedLoadRouter` | `O(log(N * V))` amortized | `O(N * V)` | `~6.25%` (`1/N`) | Strict cap `ceil(c * L * w_i / W)` | Weighted ring + weighted cap |
| `RendezvousRouter` (HRW) | `O(N)` | `O(N)` (zero ring) | `~6.25%` (exact `1/N`) | None | Exact `w_i / -ln(u_i)` |

- **Deterministic Hashing (`src/hash.rs`)**: Pure-Rust `SipHash-2-4` (verified against the Aumasson & Bernstein reference test vector), `SplitMix64`, and `MurmurHash3` `fmix64` avalanche mixers eliminate sequential key clustering across platforms.
- **Google Bounded-Load Consistent Hashing (`BoundedLoadRouter`)**: Implements Mirrokni, Thorup, and Zadimoghaddam's bounded-load rule (`c = 1.25` default). Whenever a shard reaches `cap(i) = ceil(c * (total_load + 1) * weight(i) / total_weight)`, hot traffic spills clockwise to the next distinct physical node strictly below capacity.

### Zero-Downtime Live Shard Rebalancer (`src/rebalancer.rs`)

```text
  ┌────────┐   begin_rebalance()   ┌───────────────────┐   backfill done   ┌─────────────┐
  │ Stable │ ────────────────────▶ │ DualWriteBackfill │ ────────────────▶ │ CutoverRead │
  └────────┘                       └───────────────────┘                   └─────────────┘
      ▲                              • Writes: old + new                     • Writes: old + new
      │                              • Reads:  old                           • Reads:  new
      │                              • Version-guarded backfill              • Instant rollback safe
      │                                                                            │
      │ finalize()                                                 begin_cleanup() │
      │                                                                            ▼
      └────────────────────────────── CleanupOld ◀─────────────────────────────────┘
                                        • Writes & Reads: new only
                                        • Batched deletion of obsolete old-owner keys
```

Because backfill upserts are version-guarded (`incoming.version > existing.version`), background copies never clobber newer concurrent dual-writes.

## Measured 500K-Key Benchmark Results

Measured with `cargo run --release -- benchmark --keys 500000 --nodes 16 --vnodes 150 --load-factor 1.25` (Rust `1.100.1`, Windows x86\_64). Full artifacts are saved in [`reports/sharding_benchmark_report.md`](reports/sharding_benchmark_report.md) and [`reports/sharding_benchmark_report.json`](reports/sharding_benchmark_report.json).

### 1. Topology Churn & Single-Thread Throughput (500,000 Keys, 16 Nodes)

Theoretical optimal movement: **6.25%** on `16 -> 15` failure and **5.88%** on `16 -> 17` addition.

| Router | 1-Node Fail (`16 -> 15`) | Keys Moved | 1-Node Add (`16 -> 17`) | Keys Moved | Throughput (M ops/s) |
|---|---:|---:|---:|---:|---:|
| Modulo (`hash % N`) | 93.79% | 468,954 | 94.05% | 470,264 | 92.48 |
| Consistent Hash Ring (`v=150`) | 6.37% | 31,860 | 6.33% | 31,634 | 46.07 |
| Bounded-Load Ring (`c=1.25`) | 6.37% | 31,860 | 6.33% | 31,634 | 32.79 |
| Rendezvous (HRW) | 6.19% | 30,971 | 5.86% | 29,280 | 18.13 |

### 2. Load Balance: Uniform vs. Zipfian (`s = 1.1`) vs. 30% Single Viral Key Spike

Mean load per shard: `31,250` requests (`500,000 / 16`). Strict `c = 1.25` cap: `39,063` requests.

| Router | Uniform Max/Mean | Uniform CV | Zipf (`s=1.1`) Max/Mean | Zipf Max Shard | 30% Spike Max/Mean | Spike Max Shard |
|---|---:|---:|---:|---:|---:|---:|
| Modulo (`hash % N`) | 1.006x | 0.40% | 4.344x | 135,747 | 5.495x | 171,707 |
| Consistent Hash Ring (`v=150`) | 1.246x | 10.04% | 2.994x | 93,548 | 5.566x | 173,949 |
| **Bounded-Load Ring (`c=1.25`)** | **1.245x** | **10.02%** | **1.250x** | **39,063** | **1.250x** | **39,063** |
| Rendezvous (HRW) | 1.017x | 0.74% | 3.554x | 111,063 | 5.513x | 172,267 |

### 3. Weighted Node Heterogeneity (12x `1x` Nodes + 4x `2x` Nodes)

| Router | Avg `1x` Node Share | Avg `2x` Node Share | Observed `2x / 1x` Ratio |
|---|---:|---:|---:|
| Modulo (`hash % N`) | 5.00% | 10.00% | 2.000x |
| Consistent Hash Ring (`v=150`) | 4.92% | 10.24% | 2.081x |
| Rendezvous (HRW) | 4.99% | 10.04% | 2.012x |
| Bounded-Load Ring (`c=1.25`) | 4.92% | 10.24% | 2.081x |

### 4. Zero-Downtime Live Dual-Write Rebalance Verification

| Transition | Initial Keys | Keys Migrated | Movement % | Live Writes | Oracle Reads Verified | Dropped Writes | Stale Reads | Version-Guard Saves |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Scale-Out (`16 -> 17`) | 25,000 | 1,547 | 6.19% | 1,725 | 26,850 | **0** | **0** | 311 |
| Graceful Drain (`17 -> 16`) | 25,125 | 1,749 | 6.96% | 1,725 | 26,975 | **0** | **0** | 353 |

## Quickstart

### Run Benchmarks & Rebalance Demo

```bash
# Run the full 500K-key / 16-node comparative benchmark and write reports/
cargo run --release -- benchmark --keys 500000 --nodes 16 --vnodes 150 --load-factor 1.25

# Run the live dual-write rebalance consistency demo (scale-out + graceful drain)
cargo run --release -- rebalance-demo --keys 25000 --nodes 16
```

### Library Usage

```rust
use consistent_hash_sharder::rebalancer::LiveShardCluster;
use consistent_hash_sharder::routers::{
    BoundedLoadRouter, ConsistentHashRing, NodeSpec, ShardRouter, uniform_nodes,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Bounded-Load routing with strict 1.25x hot-shard protection
    let mut router = BoundedLoadRouter::with_defaults(uniform_nodes(16))?;
    let shard = router.route_and_record(b"viral:post:9001")?.to_owned();
    // ... serve request on `shard` ...
    router.release_load(&shard)?;

    // 2. Zero-downtime live scale-out (16 -> 17)
    let mut cluster = LiveShardCluster::new(ConsistentHashRing::with_default_vnodes(uniform_nodes(16))?);
    cluster.write("session:42", "active")?;
    let _plan = cluster.begin_scale_out(NodeSpec::uniform("shard-16")?)?;
    cluster.backfill_batch(cluster.backfill_remaining())?;
    cluster.cutover_reads()?;
    cluster.begin_cleanup()?;
    cluster.cleanup_batch(cluster.cleanup_remaining())?;
    cluster.finalize()?;
    Ok(())
}
```

### Verification & Lints

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
cargo test --doc
```

## Documentation & Security

- **[Architecture Guide](docs/ARCHITECTURE.md)** — Module layering, bounded-load and HRW invariants, complexity trade-offs, and rollback semantics.
- **[Security Policy](SECURITY.md)** — Supported versions, hash-flooding guidance (`SipHash-2-4` vs. `hash_bytes`), and vulnerability disclosure.

## Project Layout

```text
consistent-hash-sharder/
├── Cargo.toml
├── LICENSE
├── README.md
├── SECURITY.md
├── docs/
│   └── ARCHITECTURE.md          # Layering diagram, invariants, complexity & rollback semantics
├── .github/workflows/ci.yml
├── src/
│   ├── lib.rs                   # Public API, doctest, #![forbid(unsafe_code)], zero unwrap()/expect()
│   ├── error.rs                 # Unified ShardError type
│   ├── hash.rs                  # Pure-Rust SipHash-2-4, SplitMix64, Murmur3 fmix64, DeterministicRng
│   ├── routers.rs               # Modulo, ConsistentHashRing, BoundedLoadRouter, RendezvousRouter
│   ├── rebalancer.rs            # Minimal MigrationPlan + Dual-Write Migration State Machine
│   ├── skew.rs                  # Zipfian (s=1.1), viral spike generators & LoadStats
│   ├── benchmark.rs             # 500K-key benchmark suite & Markdown/JSON report writers
│   └── main.rs                  # CLI (`benchmark`, `rebalance-demo`)
├── tests/
│   ├── sharding_tests.rs        # Routing, skew, weighted heterogeneity & live rebalance tests
│   └── architecture_tests.rs    # Layering, purity, zero-unsafe, and zero-panic boundary checks
└── reports/
    ├── sharding_benchmark_report.md
    └── sharding_benchmark_report.json
```

## License

MIT — see [LICENSE](LICENSE).
