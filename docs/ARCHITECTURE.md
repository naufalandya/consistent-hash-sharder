# Architecture — `consistent-hash-sharder`

This document describes the module layering, routing and rebalancing invariants, complexity trade-offs, and failure/rollback semantics of `consistent-hash-sharder`.

## Module Layering

`consistent-hash-sharder` enforces a strict acyclic five-layer dependency hierarchy in pure Rust `std` with zero external crates and `#![forbid(unsafe_code)]`. All hashing, routing, skew math, and live migration state transitions are pure in-memory modules free of filesystem, clock, or CLI dependencies.

```mermaid
flowchart TD
    subgraph L4["Layer 4 — CLI Binary Adapter"]
        MAIN["src/main.rs (CLI parsing, stdout/stderr)"]
    end

    subgraph L3["Layer 3 — Benchmark & Reporting Layer"]
        BENCH["src/benchmark.rs (500K-key Harness, Markdown/JSON Writers)"]
    end

    subgraph L2["Layer 2 — Live Migration Engine (Pure In-Memory)"]
        REBAL["src/rebalancer.rs (MigrationPlan, LiveShardCluster, Dual-Write FSM)"]
    end

    subgraph L1["Layer 1 — Core Algorithms & Workload Math (Pure In-Memory)"]
        ROUTERS["src/routers.rs (ShardRouter, Modulo, Ring, BoundedLoad, Rendezvous)"]
        SKEW["src/skew.rs (ZipfGenerator, HotKeySpikeGenerator, LoadStats)"]
    end

    subgraph L0["Layer 0 — Pure Primitives & Errors (Zero I/O, Zero Crate Deps)"]
        HASH["src/hash.rs (SipHash-2-4, SplitMix64, fmix64, DeterministicRng)"]
        ERR["src/error.rs (ShardError)"]
    end

    MAIN --> BENCH
    MAIN --> REBAL
    MAIN --> ROUTERS
    BENCH --> REBAL
    BENCH --> ROUTERS
    BENCH --> SKEW
    BENCH --> ERR
    REBAL --> ROUTERS
    REBAL --> ERR
    ROUTERS --> HASH
    ROUTERS --> ERR
    SKEW --> HASH
    SKEW --> ERR
```

Boundary discipline is continuously verified by [`tests/architecture_tests.rs`](../tests/architecture_tests.rs):
- **Layer 0** (`error`, `hash`) has zero internal crate dependencies and zero I/O.
- **Layer 1** (`routers`, `skew`) depends strictly on `error` and `hash`; `routers` and `skew` never depend on each other or on upper layers.
- **Layer 2** (`rebalancer`) is generic over `ShardRouter` and stays 100% pure in-memory (no `std::fs`, `std::time`, or CLI dependencies).
- **Layer 3** (`benchmark`) isolates timing (`std::time::Instant`) and report file generation (`std::fs`).
- **Layer 4** (`main`) handles CLI flag parsing and terminal I/O exclusively.

## Core Invariants

### 1. Cross-Platform Determinism (`src/hash.rs`)

All routers avoid `std::collections::hash_map::DefaultHasher` (whose seed and algorithm are intentionally unstable across runs and Rust versions). Instead, `src/hash.rs` provides fixed-seed deterministic 64-bit hashers (`hash_bytes`, `siphash24`, `splitmix64`, `murmur3_fmix64`) guaranteeing identical routing tables across architectures, operating systems, and Rust releases.

### 2. Router Contracts (`src/routers.rs`)

Every router implements `ShardRouter` (`route`, `route_n`, `add_node`, `remove_node`, `node_count`, `nodes`) with the following guarantees:
- **Order independence**: `ConsistentHashRing`, `BoundedLoadRouter`, and `RendezvousRouter` produce identical assignments regardless of node insertion order, breaking rare token ties deterministically by `node.id`.
- **Distinct replication (`route_n`)**: Returns up to `min(count, node_count)` distinct physical node IDs (never returning duplicate virtual nodes belonging to the same physical shard).
- **Bounded-Load Capacity Cap (`BoundedLoadRouter`)**: Enforces the Mirrokni–Thorup–Zadimoghaddam ceiling on every `route_and_record`:

$$\text{cap}(i) = \max\!\left(1,\;\left\lceil c \cdot (L + 1) \cdot \frac{w_i}{W} \right\rceil\right), \quad c > 1.0$$

where $L$ is current `total_load`, $w_i$ is node $i$'s weight, and $W = \sum_j w_j$. By the pigeonhole principle ($\sum_i \text{cap}(i) \ge c(L+1) > L+1$), a non-full node always exists on the ring. Hot requests spill clockwise to the first distinct physical node strictly below its cap, capping single-shard overload at $c \times$ mean load even under a 30%–100% single-key viral flood.
- **Exact Weighted Rendezvous (`RendezvousRouter`)**: Uses an integer fast path when all weights are equal, and exact weighted exponential scoring $w_i / -\ln(u_i)$ (where $u_i \in (0, 1)$ is derived from `hash_pair(key_hash, node_hash)`) for heterogeneous weights, achieving proportional traffic assignment with zero ring memory.

### 3. Live Dual-Write Migration State Machine (`src/rebalancer.rs`)

```mermaid
stateDiagram-v2
    [*] --> Stable
    Stable --> DualWriteBackfill: begin_rebalance() / begin_scale_out() / begin_graceful_drain()
    DualWriteBackfill --> DualWriteBackfill: backfill_batch() [version-guarded]
    DualWriteBackfill --> CutoverRead: cutover_reads() [requires pending_backfill == 0]
    CutoverRead --> CleanupOld: begin_cleanup()
    CleanupOld --> CleanupOld: cleanup_batch()
    CleanupOld --> Stable: finalize() [requires pending_cleanup == 0]
```

Key consistency invariants across every phase:
- **Minimal key movement (`MigrationPlan::compute`)**: Relocates strictly keys where `old_owner != new_owner` (~`1/N` for consistent routers).
- **Version-guarded backfill (`upsert_versioned`)**: Every write receives a strictly monotonic `version: u64`. Background backfill copies apply only if `incoming.version > existing.version`, ensuring stale backfill reads never clobber newer concurrent dual-writes.
- **Orphan-free live writes**: Any newly created key that maps to different old/new owners during `DualWriteBackfill` or `CutoverRead` is automatically appended to `pending_cleanup` so obsolete copies are deleted during `CleanupOld`.
- **Guarded phase transitions**: Attempting `cutover_reads()` with remaining backfill keys returns `ShardError::BackfillIncomplete`; attempting `finalize()` with uncleaned old keys returns `ShardError::CleanupIncomplete`; out-of-order calls return `ShardError::InvalidMigrationState`.

## Complexity & Trade-Off Analysis

Let $N$ be physical node count, $W$ total cluster weight, $V$ virtual nodes per unit weight (`DEFAULT_VNODES = 150`), and $K$ total keys.

| Router | `route()` Time | Topology Update | Memory | Resize Churn (`16 -> 15`) | Skew Cap | Best Fit |
| --- | --- | --- | --- | --- | --- | --- |
| `ModuloRouter` | $O(1)$ uniform / $O(\log N)$ weighted | $O(N)$ | $O(N)$ | `~(N-1)/N` (~93.8%) | None | Baseline only; unsafe for dynamic cache tiers |
| `ConsistentHashRing` | $O(\log(W \cdot V))$ | $O(W V \log(W V))$ | $O(W \cdot V)$ | `~1/N` (~6.3%) | None | Large clusters with uniform/moderate key skew |
| `BoundedLoadRouter` | $O(\log(W \cdot V))$ fast path; $O(W \cdot V)$ worst-case spill | $O(W V \log(W V))$ | $O(W \cdot V)$ | `~1/N` (~6.3%) | Strict $c \times$ mean | Hot-key / Zipfian caches, CDN origin shields, live rooms |
| `RendezvousRouter` (HRW) | $O(N)$ | $O(1)$ add / $O(N)$ remove | $O(N)$ | Exact `1/N` (~6.2%) | None | Small-to-medium $N$ ($\le 256$) needing zero ring memory and minimal variance |

## Failure & Rollback Semantics

- **Phase Rollback Window**: During `DualWriteBackfill`, reads serve exclusively from old owners; during `CutoverRead`, reads serve from new owners while writes still dual-write to both old and new owners. Because both sides hold up-to-date versioned state until `begin_cleanup()`, an operator can revert read routing back to the old topology without data loss prior to `CleanupOld`.
- **Node Removal Under Load (`BoundedLoadRouter::remove_node`)**: Subtracts both the removed node's weight and tracked load from `total_weight` and `total_load` atomically before rebuilding the ring, preserving accurate capacity caps for surviving nodes.
- **No-Panic Error Propagation**: Every invalid configuration (empty cluster, duplicate node ID, zero weight, `vnodes == 0`, `load_factor <= 1.0` or `NaN`, invalid phase transition) returns a structured `ShardError` rather than panicking.
