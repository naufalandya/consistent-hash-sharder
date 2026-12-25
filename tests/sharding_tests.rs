//! Comprehensive integration tests verifying routing invariants, bounded-load caps,
//! weighted heterogeneity, and zero-downtime live dual-write rebalancing.

use std::collections::{HashMap, HashSet};

use consistent_hash_sharder::benchmark::{
    BenchmarkConfig, format_json_report, format_markdown_report, run_benchmark_suite,
};
use consistent_hash_sharder::error::ShardError;
use consistent_hash_sharder::rebalancer::{
    LiveShardCluster, MigrationPhase, MigrationPlan, execute_verified_transition,
};
use consistent_hash_sharder::routers::{
    BoundedLoadRouter, ConsistentHashRing, DEFAULT_LOAD_FACTOR, DEFAULT_VNODES, ModuloRouter,
    NodeSpec, RendezvousRouter, ShardRouter, uniform_nodes,
};
use consistent_hash_sharder::skew::{HotKeySpikeGenerator, LoadStats, ZipfGenerator};

fn build_keys(count: usize, prefix: &str) -> Vec<String> {
    (0..count).map(|i| format!("{prefix}:{i:06}")).collect()
}

// ---------------------------------------------------------------------------
// 1. Determinism & Uniformity
// ---------------------------------------------------------------------------

#[test]
fn all_four_routers_are_deterministic_and_uniform_under_even_traffic() {
    let nodes = uniform_nodes(16);
    let keys = build_keys(64_000, "item");

    let modulo = ModuloRouter::new(nodes.clone()).expect("modulo");
    let ring = ConsistentHashRing::new(nodes.clone(), DEFAULT_VNODES).expect("ring");
    let bounded =
        BoundedLoadRouter::new(nodes.clone(), DEFAULT_VNODES, DEFAULT_LOAD_FACTOR).expect("bl");
    let hrw = RendezvousRouter::new(nodes).expect("hrw");

    let routers: [&dyn ShardRouter; 4] = [&modulo, &ring, &bounded, &hrw];
    for router in routers {
        let mut counts: HashMap<String, u64> = HashMap::new();
        for key in &keys {
            let first = router.route(key.as_bytes()).expect("route 1");
            let second = router.route(key.as_bytes()).expect("route 2");
            assert_eq!(
                first,
                second,
                "router {} must be deterministic",
                router.name()
            );
            *counts.entry(first.to_owned()).or_insert(0) += 1;
        }
        assert_eq!(counts.len(), 16, "all 16 shards must receive traffic");
        let loads: Vec<u64> = counts.values().copied().collect();
        let stats = LoadStats::from_loads(&loads);
        assert!(
            stats.max_to_mean < 1.30,
            "router {} uniform max/mean too skewed: {:.3}",
            router.name(),
            stats.max_to_mean
        );
    }
}

#[test]
fn ring_bounded_load_and_rendezvous_are_order_independent() {
    let forward = uniform_nodes(12);
    let mut reversed = forward.clone();
    reversed.reverse();

    let ring_a = ConsistentHashRing::with_default_vnodes(forward.clone()).expect("ring a");
    let ring_b = ConsistentHashRing::with_default_vnodes(reversed.clone()).expect("ring b");

    let bl_a = BoundedLoadRouter::with_defaults(forward.clone()).expect("bl a");
    let bl_b = BoundedLoadRouter::with_defaults(reversed.clone()).expect("bl b");

    let hrw_a = RendezvousRouter::new(forward).expect("hrw a");
    let hrw_b = RendezvousRouter::new(reversed).expect("hrw b");

    for i in 0..5_000 {
        let key = format!("order-invariant:{i}");
        let kb = key.as_bytes();
        assert_eq!(ring_a.route(kb).expect("ra"), ring_b.route(kb).expect("rb"));
        assert_eq!(bl_a.route(kb).expect("ba"), bl_b.route(kb).expect("bb"));
        assert_eq!(hrw_a.route(kb).expect("ha"), hrw_b.route(kb).expect("hb"));
    }
}

// ---------------------------------------------------------------------------
// 2. Minimal Key Movement on Topology Changes
// ---------------------------------------------------------------------------

#[test]
fn node_removal_16_to_15_moves_under_10_pct_for_consistent_routers_vs_over_85_pct_for_modulo() {
    let nodes = uniform_nodes(16);
    let keys = build_keys(50_000, "cache");

    // Modulo baseline: expected ~15/16 = 93.75% moved.
    let modulo_before = ModuloRouter::new(nodes.clone()).expect("mod before");
    let mut modulo_after = modulo_before.clone();
    modulo_after.remove_node("shard-15").expect("remove");
    let mod_moved = keys
        .iter()
        .filter(|k| {
            modulo_before.route(k.as_bytes()).expect("b")
                != modulo_after.route(k.as_bytes()).expect("a")
        })
        .count();
    let mod_ratio = (mod_moved as f64) / (keys.len() as f64);
    assert!(
        mod_ratio > 0.85,
        "Modulo must exhibit >85% movement catastrophe, got {:.2}%",
        mod_ratio * 100.0
    );

    // Consistent Hash Ring: expected ~1/16 = 6.25%.
    let ring_before = ConsistentHashRing::with_default_vnodes(nodes.clone()).expect("ring");
    let mut ring_after = ring_before.clone();
    ring_after.remove_node("shard-15").expect("remove");
    let ring_moved = keys
        .iter()
        .filter(|k| {
            ring_before.route(k.as_bytes()).expect("b")
                != ring_after.route(k.as_bytes()).expect("a")
        })
        .count();
    let ring_ratio = (ring_moved as f64) / (keys.len() as f64);
    assert!(
        ring_ratio < 0.10,
        "ConsistentHashRing movement should be <10%, got {:.2}%",
        ring_ratio * 100.0
    );

    // Bounded-Load Ring (stateless placement): expected ~6.25%.
    let bl_before = BoundedLoadRouter::with_defaults(nodes.clone()).expect("bl");
    let mut bl_after = bl_before.clone();
    bl_after.remove_node("shard-15").expect("remove");
    let bl_moved = keys
        .iter()
        .filter(|k| {
            bl_before.route(k.as_bytes()).expect("b") != bl_after.route(k.as_bytes()).expect("a")
        })
        .count();
    let bl_ratio = (bl_moved as f64) / (keys.len() as f64);
    assert!(
        bl_ratio < 0.10,
        "BoundedLoadRouter movement should be <10%, got {:.2}%",
        bl_ratio * 100.0
    );

    // Rendezvous (HRW): expected ~6.25%.
    let hrw_before = RendezvousRouter::new(nodes).expect("hrw");
    let mut hrw_after = hrw_before.clone();
    hrw_after.remove_node("shard-15").expect("remove");
    let hrw_moved = keys
        .iter()
        .filter(|k| {
            hrw_before.route(k.as_bytes()).expect("b") != hrw_after.route(k.as_bytes()).expect("a")
        })
        .count();
    let hrw_ratio = (hrw_moved as f64) / (keys.len() as f64);
    assert!(
        hrw_ratio < 0.10,
        "RendezvousRouter movement should be <10%, got {:.2}%",
        hrw_ratio * 100.0
    );
}

#[test]
fn node_addition_16_to_17_moves_only_to_new_node_for_ring_and_hrw() {
    let nodes = uniform_nodes(16);
    let keys = build_keys(30_000, "addcheck");
    let new_node = NodeSpec::uniform("shard-16").expect("new node");

    let ring_before = ConsistentHashRing::with_default_vnodes(nodes.clone()).expect("ring");
    let mut ring_after = ring_before.clone();
    ring_after.add_node(new_node.clone()).expect("add");

    let hrw_before = RendezvousRouter::new(nodes).expect("hrw");
    let mut hrw_after = hrw_before.clone();
    hrw_after.add_node(new_node).expect("add");

    let mut ring_moved = 0usize;
    let mut hrw_moved = 0usize;
    for key in &keys {
        let kb = key.as_bytes();
        let rb = ring_before.route(kb).expect("rb");
        let ra = ring_after.route(kb).expect("ra");
        if rb != ra {
            assert_eq!(
                ra, "shard-16",
                "Ring must only move keys onto the added node"
            );
            ring_moved += 1;
        }

        let hb = hrw_before.route(kb).expect("hb");
        let ha = hrw_after.route(kb).expect("ha");
        if hb != ha {
            assert_eq!(
                ha, "shard-16",
                "HRW must only move keys onto the added node"
            );
            hrw_moved += 1;
        }
    }

    let ring_pct = (ring_moved as f64) / (keys.len() as f64);
    let hrw_pct = (hrw_moved as f64) / (keys.len() as f64);
    assert!(
        (0.035..0.09).contains(&ring_pct),
        "Ring add movement ~5.88%, got {:.2}%",
        ring_pct * 100.0
    );
    assert!(
        (0.035..0.09).contains(&hrw_pct),
        "HRW add movement ~5.88%, got {:.2}%",
        hrw_pct * 100.0
    );
}

#[test]
fn surviving_nodes_never_exchange_keys_on_node_removal_for_hrw_and_ring() {
    let nodes = uniform_nodes(16);
    let keys = build_keys(20_000, "monotone");

    let hrw_before = RendezvousRouter::new(nodes.clone()).expect("hrw");
    let mut hrw_after = hrw_before.clone();
    hrw_after.remove_node("shard-07").expect("remove");

    let ring_before = ConsistentHashRing::with_default_vnodes(nodes).expect("ring");
    let mut ring_after = ring_before.clone();
    ring_after.remove_node("shard-07").expect("remove");

    for key in &keys {
        let kb = key.as_bytes();
        let hb = hrw_before.route(kb).expect("hb");
        let ha = hrw_after.route(kb).expect("ha");
        if hb != "shard-07" {
            assert_eq!(hb, ha, "HRW must never remap surviving-node keys");
        }

        let rb = ring_before.route(kb).expect("rb");
        let ra = ring_after.route(kb).expect("ra");
        if rb != "shard-07" {
            assert_eq!(rb, ra, "Ring must never remap surviving-node keys");
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Bounded-Load Strict Capacity Cap Invariants
// ---------------------------------------------------------------------------

#[test]
fn bounded_load_enforces_strict_cap_when_30_pct_traffic_hits_single_hot_key() {
    let nodes = uniform_nodes(16);
    let total_requests = 80_000usize;
    let load_factor = 1.25;

    let mut spike = HotKeySpikeGenerator::new(0.30, 5_000, 99).expect("spike");
    let keys: Vec<Vec<u8>> = (0..=5_000)
        .map(|id| format!("viral:{id:05}").into_bytes())
        .collect();

    let ring = ConsistentHashRing::with_default_vnodes(nodes.clone()).expect("ring");
    let mut bounded = BoundedLoadRouter::new(nodes, DEFAULT_VNODES, load_factor).expect("bounded");

    let mut ring_counts: HashMap<String, u64> = HashMap::new();
    for _ in 0..total_requests {
        let id = spike.next_key_id();
        let key = &keys[id];
        let r_owner = ring.route(key).expect("ring route");
        *ring_counts.entry(r_owner.to_owned()).or_insert(0) += 1;

        let _ = bounded.route_and_record(key).expect("bounded route");
    }

    let ring_loads: Vec<u64> = ring_counts.values().copied().collect();
    let ring_stats = LoadStats::from_loads(&ring_loads);
    let bounded_stats = LoadStats::from_loads(bounded.load_slice());

    let strict_cap = ((load_factor * (total_requests as f64)) / 16.0).ceil() as u64;
    assert!(
        bounded_stats.max_load <= strict_cap,
        "BoundedLoad max_load {} exceeded strict cap {}",
        bounded_stats.max_load,
        strict_cap
    );
    assert!(
        bounded_stats.max_to_mean <= 1.251,
        "BoundedLoad max/mean {:.4} exceeded 1.25x",
        bounded_stats.max_to_mean
    );
    assert!(
        ring_stats.max_to_mean > 4.0,
        "Classic ring should suffer severe hot-shard meltdown (>4.0x), got {:.2}x",
        ring_stats.max_to_mean
    );
}

#[test]
fn bounded_load_enforces_strict_cap_under_zipfian_s1_1_traffic() {
    let nodes = uniform_nodes(16);
    let total_requests = 100_000usize;
    let mut zipf = ZipfGenerator::new(10_000, 1.1, 777).expect("zipf");
    let keys: Vec<Vec<u8>> = (0..10_000)
        .map(|i| format!("zipf:{i:05}").into_bytes())
        .collect();

    let mut bounded = BoundedLoadRouter::with_defaults(nodes).expect("bounded");
    for _ in 0..total_requests {
        let rank = zipf.next_rank();
        let _ = bounded.route_and_record(&keys[rank]).expect("route");
    }

    let stats = LoadStats::from_loads(bounded.load_slice());
    let strict_cap = ((1.25 * (total_requests as f64)) / 16.0).ceil() as u64;
    assert_eq!(stats.total_load, total_requests as u64);
    assert!(
        stats.max_load <= strict_cap,
        "Zipf max_load {} exceeded strict cap {}",
        stats.max_load,
        strict_cap
    );
}

#[test]
fn bounded_load_survives_100_percent_single_key_flood() {
    let nodes = uniform_nodes(16);
    let mut bounded = BoundedLoadRouter::with_defaults(nodes).expect("bounded");
    let total_requests = 16_000u64;

    for _ in 0..total_requests {
        let _ = bounded.route_and_record(b"one-viral-post").expect("route");
    }

    let strict_cap = ((1.25 * (total_requests as f64)) / 16.0).ceil() as u64;
    for &load in bounded.load_slice() {
        assert!(
            load <= strict_cap,
            "node load {load} exceeded strict cap {strict_cap}"
        );
    }
    assert_eq!(bounded.total_load(), total_requests);
}

#[test]
fn bounded_load_release_restores_primary_affinity() {
    let nodes = uniform_nodes(4);
    let mut bounded = BoundedLoadRouter::with_defaults(nodes).expect("bounded");
    let primary = bounded.route(b"hot-key").expect("primary").to_owned();

    // Saturate primary beyond its cap so traffic spills to another node.
    let mut spilled = false;
    let mut recorded = Vec::new();
    for _ in 0..10 {
        let chosen = bounded
            .route_and_record(b"hot-key")
            .expect("route")
            .to_owned();
        if chosen != primary {
            spilled = true;
        }
        recorded.push(chosen);
    }
    assert!(spilled, "expected spill onto neighbor once primary hit cap");

    // Release all in-flight load and confirm primary affinity returns immediately.
    for node_id in recorded {
        bounded.release_load(&node_id).expect("release");
    }
    assert_eq!(bounded.total_load(), 0);
    assert_eq!(bounded.route(b"hot-key").expect("restored"), primary);
}

// ---------------------------------------------------------------------------
// 4. Replication (route_n) & Weighted Heterogeneity
// ---------------------------------------------------------------------------

#[test]
fn route_n_returns_distinct_physical_nodes_across_all_routers() {
    let nodes = uniform_nodes(8);
    let modulo = ModuloRouter::new(nodes.clone()).expect("mod");
    let ring = ConsistentHashRing::with_default_vnodes(nodes.clone()).expect("ring");
    let bounded = BoundedLoadRouter::with_defaults(nodes.clone()).expect("bl");
    let hrw = RendezvousRouter::new(nodes).expect("hrw");

    let routers: [&dyn ShardRouter; 4] = [&modulo, &ring, &bounded, &hrw];
    for router in routers {
        let replicas = router.route_n(b"replicated:doc:99", 3).expect("route_n");
        assert_eq!(replicas.len(), 3);
        let unique: HashSet<&str> = replicas.iter().copied().collect();
        assert_eq!(
            unique.len(),
            3,
            "{} returned duplicate replicas",
            router.name()
        );
        assert_eq!(
            replicas[0],
            router.route(b"replicated:doc:99").expect("primary"),
            "first replica must equal primary route"
        );

        // Requesting more replicas than cluster size caps cleanly at node_count().
        let all = router.route_n(b"replicated:doc:99", 50).expect("cap");
        assert_eq!(all.len(), 8);
    }
}

#[test]
fn weighted_heterogeneous_nodes_receive_proportional_2x_traffic() {
    let mut specs = Vec::new();
    for i in 0..8 {
        specs.push(NodeSpec::new(format!("std-{i:02}"), 1).expect("1x"));
    }
    for i in 0..4 {
        specs.push(NodeSpec::new(format!("big-{i:02}"), 2).expect("2x"));
    }
    // Total weight = 8*1 + 4*2 = 16. Each 1x node gets 1/16, each 2x node gets 2/16 (ratio 2.0).

    let keys = build_keys(80_000, "weighted");
    let modulo = ModuloRouter::new(specs.clone()).expect("mod");
    let ring = ConsistentHashRing::with_default_vnodes(specs.clone()).expect("ring");
    let hrw = RendezvousRouter::new(specs.clone()).expect("hrw");
    let mut bounded = BoundedLoadRouter::with_defaults(specs).expect("bounded");

    for router in [
        &modulo as &dyn ShardRouter,
        &ring as &dyn ShardRouter,
        &hrw as &dyn ShardRouter,
    ] {
        let mut c1 = 0u64;
        let mut c2 = 0u64;
        for k in &keys {
            if router
                .route(k.as_bytes())
                .expect("route")
                .starts_with("big-")
            {
                c2 += 1;
            } else {
                c1 += 1;
            }
        }
        let ratio = ((c2 as f64) / 4.0) / ((c1 as f64) / 8.0);
        assert!(
            (1.80..=2.20).contains(&ratio),
            "{} weighted 2x/1x ratio out of bounds: {ratio:.3}",
            router.name()
        );
    }

    // Also verify bounded-load weighted routing under load tracking.
    let mut c1 = 0u64;
    let mut c2 = 0u64;
    for k in &keys {
        if bounded
            .route_and_record(k.as_bytes())
            .expect("route")
            .starts_with("big-")
        {
            c2 += 1;
        } else {
            c1 += 1;
        }
    }
    let ratio = ((c2 as f64) / 4.0) / ((c1 as f64) / 8.0);
    assert!(
        (1.80..=2.20).contains(&ratio),
        "BoundedLoad weighted 2x/1x ratio out of bounds: {ratio:.3}"
    );
}

// ---------------------------------------------------------------------------
// 5. Zero-Downtime Dual-Write Live Shard Rebalancer
// ---------------------------------------------------------------------------

#[test]
fn live_scale_out_and_graceful_drain_achieve_zero_dropped_writes_and_zero_stale_reads() {
    let ring = ConsistentHashRing::with_default_vnodes(uniform_nodes(16)).expect("ring");
    let mut cluster = LiveShardCluster::new(ring);
    let mut oracle = HashMap::new();

    for i in 0..8_000 {
        let key = format!("user:{i:05}");
        let val = format!("v0-{i}");
        cluster.write(&key, val.clone()).expect("init write");
        oracle.insert(key, val);
    }

    // Transition 1: Scale-Out 16 -> 17
    let mut target_add = cluster.current_router().clone();
    target_add
        .add_node(NodeSpec::uniform("shard-16").expect("node"))
        .expect("add");
    let add_report = execute_verified_transition(
        &mut cluster,
        &mut oracle,
        target_add,
        "Scale-Out (16 -> 17)",
        400,
    )
    .expect("scale-out");

    assert_eq!(cluster.phase(), MigrationPhase::Stable);
    assert_eq!(cluster.current_router().node_count(), 17);
    assert_eq!(add_report.dropped_writes, 0);
    assert_eq!(add_report.stale_reads, 0);
    assert!(add_report.movement_pct > 2.0 && add_report.movement_pct < 10.0);

    // Transition 2: Graceful Drain 17 -> 16 (removing shard-00)
    let mut target_drain = cluster.current_router().clone();
    target_drain.remove_node("shard-00").expect("remove");
    let drain_report = execute_verified_transition(
        &mut cluster,
        &mut oracle,
        target_drain,
        "Graceful Drain (17 -> 16)",
        400,
    )
    .expect("drain");

    assert_eq!(cluster.phase(), MigrationPhase::Stable);
    assert_eq!(cluster.current_router().node_count(), 16);
    assert_eq!(drain_report.dropped_writes, 0);
    assert_eq!(drain_report.stale_reads, 0);
    assert!(
        !cluster.shard_key_counts().contains_key("shard-00"),
        "drained node storage must be decommissioned after finalize()"
    );
}

#[test]
fn version_guarded_backfill_never_overwrites_newer_concurrent_dual_write() {
    let ring = ConsistentHashRing::with_default_vnodes(uniform_nodes(4)).expect("ring");
    let mut cluster = LiveShardCluster::new(ring);

    for i in 0..200 {
        cluster
            .write(&format!("k:{i}"), format!("old-{i}"))
            .expect("seed");
    }

    let plan = cluster
        .begin_scale_out(NodeSpec::uniform("shard-04").expect("node"))
        .expect("begin scale out");
    assert!(plan.moved_keys() > 0);

    // Pick a migrating key and update it BEFORE its backfill batch runs.
    let target_key = plan.entries[0].key.clone();
    cluster
        .write(&target_key, "fresh-concurrent-write")
        .expect("dual write");

    // Now run full backfill; the older source value must NOT overwrite "fresh-concurrent-write".
    cluster
        .backfill_batch(cluster.backfill_remaining())
        .expect("backfill");
    cluster.cutover_reads().expect("cutover");

    assert_eq!(
        cluster.read(&target_key).expect("read"),
        Some("fresh-concurrent-write")
    );
    assert!(
        cluster.metrics().backfill_skipped_newer >= 1,
        "version guard should have recorded at least one skipped stale backfill"
    );
}

#[test]
fn rebalancer_state_machine_enforces_phase_guards() {
    let ring = ConsistentHashRing::with_default_vnodes(uniform_nodes(4)).expect("ring");
    let mut cluster = LiveShardCluster::new(ring);
    for i in 0..100 {
        cluster.write(&format!("guard:{i}"), "val").expect("write");
    }

    // Cannot cutover or cleanup from Stable.
    assert!(matches!(
        cluster.cutover_reads(),
        Err(ShardError::InvalidMigrationState { .. })
    ));
    assert!(matches!(
        cluster.begin_cleanup(),
        Err(ShardError::InvalidMigrationState { .. })
    ));

    let plan = cluster
        .begin_scale_out(NodeSpec::uniform("shard-04").expect("n"))
        .expect("start");
    assert!(plan.moved_keys() > 0);

    // Cannot cutover while backfill is incomplete.
    assert!(matches!(
        cluster.cutover_reads(),
        Err(ShardError::BackfillIncomplete { .. })
    ));

    // Complete backfill -> cutover -> cleanup guard check.
    cluster
        .backfill_batch(cluster.backfill_remaining())
        .expect("backfill");
    cluster.cutover_reads().expect("cutover");
    cluster.begin_cleanup().expect("cleanup");

    assert!(matches!(
        cluster.finalize(),
        Err(ShardError::CleanupIncomplete { .. })
    ));

    cluster
        .cleanup_batch(cluster.cleanup_remaining())
        .expect("cleanup batch");
    cluster.finalize().expect("finalize");
    assert_eq!(cluster.phase(), MigrationPhase::Stable);
}

#[test]
fn migration_plan_helpers_report_exact_scale_out_and_drain_counts() {
    let ring = ConsistentHashRing::with_default_vnodes(uniform_nodes(8)).expect("ring");
    let keys = build_keys(4_000, "plan");
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();

    let scale_out = MigrationPlan::plan_scale_out(
        &ring,
        NodeSpec::uniform("shard-08").expect("node"),
        key_refs.iter().copied(),
    )
    .expect("scale out plan");
    assert_eq!(scale_out.total_keys, 4_000);
    assert_eq!(scale_out.inbound_by_node.len(), 1);
    assert_eq!(
        scale_out.inbound_by_node.get("shard-08").copied(),
        Some(scale_out.moved_keys())
    );

    let drain = MigrationPlan::plan_graceful_drain(&ring, "shard-00", key_refs.iter().copied())
        .expect("drain plan");
    assert_eq!(drain.outbound_by_node.len(), 1);
    assert_eq!(
        drain.outbound_by_node.get("shard-00").copied(),
        Some(drain.moved_keys())
    );
}

// ---------------------------------------------------------------------------
// 6. Input Validation & Benchmark Smoke Test
// ---------------------------------------------------------------------------

#[test]
fn routers_reject_invalid_configurations_and_operations() {
    assert_eq!(NodeSpec::new("", 1), Err(ShardError::EmptyNodeId));
    assert!(matches!(
        NodeSpec::new("shard-00", 0),
        Err(ShardError::InvalidWeight { .. })
    ));

    let empty_ring = ConsistentHashRing::with_default_vnodes(Vec::new()).expect("empty ring");
    assert_eq!(empty_ring.route(b"k"), Err(ShardError::EmptyCluster));

    assert!(matches!(
        ConsistentHashRing::new(Vec::new(), 0),
        Err(ShardError::InvalidVnodes { vnodes: 0 })
    ));
    assert!(matches!(
        BoundedLoadRouter::new(Vec::new(), 150, 1.0),
        Err(ShardError::InvalidLoadFactor { .. })
    ));
    assert!(matches!(
        BoundedLoadRouter::new(Vec::new(), 150, f64::NAN),
        Err(ShardError::InvalidLoadFactor { .. })
    ));

    let mut hrw = RendezvousRouter::new(uniform_nodes(2)).expect("hrw");
    assert!(matches!(
        hrw.add_node(NodeSpec::uniform("shard-00").expect("n")),
        Err(ShardError::DuplicateNode { .. })
    ));
    assert!(matches!(
        hrw.remove_node("nonexistent"),
        Err(ShardError::NodeNotFound { .. })
    ));
    assert!(matches!(
        hrw.route_n(b"k", 0),
        Err(ShardError::InvalidReplicaCount { requested: 0 })
    ));
}

#[test]
fn benchmark_suite_generates_valid_markdown_and_json_reports() {
    let cfg = BenchmarkConfig {
        num_keys: 2_000,
        num_nodes: 8,
        vnodes: 64,
        load_factor: 1.25,
        zipf_exponent: 1.1,
        zipf_universe: 500,
        rebalance_keys: 500,
    };

    let report = run_benchmark_suite(&cfg).expect("benchmark suite");
    assert_eq!(report.rows.len(), 4);
    assert_eq!(report.weighted_rows.len(), 4);
    assert_eq!(report.scale_out_verification.dropped_writes, 0);
    assert_eq!(report.scale_out_verification.stale_reads, 0);
    assert_eq!(report.drain_verification.dropped_writes, 0);
    assert_eq!(report.drain_verification.stale_reads, 0);

    let md = format_markdown_report(&report);
    assert!(md.contains("Topology Churn"));
    assert!(md.contains("Bounded-Load Ring"));

    let json = format_json_report(&report);
    assert!(json.starts_with('{'));
    assert!(json.trim_end().ends_with('}'));
    assert!(json.contains("\"routers\": ["));
    assert!(json.contains("\"live_rebalance_verification\": ["));
}

#[test]
fn rendezvous_live_rebalance_achieves_zero_dropped_writes_and_zero_stale_reads() {
    let hrw = RendezvousRouter::new(uniform_nodes(12)).expect("hrw");
    let mut cluster = LiveShardCluster::new(hrw);
    let mut oracle = HashMap::new();

    for i in 0..3_000 {
        let key = format!("hrw-key:{i:05}");
        let val = format!("init-{i}");
        cluster.write(&key, val.clone()).expect("seed");
        oracle.insert(key, val);
    }

    let mut target = cluster.current_router().clone();
    target
        .add_node(NodeSpec::uniform("shard-12").expect("node"))
        .expect("add");
    let res = execute_verified_transition(
        &mut cluster,
        &mut oracle,
        target,
        "HRW Scale-Out (12 -> 13)",
        200,
    )
    .expect("transition");

    assert_eq!(res.dropped_writes, 0);
    assert_eq!(res.stale_reads, 0);
    assert!(res.movement_pct > 4.0 && res.movement_pct < 12.0);
}

#[test]
fn bounded_load_weighted_capacity_caps_scale_with_node_weight() {
    let specs = vec![
        NodeSpec::new("small-0", 1).expect("small"),
        NodeSpec::new("small-1", 1).expect("small"),
        NodeSpec::new("large-0", 2).expect("large"),
    ];
    let mut bounded = BoundedLoadRouter::new(specs, DEFAULT_VNODES, 1.25).expect("bounded");
    for _ in 0..4_000 {
        let _ = bounded
            .route_and_record(b"single-viral-key")
            .expect("route");
    }

    let cap_small = bounded.current_capacity_cap("small-0").expect("cap small");
    let cap_large = bounded.current_capacity_cap("large-0").expect("cap large");
    assert_eq!(cap_small, 1250);
    assert_eq!(cap_large, 2500);

    let loads = bounded.node_loads();
    assert!(loads["small-0"] <= cap_small);
    assert!(loads["small-1"] <= cap_small);
    assert!(loads["large-0"] <= cap_large);
}

#[test]
fn bounded_load_reset_clears_all_tracked_loads() {
    let mut bounded = BoundedLoadRouter::with_defaults(uniform_nodes(4)).expect("bounded");
    for i in 0..200 {
        let _ = bounded
            .route_and_record(format!("k-{i}").as_bytes())
            .expect("route");
    }
    assert_eq!(bounded.total_load(), 200);
    bounded.reset_loads();
    assert_eq!(bounded.total_load(), 0);
    assert!(bounded.load_slice().iter().all(|&l| l == 0));
}
