//! Reproducible benchmark harness comparing all four shard routers and live
//! dual-write rebalancing, with Markdown and JSON report generation.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use crate::error::ShardError;
use crate::rebalancer::{
    LiveShardCluster, MigrationPlan, RebalanceVerification, execute_verified_transition,
};
use crate::routers::{
    BoundedLoadRouter, ConsistentHashRing, DEFAULT_LOAD_FACTOR, DEFAULT_VNODES, ModuloRouter,
    NodeSpec, RendezvousRouter, ShardRouter, uniform_nodes,
};
use crate::skew::{HotKeySpikeGenerator, LoadStats, ZipfGenerator};

/// Configuration for the comparative sharding benchmark suite.
#[derive(Debug, Clone)]
pub struct BenchmarkConfig {
    /// Number of keys / requests evaluated per experiment (default `500_000`).
    pub num_keys: usize,
    /// Baseline cluster node count (default `16`).
    pub num_nodes: usize,
    /// Virtual nodes per unit weight for ring-based routers (default `150`).
    pub vnodes: usize,
    /// Capacity bound multiplier `c` for [`BoundedLoadRouter`] (default `1.25`).
    pub load_factor: f64,
    /// Zipfian skew exponent `s` (default `1.1`).
    pub zipf_exponent: f64,
    /// Distinct key universe size for Zipfian hot-key traffic (default `10_000`).
    pub zipf_universe: usize,
    /// Number of keys used in the live dual-write rebalance verification (default `25_000`).
    pub rebalance_keys: usize,
}

impl Default for BenchmarkConfig {
    fn default() -> Self {
        Self {
            num_keys: 500_000,
            num_nodes: 16,
            vnodes: DEFAULT_VNODES,
            load_factor: DEFAULT_LOAD_FACTOR,
            zipf_exponent: 1.1,
            zipf_universe: 10_000,
            rebalance_keys: 25_000,
        }
    }
}

/// Measured results for a single routing algorithm across all benchmark dimensions.
#[derive(Debug, Clone)]
pub struct RouterBenchmarkRow {
    /// Algorithm label.
    pub algorithm: String,
    /// Percentage of keys moved when 1 node fails (`N -> N - 1`).
    pub fail_move_pct: f64,
    /// Exact count of keys moved when 1 node fails.
    pub fail_moved_keys: usize,
    /// Percentage of keys moved when 1 node is added (`N -> N + 1`).
    pub add_move_pct: f64,
    /// Exact count of keys moved when 1 node is added.
    pub add_moved_keys: usize,
    /// Load balance under uniform traffic.
    pub uniform_stats: LoadStats,
    /// Load balance under Zipfian (`s = 1.1`) hot-key skew.
    pub zipf_stats: LoadStats,
    /// Load balance under an extreme 30% single viral-key spike.
    pub spike_stats: LoadStats,
    /// Sustained single-thread lookup throughput in millions of lookups per second.
    pub throughput_m_ops: f64,
}

/// Weighted heterogeneous cluster verification result (`1x` vs `2x` capacity nodes).
#[derive(Debug, Clone)]
pub struct WeightedCheckRow {
    /// Algorithm label.
    pub algorithm: String,
    /// Average traffic share received by a `1x` node (in percent).
    pub avg_1x_share_pct: f64,
    /// Average traffic share received by a `2x` node (in percent).
    pub avg_2x_share_pct: f64,
    /// Observed ratio `avg_2x / avg_1x` (ideal `2.00x`).
    pub observed_2x_to_1x_ratio: f64,
}

/// Complete comparative benchmark report ready for CLI output, Markdown, and JSON export.
#[derive(Debug, Clone)]
pub struct BenchmarkReport {
    /// Configuration parameters used for this benchmark run.
    pub config: BenchmarkConfig,
    /// Per-router benchmark comparison rows.
    pub rows: Vec<RouterBenchmarkRow>,
    /// Weighted heterogeneous node test rows.
    pub weighted_rows: Vec<WeightedCheckRow>,
    /// Live dual-write rebalance verification for scale-out (`N -> N + 1`).
    pub scale_out_verification: RebalanceVerification,
    /// Live dual-write rebalance verification for graceful drain (`N -> N - 1`).
    pub drain_verification: RebalanceVerification,
}

fn prebuild_key_bytes(count: usize, prefix: &str) -> Vec<Vec<u8>> {
    (0..count)
        .map(|i| format!("{prefix}:{i:07}").into_bytes())
        .collect()
}

fn measure_churn_and_stateless<R: ShardRouter + Clone>(
    base_router: &R,
    keys: &[Vec<u8>],
    zipf_keys: &[Vec<u8>],
    zipf_ranks: &[usize],
    spike_keys: &[Vec<u8>],
    spike_ids: &[usize],
    node_count: usize,
) -> Result<RouterBenchmarkRow, ShardError> {
    let node_index: HashMap<String, usize> = base_router
        .nodes()
        .into_iter()
        .enumerate()
        .map(|(i, n)| (n.id.clone(), i))
        .collect();

    // 1. Topology churn: 1-node failure (N -> N - 1) and 1-node addition (N -> N + 1).
    let mut after_fail = base_router.clone();
    let removed_id = format!("shard-{:02}", node_count - 1);
    after_fail.remove_node(&removed_id)?;

    let mut after_add = base_router.clone();
    let added_node = NodeSpec::uniform(format!("shard-{node_count:02}"))?;
    after_add.add_node(added_node)?;

    let mut fail_moved = 0usize;
    let mut add_moved = 0usize;
    let mut uniform_loads = vec![0u64; node_count];

    for key in keys {
        let base_owner = base_router.route(key)?;
        if let Some(&idx) = node_index.get(base_owner) {
            uniform_loads[idx] += 1;
        }
        if after_fail.route(key)? != base_owner {
            fail_moved += 1;
        }
        if after_add.route(key)? != base_owner {
            add_moved += 1;
        }
    }

    // 2. Zipfian (s = 1.1) skew load distribution.
    let mut zipf_loads = vec![0u64; node_count];
    for &rank in zipf_ranks {
        let owner = base_router.route(&zipf_keys[rank])?;
        if let Some(&idx) = node_index.get(owner) {
            zipf_loads[idx] += 1;
        }
    }

    // 3. Extreme 30% single viral hot-key spike distribution.
    let mut spike_loads = vec![0u64; node_count];
    for &id in spike_ids {
        let owner = base_router.route(&spike_keys[id])?;
        if let Some(&idx) = node_index.get(owner) {
            spike_loads[idx] += 1;
        }
    }

    // 4. Sustained lookup throughput (500K lookups).
    let start = Instant::now();
    let mut checksum = 0usize;
    for key in keys {
        let owner = base_router.route(black_box(key.as_slice()))?;
        checksum = checksum.wrapping_add(owner.len());
    }
    let elapsed = start.elapsed().as_secs_f64().max(1e-9);
    black_box(checksum);
    let throughput_m_ops = (keys.len() as f64) / elapsed / 1_000_000.0;

    Ok(RouterBenchmarkRow {
        algorithm: base_router.name().to_owned(),
        fail_move_pct: (fail_moved as f64) * 100.0 / (keys.len() as f64),
        fail_moved_keys: fail_moved,
        add_move_pct: (add_moved as f64) * 100.0 / (keys.len() as f64),
        add_moved_keys: add_moved,
        uniform_stats: LoadStats::from_loads(&uniform_loads),
        zipf_stats: LoadStats::from_loads(&zipf_loads),
        spike_stats: LoadStats::from_loads(&spike_loads),
        throughput_m_ops,
    })
}

fn measure_bounded_load(
    base_router: &BoundedLoadRouter,
    keys: &[Vec<u8>],
    zipf_keys: &[Vec<u8>],
    zipf_ranks: &[usize],
    spike_keys: &[Vec<u8>],
    spike_ids: &[usize],
    node_count: usize,
) -> Result<RouterBenchmarkRow, ShardError> {
    // 1. Topology churn (stateless ring placement).
    let mut after_fail = base_router.clone();
    after_fail.remove_node(&format!("shard-{:02}", node_count - 1))?;

    let mut after_add = base_router.clone();
    after_add.add_node(NodeSpec::uniform(format!("shard-{node_count:02}"))?)?;

    let mut fail_moved = 0usize;
    let mut add_moved = 0usize;
    for key in keys {
        let base_owner = base_router.route(key)?;
        if after_fail.route(key)? != base_owner {
            fail_moved += 1;
        }
        if after_add.route(key)? != base_owner {
            add_moved += 1;
        }
    }

    // 2. Bounded-load routing under Uniform traffic.
    let mut uniform_router = base_router.clone();
    for key in keys {
        let _ = uniform_router.route_and_record(key)?;
    }
    let uniform_stats = LoadStats::from_loads(uniform_router.load_slice());

    // 3. Bounded-load routing under Zipfian (s = 1.1) traffic.
    let mut zipf_router = base_router.clone();
    for &rank in zipf_ranks {
        let _ = zipf_router.route_and_record(&zipf_keys[rank])?;
    }
    let zipf_stats = LoadStats::from_loads(zipf_router.load_slice());

    // 4. Bounded-load routing under 30% single viral hot-key spike.
    let mut spike_router = base_router.clone();
    for &id in spike_ids {
        let _ = spike_router.route_and_record(&spike_keys[id])?;
    }
    let spike_stats = LoadStats::from_loads(spike_router.load_slice());

    // 5. Sustained bounded-load lookup throughput (active load tracking).
    let mut bench_router = base_router.clone();
    let start = Instant::now();
    let mut checksum = 0usize;
    for key in keys {
        let owner = bench_router.route_and_record(black_box(key.as_slice()))?;
        checksum = checksum.wrapping_add(owner.len());
    }
    let elapsed = start.elapsed().as_secs_f64().max(1e-9);
    black_box(checksum);
    let throughput_m_ops = (keys.len() as f64) / elapsed / 1_000_000.0;

    Ok(RouterBenchmarkRow {
        algorithm: format!("Bounded-Load Ring (c={:.2})", base_router.load_factor()),
        fail_move_pct: (fail_moved as f64) * 100.0 / (keys.len() as f64),
        fail_moved_keys: fail_moved,
        add_move_pct: (add_moved as f64) * 100.0 / (keys.len() as f64),
        add_moved_keys: add_moved,
        uniform_stats,
        zipf_stats,
        spike_stats,
        throughput_m_ops,
    })
}

fn measure_weighted_heterogeneity(
    keys: &[Vec<u8>],
    vnodes: usize,
    load_factor: f64,
) -> Result<Vec<WeightedCheckRow>, ShardError> {
    // 12 baseline nodes (1x weight) + 4 high-capacity nodes (2x weight) = total weight 20.
    // Ideal shares: 1x node = 5.0%, 2x node = 10.0%, ratio = 2.00x.
    let mut specs = Vec::with_capacity(16);
    for i in 0..12 {
        specs.push(NodeSpec::new(format!("std-{i:02}"), 1)?);
    }
    for i in 0..4 {
        specs.push(NodeSpec::new(format!("big-{i:02}"), 2)?);
    }

    let sample_len = keys.len().min(200_000);
    let sample = &keys[..sample_len];

    let modulo = ModuloRouter::new(specs.clone())?;
    let ring = ConsistentHashRing::new(specs.clone(), vnodes)?;
    let mut bounded = BoundedLoadRouter::new(specs.clone(), vnodes, load_factor)?;
    let hrw = RendezvousRouter::new(specs)?;

    let mut out = Vec::with_capacity(4);
    for router in [
        &modulo as &dyn ShardRouter,
        &ring as &dyn ShardRouter,
        &hrw as &dyn ShardRouter,
    ] {
        let mut counts_1x = 0u64;
        let mut counts_2x = 0u64;
        for key in sample {
            let owner = router.route(key)?;
            if owner.starts_with("big-") {
                counts_2x += 1;
            } else {
                counts_1x += 1;
            }
        }
        let avg_1x = (counts_1x as f64) / 12.0;
        let avg_2x = (counts_2x as f64) / 4.0;
        let total = sample.len() as f64;
        out.push(WeightedCheckRow {
            algorithm: router.name().to_owned(),
            avg_1x_share_pct: avg_1x * 100.0 / total,
            avg_2x_share_pct: avg_2x * 100.0 / total,
            observed_2x_to_1x_ratio: avg_2x / avg_1x.max(1e-9),
        });
    }

    // Bounded-load weighted tracking.
    let mut counts_1x = 0u64;
    let mut counts_2x = 0u64;
    for key in sample {
        let owner = bounded.route_and_record(key)?;
        if owner.starts_with("big-") {
            counts_2x += 1;
        } else {
            counts_1x += 1;
        }
    }
    let avg_1x = (counts_1x as f64) / 12.0;
    let avg_2x = (counts_2x as f64) / 4.0;
    let total = sample.len() as f64;
    out.push(WeightedCheckRow {
        algorithm: format!("Bounded-Load Ring (c={load_factor:.2})"),
        avg_1x_share_pct: avg_1x * 100.0 / total,
        avg_2x_share_pct: avg_2x * 100.0 / total,
        observed_2x_to_1x_ratio: avg_2x / avg_1x.max(1e-9),
    });

    Ok(out)
}

fn run_live_rebalance_checks(
    nodes: Vec<NodeSpec>,
    config: &BenchmarkConfig,
) -> Result<(RebalanceVerification, RebalanceVerification), ShardError> {
    let mut cluster = LiveShardCluster::new(ConsistentHashRing::new(nodes, config.vnodes)?);
    let mut oracle = HashMap::with_capacity(config.rebalance_keys);
    for i in 0..config.rebalance_keys {
        let key = format!("account:{i:06}");
        let val = format!("init-payload-{i}");
        cluster.write(&key, val.clone())?;
        oracle.insert(key, val);
    }

    let mut scale_out_router = cluster.current_router().clone();
    scale_out_router.add_node(NodeSpec::uniform(format!("shard-{:02}", config.num_nodes))?)?;
    let scale_out_verification = execute_verified_transition(
        &mut cluster,
        &mut oracle,
        scale_out_router,
        format!(
            "Scale-Out ({} -> {})",
            config.num_nodes,
            config.num_nodes + 1
        ),
        500,
    )?;

    let mut drain_router = cluster.current_router().clone();
    drain_router.remove_node("shard-00")?;
    let drain_verification = execute_verified_transition(
        &mut cluster,
        &mut oracle,
        drain_router,
        format!(
            "Graceful Drain ({} -> {})",
            config.num_nodes + 1,
            config.num_nodes
        ),
        500,
    )?;

    let _plan_check = MigrationPlan::plan_graceful_drain(
        cluster.current_router(),
        "shard-01",
        ["account:000001", "account:000002"],
    )?;

    Ok((scale_out_verification, drain_verification))
}

/// Runs the full comparative benchmark suite across all four routers and live rebalancing.
pub fn run_benchmark_suite(config: &BenchmarkConfig) -> Result<BenchmarkReport, ShardError> {
    let nodes = uniform_nodes(config.num_nodes);
    let keys = prebuild_key_bytes(config.num_keys, "obj");

    let zipf_keys = prebuild_key_bytes(config.zipf_universe, "hot");
    let mut zipf_gen = ZipfGenerator::new(config.zipf_universe, config.zipf_exponent, 0x51a7_c0de)?;
    let zipf_ranks = zipf_gen.sample_ranks(config.num_keys);

    let cold_universe = 10_000usize;
    let spike_keys = prebuild_key_bytes(cold_universe + 1, "viral");
    let mut spike_gen = HotKeySpikeGenerator::new(0.30, cold_universe, 0xface_b00c)?;
    let mut spike_ids = Vec::with_capacity(config.num_keys);
    for _ in 0..config.num_keys {
        spike_ids.push(spike_gen.next_key_id());
    }

    let modulo = ModuloRouter::new(nodes.clone())?;
    let ring = ConsistentHashRing::new(nodes.clone(), config.vnodes)?;
    let bounded = BoundedLoadRouter::new(nodes.clone(), config.vnodes, config.load_factor)?;
    let hrw = RendezvousRouter::new(nodes.clone())?;

    let rows = vec![
        measure_churn_and_stateless(
            &modulo,
            &keys,
            &zipf_keys,
            &zipf_ranks,
            &spike_keys,
            &spike_ids,
            config.num_nodes,
        )?,
        measure_churn_and_stateless(
            &ring,
            &keys,
            &zipf_keys,
            &zipf_ranks,
            &spike_keys,
            &spike_ids,
            config.num_nodes,
        )?,
        measure_bounded_load(
            &bounded,
            &keys,
            &zipf_keys,
            &zipf_ranks,
            &spike_keys,
            &spike_ids,
            config.num_nodes,
        )?,
        measure_churn_and_stateless(
            &hrw,
            &keys,
            &zipf_keys,
            &zipf_ranks,
            &spike_keys,
            &spike_ids,
            config.num_nodes,
        )?,
    ];

    let weighted_rows = measure_weighted_heterogeneity(&keys, config.vnodes, config.load_factor)?;
    let (scale_out_verification, drain_verification) = run_live_rebalance_checks(nodes, config)?;

    Ok(BenchmarkReport {
        config: config.clone(),
        rows,
        weighted_rows,
        scale_out_verification,
        drain_verification,
    })
}

fn append_markdown_churn_and_skew(md: &mut String, report: &BenchmarkReport) {
    let cfg = &report.config;
    let optimal_fail = 100.0 / (cfg.num_nodes as f64);
    let optimal_add = 100.0 / ((cfg.num_nodes + 1) as f64);

    let _ = writeln!(md, "## 1. Topology Churn (Key Movement on Resize)\n");
    let _ = writeln!(
        md,
        "Theoretical optimal movement: **{optimal_fail:.2}%** on 1-node failure (`{} -> {}`) and **{optimal_add:.2}%** on 1-node add (`{} -> {}`).\n",
        cfg.num_nodes,
        cfg.num_nodes - 1,
        cfg.num_nodes,
        cfg.num_nodes + 1
    );
    let _ = writeln!(
        md,
        "| Router | 1-Node Fail ({} -> {}) | Keys Moved | 1-Node Add ({} -> {}) | Keys Moved | Throughput (M ops/s) |",
        cfg.num_nodes,
        cfg.num_nodes - 1,
        cfg.num_nodes,
        cfg.num_nodes + 1
    );
    let _ = writeln!(md, "|---|---:|---:|---:|---:|---:|");
    for row in &report.rows {
        let _ = writeln!(
            md,
            "| {} | {:.2}% | {} | {:.2}% | {} | {:.2} |",
            row.algorithm,
            row.fail_move_pct,
            row.fail_moved_keys,
            row.add_move_pct,
            row.add_moved_keys,
            row.throughput_m_ops
        );
    }

    let _ = writeln!(
        md,
        "\n## 2. Load Balance: Uniform vs. Zipfian (`s = {:.1}`) vs. 30% Viral Hot-Key Spike\n",
        cfg.zipf_exponent
    );
    let _ = writeln!(
        md,
        "| Router | Uniform Max/Mean | Uniform CV | Zipf (`s={:.1}`) Max/Mean | Zipf Max Shard | 30% Spike Max/Mean | Spike Max Shard |",
        cfg.zipf_exponent
    );
    let _ = writeln!(md, "|---|---:|---:|---:|---:|---:|---:|");
    for row in &report.rows {
        let _ = writeln!(
            md,
            "| {} | {:.3}x | {:.2}% | {:.3}x | {} | {:.3}x | {} |",
            row.algorithm,
            row.uniform_stats.max_to_mean,
            row.uniform_stats.cv * 100.0,
            row.zipf_stats.max_to_mean,
            row.zipf_stats.max_load,
            row.spike_stats.max_to_mean,
            row.spike_stats.max_load
        );
    }
}

fn append_markdown_weighted_and_rebalance(md: &mut String, report: &BenchmarkReport) {
    let _ = writeln!(
        md,
        "\n## 3. Weighted Node Heterogeneity (12x `1x` Nodes + 4x `2x` Nodes)\n"
    );
    let _ = writeln!(
        md,
        "Ideal traffic share: `5.00%` per `1x` node, `10.00%` per `2x` node (`2.00x` ratio).\n"
    );
    let _ = writeln!(
        md,
        "| Router | Avg `1x` Node Share | Avg `2x` Node Share | Observed `2x / 1x` Ratio |"
    );
    let _ = writeln!(md, "|---|---:|---:|---:|");
    for row in &report.weighted_rows {
        let _ = writeln!(
            md,
            "| {} | {:.2}% | {:.2}% | {:.3}x |",
            row.algorithm, row.avg_1x_share_pct, row.avg_2x_share_pct, row.observed_2x_to_1x_ratio
        );
    }

    let _ = writeln!(
        md,
        "\n## 4. Zero-Downtime Live Dual-Write Rebalance Verification\n"
    );
    let _ = writeln!(
        md,
        "| Transition | Initial Keys | Keys Migrated | Movement % | Live Writes | Oracle Reads Checked | Dropped Writes | Stale Reads | Version-Guard Saves |"
    );
    let _ = writeln!(md, "|---|---:|---:|---:|---:|---:|---:|---:|---:|");
    for v in [&report.scale_out_verification, &report.drain_verification] {
        let _ = writeln!(
            md,
            "| {} | {} | {} | {:.2}% | {} | {} | {} | {} | {} |",
            v.scenario,
            v.initial_keys,
            v.keys_moved,
            v.movement_pct,
            v.live_writes_during_migration,
            v.live_reads_verified,
            v.dropped_writes,
            v.stale_reads,
            v.version_guard_saves
        );
    }
}

/// Renders the benchmark report as clean GitHub-flavored Markdown.
pub fn format_markdown_report(report: &BenchmarkReport) -> String {
    let cfg = &report.config;
    let mut md = String::new();
    let _ = writeln!(md, "# Sharding & Consistent Hashing Benchmark Report\n");
    let _ = writeln!(
        md,
        "- **Workload**: `{}` keys / requests across `{}` nodes",
        cfg.num_keys, cfg.num_nodes
    );
    let _ = writeln!(
        md,
        "- **Ring Config**: `vnodes = {}`, Bounded-Load capacity factor `c = {:.2}`",
        cfg.vnodes, cfg.load_factor
    );
    let _ = writeln!(
        md,
        "- **Skew Model**: Zipfian `s = {:.2}` over `{}` distinct keys + 30% single viral hot-key spike\n",
        cfg.zipf_exponent, cfg.zipf_universe
    );
    append_markdown_churn_and_skew(&mut md, report);
    append_markdown_weighted_and_rebalance(&mut md, report);
    md
}

fn escape_json(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out
}

fn append_json_routers(js: &mut String, rows: &[RouterBenchmarkRow]) {
    let _ = writeln!(js, "  \"routers\": [");
    for (idx, row) in rows.iter().enumerate() {
        let comma = if idx + 1 < rows.len() { "," } else { "" };
        let _ = writeln!(js, "    {{");
        let _ = writeln!(
            js,
            "      \"algorithm\": \"{}\",",
            escape_json(&row.algorithm)
        );
        let _ = writeln!(js, "      \"fail_move_pct\": {:.4},", row.fail_move_pct);
        let _ = writeln!(js, "      \"fail_moved_keys\": {},", row.fail_moved_keys);
        let _ = writeln!(js, "      \"add_move_pct\": {:.4},", row.add_move_pct);
        let _ = writeln!(js, "      \"add_moved_keys\": {},", row.add_moved_keys);
        let _ = writeln!(
            js,
            "      \"uniform_max_to_mean\": {:.4},",
            row.uniform_stats.max_to_mean
        );
        let _ = writeln!(js, "      \"uniform_cv\": {:.6},", row.uniform_stats.cv);
        let _ = writeln!(
            js,
            "      \"zipf_max_to_mean\": {:.4},",
            row.zipf_stats.max_to_mean
        );
        let _ = writeln!(js, "      \"zipf_max_load\": {},", row.zipf_stats.max_load);
        let _ = writeln!(
            js,
            "      \"spike_max_to_mean\": {:.4},",
            row.spike_stats.max_to_mean
        );
        let _ = writeln!(
            js,
            "      \"spike_max_load\": {},",
            row.spike_stats.max_load
        );
        let _ = writeln!(
            js,
            "      \"throughput_m_ops\": {:.4}",
            row.throughput_m_ops
        );
        let _ = writeln!(js, "    }}{comma}");
    }
    let _ = writeln!(js, "  ],");
}

fn append_json_weighted_and_rebalance(js: &mut String, report: &BenchmarkReport) {
    let _ = writeln!(js, "  \"weighted_heterogeneity\": [");
    for (idx, row) in report.weighted_rows.iter().enumerate() {
        let comma = if idx + 1 < report.weighted_rows.len() {
            ","
        } else {
            ""
        };
        let _ = writeln!(js, "    {{");
        let _ = writeln!(
            js,
            "      \"algorithm\": \"{}\",",
            escape_json(&row.algorithm)
        );
        let _ = writeln!(
            js,
            "      \"avg_1x_share_pct\": {:.4},",
            row.avg_1x_share_pct
        );
        let _ = writeln!(
            js,
            "      \"avg_2x_share_pct\": {:.4},",
            row.avg_2x_share_pct
        );
        let _ = writeln!(
            js,
            "      \"observed_2x_to_1x_ratio\": {:.4}",
            row.observed_2x_to_1x_ratio
        );
        let _ = writeln!(js, "    }}{comma}");
    }
    let _ = writeln!(js, "  ],");

    let _ = writeln!(js, "  \"live_rebalance_verification\": [");
    let verifications = [&report.scale_out_verification, &report.drain_verification];
    for (idx, v) in verifications.iter().enumerate() {
        let comma = if idx + 1 < verifications.len() {
            ","
        } else {
            ""
        };
        let _ = writeln!(js, "    {{");
        let _ = writeln!(js, "      \"scenario\": \"{}\",", escape_json(&v.scenario));
        let _ = writeln!(js, "      \"initial_keys\": {},", v.initial_keys);
        let _ = writeln!(js, "      \"keys_moved\": {},", v.keys_moved);
        let _ = writeln!(js, "      \"movement_pct\": {:.4},", v.movement_pct);
        let _ = writeln!(
            js,
            "      \"live_writes_during_migration\": {},",
            v.live_writes_during_migration
        );
        let _ = writeln!(
            js,
            "      \"live_reads_verified\": {},",
            v.live_reads_verified
        );
        let _ = writeln!(js, "      \"dropped_writes\": {},", v.dropped_writes);
        let _ = writeln!(js, "      \"stale_reads\": {},", v.stale_reads);
        let _ = writeln!(
            js,
            "      \"version_guard_saves\": {}",
            v.version_guard_saves
        );
        let _ = writeln!(js, "    }}{comma}");
    }
    let _ = writeln!(js, "  ]");
}

/// Serializes the benchmark report as standards-compliant JSON with zero external crates.
pub fn format_json_report(report: &BenchmarkReport) -> String {
    let cfg = &report.config;
    let mut js = String::new();
    let _ = writeln!(js, "{{");
    let _ = writeln!(js, "  \"config\": {{");
    let _ = writeln!(js, "    \"num_keys\": {},", cfg.num_keys);
    let _ = writeln!(js, "    \"num_nodes\": {},", cfg.num_nodes);
    let _ = writeln!(js, "    \"vnodes\": {},", cfg.vnodes);
    let _ = writeln!(js, "    \"load_factor\": {:.4},", cfg.load_factor);
    let _ = writeln!(js, "    \"zipf_exponent\": {:.4},", cfg.zipf_exponent);
    let _ = writeln!(js, "    \"zipf_universe\": {},", cfg.zipf_universe);
    let _ = writeln!(js, "    \"rebalance_keys\": {}", cfg.rebalance_keys);
    let _ = writeln!(js, "  }},");
    append_json_routers(&mut js, &report.rows);
    append_json_weighted_and_rebalance(&mut js, report);
    let _ = writeln!(js, "}}");
    js
}

/// Writes both `sharding_benchmark_report.md` and `sharding_benchmark_report.json` to `out_dir`.
pub fn write_reports(report: &BenchmarkReport, out_dir: &Path) -> Result<(), std::io::Error> {
    fs::create_dir_all(out_dir)?;
    let md_path = out_dir.join("sharding_benchmark_report.md");
    let json_path = out_dir.join("sharding_benchmark_report.json");
    fs::write(md_path, format_markdown_report(report))?;
    fs::write(json_path, format_json_report(report))?;
    Ok(())
}
