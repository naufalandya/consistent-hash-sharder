//! Command-line runner for `consistent-hash-sharder` benchmarks and live rebalance demos.

#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use consistent_hash_sharder::benchmark::{
    BenchmarkConfig, format_markdown_report, run_benchmark_suite, write_reports,
};
use consistent_hash_sharder::rebalancer::{LiveShardCluster, execute_verified_transition};
use consistent_hash_sharder::routers::{
    ConsistentHashRing, DEFAULT_LOAD_FACTOR, DEFAULT_VNODES, NodeSpec, ShardRouter, uniform_nodes,
};

fn print_usage() {
    println!(
        "consistent-hash-sharder — Bounded-Load Consistent Hashing & Live Shard Rebalancer

USAGE:
    consistent-hash-sharder benchmark [OPTIONS]
    consistent-hash-sharder rebalance-demo [OPTIONS]

BENCHMARK OPTIONS:
    --keys <N>           Keys / requests per experiment (default: 500000)
    --nodes <N>          Baseline cluster node count (default: 16)
    --vnodes <N>         Virtual nodes per unit weight (default: 150)
    --load-factor <F>    Bounded-load multiplier c > 1.0 (default: 1.25)
    --out-dir <PATH>     Directory for Markdown & JSON reports (default: reports)

REBALANCE-DEMO OPTIONS:
    --keys <N>           Initial keys stored in cluster (default: 25000)
    --nodes <N>          Initial cluster node count (default: 16)
    --vnodes <N>         Virtual nodes per unit weight (default: 150)"
    );
}

fn parse_usize_arg(args: &[String], idx: usize, flag: &str) -> Result<usize, String> {
    let val = args
        .get(idx + 1)
        .ok_or_else(|| format!("missing value for {flag}"))?;
    val.parse::<usize>()
        .map_err(|_| format!("invalid integer '{val}' for {flag}"))
}

fn parse_f64_arg(args: &[String], idx: usize, flag: &str) -> Result<f64, String> {
    let val = args
        .get(idx + 1)
        .ok_or_else(|| format!("missing value for {flag}"))?;
    val.parse::<f64>()
        .map_err(|_| format!("invalid float '{val}' for {flag}"))
}

fn run_benchmark_cli(args: &[String]) -> Result<(), String> {
    let mut cfg = BenchmarkConfig::default();
    let mut out_dir = PathBuf::from("reports");

    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--keys" => {
                cfg.num_keys = parse_usize_arg(args, i, "--keys")?;
                i += 2;
            }
            "--nodes" => {
                cfg.num_nodes = parse_usize_arg(args, i, "--nodes")?;
                i += 2;
            }
            "--vnodes" => {
                cfg.vnodes = parse_usize_arg(args, i, "--vnodes")?;
                i += 2;
            }
            "--load-factor" => {
                cfg.load_factor = parse_f64_arg(args, i, "--load-factor")?;
                i += 2;
            }
            "--out-dir" => {
                let val = args
                    .get(i + 1)
                    .ok_or_else(|| "missing value for --out-dir".to_owned())?;
                out_dir = PathBuf::from(val);
                i += 2;
            }
            "--help" | "-h" => {
                print_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument '{other}'")),
        }
    }

    if cfg.num_nodes < 2 {
        return Err("--nodes must be >= 2 for topology churn experiments".to_owned());
    }
    if cfg.num_keys == 0 {
        return Err("--keys must be >= 1".to_owned());
    }

    let report = run_benchmark_suite(&cfg).map_err(|e| e.to_string())?;
    write_reports(&report, &out_dir).map_err(|e| format!("failed to write reports: {e}"))?;

    println!("{}", format_markdown_report(&report));
    println!(
        "Reports written to:\n  - {}/sharding_benchmark_report.md\n  - {}/sharding_benchmark_report.json",
        out_dir.display(),
        out_dir.display()
    );
    Ok(())
}

fn run_rebalance_demo_cli(args: &[String]) -> Result<(), String> {
    let mut num_keys = 25_000usize;
    let mut num_nodes = 16usize;
    let mut vnodes = DEFAULT_VNODES;

    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--keys" => {
                num_keys = parse_usize_arg(args, i, "--keys")?;
                i += 2;
            }
            "--nodes" => {
                num_nodes = parse_usize_arg(args, i, "--nodes")?;
                i += 2;
            }
            "--vnodes" => {
                vnodes = parse_usize_arg(args, i, "--vnodes")?;
                i += 2;
            }
            "--help" | "-h" => {
                print_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument '{other}'")),
        }
    }

    if num_nodes < 2 {
        return Err("--nodes must be >= 2".to_owned());
    }

    let initial_ring =
        ConsistentHashRing::new(uniform_nodes(num_nodes), vnodes).map_err(|e| e.to_string())?;
    let mut cluster = LiveShardCluster::new(initial_ring);
    let mut oracle = HashMap::with_capacity(num_keys);

    for k in 0..num_keys {
        let key = format!("session:{k:06}");
        let val = format!("initial-state-{k}");
        cluster
            .write(&key, val.clone())
            .map_err(|e| e.to_string())?;
        oracle.insert(key, val);
    }

    // 1. Scale-out N -> N + 1
    let mut scale_out_target = cluster.current_router().clone();
    let new_node = NodeSpec::uniform(format!("shard-{num_nodes:02}")).map_err(|e| e.to_string())?;
    scale_out_target
        .add_node(new_node)
        .map_err(|e| e.to_string())?;
    let scale_out = execute_verified_transition(
        &mut cluster,
        &mut oracle,
        scale_out_target,
        format!("Scale-Out ({num_nodes} -> {})", num_nodes + 1),
        500,
    )
    .map_err(|e| e.to_string())?;

    // 2. Graceful drain N + 1 -> N
    let mut drain_target = cluster.current_router().clone();
    drain_target
        .remove_node("shard-00")
        .map_err(|e| e.to_string())?;
    let drain = execute_verified_transition(
        &mut cluster,
        &mut oracle,
        drain_target,
        format!("Graceful Drain ({} -> {num_nodes})", num_nodes + 1),
        500,
    )
    .map_err(|e| e.to_string())?;

    println!("=== Zero-Downtime Live Dual-Write Rebalance Demo ===");
    println!(
        "Default Bounded-Load reference factor: c = {DEFAULT_LOAD_FACTOR:.2}, vnodes = {vnodes}\n"
    );
    for res in [&scale_out, &drain] {
        println!(
            "[{}] initial={} | moved={} ({:.2}%) | live_writes={} | oracle_reads={} | dropped_writes={} | stale_reads={} | version_guard_saves={}",
            res.scenario,
            res.initial_keys,
            res.keys_moved,
            res.movement_pct,
            res.live_writes_during_migration,
            res.live_reads_verified,
            res.dropped_writes,
            res.stale_reads,
            res.version_guard_saves
        );
    }

    if scale_out.dropped_writes > 0
        || scale_out.stale_reads > 0
        || drain.dropped_writes > 0
        || drain.stale_reads > 0
    {
        return Err("consistency violation detected during live rebalance!".to_owned());
    }
    println!("\nPASS: 0 dropped writes and 0 stale reads verified across all transition phases.");
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("benchmark") => run_benchmark_cli(&args[1..]),
        Some("rebalance-demo") => run_rebalance_demo_cli(&args[1..]),
        Some("--help" | "-h") | None => {
            print_usage();
            Ok(())
        }
        Some(cmd) => Err(format!("unknown subcommand '{cmd}' (use --help for usage)")),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
