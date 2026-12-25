//! Deterministic workload generators modeling uniform, Zipfian (`s = 1.1`),
//! and single-key viral spike traffic patterns, plus load-distribution statistics.

use crate::error::ShardError;
use crate::hash::DeterministicRng;

/// Deterministic discrete Zipfian traffic generator (`P(rank = k) ~ 1 / k^s`).
///
/// Precomputes the exact normalized CDF over `num_keys` ranks so sampling runs in
/// `O(log num_keys)` with exact discrete Zipf probabilities.
#[derive(Debug, Clone)]
pub struct ZipfGenerator {
    cdf: Vec<f64>,
    exponent: f64,
    rng: DeterministicRng,
}

impl ZipfGenerator {
    /// Builds a new Zipfian generator over `num_keys` distinct keys with skew `exponent > 0.0`.
    ///
    /// Common production skew for caches and social-media timelines is `s = 1.0..=1.2`.
    pub fn new(num_keys: usize, exponent: f64, seed: u64) -> Result<Self, ShardError> {
        if num_keys == 0 {
            return Err(ShardError::InvalidGeneratorParam {
                reason: "num_keys must be >= 1",
            });
        }
        if !exponent.is_finite() || exponent <= 0.0 {
            return Err(ShardError::InvalidGeneratorParam {
                reason: "Zipf exponent s must be finite and > 0.0",
            });
        }

        let mut cdf = Vec::with_capacity(num_keys);
        let mut total = 0.0_f64;
        for rank in 1..=num_keys {
            total += 1.0 / (rank as f64).powf(exponent);
            cdf.push(total);
        }

        let inv_total = 1.0 / total;
        for entry in &mut cdf {
            *entry *= inv_total;
        }
        if let Some(last) = cdf.last_mut() {
            *last = 1.0;
        }

        Ok(Self {
            cdf,
            exponent,
            rng: DeterministicRng::new(seed),
        })
    }

    /// Returns the Zipf skew exponent `s`.
    pub const fn exponent(&self) -> f64 {
        self.exponent
    }

    /// Returns the number of distinct keys in the Zipfian universe.
    pub fn key_universe(&self) -> usize {
        self.cdf.len()
    }

    /// Samples a zero-based key rank (`0` is the hottest celebrity key).
    #[inline]
    pub fn next_rank(&mut self) -> usize {
        let u = self.rng.next_f64();
        let idx = self.cdf.partition_point(|&p| p < u);
        idx.min(self.cdf.len().saturating_sub(1))
    }

    /// Formats a sampled rank into a deterministic key string (`"zipf-key-{rank:06}"`).
    pub fn next_key(&mut self) -> String {
        let rank = self.next_rank();
        format!("zipf-key-{rank:06}")
    }

    /// Generates `count` Zipfian key indices in `[0, num_keys)`.
    pub fn sample_ranks(&mut self, count: usize) -> Vec<usize> {
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push(self.next_rank());
        }
        out
    }

    /// Theoretical probability mass held by the top `k` hottest keys.
    pub fn top_k_probability(&self, k: usize) -> f64 {
        if k == 0 || self.cdf.is_empty() {
            return 0.0;
        }
        let idx = k.min(self.cdf.len()) - 1;
        self.cdf[idx]
    }
}

/// Generates a workload where `hot_fraction` of requests hit a single viral key
/// and the remaining requests are distributed uniformly across `cold_universe` keys.
#[derive(Debug, Clone)]
pub struct HotKeySpikeGenerator {
    hot_fraction: f64,
    cold_universe: usize,
    rng: DeterministicRng,
}

impl HotKeySpikeGenerator {
    /// Creates a new viral single-key spike generator.
    pub fn new(hot_fraction: f64, cold_universe: usize, seed: u64) -> Result<Self, ShardError> {
        if !hot_fraction.is_finite() || !(0.0..=1.0).contains(&hot_fraction) {
            return Err(ShardError::InvalidGeneratorParam {
                reason: "hot_fraction must be within [0.0, 1.0]",
            });
        }
        if cold_universe == 0 {
            return Err(ShardError::InvalidGeneratorParam {
                reason: "cold_universe must be >= 1",
            });
        }
        Ok(Self {
            hot_fraction,
            cold_universe,
            rng: DeterministicRng::new(seed),
        })
    }

    /// Samples a key index where `0` is the single viral hot key and `1..=cold_universe` are cold keys.
    #[inline]
    pub fn next_key_id(&mut self) -> usize {
        if self.rng.next_f64() < self.hot_fraction {
            0
        } else {
            1 + self.rng.next_usize(self.cold_universe)
        }
    }
}

/// Summary metrics describing shard load distribution across cluster nodes.
#[derive(Debug, Clone, PartialEq)]
pub struct LoadStats {
    /// Total requests routed across all nodes.
    pub total_load: u64,
    /// Minimum load observed on any node.
    pub min_load: u64,
    /// Maximum load observed on any node.
    pub max_load: u64,
    /// Mean load per node (`total_load / node_count`).
    pub mean_load: f64,
    /// Ratio `max_load / mean_load` (`1.00` is ideal perfect balance).
    pub max_to_mean: f64,
    /// Standard deviation of per-node loads.
    pub std_dev: f64,
    /// Coefficient of variation (`std_dev / mean_load`).
    pub cv: f64,
}

impl LoadStats {
    /// Computes distribution summary metrics from per-node load counts.
    pub fn from_loads(loads: &[u64]) -> Self {
        if loads.is_empty() {
            return Self {
                total_load: 0,
                min_load: 0,
                max_load: 0,
                mean_load: 0.0,
                max_to_mean: 0.0,
                std_dev: 0.0,
                cv: 0.0,
            };
        }

        let mut total: u64 = 0;
        let mut min_load = u64::MAX;
        let mut max_load = 0u64;
        for &l in loads {
            total = total.saturating_add(l);
            if l < min_load {
                min_load = l;
            }
            if l > max_load {
                max_load = l;
            }
        }

        let n = loads.len() as f64;
        let mean_load = (total as f64) / n;
        let variance = loads
            .iter()
            .map(|&l| {
                let diff = (l as f64) - mean_load;
                diff * diff
            })
            .sum::<f64>()
            / n;
        let std_dev = variance.sqrt();
        let max_to_mean = if mean_load > 0.0 {
            (max_load as f64) / mean_load
        } else {
            0.0
        };
        let cv = if mean_load > 0.0 {
            std_dev / mean_load
        } else {
            0.0
        };

        Self {
            total_load: total,
            min_load,
            max_load,
            mean_load,
            max_to_mean,
            std_dev,
            cv,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zipf_generator_concentrates_traffic_on_top_keys() {
        let mut zipf = ZipfGenerator::new(10_000, 1.1, 42).expect("valid zipf config");
        let total = 100_000usize;
        let mut top10 = 0usize;
        let mut top1 = 0usize;
        for _ in 0..total {
            let r = zipf.next_rank();
            if r == 0 {
                top1 += 1;
            }
            if r < 10 {
                top10 += 1;
            }
        }
        let hottest_share = (top1 as f64) / (total as f64);
        let top_ten_share = (top10 as f64) / (total as f64);
        assert!(
            hottest_share > 0.12 && hottest_share < 0.22,
            "rank-0 share should be ~16.5% for N=10000, s=1.1; got {hottest_share:.4}"
        );
        assert!(
            top_ten_share > 0.40 && top_ten_share < 0.55,
            "top-10 share should be ~48%; got {top_ten_share:.4}"
        );
    }

    #[test]
    fn zipf_rejects_invalid_parameters() {
        assert!(ZipfGenerator::new(0, 1.1, 1).is_err());
        assert!(ZipfGenerator::new(100, 0.0, 1).is_err());
        assert!(ZipfGenerator::new(100, -1.0, 1).is_err());
        assert!(ZipfGenerator::new(100, f64::NAN, 1).is_err());
    }

    #[test]
    fn load_stats_computes_exact_balance_metrics() {
        let stats = LoadStats::from_loads(&[100, 100, 100, 100]);
        assert_eq!(stats.total_load, 400);
        assert_eq!(stats.min_load, 100);
        assert_eq!(stats.max_load, 100);
        assert!((stats.max_to_mean - 1.0).abs() < 1e-12);
        assert!(stats.std_dev.abs() < 1e-12);
    }
}
