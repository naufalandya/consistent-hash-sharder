//! Production shard-routing algorithms behind a shared [`ShardRouter`] trait.
//!
//! Includes four routers spanning classic baselines to Google's Bounded-Load Consistent Hashing:
//!
//! 1. [`ModuloRouter`]: Naive `hash(key) % total_weight` baseline demonstrating cache-miss
//!    avalanches (`~(N-1)/N` key remapping) on cluster resize.
//! 2. [`ConsistentHashRing`]: Virtual-node ring (`vnodes = 150` default, `O(log(N * V))` binary
//!    search over a cache-friendly contiguous sorted token array).
//! 3. [`BoundedLoadRouter`]: Google Bounded-Load Consistent Hashing (Mirrokni, Thorup,
//!    Zadimoghaddam), enforcing strict per-node capacity caps `ceil(c * total_load * w_i / W)`
//!    with `c = 1.25` by spilling hot requests clockwise along the ring.
//! 4. [`RendezvousRouter`]: Highest Random Weight (HRW) Rendezvous Hashing with zero ring
//!    memory overhead, exact weighted proportional assignment, and mathematically minimal `1/N`
//!    key movement.

use std::collections::{BTreeMap, HashSet};

use crate::error::ShardError;
use crate::hash::{hash_bytes, hash_node, hash_pair, hash_vnode};

/// Default virtual nodes per unit of node weight for ring-based routers.
pub const DEFAULT_VNODES: usize = 150;

/// Default load-bound multiplier `c = 1.25` for [`BoundedLoadRouter`].
pub const DEFAULT_LOAD_FACTOR: f64 = 1.25;

/// Cluster node specification with a unique identifier and positive relative capacity weight.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeSpec {
    /// Unique identifier for the shard/node (e.g., `"shard-00"` or `"10.0.1.12:6379"`).
    pub id: String,
    /// Relative capacity weight (`1` = baseline node, `2` = 2x capacity node).
    pub weight: u32,
}

impl NodeSpec {
    /// Creates a new validated node specification with the given `id` and `weight >= 1`.
    pub fn new(id: impl Into<String>, weight: u32) -> Result<Self, ShardError> {
        let id = id.into();
        if id.is_empty() {
            return Err(ShardError::EmptyNodeId);
        }
        if weight == 0 {
            return Err(ShardError::InvalidWeight {
                node_id: id,
                weight,
            });
        }
        Ok(Self { id, weight })
    }

    /// Creates a node specification with unit weight (`weight = 1`).
    pub fn uniform(id: impl Into<String>) -> Result<Self, ShardError> {
        Self::new(id, 1)
    }
}

/// Shared interface implemented by all shard routers in this crate.
pub trait ShardRouter {
    /// Human-readable algorithm name for reporting and telemetry.
    fn name(&self) -> &'static str;

    /// Routes `key` to its primary owner node identifier.
    fn route(&self, key: &[u8]) -> Result<&str, ShardError>;

    /// Routes `key` to up to `count` distinct physical nodes in preference order
    /// (useful for replication factor `RF > 1` or hedged reads).
    fn route_n(&self, key: &[u8], count: usize) -> Result<Vec<&str>, ShardError>;

    /// Adds a node to the cluster topology.
    fn add_node(&mut self, node: NodeSpec) -> Result<(), ShardError>;

    /// Removes a node from the cluster topology by identifier.
    fn remove_node(&mut self, node_id: &str) -> Result<(), ShardError>;

    /// Returns the number of physical nodes currently in the cluster.
    fn node_count(&self) -> usize;

    /// Returns all configured node specifications.
    fn nodes(&self) -> Vec<&NodeSpec>;
}

// ---------------------------------------------------------------------------
// 1. ModuloRouter (naive baseline)
// ---------------------------------------------------------------------------

/// Naive modulo router (`hash(key) % total_weight`) used as a baseline to quantify
/// key-movement catastrophe during cluster resize.
#[derive(Debug, Clone)]
pub struct ModuloRouter {
    nodes: Vec<NodeSpec>,
    prefix_weights: Vec<u64>,
    total_weight: u64,
    all_unit_weight: bool,
}

impl ModuloRouter {
    /// Constructs a new `ModuloRouter` from the provided nodes.
    pub fn new(nodes: impl IntoIterator<Item = NodeSpec>) -> Result<Self, ShardError> {
        let mut router = Self {
            nodes: Vec::new(),
            prefix_weights: Vec::new(),
            total_weight: 0,
            all_unit_weight: true,
        };
        for node in nodes {
            router.add_node(node)?;
        }
        Ok(router)
    }

    fn rebuild_index(&mut self) {
        self.prefix_weights.clear();
        self.total_weight = 0;
        self.all_unit_weight = true;
        for node in &self.nodes {
            if node.weight != 1 {
                self.all_unit_weight = false;
            }
            self.total_weight = self.total_weight.saturating_add(u64::from(node.weight));
            self.prefix_weights.push(self.total_weight);
        }
    }

    #[inline]
    fn primary_index(&self, key: &[u8]) -> Result<usize, ShardError> {
        if self.nodes.is_empty() {
            return Err(ShardError::EmptyCluster);
        }
        let h = hash_bytes(key);
        if self.all_unit_weight {
            Ok((h % (self.nodes.len() as u64)) as usize)
        } else {
            let slot = h % self.total_weight;
            Ok(self.prefix_weights.partition_point(|&cum| cum <= slot))
        }
    }
}

impl ShardRouter for ModuloRouter {
    fn name(&self) -> &'static str {
        "Modulo (hash % N)"
    }

    #[inline]
    fn route(&self, key: &[u8]) -> Result<&str, ShardError> {
        let idx = self.primary_index(key)?;
        Ok(self.nodes[idx].id.as_str())
    }

    fn route_n(&self, key: &[u8], count: usize) -> Result<Vec<&str>, ShardError> {
        if count == 0 {
            return Err(ShardError::InvalidReplicaCount { requested: 0 });
        }
        let start = self.primary_index(key)?;
        let take = count.min(self.nodes.len());
        let mut out = Vec::with_capacity(take);
        for offset in 0..take {
            let idx = (start + offset) % self.nodes.len();
            out.push(self.nodes[idx].id.as_str());
        }
        Ok(out)
    }

    fn add_node(&mut self, node: NodeSpec) -> Result<(), ShardError> {
        if node.id.is_empty() {
            return Err(ShardError::EmptyNodeId);
        }
        if node.weight == 0 {
            return Err(ShardError::InvalidWeight {
                node_id: node.id,
                weight: node.weight,
            });
        }
        if self.nodes.iter().any(|n| n.id == node.id) {
            return Err(ShardError::DuplicateNode { node_id: node.id });
        }
        self.nodes.push(node);
        self.rebuild_index();
        Ok(())
    }

    fn remove_node(&mut self, node_id: &str) -> Result<(), ShardError> {
        let Some(pos) = self.nodes.iter().position(|n| n.id == node_id) else {
            return Err(ShardError::NodeNotFound {
                node_id: node_id.to_owned(),
            });
        };
        self.nodes.remove(pos);
        self.rebuild_index();
        Ok(())
    }

    fn node_count(&self) -> usize {
        self.nodes.len()
    }

    fn nodes(&self) -> Vec<&NodeSpec> {
        self.nodes.iter().collect()
    }
}

// ---------------------------------------------------------------------------
// 2. ConsistentHashRing (classic virtual-node ring)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RingEntry {
    token: u64,
    node_idx: usize,
}

/// Classic consistent-hashing ring with configurable virtual nodes (`vnodes`) per unit weight.
///
/// Virtual-node tokens are stored in a contiguous sorted `Vec` for CPU-cache-friendly
/// `O(log(N * V))` binary search with zero heap allocations on lookup.
#[derive(Debug, Clone)]
pub struct ConsistentHashRing {
    nodes: Vec<NodeSpec>,
    ring: Vec<RingEntry>,
    vnodes_per_weight: usize,
}

impl ConsistentHashRing {
    /// Constructs a ring with the specified virtual nodes per unit weight (`vnodes >= 1`).
    pub fn new(
        nodes: impl IntoIterator<Item = NodeSpec>,
        vnodes_per_weight: usize,
    ) -> Result<Self, ShardError> {
        if vnodes_per_weight == 0 {
            return Err(ShardError::InvalidVnodes {
                vnodes: vnodes_per_weight,
            });
        }
        let mut ring = Self {
            nodes: Vec::new(),
            ring: Vec::new(),
            vnodes_per_weight,
        };
        for node in nodes {
            ring.validate_and_push(node)?;
        }
        ring.rebuild_ring();
        Ok(ring)
    }

    /// Constructs a ring using [`DEFAULT_VNODES`] (`150`).
    pub fn with_default_vnodes(
        nodes: impl IntoIterator<Item = NodeSpec>,
    ) -> Result<Self, ShardError> {
        Self::new(nodes, DEFAULT_VNODES)
    }

    /// Returns the configured virtual nodes per unit weight.
    pub const fn vnodes_per_weight(&self) -> usize {
        self.vnodes_per_weight
    }

    /// Returns the total number of virtual-node tokens currently placed on the ring.
    pub fn total_vnodes(&self) -> usize {
        self.ring.len()
    }

    fn validate_and_push(&mut self, node: NodeSpec) -> Result<(), ShardError> {
        if node.id.is_empty() {
            return Err(ShardError::EmptyNodeId);
        }
        if node.weight == 0 {
            return Err(ShardError::InvalidWeight {
                node_id: node.id,
                weight: node.weight,
            });
        }
        if self.nodes.iter().any(|n| n.id == node.id) {
            return Err(ShardError::DuplicateNode { node_id: node.id });
        }
        self.nodes.push(node);
        Ok(())
    }

    fn rebuild_ring(&mut self) {
        let total_tokens: usize = self
            .nodes
            .iter()
            .map(|n| (n.weight as usize).saturating_mul(self.vnodes_per_weight))
            .sum();
        self.ring.clear();
        self.ring.reserve(total_tokens);

        for (node_idx, node) in self.nodes.iter().enumerate() {
            let count = (node.weight as usize).saturating_mul(self.vnodes_per_weight);
            for replica in 0..count {
                let token = hash_vnode(&node.id, replica as u32);
                self.ring.push(RingEntry { token, node_idx });
            }
        }

        // Break rare 64-bit token ties deterministically by node ID.
        self.ring.sort_unstable_by(|a, b| {
            a.token
                .cmp(&b.token)
                .then_with(|| self.nodes[a.node_idx].id.cmp(&self.nodes[b.node_idx].id))
        });
    }

    #[inline]
    fn start_position(&self, key: &[u8]) -> Result<usize, ShardError> {
        if self.ring.is_empty() {
            return Err(ShardError::EmptyCluster);
        }
        let h = hash_bytes(key);
        let pos = self.ring.partition_point(|entry| entry.token < h);
        Ok(if pos == self.ring.len() { 0 } else { pos })
    }
}

impl ShardRouter for ConsistentHashRing {
    fn name(&self) -> &'static str {
        "Consistent Hash Ring (v=150)"
    }

    #[inline]
    fn route(&self, key: &[u8]) -> Result<&str, ShardError> {
        let pos = self.start_position(key)?;
        Ok(self.nodes[self.ring[pos].node_idx].id.as_str())
    }

    fn route_n(&self, key: &[u8], count: usize) -> Result<Vec<&str>, ShardError> {
        if count == 0 {
            return Err(ShardError::InvalidReplicaCount { requested: 0 });
        }
        let start = self.start_position(key)?;
        let target = count.min(self.nodes.len());
        let mut selected = Vec::with_capacity(target);
        let mut seen = HashSet::with_capacity(target);

        let ring_len = self.ring.len();
        for offset in 0..ring_len {
            let entry = self.ring[(start + offset) % ring_len];
            if seen.insert(entry.node_idx) {
                selected.push(self.nodes[entry.node_idx].id.as_str());
                if selected.len() == target {
                    break;
                }
            }
        }
        Ok(selected)
    }

    fn add_node(&mut self, node: NodeSpec) -> Result<(), ShardError> {
        self.validate_and_push(node)?;
        self.rebuild_ring();
        Ok(())
    }

    fn remove_node(&mut self, node_id: &str) -> Result<(), ShardError> {
        let Some(pos) = self.nodes.iter().position(|n| n.id == node_id) else {
            return Err(ShardError::NodeNotFound {
                node_id: node_id.to_owned(),
            });
        };
        self.nodes.remove(pos);
        self.rebuild_ring();
        Ok(())
    }

    fn node_count(&self) -> usize {
        self.nodes.len()
    }

    fn nodes(&self) -> Vec<&NodeSpec> {
        self.nodes.iter().collect()
    }
}

// ---------------------------------------------------------------------------
// 3. BoundedLoadRouter (Google Bounded-Load Consistent Hashing)
// ---------------------------------------------------------------------------

/// Google Bounded-Load Consistent Hashing router (Mirrokni, Thorup, Zadimoghaddam).
///
/// Enforces a strict per-node capacity ceiling:
///
/// `cap(i) = ceil(c * (total_load + 1) * weight(i) / total_weight)`
///
/// where `c > 1.0` (typically `1.25`). When a hot key pushes its primary shard to `cap(i)`,
/// subsequent requests spill clockwise along the ring to the first distinct node strictly
/// below its capacity ceiling, preventing single-shard meltdowns under heavy Zipfian skew.
#[derive(Debug, Clone)]
pub struct BoundedLoadRouter {
    nodes: Vec<NodeSpec>,
    ring: Vec<RingEntry>,
    loads: Vec<u64>,
    total_load: u64,
    total_weight: u64,
    vnodes_per_weight: usize,
    load_factor: f64,
}

impl BoundedLoadRouter {
    /// Creates a new bounded-load consistent hashing router.
    pub fn new(
        nodes: impl IntoIterator<Item = NodeSpec>,
        vnodes_per_weight: usize,
        load_factor: f64,
    ) -> Result<Self, ShardError> {
        if vnodes_per_weight == 0 {
            return Err(ShardError::InvalidVnodes {
                vnodes: vnodes_per_weight,
            });
        }
        if !load_factor.is_finite() || load_factor <= 1.0 {
            return Err(ShardError::InvalidLoadFactor { load_factor });
        }

        let mut router = Self {
            nodes: Vec::new(),
            ring: Vec::new(),
            loads: Vec::new(),
            total_load: 0,
            total_weight: 0,
            vnodes_per_weight,
            load_factor,
        };
        for node in nodes {
            router.validate_and_push(node)?;
        }
        router.rebuild_ring();
        Ok(router)
    }

    /// Creates a bounded-load router with [`DEFAULT_VNODES`] (`150`) and
    /// [`DEFAULT_LOAD_FACTOR`] (`1.25`).
    pub fn with_defaults(nodes: impl IntoIterator<Item = NodeSpec>) -> Result<Self, ShardError> {
        Self::new(nodes, DEFAULT_VNODES, DEFAULT_LOAD_FACTOR)
    }

    /// Returns the configured load bound multiplier `c`.
    pub const fn load_factor(&self) -> f64 {
        self.load_factor
    }

    /// Returns the total tracked load across all nodes.
    pub const fn total_load(&self) -> u64 {
        self.total_load
    }

    /// Computes the capacity ceiling for node index `node_idx` given `prospective_total_load`.
    #[inline]
    fn capacity_for_index(&self, node_idx: usize, prospective_total_load: u64) -> u64 {
        let weight = f64::from(self.nodes[node_idx].weight);
        let raw = (self.load_factor * (prospective_total_load as f64) * weight)
            / (self.total_weight as f64);
        let cap = raw.ceil() as u64;
        cap.max(1)
    }

    /// Returns the current capacity ceiling for a given `node_id` at the current `total_load`.
    pub fn current_capacity_cap(&self, node_id: &str) -> Result<u64, ShardError> {
        let Some(idx) = self.nodes.iter().position(|n| n.id == node_id) else {
            return Err(ShardError::NodeNotFound {
                node_id: node_id.to_owned(),
            });
        };
        Ok(self.capacity_for_index(idx, self.total_load.max(1)))
    }

    /// Returns a sorted map of `node_id -> current_load`.
    pub fn node_loads(&self) -> BTreeMap<&str, u64> {
        self.nodes
            .iter()
            .zip(self.loads.iter())
            .map(|(node, &load)| (node.id.as_str(), load))
            .collect()
    }

    /// Returns raw per-node load counts in internal node order.
    pub fn load_slice(&self) -> &[u64] {
        &self.loads
    }

    /// Resets all tracked per-node loads to zero.
    pub fn reset_loads(&mut self) {
        self.loads.fill(0);
        self.total_load = 0;
    }

    /// Releases one unit of active load from `node_id` (e.g., when an in-flight request completes).
    pub fn release_load(&mut self, node_id: &str) -> Result<(), ShardError> {
        let Some(idx) = self.nodes.iter().position(|n| n.id == node_id) else {
            return Err(ShardError::NodeNotFound {
                node_id: node_id.to_owned(),
            });
        };
        if self.loads[idx] > 0 {
            self.loads[idx] -= 1;
            self.total_load = self.total_load.saturating_sub(1);
        }
        Ok(())
    }

    /// Routes `key` under the bounded-load capacity constraint and increments the selected
    /// node's active load by `1`.
    ///
    /// By the pigeonhole principle (`sum_i ceil(c * (L + 1) * w_i / W) >= c * (L + 1) > L + 1`
    /// for `c > 1.0`), a non-full node is mathematically guaranteed to exist on the ring.
    #[inline]
    pub fn route_and_record(&mut self, key: &[u8]) -> Result<&str, ShardError> {
        let node_idx = self.select_bounded_node_index(key)?;
        self.loads[node_idx] = self.loads[node_idx].saturating_add(1);
        self.total_load = self.total_load.saturating_add(1);
        Ok(self.nodes[node_idx].id.as_str())
    }

    /// Returns the index of the first clockwise node below its prospective capacity cap.
    #[inline]
    fn select_bounded_node_index(&self, key: &[u8]) -> Result<usize, ShardError> {
        if self.ring.is_empty() {
            return Err(ShardError::EmptyCluster);
        }
        let h = hash_bytes(key);
        let pos = self.ring.partition_point(|entry| entry.token < h);
        let start = if pos == self.ring.len() { 0 } else { pos };
        let prospective_total = self.total_load.saturating_add(1);

        // Fast path: primary ring owner is below capacity (true for the vast majority of keys).
        let primary_idx = self.ring[start].node_idx;
        if self.loads[primary_idx] < self.capacity_for_index(primary_idx, prospective_total) {
            return Ok(primary_idx);
        }

        // Spill clockwise along the ring until a physical node under capacity is found.
        let ring_len = self.ring.len();
        for offset in 1..ring_len {
            let candidate = self.ring[(start + offset) % ring_len].node_idx;
            if self.loads[candidate] < self.capacity_for_index(candidate, prospective_total) {
                return Ok(candidate);
            }
        }

        // Defensive fallback (unreachable for c > 1.0 without integer overflow): pick least-loaded node.
        let mut best_idx = 0usize;
        let mut best_ratio = f64::INFINITY;
        for (idx, (&load, node)) in self.loads.iter().zip(self.nodes.iter()).enumerate() {
            let ratio = (load as f64) / f64::from(node.weight);
            if ratio < best_ratio {
                best_ratio = ratio;
                best_idx = idx;
            }
        }
        Ok(best_idx)
    }

    fn validate_and_push(&mut self, node: NodeSpec) -> Result<(), ShardError> {
        if node.id.is_empty() {
            return Err(ShardError::EmptyNodeId);
        }
        if node.weight == 0 {
            return Err(ShardError::InvalidWeight {
                node_id: node.id,
                weight: node.weight,
            });
        }
        if self.nodes.iter().any(|n| n.id == node.id) {
            return Err(ShardError::DuplicateNode { node_id: node.id });
        }
        self.total_weight = self.total_weight.saturating_add(u64::from(node.weight));
        self.nodes.push(node);
        self.loads.push(0);
        Ok(())
    }

    fn rebuild_ring(&mut self) {
        let total_tokens: usize = self
            .nodes
            .iter()
            .map(|n| (n.weight as usize).saturating_mul(self.vnodes_per_weight))
            .sum();
        self.ring.clear();
        self.ring.reserve(total_tokens);

        for (node_idx, node) in self.nodes.iter().enumerate() {
            let count = (node.weight as usize).saturating_mul(self.vnodes_per_weight);
            for replica in 0..count {
                let token = hash_vnode(&node.id, replica as u32);
                self.ring.push(RingEntry { token, node_idx });
            }
        }

        self.ring.sort_unstable_by(|a, b| {
            a.token
                .cmp(&b.token)
                .then_with(|| self.nodes[a.node_idx].id.cmp(&self.nodes[b.node_idx].id))
        });
    }
}

impl ShardRouter for BoundedLoadRouter {
    fn name(&self) -> &'static str {
        "Bounded-Load Ring (c=1.25)"
    }

    #[inline]
    fn route(&self, key: &[u8]) -> Result<&str, ShardError> {
        let idx = self.select_bounded_node_index(key)?;
        Ok(self.nodes[idx].id.as_str())
    }

    fn route_n(&self, key: &[u8], count: usize) -> Result<Vec<&str>, ShardError> {
        if count == 0 {
            return Err(ShardError::InvalidReplicaCount { requested: 0 });
        }
        if self.ring.is_empty() {
            return Err(ShardError::EmptyCluster);
        }
        let h = hash_bytes(key);
        let pos = self.ring.partition_point(|entry| entry.token < h);
        let start = if pos == self.ring.len() { 0 } else { pos };
        let target = count.min(self.nodes.len());
        let prospective_total = self.total_load.saturating_add(1);

        let mut selected = Vec::with_capacity(target);
        let mut seen = HashSet::with_capacity(target);
        let ring_len = self.ring.len();

        // First pass: prefer distinct clockwise nodes strictly below capacity.
        for offset in 0..ring_len {
            let idx = self.ring[(start + offset) % ring_len].node_idx;
            if self.loads[idx] < self.capacity_for_index(idx, prospective_total) && seen.insert(idx)
            {
                selected.push(self.nodes[idx].id.as_str());
                if selected.len() == target {
                    return Ok(selected);
                }
            }
        }

        // Second pass: fill any remaining replica slots if count exceeds currently under-cap nodes.
        for offset in 0..ring_len {
            let idx = self.ring[(start + offset) % ring_len].node_idx;
            if seen.insert(idx) {
                selected.push(self.nodes[idx].id.as_str());
                if selected.len() == target {
                    break;
                }
            }
        }
        Ok(selected)
    }

    fn add_node(&mut self, node: NodeSpec) -> Result<(), ShardError> {
        self.validate_and_push(node)?;
        self.rebuild_ring();
        Ok(())
    }

    fn remove_node(&mut self, node_id: &str) -> Result<(), ShardError> {
        let Some(pos) = self.nodes.iter().position(|n| n.id == node_id) else {
            return Err(ShardError::NodeNotFound {
                node_id: node_id.to_owned(),
            });
        };
        let removed_node = self.nodes.remove(pos);
        let removed_load = self.loads.remove(pos);
        self.total_weight = self
            .total_weight
            .saturating_sub(u64::from(removed_node.weight));
        self.total_load = self.total_load.saturating_sub(removed_load);
        self.rebuild_ring();
        Ok(())
    }

    fn node_count(&self) -> usize {
        self.nodes.len()
    }

    fn nodes(&self) -> Vec<&NodeSpec> {
        self.nodes.iter().collect()
    }
}

// ---------------------------------------------------------------------------
// 4. RendezvousRouter (Highest Random Weight / HRW)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct HrwNode {
    spec: NodeSpec,
    node_hash: u64,
    weight_f64: f64,
}

/// Highest Random Weight (HRW) Rendezvous Hashing router.
///
/// Requires zero virtual-node ring memory (`O(N)` memory), delivers mathematically optimal
/// `1/N` key movement on topology changes, and uses exact weighted exponential scoring
/// (`w_i / -ln(u_i)`) for heterogeneous node weights with an integer fast path when all
/// node weights are equal.
#[derive(Debug, Clone)]
pub struct RendezvousRouter {
    nodes: Vec<HrwNode>,
    all_unit_weight: bool,
}

impl RendezvousRouter {
    /// Constructs a new Rendezvous (HRW) router from the given nodes.
    pub fn new(nodes: impl IntoIterator<Item = NodeSpec>) -> Result<Self, ShardError> {
        let mut router = Self {
            nodes: Vec::new(),
            all_unit_weight: true,
        };
        for node in nodes {
            router.add_node(node)?;
        }
        Ok(router)
    }

    #[inline]
    fn weighted_score(key_hash: u64, node: &HrwNode) -> f64 {
        // Convert 64-bit uniform hash to open interval (0, 1) using 53-bit mantissa precision.
        const INV_TWO_53: f64 = 1.0 / ((1u64 << 53) as f64);
        let h = hash_pair(key_hash, node.node_hash);
        let u = (((h >> 11) as f64) + 0.5) * INV_TWO_53;
        // Larger score wins; P(node i wins) = w_i / sum_j w_j exactly.
        node.weight_f64 / (-u.ln())
    }

    fn refresh_unit_weight_flag(&mut self) {
        self.all_unit_weight = self.nodes.iter().all(|n| n.spec.weight == 1);
    }
}

impl ShardRouter for RendezvousRouter {
    fn name(&self) -> &'static str {
        "Rendezvous (HRW)"
    }

    #[inline]
    fn route(&self, key: &[u8]) -> Result<&str, ShardError> {
        if self.nodes.is_empty() {
            return Err(ShardError::EmptyCluster);
        }
        let key_hash = hash_bytes(key);

        if self.all_unit_weight {
            let mut best_idx = 0usize;
            let mut best_score = hash_pair(key_hash, self.nodes[0].node_hash);
            for (idx, node) in self.nodes.iter().enumerate().skip(1) {
                let score = hash_pair(key_hash, node.node_hash);
                if score > best_score
                    || (score == best_score && node.spec.id < self.nodes[best_idx].spec.id)
                {
                    best_score = score;
                    best_idx = idx;
                }
            }
            Ok(self.nodes[best_idx].spec.id.as_str())
        } else {
            let mut best_idx = 0usize;
            let mut best_score = Self::weighted_score(key_hash, &self.nodes[0]);
            for (idx, node) in self.nodes.iter().enumerate().skip(1) {
                let score = Self::weighted_score(key_hash, node);
                if score > best_score {
                    best_score = score;
                    best_idx = idx;
                }
            }
            Ok(self.nodes[best_idx].spec.id.as_str())
        }
    }

    fn route_n(&self, key: &[u8], count: usize) -> Result<Vec<&str>, ShardError> {
        if count == 0 {
            return Err(ShardError::InvalidReplicaCount { requested: 0 });
        }
        if self.nodes.is_empty() {
            return Err(ShardError::EmptyCluster);
        }
        let key_hash = hash_bytes(key);
        let target = count.min(self.nodes.len());

        if self.all_unit_weight {
            let mut scored: Vec<(u64, usize)> = self
                .nodes
                .iter()
                .enumerate()
                .map(|(idx, node)| (hash_pair(key_hash, node.node_hash), idx))
                .collect();
            scored.sort_unstable_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| self.nodes[a.1].spec.id.cmp(&self.nodes[b.1].spec.id))
            });
            Ok(scored
                .into_iter()
                .take(target)
                .map(|(_, idx)| self.nodes[idx].spec.id.as_str())
                .collect())
        } else {
            let mut scored: Vec<(f64, usize)> = self
                .nodes
                .iter()
                .enumerate()
                .map(|(idx, node)| (Self::weighted_score(key_hash, node), idx))
                .collect();
            scored.sort_unstable_by(|a, b| {
                b.0.total_cmp(&a.0)
                    .then_with(|| self.nodes[a.1].spec.id.cmp(&self.nodes[b.1].spec.id))
            });
            Ok(scored
                .into_iter()
                .take(target)
                .map(|(_, idx)| self.nodes[idx].spec.id.as_str())
                .collect())
        }
    }

    fn add_node(&mut self, node: NodeSpec) -> Result<(), ShardError> {
        if node.id.is_empty() {
            return Err(ShardError::EmptyNodeId);
        }
        if node.weight == 0 {
            return Err(ShardError::InvalidWeight {
                node_id: node.id,
                weight: node.weight,
            });
        }
        if self.nodes.iter().any(|n| n.spec.id == node.id) {
            return Err(ShardError::DuplicateNode { node_id: node.id });
        }
        let node_hash = hash_node(&node.id);
        let weight_f64 = f64::from(node.weight);
        if node.weight != 1 {
            self.all_unit_weight = false;
        }
        self.nodes.push(HrwNode {
            spec: node,
            node_hash,
            weight_f64,
        });
        Ok(())
    }

    fn remove_node(&mut self, node_id: &str) -> Result<(), ShardError> {
        let Some(pos) = self.nodes.iter().position(|n| n.spec.id == node_id) else {
            return Err(ShardError::NodeNotFound {
                node_id: node_id.to_owned(),
            });
        };
        self.nodes.remove(pos);
        self.refresh_unit_weight_flag();
        Ok(())
    }

    fn node_count(&self) -> usize {
        self.nodes.len()
    }

    fn nodes(&self) -> Vec<&NodeSpec> {
        self.nodes.iter().map(|n| &n.spec).collect()
    }
}

/// Helper to build `count` uniform node specs named `"shard-00"`, `"shard-01"`, ...
pub fn uniform_nodes(count: usize) -> Vec<NodeSpec> {
    (0..count)
        .map(|i| NodeSpec {
            id: format!("shard-{i:02}"),
            weight: 1,
        })
        .collect()
}
