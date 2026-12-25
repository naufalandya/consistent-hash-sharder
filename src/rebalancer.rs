//! Zero-downtime live shard rebalancer and dual-write migration state machine.
//!
//! Computes exact minimal key-migration plans during scale-out (`N -> N + 1`) and
//! graceful node drain (`N -> N - 1`), then executes transitions through a strict
//! four-phase state machine:
//!
//! ```text
//! Stable ──▶ DualWriteBackfill ──▶ CutoverRead ──▶ CleanupOld ──▶ Stable
//! ```
//!
//! Version-guarded backfills ensure that background key copies never overwrite newer
//! concurrent dual-writes, yielding **zero dropped writes and zero stale reads** across
//! the entire topology transition.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use crate::error::ShardError;
use crate::routers::{NodeSpec, ShardRouter};

/// Lifecycle phase of a live shard rebalancing operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationPhase {
    /// Normal single-owner operation; reads and writes target the active router.
    Stable,
    /// Writes go to both old and new owners; reads serve from old owners while
    /// historical keys are backfilled with version guards.
    DualWriteBackfill,
    /// Backfill is 100% complete; reads cut over to new owners while writes still
    /// dual-write to allow safe instant rollback.
    CutoverRead,
    /// Reads and writes target new owners exclusively while obsolete copies on old
    /// owners are deleted in batches.
    CleanupOld,
}

impl MigrationPhase {
    /// Returns a human-readable phase label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stable => "Stable",
            Self::DualWriteBackfill => "DualWriteBackfill",
            Self::CutoverRead => "CutoverRead",
            Self::CleanupOld => "CleanupOld",
        }
    }
}

impl fmt::Display for MigrationPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Single key relocation planned during a topology change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationEntry {
    /// Key identifier being relocated.
    pub key: String,
    /// Previous primary owner node.
    pub from_node: String,
    /// New primary owner node.
    pub to_node: String,
}

/// Minimal key-migration plan computed between an existing and target cluster topology.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationPlan {
    /// Total keys evaluated across the cluster keyspace.
    pub total_keys: usize,
    /// Exact minimal list of keys whose owner changes (`from_node != to_node`).
    pub entries: Vec<MigrationEntry>,
    /// Outbound key count grouped by source node.
    pub outbound_by_node: BTreeMap<String, usize>,
    /// Inbound key count grouped by destination node.
    pub inbound_by_node: BTreeMap<String, usize>,
}

impl MigrationPlan {
    /// Computes the exact minimal migration plan between `old_router` and `new_router`
    /// for the supplied key inventory.
    pub fn compute<'a, R1, R2, I>(
        old_router: &R1,
        new_router: &R2,
        keys: I,
    ) -> Result<Self, ShardError>
    where
        R1: ShardRouter,
        R2: ShardRouter,
        I: IntoIterator<Item = &'a str>,
    {
        let mut total_keys = 0usize;
        let mut entries = Vec::new();
        let mut outbound_by_node: BTreeMap<String, usize> = BTreeMap::new();
        let mut inbound_by_node: BTreeMap<String, usize> = BTreeMap::new();

        for key in keys {
            total_keys += 1;
            let old_owner = old_router.route(key.as_bytes())?;
            let new_owner = new_router.route(key.as_bytes())?;
            if old_owner != new_owner {
                *outbound_by_node.entry(old_owner.to_owned()).or_insert(0) += 1;
                *inbound_by_node.entry(new_owner.to_owned()).or_insert(0) += 1;
                entries.push(MigrationEntry {
                    key: key.to_owned(),
                    from_node: old_owner.to_owned(),
                    to_node: new_owner.to_owned(),
                });
            }
        }

        Ok(Self {
            total_keys,
            entries,
            outbound_by_node,
            inbound_by_node,
        })
    }

    /// Computes a scale-out plan (`N -> N + 1`) by cloning `current_router` and adding `new_node`.
    pub fn plan_scale_out<'a, R, I>(
        current_router: &R,
        new_node: NodeSpec,
        keys: I,
    ) -> Result<Self, ShardError>
    where
        R: ShardRouter + Clone,
        I: IntoIterator<Item = &'a str>,
    {
        let mut target = current_router.clone();
        target.add_node(new_node)?;
        Self::compute(current_router, &target, keys)
    }

    /// Computes a graceful node-drain plan (`N -> N - 1`) by cloning `current_router`
    /// and removing `drain_node_id`.
    pub fn plan_graceful_drain<'a, R, I>(
        current_router: &R,
        drain_node_id: &str,
        keys: I,
    ) -> Result<Self, ShardError>
    where
        R: ShardRouter + Clone,
        I: IntoIterator<Item = &'a str>,
    {
        let mut target = current_router.clone();
        target.remove_node(drain_node_id)?;
        Self::compute(current_router, &target, keys)
    }

    /// Number of keys requiring migration.
    pub fn moved_keys(&self) -> usize {
        self.entries.len()
    }

    /// Fraction of keys moved in `[0.0, 1.0]`.
    pub fn movement_ratio(&self) -> f64 {
        if self.total_keys == 0 {
            0.0
        } else {
            (self.entries.len() as f64) / (self.total_keys as f64)
        }
    }
}

/// Versioned value stored inside a shard to enforce monotonic backfill safety.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedValue {
    /// Stored payload.
    pub value: String,
    /// Monotonically increasing write version assigned by the cluster coordinator.
    pub version: u64,
}

/// Operational counters recorded by [`LiveShardCluster`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RebalanceMetrics {
    /// Total client writes accepted across all phases.
    pub writes_served: u64,
    /// Writes mirrored to both old and new owners during dual-write phases.
    pub dual_writes: u64,
    /// Historical key copies applied during backfill.
    pub backfill_applied: u64,
    /// Backfill copies skipped because a newer concurrent dual-write already existed on target.
    pub backfill_skipped_newer: u64,
    /// Obsolete key entries deleted from old owners during cleanup.
    pub cleanup_deletes: u64,
    /// Total state-machine phase transitions completed.
    pub phase_transitions: u64,
}

/// Simulated multi-shard KV cluster executing zero-downtime live topology migrations.
#[derive(Debug, Clone)]
pub struct LiveShardCluster<R: ShardRouter + Clone> {
    current_router: R,
    target_router: Option<R>,
    phase: MigrationPhase,
    shards: BTreeMap<String, HashMap<String, VersionedValue>>,
    next_version: u64,
    pending_backfill: Vec<MigrationEntry>,
    pending_cleanup: Vec<MigrationEntry>,
    metrics: RebalanceMetrics,
}

impl<R: ShardRouter + Clone> LiveShardCluster<R> {
    /// Initializes a stable multi-shard cluster backed by `router`.
    pub fn new(router: R) -> Self {
        let mut shards = BTreeMap::new();
        for node in router.nodes() {
            shards.insert(node.id.clone(), HashMap::new());
        }
        Self {
            current_router: router,
            target_router: None,
            phase: MigrationPhase::Stable,
            shards,
            next_version: 1,
            pending_backfill: Vec::new(),
            pending_cleanup: Vec::new(),
            metrics: RebalanceMetrics::default(),
        }
    }

    /// Returns the active migration phase.
    pub const fn phase(&self) -> MigrationPhase {
        self.phase
    }

    /// Returns a reference to the currently committed router.
    pub const fn current_router(&self) -> &R {
        &self.current_router
    }

    /// Returns recorded migration telemetry metrics.
    pub const fn metrics(&self) -> &RebalanceMetrics {
        &self.metrics
    }

    /// Returns the number of keys remaining in the backfill queue.
    pub fn backfill_remaining(&self) -> usize {
        self.pending_backfill.len()
    }

    /// Returns the number of obsolete keys remaining in the cleanup queue.
    pub fn cleanup_remaining(&self) -> usize {
        self.pending_cleanup.len()
    }

    /// Returns per-shard key counts for observability and assertions.
    pub fn shard_key_counts(&self) -> BTreeMap<&str, usize> {
        self.shards
            .iter()
            .map(|(node_id, store)| (node_id.as_str(), store.len()))
            .collect()
    }

    /// Writes `key = value` according to the active migration phase, returning the assigned version.
    pub fn write(&mut self, key: &str, value: impl Into<String>) -> Result<u64, ShardError> {
        let version = self.next_version;
        self.next_version = self.next_version.saturating_add(1);
        let entry = VersionedValue {
            value: value.into(),
            version,
        };

        match self.phase {
            MigrationPhase::Stable => {
                let owner = self.current_router.route(key.as_bytes())?.to_owned();
                self.upsert_versioned(&owner, key, entry);
            }
            MigrationPhase::DualWriteBackfill | MigrationPhase::CutoverRead => {
                let old_owner = self.current_router.route(key.as_bytes())?.to_owned();
                let target =
                    self.target_router
                        .as_ref()
                        .ok_or(ShardError::InvalidMigrationState {
                            current: self.phase.as_str(),
                            attempted: "write(missing target router)",
                        })?;
                let new_owner = target.route(key.as_bytes())?.to_owned();

                if old_owner == new_owner {
                    self.upsert_versioned(&old_owner, key, entry);
                } else {
                    self.upsert_versioned(&old_owner, key, entry.clone());
                    self.upsert_versioned(&new_owner, key, entry);
                    self.metrics.dual_writes += 1;
                    // If a brand-new key is created on an old owner while migrating,
                    // schedule its obsolete copy for cleanup so no orphan stays behind.
                    if self.phase == MigrationPhase::DualWriteBackfill
                        || self.phase == MigrationPhase::CutoverRead
                    {
                        self.pending_cleanup.push(MigrationEntry {
                            key: key.to_owned(),
                            from_node: old_owner,
                            to_node: new_owner,
                        });
                    }
                }
            }
            MigrationPhase::CleanupOld => {
                let target =
                    self.target_router
                        .as_ref()
                        .ok_or(ShardError::InvalidMigrationState {
                            current: self.phase.as_str(),
                            attempted: "write(missing target router)",
                        })?;
                let new_owner = target.route(key.as_bytes())?.to_owned();
                self.upsert_versioned(&new_owner, key, entry);
            }
        }

        self.metrics.writes_served += 1;
        Ok(version)
    }

    /// Reads the current value for `key` from the authoritative owner for the active phase.
    pub fn read(&self, key: &str) -> Result<Option<&str>, ShardError> {
        Ok(self.read_versioned(key)?.map(|v| v.value.as_str()))
    }

    /// Reads the versioned entry for `key` from the authoritative owner for the active phase.
    pub fn read_versioned(&self, key: &str) -> Result<Option<&VersionedValue>, ShardError> {
        let owner = match self.phase {
            MigrationPhase::Stable | MigrationPhase::DualWriteBackfill => {
                self.current_router.route(key.as_bytes())?
            }
            MigrationPhase::CutoverRead | MigrationPhase::CleanupOld => {
                let target =
                    self.target_router
                        .as_ref()
                        .ok_or(ShardError::InvalidMigrationState {
                            current: self.phase.as_str(),
                            attempted: "read(missing target router)",
                        })?;
                target.route(key.as_bytes())?
            }
        };

        Ok(self.shards.get(owner).and_then(|store| store.get(key)))
    }

    /// Begins a live migration (`Stable -> DualWriteBackfill`) toward `target_router`.
    pub fn begin_rebalance(&mut self, target_router: R) -> Result<MigrationPlan, ShardError> {
        if self.phase != MigrationPhase::Stable {
            return Err(ShardError::InvalidMigrationState {
                current: self.phase.as_str(),
                attempted: "begin_rebalance",
            });
        }

        // Provision storage maps for any newly added nodes in target_router.
        for node in target_router.nodes() {
            self.shards.entry(node.id.clone()).or_default();
        }

        // Collect deterministic sorted set of all live keys currently in the cluster.
        let all_keys: BTreeSet<String> = self
            .shards
            .values()
            .flat_map(|store| store.keys().cloned())
            .collect();

        let plan = MigrationPlan::compute(
            &self.current_router,
            &target_router,
            all_keys.iter().map(String::as_str),
        )?;

        self.pending_backfill.clone_from(&plan.entries);
        self.pending_cleanup.clone_from(&plan.entries);
        self.target_router = Some(target_router);
        self.phase = MigrationPhase::DualWriteBackfill;
        self.metrics.phase_transitions += 1;

        Ok(plan)
    }

    /// Begins a live scale-out (`N -> N + 1`) adding `new_node`.
    pub fn begin_scale_out(&mut self, new_node: NodeSpec) -> Result<MigrationPlan, ShardError> {
        let mut target = self.current_router.clone();
        target.add_node(new_node)?;
        self.begin_rebalance(target)
    }

    /// Begins a graceful node drain (`N -> N - 1`) evacuating `drain_node_id`.
    pub fn begin_graceful_drain(
        &mut self,
        drain_node_id: &str,
    ) -> Result<MigrationPlan, ShardError> {
        let mut target = self.current_router.clone();
        target.remove_node(drain_node_id)?;
        self.begin_rebalance(target)
    }

    /// Copies up to `batch_size` queued keys from old owners to new owners using version guards.
    ///
    /// Returns the number of queued entries processed in this batch.
    pub fn backfill_batch(&mut self, batch_size: usize) -> Result<usize, ShardError> {
        if self.phase != MigrationPhase::DualWriteBackfill {
            return Err(ShardError::InvalidMigrationState {
                current: self.phase.as_str(),
                attempted: "backfill_batch",
            });
        }

        let count = batch_size.min(self.pending_backfill.len());
        let drain_start = self.pending_backfill.len() - count;
        let batch: Vec<MigrationEntry> = self.pending_backfill.drain(drain_start..).collect();

        for entry in &batch {
            let source_val = self
                .shards
                .get(&entry.from_node)
                .and_then(|store| store.get(&entry.key))
                .cloned();
            if let Some(val) = source_val {
                let applied = self.upsert_versioned(&entry.to_node, &entry.key, val);
                if applied {
                    self.metrics.backfill_applied += 1;
                } else {
                    self.metrics.backfill_skipped_newer += 1;
                }
            }
        }

        Ok(batch.len())
    }

    /// Cuts over read traffic to new owners (`DualWriteBackfill -> CutoverRead`).
    ///
    /// Fails with [`ShardError::BackfillIncomplete`] if any keys remain in the backfill queue.
    pub fn cutover_reads(&mut self) -> Result<(), ShardError> {
        if self.phase != MigrationPhase::DualWriteBackfill {
            return Err(ShardError::InvalidMigrationState {
                current: self.phase.as_str(),
                attempted: "cutover_reads",
            });
        }
        if !self.pending_backfill.is_empty() {
            return Err(ShardError::BackfillIncomplete {
                remaining: self.pending_backfill.len(),
            });
        }
        self.phase = MigrationPhase::CutoverRead;
        self.metrics.phase_transitions += 1;
        Ok(())
    }

    /// Stops dual-writing to old owners and enters cleanup (`CutoverRead -> CleanupOld`).
    pub fn begin_cleanup(&mut self) -> Result<(), ShardError> {
        if self.phase != MigrationPhase::CutoverRead {
            return Err(ShardError::InvalidMigrationState {
                current: self.phase.as_str(),
                attempted: "begin_cleanup",
            });
        }
        self.phase = MigrationPhase::CleanupOld;
        self.metrics.phase_transitions += 1;
        Ok(())
    }

    /// Deletes up to `batch_size` migrated obsolete keys from old owners.
    pub fn cleanup_batch(&mut self, batch_size: usize) -> Result<usize, ShardError> {
        if self.phase != MigrationPhase::CleanupOld {
            return Err(ShardError::InvalidMigrationState {
                current: self.phase.as_str(),
                attempted: "cleanup_batch",
            });
        }

        let count = batch_size.min(self.pending_cleanup.len());
        let drain_start = self.pending_cleanup.len() - count;
        let batch: Vec<MigrationEntry> = self.pending_cleanup.drain(drain_start..).collect();

        for entry in &batch {
            if let Some(store) = self.shards.get_mut(&entry.from_node)
                && store.remove(&entry.key).is_some()
            {
                self.metrics.cleanup_deletes += 1;
            }
        }

        Ok(batch.len())
    }

    /// Commits the new topology and returns to steady state (`CleanupOld -> Stable`).
    ///
    /// Removes storage entries for any drained nodes no longer present in `target_router`.
    pub fn finalize(&mut self) -> Result<(), ShardError> {
        if self.phase != MigrationPhase::CleanupOld {
            return Err(ShardError::InvalidMigrationState {
                current: self.phase.as_str(),
                attempted: "finalize",
            });
        }
        if !self.pending_cleanup.is_empty() {
            return Err(ShardError::CleanupIncomplete {
                remaining: self.pending_cleanup.len(),
            });
        }

        let target = self
            .target_router
            .take()
            .ok_or(ShardError::InvalidMigrationState {
                current: self.phase.as_str(),
                attempted: "finalize(missing target router)",
            })?;

        let active_nodes: BTreeSet<String> =
            target.nodes().into_iter().map(|n| n.id.clone()).collect();
        self.shards
            .retain(|node_id, _| active_nodes.contains(node_id));
        self.current_router = target;
        self.phase = MigrationPhase::Stable;
        self.metrics.phase_transitions += 1;
        Ok(())
    }

    /// Inserts `incoming` into `node_id` only if `incoming.version` is strictly newer than
    /// any existing value. Returns `true` if applied, `false` if skipped as stale.
    fn upsert_versioned(&mut self, node_id: &str, key: &str, incoming: VersionedValue) -> bool {
        let store = self.shards.entry(node_id.to_owned()).or_default();
        match store.get(key) {
            Some(existing) if existing.version >= incoming.version => false,
            _ => {
                store.insert(key.to_owned(), incoming);
                true
            }
        }
    }
}

/// Verification summary from running live interleaved reads/writes across a full
/// `Stable -> DualWriteBackfill -> CutoverRead -> CleanupOld -> Stable` migration.
#[derive(Debug, Clone, PartialEq)]
pub struct RebalanceVerification {
    /// Human-readable description of the transition (e.g., `"Scale-Out (16 -> 17)"`).
    pub scenario: String,
    /// Total keys in the cluster before transition.
    pub initial_keys: usize,
    /// Keys relocated by the minimal migration plan.
    pub keys_moved: usize,
    /// Fraction of keys relocated (`keys_moved / initial_keys`).
    pub movement_pct: f64,
    /// Live writes executed during active migration phases.
    pub live_writes_during_migration: usize,
    /// Live reads verified against the linearizable ground-truth oracle.
    pub live_reads_verified: usize,
    /// Number of dropped or lost writes detected (must be `0`).
    pub dropped_writes: usize,
    /// Number of stale reads detected (must be `0`).
    pub stale_reads: usize,
    /// Backfill operations skipped because a newer concurrent dual-write won.
    pub version_guard_saves: u64,
}

fn apply_checked_live_op<R: ShardRouter + Clone, S: std::hash::BuildHasher>(
    cluster: &mut LiveShardCluster<R>,
    oracle: &mut HashMap<String, String, S>,
    key: &str,
    new_val: String,
    live_writes: &mut usize,
    live_reads: &mut usize,
    stale_reads: &mut usize,
) -> Result<(), ShardError> {
    cluster.write(key, new_val.clone())?;
    oracle.insert(key.to_owned(), new_val);
    *live_writes += 1;

    let observed = cluster.read(key)?;
    *live_reads += 1;
    if observed != oracle.get(key).map(String::as_str) {
        *stale_reads += 1;
    }
    Ok(())
}

/// Runs a full live transition (`scale-out` or `graceful drain`) on `cluster` with
/// interleaved live writes and oracle-checked reads in every single state-machine phase.
pub fn execute_verified_transition<R: ShardRouter + Clone, S: std::hash::BuildHasher>(
    cluster: &mut LiveShardCluster<R>,
    oracle: &mut HashMap<String, String, S>,
    target_router: R,
    scenario: impl Into<String>,
    live_ops_per_phase: usize,
) -> Result<RebalanceVerification, ShardError> {
    let scenario = scenario.into();
    let initial_keys = oracle.len();
    let version_saves_before = cluster.metrics().backfill_skipped_newer;

    let plan = cluster.begin_rebalance(target_router)?;
    let keys_moved = plan.moved_keys();
    let movement_pct = plan.movement_ratio() * 100.0;

    let mut live_writes = 0usize;
    let mut live_reads = 0usize;
    let mut stale_reads = 0usize;
    let mut dropped_writes = 0usize;

    let mut hot_keys: Vec<String> = plan
        .entries
        .iter()
        .take(live_ops_per_phase.max(1))
        .map(|e| e.key.clone())
        .collect();
    if hot_keys.is_empty() {
        hot_keys.extend(oracle.keys().take(live_ops_per_phase.max(1)).cloned());
    }

    // Phase 1: DualWriteBackfill — interleave incremental backfill batches with live ops.
    let batch_size = (cluster.backfill_remaining() / 5).max(1);
    let mut round = 0usize;
    while cluster.backfill_remaining() > 0 {
        cluster.backfill_batch(batch_size)?;
        let ops = (live_ops_per_phase / 5).max(1);
        for step in 0..ops {
            if let Some(k) = hot_keys.get((round * ops + step) % hot_keys.len().max(1)) {
                apply_checked_live_op(
                    cluster,
                    oracle,
                    k,
                    format!("dualwrite-r{round}-s{step}"),
                    &mut live_writes,
                    &mut live_reads,
                    &mut stale_reads,
                )?;
            }
        }
        round += 1;
    }

    // Phase 2: CutoverRead — reads route to new owners while dual-writes remain active.
    cluster.cutover_reads()?;
    for step in 0..live_ops_per_phase {
        let key = if step % 4 == 0 {
            format!("new-during-cutover-{scenario}-{step}")
        } else {
            hot_keys[step % hot_keys.len().max(1)].clone()
        };
        apply_checked_live_op(
            cluster,
            oracle,
            &key,
            format!("cutover-v{step}"),
            &mut live_writes,
            &mut live_reads,
            &mut stale_reads,
        )?;
    }

    // Phase 3: CleanupOld — single-write to new owners while deleting obsolete entries.
    cluster.begin_cleanup()?;
    let cleanup_batch_size = (cluster.cleanup_remaining() / 4).max(1);
    let mut cleanup_round = 0usize;
    while cluster.cleanup_remaining() > 0 {
        cluster.cleanup_batch(cleanup_batch_size)?;
        let ops = (live_ops_per_phase / 4).max(1);
        for step in 0..ops {
            if let Some(k) = hot_keys.get((cleanup_round * ops + step) % hot_keys.len().max(1)) {
                apply_checked_live_op(
                    cluster,
                    oracle,
                    k,
                    format!("cleanup-r{cleanup_round}-s{step}"),
                    &mut live_writes,
                    &mut live_reads,
                    &mut stale_reads,
                )?;
            }
        }
        cleanup_round += 1;
    }

    // Phase 4: Finalize -> Stable, then audit 100% of keys against the ground-truth oracle.
    cluster.finalize()?;
    audit_cluster_against_oracle(
        cluster,
        oracle,
        &mut live_reads,
        &mut dropped_writes,
        &mut stale_reads,
    )?;

    Ok(RebalanceVerification {
        scenario,
        initial_keys,
        keys_moved,
        movement_pct,
        live_writes_during_migration: live_writes,
        live_reads_verified: live_reads,
        dropped_writes,
        stale_reads,
        version_guard_saves: cluster
            .metrics()
            .backfill_skipped_newer
            .saturating_sub(version_saves_before),
    })
}

fn audit_cluster_against_oracle<R: ShardRouter + Clone, S: std::hash::BuildHasher>(
    cluster: &LiveShardCluster<R>,
    oracle: &HashMap<String, String, S>,
    live_reads: &mut usize,
    dropped_writes: &mut usize,
    stale_reads: &mut usize,
) -> Result<(), ShardError> {
    for (k, expected) in oracle {
        let observed = cluster.read(k)?;
        *live_reads += 1;
        match observed {
            None => *dropped_writes += 1,
            Some(actual) if actual != expected => *stale_reads += 1,
            Some(_) => {}
        }
    }
    Ok(())
}
