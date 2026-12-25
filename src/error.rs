//! Error types returned by shard routing, traffic generation, and live rebalancing.

use std::fmt;

/// Unified error type for all shard-routing and rebalancing operations.
#[derive(Debug, Clone, PartialEq)]
pub enum ShardError {
    /// Operation requires at least one node in the cluster.
    EmptyCluster,
    /// Node identifier cannot be empty.
    EmptyNodeId,
    /// Node weight must be strictly greater than zero.
    InvalidWeight {
        /// Identifier of the node with an invalid weight.
        node_id: String,
        /// Supplied weight value.
        weight: u32,
    },
    /// Attempted to add a node whose identifier already exists in the cluster.
    DuplicateNode {
        /// Duplicate node identifier.
        node_id: String,
    },
    /// Attempted to address or remove a node not present in the cluster.
    NodeNotFound {
        /// Missing node identifier.
        node_id: String,
    },
    /// Virtual-node count per unit weight must be at least 1.
    InvalidVnodes {
        /// Supplied virtual-node count.
        vnodes: usize,
    },
    /// Bounded-load capacity factor `c` must be finite and strictly greater than `1.0`.
    InvalidLoadFactor {
        /// Supplied load factor.
        load_factor: f64,
    },
    /// Requested replica count exceeds zero-or-valid bounds.
    InvalidReplicaCount {
        /// Requested replica count.
        requested: usize,
    },
    /// Invalid state transition attempted on the live rebalancer state machine.
    InvalidMigrationState {
        /// Current state name.
        current: &'static str,
        /// Action attempted.
        attempted: &'static str,
    },
    /// Attempted read cutover before backfill completed all pending keys.
    BackfillIncomplete {
        /// Number of keys still pending backfill.
        remaining: usize,
    },
    /// Attempted finalization before cleanup removed all obsolete keys.
    CleanupIncomplete {
        /// Number of obsolete keys still remaining on old owners.
        remaining: usize,
    },
    /// Invalid parameter supplied to a traffic generator.
    InvalidGeneratorParam {
        /// Human-readable description of the invalid parameter.
        reason: &'static str,
    },
}

impl fmt::Display for ShardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyCluster => write!(f, "cluster has no nodes configured"),
            Self::EmptyNodeId => write!(f, "node identifier must not be empty"),
            Self::InvalidWeight { node_id, weight } => {
                write!(
                    f,
                    "node '{node_id}' has invalid weight {weight} (must be >= 1)"
                )
            }
            Self::DuplicateNode { node_id } => {
                write!(f, "node '{node_id}' already exists in cluster")
            }
            Self::NodeNotFound { node_id } => {
                write!(f, "node '{node_id}' does not exist in cluster")
            }
            Self::InvalidVnodes { vnodes } => {
                write!(f, "invalid virtual node count {vnodes} (must be >= 1)")
            }
            Self::InvalidLoadFactor { load_factor } => {
                write!(
                    f,
                    "invalid bounded-load factor {load_factor} (must be finite and > 1.0)"
                )
            }
            Self::InvalidReplicaCount { requested } => {
                write!(f, "invalid replica count {requested} (must be >= 1)")
            }
            Self::InvalidMigrationState { current, attempted } => {
                write!(
                    f,
                    "cannot perform '{attempted}' while migration is in state '{current}'"
                )
            }
            Self::BackfillIncomplete { remaining } => {
                write!(
                    f,
                    "cannot cut over reads while {remaining} keys remain to be backfilled"
                )
            }
            Self::CleanupIncomplete { remaining } => {
                write!(
                    f,
                    "cannot finalize migration while {remaining} obsolete keys remain on old owners"
                )
            }
            Self::InvalidGeneratorParam { reason } => {
                write!(f, "invalid traffic generator parameter: {reason}")
            }
        }
    }
}

impl std::error::Error for ShardError {}
