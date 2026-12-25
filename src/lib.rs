//! `consistent-hash-sharder`: Bounded-Load Consistent Hashing, Rendezvous (HRW) Routing,
//! and Zero-Downtime Live Shard Rebalancing in pure Rust `std`.
//!
//! # Quick Example
//!
//! ```rust
//! use consistent_hash_sharder::routers::{
//!     BoundedLoadRouter, ConsistentHashRing, NodeSpec, ShardRouter,
//! };
//!
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let nodes = vec![
//!         NodeSpec::uniform("shard-00")?,
//!         NodeSpec::uniform("shard-01")?,
//!         NodeSpec::uniform("shard-02")?,
//!     ];
//!
//!     let ring = ConsistentHashRing::with_default_vnodes(nodes.clone())?;
//!     let owner = ring.route(b"user:42")?;
//!     assert!(owner.starts_with("shard-"));
//!
//!     let mut bounded = BoundedLoadRouter::with_defaults(nodes)?;
//!     let bounded_owner = bounded.route_and_record(b"viral-celebrity-key")?;
//!     assert!(bounded_owner.starts_with("shard-"));
//!     Ok(())
//! }
//! ```

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod benchmark;
pub mod error;
pub mod hash;
pub mod rebalancer;
pub mod routers;
pub mod skew;
