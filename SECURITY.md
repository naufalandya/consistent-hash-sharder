# Security Policy — `consistent-hash-sharder`

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

## Security Model & Assumptions

- **Memory Safety & Supply Chain**: `consistent-hash-sharder` is implemented in 100% safe Rust `std` (`#![forbid(unsafe_code)]`) with zero external crate dependencies and zero `unwrap()` / `expect()` / `panic!()` in non-test production code.
- **Hash-Flooding Considerations**:
  - `hash::hash_bytes` is a high-throughput non-cryptographic keyed mixer optimized for internal trusted keyspaces and benchmark throughput.
  - When routing untrusted, attacker-controlled keys (e.g., public HTTP query keys or user-supplied cache keys), callers should protect against algorithmic hash-flooding by either hashing keys through `hash::siphash24` with secret per-cluster `(k0, k1)` keys rotated via environment/KMS, or enforcing `BoundedLoadRouter` capacity caps so targeted hot-shard collisions spill across the cluster instead of exhausting a single shard.
- **Input Validation & Arithmetic Safety**: All public constructors reject empty node IDs, zero weights, duplicate nodes, non-finite or `<= 1.0` load factors, and invalid state transitions with typed `ShardError` values. Load counters and weight sums use saturating arithmetic to avoid wraparound.
- **Deployment Boundary**: `LiveShardCluster` models an in-memory reference cluster for deterministic verification and control-plane planning (`MigrationPlan`). Production deployments executing migrations over real networks must enforce authenticated RPC transport, idempotent distributed coordination, and consensus-backed topology versioning.

## Reporting a Vulnerability

If you discover a security vulnerability (such as a panic path, arithmetic overflow, capacity-cap bypass, or state-machine consistency flaw):

1. **Do not open a public issue** containing exploit details.
2. Report the finding privately via GitHub Security Advisories for this repository (or contact the repository maintainer directly).
3. Include a minimal reproduction, affected commit/version, and expected vs. observed behavior.

Initial acknowledgement will be provided within 72 hours, with a coordinated fix and disclosure timeline agreed upon before public release.
