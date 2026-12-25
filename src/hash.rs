//! Deterministic high-dispersion 64-bit hash functions and PRNG utilities.
//!
//! All hashers in this module are pure Rust with zero external dependencies and
//! guarantee identical output across platforms, endianness, and Rust releases.
//!
//! - [`splitmix64`] and [`murmur3_fmix64`] provide full 64-bit bijective avalanche mixing.
//! - [`siphash24`] implements exact `SipHash-2-4` for collision- and flood-resistant hashing.
//! - [`hash_bytes`] implements a fast deterministic 64-bit keyed block mixer with a
//!   `MurmurHash3` / `SplitMix64` avalanche finalizer for high-throughput ring and HRW lookups.

/// Default primary seed for deterministic cluster-wide hashing.
pub const DEFAULT_SEED_K0: u64 = 0x243f_6a88_85a3_08d3;
/// Default secondary seed for `SipHash-2-4`.
pub const DEFAULT_SEED_K1: u64 = 0x1319_8a2e_0370_7344;

/// Golden-ratio odd constant used in `SplitMix64`.
const GOLDEN_GAMMA: u64 = 0x9e37_79b9_7f4a_7c15;

/// `SplitMix64` bijective finalizer with full 64-bit avalanche dispersion.
///
/// Every single input bit flips roughly 50% of output bits, eliminating sequential
/// key clustering (e.g., `"user:1"`, `"user:2"`, `"user:3"`) on hash rings.
#[inline]
pub const fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(GOLDEN_GAMMA);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// `MurmurHash3` 64-bit avalanche finalizer (`fmix64`).
#[inline]
pub const fn murmur3_fmix64(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

#[inline]
const fn sipround(v0: &mut u64, v1: &mut u64, v2: &mut u64, v3: &mut u64) {
    *v0 = v0.wrapping_add(*v1);
    *v1 = v1.rotate_left(13);
    *v1 ^= *v0;
    *v0 = v0.rotate_left(32);

    *v2 = v2.wrapping_add(*v3);
    *v3 = v3.rotate_left(16);
    *v3 ^= *v2;

    *v0 = v0.wrapping_add(*v3);
    *v3 = v3.rotate_left(21);
    *v3 ^= *v0;

    *v2 = v2.wrapping_add(*v1);
    *v1 = v1.rotate_left(17);
    *v1 ^= *v2;
    *v2 = v2.rotate_left(32);
}

/// Pure-Rust `SipHash-2-4` keyed 64-bit PRF (Aumasson & Bernstein).
///
/// Provides strong protection against algorithmic hash-flooding attacks while remaining
/// completely deterministic for any fixed `(k0, k1)` key pair.
pub fn siphash24(data: &[u8], k0: u64, k1: u64) -> u64 {
    let mut v0 = 0x736f_6d65_7073_6575_u64 ^ k0;
    let mut v1 = 0x646f_7261_6e64_6f6d_u64 ^ k1;
    let mut v2 = 0x6c79_6765_6e65_7261_u64 ^ k0;
    let mut v3 = 0x7465_6462_7974_6573_u64 ^ k1;

    let full_blocks = data.len() / 8;
    for chunk in data.chunks_exact(8) {
        let m = u64::from_le_bytes([
            chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
        ]);
        v3 ^= m;
        sipround(&mut v0, &mut v1, &mut v2, &mut v3);
        sipround(&mut v0, &mut v1, &mut v2, &mut v3);
        v0 ^= m;
    }

    let mut tail = ((data.len() & 0xff) as u64) << 56;
    let rem = &data[full_blocks * 8..];
    for (idx, &byte) in rem.iter().enumerate() {
        tail |= u64::from(byte) << (idx * 8);
    }

    v3 ^= tail;
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    v0 ^= tail;

    v2 ^= 0xff;
    for _ in 0..4 {
        sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    }

    v0 ^ v1 ^ v2 ^ v3
}

/// High-throughput deterministic 64-bit byte-slice hasher combining 8-byte `Murmur3`-style
/// block accumulation with a `SplitMix64` + `fmix64` avalanche finalizer.
#[inline]
pub fn hash_bytes(data: &[u8]) -> u64 {
    hash_bytes_with_seed(data, DEFAULT_SEED_K0)
}

/// Seeded high-throughput deterministic 64-bit byte-slice hasher.
pub fn hash_bytes_with_seed(data: &[u8], seed: u64) -> u64 {
    const C1: u64 = 0x87c3_7b91_1142_53d5;
    const C2: u64 = 0x4cf5_ad43_2745_937f;

    let mut h1 = seed ^ (data.len() as u64).wrapping_mul(GOLDEN_GAMMA);

    for chunk in data.chunks_exact(8) {
        let mut k = u64::from_le_bytes([
            chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
        ]);
        k = k.wrapping_mul(C1);
        k = k.rotate_left(31);
        k = k.wrapping_mul(C2);
        h1 ^= k;
        h1 = h1.rotate_left(27).wrapping_mul(5).wrapping_add(0x52dc_e729);
    }

    let rem = &data[(data.len() / 8) * 8..];
    if !rem.is_empty() {
        let mut tail = 0u64;
        for (idx, &byte) in rem.iter().enumerate() {
            tail |= u64::from(byte) << (idx * 8);
        }
        tail = tail.wrapping_mul(C1);
        tail = tail.rotate_left(31);
        tail = tail.wrapping_mul(C2);
        h1 ^= tail;
    }

    h1 ^= data.len() as u64;
    murmur3_fmix64(h1)
}

/// Deterministic ring token placement for virtual node `(node_id, replica_index)`.
///
/// Uses `SipHash-2-4` on the node identifier combined with `SplitMix64` over the
/// virtual-node replica index so virtual nodes scatter uniformly across `[0, 2^64)`.
#[inline]
pub fn hash_vnode(node_id: &str, replica_index: u32) -> u64 {
    let base = siphash24(node_id.as_bytes(), DEFAULT_SEED_K0, DEFAULT_SEED_K1);
    let idx_mix = splitmix64(u64::from(replica_index).wrapping_mul(GOLDEN_GAMMA));
    murmur3_fmix64(base ^ idx_mix.rotate_left(19))
}

/// Deterministic node hash used for Rendezvous (HRW) routing.
#[inline]
pub fn hash_node(node_id: &str) -> u64 {
    siphash24(node_id.as_bytes(), DEFAULT_SEED_K0, DEFAULT_SEED_K1)
}

/// Deterministic Rendezvous (HRW) pair score combining a pre-hashed key and pre-hashed node.
#[inline]
pub const fn hash_pair(key_hash: u64, node_hash: u64) -> u64 {
    let mixed = key_hash
        .wrapping_mul(GOLDEN_GAMMA)
        .wrapping_add(node_hash.rotate_left(17));
    splitmix64(mixed ^ node_hash)
}

/// Deterministic, fast 64-bit PRNG powered by `SplitMix64`.
#[derive(Debug, Clone)]
pub struct DeterministicRng {
    state: u64,
}

impl DeterministicRng {
    /// Creates a new generator initialized with `seed`.
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Produces the next uniformly distributed `u64`.
    #[inline]
    pub const fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(GOLDEN_GAMMA);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Produces a uniform `f64` in `[0.0, 1.0)`.
    #[inline]
    pub fn next_f64(&mut self) -> f64 {
        // Use the top 53 bits of precision for uniform IEEE-754 mantissa coverage.
        const SCALE: f64 = 1.0 / ((1u64 << 53) as f64);
        ((self.next_u64() >> 11) as f64) * SCALE
    }

    /// Produces a uniform `usize` in `[0, upper)`.
    #[inline]
    pub fn next_usize(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        (self.next_u64() as usize) % upper
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn siphash24_matches_reference_test_vector() {
        // Official SipHash-2-4 test vector from Aumasson & Bernstein (15-byte input 0x00..=0x0e)
        // with key 0x00..=0x0f -> k0 = 0x0706050403020100, k1 = 0x0f0e0d0c0b0a0908.
        let k0 = u64::from_le_bytes([0, 1, 2, 3, 4, 5, 6, 7]);
        let k1 = u64::from_le_bytes([8, 9, 10, 11, 12, 13, 14, 15]);
        let msg: [u8; 15] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14];
        assert_eq!(siphash24(&msg, k0, k1), 0xa129_ca61_49be_45e5);
    }

    #[test]
    fn avalanche_flips_roughly_half_the_bits_on_single_bit_change() {
        let mut flipped_bits: u64 = 0;
        let samples = 256u64;
        for i in 0..samples {
            let a = splitmix64(i);
            let b = splitmix64(i ^ 1);
            flipped_bits += u64::from((a ^ b).count_ones());
        }
        let avg_flips = (flipped_bits as f64) / (samples as f64);
        assert!(
            (28.0..=36.0).contains(&avg_flips),
            "expected ~32 flipped bits, got {avg_flips}"
        );
    }

    #[test]
    fn hash_bytes_is_deterministic_and_distinguishes_sequential_keys() {
        let h1 = hash_bytes(b"session:000001");
        let h2 = hash_bytes(b"session:000002");
        assert_eq!(h1, hash_bytes(b"session:000001"));
        assert_ne!(h1, h2);
    }
}
