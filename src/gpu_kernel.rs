//! The search kernel the CUDA, OpenCL and Metal backends share, written once
//! in the C all three compile, with a few lines of each one's dialect in front.
//!
//! A kernel is compiled for one tail length (the prefix's bytes after its last
//! whole block), so where the nonce sits is known at compile time: its words
//! are placed into registers by shifts the compiler folds, and the rounds of
//! the first final block before the nonce's first word, and the whole schedule
//! of a second final block that holds none of the nonce, are not in the
//! kernel at all. The host does them once per job ([`Job`]), whose
//! `hash` is this kernel step for step.

#[cfg(test)]
use crate::sha256::feed_forward;
use crate::sha256::{final_region, round_inputs, rounds, Midstate, K};

/// Where each part of a [`Job`] starts, in words; the kernels are compiled
/// with the same offsets ([`source`]).
pub const JOB_MIDSTATE: usize = 0;
pub const JOB_WORKING: usize = 8;
pub const JOB_WORDS: usize = 16;
pub const JOB_SECOND_BLOCK: usize = 48;
pub const JOB_TARGET: usize = 112;
pub const JOB_LEN: usize = 120;

/// Everything a search does the same for every nonce, done once on the host:
/// the GPU kernels do only what the nonce changes. The tail length fixes
/// where the nonce sits in the final blocks, and the kernels are compiled for
/// it; [`Job::hash`] is what they compute, step for step.
pub struct Job {
    /// The bytes of the prefix after its last whole block.
    #[cfg_attr(not(test), allow(dead_code))]
    pub tail_len: usize,
    /// The midstate; the working variables after the rounds of the first
    /// final block that come before the nonce; the final blocks' words with
    /// the nonce's bytes zero; the round inputs of a second final block that
    /// holds none of the nonce; the target as big-endian words.
    pub words: [u32; JOB_LEN],
}

/// The final blocks are two when the nonce, the 0x80 byte and the 8-byte
/// length do not fit in the block the tail starts.
fn final_blocks(tail_len: usize) -> usize {
    if tail_len + 17 <= 64 {
        1
    } else {
        2
    }
}

/// A second final block holds none of the nonce when it starts after the
/// nonce's last byte.
fn second_block_is_constant(tail_len: usize) -> bool {
    tail_len + 8 <= 64
}

#[cfg(test)]
/// The bits of `nonce` in word `k` of the final blocks, where its eight bytes
/// start at byte `tail_len`. The kernels compute this from the nonce's two
/// halves the same way.
fn nonce_bits(tail_len: usize, k: usize, nonce: u64) -> u32 {
    let (first, shift) = (tail_len / 4, (tail_len % 4) as u32 * 8);
    let (hi, lo) = ((nonce >> 32) as u32, nonce as u32);
    if k == first {
        hi >> shift
    } else if k == first + 1 {
        if shift == 0 {
            lo
        } else {
            hi << (32 - shift) | lo >> shift
        }
    } else if k == first + 2 && shift != 0 {
        lo << (32 - shift)
    } else {
        0
    }
}

impl Job {
    pub fn new(ms: &Midstate, target: &[u8; 32]) -> Self {
        let tail_len = ms.tail.len();
        let mut blocks = [0u32; 32];
        for (word, bytes) in blocks.iter_mut().zip(final_region(ms, 0).chunks_exact(4)) {
            *word = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        }

        let mut words = [0u32; JOB_LEN];
        words[JOB_MIDSTATE..JOB_MIDSTATE + 8].copy_from_slice(&ms.state);
        // The rounds before the nonce's first word use only the tail.
        let mut v = ms.state;
        rounds(&mut v, &round_inputs(&blocks[..16]), 0..tail_len / 4);
        words[JOB_WORKING..JOB_WORKING + 8].copy_from_slice(&v);
        words[JOB_WORDS..JOB_WORDS + 32].copy_from_slice(&blocks);
        if final_blocks(tail_len) == 2 && second_block_is_constant(tail_len) {
            words[JOB_SECOND_BLOCK..JOB_SECOND_BLOCK + 64]
                .copy_from_slice(&round_inputs(&blocks[16..]));
        }
        for (i, bytes) in target.chunks_exact(4).enumerate() {
            words[JOB_TARGET + i] = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        }
        Self { tail_len, words }
    }

    /// `SHA256(prefix ‖ nonce_be64)` the way the kernels compute it.
    #[cfg(test)]
    pub fn hash(&self, nonce: u64) -> [u8; 32] {
        let tail_len = self.tail_len;
        let word = |k: usize| self.words[JOB_WORDS + k] | nonce_bits(tail_len, k, nonce);
        let first: Vec<u32> = (0..16).map(word).collect();
        let mut v: [u32; 8] = self.words[JOB_WORKING..JOB_WORKING + 8].try_into().unwrap();
        rounds(&mut v, &round_inputs(&first), tail_len / 4..64);
        let mut state: [u32; 8] = self.words[JOB_MIDSTATE..JOB_MIDSTATE + 8].try_into().unwrap();
        feed_forward(&mut state, &v);
        if final_blocks(tail_len) == 2 {
            let inputs = if second_block_is_constant(tail_len) {
                self.words[JOB_SECOND_BLOCK..JOB_SECOND_BLOCK + 64].try_into().unwrap()
            } else {
                let second: Vec<u32> = (16..32).map(word).collect();
                round_inputs(&second)
            };
            let mut v = state;
            rounds(&mut v, &inputs, 0..64);
            feed_forward(&mut state, &v);
        }
        let mut out = [0u8; 32];
        for i in 0..8 {
            out[4 * i..4 * i + 4].copy_from_slice(&state[i].to_be_bytes());
        }
        out
    }
}

/// CUDA: the job is passed by value, so every word of it is a kernel
/// parameter, read from the constant bank.
#[cfg(feature = "cuda")]
pub const CUDA: &str = r#"
typedef unsigned int uint;
typedef unsigned long long ulong;
struct Job { uint v[JOB_LEN]; };
#define KERNEL extern "C" __global__
#define CONSTANT __constant__
#define JOB_PARAM const struct Job job
#define JOB(i) job.v[i]
#define BASE_PARAM const ulong base
#define COUNT_PARAM const ulong count
#define FOUND_PARAM uint *found
#define GRID_PARAM
#define GLOBAL_ID ((ulong)blockIdx.x * blockDim.x + threadIdx.x)
#define ATOMIC_MIN(p, v) atomicMin(p, v)
#define ROTR(x, n) __funnelshift_r(x, x, n)
#define UNROLL _Pragma("unroll")
"#;

/// OpenCL: the job is a constant buffer.
#[cfg(feature = "opencl")]
pub const OPENCL: &str = r#"
#define KERNEL __kernel
#define CONSTANT __constant
#define JOB_PARAM __constant const uint *job
#define JOB(i) job[i]
#define BASE_PARAM const ulong base
#define COUNT_PARAM const ulong count
#define FOUND_PARAM __global volatile uint *found
#define GRID_PARAM
#define GLOBAL_ID ((ulong)get_global_id(0))
#define ATOMIC_MIN(p, v) atomic_min(p, v)
#define ROTR(x, n) rotate(x, 32u - (n))
#define UNROLL _Pragma("unroll")
"#;

/// Metal: every argument is a buffer, the job a constant one; the thread's
/// place in the grid is an argument too.
#[cfg(target_os = "macos")]
pub const METAL: &str = r#"
#include <metal_stdlib>
using namespace metal;
#define KERNEL kernel
#define CONSTANT constant
#define JOB_PARAM constant uint *job [[buffer(0)]]
#define JOB(i) job[i]
#define BASE_PARAM constant ulong &base [[buffer(1)]]
#define COUNT_PARAM constant ulong &count [[buffer(2)]]
#define FOUND_PARAM device atomic_uint *found [[buffer(3)]]
#define GRID_PARAM , uint grid_id [[thread_position_in_grid]]
#define GLOBAL_ID ((ulong)grid_id)
#define ATOMIC_MIN(p, v) atomic_fetch_min_explicit(p, v, memory_order_relaxed)
#define ROTR(x, n) rotate(x, 32u - (n))
/* A bare `unroll` is not taken: the rounds would stay loops over w[]. */
#define UNROLL _Pragma("clang loop unroll(full)")
"#;

/// The kernel `search` in `dialect`, for prefixes whose tail is `tail_len`
/// bytes.
pub fn source(dialect: &str, tail_len: usize) -> String {
    let k = K.map(|k| format!("{k:#010x}")).join(",");
    format!(
        "#define TAIL {tail_len}\n#define JOB_LEN {JOB_LEN}\n#define JOB_MIDSTATE {JOB_MIDSTATE}\n\
         #define JOB_WORKING {JOB_WORKING}\n#define JOB_WORDS {JOB_WORDS}\n\
         #define JOB_SECOND_BLOCK {JOB_SECOND_BLOCK}\n#define JOB_TARGET {JOB_TARGET}\n\
         {dialect}\nCONSTANT uint K[64] = {{{k}}};\n{BODY}"
    )
}

const BODY: &str = r#"
#define BSIG0(x) (ROTR(x, 2) ^ ROTR(x, 13) ^ ROTR(x, 22))
#define BSIG1(x) (ROTR(x, 6) ^ ROTR(x, 11) ^ ROTR(x, 25))
#define SSIG0(x) (ROTR(x, 7) ^ ROTR(x, 18) ^ ((x) >> 3))
#define SSIG1(x) (ROTR(x, 17) ^ ROTR(x, 19) ^ ((x) >> 10))
#define ROUND(kw) { \
    uint t1 = h + BSIG1(e) + (g ^ (e & (f ^ g))) + (kw); \
    uint t2 = BSIG0(a) + ((a & b) ^ (c & (a ^ b))); \
    h = g; g = f; f = e; e = d + t1; d = c; c = b; b = a; a = t1 + t2; }
/* Round t of a block whose 16 words are in w, the schedule sliding through
   them: the next word replaces the one 16 back. */
#define SCHEDULED_ROUND(t) { \
    uint wt = w[(t) & 15]; \
    if ((t) >= 16) { \
        wt += SSIG0(w[((t) + 1) & 15]) + w[((t) + 9) & 15] + SSIG1(w[((t) + 14) & 15]); \
        w[(t) & 15] = wt; \
    } \
    ROUND(K[t] + wt) }

/* The nonce's eight bytes start at byte TAIL of the final blocks: word FIRST,
   SHIFT bits in. NONCE(k) is its bits in word k (nonce_bits). */
#define FIRST (TAIL / 4)
#define SHIFT (TAIL % 4 * 8)
#define NONCE(k) ((k) == FIRST ? hi >> SHIFT \
    : (k) == FIRST + 1 ? (SHIFT == 0 ? lo : (hi << ((32 - SHIFT) & 31)) | (lo >> SHIFT)) \
    : ((k) == FIRST + 2 && SHIFT != 0) ? lo << ((32 - SHIFT) & 31) : 0u)

KERNEL void search(JOB_PARAM, BASE_PARAM, COUNT_PARAM, FOUND_PARAM GRID_PARAM)
{
    ulong gid = GLOBAL_ID;
    if (gid >= count) return;
    ulong nonce = base + gid;
    uint hi = (uint)(nonce >> 32), lo = (uint)nonce;

    uint w[16];
    UNROLL
    for (int i = 0; i < 16; i++) w[i] = JOB(JOB_WORDS + i) | NONCE(i);
    uint a = JOB(JOB_WORKING), b = JOB(JOB_WORKING + 1), c = JOB(JOB_WORKING + 2),
         d = JOB(JOB_WORKING + 3), e = JOB(JOB_WORKING + 4), f = JOB(JOB_WORKING + 5),
         g = JOB(JOB_WORKING + 6), h = JOB(JOB_WORKING + 7);
    /* The rounds before FIRST are done: the working variables are after them. */
    UNROLL
    for (int t = FIRST; t < 64; t++) SCHEDULED_ROUND(t)
    uint s[8];
    s[0] = JOB(JOB_MIDSTATE) + a; s[1] = JOB(JOB_MIDSTATE + 1) + b;
    s[2] = JOB(JOB_MIDSTATE + 2) + c; s[3] = JOB(JOB_MIDSTATE + 3) + d;
    s[4] = JOB(JOB_MIDSTATE + 4) + e; s[5] = JOB(JOB_MIDSTATE + 5) + f;
    s[6] = JOB(JOB_MIDSTATE + 6) + g; s[7] = JOB(JOB_MIDSTATE + 7) + h;

#if TAIL + 17 > 64
    /* A second final block. */
    a = s[0]; b = s[1]; c = s[2]; d = s[3]; e = s[4]; f = s[5]; g = s[6]; h = s[7];
#if TAIL + 8 <= 64
    /* None of the nonce in it: its round inputs are the job's. */
    UNROLL
    for (int t = 0; t < 64; t++) ROUND(JOB(JOB_SECOND_BLOCK + t))
#else
    UNROLL
    for (int i = 0; i < 16; i++) w[i] = JOB(JOB_WORDS + 16 + i) | NONCE(16 + i);
    UNROLL
    for (int t = 0; t < 64; t++) SCHEDULED_ROUND(t)
#endif
    s[0] += a; s[1] += b; s[2] += c; s[3] += d; s[4] += e; s[5] += f; s[6] += g; s[7] += h;
#endif

    /* The digest, big-endian, at most the target? */
    UNROLL
    for (int i = 0; i < 8; i++) {
        uint t = JOB(JOB_TARGET + i);
        if (s[i] != t) {
            if (s[i] < t) ATOMIC_MIN(found, (uint)gid);
            return;
        }
    }
    ATOMIC_MIN(found, (uint)gid);
}
"#;

/// A search with a compiled kernel: the lowest winning nonce in
/// `[start, start+count)`.
type KernelSearch<'a> = dyn FnMut(&[u8], &[u8; 32], u64, u64) -> Result<Option<u64>, String> + 'a;

/// Checks a kernel just compiled for `tail_len` against the CPU search, before
/// it searches a job: a kernel that misses a winner would otherwise only show
/// as hashes that never win. A million nonces with a target one hash in
/// 65,536 meets, across the nonce's low half running over into its high half.
pub fn check(tail_len: usize, search: &mut KernelSearch) -> Result<(), String> {
    let prefix: Vec<u8> = (0..64 + tail_len).map(|i| (i * 7 + 3) as u8).collect();
    let mut target = [0xff; 32];
    target[..2].fill(0);
    let (start, count) = ((1 << 32) - 30_000, 1 << 20);
    let expected = crate::search_cpu(&prefix, &target, start, count).map(|(nonce, _)| nonce);
    let found = search(&prefix, &target, start, count)?;
    if found == expected {
        Ok(())
    } else {
        Err(format!(
            "the kernel for {tail_len}-byte tails found {found:?} where the CPU search finds {expected:?}"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sha256::midstate_for_prefix;
    use sha2::{Digest, Sha256};

    fn reference(prefix: &[u8], nonce: u64) -> [u8; 32] {
        Sha256::new()
            .chain_update(prefix)
            .chain_update(nonce.to_be_bytes())
            .finalize()
            .into()
    }

    /// The rounds and schedule a job does once, and the nonce placed in
    /// the words, give the hash for every tail length: the nonce and the
    /// padding in one block or two, the nonce in the first or across both.
    #[test]
    fn a_job_hashes_what_sha256_hashes_at_every_tail_length() {
        let target = [0x5a; 32];
        for plen in 0..=130usize {
            let prefix: Vec<u8> = (0..plen).map(|i| (i * 31 + 7) as u8).collect();
            let job = Job::new(&midstate_for_prefix(&prefix), &target);
            for nonce in [0u64, 1, 0xff, 0x0123_4567_89ab_cdef, 0xdead_beef << 32, u64::MAX] {
                assert_eq!(
                    job.hash(nonce),
                    reference(&prefix, nonce),
                    "prefix_len={plen} nonce={nonce:#x}"
                );
            }
            assert!(job.words[JOB_TARGET..].iter().all(|w| *w == 0x5a5a_5a5a));
        }
    }
}
