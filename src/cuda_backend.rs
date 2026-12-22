//! CUDA backend — native performance on NVIDIA GPUs (incl. cloud rental:
//! vast.ai / RunPod / Lambda). Uses `cudarc` with dynamic loading (libcuda is
//! resolved at runtime, so the host binary builds without the CUDA toolkit) and
//! NVRTC (the kernel is compiled at runtime, mirroring the OpenCL path).
//!
//! Runs the kernel shared with OpenCL (`gpu_kernel`), compiled once for each
//! tail length a search meets, and checked against the CPU search before its
//! first use; the host re-verifies every hit. Feature-gated (`--features cuda`).

use crate::gpu_kernel::{self, Job, JOB_LEN};
use crate::sha256;
use cudarc::driver::{CudaDevice, CudaFunction, CudaSlice, DeviceRepr, LaunchAsync, LaunchConfig};
use cudarc::nvrtc::compile_ptx;
use std::collections::HashMap;
use std::sync::Arc;

/// A job as the kernel's by-value parameter (`struct Job` in `gpu_kernel`).
#[repr(C)]
#[derive(Clone, Copy)]
struct JobParam([u32; JOB_LEN]);
unsafe impl DeviceRepr for JobParam {}

pub fn search_cuda(
    prefix: &[u8],
    target: &[u8; 32],
    start: u64,
    count: u64,
) -> Result<Option<(u64, [u8; 32])>, String> {
    Searcher::new()?.search(prefix, target, start, count)
}

/// The device and the kernels compiled for it, kept for every search a
/// streaming worker makes: CUDA is initialised once, and a kernel compiled
/// once for each tail length.
pub struct Searcher {
    dev: Arc<CudaDevice>,
    kernels: HashMap<usize, CudaFunction>,
    found: CudaSlice<u32>,
    /// The job of the last search, kept while the prefix and the target stay
    /// the same: a stream searches one job chunk after chunk.
    job: Option<(Vec<u8>, [u8; 32], sha256::Midstate, Job)>,
}

impl Searcher {
    pub fn new() -> Result<Self, String> {
        let dev = CudaDevice::new(0).map_err(|e| format!("CudaDevice::new: {e}"))?;
        let found = dev
            .htod_copy(vec![u32::MAX])
            .map_err(|e| format!("htod found: {e}"))?;
        Ok(Self {
            dev,
            kernels: HashMap::new(),
            found,
            job: None,
        })
    }

    /// The first winning `(nonce, digest)` in `[start, start+count)`, or `None`.
    pub fn search(
        &mut self,
        prefix: &[u8],
        target: &[u8; 32],
        start: u64,
        count: u64,
    ) -> Result<Option<(u64, [u8; 32])>, String> {
        if self
            .job
            .as_ref()
            .is_none_or(|(p, t, _, _)| p != prefix || t != target)
        {
            let ms = sha256::midstate_for_prefix(prefix);
            let job = Job::new(&ms, target);
            self.job = Some((prefix.to_vec(), *target, ms, job));
        }
        let (_, _, ms, job) = self.job.as_ref().expect("set above");
        let func = kernel(&self.dev, &mut self.kernels, &mut self.found, job.tail_len)?;
        let found = run(&self.dev, &func, &mut self.found, job, start, count)?;
        Ok(found.map(|nonce| {
            let hash = sha256::finalize_from_midstate(ms, nonce);
            assert!(
                crate::meets_target(&hash, target),
                "CUDA reported a nonce whose hash exceeds target — kernel bug"
            );
            (nonce, hash)
        }))
    }
}

/// The kernel for `tail_len`, compiled and checked the first time it is asked
/// for. A kernel that finds other than what the CPU search finds is an error:
/// this backend is not tested on hardware before release.
fn kernel(
    dev: &Arc<CudaDevice>,
    kernels: &mut HashMap<usize, CudaFunction>,
    found: &mut CudaSlice<u32>,
    tail_len: usize,
) -> Result<CudaFunction, String> {
    if let Some(func) = kernels.get(&tail_len) {
        return Ok(func.clone());
    }
    let ptx = compile_ptx(gpu_kernel::source(gpu_kernel::CUDA, tail_len))
        .map_err(|e| format!("nvrtc compile: {e}"))?;
    let module = format!("pow{tail_len}");
    dev.load_ptx(ptx, &module, &["search"])
        .map_err(|e| format!("load_ptx: {e}"))?;
    let func = dev.get_func(&module, "search").ok_or("kernel fn not found")?;
    gpu_kernel::check(tail_len, &mut |prefix, target, start, count| {
        let job = Job::new(&sha256::midstate_for_prefix(prefix), target);
        run(dev, &func, found, &job, start, count)
    })?;
    kernels.insert(tail_len, func.clone());
    Ok(func)
}

/// The lowest winning nonce in `[start, start+count)`, in launches of 16M.
fn run(
    dev: &Arc<CudaDevice>,
    func: &CudaFunction,
    found: &mut CudaSlice<u32>,
    job: &Job,
    start: u64,
    count: u64,
) -> Result<Option<u64>, String> {
    let param = JobParam(job.words);
    let block = 256u32;
    let chunk: u64 = 16_000_000;
    let mut base = start;
    let mut remaining = count;
    while remaining > 0 {
        let n = remaining.min(chunk);
        dev.htod_sync_copy_into(&[u32::MAX], found)
            .map_err(|e| format!("htod found: {e}"))?;
        let grid = n.div_ceil(block as u64) as u32;
        let cfg = LaunchConfig {
            grid_dim: (grid, 1, 1),
            block_dim: (block, 1, 1),
            shared_mem_bytes: 0,
        };
        unsafe {
            func.clone()
                .launch(cfg, (param, base, n, &*found))
                .map_err(|e| format!("launch: {e}"))?;
        }
        let gid = dev
            .dtoh_sync_copy(found)
            .map_err(|e| format!("dtoh found: {e}"))?[0];
        if gid != u32::MAX {
            return Ok(Some(base.wrapping_add(gid as u64)));
        }
        base = base.wrapping_add(n);
        remaining -= n;
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The kernel against the CPU oracle through one `Searcher`, set up once
    /// and reused as a streaming worker reuses it: `cargo test --features
    /// cuda -- --ignored` on a machine with an NVIDIA GPU.
    #[test]
    #[ignore = "needs an NVIDIA GPU"]
    fn one_searcher_finds_what_the_cpu_search_finds() {
        let mut searcher = Searcher::new().expect("a CUDA device");
        let mut target = [0xff_u8; 32];
        target[..2].fill(0);
        for length in [0, 1, 47, 48, 55, 56, 57, 59, 60, 63, 64, 100, 119, 120, 200, 632] {
            let prefix: Vec<u8> = (0..length).map(|i| (i * 7 + 3) as u8).collect();
            for (start, count) in [(0, 300_000), (u64::MAX - 5, 300_000), (1 << 40, 17)] {
                assert_eq!(
                    searcher.search(&prefix, &target, start, count),
                    Ok(crate::search_cpu(&prefix, &target, start, count)),
                    "prefix of {length} bytes, {count} nonces from {start}"
                );
            }
        }
        // Several launches, wrapping past the last nonce; then no winner.
        target[..3].fill(0);
        let (start, count) = (u64::MAX - 20_000_000, 40_000_000);
        assert_eq!(
            searcher.search(b"lattice", &target, start, count),
            Ok(crate::search_cpu(b"lattice", &target, start, count))
        );
        assert_eq!(searcher.search(b"lattice", &[0; 32], 0, 100_000), Ok(None));
        // Back to an earlier prefix and target: the job kept for the last
        // search is replaced, not reused.
        let mut easy = [0xff_u8; 32];
        easy[..2].fill(0);
        assert_eq!(
            searcher.search(&[], &easy, 0, 300_000),
            Ok(crate::search_cpu(&[], &easy, 0, 300_000))
        );
    }
}
