//! OpenCL backend — covers AMD, NVIDIA, and Intel GPUs (any OpenCL 1.2+ ICD).
//!
//! Runs the kernel shared with CUDA (`gpu_kernel`), built once for each tail
//! length a search meets, and checked against the CPU search before its first
//! use; the host re-verifies every hit, so a kernel bug fails loudly.
//!
//! Feature-gated (`--features opencl`). The OpenCL library is loaded at runtime, so
//! the build needs none and a machine without one gets an error, not a crash.

use crate::gpu_kernel::{self, Job, JOB_LEN};
use crate::sha256;
use opencl3::command_queue::CommandQueue;
use opencl3::context::Context;
use opencl3::device::{
    cl_device_type, get_all_devices, Device, CL_DEVICE_TYPE_ALL, CL_DEVICE_TYPE_GPU,
};
use opencl3::kernel::{ExecuteKernel, Kernel};
use opencl3::memory::{Buffer, CL_MEM_READ_ONLY, CL_MEM_READ_WRITE};
use opencl3::program::Program;
use opencl3::types::{cl_uint, cl_ulong, CL_BLOCKING};
use std::collections::HashMap;
use std::ptr;

/// OpenCL search over `[start, start+count)`. Returns the first winning
/// `(nonce, digest)` or `None`, or why it could not search (no OpenCL library,
/// no device, a kernel that does not build).
pub fn search_opencl(
    prefix: &[u8],
    target: &[u8; 32],
    start: u64,
    count: u64,
) -> Result<Option<(u64, [u8; 32])>, String> {
    Searcher::new()?.search(prefix, target, start, count)
}

/// The devices to search on: graphics chips, unless
/// `LATTICE_MINER_OPENCL_DEVICES=all` admits every device an OpenCL platform
/// offers. That is for checking the kernel against a CPU implementation (PoCL)
/// on a machine with no graphics chip, not for mining.
fn device_type() -> cl_device_type {
    match std::env::var("LATTICE_MINER_OPENCL_DEVICES").as_deref() {
        Ok("all") => CL_DEVICE_TYPE_ALL,
        _ => CL_DEVICE_TYPE_GPU,
    }
}

/// The device and the kernels built for it, kept for every search a
/// streaming worker makes: a kernel is built once for each tail length.
pub struct Searcher {
    context: Context,
    queue: CommandQueue,
    kernels: HashMap<usize, Kernel>,
    found_buf: Buffer<cl_uint>,
    job_buf: Buffer<cl_uint>,
    /// The job in `job_buf`, kept while the prefix and the target stay the
    /// same: a stream searches one job chunk after chunk.
    job: Option<(Vec<u8>, [u8; 32], sha256::Midstate, Job)>,
}

impl Searcher {
    pub fn new() -> Result<Self, String> {
        // A graphics card before a chip that shares the processor's memory: a
        // laptop offers both, in the order its drivers were installed.
        let device_id = get_all_devices(device_type())
            .map_err(|e| format!("get_all_devices: {e}"))?
            .into_iter()
            .min_by_key(|id| Device::new(*id).host_unified_memory().unwrap_or(false))
            .ok_or(if device_type() == CL_DEVICE_TYPE_GPU {
                "no OpenCL GPU device found"
            } else {
                "no OpenCL device found"
            })?;
        let device = Device::new(device_id);
        let context = Context::from_device(&device).map_err(|e| format!("context: {e}"))?;
        // OpenCL 1.2 `clCreateCommandQueue` (works on every ICD incl. macOS 1.2 and
        // older AMD; the 2.0 `…WithProperties` variant isn't present on macOS).
        let queue = unsafe { CommandQueue::create(&context, device_id, 0) }
            .map_err(|e| format!("queue: {e}"))?;
        let found_buf = unsafe {
            Buffer::<cl_uint>::create(&context, CL_MEM_READ_WRITE, 1, ptr::null_mut())
                .map_err(|e| format!("found_buf: {e}"))?
        };
        let job_buf = unsafe {
            Buffer::<cl_uint>::create(&context, CL_MEM_READ_ONLY, JOB_LEN, ptr::null_mut())
                .map_err(|e| format!("job_buf: {e}"))?
        };
        Ok(Searcher {
            context,
            queue,
            kernels: HashMap::new(),
            found_buf,
            job_buf,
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
        let tail_len = prefix.len() % 64;
        if !self.kernels.contains_key(&tail_len) {
            let kernel = self.build(tail_len)?;
            self.job = None;
            gpu_kernel::check(tail_len, &mut |prefix, target, start, count| {
                let job = Job::new(&sha256::midstate_for_prefix(prefix), target);
                upload(&self.queue, &mut self.job_buf, &job)?;
                run(&self.queue, &kernel, &self.job_buf, &mut self.found_buf, start, count)
            })?;
            self.kernels.insert(tail_len, kernel);
        }
        if self
            .job
            .as_ref()
            .is_none_or(|(p, t, _, _)| p != prefix || t != target)
        {
            let ms = sha256::midstate_for_prefix(prefix);
            let job = Job::new(&ms, target);
            upload(&self.queue, &mut self.job_buf, &job)?;
            self.job = Some((prefix.to_vec(), *target, ms, job));
        }
        let (_, _, ms, _) = self.job.as_ref().expect("set above");
        let kernel = &self.kernels[&tail_len];
        let found = run(&self.queue, kernel, &self.job_buf, &mut self.found_buf, start, count)?;
        Ok(found.map(|nonce| {
            let hash = sha256::finalize_from_midstate(ms, nonce);
            assert!(
                crate::meets_target(&hash, target),
                "OpenCL reported a nonce whose hash exceeds target — kernel bug"
            );
            (nonce, hash)
        }))
    }

    fn build(&self, tail_len: usize) -> Result<Kernel, String> {
        let source = gpu_kernel::source(gpu_kernel::OPENCL, tail_len);
        let program = Program::create_and_build_from_source(&self.context, &source, "")
            .map_err(|e| format!("kernel build: {e}"))?;
        Kernel::create(&program, "search").map_err(|e| format!("kernel: {e}"))
    }
}

fn upload(queue: &CommandQueue, job_buf: &mut Buffer<cl_uint>, job: &Job) -> Result<(), String> {
    unsafe {
        queue
            .enqueue_write_buffer(job_buf, CL_BLOCKING, 0, &job.words, &[])
            .map_err(|e| format!("write job: {e}"))?;
    }
    Ok(())
}

/// The lowest winning nonce in `[start, start+count)` of the job in
/// `job_buf`, in launches of 16M.
fn run(
    queue: &CommandQueue,
    kernel: &Kernel,
    job_buf: &Buffer<cl_uint>,
    found_buf: &mut Buffer<cl_uint>,
    start: u64,
    count: u64,
) -> Result<Option<u64>, String> {
    let chunk: u64 = 16_000_000;
    let mut base = start;
    let mut remaining = count;
    while remaining > 0 {
        let n = remaining.min(chunk);
        let mut gid = [u32::MAX];
        unsafe {
            queue
                .enqueue_write_buffer(found_buf, CL_BLOCKING, 0, &gid, &[])
                .map_err(|e| format!("reset found: {e}"))?;
            ExecuteKernel::new(kernel)
                .set_arg(job_buf)
                .set_arg(&(base as cl_ulong))
                .set_arg(&(n as cl_ulong))
                .set_arg(&*found_buf)
                .set_global_work_size(n as usize)
                .enqueue_nd_range(queue)
                .map_err(|e| format!("enqueue: {e}"))?;
            queue
                .enqueue_read_buffer(found_buf, CL_BLOCKING, 0, &mut gid, &[])
                .map_err(|e| format!("read found: {e}"))?;
        }
        if gid[0] != u32::MAX {
            return Ok(Some(base.wrapping_add(gid[0] as u64)));
        }
        base = base.wrapping_add(n);
        remaining -= n;
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The kernel against the CPU oracle, on whatever OpenCL device this
    /// machine offers. Ignored by default (most build machines offer none):
    /// `cargo test --features opencl -- --ignored`, with
    /// `LATTICE_MINER_OPENCL_DEVICES=all` where the only device is a CPU one.
    /// The kernel against the CPU oracle through one `Searcher`, set up once
    /// and reused as a streaming worker reuses it, on whatever OpenCL device
    /// this machine offers. Ignored by default (most build machines offer
    /// none): `cargo test --features opencl -- --ignored`, with
    /// `LATTICE_MINER_OPENCL_DEVICES=all` where the only device is a CPU one.
    #[test]
    #[ignore = "needs an OpenCL device"]
    fn one_searcher_finds_what_the_cpu_search_finds() {
        let mut searcher = Searcher::new().expect("an OpenCL device");
        // About one nonce in 65,536 wins, so most ranges hold a winner and
        // the first is rarely at the start.
        let mut target = [0xff_u8; 32];
        target[..2].fill(0);
        // Prefix lengths on both sides of every block boundary the nonce and
        // the padding can straddle, and the length of a Nexus prefix.
        for length in [0, 1, 47, 48, 55, 56, 57, 59, 60, 63, 64, 100, 111, 112, 119, 120, 200, 632] {
            let prefix: Vec<u8> = (0..length).map(|i| (i * 7 + 3) as u8).collect();
            for (start, count) in [(0, 300_000), (u32::MAX as u64 - 5, 300_000), (1 << 40, 17)] {
                assert_eq!(
                    searcher.search(&prefix, &target, start, count),
                    Ok(crate::search_cpu(&prefix, &target, start, count)),
                    "prefix of {length} bytes, {count} nonces from {start}"
                );
            }
        }
        // A range of several kernel launches that runs past the last nonce and
        // wraps to the first: nothing is skipped or searched twice on the way.
        target[..3].fill(0);
        let (start, count) = (u64::MAX - 20_000_000, 40_000_000);
        assert_eq!(
            searcher.search(b"lattice", &target, start, count),
            Ok(crate::search_cpu(b"lattice", &target, start, count))
        );
        // A range with no winner is exhausted.
        assert_eq!(searcher.search(b"lattice", &[0u8; 32], 0, 100_000), Ok(None));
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
