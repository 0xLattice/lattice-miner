//! Metal (Apple Silicon) backend.
//!
//! Runs the kernel shared with CUDA and OpenCL (`gpu_kernel`), compiled once
//! for each tail length a search meets and checked against the CPU search
//! before its first use; the host re-verifies every hit, so a kernel bug fails
//! loudly.

use crate::gpu_kernel::{self, Job, JOB_LEN};
use crate::sha256;
use metal::{
    Buffer, CommandQueue, CompileOptions, ComputePipelineDescriptor, ComputePipelineState, Device,
    MTLCommandBufferStatus, MTLResourceOptions, MTLSize,
};
use std::collections::HashMap;
use std::mem::size_of;

/// GPU search over `[start, start+count)`. Returns the first winning
/// `(nonce, digest)` or `None`. Device, command and invalid-hit failures fail
/// the assignment.
pub fn search_metal(
    prefix: &[u8],
    target: &[u8; 32],
    start: u64,
    count: u64,
) -> Result<Option<(u64, [u8; 32])>, String> {
    if count == 0 {
        return Ok(None);
    }
    Searcher::new()?.search(prefix, target, start, count)
}

/// The device and the pipelines compiled for it, kept for every search a
/// streaming worker makes: a kernel is compiled once for each tail length.
pub struct Searcher {
    device: Device,
    queue: CommandQueue,
    pipelines: HashMap<usize, ComputePipelineState>,
    found_buf: Buffer,
    job_buf: Buffer,
    /// The job in `job_buf`, kept while the prefix and the target stay the
    /// same: a stream searches one job chunk after chunk.
    job: Option<(Vec<u8>, [u8; 32], sha256::Midstate)>,
}

impl Searcher {
    pub fn new() -> Result<Self, String> {
        let device = Device::system_default().ok_or("no Metal device")?;
        let queue = device.new_command_queue();
        let shared = MTLResourceOptions::StorageModeShared;
        let found_buf = device.new_buffer(4, shared);
        let job_buf = device.new_buffer((JOB_LEN * size_of::<u32>()) as u64, shared);
        Ok(Self {
            device,
            queue,
            pipelines: HashMap::new(),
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
        // The command buffers and encoders a search makes are autoreleased:
        // in a process that searches for as long as it runs, each search
        // drains its own.
        metal::objc::rc::autoreleasepool(|| self.search_in_pool(prefix, target, start, count))
    }

    fn search_in_pool(
        &mut self,
        prefix: &[u8],
        target: &[u8; 32],
        start: u64,
        count: u64,
    ) -> Result<Option<(u64, [u8; 32])>, String> {
        let tail_len = prefix.len() % 64;
        if !self.pipelines.contains_key(&tail_len) {
            let pipeline = self.build(tail_len)?;
            self.job = None;
            gpu_kernel::check(tail_len, &mut |prefix, target, start, count| {
                upload(&self.job_buf, &Job::new(&sha256::midstate_for_prefix(prefix), target));
                run(&self.queue, &pipeline, &self.job_buf, &self.found_buf, start, count)
            })?;
            self.pipelines.insert(tail_len, pipeline);
        }
        if self
            .job
            .as_ref()
            .is_none_or(|(p, t, _)| p != prefix || t != target)
        {
            let ms = sha256::midstate_for_prefix(prefix);
            upload(&self.job_buf, &Job::new(&ms, target));
            self.job = Some((prefix.to_vec(), *target, ms));
        }
        let (_, _, ms) = self.job.as_ref().expect("set above");
        let pipeline = &self.pipelines[&tail_len];
        let found = run(&self.queue, pipeline, &self.job_buf, &self.found_buf, start, count)?;
        match found {
            None => Ok(None),
            Some(nonce) => {
                let hash = sha256::finalize_from_midstate(ms, nonce);
                if !crate::meets_target(&hash, target) {
                    return Err("GPU reported an invalid nonce or digest".into());
                }
                Ok(Some((nonce, hash)))
            }
        }
    }

    fn build(&self, tail_len: usize) -> Result<ComputePipelineState, String> {
        let source = gpu_kernel::source(gpu_kernel::METAL, tail_len);
        let library = self
            .device
            .new_library_with_source(&source, &CompileOptions::new())
            .map_err(|error| format!("kernel compile failed: {error}"))?;
        let function = library
            .get_function("search", None)
            .map_err(|error| format!("kernel function missing: {error}"))?;
        let desc = ComputePipelineDescriptor::new();
        desc.set_compute_function(Some(&function));
        self.device
            .new_compute_pipeline_state(&desc)
            .map_err(|error| format!("pipeline failed: {error}"))
    }
}

fn upload(job_buf: &Buffer, job: &Job) {
    // Shared storage: the GPU reads what is written here at the next launch.
    unsafe {
        std::ptr::copy_nonoverlapping(job.words.as_ptr(), job_buf.contents() as *mut u32, JOB_LEN);
    }
}

/// The lowest winning nonce in `[start, start+count)` of the job in
/// `job_buf`, in launches of 16M.
fn run(
    queue: &CommandQueue,
    pipeline: &ComputePipelineState,
    job_buf: &Buffer,
    found_buf: &Buffer,
    start: u64,
    count: u64,
) -> Result<Option<u64>, String> {
    let group = pipeline.max_total_threads_per_threadgroup().min(256);
    let chunk: u64 = 16_000_000;
    let mut base = start;
    let mut remaining = count;
    while remaining > 0 {
        let n = remaining.min(chunk);
        unsafe {
            *(found_buf.contents() as *mut u32) = u32::MAX;
        }
        let cmd = queue.new_command_buffer();
        let enc = cmd.new_compute_command_encoder();
        enc.set_compute_pipeline_state(pipeline);
        enc.set_buffer(0, Some(job_buf), 0);
        enc.set_bytes(1, size_of::<u64>() as u64, &base as *const u64 as *const _);
        enc.set_bytes(2, size_of::<u64>() as u64, &n as *const u64 as *const _);
        enc.set_buffer(3, Some(found_buf), 0);
        enc.dispatch_threads(MTLSize::new(n, 1, 1), MTLSize::new(group, 1, 1));
        enc.end_encoding();
        cmd.commit();
        cmd.wait_until_completed();
        if cmd.status() != MTLCommandBufferStatus::Completed {
            return Err(format!("Metal command did not complete: {:?}", cmd.status()));
        }
        let gid = unsafe { *(found_buf.contents() as *const u32) };
        if gid != u32::MAX {
            if u64::from(gid) >= n {
                return Err("GPU reported a nonce outside its launch".into());
            }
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

    fn resident_kb() -> u64 {
        let out = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().parse().unwrap()
    }

    /// A streaming worker searches for as long as it runs: one `Searcher`
    /// searching again and again must not grow.
    #[test]
    #[ignore = "requires an available Metal device"]
    fn one_searcher_searching_again_and_again_stays_flat() {
        let mut searcher = Searcher::new().unwrap();
        for _ in 0..2_000 {
            searcher.search(b"lattice", &[0; 32], 0, 256).unwrap();
        }
        let before = resident_kb();
        for _ in 0..20_000 {
            searcher.search(b"lattice", &[0; 32], 0, 256).unwrap();
        }
        let grown = resident_kb().saturating_sub(before);
        assert!(grown < 4_096, "grew {grown} KB over 20,000 searches");
    }
}
