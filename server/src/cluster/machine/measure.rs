//! What this machine can give: its processors and its memory, or less if the container it runs in
//! has less.
use super::{Failure, Outcome};
use crate::config::{ExecutionConfig, WorkerResources};
use std::{fs, path::Path};

const MIB: u64 = 1 << 20;

/// `limits` from the configuration are the most this machine takes.
pub(super) fn resources(
    execution: &ExecutionConfig,
    limits: Option<WorkerResources>,
) -> Outcome<WorkerResources> {
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get() as u64);
    let threads = limits
        .map_or(threads, |l| threads.min(l.max_threads))
        .min(256);
    let machine = memory().unwrap_or(4 << 30);
    // The rest is for the system, the page cache and what the budgets do not count.
    let memory = limits.map_or(machine / 4 * 3, |l| {
        (machine / 4 * 3).min(l.memory_limit_bytes)
    });
    let control = (memory / 6).clamp(128 * MIB, 2 << 30);
    let queue = execution
        .max_queue_bytes_per_replica
        .saturating_add(execution.max_retained_result_bytes_per_worker);
    let free = memory.saturating_sub(control).saturating_sub(queue);
    if free < 64 * MIB {
        return Err(Failure(format!(
            "This machine has {} MiB of memory for the database, and it needs at least {} MiB.",
            machine / MIB,
            (queue + 192 * MIB).div_ceil(3) * 4 / MIB
        )));
    }
    let resources = WorkerResources {
        max_threads: threads,
        memory_limit_bytes: memory,
        task_memory_limit_bytes: (free / 4).max(free.min(1 << 30)),
        control_memory_reserve_bytes: control,
    };
    resources
        .validate_execution(execution)
        .map_err(|error| Failure(format!("This machine cannot run the database: {error}.")))?;
    Ok(resources)
}

fn memory() -> Option<u64> {
    let meminfo = fs::read_to_string("/proc/meminfo").ok()?;
    let total = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?
        .trim()
        .strip_suffix("kB")?
        .trim()
        .parse::<u64>()
        .ok()?
        * 1_024;
    let root = Path::new("/sys/fs/cgroup");
    let own = fs::read_to_string("/proc/self/cgroup").ok();
    let own = own
        .as_deref()
        .and_then(|text| text.lines().find_map(|line| line.strip_prefix("0::/")))
        .unwrap_or_default();
    // A limit of any group above this one holds too.
    let v2 = root
        .join(own)
        .ancestors()
        .take_while(|path| path.starts_with(root))
        .filter_map(|path| limit(&path.join("memory.max")))
        .min();
    let v1 = limit(&root.join("memory/memory.limit_in_bytes"));
    Some(
        total
            .min(v2.unwrap_or(u64::MAX))
            .min(v1.unwrap_or(u64::MAX)),
    )
}

fn limit(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}
