use super::{Monitor, now_ns};
use serde::Serialize;
use std::{
    fs, io,
    path::{Path, PathBuf},
    thread,
    time::Duration,
};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};

#[derive(Clone, Serialize)]
pub(super) struct Sample {
    pub ts_ms: u64,
    pub cpu_percent: Option<f32>,
    pub rss_bytes: Option<u64>,
    pub disk_bytes: Option<u64>,
    pub cgroup_peak_bytes: Option<u64>,
    pub cgroup_limit_bytes: Option<u64>,
    requests: u64,
    errors: u64,
}

// Bound both work and open directory handles. Missing files (e.g. a WAL
// disappearing during the scan) invalidate this reading only.
fn disk(path: &Path, budget: &mut usize, depth: usize) -> Option<u64> {
    if depth > 32 {
        return None;
    }
    let mut bytes = 0u64;
    for entry in fs::read_dir(path).ok()? {
        *budget = budget.checked_sub(1)?;
        let entry = entry.ok()?;
        let meta = entry.metadata().ok()?;
        if meta.is_dir() {
            bytes = bytes.checked_add(disk(&entry.path(), budget, depth + 1)?)?;
        } else if meta.is_file() {
            bytes = bytes.checked_add(meta.len())?;
        }
    }
    Some(bytes)
}

// The Linux cgroup peak includes shorter bursts than a 1 Hz RSS sample.
// Only expose a bounded cgroup. The host's peak is unrelated to Tinyflare.
fn memory_budget() -> Option<(u64, u64)> {
    let membership = fs::read_to_string("/proc/self/cgroup").ok()?;
    let relative = membership.lines().find_map(|s| s.strip_prefix("0::/"))?;
    if relative.split('/').any(|p| p == "..") {
        return None;
    }
    let dir = Path::new("/sys/fs/cgroup").join(relative);
    let read = |field: &str| {
        fs::read_to_string(dir.join(field))
            .ok()?
            .trim()
            .parse::<u64>()
            .ok()
    };
    Some((read("memory.peak")?, read("memory.max")?))
}

pub(super) fn start(state: PathBuf, monitor: &'static Monitor) -> io::Result<()> {
    thread::Builder::new()
        .name("observe".into())
        .spawn(move || {
            sysinfo::set_open_files_limit(0);
            let mut system = System::new();
            let pid = Pid::from_u32(std::process::id());
            let kind = ProcessRefreshKind::nothing()
                .without_tasks()
                .with_cpu()
                .with_memory();
            let mut disk_bytes = None;
            let mut warm = false;
            for tick in 0..=u64::MAX {
                if tick % 5 == 0 || tick == 1 {
                    disk_bytes = disk(&state, &mut 100_000, 0);
                }
                system.refresh_processes_specifics(ProcessesToUpdate::All, true, kind);
                // Every workerd (main, deployed or short-lived) is a direct child.
                let mut cpu = 0.;
                let mut rss = 0;
                for (id, p) in system.processes() {
                    if *id == pid || p.parent() == Some(pid) {
                        cpu += p.cpu_usage();
                        rss += p.memory();
                    }
                }
                let visible = system.process(pid).is_some();
                let budget = memory_budget();
                let mut h = monitor.history.lock().unwrap();
                let sample = Sample {
                    ts_ms: now_ns() / 1_000_000,
                    cpu_percent: (visible && warm && cpu.is_finite()).then_some(cpu),
                    rss_bytes: (visible && rss > 0).then_some(rss),
                    disk_bytes,
                    cgroup_peak_bytes: budget.map(|b| b.0),
                    cgroup_limit_bytes: budget.map(|b| b.1),
                    requests: h.requests,
                    errors: h.errors,
                };
                warm = visible;
                if h.samples.len() == 300 {
                    h.samples.pop_front();
                }
                h.samples.push_back(sample);
                drop(h);
                thread::sleep(Duration::from_secs(1));
            }
        })?;
    Ok(())
}
