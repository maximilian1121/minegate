use std::sync::{Mutex, OnceLock};

use serde_json::{Value, json};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};

fn round(value: f64, precision: f64) -> f64 {
    (value * precision).round() / precision
}

fn mb(bytes: u64) -> f64 {
    round(bytes as f64 / 1_048_576.0, 100.0)
}

pub fn sample() -> (Value, Value) {
    static SYSTEM: OnceLock<Mutex<System>> = OnceLock::new();
    static PHYSICAL_CORES: OnceLock<Option<usize>> = OnceLock::new();
    let mut system = SYSTEM
        .get_or_init(|| Mutex::new(System::new()))
        .lock()
        .unwrap();
    system.refresh_cpu_all();
    system.refresh_memory();

    let pid = Pid::from_u32(std::process::id());
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing()
            .with_cpu()
            .with_memory()
            .without_tasks(),
    );
    let process = system.process(pid);
    let (cpu_user, cpu_system, threads, open_fds) = process_details();
    let total = system.total_memory();
    let available = system.available_memory();
    let used = total.saturating_sub(available);
    let cpu_frequency = system
        .cpus()
        .first()
        .map(|cpu| cpu.frequency())
        .filter(|&mhz| mhz > 0);

    (
        json!({
            "pid": pid.as_u32(),
            "ram_mb": process.map(|process| mb(process.memory())),
            "ram_vms_mb": process.map(|process| mb(process.virtual_memory())),
            "cpu_percent": process.map(|process| round(f64::from(process.cpu_usage()), 10.0)),
            "cpu_user": cpu_user,
            "cpu_system": cpu_system,
            "threads": threads,
            "open_fds": open_fds,
        }),
        json!({
            "cpu_count": system.cpus().len(),
            "cpu_count_physical": PHYSICAL_CORES.get_or_init(System::physical_core_count),
            "cpu_percent": round(f64::from(system.global_cpu_usage()), 10.0),
            "cpu_freq_mhz": cpu_frequency,
            "ram_total_mb": mb(total),
            "ram_used_mb": mb(used),
            "ram_available_mb": mb(available),
            "ram_percent": (total > 0).then(|| round(100.0 * used as f64 / total as f64, 10.0)),
        }),
    )
}

type ProcessDetails = (Option<f64>, Option<f64>, Option<i64>, Option<usize>);

#[cfg(target_os = "linux")]
fn process_details() -> ProcessDetails {
    use procfs::process::Process;

    let Ok(process) = Process::myself() else {
        return ProcessDetails::default();
    };
    let ticks = procfs::ticks_per_second() as f64;
    let open_fds = process.fd_count().ok();
    match process.stat() {
        Ok(stat) => (
            Some(round(stat.utime as f64 / ticks, 100.0)),
            Some(round(stat.stime as f64 / ticks, 100.0)),
            Some(stat.num_threads),
            open_fds,
        ),
        Err(_) => (None, None, None, open_fds),
    }
}

#[cfg(not(target_os = "linux"))]
fn process_details() -> ProcessDetails {
    ProcessDetails::default()
}
