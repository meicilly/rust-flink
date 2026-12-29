//! Standalone process budgets and admission control based on resident memory.
//! Each guard measures the native process itself. External workers have their
//! own JVM heap limits derived from the TaskManager budget.

use crate::ProcessRole;
use flink_runtime_control::{TaskManagerHardwareDescription, TaskManagerMemoryConfiguration};
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    fs,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc, Mutex,
    },
    thread,
    time::Duration,
};

pub const JOBMANAGER_MEMORY_PROCESS_SIZE: &str = "jobmanager.memory.process.size";
pub const TASKMANAGER_MEMORY_PROCESS_SIZE: &str = "taskmanager.memory.process.size";
pub const JVM_WORKER_MEMORY_MAX: &str = "jvm.worker.memory.max";

const MIB: u64 = 1024 * 1024;
const MIN_PROCESS_BYTES: u64 = 64 * MIB;
const DEFAULT_PROCESS_BYTES: u64 = 1024 * MIB;

/// Parse a positive integer byte count. A missing suffix means bytes. All
/// suffixes use binary multiples, so `1m`, `1 MB` and `1 MiB` each mean 2^20 bytes.
pub fn parse_memory_size(raw: &str, option: &str) -> Result<u64> {
    let invalid = || {
        RhError::new(
            ErrorCode::Config,
            format!("invalid memory size for {option}: {raw:?}, expected a positive byte count or a size in B, KiB, MiB or GiB"),
        )
    };
    let value = raw.trim();
    let digits = value.bytes().take_while(u8::is_ascii_digit).count();
    let (number, unit) = value.split_at(digits);
    let multiplier = match unit.trim_start().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => MIB,
        "g" | "gb" | "gib" => 1024 * MIB,
        _ => return Err(invalid()),
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(multiplier))
        .filter(|&n| n != 0)
        .ok_or_else(invalid)
}

fn validate_process_size(bytes: u64, option: &str) -> Result<()> {
    if bytes < MIN_PROCESS_BYTES {
        return Err(RhError::new(
            ErrorCode::Config,
            format!("{option} must be at least 64 MiB, got {bytes} bytes"),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessMemorySettings {
    /// Resident memory limit of the current native process.
    pub limit_bytes: u64,
    /// The JobManager also needs this budget when launching JVM workers.
    pub taskmanager: TaskManagerMemoryBudget,
}

impl ProcessMemorySettings {
    pub fn from_config(role: ProcessRole, config: &Configuration) -> Result<Self> {
        let read = |key| {
            config
                .get_string(key)
                .map(|s| parse_memory_size(s, key))
                .transpose()
        };
        let jm = read(JOBMANAGER_MEMORY_PROCESS_SIZE)?.unwrap_or(DEFAULT_PROCESS_BYTES);
        validate_process_size(jm, JOBMANAGER_MEMORY_PROCESS_SIZE)?;
        let tm = read(TASKMANAGER_MEMORY_PROCESS_SIZE)?.unwrap_or(DEFAULT_PROCESS_BYTES);
        let taskmanager =
            TaskManagerMemoryBudget::from_process_size(tm, read(JVM_WORKER_MEMORY_MAX)?)?;
        let limit_bytes = match role {
            ProcessRole::JobManager => jm,
            ProcessRole::TaskManager => tm,
        };
        Ok(Self {
            limit_bytes,
            taskmanager,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskManagerMemoryBudget {
    pub hardware: TaskManagerHardwareDescription,
    pub memory_configuration: TaskManagerMemoryConfiguration,
    pub jvm_worker_min_heap_mb: u32,
    pub jvm_worker_max_heap_mb: u32,
}

impl TaskManagerMemoryBudget {
    pub fn from_process_size(
        process_bytes: u64,
        explicit_jvm_worker_max: Option<u64>,
    ) -> Result<Self> {
        validate_process_size(process_bytes, TASKMANAGER_MEMORY_PROCESS_SIZE)?;

        // Scale the fixed Flink reservations down for small native processes.
        // Assign rounding remainders to task heap so all byte counts add up.
        let jvm_overhead = (process_bytes / 10).clamp(8 * MIB, 1024 * MIB);
        let jvm_metaspace = (process_bytes / 10).min(256 * MIB);
        let total_flink_memory = process_bytes - jvm_overhead - jvm_metaspace;
        let framework_heap = (total_flink_memory / 10).min(128 * MIB);
        let framework_off_heap = framework_heap;
        let managed_memory = (u128::from(total_flink_memory) * 2 / 5) as u64;
        let network_memory = total_flink_memory / 10;
        let task_off_heap = 0;
        let task_heap = total_flink_memory
            - framework_heap
            - framework_off_heap
            - managed_memory
            - network_memory
            - task_off_heap;
        let max_heap_mb = match explicit_jvm_worker_max {
            Some(bytes) => {
                // Validate bytes before rounding down to whole JVM megabytes.
                let maximum = process_bytes - process_bytes.div_ceil(4);
                if !(32 * MIB..=maximum).contains(&bytes) {
                    return Err(RhError::new(
                        ErrorCode::Config,
                        format!("{JVM_WORKER_MEMORY_MAX} must be at least 32 MiB and at most 75% of {TASKMANAGER_MEMORY_PROCESS_SIZE} ({maximum} bytes), got {bytes} bytes"),
                    ));
                }
                u32::try_from(bytes / MIB).map_err(|_| {
                    RhError::new(
                        ErrorCode::Config,
                        format!("{JVM_WORKER_MEMORY_MAX} exceeds the supported JVM heap size"),
                    )
                })?
            }
            None => (task_heap / MIB)
                .clamp(32, 512)
                .min(process_bytes / 2 / MIB) as u32,
        };
        Ok(Self {
            hardware: TaskManagerHardwareDescription {
                cpu_cores: thread::available_parallelism()
                    .map_or(1, |n| u32::try_from(n.get()).unwrap_or(u32::MAX)),
                physical_memory: process_bytes,
                free_memory: total_flink_memory,
                managed_memory,
            },
            memory_configuration: TaskManagerMemoryConfiguration {
                framework_heap,
                framework_off_heap,
                task_heap,
                task_off_heap,
                network_memory,
                managed_memory,
                jvm_metaspace,
                jvm_overhead,
                total_flink_memory,
                total_process_memory: process_bytes,
            },
            jvm_worker_min_heap_mb: 64.min(max_heap_mb),
            jvm_worker_max_heap_mb: max_heap_mb,
        })
    }

    pub fn jvm_worker_heap_mb(&self) -> (u32, u32) {
        (self.jvm_worker_min_heap_mb, self.jvm_worker_max_heap_mb)
    }
}

fn parse_status_rss(status: &str) -> Option<u64> {
    let line = status.lines().find_map(|s| s.strip_prefix("VmRSS:"))?;
    let mut fields = line.split_ascii_whitespace();
    let kib = fields.next()?.parse::<u64>().ok()?;
    if fields.next()? != "kB" {
        return None;
    }
    kib.checked_mul(1024)
}

/// Read the current resident set in bytes. Linux reports VmRSS in KiB,
/// independent of the host page size. A failed sample is never treated as zero.
pub fn read_self_rss_bytes() -> Option<u64> {
    parse_status_rss(&fs::read_to_string("/proc/self/status").ok()?)
}

#[derive(Debug, Clone, Copy)]
pub struct RssGuardConfig {
    pub role: ProcessRole,
    pub limit_bytes: u64,
    pub soft_ratio: f64,
    pub hard_ratio: f64,
    pub poll_interval: Duration,
}

impl RssGuardConfig {
    pub fn new(role: ProcessRole, limit_bytes: u64) -> Self {
        Self {
            role,
            limit_bytes,
            soft_ratio: 0.85,
            hard_ratio: 1.0,
            poll_interval: Duration::from_millis(500),
        }
    }
}

/// Dropping the handle stops sampling even if an executor still owns a flag.
#[derive(Debug)]
pub struct RssGuardHandle {
    pressure: Arc<AtomicBool>,
    last_rss: Arc<AtomicU64>,
    limit_bytes: u64,
    stop: mpsc::Sender<()>,
    task: Mutex<Option<thread::JoinHandle<()>>>,
}

impl RssGuardHandle {
    pub fn is_under_pressure(&self) -> bool {
        self.pressure.load(Ordering::Acquire)
    }

    pub fn pressure_flag(&self) -> Arc<AtomicBool> {
        self.pressure.clone()
    }

    pub fn last_rss_bytes(&self) -> u64 {
        self.last_rss.load(Ordering::Acquire)
    }

    pub fn limit_bytes(&self) -> u64 {
        self.limit_bytes
    }

    /// Wake the sampler immediately and wait for it to finish. Idempotent.
    pub fn stop(&self) {
        if let Some(task) = self.task.lock().unwrap().take() {
            let _ = self.stop.send(());
            let _ = task.join();
        }
    }
}

impl Drop for RssGuardHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// REST and direct JobMaster RPC submissions observe the same process guard.
pub(crate) fn check_job_admission(guard: Option<&RssGuardHandle>) -> Result<()> {
    if let Some(guard) = guard.filter(|guard| guard.is_under_pressure()) {
        return Err(RhError::new(
            ErrorCode::Backpressure,
            format!(
                "JobManager under memory pressure (RSS {} bytes, limit {} bytes), retry submission later",
                guard.last_rss_bytes(),
                guard.limit_bytes(),
            ),
        ));
    }
    Ok(())
}

pub fn spawn_rss_guard(config: RssGuardConfig) -> RssGuardHandle {
    spawn_rss_guard_with_hooks(config, read_self_rss_bytes, |_, _| std::process::exit(137))
}

/// The reader returns bytes or None when RSS is unavailable. On a hard limit
/// the hook receives the measured RSS and configured limit, then polling ends.
pub fn spawn_rss_guard_with_hooks(
    config: RssGuardConfig,
    mut rss_reader: impl FnMut() -> Option<u64> + Send + 'static,
    hard_limit_hook: impl FnOnce(u64, u64) + Send + 'static,
) -> RssGuardHandle {
    let RssGuardConfig {
        role,
        limit_bytes,
        soft_ratio,
        hard_ratio,
        poll_interval,
    } = config;
    // Keep both production watermarks exact even beyond f64 integer precision.
    let watermark = |ratio: f64| {
        if ratio == 1.0 {
            limit_bytes
        } else if ratio == 0.85 {
            (u128::from(limit_bytes) * 85).div_ceil(100) as u64
        } else {
            (limit_bytes as f64 * ratio).ceil() as u64
        }
    };
    let soft = watermark(soft_ratio);
    let hard = watermark(hard_ratio);

    let pressure = Arc::new(AtomicBool::new(false));
    let last_rss = Arc::new(AtomicU64::new(0));
    let flag = pressure.clone();
    let sample = last_rss.clone();
    let (stop, stopped) = mpsc::channel();
    // The single-threaded cluster reactor can be busy with a JVM snapshot.
    // Keep sampling independent and make shutdown interrupt the polling wait.
    let task = thread::spawn(move || {
        let mut missing = false;
        loop {
            if let Some(rss_bytes) = rss_reader() {
                missing = false;
                sample.store(rss_bytes, Ordering::Release);
                let under_pressure = rss_bytes >= soft;
                if flag.swap(under_pressure, Ordering::AcqRel) != under_pressure {
                    if under_pressure {
                        tracing::warn!(
                            ?role,
                            rss_bytes,
                            limit_bytes,
                            "Process under memory pressure, pausing admission"
                        );
                    } else {
                        tracing::info!(
                            ?role,
                            rss_bytes,
                            limit_bytes,
                            "Memory pressure cleared, resuming admission"
                        );
                    }
                }
                if rss_bytes >= hard {
                    tracing::error!(
                        ?role,
                        rss_bytes,
                        rss_mib = rss_bytes / MIB,
                        limit_bytes,
                        limit_mib = limit_bytes / MIB,
                        "Process RSS hard limit reached"
                    );
                    hard_limit_hook(rss_bytes, limit_bytes);
                    break;
                }
            } else if !missing {
                missing = true;
                tracing::warn!(
                    ?role,
                    "Could not sample process RSS, retaining the last admission state"
                );
            }
            if !matches!(
                stopped.recv_timeout(poll_interval),
                Err(mpsc::RecvTimeoutError::Timeout)
            ) {
                break;
            }
        }
    });
    RssGuardHandle {
        pressure,
        last_rss,
        limit_bytes,
        stop,
        task: Mutex::new(Some(task)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn units_are_binary_and_bare_numbers_are_bytes() -> Result<()> {
        for (input, bytes) in [
            (" 23 ", 23),
            ("23 B", 23),
            ("1K", 1024),
            ("2 kb", 2048),
            ("3KiB", 3072),
            ("512 m", 512 * MIB),
            ("4Mb", 4 * MIB),
            (" 5 \t  mIB ", 5 * MIB),
            ("1g", 1024 * MIB),
            ("2GB", 2048 * MIB),
            ("1 GiB", 1024 * MIB),
            ("18446744073709551615", u64::MAX),
        ] {
            assert_eq!(parse_memory_size(input, "size")?, bytes, "{input:?}");
        }
        Ok(())
    }

    #[test]
    fn invalid_or_overflowing_sizes_identify_the_setting() {
        for input in [
            "",
            "   ",
            "M",
            "abc",
            "-1",
            "+1",
            "0",
            "00 b",
            "1.5G",
            "1 2m",
            "1t",
            "1Mi B",
            "18446744073709551616",
            "18446744073709551615K",
        ] {
            let error = parse_memory_size(input, JVM_WORKER_MEMORY_MAX).unwrap_err();
            assert_eq!(error.code(), ErrorCode::Config, "{input:?}");
            assert!(error.message.contains(JVM_WORKER_MEMORY_MAX));
        }
    }

    #[test]
    fn process_limits_are_role_specific_and_workers_use_the_tm_budget() -> Result<()> {
        use ProcessRole::{JobManager, TaskManager};
        let mut config = Configuration::new();
        for role in [JobManager, TaskManager] {
            let settings = ProcessMemorySettings::from_config(role, &config)?;
            assert_eq!(settings.limit_bytes, 1024 * MIB);
            assert_eq!(settings.taskmanager.hardware.physical_memory, 1024 * MIB);
        }
        config.set(JOBMANAGER_MEMORY_PROCESS_SIZE, "64MiB");
        config.set(TASKMANAGER_MEMORY_PROCESS_SIZE, "256m");
        config.set(JVM_WORKER_MEMORY_MAX, "192m");
        let jm = ProcessMemorySettings::from_config(JobManager, &config)?;
        let tm = ProcessMemorySettings::from_config(TaskManager, &config)?;
        assert_eq!(jm.limit_bytes, 64 * MIB);
        assert_eq!(tm.limit_bytes, 256 * MIB);
        assert_eq!(jm.taskmanager.jvm_worker_heap_mb(), (64, 192));
        assert_eq!(tm.taskmanager.jvm_worker_heap_mb(), (64, 192));

        for (role, key) in [
            (JobManager, JOBMANAGER_MEMORY_PROCESS_SIZE),
            (TaskManager, TASKMANAGER_MEMORY_PROCESS_SIZE),
        ] {
            let mut invalid = Configuration::new();
            invalid.set(key, MIN_PROCESS_BYTES - 1);
            let error = ProcessMemorySettings::from_config(role, &invalid).unwrap_err();
            assert_eq!(error.code(), ErrorCode::Config);
            assert!(error.message.contains(key));
        }
        Ok(())
    }

    #[test]
    fn memory_components_balance_to_the_byte_at_all_sizes() -> Result<()> {
        for bytes in [
            MIN_PROCESS_BYTES,
            MIN_PROCESS_BYTES + 1,
            1024 * MIB,
            4096 * MIB + 7,
            u64::MAX,
        ] {
            let budget = TaskManagerMemoryBudget::from_process_size(bytes, None)?;
            let m = &budget.memory_configuration;
            assert_eq!(m.total_process_memory, bytes);
            assert_eq!(
                m.total_flink_memory + m.jvm_metaspace + m.jvm_overhead,
                bytes
            );
            assert_eq!(
                m.framework_heap
                    + m.framework_off_heap
                    + m.task_heap
                    + m.task_off_heap
                    + m.network_memory
                    + m.managed_memory,
                m.total_flink_memory
            );
            assert!(m.task_heap > 0);
            assert_eq!(
                m.managed_memory,
                (u128::from(m.total_flink_memory) * 40 / 100) as u64
            );
            assert_eq!(m.network_memory, m.total_flink_memory / 10);
            assert!(budget.hardware.cpu_cores > 0);
            assert_eq!(budget.hardware.physical_memory, bytes);
            assert_eq!(budget.hardware.free_memory, m.total_flink_memory);
            assert_eq!(budget.hardware.managed_memory, m.managed_memory);
            let (min, max) = budget.jvm_worker_heap_mb();
            assert_eq!(min, max.min(64));
            assert!((32..=512).contains(&max));
            assert!(u64::from(max) * MIB <= bytes / 2);
        }
        Ok(())
    }

    #[test]
    fn heap_bounds_are_checked_before_rounding_to_mib() -> Result<()> {
        let heap = |bytes, worker| {
            TaskManagerMemoryBudget::from_process_size(bytes, worker)
                .map(|b| b.jvm_worker_heap_mb())
        };
        assert_eq!(heap(64 * MIB, None)?, (32, 32));
        assert_eq!(heap(1024 * MIB, None)?, (64, 245));
        assert_eq!(heap(u64::MAX, None)?, (64, 512));
        assert_eq!(heap(64 * MIB, Some(32 * MIB + 20))?, (32, 32));
        assert_eq!(heap(64 * MIB, Some(48 * MIB))?, (48, 48));
        for result in [
            heap(MIN_PROCESS_BYTES - 1, None),
            heap(64 * MIB, Some(32 * MIB - 1)),
            heap(64 * MIB, Some(48 * MIB + 1)),
            heap(u64::MAX, Some((u64::from(u32::MAX) + 1) * MIB)),
        ] {
            assert_eq!(result.unwrap_err().code(), ErrorCode::Config);
        }
        Ok(())
    }

    #[test]
    fn rss_is_current_resident_memory_in_bytes() {
        assert_eq!(
            parse_status_rss("VmSize: 100 kB\nVmHWM: 90 kB\nVmRSS:\t  48 kB\n"),
            Some(48 * 1024)
        );
        assert_eq!(parse_status_rss("VmHWM: 48 kB"), None);
        assert_eq!(parse_status_rss("VmRSS: invalid kB"), None);
        assert_eq!(parse_status_rss("VmRSS: 18446744073709551615 kB"), None);
        #[cfg(target_os = "linux")]
        assert!(read_self_rss_bytes().is_some_and(|rss| rss > 0));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn production_guard_exits_137_on_real_rss() {
        const CHILD: &str = "FLINK_TEST_RSS_GUARD_CHILD";
        if std::env::var_os(CHILD).is_some() {
            // Inject only the limit, so this exercises both procfs and the
            // production exit hook without allocating large amounts of RAM.
            let _guard = spawn_rss_guard(RssGuardConfig::new(ProcessRole::JobManager, 1));
            thread::sleep(Duration::from_secs(3));
            std::process::exit(1);
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "memory::tests::production_guard_exits_137_on_real_rss",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(137), "{output:?}");
    }

    #[test]
    fn guard_tracks_crossings_retains_failed_samples_and_stops_at_hard_limit() {
        // Each call to the reader confirms processing of the previous sample.
        let (send, receive) = mpsc::channel();
        let (ready, reading) = mpsc::channel();
        let (exit, exited) = mpsc::channel();
        let timeout = Duration::from_secs(3);
        let mut config = RssGuardConfig::new(ProcessRole::TaskManager, 100);
        config.poll_interval = Duration::from_millis(1);
        let guard = spawn_rss_guard_with_hooks(
            config,
            move || {
                ready.send(()).unwrap();
                receive.recv_timeout(timeout).unwrap_or(None)
            },
            move |rss, limit| exit.send((rss, limit)).unwrap(),
        );
        let flag = guard.pressure_flag();
        assert_eq!(guard.limit_bytes(), 100);
        reading.recv_timeout(timeout).unwrap();
        for (rss, latest, expected) in [
            (Some(84), 84, false),
            (Some(85), 85, true),
            (None, 85, true),
            (Some(99), 99, true),
            (Some(84), 84, false),
        ] {
            send.send(rss).unwrap();
            reading.recv_timeout(timeout).unwrap();
            assert_eq!(guard.last_rss_bytes(), latest);
            assert_eq!(guard.is_under_pressure(), expected);
            assert_eq!(flag.load(Ordering::Acquire), expected);
        }
        send.send(Some(100)).unwrap();
        assert_eq!(exited.recv_timeout(timeout).unwrap(), (100, 100));
        guard.stop();
        assert!(guard.is_under_pressure());
        assert_eq!(guard.last_rss_bytes(), 100);
    }

    #[test]
    fn stopping_wakes_the_guard_and_joins_the_sampler() {
        let mut config = RssGuardConfig::new(ProcessRole::JobManager, 100);
        config.poll_interval = Duration::from_secs(10);
        let (sampled, rx) = mpsc::channel();
        let guard = spawn_rss_guard_with_hooks(
            config,
            move || {
                sampled.send(()).unwrap();
                Some(10)
            },
            |_, _| panic!("unexpected hard limit"),
        );
        rx.recv_timeout(Duration::from_secs(3)).unwrap();
        guard.stop();
        guard.stop();
        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected));
        assert_eq!(guard.last_rss_bytes(), 10);
    }
}
