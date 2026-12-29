//! The process and backend parsers do not publish a factory registry. Keep
//! their consumer defaults here and cross-check the keys against the checkout.
//! Rust API parameters are listed separately from TOML keys.

use super::{ConfigOptionMeta, ConfigOptionSection, ConfigOptionType};
use flink_core::{
    Buffer, IntSerializer, KeyGroupRangeAssignment, MemorySegment, StateDescriptor,
    ValueStateDescriptor,
};
use std::sync::Arc;

type Setting = (
    &'static str,
    ConfigOptionType,
    Option<&'static str>,
    &'static str,
);

fn settings(prefix: &str, entries: &[Setting]) -> Vec<ConfigOptionMeta> {
    entries
        .iter()
        .map(|&(key, ty, default, description)| {
            ConfigOptionMeta::new(format!("{prefix}{key}"), ty, default, description)
        })
        .collect()
}

pub(super) fn sections() -> Vec<ConfigOptionSection> {
    use ConfigOptionType::*;
    let core = settings(
        "",
        &[
            (
                "log.level",
                String,
                Some("info"),
                "Tracing filter used when RUST_LOG is absent.",
            ),
            (
                "cluster.serve",
                Bool,
                Some("false"),
                "Keep the RPC service running after bootstrap.",
            ),
            (
                "jobmanager.rpc.address",
                String,
                Some("127.0.0.1"),
                "JobManager RPC host used by both roles.",
            ),
            (
                "jobmanager.rpc.port",
                U16,
                Some("6123"),
                "JobManager RPC port.",
            ),
            (
                "taskmanager.rpc.address",
                String,
                Some("127.0.0.1"),
                "TaskManager RPC bind address.",
            ),
            (
                "taskmanager.rpc.port",
                U16,
                Some("0"),
                "TaskManager RPC port. Zero requests an ephemeral port.",
            ),
            (
                "taskmanager.resource-id",
                String,
                None,
                "Executor identifier. Generated when omitted.",
            ),
            (
                "taskmanager.numberOfTaskSlots",
                U32,
                Some("2"),
                "Positive number of slots registered by a TaskManager.",
            ),
            (
                "heartbeat.interval",
                U64,
                Some("250"),
                "Milliseconds between TaskManager heartbeats.",
            ),
            (
                "heartbeat.timeout",
                U64,
                Some("3000"),
                "Milliseconds before the JobManager removes an unresponsive executor.",
            ),
            (
                "rest.addr",
                String,
                None,
                "Combined REST host and port. Overrides the separate settings.",
            ),
            (
                "rest.address",
                String,
                Some("127.0.0.1"),
                "REST API and Web UI bind address.",
            ),
            ("rest.port", U16, Some("8081"), "REST API and Web UI port."),
            (
                "execution.step-delay-ms",
                U64,
                Some("0"),
                "Delay between source steps in milliseconds when a submitted job omits step_delay_ms. Zero disables the delay.",
            ),
            (
                "checkpoint.dir",
                String,
                None,
                "Directory for completed checkpoints. Omit for in-memory storage.",
            ),
        ],
    );

    let buffer = Buffer::new(MemorySegment::default(), Arc::new(drop));
    let descriptor = ValueStateDescriptor::new("example", Arc::new(IntSerializer));
    let mut sections = vec![
        ConfigOptionSection::new("core", "Process TOML keys read through rh_common_config::Configuration. Defaults apply to direct startup.", core),
        ConfigOptionSection::new("memory", "Rust API defaults in flink_core. These are not process TOML keys.", vec![
            ConfigOptionMeta::new("MemorySegment::size", Usize, Some(&buffer.readable_bytes().to_string()), "Bytes in a default segment. Pass the desired size to MemorySegment::allocate."),
            ConfigOptionMeta::new("Buffer.compressed", Bool, Some(&buffer.compressed.to_string()), "Whether the buffer contains compressed bytes."),
            ConfigOptionMeta::new("Buffer.data_type", String, Some(&format!("{:?}", buffer.data_type)), "Initial buffer payload type."),
        ]),
        ConfigOptionSection::new("state", "Rust state descriptors and key groups in flink_core. These are not process TOML keys.", vec![
            ConfigOptionMeta::new("ValueStateDescriptor.ttl", Duration, descriptor.ttl().map(|d| d.as_millis().to_string()).as_deref(), "Time to live in milliseconds. Omit to disable expiration."),
            ConfigOptionMeta::new("KeyGroupRangeAssignment::DEFAULT_LOWER_BOUND_MAX_PARALLELISM", I32, Some(&KeyGroupRangeAssignment::DEFAULT_LOWER_BOUND_MAX_PARALLELISM.to_string()), "Lower bound for computed default maximum parallelism."),
            ConfigOptionMeta::new("KeyGroupRangeAssignment::UPPER_BOUND_MAX_PARALLELISM", I32, Some(&KeyGroupRangeAssignment::UPPER_BOUND_MAX_PARALLELISM.to_string()), "Largest supported maximum parallelism."),
        ]),
        ConfigOptionSection::new("state.backend", "Explicit RocksDB and ForSt configuration parsers.", vec![
            ConfigOptionMeta::new("execution.checkpointing.incremental", Bool, Some("false"), "Enable incremental checkpoints.").aliases(&["state.backend.incremental"]),
        ]),
    ];

    let mut spillable = settings(
        "state.backend.spillable.",
        &[
            (
                "spill-trigger-ratio",
                Float,
                Some("0.85"),
                "Start eviction above this fraction of the budget.",
            ),
            (
                "target-memory-ratio",
                Float,
                Some("0.65"),
                "Target memory fraction after eviction.",
            ),
            (
                "spill-dir",
                String,
                None,
                "Parent directory for spill files. Uses the system temporary directory by default.",
            ),
            (
                "compact-tombstone-ratio",
                Float,
                Some("0.5"),
                "Fraction of obsolete bytes triggering compaction.",
            ),
            (
                "async-spill-enabled",
                Bool,
                Some("false"),
                "Allow background spilling.",
            ),
            (
                "verify-checksums",
                Bool,
                Some("true"),
                "Verify checksums when reading spilled records.",
            ),
        ],
    );
    spillable.push(
        ConfigOptionMeta::new(
            "state.backend.spillable.memory-budget-bytes",
            MemorySize,
            Some("64 MiB"),
            "Resident serialized entry budget per keyed backend.",
        )
        .aliases(&["state.backend.spillable.memory-budget"]),
    );
    spillable.push(
        ConfigOptionMeta::new(
            "state.backend.spillable.max-segment-size-bytes",
            MemorySize,
            Some("16 MiB"),
            "Roll over to another spill file at this size.",
        )
        .aliases(&[
            "state.backend.spillable.max-segment-size",
            "state.backend.spillable.chunk-size",
        ]),
    );
    sections.push(ConfigOptionSection::new(
        "state.backend.spillable",
        "Options read explicitly by SpillableOptions::from_configuration.",
        spillable,
    ));

    for backend in ["rocksdb", "forst"] {
        let name = format!("state.backend.{backend}");
        let prefix = format!("{name}.");
        let mut options = settings(
            &prefix,
            &[
                (
                    "writebuffer.size",
                    MemorySize,
                    Some("64 MiB"),
                    "Size of each write buffer.",
                ),
                (
                    "writebuffer.count",
                    Usize,
                    Some("2"),
                    "Maximum number of write buffers.",
                ),
                (
                    "writebuffer.number-to-merge",
                    Usize,
                    Some("1"),
                    "Minimum buffers to merge.",
                ),
                (
                    "block.cache-size",
                    MemorySize,
                    Some("8 MiB"),
                    "Block cache capacity.",
                ),
                (
                    "block.blocksize",
                    MemorySize,
                    Some("4 KiB"),
                    "Data block size.",
                ),
                (
                    "block.metadata-blocksize",
                    MemorySize,
                    Some("4 KiB"),
                    "Metadata block size.",
                ),
                (
                    "use-bloom-filter",
                    Bool,
                    Some("false"),
                    "Enable Bloom filters.",
                ),
                (
                    "bloom-filter.bits-per-key",
                    Float,
                    Some("10.0"),
                    "Bloom filter bits per key.",
                ),
                (
                    "compaction.style",
                    String,
                    Some("LEVEL"),
                    "Compaction style. Accepts LEVEL, UNIVERSAL or FIFO.",
                ),
                (
                    "thread.num",
                    Usize,
                    Some("2"),
                    "Maximum background threads.",
                ),
                (
                    "files.open",
                    I32,
                    Some("-1"),
                    "Open file limit. A value of -1 means unlimited.",
                ),
                (
                    "compaction.level.target-file-size-base",
                    MemorySize,
                    Some("64 MiB"),
                    "Base output file size.",
                ),
                (
                    "compaction.level.max-size-level-base",
                    MemorySize,
                    Some("256 MiB"),
                    "Base level capacity.",
                ),
            ],
        );
        let extra: &[Setting] = if backend == "rocksdb" {
            &[
                (
                    "write.sync-wal",
                    Bool,
                    Some("false"),
                    "Persist each write to the local manifest. By default, flush in batches and at checkpoints and savepoints.",
                ),
                (
                    "bloom-filter.block-based-mode",
                    Bool,
                    Some("false"),
                    "Build a filter per block.",
                ),
                (
                    "compaction.level.use-dynamic-size",
                    Bool,
                    Some("false"),
                    "Compute level sizes dynamically.",
                ),
                (
                    "block.cache-index-and-filter-blocks",
                    Bool,
                    Some("true"),
                    "Cache index and filter blocks.",
                ),
                (
                    "compaction.level0-file-num-compaction-trigger",
                    Usize,
                    Some("4"),
                    "File count triggering level-zero compaction.",
                ),
                (
                    "use-hard-links-for-incremental-sst",
                    Bool,
                    Some("true"),
                    "Try hard links when staging incremental SSTs.",
                ),
            ]
        } else {
            &[
                (
                    "cache.size-based-limit",
                    MemorySize,
                    Some("0"),
                    "Disk cache size limit. Zero disables the limit.",
                ),
                (
                    "cache.reserve-size",
                    MemorySize,
                    Some("256 MiB"),
                    "Reserved capacity for the disk cache.",
                ),
                (
                    "write-batch-size",
                    MemorySize,
                    Some("2 MiB"),
                    "Write batch size threshold.",
                ),
                (
                    "executor.read-io-parallelism",
                    Usize,
                    Some("3"),
                    "Read I/O parallelism.",
                ),
                (
                    "executor.write-io-parallelism",
                    Usize,
                    Some("1"),
                    "Write I/O parallelism.",
                ),
                (
                    "executor.inline-coordinator",
                    Bool,
                    Some("false"),
                    "Run coordination inline.",
                ),
            ]
        };
        options.extend(settings(&prefix, extra));
        sections.push(ConfigOptionSection::new(&name, "Defaults for the explicit backend parser. The local engine validates some settings only for compatibility.", options));
    }
    sections
}
