//! Factory declarations own the key set, required flags and SQL defaults.
//! Some connectors apply additional defaults only when constructing a source
//! or sink. Fill in those values here without overriding declared defaults.

use crate::{ConfigOptionMeta, ConfigOptionType};
use flink_connectors::{DatagenOptions, ElasticsearchConfig, LookupCacheConfig, LookupOptions};

pub(super) fn describe(id: &str, option: &mut ConfigOptionMeta) {
    use ConfigOptionType::*;
    let key = option.key.as_str();
    let (ty, fallback, description) = match (id, key) {
        ("datagen", "number-of-rows") => {
            (U64, None, "Total rows. Required for a bounded table scan.")
        }
        ("datagen", "rows-per-second") => (
            U64,
            Some(DatagenOptions::default().rows_per_second.to_string()),
            "Positive generation rate for the DataStream reader.",
        ),
        ("datagen", "seed") => (
            U64,
            Some(DatagenOptions::default().seed.to_string()),
            "Starting value for generated rows.",
        ),
        ("datagen", "scan.parallelism") => (
            U32,
            Some(DatagenOptions::default().splits.to_string()),
            "Number of source splits.",
        ),
        ("filesystem", "path") => (
            String,
            None,
            "Input file or directory, or output directory.",
        ),
        ("filesystem", "format") => (String, None, "Format used to read or write each message."),
        ("filesystem", "projection") => (
            String,
            None,
            "Comma-separated column names or zero-based indices. Reads all columns when omitted.",
        ),
        ("kafka", "topic") => (String, None, "Topic to read or write."),
        ("kafka", "properties.bootstrap.servers") => {
            (String, None, "Shared broker name or TCP test endpoint.")
        }
        ("kafka", "properties.group.id") => {
            (String, None, "Consumer group for committing offsets.")
        }
        ("kafka", "scan.startup.mode") => (
            String,
            None,
            "Defaults to group-offsets with a group and earliest-offset otherwise.",
        ),
        ("kafka", "sink.delivery-guarantee") => (
            String,
            None,
            "Use exactly-once for transactional writes. Otherwise rows are appended directly.",
        ),
        ("kafka", "format" | "value.format") => (
            String,
            None,
            "Specify exactly one of format and value.format.",
        ),
        ("hbase" | "jdbc", "table-name") => (String, None, "Name of the table in the store."),
        ("hbase", "zookeeper.quorum") => (String, None, "Identifier for the shared HBase store."),
        ("hbase", "zookeeper.znode.parent") => (
            String,
            Some("/hbase".into()),
            "Parent path for the shared store.",
        ),
        ("hbase" | "jdbc", "sink.buffer-flush.max-rows") => (
            Usize,
            Some("1000".into()),
            "Rows per batch. Zero disables row-based splitting.",
        ),
        ("hbase" | "jdbc", key) if key.starts_with("lookup.") => lookup(key),
        ("jdbc", "url") => (String, None, "Identifier of the shared connection pool."),
        ("jdbc", "driver" | "username" | "password") => (
            String,
            None,
            "Accepted for JDBC compatibility. Unused by the in-memory pool.",
        ),
        ("jdbc", "pool.max-size") => (Usize, Some("8".into()), "Maximum active connections."),
        ("jdbc", "sink.max-retries") => (
            Usize,
            Some("3".into()),
            "Additional attempts to acquire a connection.",
        ),
        ("jdbc", "scan.partition.index") => {
            (Usize, Some("0".into()), "Zero-based partition index.")
        }
        ("jdbc", "scan.partition.num") => {
            (Usize, Some("1".into()), "Total partitions in the scan.")
        }
        ("jdbc", "scan.limit") => (
            Usize,
            Some("usize::MAX".into()),
            "Maximum rows read from the selected partition.",
        ),
        ("mongodb", _) => mongodb(key),
        (id, _) if id.starts_with("elasticsearch-") => elasticsearch(key),
        ("json" | "csv" | "avro" | "protobuf", "ignore-parse-errors") => {
            (Bool, None, "Skip malformed messages.")
        }
        ("json", "fail-on-missing-field") => (
            Bool,
            None,
            "Require all fields. Incompatible with ignore-parse-errors.",
        ),
        ("json", "encode.ignore-null-fields") => {
            (Bool, None, "Omit null fields when writing objects.")
        }
        ("json", "timestamp-format.standard") => (
            String,
            None,
            "SQL uses a space and ISO-8601 uses T between date and time.",
        ),
        ("json", "pretty") => (Bool, None, "Indent JSON output."),
        ("csv", "field-delimiter") => (Char, None, "Character separating fields."),
        ("csv", "quote-character") => (Char, None, "Character enclosing quoted fields."),
        ("csv", "escape-character") => (
            Char,
            None,
            "Optional escape inside quotes. Writers otherwise double quotes.",
        ),
        ("csv", "null-literal") => (String, None, "Unquoted representation of a null field."),
        ("csv", "line-delimiter") => (String, None, "Sequence terminating each output record."),
        ("parquet", "row-group-size") => {
            (Usize, None, "Positive number of rows in each row group.")
        }
        ("orc", "stripe-size") => (Usize, None, "Positive number of rows in each stripe."),
        _ => (String, None, ""),
    };
    option.option_type = ty;
    if option.default_value.is_none() {
        option.default_value = fallback;
    }
    if option.description.is_empty() {
        option.description = description.into();
    }
}

type Details = (ConfigOptionType, Option<String>, &'static str);

// MongoConfig defaults for keys advertised by the registration API. Keep
// generation compatible with builds that predate the MongoDB module.
fn mongodb(key: &str) -> Details {
    use ConfigOptionType::*;
    let (ty, default, description) = match key {
        "uri" => {
            return (
                String,
                None,
                "MongoDB test endpoint or a named memory store.",
            )
        }
        "database" => return (String, None, "Database containing the collection."),
        "collection" => return (String, None, "Collection to scan or update."),
        "scan.fetch-size" => (Usize, "1000", "Documents per cursor batch."),
        "scan.partition.strategy" => (
            String,
            "single",
            "Split the scan by sampling, split vectors, shards or pages, or use one split.",
        ),
        "scan.partition.record-size" => (Usize, "64", "Target documents per partition."),
        "scan.partition.samples" => (
            Usize,
            "10",
            "Samples used to determine partition boundaries.",
        ),
        "scan.filter" => (Json, "{}", "JSON document filter."),
        "scan.projection" => {
            return (
                String,
                None,
                "Comma-separated column names. Reads all columns when omitted.",
            )
        }
        "sink.buffer-flush.max-rows" => (
            Usize,
            "1000",
            "Flush after this many rows. Zero disables this trigger.",
        ),
        "sink.buffer-flush.interval" => (
            Duration,
            "0",
            "Flush interval in milliseconds. Zero disables the timer.",
        ),
        "sink.max-retries" => (Usize, "3", "Maximum retries for a failed write."),
        "sink.retry-backoff" => (Duration, "50", "Retry delay in milliseconds."),
        "sink.delivery-guarantee" => (
            String,
            "at-least-once",
            "Delivery guarantee across checkpoints.",
        ),
        "sink.flush-on-checkpoint" => (Bool, "true", "Flush pending writes at checkpoints."),
        _ => return (String, None, ""),
    };
    (ty, Some(default.into()), description)
}

fn lookup(key: &str) -> Details {
    use ConfigOptionType::*;
    let options = LookupOptions::default();
    let cache = LookupCacheConfig::default();
    let (ty, default, description) = match key {
        "lookup.cache.max-rows" => (
            Usize,
            cache.max_rows.to_string(),
            "Key limit when caching is enabled.",
        ),
        "lookup.cache.ttl" => (
            Duration,
            cache.ttl.as_millis().to_string(),
            "Cache lifetime in milliseconds from insertion.",
        ),
        "lookup.cache.caching-missing-key" => (
            Bool,
            cache.cache_missing_keys.to_string(),
            "Cache misses when caching is enabled.",
        ),
        "lookup.async" => (
            Bool,
            options.async_enabled.to_string(),
            "Enable asynchronous lookups.",
        ),
        "lookup.max-concurrent-requests" => (
            Usize,
            options.max_concurrent_requests.to_string(),
            "Maximum concurrent lookups.",
        ),
        "lookup.max-retries" => (
            Usize,
            options.retry.max_retries.to_string(),
            "Retries after the initial lookup.",
        ),
        "lookup.retry.delay" => (
            Duration,
            options.retry.retry_delay.as_millis().to_string(),
            "Delay between retries in milliseconds.",
        ),
        "lookup.timeout" => (
            Duration,
            options.retry.timeout.as_millis().to_string(),
            "Timeout per attempt in milliseconds.",
        ),
        _ => return (String, None, ""),
    };
    (ty, Some(default), description)
}

fn elasticsearch(key: &str) -> Details {
    use ConfigOptionType::*;
    let config = ElasticsearchConfig::default();
    let (ty, default, description) = match key {
        "hosts" => return (String, None, "HTTP hosts or a single named memory store."),
        "index" => return (String, None, "Index to read or update."),
        "username" | "password" => {
            return (
                String,
                None,
                "Supply both username and password for authentication.",
            )
        }
        "key-delimiter" => (
            String,
            config.key_delimiter,
            "Separator between primary key fields.",
        ),
        "failure-handler" => (
            String,
            "fail".into(),
            "Fail or ignore failed items after retries.",
        ),
        "sink.bulk-flush.max-actions" => (
            Usize,
            config.bulk_flush_max_actions.to_string(),
            "Action count triggering a flush.",
        ),
        "sink.bulk-flush.max-size" => (
            MemorySize,
            config.bulk_flush_max_size_bytes.to_string(),
            "Byte threshold for a flush.",
        ),
        "sink.bulk-flush.interval" => (
            Duration,
            config.bulk_flush_interval_ms.to_string(),
            "Periodic flush interval in milliseconds.",
        ),
        "sink.bulk-flush.back-off.max-retries" => (
            Usize,
            config.bulk_flush_backoff_max_retries.to_string(),
            "Maximum bulk retries.",
        ),
        "sink.bulk-flush.back-off.delay" => (
            Duration,
            config.bulk_flush_backoff_delay_ms.to_string(),
            "Retry delay in milliseconds.",
        ),
        "sink.flush-on-checkpoint" => (
            Bool,
            config.flush_on_checkpoint.to_string(),
            "Flush pending actions at checkpoints.",
        ),
        "scan.fetch-size" => (
            Usize,
            config.scan_fetch_size.to_string(),
            "Documents per request.",
        ),
        "scan.shards" => (
            Usize,
            config.scan_shards.to_string(),
            "Number of parallel shard splits.",
        ),
        "scan.scroll" => (
            Bool,
            config.scan_scroll.to_string(),
            "Use scroll requests for pagination.",
        ),
        "scan.query" => (Json, config.query.to_string(), "JSON query object."),
        _ => return (String, None, ""),
    };
    (ty, Some(default), description)
}
