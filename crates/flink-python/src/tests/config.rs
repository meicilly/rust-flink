use super::descriptor;
use crate::{
    PythonConfigOptions as Options, PythonExecutionMode, PythonFunctionKind, PythonUdfDescriptor,
};
use flink_table_common::LogicalType;
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result};
use std::collections::BTreeMap;

#[test]
fn defaults_and_effective_arrow_limit() -> Result<()> {
    let options = Options::from_configuration(&Configuration::new())?;
    assert_eq!(options, Options::default());
    assert_eq!(options, Options::from_map(&BTreeMap::new())?);
    assert_eq!(options.bundle_size, 100_000);
    assert_eq!(options.bundle_time_ms, 1_000);
    assert_eq!(options.effective_arrow_batch_size(), 10_000);
    assert_eq!(options.executable, "python3");
    assert_eq!(options.client_executable, "python3");
    assert_eq!(options.execution_mode, PythonExecutionMode::Process);
    assert!(options.files.is_empty() && options.archives.is_empty());
    assert!(options.env.is_empty() && options.requirements.is_none());
    Ok(())
}

#[test]
fn dotted_configuration_and_map_agree() -> Result<()> {
    let entries = [
        ("python.fn-execution.bundle.size", "2"),
        ("python.fn-execution.bundle.time", "17"),
        ("python.fn-execution.arrow.batch.size", "4"),
        ("python.executable", "venv/bin/python"),
        ("python.client.executable", "/usr/bin/python3"),
        ("python.execution-mode", "THREAD"),
        ("python.files", "a.py, pkg.zip"),
        ("python.archives", "env.tar.gz#venv, data.zip"),
        ("python.requirements", "requirements.txt#wheels"),
        ("python.env", r#"{"A":"a,b","B":"x=y"}"#),
        ("python.fn-execution.buffer.memory.size", "2 KiB"),
        (Options::MAX_FRAME_BYTES, "512"),
        (Options::WORKER_TIMEOUT_MS, "71"),
        ("unrelated.setting", "ignored"),
    ];
    let mut configuration = Configuration::new();
    let mut map = BTreeMap::new();
    for (key, value) in entries {
        configuration.set(key, value);
        map.insert(key.to_string(), value.to_string());
    }
    let options = Options::from_map(&map)?;
    assert_eq!(options, Options::from_configuration(&configuration)?);
    assert_eq!(options.bundle_size, 2);
    assert_eq!(options.bundle_time_ms, 17);
    assert_eq!(options.arrow_batch_size, 4);
    assert_eq!(options.effective_arrow_batch_size(), 2);
    assert_eq!(options.executable, "venv/bin/python");
    assert_eq!(options.client_executable, "/usr/bin/python3");
    assert_eq!(options.execution_mode, PythonExecutionMode::Thread);
    assert_eq!(options.files, ["a.py", "pkg.zip"]);
    assert_eq!(options.archives, ["env.tar.gz#venv", "data.zip"]);
    assert_eq!(
        options.requirements.as_deref(),
        Some("requirements.txt#wheels")
    );
    assert_eq!(options.env["A"], "a,b");
    assert_eq!(options.env["B"], "x=y");
    assert_eq!(options.buffer_memory_size, 2048);
    assert_eq!(options.max_frame_bytes, 512);
    assert_eq!(options.worker_timeout_ms, 71);
    Ok(())
}

#[test]
fn bridge_limit_fields_are_validated_and_dotted_keys_take_precedence() -> Result<()> {
    let mut config = Configuration::new();
    config.set("max_frame_bytes", 4096);
    config.set("worker_timeout_ms", 50);
    let options = Options::from_configuration(&config)?;
    assert_eq!(options.max_frame_bytes, 4096);
    assert_eq!(options.worker_timeout_ms, 50);
    config.set("worker_timeout_ms", 0);
    assert!(Options::from_configuration(&config).is_err());
    config.set(Options::WORKER_TIMEOUT_MS, 100);
    assert_eq!(Options::from_configuration(&config)?.worker_timeout_ms, 100);
    Ok(())
}

#[test]
fn nested_toml_and_environment_assignments() -> Result<()> {
    let configuration = Configuration::from_toml(
        "[python]\nexecution-mode='process'\nenv='API=a=b, EMPTY='\n[python.fn-execution.bundle]\nsize=5\ntime=20",
    )?;
    let options = Options::from_configuration(&configuration)?;
    assert_eq!(options.execution_mode, PythonExecutionMode::Process);
    assert_eq!(options.bundle_size, 5);
    assert_eq!(options.bundle_time_ms, 20);
    assert_eq!(options.env["API"], "a=b");
    assert_eq!(options.env["EMPTY"], "");
    Ok(())
}

#[test]
fn malformed_config_is_never_treated_as_missing() {
    for (key, value) in [
        (Options::BUNDLE_SIZE, "0"),
        (Options::BUNDLE_SIZE, "-1"),
        (Options::BUNDLE_TIME, "0"),
        (Options::BUNDLE_TIME, "10seconds"),
        (Options::ARROW_BATCH_SIZE, "0"),
        (Options::EXECUTABLE, "  "),
        (Options::CLIENT_EXECUTABLE, ""),
        (Options::EXECUTION_MODE, "embedded"),
        (Options::FILES, "a.py,,b.py"),
        (Options::ARCHIVES, "a.zip#"),
        (Options::REQUIREMENTS, "#cache"),
        (Options::ENV, "missing"),
        (Options::ENV, "A=1,A=2"),
        (Options::ENV, "=value"),
        (Options::ENV, r#"{"A":5}"#),
        (Options::BUFFER_MEMORY_SIZE, "0 mb"),
        (Options::BUFFER_MEMORY_SIZE, "18446744073709551615 gb"),
        (Options::BUFFER_MEMORY_SIZE, "12 bits"),
        (Options::MAX_FRAME_BYTES, "10"),
        (Options::WORKER_TIMEOUT_MS, "0"),
    ] {
        let err =
            Options::from_map(&BTreeMap::from([(key.to_owned(), value.to_owned())])).unwrap_err();
        assert_eq!(err.code, ErrorCode::Config, "{key}={value}");
    }
}

#[test]
fn descriptor_bytes_are_stable_for_every_function_kind() -> Result<()> {
    for kind in [
        PythonFunctionKind::ScalarFunction,
        PythonFunctionKind::TableFunction,
        PythonFunctionKind::AggregateFunction,
        PythonFunctionKind::TableAggregateFunction,
        PythonFunctionKind::ProcessFunction,
    ] {
        let mut udf = descriptor("transform");
        udf.kind = kind;
        udf.takes_row_as_input = true;
        udf.deterministic = false;
        udf.input_types = vec![LogicalType::Int, LogicalType::Timestamp { precision: 9 }];
        udf.output_type = LogicalType::Decimal {
            precision: 38,
            scale: 3,
        };
        udf.extra_args.insert("z".into(), "last".into());
        udf.extra_args.insert("a".into(), "first".into());
        let mut reordered = udf.clone();
        reordered.extra_args = udf.extra_args.clone().into_iter().rev().collect();
        let bytes = udf.to_bytes()?;
        assert_eq!(bytes, reordered.to_bytes()?);
        assert_eq!(PythonUdfDescriptor::from_bytes(&bytes)?, udf);
    }
    Ok(())
}

#[test]
fn opaque_function_can_replace_an_import() -> Result<()> {
    let mut udf = descriptor("lambda");
    udf.module.clear();
    udf.qualname.clear();
    assert!(udf.validate().is_err());
    udf.serialized_fn = vec![128, 0, 255, 5];
    assert_eq!(PythonUdfDescriptor::from_bytes(&udf.to_bytes()?)?, udf);
    Ok(())
}

#[test]
fn invalid_descriptors_fail_on_both_sides_of_the_wire() {
    let mut cases = vec![
        descriptor(" "),
        descriptor("bad-module"),
        descriptor("bad-name"),
        descriptor("precision"),
        descriptor("scale"),
    ];
    cases[1].module = "a..b".into();
    cases[2].qualname = "9apply".into();
    cases[3].input_types = vec![LogicalType::Timestamp { precision: 10 }];
    cases[4].output_type = LogicalType::Decimal {
        precision: 3,
        scale: 4,
    };
    for udf in cases {
        assert_eq!(udf.to_bytes().unwrap_err().code, ErrorCode::Config);
        let bytes = serde_json::to_vec(&udf).unwrap();
        assert_eq!(
            PythonUdfDescriptor::from_bytes(&bytes).unwrap_err().code,
            ErrorCode::Serialization
        );
    }
    assert!(PythonUdfDescriptor::from_bytes(b"{").is_err());
}
