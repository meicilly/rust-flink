use super::*;

#[path = "../../../tests/support/jar.rs"]
mod fixture;

#[tokio::test]
async fn standard_jar_preserves_native_parameters_and_operator_widths() -> Result<()> {
    let dir = TempDir::create()?;
    let path = fixture::compile(&dir.0, fixture::NATIVE, true)?;
    let package = JobGraphPackage::from_jar(
        &path,
        None,
        &["a b".into(), "--out".into(), "".into(), "--".into()],
        [(PARALLELISM.into(), "3".into())].into(),
    )
    .await?;
    let graph = package.job_graph();
    assert_eq!(
        package.configuration()["$internal.application.main"],
        "example.Job"
    );
    assert_eq!(graph["schema_version"], 1);
    assert_eq!(graph["job_name"], "native a b|--out||--");
    assert_eq!(graph["parallelism"], 3);
    let vertices = graph["vertices"].as_array().unwrap();
    assert_eq!(vertices.len(), 2);
    for vertex in vertices {
        assert_eq!(vertex["metadata"]["m16.execution_mode"], "rust_native");
        assert!(vertex["metadata"].get("m16.serialized_udf_b64").is_none());
        assert_eq!(vertex["operator_ids"][0], vertex["id"]);
    }
    assert_eq!(vertices[0]["parallelism"], 1);
    assert_eq!(vertices[1]["parallelism"], 3);
    assert_eq!(vertices[0]["metadata"]["m16.elements"], r#"["one","二"]"#);
    assert_eq!(vertices[1]["metadata"]["m16.sink_identifier"], "native");
    assert_eq!(vertices[1]["metadata"]["m16.stderr"], "false");
    assert_eq!(graph["edges"][0]["distribution_pattern"], "ALL_TO_ALL");
    assert_eq!(graph["edges"][0]["source"], vertices[0]["id"]);
    assert_eq!(graph["edges"][0]["target"], vertices[1]["id"]);
    Ok(())
}

#[tokio::test]
async fn custom_jar_preserves_keying_and_serialized_functions() -> Result<()> {
    let dir = TempDir::create()?;
    let path = fixture::compile(&dir.0, fixture::CUSTOM, false)?;
    let package = JobGraphPackage::from_jar(
        &path,
        Some("example.Job"),
        &["8".into()],
        [(PARALLELISM.into(), "2".into())].into(),
    )
    .await?;
    let graph = package.job_graph();
    let vertices = graph["vertices"].as_array().unwrap();
    assert_eq!(vertices.len(), 4);
    // Compare the entire metadata maps, including the serialized closures,
    // against the bridge's own JSON without hard-coding Java serialization.
    let reference = extractor()?
        .arg("--jar")
        .arg(&path)
        .args(["--class", "example.Job", "--parallelism", "2", "--arg", "8"])
        .output()?;
    assert!(
        reference.status.success(),
        "{}",
        String::from_utf8_lossy(&reference.stderr)
    );
    let raw: Value = serde_json::from_slice(&reference.stdout).unwrap();
    for (index, vertex) in vertices.iter().enumerate() {
        for key in ["id", "name", "parallelism", "max_parallelism", "metadata"] {
            assert_eq!(vertex[key], raw["vertices"][index][key], "{index}: {key}");
        }
    }
    assert_eq!(vertices[1]["name"], "add offset");
    assert_eq!(vertices[1]["max_parallelism"], 64);
    assert_eq!(vertices[2]["name"], "keep large");
    for (index, kind, class, keyed) in [(1, "map", "Add", "true"), (2, "filter", "Keep", "false")] {
        let meta = &vertices[index]["metadata"];
        assert_eq!(meta["m16.execution_mode"], "jvm_worker");
        assert_eq!(meta["m16.operator_kind"], kind);
        assert_eq!(meta["m16.operator_class"], format!("example.Job${class}"));
        assert_eq!(meta["m16.jar_path"], path.canonicalize()?.to_str().unwrap());
        assert_eq!(meta["m16.keyed"], keyed);
        assert!(meta["m16.serialized_udf_b64"]
            .as_str()
            .unwrap()
            .starts_with("rO0AB"));
    }
    let edges = graph["edges"].as_array().unwrap();
    assert_eq!(edges.len(), 3);
    for (edge, pair) in edges.iter().zip(vertices.windows(2)) {
        assert_eq!(edge["source"], pair[0]["id"]);
        assert_eq!(edge["target"], pair[1]["id"]);
    }
    assert_eq!(edges[0]["distribution_pattern"], "ALL_TO_ALL");
    assert_eq!(edges[1]["distribution_pattern"], "POINTWISE");
    assert_eq!(edges[1]["is_forward"], true);
    Ok(())
}

#[test]
fn hung_jvm_times_out() -> Result<()> {
    let dir = TempDir::create()?;
    let path = fixture::compile(&dir.0, fixture::NATIVE, true)?;
    let mut command = extractor()?;
    command.arg("--jar").arg(path).args(["--arg", "wait"]);
    let start = Instant::now();
    let error = extract(command, Duration::from_millis(250)).err().unwrap();
    assert!(error.message.contains("timed out"), "{error}");
    assert!(start.elapsed() < Duration::from_secs(10));
    Ok(())
}

#[test]
fn tagged_broadcast_edge_and_serializer_options_survive_cli_preflight() -> Result<()> {
    let source = OperatorID::new();
    let target = OperatorID::new();
    let metadata = json!({
        "m16.execution_mode":"jvm_worker", "m16.operator_kind":"broadcast_process",
        "m16.operator_class":"example.Rules", "m16.broadcast_descriptors":"[\"rules\"]",
        "m16.broadcast_input_serializer_b64":"AA==", "m16.broadcast_input_encoding":"flink"
    });
    let raw = json!({
        "job_name":"rules", "main_class":"example.Job", "parallelism":1,
        "vertices":[
            {"id":source,"name":"source","parallelism":1,"max_parallelism":128,
                "metadata":{"m16.output_tags":"[\"规则\"]"}},
            {"id":target,"name":"apply","parallelism":1,"max_parallelism":128,
                "metadata":metadata}
        ],
        "edges":[{"source_id":source,"target_id":target,"partitioner":"BROADCAST","output_tag":"规则"}]
    });
    let extracted: ExtractedGraph = serde_json::from_value(raw).unwrap();
    let package = extracted.into_package(BTreeMap::new())?;
    let graph = package.job_graph();
    assert_eq!(graph["vertices"][1]["metadata"], metadata);
    assert_eq!(graph["edges"][0]["is_broadcast"], true);
    assert_eq!(graph["edges"][0]["output_tag"], "规则");
    Ok(())
}
