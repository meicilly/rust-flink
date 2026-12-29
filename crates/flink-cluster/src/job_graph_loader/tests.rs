use super::*;
use serde_json::{json, Value};

fn graph() -> Value {
    let source = JobVertexID::new();
    json!({
        "schema_version":1,"job_name":"分区统计","job_id":JobID::new(),"parallelism":2,
        "vertices":[
            {"id":"sink","name":"total","max_parallelism":16,"slot_sharing_group":"totals"},
            {"id":source,"name":"source","parallelism":2,"operator_ids":[OperatorID::new()]}
        ],
        "edges":[{"source":source, "target":"sink", "distribution_pattern":"POINTWISE",
            "is_forward":true,"type_number":3,"result_type":"PIPELINED_BOUNDED",
            "data_set_id":IntermediateDataSetID::new()}],
        "checkpoint":{"interval_ms":1500,"timeout_ms":10000},
        "restore_savepoint_path":"file:///tmp/saved"
    })
}

fn streaming_graph() -> Value {
    json!({
        "schema_version":1, "job_name":"stream", "parallelism":2,
        "vertices":[{"id":"src","name":"input"}, {"id":"keys","name":"aggregate"}],
        "edges":[{"source":"src","target":"keys"}],
        "streaming_pipeline":{
            "workload":"keyed_state", "record_count":20_000, "num_keys":2048,
            "value_size_bytes":1024, "checkpoint_interval_records":5000,
            "shuffle_buffer_bytes":4096, "sink_path":"/tmp/stream.out"
        }
    })
}

#[test]
fn streaming_submission_and_recovery_preserve_workload_and_physical_slots() -> Result<()> {
    for workload in ["word_count", "keyed_state", "keyed_window"] {
        let mut doc = streaming_graph();
        doc["streaming_pipeline"]["workload"] = json!(workload);
        let file = JobGraphLoader::from_json(&doc.to_string())?;
        let plan = crate::JobGraphExecution::new(file, 100_000, 0)?;
        assert_eq!(plan.required_slots(), 2);
        assert_eq!(plan.spec.target_count, 0);
        assert_eq!(plan.checkpoint_vertices()[0].0, plan.graph.vertices[1].id);
        let persisted = plan.serialized()?;
        assert!(persisted.target_count.is_none());
        let restored = JobGraphLoader::from_json(&json!(persisted).to_string())?;
        let recovered = crate::JobGraphExecution::new(restored, 42, 123)?;
        assert_eq!(plan.spec, recovered.spec);
        assert_eq!(plan.streaming_pipeline, recovered.streaming_pipeline);
        doc["vertices"].as_array_mut().unwrap().pop();
        doc["edges"] = json!([]);
        JobGraphLoader::from_json(&doc.to_string())?;
    }
    assert!(json!(JobGraphLoader::from_json(&graph().to_string())?)
        .get("streaming_pipeline")
        .is_none());
    Ok(())
}

#[test]
fn streaming_submission_rejects_conflicting_operators_and_invalid_shapes() {
    for (field, invalid) in [
        ("workload", json!("unknown")),
        ("num_keys", json!(0)),
        ("checkpoint_interval_records", json!(0)),
        ("shuffle_buffer_bytes", json!(0)),
    ] {
        let mut doc = streaming_graph();
        doc["streaming_pipeline"][field] = invalid;
        assert!(
            JobGraphLoader::from_json(&doc.to_string()).is_err(),
            "{field}"
        );
    }
    let mut conflicts = Vec::new();
    let mut doc = streaming_graph();
    doc["target_count"] = json!(10);
    conflicts.push(doc);
    let mut doc = streaming_graph();
    doc["edges"][0]["distribution_pattern"] = json!("POINTWISE");
    conflicts.push(doc);
    for (field, invalid) in [
        ("parallelism", json!(1)),
        ("slot_sharing_group", json!("isolated")),
        ("operator", json!("max")),
        ("values", json!([1, 2, 3])),
        ("metadata", json!({"m16.elements":"[1,2]"})),
    ] {
        let mut doc = streaming_graph();
        doc["vertices"][0][field] = invalid;
        conflicts.push(doc);
    }
    for doc in conflicts {
        assert_eq!(
            JobGraphLoader::from_json(&doc.to_string())
                .unwrap_err()
                .code(),
            ErrorCode::Config,
            "{doc}"
        );
    }
}

#[test]
fn bytes_json_file_and_native_graph_round_trip() -> Result<()> {
    let json = graph().to_string();
    let file = JobGraphLoader::from_json(&json)?;
    assert_eq!(file, JobGraphLoader::from_bytes(json.as_bytes())?);
    let path = std::env::temp_dir().join(format!("job-{}.json", JobID::new()));
    JobGraphLoader::write_to_file(&path, &file)?;
    let loaded = JobGraphLoader::from_file(&path)?;
    fs::remove_file(&path)?;
    assert_eq!(loaded, file);
    assert_eq!(
        JobGraphLoader::from_file(&path).unwrap_err().code(),
        ErrorCode::Io
    );
    let job = loaded.to_job_graph()?;
    assert_eq!(Some(job.job_id), loaded.job_id);
    assert_eq!(job.topologically_sorted_vertices()?[0].name, "source");
    let sink = &job.vertices[0];
    let source = &job.vertices[1];
    assert_eq!(source.operator_ids, loaded.vertices[1].operator_ids);
    assert_eq!(source.id.to_string(), loaded.vertices[1].id);
    assert_eq!(sink.max_parallelism, Some(16));
    assert_eq!(sink.inputs[0].source, source.results[0].id);
    assert_eq!(sink.inputs[0].target, sink.id);
    assert!(sink.inputs[0].is_forward);
    assert_eq!(
        source.results[0].result_type,
        ResultPartitionType::PipelinedBounded
    );
    let native = SerializedJobGraph::from_job_graph(&job)?;
    assert_eq!(
        SerializedJobGraph::from_job_graph(&native.to_job_graph()?)?,
        native
    );
    assert_eq!(
        crate::JobGraphExecution::new(file, 1, 0)?.required_slots(),
        4
    );
    Ok(())
}

#[test]
fn vertex_metadata_survives_v1_and_runtime_round_trips() -> Result<()> {
    let mut doc = graph();
    let metadata = json!({
        "m16.execution_mode": "rust_native",
        "m16.elements": "[1,2,3]",
        "m16.keyed": "false",
    });
    doc["vertices"][1]["metadata"] = metadata.clone();
    doc["edges"][0]["output_tag"] = json!("提示");
    let file = JobGraphLoader::from_json(&doc.to_string())?;
    let job = file.to_job_graph()?;
    assert!(job.vertices[0].metadata.is_empty());
    assert_eq!(json!(job.vertices[1].metadata), metadata);
    let restored = json!(SerializedJobGraph::from_job_graph(&job)?);
    assert!(restored["vertices"][0].get("metadata").is_none());
    assert_eq!(restored["vertices"][1]["metadata"], metadata);
    assert_eq!(restored["edges"][0]["output_tag"], "提示");
    Ok(())
}

#[test]
fn monitor_graph_preserves_restore_settings_and_opaque_source_records() -> Result<()> {
    use crate::JobGraphExecution;
    use flink_runtime_web::JobSubmissionOptions;

    let mut job = JobGraphLoader::from_json(&graph().to_string())?.to_job_graph()?;
    let source = &mut job.vertices[1];
    source.operator_ids.clear();
    source.metadata.insert(
        "m16.elements".into(),
        r#"[42,"二",true,null,{"x":1}]"#.into(),
    );
    let mut options = JobSubmissionOptions {
        from_savepoint: Some("file:///tmp/restore".into()),
        allow_non_restored_state: Some(true),
        ..Default::default()
    };
    let plan = JobGraphExecution::from_job_graph(job.clone(), &options, 100_000, 10)?;
    assert_eq!(
        plan.restore_savepoint_path.as_deref(),
        Some(Path::new("file:///tmp/restore"))
    );
    assert!(plan.allow_non_restored_state);
    assert_eq!(plan.source_operator(), None);
    assert_eq!(plan.spec.target_count, 3);
    let records = plan.stages[0].records.as_ref().unwrap();
    for (index, text) in ["42", "二", "true", "null", r#"{"x":1}"#]
        .iter()
        .enumerate()
    {
        assert_eq!(records.payload(index).unwrap(), text.as_bytes());
    }
    options.from_savepoint = Some("s3://bucket/savepoint".into());
    assert!(JobGraphExecution::from_job_graph(job, &options, 1, 0).is_err());
    Ok(())
}

#[test]
fn operator_config_alias_validates_only_opted_in_vertices() -> Result<()> {
    let mut doc = graph();
    let metadata = json!({
        "m16.execution_mode":"jvm_worker", "m16.jar_path":"/tmp/user.jar",
        "m16.operator_kind":"map", "m16.operator_class":"Example",
        "m16.serialized_udf_b64":"AA==", "m16.keyed":"true", "custom":"preserved"
    });
    doc["vertices"][0]["operator_config"] = metadata.clone();
    let file = JobGraphLoader::from_json(&doc.to_string())?;
    assert_eq!(json!(file)["vertices"][0]["metadata"], metadata);
    let plan = crate::JobGraphExecution::new(file, 2, 1)?;
    assert!(plan.has_jvm_worker_vertices());
    assert_eq!(json!(plan.job_graph().vertices[0].metadata), metadata);

    for invalid in [
        json!({"m16.execution_mode":"jvm_worker"}),
        json!({"m16.execution_mode":"jvm_worker","m16.operator_class":"A","m16.keyed":"1"}),
        json!({"m16.execution_mode":"unknown"}),
    ] {
        doc["vertices"][0]["operator_config"] = invalid;
        assert_eq!(
            JobGraphLoader::from_json(&doc.to_string())
                .unwrap_err()
                .code(),
            ErrorCode::Config
        );
    }
    for native in [
        json!({"m16.keyed":"invalid"}),
        json!({"m16.execution_mode":"rust_native","m16.keyed":"invalid"}),
    ] {
        doc["vertices"][0]["operator_config"] = native;
        let file = JobGraphLoader::from_json(&doc.to_string())?;
        assert!(!crate::JobGraphExecution::new(file, 2, 1)?.has_jvm_worker_vertices());
    }
    Ok(())
}

#[test]
fn malformed_and_invalid_graphs_fail_before_submission() {
    for bytes in [&b"{"[..], b"null", b"[]", b"{}", b"\xff"] {
        assert_eq!(
            JobGraphLoader::from_bytes(bytes).unwrap_err().code(),
            ErrorCode::Serialization
        );
    }
    for (field, invalid, expected) in [
        ("/schema_version", json!(2), "schema_version"),
        ("/job_name", json!(" "), "job_name"),
        ("/vertices", json!([]), "empty"),
        ("/vertices/1/id", json!("sink"), "duplicate"),
        ("/vertices/1/parallelism", json!(0), "parallelism"),
        ("/vertices/0/max_parallelism", json!(1), "max_parallelism"),
        (
            "/vertices/0/slot_sharing_group",
            json!(""),
            "slot_sharing_group",
        ),
        ("/parallelism", json!(32769), "parallelism"),
        ("/edges/0/target", json!("absent"), "unknown vertex"),
        ("/edges/0/source", json!("absent"), "unknown vertex"),
        ("/edges", json!([]), "isolated"),
        ("/checkpoint/interval_ms", json!(0), "interval_ms"),
        (
            "/restore_savepoint_path",
            json!(""),
            "restore_savepoint_path",
        ),
    ] {
        let mut value = graph();
        *value.pointer_mut(field).unwrap() = invalid;
        let error = JobGraphLoader::from_json(&value.to_string()).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Config, "{error}");
        assert!(error.message.contains(expected), "{field}: {error}");
    }
    let mut value = graph();
    value["vertices"][0]["parallelism"] = json!(1);
    assert!(JobGraphLoader::from_json(&value.to_string())
        .unwrap_err()
        .message
        .contains("forward"));
    let mut value = graph();
    let target = value["vertices"][1]["id"].clone();
    value["edges"]
        .as_array_mut()
        .unwrap()
        .push(json!({"source":"sink","target":target}));
    assert!(JobGraphLoader::from_json(&value.to_string())
        .unwrap_err()
        .message
        .contains("cycle"));
}

#[test]
fn data_set_can_fan_out_but_cannot_have_two_producers() -> Result<()> {
    let mut value = graph();
    let mut edge = value["edges"][0].clone();
    edge["target"] = json!("second");
    value["vertices"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"second", "name":"second"}));
    value["edges"].as_array_mut().unwrap().push(edge);
    let job = JobGraphLoader::from_json(&value.to_string())?.to_job_graph()?;
    assert_eq!(job.vertices[1].results.len(), 1);
    assert_eq!(
        job.vertices[0].inputs[0].source,
        job.vertices[2].inputs[0].source
    );
    value["edges"][1]["source"] = json!("sink");
    let error = JobGraphLoader::from_json(&value.to_string()).unwrap_err();
    assert!(error.message.contains("conflicting producers"));
    Ok(())
}
