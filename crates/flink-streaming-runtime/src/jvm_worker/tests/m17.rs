use super::*;

#[test]
fn tagged_result_rejects_invalid_counts_indices_and_tag_ids() -> Result<()> {
    let batch =
        JvmFrame::BatchResult(vec![record(None, "a", 1), record(None, "b", 2)]).encode(256)?;
    for (count, indices, id) in [
        (0_i32, vec![], b"a".as_slice()),
        (-1, vec![], b"a"),
        (3, vec![0, 1, 2], b"a"),
        (1, vec![-1], b"a"),
        (1, vec![2], b"a"),
        (2, vec![0, 0], b"a"),
        (2, vec![1, 0], b"a"),
        (1, vec![0], b"\xff"),
    ] {
        let mut body = batch[5..].to_vec();
        body.extend(count.to_be_bytes());
        for index in indices {
            body.extend(i32::to_be_bytes(index));
            body.extend((id.len() as i32).to_be_bytes());
            body.extend(id);
        }
        assert!(JvmFrame::decode(&wire(0x12, &body), 256).is_err());
    }
    Ok(())
}

#[test]
fn init_flattens_all_bridge_options_without_overwriting_task_identity() -> Result<()> {
    let mut metadata = BTreeMap::from([
        (
            META_EXECUTION_MODE.to_owned(),
            EXECUTION_MODE_JVM_WORKER.to_owned(),
        ),
        (META_OPERATOR_CLASS.into(), "Example".into()),
        ("m16.parallelism".into(), "20".into()),
        ("unrelated".into(), "skip".into()),
    ]);
    for name in [
        "broadcast_descriptors",
        "output_tags",
        "input_serializer_b64",
        "broadcast_input_serializer_b64",
        "key_serializer_b64",
        "output_serializer_b64",
        "input_type_class",
        "output_type_class",
        "input_encoding",
        "output_encoding",
        "udf_method",
        "udf_signatures",
        "another_option",
    ] {
        metadata.insert(format!("m16.{name}"), format!("value/{name}"));
    }
    let init = JvmOperatorMetadata::from_metadata(&metadata)?.unwrap();
    let json = serde_json::json!(&init);
    assert_eq!(json["parallelism"], 1);
    assert!(json.get("unrelated").is_none() && json.get("options").is_none());
    assert_eq!(init.options.len(), 13);
    for (name, value) in &init.options {
        assert_eq!(json[name], *value);
        assert_eq!(value, &metadata[&format!("m16.{name}")]);
    }
    let frame = JvmFrame::InitOperator(init);
    assert_eq!(JvmFrame::decode(&frame.encode(4096)?, 4096)?, frame);
    Ok(())
}

// Compile the same DataStream and Table examples as the Java protocol tests.
// Keep each worker's JAR and socket private to this test.
struct Examples {
    jar: Vec<u8>,
    metadata: HashMap<String, BTreeMap<String, String>>,
}

fn examples() -> &'static Examples {
    static FIXTURE: OnceLock<Examples> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        let dir = TempDir::new();
        let config = dir.config();
        let bin = config.java_bin.parent().unwrap();
        let source = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/flink-jvm-bridge/src/test/java/example");
        run(Command::new(bin.join("javac"))
            .current_dir(&dir.0)
            .args(["--release", "17", "-encoding", "UTF-8", "-proc:none", "-cp"])
            .arg(config.flink_lib_dir.join("*"))
            .args(["-d", "classes"])
            .arg(source.join("AdvancedExample.java"))
            .arg(source.join("TypedExample.java")));
        run(Command::new(bin.join("jar")).current_dir(&dir.0).args([
            "--create",
            "--file",
            "advanced.jar",
            "--main-class",
            "example.AdvancedExample",
            "-C",
            "classes",
            ".",
        ]));
        let cp = env::join_paths([config.bridge_jar, config.flink_lib_dir.join("*")]).unwrap();
        let graph = run(Command::new(config.java_bin)
            .current_dir(&dir.0)
            .args(["-Xmx192m", "-cp"])
            .arg(cp)
            .args([
                "org.apache.flink.rustbridge.JarGraphExtractorMain",
                "--jar",
                "advanced.jar",
            ]));
        let graph: serde_json::Value = serde_json::from_slice(&graph).unwrap();
        Examples {
            jar: fs::read(dir.0.join("advanced.jar")).unwrap(),
            metadata: graph["vertices"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| {
                    (
                        v["name"].as_str().unwrap().to_owned(),
                        serde_json::from_value(v["metadata"].clone()).unwrap(),
                    )
                })
                .collect(),
        }
    })
}

fn metadata(dir: &TempDir, name: &str) -> JvmOperatorMetadata {
    let fixture = examples();
    let path = dir.0.join("advanced.jar");
    if !path.exists() {
        fs::write(&path, &fixture.jar).unwrap();
    }
    let mut init = JvmOperatorMetadata::from_metadata(&fixture.metadata[name])
        .unwrap()
        .unwrap();
    init.jar_path = path.to_string_lossy().into_owned();
    init
}

fn tagged(mut record: JvmRecord, tag: &str) -> JvmRecord {
    record.output_tag = Some(tag.into());
    record
}

#[tokio::test]
async fn timers_restore_both_domains_and_keyed_callbacks_with_ordered_side_outputs() -> Result<()> {
    let dir = TempDir::new();
    let init = metadata(&dir, "timed");
    let mut worker = JvmWorkerOperator::new(dir.config(), init.clone());
    let mut store = InMemoryJvmStateStore::default();
    assert!(worker.advance_time(0, 100, &mut store).await?.is_empty());
    let input = record(Some("k"), "7", 10);
    assert_eq!(
        worker
            .process_batch(std::slice::from_ref(&input), &mut store)
            .await?,
        [with_value(&input, "k/0/100"), tagged(input, "提示")]
    );
    let local = worker.snapshot_checkpoint(8, 101, &mut store).await?;
    let keyed = store.snapshot()?;
    worker.shutdown().await?;
    let mut restored = JvmWorkerOperator::new(dir.config(), init);
    let mut store = InMemoryJvmStateStore::default();
    store.restore(&keyed)?;
    restored
        .restore_checkpoint_with_state(8, &local, &mut store)
        .await?;
    assert!(restored.advance_time(19, 104, &mut store).await?.is_empty());
    for (wm, ts, text) in [
        (19, 105, "k/PROCESSING_TIME/7/1/19/105"),
        (20, 20, "k/EVENT_TIME/8/1/20/105"),
    ] {
        assert_eq!(
            restored.advance_time(wm, 105, &mut store).await?,
            [
                tagged(record(Some("k"), &ts.to_string(), ts), "fired"),
                record(Some("k"), text, ts),
            ]
        );
    }
    assert!(restored.advance_time(20, 105, &mut store).await?.is_empty());
    assert_eq!(store.get("v", b"k")?, Some(9_i32.to_be_bytes().to_vec()));
    restored.shutdown().await
}

#[tokio::test]
async fn broadcast_updates_restore_descriptors_and_apply_to_existing_keys() -> Result<()> {
    let dir = TempDir::new();
    let mut store = InMemoryJvmStateStore::default();
    let init = metadata(&dir, "rules");
    let mut rules = JvmWorkerOperator::new(dir.config(), init.clone());
    assert_eq!(
        rules
            .process_broadcast_batch(&[record(None, "7", 1)], &mut store)
            .await?,
        [record(None, "updated/1", 1)]
    );
    let local = rules.snapshot_checkpoint(10, 10, &mut store).await?;
    rules.shutdown().await?;
    let mut next = JvmWorkerOperator::new(dir.config(), init);
    next.restore_checkpoint(10, &local).await?;
    assert_eq!(
        next.process_batch(&[record(None, "b", 2)], &mut store)
            .await?,
        [record(None, "8/kg", 2)]
    );
    next.shutdown().await?;

    let mut keyed = JvmWorkerOperator::new(dir.config(), metadata(&dir, "keyed rules"));
    keyed
        .process_batch(&[record(Some("key"), "3", 2)], &mut store)
        .await?;
    keyed
        .process_broadcast_batch(&[record(None, "7", 2)], &mut store)
        .await?;
    assert_eq!(
        keyed.advance_time(3, 100, &mut store).await?,
        [record(Some("key"), "key/7/10", 3)]
    );
    keyed.shutdown().await
}

#[tokio::test]
async fn pojo_and_custom_serializer_preserve_binary_records_and_keyed_values() -> Result<()> {
    let dir = TempDir::new();
    for name in ["pojo", "packed"] {
        let mut encode = metadata(&dir, name);
        let mut decode = encode.clone();
        encode
            .options
            .insert("input_encoding".into(), "json".into());
        decode
            .options
            .insert("output_encoding".into(), "json".into());
        let mut producer = JvmWorkerOperator::new(dir.config(), encode);
        let mut consumer = JvmWorkerOperator::new(dir.config(), decode);
        let mut store = InMemoryJvmStateStore::default();
        let input = record(Some("x"), r#"{"sensor":"测量","count":4}"#, 17);
        let output = producer.process_batch(&[input], &mut store).await?;
        if name == "packed" {
            assert!(output[0].value.starts_with(&0xface1234_u32.to_be_bytes()));
        }
        assert_eq!(store.get("reading", b"x")?.as_ref(), Some(&output[0].value));
        producer.shutdown().await?;
        let mut restored = InMemoryJvmStateStore::default();
        restored.restore(&store.snapshot()?)?;
        let result = consumer.process_batch(&output, &mut restored).await?;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&result[0].value).unwrap(),
            serde_json::json!({"sensor":"测量!!","count":10})
        );
        consumer.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn scalar_eval_dispatches_json_arguments_and_java_streams_stay_binary() -> Result<()> {
    let dir = TempDir::new();
    let mut init = metadata(&dir, "plain");
    init.operator_class = "example.AdvancedExample$Format".into();
    init.operator_kind = "udf".into();
    init.serialized_udf_b64.clear();
    init.options.insert("udf_method".into(), "eval".into());
    let mut worker = JvmWorkerOperator::new(dir.config(), init);
    let mut store = InMemoryJvmStateStore::default();
    assert_eq!(
        worker
            .process_batch(
                &[
                    record(None, "42", 1),
                    record(None, r#"["x",2,5,1.5,true]"#, 2),
                ],
                &mut store
            )
            .await?,
        [record(None, "int/42", 1), record(None, "x/7/1.5/true", 2)]
    );
    worker.shutdown().await?;
    let mut encode = dir.metadata("Prefix", "map");
    let mut decode = encode.clone();
    encode
        .options
        .insert("output_encoding".into(), "java".into());
    decode
        .options
        .insert("input_encoding".into(), "java".into());
    let mut producer = JvmWorkerOperator::new(dir.config(), encode);
    let mut consumer = JvmWorkerOperator::new(dir.config(), decode);
    let bytes = producer
        .process_batch(&[record(None, "x", 3)], &mut store)
        .await?;
    assert!(bytes[0].value.starts_with(&[0xac, 0xed]));
    assert_eq!(
        consumer.process_batch(&bytes, &mut store).await?,
        [record(None, "mapped:mapped:x", 3)]
    );
    producer.shutdown().await?;
    consumer.shutdown().await
}
