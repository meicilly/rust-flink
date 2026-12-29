use super::*;
use flink_formats::{CsvFormat, CsvRecord, DeserializationSchema, JsonFormat, SerializationSchema};
use serde_json::json;

fn check_commit<T, F>(schema: impl Fn() -> F, rows: [T; 2], expected: &[u8]) -> Result<()>
where
    T: std::fmt::Debug + PartialEq,
    F: SerializationSchema<T> + DeserializationSchema<T>,
{
    both(|registry, fs, root| {
        let dir = root.join("out")?;
        let uri = dir.to_string();
        let sink = FileSink::new(registry, &uri, schema())?;
        let mut writer = sink.create_writer()?;
        let source = FileSource::new(registry, &uri, schema())?;
        assert!(writer.prepare_commit()?.is_empty());
        writer.write(&rows[0], Some(123))?;
        writer.flush(false)?;
        let staged = fs.list_status(&dir)?;
        assert_eq!(staged.len(), 1);
        assert_eq!(
            fs.read(&staged[0].path)?,
            expected[..staged[0].len as usize]
        );
        assert!(read_all(&source)?.is_empty());
        writer.write(&rows[1], None)?;
        writer.flush(true)?;
        assert!(writer.write(&rows[0], None).is_err());
        let parts = writer.prepare_commit()?;
        assert_eq!(parts.len(), 1);
        assert!(writer.prepare_commit()?.is_empty());
        writer.close()?;
        let part = &parts[0];
        assert_eq!(staged[0].path, part.pending_path);
        assert_eq!(fs.read(&part.pending_path)?, expected);
        assert!(!fs.exists(&part.final_path)?);
        assert!(read_all(&source)?.is_empty());

        let mut request = [CommitRequest::new(roundtrip(part))];
        let mut committer = sink.create_committer()?.unwrap();
        committer.commit(&mut request)?;
        assert_eq!(request[0].status, CommitStatus::Committed);
        assert!(!fs.exists(&part.pending_path)?);
        assert_eq!(fs.read(&part.final_path)?, expected);
        assert_eq!(read_all(&source)?, rows);
        committer.close()?;

        // Recovery creates a fresh committer and request from persisted paths.
        let mut retry = [CommitRequest::new(roundtrip(part))];
        let mut committer = sink.create_committer()?.unwrap();
        committer.commit(&mut retry)?;
        assert_eq!(retry[0].status, CommitStatus::AlreadyCommitted);
        committer.commit(&mut retry)?;
        assert_eq!(fs.list_status(&dir)?.len(), 1);
        assert_eq!(fs.read(&part.final_path)?, expected);
        committer.close()
    })
}

#[test]
fn atomic_json_commit_and_replay_on_both_filesystems() -> Result<()> {
    check_commit(
        JsonFormat::new,
        [json!({"v": "a\nb"}), json!({"v": 2})],
        b"{\"v\":\"a\\nb\"}\n{\"v\":2}\n",
    )
}

#[test]
fn atomic_csv_commit_and_replay_without_extra_newlines_on_both_filesystems() -> Result<()> {
    check_commit(
        CsvFormat::new,
        [
            CsvRecord::from(vec!["a,b", "2"]),
            CsvRecord::from(vec!["3", "x\"y"]),
        ],
        b"\"a,b\",2\r\n3,\"x\"\"y\"\r\n",
    )
}

#[test]
fn checkpoint_rolls_parts_and_close_only_discards_unprepared_data() -> Result<()> {
    both(|registry, fs, root| {
        let uri = root.to_string();
        let sink = FileSink::new(registry, &uri, JsonFormat::<u32>::new())?;
        let mut first = sink.create_writer()?;
        let mut second = sink.create_writer()?;
        let mut requests = Vec::new();
        for i in 1..=2 {
            first.write(&i, None)?;
            let part = first.prepare_commit()?.pop().unwrap();
            assert_eq!(fs.read(&part.pending_path)?, format!("{i}\n").as_bytes());
            requests.push(CommitRequest::new(part));
        }
        second.write(&3, None)?;
        requests.push(CommitRequest::new(second.prepare_commit()?.pop().unwrap()));
        first.write(&4, None)?;
        first.flush(false)?;
        second.write(&5, None)?;
        second.flush(false)?;
        assert_eq!(fs.list_status(root)?.len(), 5);
        first.close()?;
        first.close()?;
        drop(second);
        assert_eq!(fs.list_status(root)?.len(), 3);
        sink.create_committer()?.unwrap().commit(&mut requests)?;
        for (i, request) in requests.iter().enumerate() {
            assert_eq!(
                fs.read(&request.committable.final_path)?,
                format!("{}\n", i + 1).as_bytes()
            );
        }
        Ok(())
    })
}

#[test]
fn partial_commit_retry_never_overwrites_a_conflicting_destination() -> Result<()> {
    both(|registry, fs, root| {
        let sink = FileSink::new(registry, &root.to_string(), JsonFormat::<u32>::new())?;
        let mut writer = sink.create_writer()?;
        let mut committer = sink.create_committer()?.unwrap();
        writer.write(&1, None)?;
        let a = writer.prepare_commit()?.pop().unwrap();
        writer.write(&2, None)?;
        let b = writer.prepare_commit()?.pop().unwrap();
        fs.write(&b.final_path, b"foreign", WriteMode::NoOverwrite)?;
        let mut requests = [CommitRequest::new(a.clone()), CommitRequest::new(b.clone())];
        assert!(committer.commit(&mut requests).is_err());
        assert_eq!(requests[0].status, CommitStatus::Committed);
        assert_eq!(requests[1].status, CommitStatus::Pending);
        assert_eq!(fs.read(&a.final_path)?, b"1\n");
        assert_eq!(fs.read(&b.pending_path)?, b"2\n");
        assert_eq!(fs.read(&b.final_path)?, b"foreign");
        fs.delete(&b.final_path, false)?;
        committer.commit(&mut requests)?;
        assert_eq!(requests[0].status, CommitStatus::AlreadyCommitted);
        assert_eq!(requests[1].status, CommitStatus::Committed);
        assert_eq!(fs.read(&b.final_path)?, b"2\n");
        fs.delete(&b.final_path, false)?;
        assert!(committer.commit(&mut [CommitRequest::new(b)]).is_err());
        Ok(())
    })
}

#[test]
fn file_source_to_sink_roundtrip_across_multiple_input_files() -> Result<()> {
    struct Forward<'a, W>(&'a mut W);
    impl<T, W: SinkWriter<T>> ReaderOutput<T> for Forward<'_, W> {
        fn collect(&mut self, value: T, timestamp: Option<i64>) -> Result<()> {
            self.0.write(&value, timestamp)
        }
    }
    both(|registry, fs, root| {
        let input = root.join("in")?;
        let output = root.join("out")?.to_string();
        fs.write(
            &input.join("a")?,
            b"[\"first\", 1]\r\n[\"second\", 2]",
            WriteMode::NoOverwrite,
        )?;
        fs.write(
            &input.join("b")?,
            b"[\"third\", 3]\n",
            WriteMode::NoOverwrite,
        )?;
        let schema = JsonFormat::<(String, u32)>::new();
        let source =
            FileSource::new(registry, &input.to_string(), schema.clone())?.with_split_size(5)?;
        let sink = FileSink::new(registry, &output, schema.clone())?;
        let mut writer = sink.create_writer()?;
        drain(&source, &mut Forward(&mut writer))?;
        writer.flush(true)?;
        let mut requests = writer
            .prepare_commit()?
            .into_iter()
            .map(CommitRequest::new)
            .collect::<Vec<_>>();
        writer.close()?;
        let final_source = FileSource::new(registry, &output, schema)?;
        assert!(read_all(&final_source)?.is_empty());
        sink.create_committer()?.unwrap().commit(&mut requests)?;
        assert_eq!(
            read_all(&final_source)?,
            [
                ("first".into(), 1),
                ("second".into(), 2),
                ("third".into(), 3)
            ]
        );
        Ok(())
    })
}

#[test]
fn csv_preserves_a_record_with_one_empty_field() -> Result<()> {
    check_commit(
        CsvFormat::new,
        [CsvRecord::from(vec![""]), CsvRecord::from(vec!["x"])],
        b"\r\nx\r\n",
    )
}

#[test]
fn failed_serialization_leaves_the_current_part_intact() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let sink = FileSink::new(&registry, "mem://bucket/rows", CsvFormat::new())?;
    let mut writer = sink.create_writer()?;
    writer.write(&CsvRecord::from(vec!["a"]), None)?;
    let invalid = CsvRecord::new(vec![None]);
    assert_eq!(
        writer.write(&invalid, None).unwrap_err().code,
        ErrorCode::Serialization
    );
    writer.write(&CsvRecord::from(vec!["b"]), None)?;
    let part = writer.prepare_commit()?.pop().unwrap();
    let fs = registry.get_for_uri("mem://bucket")?;
    assert_eq!(fs.read(&part.pending_path)?, b"a\r\nb\r\n");
    Ok(())
}

#[test]
fn custom_record_separator_handles_csv_fields_with_line_breaks_across_splits() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let uri = "mem://rows/data";
    let rows = [
        CsvRecord::from(vec!["1", "a\r\nb"]),
        CsvRecord::from(vec!["2", "c\nd"]),
    ];
    let sink = FileSink::new(&registry, uri, CsvFormat::new())?;
    let mut lines = sink.create_writer()?;
    assert_eq!(
        lines.write(&rows[0], None).unwrap_err().code,
        ErrorCode::Serialization
    );
    assert!(lines.prepare_commit()?.is_empty());

    let sink = sink.with_record_delimiter(0x1e);
    let mut writer = sink.create_writer()?;
    for row in &rows {
        writer.write(row, None)?;
    }
    let part = writer.prepare_commit()?.pop().unwrap();
    sink.create_committer()?
        .unwrap()
        .commit(&mut [CommitRequest::new(part)])?;
    let source = FileSource::new(&registry, uri, CsvFormat::new())?
        .with_record_delimiter(0x1e)
        .with_split_size(3)?;
    assert_eq!(read_all(&source)?, rows);
    Ok(())
}
