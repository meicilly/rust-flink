use super::*;
use flink_core::StreamRecord;
use flink_formats::{CsvFormat, CsvRecord, DeserializationSchema, JsonFormat, JsonOptions};
use rh_common_error::RhError;

#[test]
fn collecting_output_preserves_optional_event_time() -> Result<()> {
    let mut output = CollectingReaderOutput::new();
    output.collect(5, None)?;
    output.collect(6, Some(-100))?;
    assert_eq!(
        output.records,
        [StreamRecord::new(5), StreamRecord::with_timestamp(6, -100)]
    );
    Ok(())
}

fn check_resume<T: std::fmt::Debug + PartialEq, F: DeserializationSchema<T>>(
    format: impl Fn() -> F,
    first: &str,
    rest: &str,
    expected: Vec<T>,
) -> Result<()> {
    both(|registry, fs, root| {
        let path = root.join("rows")?;
        fs.write(
            &path,
            format!("{first}{rest}").as_bytes(),
            WriteMode::NoOverwrite,
        )?;
        let source = FileSource::new(registry, &path.to_string(), format())?;
        assert_eq!(source.boundedness(), Boundedness::Bounded);
        let mut enumerator = source.create_enumerator()?;
        enumerator.start()?;
        let mut reader = source.create_reader()?;
        reader.start()?;
        let mut output = CollectingReaderOutput::new();
        assert_eq!(
            reader.poll_next(&mut output)?,
            InputStatus::NothingAvailable
        );
        enumerator.handle_split_request(7)?.assign_to(&mut reader)?;
        assert_eq!(reader.poll_next(&mut output)?, InputStatus::MoreAvailable);
        assert_eq!(output.records.len(), 1);
        assert_eq!(output.records[0].value, expected[0]);
        let checkpoint = roundtrip(&enumerator.snapshot_state(3)?);
        let splits = roundtrip(&reader.snapshot_state(3)?);
        assert_eq!(splits.len(), 1);
        assert_eq!(splits[0].offset, first.len() as u64);
        assert_eq!(splits[0].length, rest.len() as u64);
        assert_eq!(splits[0].path, path);
        assert!(checkpoint.assigned_splits[&7].contains(splits[0].split_id()));
        assert!(checkpoint.pending_splits.is_empty());
        reader.close()?;
        enumerator.close()?;

        let source = FileSource::new(registry, &path.to_string(), format())?;
        let mut enumerator = source.restore_enumerator(checkpoint)?;
        enumerator.start()?;
        let mut reader = source.create_reader()?;
        reader.add_splits(splits)?;
        reader.start()?;
        let reply = enumerator.handle_split_request(7)?;
        assert_eq!(reply, SplitAssignment::NoMoreSplits);
        reply.assign_to(&mut reader)?;
        while reader.poll_next(&mut output)? == InputStatus::MoreAvailable {}
        assert_eq!(reader.poll_next(&mut output)?, InputStatus::EndOfInput);
        assert!(reader.snapshot_state(4)?.is_empty());
        assert!(output
            .records
            .iter()
            .all(|record| record.timestamp.is_none()));
        assert_eq!(
            output
                .records
                .into_iter()
                .map(|r| r.value)
                .collect::<Vec<_>>(),
            expected
        );
        reader.close()?;
        enumerator.close()
    })
}

#[test]
fn json_checkpoint_resumes_after_multibyte_crlf_on_both_filesystems() -> Result<()> {
    check_resume(
        JsonFormat::<String>::new,
        "\"東京🌊\"\r\n",
        "\"next\"\n\"no final newline\"",
        vec!["東京🌊".into(), "next".into(), "no final newline".into()],
    )
}

#[test]
fn csv_checkpoint_resumes_after_quoted_fields_on_both_filesystems() -> Result<()> {
    check_resume(
        CsvFormat::new,
        "1,\"München, DE\"\r\n",
        "2,\"a\"\"b\"\r\n3,\r\n",
        vec![
            CsvRecord::from(vec!["1", "München, DE"]),
            CsvRecord::from(vec!["2", "a\"b"]),
            CsvRecord::from(vec!["3", ""]),
        ],
    )
}

#[test]
fn restore_preserves_pending_order_and_reassigns_only_returned_work() -> Result<()> {
    both(|registry, fs, root| {
        for (path, bytes) in [
            ("a", "1\n2\n"),
            ("b/nested", "3\n"),
            ("c", "4"),
            ("empty", ""),
            ("_SUCCESS", "invalid"),
            (".pending", "invalid"),
            (".hidden/data", "invalid"),
        ] {
            fs.write(&root.join(path)?, bytes.as_bytes(), WriteMode::NoOverwrite)?;
        }
        let source = FileSource::new(registry, &root.to_string(), JsonFormat::<u32>::new())?;
        let mut enumerator = source.create_enumerator()?;
        enumerator.start()?;
        let mut reader = source.create_reader()?;
        reader.start()?;
        for _ in 0..2 {
            enumerator.handle_split_request(1)?.assign_to(&mut reader)?;
        }
        let mut output = CollectingReaderOutput::new();
        reader.poll_next(&mut output)?;
        let remaining = roundtrip(&reader.snapshot_state(1)?);
        assert_eq!(remaining.len(), 2);
        assert_eq!((remaining[0].offset, remaining[1].offset), (2, 0));
        let checkpoint = roundtrip(&enumerator.snapshot_state(1)?);
        assert_eq!(checkpoint.discovered_paths.len(), 4);
        assert_eq!(checkpoint.pending_splits.len(), 1);
        fs.write(&root.join("d")?, b"5", WriteMode::NoOverwrite)?;
        let mut restored = source.restore_enumerator(checkpoint.clone())?;
        restored.start()?;
        assert!(restored.add_splits_back(remaining.clone(), 0).is_err());
        assert!(restored
            .add_splits_back(vec![remaining[0].clone(); 2], 1)
            .is_err());
        assert_eq!(restored.snapshot_state(2)?, checkpoint);
        restored.add_splits_back(remaining, 1)?;
        assert!(restored.snapshot_state(2)?.assigned_splits.is_empty());
        let mut reader = source.create_reader()?;
        reader.start()?;
        for _ in 0..4 {
            restored.handle_split_request(2)?.assign_to(&mut reader)?;
        }
        while reader.poll_next(&mut output)? == InputStatus::MoreAvailable {}
        assert_eq!(reader.poll_next(&mut output)?, InputStatus::EndOfInput);
        assert_eq!(output.records, [1, 2, 3, 4].map(StreamRecord::new));
        Ok(())
    })
}

#[test]
fn every_split_size_preserves_utf8_crlf_and_unterminated_records() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let uri = "mem://data/rows";
    let (fs, path) = registry.resolve(uri)?;
    let data = "\"🌱\"\r\n\"abcdef\"\n\"最後\"".as_bytes();
    fs.write(&path, data, WriteMode::NoOverwrite)?;
    let source = || FileSource::new(&registry, uri, JsonFormat::<String>::new());
    assert!(source()?.with_split_size(0).is_err());
    for bytes in 1..=data.len() {
        let source = source()?.with_split_size(bytes as u64)?;
        assert_eq!(
            read_all(&source)?,
            ["🌱", "abcdef", "最後"],
            "split size {bytes}"
        );
    }
    Ok(())
}

#[test]
fn truncated_file_and_overflowing_checkpoint_do_not_lose_work() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let uri = "mem://data/input";
    let (fs, path) = registry.resolve(uri)?;
    fs.write(&path, b"1\n2\n", WriteMode::NoOverwrite)?;
    let source = FileSource::new(&registry, uri, JsonFormat::<u32>::new())?;
    let mut reader = source.create_reader()?;
    let mut split = source
        .create_enumerator()?
        .snapshot_state(0)?
        .pending_splits
        .pop_front()
        .unwrap();
    fs.write(&path, b"1", WriteMode::Overwrite)?;
    assert_eq!(
        reader.add_splits(vec![split.clone()]).unwrap_err().code,
        ErrorCode::Checkpoint
    );
    split.offset = u64::MAX;
    assert_eq!(
        reader.add_splits(vec![split]).unwrap_err().code,
        ErrorCode::Checkpoint
    );
    assert!(reader.snapshot_state(1)?.is_empty());
    Ok(())
}

#[test]
fn schema_skip_advances_offset_but_decode_and_delivery_errors_do_not() -> Result<()> {
    struct FailingOutput;
    impl ReaderOutput<u32> for FailingOutput {
        fn collect(&mut self, _: u32, _: Option<i64>) -> Result<()> {
            Err(RhError::new(ErrorCode::Backpressure, "output full"))
        }
    }
    let registry = FileSystemRegistry::new();
    let uri = "mem://input/rows";
    let (fs, path) = registry.resolve(uri)?;
    fs.write(&path, b"1\nbad\n2\n3", WriteMode::NoOverwrite)?;
    let source = FileSource::new(&registry, uri, JsonFormat::<u32>::new())?;
    let mut reader = source.create_reader()?;
    source
        .create_enumerator()?
        .handle_split_request(0)?
        .assign_to(&mut reader)?;
    reader.start()?;
    let mut output = CollectingReaderOutput::new();
    assert_eq!(
        reader.poll_next(&mut FailingOutput).unwrap_err().code,
        ErrorCode::Backpressure
    );
    assert_eq!(reader.snapshot_state(0)?[0].offset, 0);
    reader.poll_next(&mut output)?;
    assert_eq!(
        reader.poll_next(&mut output).unwrap_err().code,
        ErrorCode::Serialization
    );
    let remaining = reader.snapshot_state(1)?;
    assert_eq!(remaining[0].offset, 2);
    let lenient = JsonFormat::<u32>::with_options(JsonOptions {
        ignore_parse_errors: true,
        ..Default::default()
    })?;
    let mut reader = FileSource::new(&registry, uri, lenient)?.create_reader()?;
    reader.add_splits(remaining)?;
    reader.start()?;
    reader.poll_next(&mut output)?;
    assert_eq!(reader.snapshot_state(2)?[0].offset, 8);
    reader.poll_next(&mut output)?;
    assert_eq!(
        reader.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    reader.notify_no_more_splits()?;
    assert_eq!(reader.poll_next(&mut output)?, InputStatus::EndOfInput);
    assert_eq!(output.records, [1, 2, 3].map(StreamRecord::new));
    Ok(())
}

#[test]
fn schema_end_marker_is_never_emitted() -> Result<()> {
    struct UntilStop;
    impl DeserializationSchema<Vec<u8>> for UntilStop {
        fn deserialize(&self, message: &[u8]) -> Result<Vec<u8>> {
            Ok(message.to_vec())
        }
        fn is_end_of_stream(&self, element: &Vec<u8>) -> bool {
            element == b"STOP"
        }
    }
    let registry = FileSystemRegistry::new();
    let uri = "mem://input/rows";
    let (fs, path) = registry.resolve(uri)?;
    fs.write(&path, b"data\r\nSTOP\nafter\n", WriteMode::NoOverwrite)?;
    let source = FileSource::new(&registry, uri, UntilStop)?;
    assert_eq!(read_all(&source)?, [b"data"]);
    Ok(())
}
