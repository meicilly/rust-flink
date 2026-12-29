//! Exercise source positions, CEP state and sink publication at the same checkpoint.
use flink_connectors::{
    CollectingReaderOutput, CommitRequest, CommitStatus, Committer, FileCommittable, FileSink,
    FileSinkWriter, FileSource, FileSourceEnumState, FileSourceEnumerator, FileSourceReader,
    FileSourceSplit, InputStatus, Sink, SinkWriter, SocketTextReader, SocketTextSource, Source,
    SourceReader, SplitEnumerator,
};
use flink_filesystems::{FileSystemRegistry, WriteMode};
use flink_formats::{DeserializationSchema, JsonFormat, SerializationSchema};
use flink_it::cluster_harness::ProcessClusterHarness;
use flink_libraries::cep::{
    CepOutput, KeyedCepOperator, KeyedCepSnapshot, Pattern, PatternMatch, PatternStream,
    TimedOutPartialMatch,
};
use rh_common_error::Result;
use std::{collections::BTreeMap, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

// JSON tuples carry the key, event kind and event time in milliseconds.
type Event = (u8, char, i64);
// Keep the full event history. Only side-output rows have a timeout deadline.
type Row = (u8, PatternMatch<Event>, Option<i64>);
type Checkpoint = (
    FileSourceEnumState,
    Vec<FileSourceSplit>,
    KeyedCepSnapshot<u8, Event>,
);

fn pattern() -> Pattern<Event> {
    Pattern::<Event>::begin("start")
        .where_cond(|e| e.1 == 'S')
        .followed_by("end")
        .where_cond(|e| e.1 == 'E')
        .within(Duration::from_millis(10))
}

fn side_output(key: u8, timeout: TimedOutPartialMatch<Event>) -> Row {
    (
        key,
        timeout.partial_match,
        Some(timeout.timeout_timestamp_ms),
    )
}

fn rows(key: u8, output: CepOutput<Event>) -> impl Iterator<Item = Row> {
    output
        .matches
        .into_iter()
        .map(move |m| (key, m, None))
        .chain(
            output
                .timed_out
                .into_iter()
                .map(move |t| side_output(key, t)),
        )
}

fn matched(key: u8, start: i64, end: i64) -> Row {
    let events = [
        ("start".into(), vec![(key, 'S', start)]),
        ("end".into(), vec![(key, 'E', end)]),
    ];
    let m = PatternMatch {
        events: events.into(),
        start_timestamp_ms: start,
        end_timestamp_ms: end,
    };
    (key, m, None)
}

fn expired(key: u8, start: i64, deadline: i64) -> Row {
    let partial = PatternMatch {
        events: [("start".into(), vec![(key, 'S', start)])].into(),
        start_timestamp_ms: start,
        end_timestamp_ms: start,
    };
    (key, partial, Some(deadline))
}

fn json_lines(events: &[Event]) -> Result<Vec<u8>> {
    let schema = JsonFormat::new();
    let mut bytes = Vec::new();
    for event in events {
        bytes.extend(schema.serialize(event)?);
        bytes.push(b'\n');
    }
    Ok(bytes)
}

fn next_record<T>(
    reader: &mut impl SourceReader<T, Split = FileSourceSplit>,
    enumerator: &mut FileSourceEnumerator,
) -> Result<Option<T>> {
    let mut output = CollectingReaderOutput::new();
    loop {
        match reader.poll_next(&mut output)? {
            InputStatus::NothingAvailable => {
                enumerator.handle_split_request(0)?.assign_to(reader)?
            }
            InputStatus::MoreAvailable => {
                assert_eq!(output.records.len(), 1);
                return Ok(Some(output.records.pop().unwrap().value));
            }
            InputStatus::EndOfInput => return Ok(None),
        }
    }
}

// Discover all visible parts through FileSource, including any accidentally published
// data. Part names contain independent writer IDs, so compare in start-time order.
fn read_rows(registry: &FileSystemRegistry, uri: &str) -> Result<Vec<Row>> {
    let source = FileSource::new(registry, uri, JsonFormat::<Row>::new())?;
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.start()?;
    reader.start()?;
    let mut result = Vec::new();
    while let Some(row) = next_record(&mut reader, &mut enumerator)? {
        result.push(row);
    }
    reader.close()?;
    enumerator.close()?;
    result.sort_by_key(|(key, m, _)| (m.start_timestamp_ms, *key));
    Ok(result)
}

struct FileJob {
    enumerator: FileSourceEnumerator,
    reader: FileSourceReader<Event, JsonFormat<Event>>,
    cep: KeyedCepOperator<u8, Event>,
    sink: FileSink<Row, JsonFormat<Row>>,
    writer: FileSinkWriter<Row, JsonFormat<Row>>,
}

impl FileJob {
    fn start(
        registry: &FileSystemRegistry,
        input: &str,
        output: &str,
        checkpoint: Option<Checkpoint>,
    ) -> Result<Self> {
        // The checkpoint falls inside the first split, with another still unassigned.
        let source = FileSource::new(registry, input, JsonFormat::new())?.with_split_size(100)?;
        let mut reader = source.create_reader()?;
        let (mut enumerator, cep) = match checkpoint {
            None => (
                source.create_enumerator()?,
                KeyedCepOperator::new(pattern())?,
            ),
            Some((state, splits, snapshot)) => {
                reader.add_splits(splits)?;
                (
                    source.restore_enumerator(state)?,
                    KeyedCepOperator::restore(pattern(), snapshot)?,
                )
            }
        };
        enumerator.start()?;
        reader.start()?;
        let sink = FileSink::new(registry, output, JsonFormat::new())?;
        let writer = sink.create_writer()?;
        Ok(Self {
            enumerator,
            reader,
            cep,
            sink,
            writer,
        })
    }

    fn consume(&mut self, expected: &[Event]) -> Result<()> {
        for &event in expected {
            let actual = next_record(&mut self.reader, &mut self.enumerator)?.expect("early EOF");
            assert_eq!(actual, event);
            let (key, _, ts) = actual;
            for row in rows(key, self.cep.process_element(key, actual, ts)) {
                self.writer.write(&row, Some(ts))?;
            }
        }
        Ok(())
    }

    fn watermark(&mut self, ts: i64) -> Result<()> {
        for (key, t) in self.cep.advance_watermark(ts) {
            self.writer.write(&side_output(key, t), None)?;
        }
        Ok(())
    }

    fn prepare(&mut self) -> Result<FileCommittable> {
        let mut parts = self.writer.prepare_commit()?;
        assert_eq!(parts.len(), 1);
        Ok(parts.pop().unwrap())
    }

    fn commit(&self, part: &FileCommittable) -> Result<CommitStatus> {
        let mut committer = self.sink.create_committer()?.expect("FileCommitter");
        let mut requests = [CommitRequest::new(part.clone())];
        committer.commit(&mut requests)?;
        committer.close()?;
        Ok(requests[0].status)
    }

    fn finish(mut self, remaining: &[Event]) -> Result<()> {
        self.consume(remaining)?;
        assert_eq!(next_record(&mut self.reader, &mut self.enumerator)?, None);
        self.watermark(i64::MAX)?;
        assert_eq!(self.cep.active_paths(), 0);
        self.writer.flush(true)?;
        let part = self.prepare()?;
        assert_eq!(self.commit(&part)?, CommitStatus::Committed);
        assert_eq!(self.commit(&part)?, CommitStatus::AlreadyCommitted);
        self.writer.close()?;
        self.reader.close()?;
        self.enumerator.close()
    }
}

#[test]
fn file_source_cep_and_two_phase_sink_recover_exactly_once() -> Result<()> {
    let events: [Event; 16] = [
        (1, 'S', 1),
        (2, 'S', 2),
        (1, 'E', 5),
        (2, 'E', 13),
        (3, 'S', 14),
        (1, 'S', 15),
        (4, 'S', 16),
        (1, 'S', 17),
        // Checkpoint with two overlapping paths for key 1 and one each for 3 and 4.
        (5, 'S', 12), // Losing watermark 17 on restore would create a spurious timeout.
        (1, 'E', 19),
        (3, 'E', 24),
        (4, 'E', 27),
        (2, 'S', 28),
        // Crash. Key 2's new start must be replayed to match its end.
        (3, 'S', 29),
        (2, 'E', 30),
        (2, 'S', 32),
    ];
    let (prefix, suffix) = events.split_at(8);
    let harness = ProcessClusterHarness::new()?;
    let registry = FileSystemRegistry::new();
    let (fs, root) = registry.resolve(&harness.temp_dir().to_string_lossy())?;
    let input = root.join("events.jsonl")?;
    let baseline = root.join("golden")?.to_string();
    let output = root.join("recovered")?;
    let checkpoint = root.join("checkpoint.json")?;
    let schema = JsonFormat::<(Checkpoint, FileCommittable)>::new();
    let mut data = json_lines(prefix)?;
    let offset = data.len() as u64;
    data.extend(json_lines(suffix)?);
    fs.write_atomic(&input, &data, WriteMode::NoOverwrite)?;
    let input = input.to_string();
    let dir = output.to_string();

    let mut uninterrupted = FileJob::start(&registry, &input, &baseline, None)?;
    uninterrupted.consume(prefix)?;
    uninterrupted.watermark(17)?;
    uninterrupted.finish(suffix)?;
    let golden = read_rows(&registry, &baseline)?;
    assert_eq!(
        golden,
        [
            matched(1, 1, 5),
            expired(2, 2, 12),
            matched(3, 14, 24),
            matched(1, 15, 19),
            expired(4, 16, 26),
            matched(1, 17, 19),
            matched(2, 28, 30),
            expired(3, 29, 39),
            expired(2, 32, 42),
        ]
    );

    let abandoned = {
        let mut job = FileJob::start(&registry, &input, &dir, None)?;
        job.consume(prefix)?;
        job.watermark(17)?;
        assert_eq!(job.cep.active_paths(), 4);
        let state = job.enumerator.snapshot_state(1)?;
        let splits = job.reader.snapshot_state(1)?;
        assert_eq!(state.pending_splits.len(), 1);
        assert_eq!(splits.len(), 1);
        assert_eq!(splits[0].offset, offset);
        let first = job.prepare()?;
        assert!(read_rows(&registry, &dir)?.is_empty());
        let snapshot = (state, splits, job.cep.snapshot());
        let bytes = schema.serialize(&(snapshot, first.clone()))?;
        fs.write_atomic(&checkpoint, &bytes, WriteMode::NoOverwrite)?;
        assert_eq!(job.commit(&first)?, CommitStatus::Committed);
        assert_eq!(read_rows(&registry, &dir)?, golden[..2]);

        job.consume(&suffix[..5])?;
        // Sealing transfers ownership away from the writer. Dropping the job
        // leaves a real pending file without completing another checkpoint.
        job.prepare()?
    };

    let registry = FileSystemRegistry::new();
    assert_eq!(
        read_rows(&registry, &abandoned.pending_path.to_string())?,
        golden[2..6]
    );
    assert!(!fs.exists(&abandoned.final_path)?);
    assert_eq!(read_rows(&registry, &dir)?, golden[..2]);
    let (saved, first) = schema.deserialize(&fs.read(&checkpoint)?)?;
    let restored = FileJob::start(&registry, &input, &dir, Some(saved))?;
    assert_eq!(restored.cep.active_paths(), 4);
    assert_eq!(restored.commit(&first)?, CommitStatus::AlreadyCommitted);
    restored.finish(suffix)?;

    assert_eq!(fs.list_status(&output)?.len(), 3); // two parts and the orphan
    assert!(fs.exists(&first.final_path)?);
    assert!(!fs.exists(&first.pending_path)?);
    assert!(fs.exists(&abandoned.pending_path)?);
    assert!(!fs.exists(&abandoned.final_path)?);
    assert_eq!(read_rows(&registry, &dir)?, golden);
    Ok(())
}

// PatternStream buffers event time for one key. Never sort the wire input in the test.
type Streams = BTreeMap<u8, PatternStream<Event>>;

async fn receive(
    reader: &mut SocketTextReader,
    streams: &mut Streams,
    expected: &[Event],
) -> Result<()> {
    let mut output = CollectingReaderOutput::new();
    for &event in expected {
        assert_eq!(
            reader.poll_next_async(&mut output).await?,
            InputStatus::MoreAvailable
        );
        let line = output.records.pop().unwrap().value;
        let actual = JsonFormat::<Event>::new().deserialize(line.as_bytes())?;
        assert_eq!(actual, event);
        let (key, _, ts) = actual;
        let stream = streams.get_mut(&key).unwrap();
        assert!(stream.process_element(actual, ts));
    }
    assert!(output.records.is_empty());
    Ok(())
}

fn watermark(streams: &mut Streams, ts: i64) -> Vec<Row> {
    streams
        .iter_mut()
        .flat_map(|(&key, stream)| rows(key, stream.advance_watermark(ts)))
        .collect()
}

#[tokio::test]
async fn socket_text_source_orders_each_key_and_routes_timeouts_at_eof() -> Result<()> {
    timeout(Duration::from_secs(3), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let source = SocketTextSource::new(listener.local_addr()?);
        let mut enumerator = source.create_enumerator()?;
        let mut reader = source.create_reader()?;
        enumerator.start()?;
        reader.start()?;
        enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
        reader.notify_no_more_splits()?;
        let (mut peer, _) = listener.accept().await?;
        let mut streams = Streams::new();
        for key in 1..=4 {
            streams.insert(key, PatternStream::new(pattern())?);
        }

        // Wait for a complete line before sending the rest of the split timestamp.
        peer.write_all(b"[1,\"E\",20]\r\n[2,\"S\",1").await?;
        receive(&mut reader, &mut streams, &[(1, 'E', 20)]).await?;
        peer.write_all(b"1]\n[3,\"E\",19]\n[1,\"S\",10]\n[3,\"S\",15]\n[4,\"S\",13]\n[2,\"E\",")
            .await?;
        receive(
            &mut reader,
            &mut streams,
            &[
                (2, 'S', 11),
                (3, 'E', 19),
                (1, 'S', 10),
                (3, 'S', 15),
                (4, 'S', 13),
            ],
        )
        .await?;

        // Both ends arrived before their starts. Key 4 cannot use either end.
        assert!(watermark(&mut streams, 18).is_empty());
        assert_eq!(watermark(&mut streams, 19), [matched(3, 15, 19)]);
        assert_eq!(watermark(&mut streams, 20), [matched(1, 10, 20)]);
        assert!(watermark(&mut streams, 21).is_empty());

        // EOF terminates the last line. Key 2's end is one millisecond too late.
        peer.write_all(b"22]").await?;
        peer.shutdown().await?;
        receive(&mut reader, &mut streams, &[(2, 'E', 22)]).await?;
        let mut tail = CollectingReaderOutput::new();
        assert_eq!(
            reader.poll_next_async(&mut tail).await?,
            InputStatus::EndOfInput
        );
        assert_eq!(reader.poll_next(&mut tail)?, InputStatus::EndOfInput);
        assert!(tail.records.is_empty());
        assert!(reader.snapshot_state(1)?.is_empty());
        assert_eq!(
            peer.read(&mut [0; 1]).await?,
            0,
            "reader kept the TCP connection open"
        );
        assert_eq!(watermark(&mut streams, 22), [expired(2, 11, 21)]);
        assert_eq!(watermark(&mut streams, i64::MAX), [expired(4, 13, 23)]);
        assert!(watermark(&mut streams, i64::MAX).is_empty());
        reader.close()?;
        enumerator.close()
    })
    .await
    .expect("socket source stalled before EOF")
}
