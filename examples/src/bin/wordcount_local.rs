use flink_core::{
    state::v1::ValueStateDescriptor, IntSerializer, IntermediateDataSetID, JobID, JobVertexID,
    LongSerializer, OperatorID, StreamRecord, StringSerializer,
};
use flink_network::ResultPartitionType;
use flink_runtime_control::{
    DistributionPattern, IntermediateDataSet, JobEdge, JobGraph, JobStatus, JobVertex,
    LocalExecutionScheduler,
};
use flink_state::{
    HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend, MemoryManager, StateBackend,
};
use flink_streaming_runtime::{
    DefaultKeyedProcessOperator, KeyedProcessFunction, ProcessContext, StreamElement,
    TimestampedCollector,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    fmt::Write,
    sync::{Arc, Mutex},
};

const INPUT: &str = include_str!("../../../tools/wordcount_golden_input.txt");
const EXPECTED: &str = include_str!("../../../tools/wordcount_golden_expected.tsv");

struct WordCount;

impl KeyedProcessFunction<String, String> for WordCount {
    type State = i64;
    type Output = (String, i64);

    fn process_element(
        &mut self,
        word: String,
        ctx: &mut ProcessContext<String, i64>,
        out: &mut TimestampedCollector<Self::Output>,
    ) -> Result<()> {
        let count = ctx.value().copied().unwrap_or(0) + 1;
        ctx.update(count);
        out.collect((word, count))
    }
}

fn vertex(name: &str, parallelism: u32) -> JobVertex {
    JobVertex {
        id: JobVertexID::new(),
        name: name.into(),
        operator_ids: vec![OperatorID::new()],
        parallelism,
        max_parallelism: Some(16),
        inputs: vec![],
        results: vec![],
    }
}

fn connect(from: &mut JobVertex, to: &mut JobVertex) -> IntermediateDataSetID {
    let id = IntermediateDataSetID::new();
    from.results.push(IntermediateDataSet {
        id,
        producer: from.id,
        result_type: ResultPartitionType::Pipelined,
    });
    to.inputs.push(JobEdge {
        output_tag: None,
        source: id,
        target: to.id,
        distribution_pattern: DistributionPattern::AllToAll,
        is_broadcast: false,
        is_forward: false,
        type_number: 0,
    });
    id
}

fn main() -> Result<()> {
    let mut source = vertex("source", 1);
    let mut counter = vertex("word count", 2);
    let mut sink = vertex("sink", 1);
    let words = connect(&mut source, &mut counter);
    connect(&mut counter, &mut sink);
    let (source_id, counter_id, sink_id) = (source.id, counter.id, sink.id);
    let mut scheduler = LocalExecutionScheduler::new(JobGraph {
        job_id: JobID::new(),
        job_name: "WordCount".into(),
        vertices: vec![source, counter, sink],
    })?;

    scheduler.add_source(source_id, |_| {
        Ok(INPUT
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .filter(|word| !word.is_empty())
            .map(|word| StreamElement::Record(StreamRecord::new(word.to_ascii_lowercase()))))
    })?;
    scheduler.key_by(words, counter_id, String::clone)?;
    scheduler.add_operator(counter_id, |ctx| {
        DefaultKeyedProcessOperator::new(
            ctx.operator_ids[0],
            ctx.max_parallelism,
            ctx.key_group_range,
            String::clone,
            WordCount,
        )
    })?;

    let totals = Arc::new(Mutex::new(BTreeMap::new()));
    let output = Arc::clone(&totals);
    scheduler.add_sink(sink_id, move |ctx| {
        // 独立记录每个词的上一次输出，检查中间更新是否有遗漏或重复。
        let mut backend =
            HashMapStateBackend::default().create_keyed_state_backend(KeyedBackendParameters {
                operator_id: ctx.operator_ids[0],
                key_group_range: ctx.key_group_range,
                max_parallelism: ctx.max_parallelism,
                key_serializer: Arc::new(StringSerializer),
                memory_manager: Arc::new(MemoryManager::new(4096)),
                restore_handles: vec![],
            })?;
        let last = backend.get_value_state(
            0,
            Arc::new(IntSerializer),
            &ValueStateDescriptor::new("last-count", Arc::new(LongSerializer)),
        )?;
        let output = Arc::clone(&output);
        Ok(move |row: StreamRecord<(String, i64)>| {
            let (word, count) = row.value;
            backend.set_current_key(word.clone())?;
            let next = last.value()?.unwrap_or(0) + 1;
            if count != next {
                return Err(RhError::new(
                    ErrorCode::State,
                    format!("{word} 的期望计数为 {next}，实际为 {count}"),
                ));
            }
            last.update(count)?;
            output.lock().unwrap().insert(word, count);
            Ok(())
        })
    })?;

    if scheduler.run()? != JobStatus::Finished {
        return Err(RhError::new(ErrorCode::State, "WordCount 未正常结束"));
    }
    let mut actual = String::new();
    for (word, count) in totals.lock().unwrap().iter() {
        writeln!(actual, "{word}\t{count}").unwrap();
    }
    print!("{actual}");
    if actual != EXPECTED {
        return Err(RhError::new(
            ErrorCode::State,
            "最终词频与 tools/wordcount_golden_expected.tsv 不一致",
        ));
    }
    Ok(())
}
