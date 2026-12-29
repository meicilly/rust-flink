//! One bounded word-count pipeline, with either blocking or pipelined edges.

use flink_core::JobID;
use flink_datastream::{
    Collector, ExecutionEnvironment, JobExecutionResult, JobGraphTranslationConfig,
    OneInputStreamProcessFunction, PartitionedContext, Result, RuntimeExecutionMode,
    StateDeclaration, TranslatedJobGraph, ValueStateDeclaration,
};
use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

/// Final word totals, the physical plan, and the number of updates sent to the sink.
#[derive(Debug)]
pub struct WordCount {
    pub counts: Vec<(String, u64)>,
    pub graph: TranslatedJobGraph,
    pub execution: JobExecutionResult,
}

impl WordCount {
    /// Translate the job, then run the same registered sink locally in the selected mode.
    pub fn run(lines: &[&str], mode: RuntimeExecutionMode) -> Result<Self> {
        let env = ExecutionEnvironment::new();
        env.set_execution_mode(mode);

        // Each update replaces the previous total for that word. Reading the sink
        // in key order gives the same final histogram in either mode.
        let totals = Rc::new(RefCell::new(BTreeMap::new()));
        let sink = Rc::clone(&totals);
        env.from_collection(lines.iter().map(|&line| line.to_owned()))
            .with_name("in-memory-input")
            .process(Tokenizer)
            .with_name("tokenizer")
            .key_by(|(word, _)| word.clone())
            .with_key_selector_name("word")
            .process(Counter(ValueStateDeclaration::new("count")))
            .with_name("counter")
            .to_sink(move |(word, count)| {
                sink.borrow_mut().insert(word, count);
            });

        let graph = env.compile_to_job_graph(JobGraphTranslationConfig {
            // Keep the example plan reproducible across local runs.
            job_id: JobID::from_parts(1, 0),
            ..JobGraphTranslationConfig::new("WordCount")
        })?;
        let execution = env.execute()?;
        Ok(Self {
            counts: totals.take().into_iter().collect(),
            graph,
            execution,
        })
    }
}

struct Tokenizer;

impl OneInputStreamProcessFunction<String, (String, u64)> for Tokenizer {
    fn process_record(
        &mut self,
        line: String,
        out: &mut Collector<(String, u64)>,
        _: &mut PartitionedContext,
    ) -> Result<()> {
        // Java's default \w includes ASCII letters, digits and underscore.
        for word in line
            .to_lowercase()
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        {
            if !word.is_empty() {
                out.collect((word.to_owned(), 1));
            }
        }
        Ok(())
    }
}

struct Counter(ValueStateDeclaration<u64>);

impl OneInputStreamProcessFunction<(String, u64), (String, u64)> for Counter {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![self.0.declaration()]
    }

    fn process_record(
        &mut self,
        (word, increment): (String, u64),
        out: &mut Collector<(String, u64)>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let mut count = ctx.state_manager().value_state(&self.0)?;
        let total = count.value().copied().unwrap_or_default() + increment;
        count.update(total);
        out.collect((word, total));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WORDS;
    use flink_core::StateKind;
    use flink_datastream::{OperatorKind, RuntimeExecutionMode::*, StreamPartitioner};

    #[test]
    fn both_modes_produce_the_complete_hamlet_histogram() -> Result<()> {
        let batch = WordCount::run(WORDS, Batch)?;
        let streaming = WordCount::run(WORDS, Streaming)?;
        assert_eq!(batch.counts, streaming.counts);

        // Group the expected words by frequency to check every entry compactly.
        let frequencies = [
            (1, "action after against arms arrows awry ay bare bodkin bourn but calamity cast
                 coil come conscience consummation contumely country cowards currents delay
                 despis devoutly does dread dream dreams enterprises er fair fardels flesh fly
                 fortune from give great grunt he heartache heir himself his hue ills insolence
                 know law long lose love man may merit might mind moment more mortal must my
                 name native natural nobler now nymph o off office ophelia opposing oppressor
                 orisons others outrageous pale pangs patient pause perchance pith proud puzzles
                 question quietus rather regard remember resolution respect returns rub say
                 scorns sea shocks shuffled sicklied sins slings so soft something spurns suffer
                 sweat take takes than their them these those thought thousand thy time traveller
                 troubles turn under undiscover unworthy weary what whether whips whose will
                 wish wrong you"),
            (2, "all by death die end for have life make makes no not or there this thus tis when who would"),
            (3, "bear in is us with"),
            (4, "be d we"),
            (5, "a s sleep"),
            (7, "that"),
            (12, "and"),
            (15, "of to"),
            (22, "the"),
        ];
        let mut expected: Vec<_> = frequencies
            .into_iter()
            .flat_map(|(n, words)| {
                words
                    .split_whitespace()
                    .map(move |word| (word.to_owned(), n))
            })
            .collect();
        expected.sort_unstable();
        assert_eq!(batch.counts, expected);
        for (run, mode) in [(batch, Batch), (streaming, Streaming)] {
            assert_eq!(run.execution.sinks_executed, 1);
            assert_eq!(run.execution.records_written, 287);
            run.graph.validate()?;
            assert_eq!(run.graph.execution_mode, mode);
            let vertices = &run.graph.job_graph.vertices;
            assert_eq!(vertices.len(), 4);
            for edge in vertices.iter().flat_map(|v| &v.results) {
                assert_eq!(
                    edge.result_type.must_be_pipelined_consumed(),
                    mode == Streaming
                );
            }
            let counter = &vertices[2];
            assert_eq!(counter.name, "counter");
            let op = &run.graph.vertices[&counter.id].operators[0];
            assert_eq!(op.kind, OperatorKind::Process);
            assert_eq!(op.states[0].name, "count");
            assert_eq!(op.states[0].kind, StateKind::Value);
            assert!(matches!(
                &run.graph.partitioners[&counter.inputs[0].source],
                StreamPartitioner::KeyBy { selector, .. } if selector.name == "word"
            ));
        }
        Ok(())
    }

    #[test]
    fn tokenizer_keeps_digits_and_underscores_and_discards_empty_tokens() -> Result<()> {
        let run = WordCount::run(&["", "! A_2,a_2 -- 'B' b...B", "!? "], Streaming)?;
        assert_eq!(run.counts, [("a_2".into(), 2), ("b".into(), 3)]);
        assert_eq!(run.execution.records_written, 5);
        assert!(WordCount::run(&[], Batch)?.counts.is_empty());
        Ok(())
    }
}
