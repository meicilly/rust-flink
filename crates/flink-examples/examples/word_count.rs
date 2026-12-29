use flink_datastream::Result;
use flink_examples::{RuntimeExecutionMode, WordCount, WORDS};

fn main() -> Result<()> {
    let batch = WordCount::run(WORDS, RuntimeExecutionMode::Batch)?;
    let streaming = WordCount::run(WORDS, RuntimeExecutionMode::Streaming)?;
    assert_eq!(batch.counts, streaming.counts);

    for run in [&batch, &streaming] {
        println!(
            "{:?} used {:?} edges and produced {} updates for {} distinct words",
            run.graph.execution_mode,
            run.graph.job_graph.vertices[0].results[0].result_type,
            run.execution.records_written,
            run.counts.len()
        );
    }
    for (word, count) in batch.counts {
        println!("{word},{count}");
    }
    Ok(())
}
