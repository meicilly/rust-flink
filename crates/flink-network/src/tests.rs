use crate::*;
use flink_core::{
    AttemptNumber, ExecutionAttemptID, ExecutionGraphID, ExecutionVertexID, IntermediateDataSetID,
    IntermediateResultPartitionID, JobVertexID, SubtaskIndex,
};
use rh_common_error::ErrorCode;
use std::future::Future;
use std::pin::Pin;
use std::sync::{mpsc, Arc};
use std::task::{Context, Poll, Wake, Waker};

mod codec;
mod disk_shuffle;
mod pool;
mod shuffle;
mod tcp;
mod tcp_shuffle;
mod transport;
mod unaligned;

fn error_code<T>(result: Result<T>) -> ErrorCode {
    result.err().expect("operation should fail").code
}

// A real wake signal lets tests distinguish a registered notification from
// a future which succeeds only if polled repeatedly.
struct Signal(mpsc::Sender<()>);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
}

struct Probe {
    waker: Waker,
    signal: mpsc::Receiver<()>,
}

impl Probe {
    fn new() -> Self {
        let (tx, signal) = mpsc::channel();
        Self {
            waker: Arc::new(Signal(tx)).into(),
            signal,
        }
    }

    fn pending(&self, f: &mut (impl Future + Unpin)) {
        assert!(Pin::new(f)
            .poll(&mut Context::from_waker(&self.waker))
            .is_pending());
    }

    fn wait(&self) {
        self.signal
            .recv_timeout(Duration::from_secs(3))
            .expect("missing wake");
    }
}

fn run<F: Future>(future: F) -> F::Output {
    let probe = Probe::new();
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut Context::from_waker(&probe.waker)) {
            Poll::Ready(output) => return output,
            Poll::Pending => probe.wait(),
        }
    }
}

fn attempt() -> ExecutionAttemptID {
    ExecutionAttemptID {
        execution_graph_id: ExecutionGraphID::new(),
        execution_vertex_id: ExecutionVertexID {
            job_vertex_id: JobVertexID::new(),
            subtask_index: SubtaskIndex(0),
        },
        attempt_number: AttemptNumber(0),
    }
}

fn id() -> ResultPartitionID {
    ResultPartitionID {
        partition_id: IntermediateResultPartitionID {
            intermediate_data_set_id: IntermediateDataSetID::new(),
            partition_number: 1,
        },
        producer_id: attempt(),
    }
}

fn info(channel_index: u32) -> InputChannelInfo {
    InputChannelInfo {
        gate_index: 0,
        channel_index,
    }
}

fn barrier(id: u64) -> CheckpointBarrier {
    CheckpointBarrier {
        id,
        timestamp: -7,
        options: BarrierOptions::Aligned,
    }
}
