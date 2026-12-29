//! One isolated JVM and one ordered Unix socket per Java operator.
//! Native operators never need to construct a worker.
pub mod config;
pub mod operator;
pub mod process;
pub mod protocol;
pub mod transport;

pub use config::*;
pub use operator::{FlinkJvmStateStore, InMemoryJvmStateStore, JvmStateStore, JvmWorkerOperator};
pub use process::JvmWorkerProcess;
pub use protocol::{JvmFrame, JvmInitAck, JvmRecord, JvmWorkerError};
pub use transport::{UdsFrameListener, UdsFrameTransport};

#[cfg(test)]
mod tests;
