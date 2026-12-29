//! Core integration test support and reusable harnesses for Apache Flink 2.0.0 parity (`flink-tests`).
//!
//! All modules build on [`flink_test_utils`] fixtures (`PortAllocator`, `TempDirGuard`,
//! `ManualClock`, `MiniClusterFixture`, `FaultInjector`, `OneShotLatch`, `MultiShotLatch`)
//! to guarantee deterministic execution and leak-free cleanup of temporary directories,
//! loopback sockets, and background tasks.

pub mod cluster_failover;
pub mod fixtures;
pub mod network_rpc;
pub mod state_harness;
pub mod table_datastream;
pub mod window_harness;

pub use cluster_failover::{
    ClusterLifecycleTracker, FailoverClusterHarness, RestartDecision, RestartPolicySupervisor,
};
pub use fixtures::{file_uri, FaultBridge, TestWorkspace};
pub use network_rpc::{
    decode_framed_i32, encode_i32_payload, LoopbackShuffleConfig, LoopbackShufflePair,
    MailboxRpcEndpoint, TcpRpcHarness,
};
pub use state_harness::{
    expected_ledger_for_key, BackendKind, EmbeddedForStDatabase, EmbeddedForStKeyedBackend,
    EmbeddedForStStateBackend, LedgerRoundSummary, ManagedShard, StateMatrixHarness,
};
pub use table_datastream::{
    execute_planned_group_aggregate, execute_planned_tumble_window, PlannedSqlGroupOutput,
    TradeEvent,
};
pub use window_harness::{
    ClockWatermarkGenerator, LateRecordEnvelope, SideOutputWindowOperator, WindowEmission,
};
