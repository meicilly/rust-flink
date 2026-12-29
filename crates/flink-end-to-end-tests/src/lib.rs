//! Isolated fixtures for exercising Rust-Flink through its public interfaces.

pub mod cluster;
pub mod connectors;
pub mod distribution;
pub mod fixtures;
pub mod gateway;

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
