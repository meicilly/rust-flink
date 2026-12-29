//! Native Hadoop IPC headers, YARN service messages and protobuf wire helpers.
//!
//! Optional proto2 fields use `Option` to preserve explicit defaults on the wire.
//! Repeated fields keep their wire order. See [`apache`] for the three AMRM
//! layouts that differ from the compact field numbering.
pub mod hadoop_ipc_proto;
pub mod hrpc_client;
pub mod protobuf_wire;
pub mod sasl;
pub mod sasl_proto;
pub(crate) mod schema;
pub mod yarn_protos;

pub use crate::security::{CredentialsKVProto, CredentialsProto, TokenProto};
pub use hadoop_ipc_proto::*;
pub use hrpc_client::{HrpcAuth, HrpcClient, HrpcClientConfig, HrpcConfig};
pub use protobuf_wire::{ProtoMessage, WireType};
pub use sasl::*;
pub use sasl_proto::*;
pub use yarn_protos::*;

#[cfg(test)]
mod tests;
