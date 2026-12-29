//! Rust-Flink `flink-state-processing-api` crate (Apache Flink 2.0.0 aligned).
//!
//! The API mirrors `org.apache.flink.state.api` for offline use with local
//! [`flink_state`] savepoint directories. Operator descriptors supply the
//! serializers for list, union and broadcast reads. Keyed callbacks receive
//! serialized keys and the restored cells for all their namespaces.
//!
//! ```no_run
//! use flink_core::{IntSerializer, ListStateDescriptor, Serializer};
//! use flink_state::storage::{deserialize, StateData};
//! use flink_state_processing_api::{
//!     api::functions::KeyedStateContext, OperatorIdentifier, SavepointReader, SavepointWriter,
//! };
//! use std::sync::Arc;
//!
//! let operator = OperatorIdentifier::for_uid("counts");
//! let reader = SavepointReader::read("original")?;
//! let int: Serializer<i32> = Arc::new(IntSerializer);
//! let offsets = reader.read_list_state(&operator, &ListStateDescriptor::new("offsets", int.clone()))?;
//! let counts = reader.read_keyed_state(&operator,
//!     |key: &[u8], ctx: &KeyedStateContext, out: &mut Vec<(i32, i32)>| {
//!         if let Some(StateData::Scalar(Some(value))) = ctx.get("count", &0i32.to_be_bytes()) {
//!             out.push((deserialize(&int, key)?, deserialize(&int, value)?));
//!         }
//!         Ok(())
//!     })?;
//!
//! SavepointWriter::from_existing_savepoint("original")?
//!     .change_operator_identifier(&operator, &OperatorIdentifier::for_uid("totals"))?
//!     .write("renamed")?;
//! # Ok::<(), rh_common_error::RhError>(())
//! ```

pub mod api;

pub use api::{
    functions::{
        BroadcastStateBootstrapContext, BroadcastStateBootstrapFunction,
        KeyedStateBootstrapContext, KeyedStateBootstrapFunction, KeyedStateContext,
        KeyedStateEntry, KeyedStateReaderFunction, StateBootstrapContext, StateBootstrapFunction,
    },
    output::{BootstrapStreamTask, LazyTimerService, SavepointOutputFormat, SnapshotUtils},
    KeyedStateAction, KeyedStateTransformation, OneInputStateTransformation, OperatorIdentifier,
    OperatorTransformation, SavepointReader, SavepointWriter, StateBootstrapTransformation,
};
