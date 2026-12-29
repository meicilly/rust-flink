use crate::api::runtime::OperatorState;
use flink_state::{DefaultOperatorStateBackend, DistributionMode, OperatorStateHandle};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::LocalFileSystem;
use std::sync::Arc;

/// Restores a single named state into one offline backend. The backend checks
/// the snapshot framing, checksums and partition offsets for both handle types.
pub struct OperatorStateInputFormat;

impl OperatorStateInputFormat {
    pub fn restore(
        operator: &OperatorState,
        name: &str,
        mode: DistributionMode,
    ) -> Result<DefaultOperatorStateBackend> {
        let mut subtasks: Vec<_> = operator.iter().collect();
        subtasks.sort_unstable_by_key(|(index, _)| **index);
        let mut handles = Vec::new();
        for (_, subtask) in subtasks {
            for handle in &subtask.managed_operator_state {
                let Some(meta) = handle.state_name_to_partition_offsets.get(name) else {
                    continue;
                };
                if meta.distribution_mode != mode {
                    return Err(RhError::new(
                        ErrorCode::State,
                        format!(
                            "state {name} has mode {:?}, expected {mode:?}",
                            meta.distribution_mode
                        ),
                    ));
                }
                // One stream can contain many names and modes. Only restore
                // the partitions selected by this handle for the requested name.
                handles.push(OperatorStateHandle {
                    state_name_to_partition_offsets: [(name.to_owned(), meta.clone())].into(),
                    delegate: handle.delegate.clone(),
                });
            }
        }
        DefaultOperatorStateBackend::new(Arc::new(LocalFileSystem), handles)
    }
}
