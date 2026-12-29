//! Deterministic restore assignments for a fixed key-group layout.
use crate::{
    checkpoint_store::sorted, storage::invalid, DistributionMode, KeyedStateHandle,
    OperatorStateHandle, OperatorStates, OperatorSubtaskState,
};
use flink_core::{KeyGroupRange, KeyGroupRangeAssignment as Assignment, OperatorID, SubtaskIndex};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::HashMap, sync::Arc};

/// Assign each saved operator to its requested parallelism. The target map
/// must contain exactly one entry for each operator in the snapshot.
pub fn rescale_operator_states(
    states: &OperatorStates,
    max_parallelism: u16,
    new_parallelism: &HashMap<OperatorID, u16>,
) -> Result<OperatorStates> {
    Assignment::check_parallelism_preconditions(max_parallelism.into())?;
    if states.len() != new_parallelism.len() {
        return Err(RhError::new(
            ErrorCode::Config,
            "operator set does not match snapshot",
        ));
    }
    sorted(states)
        .into_iter()
        .map(|(&id, subtasks)| {
            let &parallelism = new_parallelism.get(&id).ok_or_else(|| {
                RhError::new(
                    ErrorCode::Config,
                    format!("missing target parallelism for {id}"),
                )
            })?;
            Ok((
                id,
                rescale_operator_state(subtasks, max_parallelism, parallelism)?,
            ))
        })
        .collect()
}

/// Remap a single operator. Each nonempty keyed state collection (managed or
/// raw) must cover all key groups exactly once. Restore incremental handles
/// with the backend range computed for that target by `KeyGroupRangeAssignment`.
/// In-flight channel buffers require the original parallelism.
pub fn rescale_operator_state(
    subtasks: &HashMap<SubtaskIndex, OperatorSubtaskState>,
    max_parallelism: u16,
    new_parallelism: u16,
) -> Result<HashMap<SubtaskIndex, OperatorSubtaskState>> {
    let max = i32::from(max_parallelism);
    let p = i32::from(new_parallelism);
    if !(1..=max).contains(&p) {
        return Err(RhError::new(
            ErrorCode::Config,
            "parallelism must be in 1..=max_parallelism",
        ));
    }
    let ranges = (0..p)
        .map(|i| Assignment::compute_key_group_range_for_operator_index(max, p, i))
        .collect::<Result<Vec<_>>>()?;
    if !ranges.iter().flat_map(KeyGroupRange::iter).eq(0..max) {
        return Err(invalid("target ranges do not partition the key groups"));
    }

    let sources = sorted(subtasks);
    let mut targets = vec![OperatorSubtaskState::default(); ranges.len()];
    for &(index, state) in &sources {
        if state.input_channel_state.is_empty() && state.result_subpartition_state.is_empty() {
            continue;
        }
        // In-flight buffers are tied to the original network topology.
        if subtasks.len() != targets.len() || index.0 >= new_parallelism.into() {
            return Err(invalid("cannot rescale in-flight channel state"));
        }
        let target = &mut targets[index.0 as usize];
        target
            .input_channel_state
            .clone_from(&state.input_channel_state);
        target
            .result_subpartition_state
            .clone_from(&state.result_subpartition_state);
    }
    distribute_keyed(
        sources.iter().flat_map(|(_, s)| &s.managed_keyed_state),
        max,
        &ranges,
        &mut targets,
        |s| &mut s.managed_keyed_state,
    )?;
    distribute_keyed(
        sources.iter().flat_map(|(_, s)| &s.raw_keyed_state),
        max,
        &ranges,
        &mut targets,
        |s| &mut s.raw_keyed_state,
    )?;
    distribute_operator(
        sources.iter().flat_map(|(_, s)| &s.managed_operator_state),
        &mut targets,
        |s| &mut s.managed_operator_state,
    );
    distribute_operator(
        sources.iter().flat_map(|(_, s)| &s.raw_operator_state),
        &mut targets,
        |s| &mut s.raw_operator_state,
    );
    Ok(targets
        .into_iter()
        .enumerate()
        .map(|(i, state)| (SubtaskIndex(i as u32), state))
        .collect())
}

type Keyed = Arc<dyn KeyedStateHandle>;

// Walk both partitions in order. Each step consumes a source handle, fills
// a target range, or both. No source-by-target cross product is needed.
fn distribute_keyed<'a>(
    handles: impl Iterator<Item = &'a Keyed>,
    max: i32,
    ranges: &[KeyGroupRange],
    targets: &mut [OperatorSubtaskState],
    field: fn(&mut OperatorSubtaskState) -> &mut Vec<Keyed>,
) -> Result<()> {
    let mut handles: Vec<_> = handles.collect();
    handles.sort_unstable_by_key(|h| h.key_group_range().start());
    let mut next = 0;
    let mut owner = 0;
    for handle in handles {
        let source = handle.key_group_range();
        if source.is_empty() || source.end() >= max {
            return Err(invalid("source key-group range outside max parallelism"));
        }
        if source.start() != next {
            return Err(invalid("overlapping or missing source key groups"));
        }
        if handle
            .as_key_groups()
            .is_some_and(|h| h.offsets.len() != source.number_of_key_groups() as usize)
        {
            return Err(invalid("invalid source key-group offset count"));
        }
        while next <= source.end() {
            let range = ranges[owner];
            let selected = source.intersection(range);
            let part = handle
                .clone()
                .intersection(range)
                .ok_or_else(|| invalid("missing key-group intersection"))?;
            // Incremental handles retain their original manifest range. The
            // restoring backend reads only its intersection with this target.
            if part.key_group_range().intersection(range) != selected {
                return Err(invalid("incorrect key-group intersection"));
            }
            field(&mut targets[owner]).push(part);
            next = selected.end() + 1;
            if selected.end() == range.end() {
                owner += 1;
            }
        }
    }
    if next != 0 && next != max {
        return Err(invalid("incomplete source key-group coverage"));
    }
    Ok(())
}

// A single delegate may hold all three modes. Only its round-robin owner
// receives the split entries. Other targets select just the replicated names.
fn distribute_operator<'a>(
    handles: impl Iterator<Item = &'a OperatorStateHandle>,
    targets: &mut [OperatorSubtaskState],
    field: fn(&mut OperatorSubtaskState) -> &mut Vec<OperatorStateHandle>,
) {
    let mut owner = 0;
    for handle in handles {
        let states = &handle.state_name_to_partition_offsets;
        let mut shared = OperatorStateHandle {
            state_name_to_partition_offsets: HashMap::new(),
            delegate: handle.delegate.clone(),
        };
        // Opaque handles without named partitions are assigned once.
        let mut split = states.is_empty();
        for (name, meta) in states {
            match meta.distribution_mode {
                DistributionMode::SplitDistribute => split = true,
                DistributionMode::Union | DistributionMode::Broadcast => {
                    shared
                        .state_name_to_partition_offsets
                        .insert(name.clone(), meta.clone());
                }
            }
        }
        if !shared.state_name_to_partition_offsets.is_empty() {
            for (i, target) in targets.iter_mut().enumerate() {
                if !split || i != owner {
                    field(target).push(shared.clone());
                }
            }
        }
        if split {
            field(&mut targets[owner]).push(handle.clone());
            owner = (owner + 1) % targets.len();
        }
    }
}
