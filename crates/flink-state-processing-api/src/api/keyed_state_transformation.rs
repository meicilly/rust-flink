use super::{
    functions::{KeyedStateBootstrapFunction, KeyedStateContext},
    input::keyed_state_input_format::{parameters, KeyedSnapshot},
    output::SnapshotUtils,
    runtime::OperatorState,
    StateBootstrapTransformation,
};
use flink_core::{JavaHashCode, KeyGroupRangeAssignment as Assignment, OperatorID, Serializer};
use flink_state::storage::{deserialize, serialize, KeyedStore, StateData, StateKey};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::LocalFileSystem;
use std::{
    collections::{HashMap, HashSet},
    hash::Hash,
    sync::Arc,
};

/// Input partitioned by a key selector with an explicit key serializer.
pub struct KeyedStateTransformation<I, K, S> {
    pub(super) input: I,
    pub(super) max_parallelism: Option<i32>,
    pub(super) selector: S,
    pub(super) key_serializer: Serializer<K>,
}

impl<I, K, S> KeyedStateTransformation<I, K, S>
where
    I: IntoIterator,
    K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static,
    S: FnMut(&I::Item) -> K,
{
    pub fn transform<'a>(
        self,
        function: impl KeyedStateBootstrapFunction<K, I::Item> + 'a,
    ) -> StateBootstrapTransformation<'a>
    where
        I: 'a,
        S: 'a,
    {
        StateBootstrapTransformation::new(self.max_parallelism, move |task| {
            task.run_keyed(self.input, self.selector, self.key_serializer, function)
        })
    }
}

/// Destination of the current key after a rewrite callback finishes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KeyedStateAction<K> {
    /// Write the edited cells under the original key.
    Keep,
    /// Discard every named state and namespace for this key.
    Delete,
    /// Move all remaining cells to a new key, possibly on another subtask.
    MoveTo(K),
}

pub(crate) fn rewrite<K: JavaHashCode>(
    operator_id: OperatorID,
    operator: &mut OperatorState,
    serializer: &Serializer<K>,
    mut edit: impl FnMut(&K, &mut KeyedStateContext) -> Result<KeyedStateAction<K>>,
) -> Result<()> {
    let Some(snapshot) = KeyedSnapshot::restore(operator_id, operator)? else {
        return Ok(());
    };
    let max = snapshot.max_parallelism;
    // Keep the exact original assignments, including gaps and intersections.
    // Building independent stores makes simultaneous moves order-independent.
    let mut targets = Vec::new();
    for &(index, ref handle) in &snapshot.shards {
        let params = parameters(operator_id, max, handle.range);
        let store = KeyedStore::restore(&LocalFileSystem, &params)?;
        targets.push((index, handle.range, store));
    }
    let mut seen = HashSet::new();
    let mut kinds = HashMap::new();
    snapshot.for_each(|bytes, mut context| {
        let group = context.key_group;
        let key = deserialize(serializer, &bytes)?;
        if Assignment::assign_to_key_group(&key, max)? != group
            || serialize(serializer, &key)? != bytes
        {
            return Err(invalid(
                "key serializer or key group does not match snapshot",
            ));
        }
        let (group, key) = match edit(&key, &mut context)? {
            KeyedStateAction::Keep => (group, bytes),
            KeyedStateAction::Delete => return Ok(()),
            KeyedStateAction::MoveTo(key) => (
                Assignment::assign_to_key_group(&key, max)?,
                serialize(serializer, &key)?,
            ),
        };
        context.entries.retain(|entry| match &entry.data {
            StateData::Scalar(value) => value.is_some(),
            StateData::List(values) => !values.is_empty(),
            StateData::Map(entries) => !entries.is_empty(),
        });
        if context.entries.is_empty() {
            return Ok(());
        }
        if !seen.insert(key.clone()) {
            return Err(invalid("multiple source keys have the same destination"));
        }
        let index = targets.partition_point(|(_, range, _)| range.end() < group);
        let (_, _, store) = targets
            .get_mut(index)
            .filter(|(_, range, _)| range.contains(group))
            .ok_or_else(|| invalid("destination key group is absent from the savepoint"))?;

        // The public context also permits raw edits. Check names, shapes and
        // uniqueness before letting the backend encode the new snapshot.
        let mut cells = HashSet::new();
        for entry in context.entries {
            if *kinds.entry(entry.name.clone()).or_insert(entry.kind) != entry.kind {
                return Err(invalid("conflicting kinds for keyed state name"));
            }
            if !cells.insert((entry.name.clone(), entry.namespace.clone())) {
                return Err(invalid("duplicate state name and namespace for key"));
            }
            store.register(entry.name.clone(), entry.kind)?;
            let state_key = StateKey {
                name: entry.name,
                namespace: entry.namespace,
                key: key.clone(),
            };
            store.with_cell(group, state_key, |cell| {
                if std::mem::discriminant(cell) != std::mem::discriminant(&entry.data) {
                    return Err(invalid("cell data does not match keyed state kind"));
                }
                *cell = entry.data;
                Ok(())
            })?;
        }
        Ok(())
    })?;

    // Commit only after every callback and encoding succeeded. Keep the
    // operator, raw and channel state, including all subtask indices, intact.
    let mut updated = operator.clone();
    for subtask in updated.values_mut() {
        subtask.managed_keyed_state.clear();
    }
    for (index, range, store) in targets {
        let full = SnapshotUtils::full_handle(&store, range)?;
        updated
            .entry(index)
            .or_default()
            .managed_keyed_state
            .push(Arc::new(full));
    }
    *operator = updated;
    Ok(())
}

fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::State, message)
}
