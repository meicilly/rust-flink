use crate::{invalid, Result, RhError};
use flink_core::StateKind;
use rh_common_error::ErrorCode;
use serde::{Deserialize, Serialize};
use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::marker::PhantomData;
use std::rc::Rc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RedistributionMode {
    None,
    Redistributable,
    Identical,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RedistributionStrategy {
    Split,
    Union,
}

/// Type-erased metadata for the heterogeneous list returned by uses_states.
/// Both state kind and Rust storage type are checked before exposing a handle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateDeclaration {
    pub name: String,
    pub kind: StateKind,
    pub redistribution_mode: RedistributionMode,
    pub redistribution_strategy: Option<RedistributionStrategy>,
    storage: TypeId,
}

macro_rules! declaration {
    ($name:ident<$($t:ident),+>, $kind:ident, $storage:ty) => {
        #[derive(Debug, Clone)]
        pub struct $name<$($t),+> {
            metadata: StateDeclaration,
            marker: PhantomData<fn() -> $storage>,
        }

        impl<$($t: 'static),+> $name<$($t),+> {
            pub fn new(name: impl Into<String>) -> Self {
                let kind = StateKind::$kind;
                Self {
                    metadata: StateDeclaration {
                        name: name.into(),
                        kind,
                        redistribution_mode: RedistributionMode::None,
                        redistribution_strategy: (kind == StateKind::List).then_some(RedistributionStrategy::Split),
                        storage: TypeId::of::<$storage>(),
                    },
                    marker: PhantomData,
                }
            }

            pub fn name(&self) -> &str { &self.metadata.name }
            pub fn redistribution_mode(&self) -> RedistributionMode { self.metadata.redistribution_mode }
            pub fn with_redistribution_mode(mut self, mode: RedistributionMode) -> Self {
                self.metadata.redistribution_mode = mode;
                self
            }
            pub fn declaration(&self) -> StateDeclaration { self.metadata.clone() }
        }

        impl<$($t),+> From<$name<$($t),+>> for StateDeclaration {
            fn from(declaration: $name<$($t),+>) -> Self { declaration.metadata }
        }

        impl<$($t),+> From<&$name<$($t),+>> for StateDeclaration {
            fn from(declaration: &$name<$($t),+>) -> Self { declaration.metadata.clone() }
        }
    };
}
declaration!(ValueStateDeclaration<V>, Value, Option<V>);
declaration!(ListStateDeclaration<V>, List, Vec<V>);
declaration!(MapStateDeclaration<K, V>, Map, BTreeMap<K, V>);

impl<V> ListStateDeclaration<V> {
    pub fn redistribute_by(mut self, strategy: RedistributionStrategy) -> Self {
        self.metadata.redistribution_mode = RedistributionMode::Redistributable;
        self.metadata.redistribution_strategy = Some(strategy);
        self
    }
}

pub(crate) type Declarations = Rc<HashMap<String, StateDeclaration>>;

pub(crate) fn declarations(states: Vec<StateDeclaration>) -> Result<Declarations> {
    let mut map = HashMap::new();
    for state in states {
        if state.name.trim().is_empty() {
            return Err(invalid("state name cannot be empty"));
        }
        if let Some(previous) = map.insert(state.name.clone(), state.clone()) {
            if previous != state {
                return Err(invalid(format!(
                    "conflicting declarations for state '{}'",
                    state.name
                )));
            }
        }
    }
    Ok(Rc::new(map))
}

/// A manager owns exactly one partition. Borrowed state handles cannot outlive
/// the current callback or be reused when processing a different key.
pub struct StateManager {
    key: Option<Box<dyn Any>>,
    declarations: Declarations,
    storage: HashMap<String, Box<dyn Any>>,
}

impl StateManager {
    pub(crate) fn new(key: Option<Box<dyn Any>>, declarations: Declarations) -> Self {
        Self {
            key,
            declarations,
            storage: HashMap::new(),
        }
    }

    pub fn current_key<K: 'static>(&self) -> Result<&K> {
        self.key
            .as_deref()
            .and_then(|k| k.downcast_ref())
            .ok_or_else(|| RhError::new(ErrorCode::State, "no current key of the requested type"))
    }

    fn slot<S: Default + 'static>(&mut self, declaration: &StateDeclaration) -> Result<&mut S> {
        let name = &declaration.name;
        if self.declarations.get(name) != Some(declaration) {
            return Err(RhError::new(
                ErrorCode::State,
                format!("undeclared or incompatible state '{name}'"),
            ));
        }
        self.storage
            .entry(name.clone())
            .or_insert_with(|| Box::<S>::default())
            .downcast_mut()
            .ok_or_else(|| {
                RhError::new(ErrorCode::State, format!("wrong storage type for '{name}'"))
            })
    }

    pub fn value_state<V: 'static>(
        &mut self,
        declaration: &ValueStateDeclaration<V>,
    ) -> Result<ValueState<'_, V>> {
        self.slot(&declaration.metadata).map(ValueState)
    }

    pub fn list_state<V: 'static>(
        &mut self,
        declaration: &ListStateDeclaration<V>,
    ) -> Result<ListState<'_, V>> {
        self.slot(&declaration.metadata).map(ListState)
    }

    pub fn map_state<K: Ord + 'static, V: 'static>(
        &mut self,
        declaration: &MapStateDeclaration<K, V>,
    ) -> Result<MapState<'_, K, V>> {
        self.slot(&declaration.metadata).map(MapState)
    }
}

pub struct ValueState<'a, V>(&'a mut Option<V>);

impl<V> ValueState<'_, V> {
    pub fn value(&self) -> Option<&V> {
        self.0.as_ref()
    }
    pub fn update(&mut self, value: V) {
        *self.0 = Some(value);
    }
    pub fn clear(&mut self) {
        *self.0 = None;
    }
}

pub struct ListState<'a, V>(&'a mut Vec<V>);

impl<V> ListState<'_, V> {
    pub fn get(&self) -> &[V] {
        self.0
    }
    pub fn add(&mut self, value: V) {
        self.0.push(value);
    }
    pub fn update(&mut self, values: Vec<V>) {
        *self.0 = values;
    }
    pub fn clear(&mut self) {
        self.0.clear();
    }
}

pub struct MapState<'a, K, V>(&'a mut BTreeMap<K, V>);

impl<K: Ord, V> MapState<'_, K, V> {
    pub fn get(&self, key: &K) -> Option<&V> {
        self.0.get(key)
    }
    pub fn put(&mut self, key: K, value: V) -> Option<V> {
        self.0.insert(key, value)
    }
    pub fn remove(&mut self, key: &K) -> Option<V> {
        self.0.remove(key)
    }
    pub fn entries(&self) -> impl Iterator<Item = (&K, &V)> {
        self.0.iter()
    }
    pub fn clear(&mut self) {
        self.0.clear();
    }
}
