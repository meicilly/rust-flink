use crate::{invalid, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::marker::PhantomData;

/// Identifier used by Flink's EventTimeExtension. Other long watermarks are
/// independent signals and do not advance the event-time clock.
pub const EVENT_TIME: &str = "BUILTIN_API_EVENT_TIME";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WatermarkCombiner {
    Min,
    Max,
    And,
    Or,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HandlingStrategy {
    Forward,
    Ignore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatermarkHandlingResult {
    /// Let the declaration's default strategy decide whether to forward.
    Peek,
    /// The callback has consumed the watermark.
    Poll,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatermarkDeclaration<T> {
    pub identifier: String,
    pub combiner: WatermarkCombiner,
    pub handling_strategy: HandlingStrategy,
    pub wait_for_all_channels: bool,
    pub aligned: bool,
    #[serde(skip)]
    marker: PhantomData<T>,
}

impl<T> WatermarkDeclaration<T> {
    pub fn new(identifier: impl Into<String>, combiner: WatermarkCombiner) -> Self {
        Self {
            identifier: identifier.into(),
            combiner,
            handling_strategy: HandlingStrategy::Forward,
            wait_for_all_channels: false,
            aligned: false,
            marker: PhantomData,
        }
    }

    pub fn with_handling_strategy(mut self, strategy: HandlingStrategy) -> Self {
        self.handling_strategy = strategy;
        self
    }

    pub fn with_wait_for_all_channels(mut self, wait: bool) -> Self {
        self.wait_for_all_channels = wait;
        self
    }

    pub fn with_alignment(mut self, aligned: bool) -> Self {
        self.aligned = aligned;
        self.wait_for_all_channels |= aligned;
        self
    }

    pub fn watermark(&self, value: T) -> Watermark<T>
    where
        T: Clone,
    {
        Watermark {
            declaration: self.clone(),
            value,
        }
    }
}

impl WatermarkDeclaration<i64> {
    pub fn event_time() -> Self {
        Self::new(EVENT_TIME, WatermarkCombiner::Min).with_wait_for_all_channels(true)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Watermark<T> {
    pub declaration: WatermarkDeclaration<T>,
    pub value: T,
}

impl<T> Watermark<T> {
    pub fn identifier(&self) -> &str {
        &self.declaration.identifier
    }
}

/// The two generalized watermark types defined by Flink 2.0.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatermarkEvent {
    Long(Watermark<i64>),
    Bool(Watermark<bool>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WatermarkSpec {
    Long(WatermarkDeclaration<i64>),
    Bool(WatermarkDeclaration<bool>),
}

macro_rules! watermark_type {
    ($ty:ty, $variant:ident) => {
        impl From<Watermark<$ty>> for WatermarkEvent {
            fn from(watermark: Watermark<$ty>) -> Self {
                Self::$variant(watermark)
            }
        }
        impl From<WatermarkDeclaration<$ty>> for WatermarkSpec {
            fn from(declaration: WatermarkDeclaration<$ty>) -> Self {
                Self::$variant(declaration)
            }
        }
        impl From<&WatermarkDeclaration<$ty>> for WatermarkSpec {
            fn from(declaration: &WatermarkDeclaration<$ty>) -> Self {
                Self::$variant(declaration.clone())
            }
        }
    };
}
watermark_type!(i64, Long);
watermark_type!(bool, Bool);

impl WatermarkSpec {
    pub fn identifier(&self) -> &str {
        match self {
            Self::Long(d) => &d.identifier,
            Self::Bool(d) => &d.identifier,
        }
    }

    fn validate(&self) -> Result<()> {
        use WatermarkCombiner::*;
        let id = self.identifier();
        if id.trim().is_empty() {
            return Err(invalid("empty watermark identifier"));
        }
        let valid = match self {
            Self::Long(d) => {
                matches!(d.combiner, Min | Max) && (!d.aligned || d.wait_for_all_channels)
            }
            Self::Bool(d) => {
                matches!(d.combiner, And | Or) && (!d.aligned || d.wait_for_all_channels)
            }
        };
        if !valid || (id == EVENT_TIME && self != &Self::Long(WatermarkDeclaration::event_time())) {
            return Err(invalid(format!("invalid watermark declaration '{id}'")));
        }
        Ok(())
    }
}

impl WatermarkEvent {
    pub fn identifier(&self) -> &str {
        match self {
            Self::Long(w) => w.identifier(),
            Self::Bool(w) => w.identifier(),
        }
    }

    pub fn declaration(&self) -> WatermarkSpec {
        match self {
            Self::Long(w) => (&w.declaration).into(),
            Self::Bool(w) => (&w.declaration).into(),
        }
    }

    pub fn event_time(timestamp: i64) -> Self {
        WatermarkDeclaration::event_time()
            .watermark(timestamp)
            .into()
    }

    pub(crate) fn timestamp(&self) -> Option<i64> {
        match self {
            Self::Long(w) if w.identifier() == EVENT_TIME => Some(w.value),
            _ => None,
        }
    }

    pub(crate) fn aligned(&self) -> bool {
        match self {
            Self::Long(w) => w.declaration.aligned,
            Self::Bool(w) => w.declaration.aligned,
        }
    }

    fn wait_for_all(&self) -> bool {
        match self {
            Self::Long(w) => w.declaration.wait_for_all_channels,
            Self::Bool(w) => w.declaration.wait_for_all_channels,
        }
    }

    pub(crate) fn forward(&self, result: WatermarkHandlingResult) -> bool {
        let strategy = match self {
            Self::Long(w) => w.declaration.handling_strategy,
            Self::Bool(w) => w.declaration.handling_strategy,
        };
        result == WatermarkHandlingResult::Peek && strategy == HandlingStrategy::Forward
    }

    fn combine(&self, other: &Self) -> Result<Self> {
        use WatermarkCombiner::*;
        match (self, other) {
            (Self::Long(a), Self::Long(b)) => Ok(a
                .declaration
                .watermark(match a.declaration.combiner {
                    Min => a.value.min(b.value),
                    Max => a.value.max(b.value),
                    _ => return Err(invalid("expected MIN or MAX for long watermark")),
                })
                .into()),
            (Self::Bool(a), Self::Bool(b)) => Ok(a
                .declaration
                .watermark(match a.declaration.combiner {
                    And => a.value && b.value,
                    Or => a.value || b.value,
                    _ => return Err(invalid("expected AND or OR for boolean watermark")),
                })
                .into()),
            _ => Err(invalid("incompatible watermark types")),
        }
    }
}

#[derive(Default)]
pub(crate) struct Registry(HashMap<String, WatermarkSpec>);

impl Registry {
    pub(crate) fn into_specs(self) -> Vec<WatermarkSpec> {
        let mut specs: Vec<_> = self.0.into_values().collect();
        specs.sort_unstable_by(|a, b| a.identifier().cmp(b.identifier()));
        specs
    }

    pub fn register(&mut self, declaration: WatermarkSpec) -> Result<()> {
        declaration.validate()?;
        let id = declaration.identifier();
        if let Some(existing) = self.0.get(id) {
            if existing != &declaration {
                return Err(invalid(format!(
                    "conflicting declarations for watermark '{id}'"
                )));
            }
        } else {
            self.0.insert(id.into(), declaration);
        }
        Ok(())
    }

    pub fn require(&self, watermark: &WatermarkEvent) -> Result<()> {
        if self.0.get(watermark.identifier()) != Some(&watermark.declaration()) {
            return Err(invalid(format!(
                "undeclared watermark '{}'",
                watermark.identifier()
            )));
        }
        Ok(())
    }
}

/// Combines the latest values per identifier. Aligned inputs form separate
/// rounds, while unaligned inputs only emit changes in the combined value.
#[derive(Default)]
pub(crate) struct ChannelWatermarks {
    latest: [Option<WatermarkEvent>; 2],
    previous: Option<WatermarkEvent>,
    forward_aligned: bool,
}

impl ChannelWatermarks {
    pub fn update(
        &mut self,
        side: usize,
        watermark: WatermarkEvent,
        forward: bool,
    ) -> Result<Option<WatermarkEvent>> {
        if watermark.aligned() {
            if let Some(other) = self.latest[1 - side].take() {
                if watermark != other {
                    return Err(invalid("aligned watermarks must have equal values"));
                }
                return Ok((forward && self.forward_aligned).then_some(watermark));
            }
            self.forward_aligned = forward;
            self.latest[side] = Some(watermark);
            return Ok(None);
        }
        // Poll consumes this update. It must not participate in a later
        // combination just because the other input returns Peek.
        if !forward {
            return Ok(None);
        }
        self.latest[side] = Some(watermark.clone());
        let combined = match &self.latest[1 - side] {
            Some(other) => watermark.combine(other)?,
            None if watermark.wait_for_all() => return Ok(None),
            None => watermark,
        };
        if self.previous.as_ref() == Some(&combined) {
            return Ok(None);
        }
        self.previous = Some(combined.clone());
        Ok(Some(combined))
    }
}
