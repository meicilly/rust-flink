use super::{
    functions::{BroadcastStateBootstrapFunction, StateBootstrapFunction},
    KeyedStateTransformation, StateBootstrapTransformation,
};
use flink_core::Serializer;

/// An input awaiting a bootstrap function or key selector.
pub struct OneInputStateTransformation<I> {
    input: I,
    max_parallelism: Option<i32>,
}

impl<I: IntoIterator> OneInputStateTransformation<I> {
    pub(super) fn new(input: I) -> Self {
        Self {
            input,
            max_parallelism: None,
        }
    }

    /// Override the writer's default number of key groups for this operator.
    pub fn set_max_parallelism(mut self, max_parallelism: i32) -> Self {
        self.max_parallelism = Some(max_parallelism);
        self
    }

    pub fn transform<'a>(
        self,
        function: impl StateBootstrapFunction<I::Item> + 'a,
    ) -> StateBootstrapTransformation<'a>
    where
        I: 'a,
    {
        StateBootstrapTransformation::new(self.max_parallelism, move |task| {
            task.run(self.input, function)
        })
    }

    pub fn transform_broadcast<'a>(
        self,
        function: impl BroadcastStateBootstrapFunction<I::Item> + 'a,
    ) -> StateBootstrapTransformation<'a>
    where
        I: 'a,
    {
        StateBootstrapTransformation::new(self.max_parallelism, move |task| {
            task.run_broadcast(self.input, function)
        })
    }

    /// Select keys with the job's key function and serializer.
    pub fn key_by<K, S: FnMut(&I::Item) -> K>(
        self,
        selector: S,
        key_serializer: Serializer<K>,
    ) -> KeyedStateTransformation<I, K, S> {
        KeyedStateTransformation {
            input: self.input,
            max_parallelism: self.max_parallelism,
            selector,
            key_serializer,
        }
    }
}
