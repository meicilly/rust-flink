use super::state_bootstrap_function::processing_time;
use crate::api::output::operators::lazy_timer_service::{LazyTimerService, Timers};
use flink_state::{DefaultOperatorStateBackend, HashMapKeyedStateBackend};
use rh_common_error::Result;

/// The task selects the record's key before calling the function. Use
/// [`flink_state::KeyedStateBackend`] with [`Self::keyed_state`] to open
/// typed, namespaced state views. Cached views follow the current key.
pub struct KeyedStateBootstrapContext<'a, K> {
    pub(crate) key: &'a K,
    pub(crate) keyed: &'a mut HashMapKeyedStateBackend<K>,
    pub(crate) operator: &'a mut DefaultOperatorStateBackend,
    pub(crate) timers: &'a mut Timers,
}

impl<K> KeyedStateBootstrapContext<'_, K> {
    pub fn get_current_key(&self) -> &K {
        self.key
    }

    pub fn keyed_state(&mut self) -> &mut HashMapKeyedStateBackend<K> {
        self.keyed
    }

    pub fn operator_state(&mut self) -> &mut DefaultOperatorStateBackend {
        self.operator
    }

    /// Timers use the streaming runtime's Serde key encoding and are saved in
    /// its operator state, independently of the keyed backend's serializers.
    pub fn timer_service(&mut self) -> LazyTimerService<'_, K> {
        LazyTimerService {
            key: self.key,
            timers: self.timers,
        }
    }

    /// Milliseconds since the Unix epoch.
    pub fn current_processing_time(&self) -> i64 {
        processing_time()
    }
}

/// Writes managed keyed and operator state for each selected key.
pub trait KeyedStateBootstrapFunction<K, In> {
    fn open(&mut self) -> Result<()> {
        Ok(())
    }

    fn process_element(
        &mut self,
        value: In,
        ctx: &mut KeyedStateBootstrapContext<'_, K>,
    ) -> Result<()>;

    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

impl<K, In, F> KeyedStateBootstrapFunction<K, In> for F
where
    F: FnMut(In, &mut KeyedStateBootstrapContext<'_, K>) -> Result<()>,
{
    fn process_element(
        &mut self,
        value: In,
        ctx: &mut KeyedStateBootstrapContext<'_, K>,
    ) -> Result<()> {
        self(value, ctx)
    }
}
