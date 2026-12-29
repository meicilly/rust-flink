//! Typed V2 views. Submit eagerly so the controller can drain a batch before
//! the caller starts polling the returned futures.
use flink_core::{
    AppendingState, AppendingStateV2, ListState, ListStateV2, MapState, MapStateV2, Serializer,
    State, StateFuture, StateItems, StateIterator, StateV2, ValueState, ValueStateV2,
};
use flink_state::{
    oneshot,
    storage::{
        deserialize, pack_entries, pack_list, serialize, unpack_entries, unpack_list, Accumulator,
    },
    Bytes, RecordContext, StateRequest, StateRequestHandler,
    StateRequestType::{self, *},
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::{Arc, Mutex};

type Reply = Option<Bytes>;

fn error(message: &str) -> RhError {
    RhError::new(ErrorCode::State, message)
}

pub(crate) struct Binding<K> {
    pub handler: Option<Arc<dyn StateRequestHandler<K>>>,
    pub context: Option<Arc<RecordContext<K>>>,
}

pub(crate) struct View<K> {
    pub binding: Arc<Mutex<Binding<K>>>,
    pub name: String,
    pub namespace: Bytes,
}

// Capture both the key and its namespace once, including for the second
// request in an asynchronous accumulator read/modify/write.
struct Target<K> {
    handler: Arc<dyn StateRequestHandler<K>>,
    context: Arc<RecordContext<K>>,
    name: String,
    namespace: Bytes,
}

impl<K> Target<K> {
    fn submit(&self, op: StateRequestType, payload: Reply) -> Result<StateFuture<Reply>> {
        let (mut request, response) =
            StateRequest::new(self.context.clone(), Some(self.name.clone()), op, payload);
        request.namespace = Some(self.namespace.clone());
        self.handler.handle_request(request)?;
        Ok(response)
    }

    fn sync(&self, op: StateRequestType, payload: Reply) -> Result<Reply> {
        let (completion, mut response) = oneshot::channel();
        self.handler.handle_request_sync(StateRequest {
            state_id: Some(self.name.clone()),
            context: self.context.clone(),
            namespace: Some(self.namespace.clone()),
            request_type: op,
            payload,
            sync: true,
            completion,
        })?;
        // A synchronous handler completes before returning. Never block a
        // Tokio worker waiting for the mailbox that is currently calling us.
        response
            .try_recv()
            .map_err(|_| error("synchronous state request did not complete"))?
    }
}

impl<K> View<K> {
    fn target(&self) -> Result<Target<K>> {
        let binding = self
            .binding
            .lock()
            .map_err(|_| error("ForSt context lock poisoned"))?;
        let handler = binding
            .handler
            .clone()
            .ok_or_else(|| error("no state request handler"))?;
        let context = binding
            .context
            .clone()
            .ok_or_else(|| error("no current record"))?;
        let namespace = context
            .namespace(&self.name)
            .unwrap_or_else(|| self.namespace.clone());
        Ok(Target {
            handler,
            context,
            name: self.name.clone(),
            namespace,
        })
    }

    fn sync(&self, op: StateRequestType, payload: Reply) -> Result<Reply> {
        self.target()?.sync(op, payload)
    }

    fn request<T: Send + 'static>(
        &self,
        op: StateRequestType,
        payload: Result<Reply>,
        decode: impl FnOnce(Reply) -> Result<T> + Send + 'static,
    ) -> StateFuture<T> {
        let response = payload.and_then(|data| self.target()?.submit(op, data));
        Box::pin(async move { decode(response?.await?) })
    }

    fn write(&self, op: StateRequestType, payload: Result<Bytes>) -> StateFuture<()> {
        self.request(op, payload.map(Some), |_| Ok(()))
    }
}

pub(crate) struct LocalState<K, S>(pub View<K>, pub S);

impl<K: Send + Sync, S: Send + Sync> State for LocalState<K, S> {
    fn clear(&self) -> Result<()> {
        self.0.sync(Clear, None).map(drop)
    }
}

impl<K: Send + Sync, S: Send + Sync> StateV2 for LocalState<K, S> {
    fn async_clear(&self) -> StateFuture<()> {
        self.0.request(Clear, Ok(None), |_| Ok(()))
    }
}

fn optional<T>(serializer: &Serializer<T>, reply: Reply) -> Result<Option<T>> {
    reply
        .map(|bytes| deserialize(serializer, &bytes))
        .transpose()
}

fn boolean(reply: Reply) -> Result<bool> {
    match reply.as_deref() {
        Some([0]) => Ok(false),
        Some([1]) => Ok(true),
        _ => Err(error("invalid boolean state reply")),
    }
}

impl<K: Send + Sync, T> ValueState<T> for LocalState<K, Serializer<T>> {
    fn value(&self) -> Result<Option<T>> {
        optional(&self.1, self.0.sync(ValueGet, None)?)
    }

    fn update(&self, value: T) -> Result<()> {
        self.0
            .sync(ValueUpdate, Some(serialize(&self.1, &value)?))
            .map(drop)
    }
}

impl<K: Send + Sync, T: Send + 'static> ValueStateV2<T> for LocalState<K, Serializer<T>> {
    fn async_value(&self) -> StateFuture<Option<T>> {
        let serializer = self.1.clone();
        self.0.request(ValueGet, Ok(None), move |reply| {
            optional(&serializer, reply)
        })
    }

    fn async_update(&self, value: T) -> StateFuture<()> {
        self.0.write(ValueUpdate, serialize(&self.1, &value))
    }
}

struct Items<T>(Vec<T>);

fn items<T: Send + 'static>(values: Vec<T>) -> StateItems<T> {
    Box::new(Items(values))
}

impl<T: Send + 'static> StateIterator<T> for Items<T> {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn on_next(
        self: Box<Self>,
        mut action: Box<dyn FnMut(T) -> StateFuture<()> + Send>,
    ) -> StateFuture<()> {
        Box::pin(async move {
            for value in self.0 {
                action(value).await?;
            }
            Ok(())
        })
    }
}

fn encode_list<T>(serializer: &Serializer<T>, values: &[T]) -> Result<Bytes> {
    let encoded = values
        .iter()
        .map(|v| serialize(serializer, v))
        .collect::<Result<Vec<_>>>()?;
    pack_list(encoded.iter())
}

fn decode_list<T>(serializer: &Serializer<T>, reply: Reply) -> Result<Vec<T>> {
    let Some(bytes) = reply else {
        return Ok(Vec::new());
    };
    unpack_list(&bytes)?
        .iter()
        .map(|v| deserialize(serializer, v))
        .collect()
}

impl<K: Send + Sync, T> ListState<T> for LocalState<K, Serializer<T>> {
    fn get(&self) -> Result<Vec<T>> {
        decode_list(&self.1, self.0.sync(ListGet, None)?)
    }

    fn add(&self, value: T) -> Result<()> {
        self.0
            .sync(ListAdd, Some(serialize(&self.1, &value)?))
            .map(drop)
    }

    fn update(&self, values: Vec<T>) -> Result<()> {
        self.0
            .sync(ListUpdate, Some(encode_list(&self.1, &values)?))
            .map(drop)
    }

    fn add_all(&self, values: Vec<T>) -> Result<()> {
        self.0
            .sync(ListAddAll, Some(encode_list(&self.1, &values)?))
            .map(drop)
    }
}

impl<K: Send + Sync, T: Send + 'static> ListStateV2<T> for LocalState<K, Serializer<T>> {
    fn async_get(&self) -> StateFuture<StateItems<T>> {
        let serializer = self.1.clone();
        self.0.request(ListGet, Ok(None), move |reply| {
            decode_list(&serializer, reply).map(items)
        })
    }

    fn async_add(&self, value: T) -> StateFuture<()> {
        self.0.write(ListAdd, serialize(&self.1, &value))
    }

    fn async_update(&self, values: Vec<T>) -> StateFuture<()> {
        self.0.write(ListUpdate, encode_list(&self.1, &values))
    }

    fn async_add_all(&self, values: Vec<T>) -> StateFuture<()> {
        self.0.write(ListAddAll, encode_list(&self.1, &values))
    }
}

pub(crate) struct MapCodec<M, V> {
    pub key: Serializer<M>,
    pub value: Serializer<V>,
}

impl<M, V> MapCodec<M, V> {
    fn encode(&self, entries: &[(M, V)]) -> Result<Bytes> {
        let encoded = entries
            .iter()
            .map(|(k, v)| Ok((serialize(&self.key, k)?, serialize(&self.value, v)?)))
            .collect::<Result<Vec<_>>>()?;
        pack_entries(encoded.iter().map(|(k, v)| (k, v)))
    }

    fn decode(&self, reply: Reply) -> Result<Vec<(M, V)>> {
        let Some(bytes) = reply else {
            return Ok(Vec::new());
        };
        unpack_entries(&bytes)?
            .iter()
            .map(|(k, v)| Ok((deserialize(&self.key, k)?, deserialize(&self.value, v)?)))
            .collect()
    }
}

impl<K: Send + Sync, M, V> MapState<M, V> for LocalState<K, MapCodec<M, V>> {
    fn get(&self, key: &M) -> Result<Option<V>> {
        optional(
            &self.1.value,
            self.0.sync(MapGet, Some(serialize(&self.1.key, key)?))?,
        )
    }

    fn put(&self, key: M, value: V) -> Result<()> {
        self.0
            .sync(MapPut, Some(self.1.encode(&[(key, value)])?))
            .map(drop)
    }

    fn put_all(&self, entries: Vec<(M, V)>) -> Result<()> {
        self.0
            .sync(MapPutAll, Some(self.1.encode(&entries)?))
            .map(drop)
    }

    fn remove(&self, key: &M) -> Result<()> {
        self.0
            .sync(MapRemove, Some(serialize(&self.1.key, key)?))
            .map(drop)
    }

    fn contains(&self, key: &M) -> Result<bool> {
        boolean(
            self.0
                .sync(MapContains, Some(serialize(&self.1.key, key)?))?,
        )
    }

    fn entries(&self) -> Result<Vec<(M, V)>> {
        self.1.decode(self.0.sync(MapIter, None)?)
    }

    fn keys(&self) -> Result<Vec<M>> {
        decode_list(&self.1.key, self.0.sync(MapIterKey, None)?)
    }

    fn values(&self) -> Result<Vec<V>> {
        decode_list(&self.1.value, self.0.sync(MapIterValue, None)?)
    }

    fn is_empty(&self) -> Result<bool> {
        boolean(self.0.sync(MapIsEmpty, None)?)
    }
}

impl<K: Send + Sync, M: Send + 'static, V: Send + 'static> MapStateV2<M, V>
    for LocalState<K, MapCodec<M, V>>
{
    fn async_get(&self, key: M) -> StateFuture<Option<V>> {
        let value = self.1.value.clone();
        self.0.request(
            MapGet,
            serialize(&self.1.key, &key).map(Some),
            move |reply| optional(&value, reply),
        )
    }

    fn async_put(&self, key: M, value: V) -> StateFuture<()> {
        self.0.write(MapPut, self.1.encode(&[(key, value)]))
    }

    fn async_put_all(&self, entries: Vec<(M, V)>) -> StateFuture<()> {
        self.0.write(MapPutAll, self.1.encode(&entries))
    }

    fn async_remove(&self, key: M) -> StateFuture<()> {
        self.0.write(MapRemove, serialize(&self.1.key, &key))
    }

    fn async_contains(&self, key: M) -> StateFuture<bool> {
        self.0
            .request(MapContains, serialize(&self.1.key, &key).map(Some), boolean)
    }

    fn async_entries(&self) -> StateFuture<StateItems<(M, V)>> {
        let codec = MapCodec {
            key: self.1.key.clone(),
            value: self.1.value.clone(),
        };
        self.0.request(MapIter, Ok(None), move |reply| {
            codec.decode(reply).map(items)
        })
    }

    fn async_keys(&self) -> StateFuture<StateItems<M>> {
        let key = self.1.key.clone();
        self.0.request(MapIterKey, Ok(None), move |reply| {
            decode_list(&key, reply).map(items)
        })
    }

    fn async_values(&self) -> StateFuture<StateItems<V>> {
        let value = self.1.value.clone();
        self.0.request(MapIterValue, Ok(None), move |reply| {
            decode_list(&value, reply).map(items)
        })
    }

    fn async_is_empty(&self) -> StateFuture<bool> {
        self.0.request(MapIsEmpty, Ok(None), boolean)
    }
}

pub(crate) struct AppendCodec<I, O> {
    pub accumulator: Accumulator<I, O>,
    pub get: StateRequestType,
    pub add: StateRequestType,
}

impl<K: Send + Sync, I, O> AppendingState<I, O> for LocalState<K, AppendCodec<I, O>> {
    fn get(&self) -> Result<Option<O>> {
        self.0
            .sync(self.1.get, None)?
            .map(|v| (self.1.accumulator.result)(&v))
            .transpose()
    }

    fn add(&self, value: I) -> Result<()> {
        let target = self.0.target()?;
        let current = target.sync(self.1.get, None)?;
        let updated = (self.1.accumulator.add)(current.as_deref(), value)?;
        target.sync(self.1.add, Some(updated)).map(drop)
    }
}

impl<K: Send + Sync + 'static, I: Send + 'static, O: Send + 'static> AppendingStateV2<I, O>
    for LocalState<K, AppendCodec<I, O>>
{
    fn async_get(&self) -> StateFuture<Option<O>> {
        let project = self.1.accumulator.result.clone();
        self.0.request(self.1.get, Ok(None), move |reply| {
            reply.map(|v| project(&v)).transpose()
        })
    }

    fn async_add(&self, value: I) -> StateFuture<()> {
        // As in Flink's AbstractAggregatingState, only the accumulator has
        // a serializer. The user function runs between the two requests.
        let pending = self.0.target().and_then(|target| {
            let response = target.submit(self.1.get, None)?;
            Ok((target, response))
        });
        let add = self.1.accumulator.add.clone();
        let op = self.1.add;
        Box::pin(async move {
            let (target, response) = pending?;
            let current = response.await?;
            let updated = add(current.as_deref(), value)?;
            target.submit(op, Some(updated))?.await.map(drop)
        })
    }
}
