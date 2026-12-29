use super::{KvStateError, KvStateID, KvStateKey, KvStateRegistry};
use crate::client::state::KvStateSerializer;
use crate::exceptions::{UnknownKeyOrNamespaceException, UnknownKvStateIdException};
use crate::messages::{KvStateInternalRequest, KvStateResponse};
use crate::network::tcp_server::RequestHandler;
use crate::network::{BadRequestException, Frame};
use bytes::Bytes;
use std::{collections::BTreeMap, sync::Arc};

const SERVER_NAME: &str = "Queryable State Server";

/// Registry lookup for a state ID. Local callers may also select a map entry.
#[derive(Debug, Clone, Copy)]
pub struct KvStateReadRequest<'a> {
    pub kv_state_id: KvStateID,
    pub key: &'a KvStateKey,
    pub map_key: Option<&'a [u8]>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvStateReadResponse {
    /// A ValueState value or the requested MapState entry.
    Value(Bytes),
    /// A snapshot of all entries for one key and namespace.
    Map(BTreeMap<Bytes, Bytes>),
}

#[derive(Clone)]
pub struct KvStateServerHandler {
    registry: Arc<KvStateRegistry>,
}

impl KvStateServerHandler {
    pub fn new(registry: Arc<KvStateRegistry>) -> Self {
        Self { registry }
    }

    pub fn handle_request(
        &self,
        request: KvStateReadRequest<'_>,
    ) -> Result<KvStateReadResponse, KvStateError> {
        self.registry
            .query_by_id(request.kv_state_id, request.key, request.map_key)
    }
}

impl RequestHandler for KvStateServerHandler {
    type Request = KvStateInternalRequest;

    async fn handle(
        &self,
        request_id: i64,
        request: KvStateInternalRequest,
    ) -> rh_common_error::Result<Frame<KvStateInternalRequest>> {
        let bytes = Bytes::from(request.serialized_key_and_namespace);
        let Some((key, namespace)) = KvStateSerializer::split_serialized_key_and_namespace(&bytes)
        else {
            return Frame::request_failure(
                request_id,
                BadRequestException::new(SERVER_NAME, "missing key/namespace separator"),
            );
        };
        let key = KvStateKey {
            key: bytes.slice_ref(key),
            namespace: (!namespace.is_empty()).then(|| bytes.slice_ref(namespace)),
        };
        let result = self.handle_request(KvStateReadRequest {
            kv_state_id: request.kv_state_id,
            key: &key,
            map_key: None,
        });
        let content = match result {
            Ok(KvStateReadResponse::Value(value)) => value.to_vec(),
            Ok(KvStateReadResponse::Map(entries)) => {
                // MapState stores serialized components. Only the non-null flag
                // separates each key from its value, with no leading count.
                let mut content = Vec::new();
                for (key, value) in entries {
                    content.extend_from_slice(&key);
                    content.push(0);
                    content.extend_from_slice(&value);
                }
                content
            }
            Err(KvStateError::UnknownKvStateId(id)) => {
                return Frame::request_failure(
                    request_id,
                    UnknownKvStateIdException::new(SERVER_NAME, id),
                );
            }
            Err(KvStateError::UnknownKeyOrNamespace) => {
                return Frame::request_failure(
                    request_id,
                    UnknownKeyOrNamespaceException::new(SERVER_NAME),
                );
            }
            Err(error) => {
                return Frame::request_failure(
                    request_id,
                    BadRequestException::new(SERVER_NAME, &error.to_string()),
                );
            }
        };
        Ok(Frame::RequestResult {
            request_id,
            response: KvStateResponse::new(content),
        })
    }
}
