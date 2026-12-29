use super::kv_state_client_proxy_impl::LocationOracles;
use super::{KvStateClientProxyImpl, KvStateLocation};
use crate::client::state::KvStateSerializer;
use crate::exceptions::UnknownLocationException;
use crate::messages::{KvStateInternalRequest, KvStateRequest};
use crate::network::tcp_server::RequestHandler;
use crate::network::{BadRequestException, Frame, MessageSerializer, RequestFailure};
use crate::server::KvStateError;
use rh_common_error::Result;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

const PROXY_NAME: &str = "Queryable State Proxy Server";

#[derive(Clone)]
pub struct KvStateClientProxyHandler {
    oracles: Arc<LocationOracles>,
}

impl KvStateClientProxyHandler {
    pub fn new(proxy: &KvStateClientProxyImpl) -> Self {
        Self {
            oracles: proxy.oracles.clone(),
        }
    }

    /// Each lookup owns its upstream socket. Client request IDs are scoped to
    /// their connection and can safely be reused on other connections.
    async fn forward(
        location: KvStateLocation,
        request_id: i64,
        serialized_key_and_namespace: Vec<u8>,
    ) -> Result<Frame<KvStateInternalRequest>> {
        let request =
            KvStateInternalRequest::new(location.kv_state_id, serialized_key_and_namespace);
        let mut stream = TcpStream::connect(location.server_address).await?;
        let bytes = MessageSerializer::serialize_request(request_id, &request)?;
        stream.write_all(&bytes).await?;
        MessageSerializer::read_frame(&mut stream).await
    }
}

impl RequestHandler for KvStateClientProxyHandler {
    type Request = KvStateRequest;

    async fn handle(&self, request_id: i64, request: KvStateRequest) -> Result<Frame> {
        let Some((key, _)) = KvStateSerializer::split_serialized_key_and_namespace(
            &request.serialized_key_and_namespace,
        ) else {
            return Frame::request_failure(
                request_id,
                BadRequestException::new(PROXY_NAME, "missing key/namespace separator"),
            );
        };
        let location = self
            .oracles
            .get(request.job_id)
            .and_then(|oracle| oracle(request.job_id, &request.state_name, key));
        let Some(location) = location else {
            let error = KvStateError::UnknownLocation(request.job_id, request.state_name);
            return Frame::request_failure(
                request_id,
                UnknownLocationException::new(error.to_string()),
            );
        };

        match Self::forward(location, request_id, request.serialized_key_and_namespace).await {
            Ok(Frame::RequestResult {
                request_id: id,
                response,
            }) if id == request_id => Ok(Frame::RequestResult {
                request_id,
                response,
            }),
            Ok(Frame::RequestFailure(failure)) if failure.request_id == request_id => {
                Ok(Frame::RequestFailure(failure))
            }
            Ok(Frame::ServerFailure(cause)) => Ok(Frame::RequestFailure(RequestFailure::new(
                request_id, cause,
            ))),
            Ok(_) => Frame::request_failure(
                request_id,
                BadRequestException::new(
                    PROXY_NAME,
                    "unexpected state server response or request ID",
                ),
            ),
            Err(error) => {
                let server = KvStateError::UnknownServer(location.server_address);
                Frame::request_failure(
                    request_id,
                    UnknownLocationException::new(format!("{server}: {error}")),
                )
            }
        }
    }
}
