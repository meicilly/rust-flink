//! Point lookups over a persistent connection to a Flink queryable state proxy.

use super::state::{
    ImmutableStateFactory, KvStateSerializer, VoidNamespace, VoidNamespaceSerializer,
};
use crate::exceptions::KvStateException;
use crate::messages::{KvStateRequest, KvStateResponse};
use crate::network::{Frame, JavaThrowable, MessageSerializer, RequestFailure};
use flink_core::{JavaHashCode, JobID, TypeSerializer};
use rh_common_error::{ErrorCode, RhError};
use std::fmt;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpStream, ToSocketAddrs};

/// Local transport/serialization errors and the two distinct remote failures.
#[derive(Debug)]
pub enum QueryableStateError {
    Local(RhError),
    RequestFailure(RequestFailure),
    ServerFailure(JavaThrowable),
}

impl QueryableStateError {
    pub fn exception(&self) -> Option<&KvStateException> {
        match self {
            Self::Local(_) => None,
            Self::RequestFailure(failure) => Some(failure.cause.exception()),
            Self::ServerFailure(cause) => Some(cause.exception()),
        }
    }
}

impl fmt::Display for QueryableStateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(error) => error.fmt(f),
            Self::RequestFailure(failure) => failure.cause.exception().fmt(f),
            Self::ServerFailure(cause) => cause.exception().fmt(f),
        }
    }
}

impl std::error::Error for QueryableStateError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Local(error) => Some(error),
            Self::RequestFailure(failure) => Some(failure.cause.exception()),
            Self::ServerFailure(cause) => Some(cause.exception()),
        }
    }
}

impl From<RhError> for QueryableStateError {
    fn from(error: RhError) -> Self {
        Self::Local(error)
    }
}

/// One request is in flight at a time. Request IDs start at zero per connection.
#[derive(Debug)]
pub struct QueryableStateClient {
    stream: Option<TcpStream>,
    next_request_id: i64,
    void_namespace: VoidNamespaceSerializer,
}

impl QueryableStateClient {
    pub async fn connect(proxy: impl ToSocketAddrs) -> rh_common_error::Result<Self> {
        Ok(Self {
            stream: Some(TcpStream::connect(proxy).await?),
            next_request_id: 0,
            void_namespace: VoidNamespaceSerializer::EMPTY,
        })
    }

    /// Set the void namespace encoding for typed lookups. Select
    /// [`VoidNamespaceSerializer::JAVA`] to include Flink 2.0's padding byte.
    pub fn with_void_namespace_serializer(mut self, serializer: VoidNamespaceSerializer) -> Self {
        self.void_namespace = serializer;
        self
    }

    /// Query by the Java key hash and a complete serialized key/namespace pair.
    pub async fn get_kv_state(
        &mut self,
        job_id: JobID,
        queryable_state_name: impl Into<String>,
        key_hash_code: i32,
        serialized_key_and_namespace: impl Into<Vec<u8>>,
    ) -> Result<KvStateResponse, QueryableStateError> {
        let request = KvStateRequest::new(
            job_id,
            queryable_state_name,
            key_hash_code,
            serialized_key_and_namespace,
        );
        let id = self.next_request_id;
        let bytes = MessageSerializer::serialize_request(id, &request)?;
        // Take ownership across await points. Cancellation, I/O errors or a
        // protocol violation must not leave a partially consumed stream in use.
        let mut stream = self.stream.take().ok_or_else(|| {
            RhError::new(ErrorCode::Network, "queryable state connection is closed")
        })?;
        self.next_request_id = id.wrapping_add(1);
        stream.write_all(&bytes).await.map_err(RhError::from)?;
        let reply: Frame = MessageSerializer::read_frame(&mut stream).await?;
        let result = match reply {
            Frame::RequestResult {
                request_id,
                response,
            } if request_id == id => Ok(response),
            Frame::RequestFailure(failure) if failure.request_id == id => {
                Err(QueryableStateError::RequestFailure(failure))
            }
            Frame::ServerFailure(cause) => return Err(QueryableStateError::ServerFailure(cause)),
            Frame::Request { .. } => {
                return Err(
                    RhError::new(ErrorCode::Network, "unexpected request from state proxy").into(),
                )
            }
            _ => {
                return Err(RhError::new(
                    ErrorCode::Network,
                    format!("response ID does not match request {id}"),
                )
                .into())
            }
        };
        self.stream = Some(stream);
        result
    }

    /// Query the void namespace using the Java key hash and a Flink descriptor.
    /// Value, list, map, reducing and aggregating descriptors each return the
    /// corresponding immutable view. The queryable name may differ from the
    /// local descriptor's name.
    pub async fn get_state<K: JavaHashCode, D: ImmutableStateFactory>(
        &mut self,
        job_id: JobID,
        queryable_state_name: impl Into<String>,
        key: &K,
        key_serializer: &dyn TypeSerializer<K>,
        descriptor: &D,
    ) -> Result<D::State, QueryableStateError> {
        let bytes = KvStateSerializer::serialize_key_and_namespace(
            key,
            key_serializer,
            &VoidNamespace,
            &self.void_namespace,
        )?;
        let response = self
            .get_kv_state(job_id, queryable_state_name, key.java_hash_code(), bytes)
            .await?;
        Ok(descriptor.create_state(&response.content)?)
    }

    /// Close both ends by shutting down the writer and dropping the stream.
    pub async fn shutdown(&mut self) -> rh_common_error::Result<()> {
        if let Some(mut stream) = self.stream.take() {
            stream.shutdown().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exceptions::{UnknownKeyOrNamespaceException, UnknownLocationException};
    use flink_core::{
        IntSerializer, ListStateDescriptor, LongSerializer, StringSerializer, ValueStateDescriptor,
    };
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    async fn loopback() -> (QueryableStateClient, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, accepted) =
            tokio::join!(QueryableStateClient::connect(addr), listener.accept());
        (client.unwrap(), accepted.unwrap().0)
    }

    async fn read_request(peer: &mut TcpStream, expected_id: i64) -> KvStateRequest {
        let frame: Frame = MessageSerializer::read_frame(peer).await.unwrap();
        let Frame::Request {
            request_id,
            request,
        } = frame
        else {
            panic!("expected a request");
        };
        assert_eq!(request_id, expected_id);
        request
    }

    #[tokio::test]
    async fn typed_lookup_sends_java_hash_and_reads_fragmented_result_then_closes() {
        let (mut client, mut peer) = loopback().await;
        let job = JobID::from_parts(1, 2);
        let server = tokio::spawn(async move {
            let request = read_request(&mut peer, 0).await;
            assert_eq!(
                request,
                KvStateRequest::new(job, "hits", 3105, [3, b'a', b'b', 42])
            );
            let reply = MessageSerializer::serialize_response(
                0,
                &KvStateResponse::new(987i64.to_be_bytes()),
            )
            .unwrap();
            for chunk in reply.chunks(3) {
                peer.write_all(chunk).await.unwrap();
            }
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        });

        let value = ValueStateDescriptor::new("internal-name", Arc::new(LongSerializer));
        let state = client
            .get_state(job, "hits", &"ab".to_owned(), &StringSerializer, &value)
            .await
            .unwrap();
        assert_eq!(state.value(), &987);
        client.shutdown().await.unwrap();
        client.shutdown().await.unwrap();
        assert!(client.get_kv_state(job, "hits", 0, []).await.is_err());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn request_failure_preserves_connection_for_next_lookup() {
        let (client, mut peer) = loopback().await;
        let mut client = client.with_void_namespace_serializer(VoidNamespaceSerializer::JAVA);
        let job = JobID::from_parts(3, 4);
        let server = tokio::spawn(async move {
            let first = read_request(&mut peer, 0).await;
            assert_eq!(
                first,
                KvStateRequest::new(job, "list", -1, [255, 255, 255, 255, 42, 0])
            );
            let cause = JavaThrowable::new(UnknownKeyOrNamespaceException::new("task")).unwrap();
            peer.write_all(&MessageSerializer::serialize_request_failure(0, &cause).unwrap())
                .await
                .unwrap();

            let second = read_request(&mut peer, 1).await;
            assert_eq!(second.key_hash_code, 12);
            let list = KvStateResponse::new([0, 0, 0, 5, b',', 0, 0, 0, 8]);
            peer.write_all(&MessageSerializer::serialize_response(1, &list).unwrap())
                .await
                .unwrap();
        });
        let descriptor = ListStateDescriptor::new("items", Arc::new(IntSerializer));
        let err = client
            .get_state(job, "list", &-1, &IntSerializer, &descriptor)
            .await
            .unwrap_err();
        assert!(matches!(err, QueryableStateError::RequestFailure(_)));
        assert_eq!(
            err.exception(),
            Some(&UnknownKeyOrNamespaceException::new("task").into())
        );
        assert_eq!(
            err.to_string(),
            "task : No state for the specified key/namespace."
        );
        let result = client
            .get_state(job, "list", &12, &IntSerializer, &descriptor)
            .await
            .unwrap();
        assert_eq!(result.get(), &[5, 8]);
        client.shutdown().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn server_failure_returns_typed_exception_and_closes_connection() {
        let (mut client, mut peer) = loopback().await;
        let job = JobID::from_parts(5, 6);
        let server = tokio::spawn(async move {
            let request = read_request(&mut peer, 0).await;
            assert_eq!(request, KvStateRequest::new(job, "raw", -9, [99, 42, 7]));
            let cause =
                JavaThrowable::new(UnknownLocationException::new("state unavailable")).unwrap();
            peer.write_all(&MessageSerializer::serialize_server_failure(&cause).unwrap())
                .await
                .unwrap();
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        });
        let err = client
            .get_kv_state(job, "raw", -9, [99, 42, 7])
            .await
            .unwrap_err();
        assert!(matches!(err, QueryableStateError::ServerFailure(_)));
        assert_eq!(
            err.exception(),
            Some(&UnknownLocationException::new("state unavailable").into())
        );
        assert!(client
            .get_kv_state(job, "raw", -9, [99, 42, 7])
            .await
            .is_err());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn mismatched_response_ids_and_reversed_requests_are_protocol_errors() {
        let job = JobID::from_parts(5, 6);
        let cause = JavaThrowable::new(UnknownKeyOrNamespaceException::new("task")).unwrap();
        for reply in [
            MessageSerializer::serialize_response(1, &KvStateResponse::new([])).unwrap(),
            MessageSerializer::serialize_request_failure(1, &cause).unwrap(),
            MessageSerializer::serialize_request(0, &KvStateRequest::new(job, "", 0, [])).unwrap(),
        ] {
            let (mut client, mut peer) = loopback().await;
            let server = tokio::spawn(async move {
                read_request(&mut peer, 0).await;
                peer.write_all(&reply).await.unwrap();
            });
            let err = client.get_kv_state(job, "", 0, []).await.unwrap_err();
            assert!(matches!(err, QueryableStateError::Local(e) if e.code() == ErrorCode::Network));
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn cancellation_cannot_reuse_a_stream_with_an_outstanding_reply() {
        let (mut client, mut peer) = loopback().await;
        let job = JobID::from_parts(7, 8);
        tokio::select! {
            _ = read_request(&mut peer, 0) => {}
            _ = client.get_kv_state(job, "pending", 0, []) => panic!("no reply was sent"),
        }
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        assert!(client.get_kv_state(job, "pending", 0, []).await.is_err());
    }
}
