use super::message_body::{invalid, read_array};
use super::{JavaThrowable, MessageBody, MessageType, RequestFailure};
use crate::exceptions::KvStateException;
use crate::messages::{KvStateRequest, KvStateResponse};
use bytes::BufMut;
use rh_common_error::Result;
use tokio::io::{AsyncRead, AsyncReadExt};

pub const VERSION: i32 = 0x79a1b710;
const HEADER_LENGTH: usize = 8;
/// Bound each frame before allocating, using the workspace TCP transport limit.
/// Like the wire length, this excludes the four bytes of the length itself.
pub const MAX_FRAME_LENGTH: usize = flink_network::MAX_FRAME_SIZE;

/// Both hops use the same framing. The proxy-to-server hop uses
/// `Frame<KvStateInternalRequest>` instead of the default client request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame<Req = KvStateRequest, Resp = KvStateResponse> {
    Request { request_id: i64, request: Req },
    RequestResult { request_id: i64, response: Resp },
    RequestFailure(RequestFailure),
    ServerFailure(JavaThrowable),
}

impl<Req: MessageBody, Resp: MessageBody> Frame<Req, Resp> {
    pub(crate) fn request_failure(
        request_id: i64,
        exception: impl Into<KvStateException>,
    ) -> Result<Self> {
        Ok(Self::RequestFailure(RequestFailure::new(
            request_id,
            JavaThrowable::new(exception)?,
        )))
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        match self {
            Self::Request {
                request_id,
                request,
            } => MessageSerializer::serialize_request(*request_id, request),
            Self::RequestResult {
                request_id,
                response,
            } => MessageSerializer::serialize_response(*request_id, response),
            Self::RequestFailure(failure) => {
                MessageSerializer::serialize_request_failure(failure.request_id, &failure.cause)
            }
            Self::ServerFailure(cause) => MessageSerializer::serialize_server_failure(cause),
        }
    }
}

pub struct MessageSerializer;

impl MessageSerializer {
    pub fn serialize_request(request_id: i64, request: &impl MessageBody) -> Result<Vec<u8>> {
        Self::encode(MessageType::Request, Some(request_id), |out| {
            request.write_to(out)
        })
    }

    pub fn serialize_response(request_id: i64, response: &impl MessageBody) -> Result<Vec<u8>> {
        Self::encode(MessageType::RequestResult, Some(request_id), |out| {
            response.write_to(out)
        })
    }

    pub fn serialize_request_failure(request_id: i64, cause: &JavaThrowable) -> Result<Vec<u8>> {
        Self::encode(MessageType::RequestFailure, Some(request_id), |out| {
            out.extend_from_slice(cause.as_bytes());
            Ok(())
        })
    }

    pub fn serialize_server_failure(cause: &JavaThrowable) -> Result<Vec<u8>> {
        Self::encode(MessageType::ServerFailure, None, |out| {
            out.extend_from_slice(cause.as_bytes());
            Ok(())
        })
    }

    fn encode(
        kind: MessageType,
        request_id: Option<i64>,
        write_payload: impl FnOnce(&mut Vec<u8>) -> Result<()>,
    ) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(20);
        out.put_i32(0);
        out.put_i32(VERSION);
        out.put_i32(kind as i32);
        if let Some(id) = request_id {
            out.put_i64(id);
        }
        write_payload(&mut out)?;
        let len = out.len() - 4;
        if len > MAX_FRAME_LENGTH {
            return Err(invalid("queryable state frame exceeds size limit"));
        }
        out[..4].copy_from_slice(&(len as i32).to_be_bytes());
        Ok(out)
    }

    fn frame_length(length: i32) -> Result<usize> {
        if !(HEADER_LENGTH as i32..=MAX_FRAME_LENGTH as i32).contains(&length) {
            return Err(invalid(format!(
                "invalid queryable state frame length {length}"
            )));
        }
        Ok(length as usize)
    }

    /// Decode one complete length-prefixed frame.
    pub fn deserialize_frame<Req: MessageBody, Resp: MessageBody>(
        mut input: &[u8],
    ) -> Result<Frame<Req, Resp>> {
        let length = Self::frame_length(i32::from_be_bytes(read_array(&mut input)?))?;
        if input.len() != length {
            return Err(invalid("queryable state frame length mismatch"));
        }
        Self::decode_payload(input)
    }

    /// Read exactly one frame, leaving any following frames on the stream.
    pub async fn read_frame<Req: MessageBody, Resp: MessageBody>(
        reader: &mut (impl AsyncRead + Unpin),
    ) -> Result<Frame<Req, Resp>> {
        let length = Self::frame_length(reader.read_i32().await?)?;
        let mut payload = vec![0; length];
        reader.read_exact(&mut payload).await?;
        Self::decode_payload(&payload)
    }

    fn decode_payload<Req: MessageBody, Resp: MessageBody>(
        mut input: &[u8],
    ) -> Result<Frame<Req, Resp>> {
        let version = i32::from_be_bytes(read_array(&mut input)?);
        if version != VERSION {
            return Err(invalid(format!(
                "unexpected queryable state version {version:#x}"
            )));
        }
        let kind = MessageType::try_from(i32::from_be_bytes(read_array(&mut input)?))?;
        match kind {
            MessageType::Request => Ok(Frame::Request {
                request_id: i64::from_be_bytes(read_array(&mut input)?),
                request: Req::deserialize(input)?,
            }),
            MessageType::RequestResult => Ok(Frame::RequestResult {
                request_id: i64::from_be_bytes(read_array(&mut input)?),
                response: Resp::deserialize(input)?,
            }),
            MessageType::RequestFailure => Ok(Frame::RequestFailure(RequestFailure::new(
                i64::from_be_bytes(read_array(&mut input)?),
                JavaThrowable::deserialize(input)?,
            ))),
            MessageType::ServerFailure => {
                Ok(Frame::ServerFailure(JavaThrowable::deserialize(input)?))
            }
        }
    }
}
