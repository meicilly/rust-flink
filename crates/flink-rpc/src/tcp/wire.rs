//! Each frame starts with its body length (u32). All integers are big-endian.
//! Requests contain a u64 id, length-prefixed address, method and token, then
//! the payload. An empty method is a handshake. A u32::MAX token length means
//! absent, so even a present zero-length token is distinguishable.
//! Responses contain a u64 id, u8 status, length-prefixed message and payload.
use rh_common_error::{ErrorCode, Result, RhError};
use tokio::io::{AsyncRead, AsyncReadExt};

pub(crate) const MAX_FRAME_SIZE: usize = 8 * 1024 * 1024;

// Status zero is success. Assign stable wire values independent of Rust's
// enum layout. Only append to this table.
const ERRORS: &[ErrorCode] = &[
    ErrorCode::Network,
    ErrorCode::Rpc,
    ErrorCode::State,
    ErrorCode::Checkpoint,
    ErrorCode::Serialization,
    ErrorCode::Io,
    ErrorCode::Fencing,
    ErrorCode::Backpressure,
    ErrorCode::Cancelled,
    ErrorCode::Config,
    ErrorCode::Internal,
];

fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

fn check_size(size: usize) -> Result<()> {
    if size > MAX_FRAME_SIZE {
        return Err(invalid("RPC frame exceeds size limit"));
    }
    Ok(())
}

async fn read_frame(reader: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
    let size = reader.read_u32().await? as usize;
    check_size(size)?;
    let mut frame = vec![0; size];
    reader.read_exact(&mut frame).await?;
    Ok(frame)
}

fn frame(size: usize) -> Result<Vec<u8>> {
    check_size(size)?;
    let mut bytes = Vec::with_capacity(4 + size);
    bytes.extend_from_slice(&(size as u32).to_be_bytes());
    Ok(bytes)
}

fn put_bytes(frame: &mut Vec<u8>, value: &[u8]) {
    frame.extend_from_slice(&(value.len() as u32).to_be_bytes());
    frame.extend_from_slice(value);
}

fn take(bytes: &mut &[u8], size: u32) -> Result<Vec<u8>> {
    let (field, rest) = bytes
        .split_at_checked(size as usize)
        .ok_or_else(|| invalid("truncated RPC field"))?;
    *bytes = rest;
    Ok(field.to_vec())
}

async fn string(bytes: &mut &[u8]) -> Result<String> {
    let len = bytes.read_u32().await?;
    String::from_utf8(take(bytes, len)?).map_err(|_| invalid("invalid UTF-8 in RPC frame"))
}

pub(crate) struct Request {
    pub request_id: u64,
    pub address: String,
    pub method: String,
    pub fencing_token: Option<Vec<u8>>,
    pub payload: Vec<u8>,
}

impl Request {
    pub async fn read(reader: &mut (impl AsyncRead + Unpin)) -> Result<Self> {
        let frame = read_frame(reader).await?;
        let mut bytes = frame.as_slice();
        let request_id = bytes.read_u64().await?;
        let address = string(&mut bytes).await?;
        let method = string(&mut bytes).await?;
        let fencing_token = match bytes.read_u32().await? {
            u32::MAX => None,
            n => Some(take(&mut bytes, n)?),
        };
        Ok(Self {
            request_id,
            address,
            method,
            fencing_token,
            payload: bytes.to_vec(),
        })
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let size = 8
            + 3 * 4
            + self.address.len()
            + self.method.len()
            + self.fencing_token.as_ref().map_or(0, Vec::len)
            + self.payload.len();
        let mut bytes = frame(size)?;
        bytes.extend_from_slice(&self.request_id.to_be_bytes());
        put_bytes(&mut bytes, self.address.as_bytes());
        put_bytes(&mut bytes, self.method.as_bytes());
        match &self.fencing_token {
            Some(token) => put_bytes(&mut bytes, token),
            None => bytes.extend_from_slice(&u32::MAX.to_be_bytes()),
        }
        bytes.extend_from_slice(&self.payload);
        Ok(bytes)
    }
}

pub(crate) struct Response {
    pub request_id: u64,
    pub result: Result<Vec<u8>>,
}

impl Response {
    pub async fn read(reader: &mut (impl AsyncRead + Unpin)) -> Result<Self> {
        let frame = read_frame(reader).await?;
        let mut bytes = frame.as_slice();
        let request_id = bytes.read_u64().await?;
        let status = bytes.read_u8().await?;
        let message = string(&mut bytes).await?;
        let result = if status == 0 {
            Ok(bytes.to_vec())
        } else {
            let code = ERRORS
                .get(status as usize - 1)
                .ok_or_else(|| invalid("unknown RPC error code"))?;
            Err(RhError::new(*code, message))
        };
        Ok(Self { request_id, result })
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let (status, message, payload) = match &self.result {
            Ok(payload) => (0, "", payload.as_slice()),
            Err(error) => {
                let index = ERRORS
                    .iter()
                    .position(|&code| code == error.code)
                    .ok_or_else(|| invalid("unknown RPC error code"))?;
                (index as u8 + 1, error.message.as_str(), &[][..])
            }
        };
        let mut bytes = frame(8 + 1 + 4 + message.len() + payload.len())?;
        bytes.extend_from_slice(&self.request_id.to_be_bytes());
        bytes.push(status);
        put_bytes(&mut bytes, message.as_bytes());
        bytes.extend_from_slice(payload);
        Ok(bytes)
    }
}
