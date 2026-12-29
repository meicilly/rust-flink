//! Hadoop Common RPC, ProtobufRpcEngine and IPC connection headers.
use super::schema::{enumeration, message, Sint32};

enumeration! {
    /// Serialization selected for a Hadoop RPC.
    pub enum RpcKindProto {
        RpcBuiltin = 0 (RPC_BUILTIN),
        RpcWritable = 1 (RPC_WRITABLE),
        RpcProtocolBuffer = 2 (RPC_PROTOCOL_BUFFER),
    }
}

enumeration! {
    /// Packet operation from `RpcRequestHeaderProto`.
    pub enum OperationProto {
        RpcFinalPacket = 0 (RPC_FINAL_PACKET),
        RpcContinuationPacket = 1 (RPC_CONTINUATION_PACKET),
        RpcCloseConnection = 2 (RPC_CLOSE_CONNECTION),
    }
}

message! {
    /// Per-call header preceding the RPC engine's own request header.
    #[derive(Debug, Eq)]
    pub struct RpcRequestHeaderProto {
        /// RPC engine.
        1 optional rpc_kind: RpcKindProto,
        /// Operation for this packet.
        2 optional rpc_op: OperationProto,
        /// Sequence number or negative IPC control call ID.
        3 required call_id: i32 as Sint32,
        /// Opaque client identifier, shared across calls.
        4 required client_id: Vec<u8>,
        /// Explicit retry count, if supplied by the caller.
        5 optional retry_count: i32 as Sint32,
    }
}

impl RpcRequestHeaderProto {
    /// Return Hadoop's retry count, defaulting to -1 when absent.
    pub fn retry_count(&self) -> i32 {
        self.retry_count.unwrap_or(-1)
    }
}

enumeration! {
    /// RPC outcome. A fatal response also ends the connection.
    pub enum RpcStatusProto {
        Success = 0 (SUCCESS),
        Error = 1 (ERROR),
        Fatal = 2 (FATAL),
    }
}

enumeration! {
    /// Application, server and connection errors from Hadoop's `RpcHeader.proto`.
    pub enum RpcErrorCodeProto {
        ErrorApplication = 1 (ERROR_APPLICATION),
        ErrorNoSuchMethod = 2 (ERROR_NO_SUCH_METHOD),
        ErrorNoSuchProtocol = 3 (ERROR_NO_SUCH_PROTOCOL),
        ErrorRpcServer = 4 (ERROR_RPC_SERVER),
        ErrorSerializingResponse = 5 (ERROR_SERIALIZING_RESPONSE),
        ErrorRpcVersionMismatch = 6 (ERROR_RPC_VERSION_MISMATCH),
        FatalUnknown = 10 (FATAL_UNKNOWN),
        FatalUnsupportedSerialization = 11 (FATAL_UNSUPPORTED_SERIALIZATION),
        FatalInvalidRpcHeader = 12 (FATAL_INVALID_RPC_HEADER),
        FatalDeserializingRequest = 13 (FATAL_DESERIALIZING_REQUEST),
        FatalVersionMismatch = 14 (FATAL_VERSION_MISMATCH),
        FatalUnauthorized = 15 (FATAL_UNAUTHORIZED),
    }
}

message! {
    /// Hadoop response header, including optional remote exception details.
    #[derive(Debug, Eq)]
    pub struct RpcResponseHeaderProto {
        /// Request call ID echoed as an unsigned integer.
        1 required call_id: u32,
        /// Outcome of this call.
        2 required status: RpcStatusProto,
        /// Server's IPC protocol version.
        3 optional server_ipc_version_num: u32,
        /// Fully qualified class of the remote exception.
        4 optional exception_class_name: String,
        /// Error text from the server.
        5 optional error_msg: String,
        /// Specific RPC failure code.
        6 optional error_detail: RpcErrorCodeProto,
        /// Client identifier echoed by the server.
        7 optional client_id: Vec<u8>,
        /// Retry count echoed by the server.
        8 optional retry_count: i32 as Sint32,
    }
}

impl RpcResponseHeaderProto {
    /// Return Hadoop's retry count, defaulting to -1 when absent.
    pub fn retry_count(&self) -> i32 {
        self.retry_count.unwrap_or(-1)
    }
}

message! {
    /// Protocol and method selection for ProtobufRpcEngine.
    #[derive(Debug, Eq)]
    pub struct RequestHeaderProto {
        /// Java RPC method name.
        1 required method_name: String,
        /// Protocol declaring this method.
        2 required declaring_class_protocol_name: String,
        /// Protocol version implemented by the client.
        3 required client_protocol_version: u64,
    }
}

message! {
    /// Effective and optional proxy identity associated with the connection.
    #[derive(Debug, Eq)]
    pub struct UserInformationProto {
        /// Identity on whose behalf operations run.
        1 optional effective_user: String,
        /// Authenticated identity when using a proxy user.
        2 optional real_user: String,
    }
}

message! {
    /// Connection context sent once during Hadoop IPC setup.
    #[derive(Debug, Eq)]
    pub struct IpcConnectionContextProto {
        /// User identities supplied by this connection.
        2 optional user_info: UserInformationProto,
        /// Java protocol name.
        3 optional protocol: String,
    }
}
