//! Test peer that checks every framing boundary independently of the client.
use flink_yarn::ipc::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{timeout, Duration},
};

pub async fn listen() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    (listener, address)
}

pub fn identity() -> HrpcConfig {
    HrpcConfig {
        real_user: Some("proxy".into()),
        io_timeout: Duration::from_secs(3),
        ..HrpcConfig::simple("alice")
    }
}

async fn packet(stream: &mut TcpStream) -> Vec<u8> {
    let len = stream.read_u32().await.unwrap() as usize;
    assert!((1..=1024 * 1024).contains(&len));
    let mut buf = vec![0; len];
    stream.read_exact(&mut buf).await.unwrap();
    buf
}

fn take<M: ProtoMessage>(input: &mut &[u8]) -> M {
    let (value, len) = M::decode_delimited(input).unwrap();
    *input = &input[len..];
    value
}

fn header(buf: &mut &[u8]) -> RpcRequestHeaderProto {
    let header: RpcRequestHeaderProto = take(buf);
    assert_eq!(header.rpc_kind, Some(RpcKindProto::RpcProtocolBuffer));
    assert_eq!(header.rpc_op, Some(OperationProto::RpcFinalPacket));
    assert_eq!(header.client_id.len(), 16);
    header
}

pub struct Peer {
    pub stream: TcpStream,
    protocol: &'static str,
    client_id: Vec<u8>,
}

impl Peer {
    pub async fn accept(listener: TcpListener, protocol: &'static str) -> Self {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut preamble = [0; 7];
        stream.read_exact(&mut preamble).await.unwrap();
        assert_eq!(&preamble, b"hrpc\x09\x00\x00");
        let packet = packet(&mut stream).await;
        let mut buf = packet.as_slice();
        let context_header = header(&mut buf);
        assert_eq!(context_header.call_id, -3);
        assert_eq!(context_header.retry_count(), -1);
        let context: IpcConnectionContextProto = take(&mut buf);
        assert!(buf.is_empty());
        assert_eq!(context.protocol.as_deref(), Some(protocol));
        let user = context.user_info.unwrap();
        assert_eq!(user.effective_user.as_deref(), Some("alice"));
        assert_eq!(user.real_user.as_deref(), Some("proxy"));
        Self {
            stream,
            protocol,
            client_id: context_header.client_id,
        }
    }

    pub async fn receive<M: ProtoMessage>(&mut self, method: &str) -> (RpcRequestHeaderProto, M) {
        let packet = timeout(Duration::from_secs(4), packet(&mut self.stream))
            .await
            .unwrap();
        let mut buf = packet.as_slice();
        let rpc = header(&mut buf);
        assert_eq!(rpc.client_id, self.client_id);
        assert!(rpc.call_id >= 0);
        let engine: RequestHeaderProto = take(&mut buf);
        assert_eq!(engine.method_name, method);
        assert_eq!(engine.declaring_class_protocol_name, self.protocol);
        assert_eq!(engine.client_protocol_version, 1);
        let payload = take(&mut buf);
        assert!(buf.is_empty());
        (rpc, payload)
    }

    pub async fn call<M: ProtoMessage>(&mut self, id: i32, method: &str) -> M {
        let (header, request) = self.receive(method).await;
        assert_eq!(header.call_id, id);
        assert_eq!(header.retry_count, Some(0));
        request
    }

    pub async fn reply(&mut self, id: i32, response: &impl ProtoMessage) {
        let mut body = Vec::new();
        response.encode_delimited(&mut body);
        self.send(id, RpcStatusProto::Success, &body).await;
    }

    pub async fn send(&mut self, id: i32, status: RpcStatusProto, body: &[u8]) {
        let mut frame = Vec::new();
        let failed = status != RpcStatusProto::Success;
        RpcResponseHeaderProto {
            call_id: id as u32,
            status,
            server_ipc_version_num: Some(9),
            exception_class_name: failed
                .then(|| "org.apache.hadoop.yarn.exceptions.YarnException".into()),
            error_msg: failed.then(|| "scheduler refused request".into()),
            error_detail: match status {
                RpcStatusProto::Success => None,
                RpcStatusProto::Error => Some(RpcErrorCodeProto::ErrorApplication),
                RpcStatusProto::Fatal => Some(RpcErrorCodeProto::FatalUnauthorized),
            },
            client_id: Some(self.client_id.clone()),
            retry_count: Some(0),
        }
        .encode_delimited(&mut frame);
        frame.extend_from_slice(body);
        self.stream.write_u32(frame.len() as u32).await.unwrap();
        self.stream.write_all(&frame).await.unwrap();
    }

    pub async fn eof(&mut self) {
        let mut byte = [0];
        assert_eq!(
            timeout(Duration::from_secs(2), self.stream.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
}
