use super::*;
use crate::exceptions::*;
use crate::messages::*;
use crate::network::BadRequestException;
use flink_core::JobID;
use rh_common_error::{ErrorCode, Result};

// OpenJDK 17 ObjectOutputStream output for the Flink 2.0.0 exception
// new UnknownKeyOrNamespaceException("tm") with an empty stack trace.
const JAVA_EXCEPTION: &[u8] = b"\
    \xac\xed\x00\x05sr\x00Iorg.apache.flink.queryablestate.exceptions.UnknownKeyOrNamespaceExc\
    eption\x00\x00\x00\x00\x00\x00\x00\x01\x02\x00\x00xr\x00;org.apache.flink.queryablestate.n\
    etwork.BadRequestException/\xff\xedL\xacI\x9c\x07\x02\x00\x00xr\x00\x13java.lang.Exception\
    \xd0\xfd\x1f>\x1a;\x1c\xc4\x02\x00\x00xr\x00\x13java.lang.Throwable\xd5\xc65'9w\xb8\xcb\
    \x03\x00\x04L\x00\x05causet\x00\x15Ljava/lang/Throwable;L\x00\x0ddetailMessaget\x00\x12Lja\
    va/lang/String;[\x00\x0astackTracet\x00\x1e[Ljava/lang/StackTraceElement;L\x00\x14suppress\
    edExceptionst\x00\x10Ljava/util/List;xpq\x00~\x00\x08t\x00.tm\x20:\x20No\x20state\x20for\
    \x20the\x20specified\x20key/namespace.ur\x00\x1e[Ljava.lang.StackTraceElement;\x02F*<<\xfd\
    \x229\x02\x00\x00xp\x00\x00\x00\x00sr\x00\x1fjava.util.Collections$EmptyListz\xb8\x17\xb4<\
    \xa7\x9e\xde\x02\x00\x00xpx";

// The same stream's StackTraceElement[] content for Task.lookup(Task.java:73)
// and Task.read(Task.java:42), including the JDK's object references.
const JAVA_STACK: &[u8] = b"\
    \x00\x00\x00\x02sr\x00\x1bjava.lang.StackTraceElementa\x09\xc5\x9a&6\xdd\x85\x02\x00\x08B\
    \x00\x06formatI\x00\x0alineNumberL\x00\x0fclassLoaderNameq\x00~\x00\x05L\x00\x0edeclaringC\
    lassq\x00~\x00\x05L\x00\x08fileNameq\x00~\x00\x05L\x00\x0amethodNameq\x00~\x00\x05L\x00\
    \x0amoduleNameq\x00~\x00\x05L\x00\x0dmoduleVersionq\x00~\x00\x05xp\x00\x00\x00\x00Ipt\x00\
    \x04Taskt\x00\x09Task.javat\x00\x06lookupppsq\x00~\x00\x0c\x00\x00\x00\x00*pq\x00~\x00\x0e\
    q\x00~\x00\x0ft\x00\x04readpp";

// A non-Flink Throwable, new IllegalStateException("fail").
const JAVA_UNKNOWN: &[u8] = b"\
    \xac\xed\x00\x05sr\x00\x1fjava.lang.IllegalStateException\xe6WU\xe6\x9aF\xf2H\x02\x00\x00x\
    r\x00\x1ajava.lang.RuntimeException\x9e_\x06G\x0a4\x83\xe5\x02\x00\x00xr\x00\x13java.lang.\
    Exception\xd0\xfd\x1f>\x1a;\x1c\xc4\x02\x00\x00xr\x00\x13java.lang.Throwable\xd5\xc65'9w\
    \xb8\xcb\x03\x00\x04L\x00\x05causet\x00\x15Ljava/lang/Throwable;L\x00\x0ddetailMessaget\
    \x00\x12Ljava/lang/String;[\x00\x0astackTracet\x00\x1e[Ljava/lang/StackTraceElement;L\x00\
    \x14suppressedExceptionst\x00\x10Ljava/util/List;xpq\x00~\x00\x08t\x00\x04failur\x00\x1e[L\
    java.lang.StackTraceElement;\x02F*<<\xfd\x229\x02\x00\x00xp\x00\x00\x00\x00sr\x00\x1fjava.\
    util.Collections$EmptyListz\xb8\x17\xb4<\xa7\x9e\xde\x02\x00\x00xpx";

fn decode(bytes: &[u8]) -> Result<Frame> {
    MessageSerializer::deserialize_frame(bytes)
}

#[test]
fn request_and_result_match_java_frames() -> Result<()> {
    let id = 0x0102030405060708;
    let job = JobID::from_parts(0x0102030405060708, 0xf1f2f3f4f5f6f7f8);
    let request = KvStateRequest::new(job, "a水", -2, [0, 42, 255]);
    let response = KvStateResponse::new([0, 42, 255]);
    let request_bytes = MessageSerializer::serialize_request(id, &request)?;
    let result_bytes = MessageSerializer::serialize_response(id, &response)?;
    assert_eq!(
        request_bytes[..20],
        [0, 0, 0, 51, 0x79, 0xa1, 0xb7, 0x10, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8]
    );
    assert_eq!(request_bytes[20..], request.serialize()?);
    assert_eq!(
        result_bytes,
        [
            0, 0, 0, 23, 0x79, 0xa1, 0xb7, 0x10, 0, 0, 0, 1, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 3, 0,
            42, 255
        ]
    );
    assert_eq!(
        decode(&request_bytes)?,
        Frame::Request {
            request_id: id,
            request
        }
    );
    assert_eq!(
        decode(&result_bytes)?,
        Frame::RequestResult {
            request_id: id,
            response
        }
    );
    Ok(())
}

#[test]
fn internal_hop_uses_the_same_framing() -> Result<()> {
    let request = KvStateInternalRequest::new(KvStateID::from_parts(1, 2), [0, 42, 255]);
    let frame: Frame<KvStateInternalRequest> = Frame::Request {
        request_id: -77,
        request,
    };
    let bytes = frame.encode()?;
    assert_eq!(&bytes[..4], &39i32.to_be_bytes());
    assert_eq!(MessageSerializer::deserialize_frame(&bytes)?, frame);
    Ok(())
}

#[test]
fn failure_frames_have_java_streams_and_only_request_failure_has_id() -> Result<()> {
    let cause = JavaThrowable::new(UnknownKeyOrNamespaceException::new("tm"))?;
    assert_eq!(cause.as_bytes(), JAVA_EXCEPTION);
    let id = -1234i64;
    let request = MessageSerializer::serialize_request_failure(id, &cause)?;
    let server = MessageSerializer::serialize_server_failure(&cause)?;
    assert_eq!(
        request[..12],
        [0, 0, 2, 51, 0x79, 0xa1, 0xb7, 0x10, 0, 0, 0, 2]
    );
    assert_eq!(&request[12..20], &id.to_be_bytes());
    assert_eq!(&request[20..], JAVA_EXCEPTION);
    assert_eq!(
        server[..12],
        [0, 0, 2, 43, 0x79, 0xa1, 0xb7, 0x10, 0, 0, 0, 3]
    );
    assert_eq!(&server[12..], JAVA_EXCEPTION);
    assert_eq!(
        decode(&request)?,
        Frame::RequestFailure(RequestFailure::new(id, cause.clone()))
    );
    assert_eq!(decode(&server)?, Frame::ServerFailure(cause));
    for bytes in [&request, &server] {
        assert_eq!(decode(bytes)?.encode()?, *bytes);
    }
    Ok(())
}

#[test]
fn preserves_java_stack_frames_and_unknown_exception_streams() -> Result<()> {
    let mut bytes = JAVA_EXCEPTION.to_vec();
    bytes.splice(494..498, JAVA_STACK.iter().copied());
    let cause = JavaThrowable::deserialize(&bytes)?;
    assert_eq!(
        cause.exception(),
        &UnknownKeyOrNamespaceException::new("tm").into()
    );
    assert_eq!(cause.as_bytes(), bytes);
    let unknown = JavaThrowable::deserialize(JAVA_UNKNOWN)?;
    assert_eq!(unknown.as_bytes(), JAVA_UNKNOWN);
    assert_eq!(
        unknown.exception(),
        &KvStateException::Unknown {
            class_name: "java.lang.IllegalStateException".into()
        }
    );
    for cause in [cause, unknown] {
        for frame in [
            MessageSerializer::serialize_request_failure(1, &cause)?,
            MessageSerializer::serialize_server_failure(&cause)?,
        ] {
            assert_eq!(decode(&frame)?.encode()?, frame);
        }
    }
    Ok(())
}

#[test]
fn known_exceptions_retain_exact_messages_types_and_uids() -> Result<()> {
    let cases: [(KvStateException, &str, i64); 5] = [
        (
            BadRequestException::new("tm", "bad").into(),
            "tm : bad",
            3458743952407632903,
        ),
        (
            UnknownKeyOrNamespaceException::new("tm").into(),
            "tm : No state for the specified key/namespace.",
            1,
        ),
        (
            UnknownKvStateIdException::new("node", KvStateID::from_parts(u64::MAX, 2)).into(),
            "node : No registered state with ID ffffffffffffffff0000000000000002.",
            1,
        ),
        (
            UnknownKvStateKeyGroupLocationException::new("tm").into(),
            "tm : Unknown key-group location.",
            1,
        ),
        (
            UnknownLocationException::new("abc\0水😀").into(),
            "abc\0水😀",
            9092442511708951209,
        ),
    ];
    for (exception, expected, uid) in cases {
        let cause = JavaThrowable::new(exception.clone())?;
        let bytes = cause.as_bytes();
        let uid_offset = 8 + usize::from(u16::from_be_bytes([bytes[6], bytes[7]]));
        assert_eq!(&bytes[uid_offset..uid_offset + 8], &uid.to_be_bytes());
        let decoded = JavaThrowable::deserialize(bytes)?;
        assert_eq!(decoded.exception(), &exception);
        assert_eq!(decoded.exception().to_string(), expected);
    }
    Ok(())
}

#[test]
fn modified_utf8_encodes_nul_surrogate_pairs_and_long_messages() -> Result<()> {
    let cause = JavaThrowable::new(UnknownLocationException::new("abc\0水😀"))?;
    let java = b"\x74\x00\x0eabc\xc0\x80\xe6\xb0\xb4\xed\xa0\xbd\xed\xb8\x80";
    assert!(cause
        .as_bytes()
        .windows(java.len())
        .any(|part| part == java));
    let text = "😀".repeat(11_000);
    let long = JavaThrowable::new(UnknownLocationException::new(text.clone()))?;
    assert_eq!(
        JavaThrowable::deserialize(long.as_bytes())?
            .exception()
            .to_string(),
        text
    );
    Ok(())
}

#[test]
fn rejects_bad_java_headers_and_cut_off_known_throwables() {
    for index in [0, 4, 5, 81, 99] {
        let mut corrupt = JAVA_EXCEPTION.to_vec();
        corrupt[index] ^= 1;
        assert!(JavaThrowable::deserialize(&corrupt).is_err());
    }
    for end in 0..JAVA_EXCEPTION.len() {
        assert!(
            JavaThrowable::deserialize(&JAVA_EXCEPTION[..end]).is_err(),
            "accepted {end} bytes"
        );
    }
}

#[test]
fn frame_limit_counts_the_header_and_excludes_the_length_prefix() -> Result<()> {
    // Header, request ID and KvStateResponse content length occupy 20 bytes.
    let mut response = KvStateResponse::new(vec![0; MAX_FRAME_LENGTH - 20]);
    let encoded = MessageSerializer::serialize_response(3, &response)?;
    assert_eq!(encoded.len(), MAX_FRAME_LENGTH + 4);
    assert_eq!(
        decode(&encoded)?,
        Frame::RequestResult {
            request_id: 3,
            response: response.clone()
        }
    );
    response.content.push(0);
    assert!(MessageSerializer::serialize_response(3, &response).is_err());
    Ok(())
}

#[test]
fn rejects_bad_version_type_lengths_and_truncation() -> Result<()> {
    let bytes = MessageSerializer::serialize_response(7, &KvStateResponse::new([]))?;
    for end in 0..bytes.len() {
        assert!(decode(&bytes[..end]).is_err());
    }
    for (index, value) in [
        (0, -1i32),
        (0, 7),
        (0, i32::MAX),
        (4, 0),
        (8, -1),
        (8, 4),
        (20, -1),
    ] {
        let mut corrupt = bytes.clone();
        corrupt[index..index + 4].copy_from_slice(&value.to_be_bytes());
        assert!(decode(&corrupt).is_err());
    }
    let mut short_id = bytes[..19].to_vec();
    short_id[..4].copy_from_slice(&15i32.to_be_bytes());
    assert!(decode(&short_id).is_err());
    assert!(decode(&[&bytes[..], &[0]].concat()).is_err());
    Ok(())
}

#[tokio::test]
async fn stream_checks_size_before_reading_and_consumes_one_frame() -> Result<()> {
    for length in [-1, MAX_FRAME_LENGTH as i32 + 1] {
        let bytes = length.to_be_bytes();
        let result: Result<Frame> = MessageSerializer::read_frame(&mut &bytes[..]).await;
        assert_eq!(result.unwrap_err().code(), ErrorCode::Serialization);
    }
    let bytes = MessageSerializer::serialize_response(4, &KvStateResponse::new([5]))?;
    let two = [bytes.as_slice(), bytes.as_slice()].concat();
    let mut input = two.as_slice();
    let first: Frame = MessageSerializer::read_frame(&mut input).await?;
    assert_eq!(first, decode(&bytes)?);
    assert_eq!(input, bytes);
    let partial: Result<Frame> =
        MessageSerializer::read_frame(&mut &bytes[..bytes.len() - 1]).await;
    assert_eq!(partial.unwrap_err().code(), ErrorCode::Io);
    Ok(())
}
