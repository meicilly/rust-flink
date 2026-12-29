use super::{protobuf_wire::*, *};
use rh_common_error::{ErrorCode, Result};
use std::fmt::Debug;

fn round_trip<M: ProtoMessage + PartialEq + Debug>(message: &M) -> Result<()> {
    let payload = message.to_proto_bytes();
    assert_eq!(&M::decode_proto(&payload)?, message);

    let mut frame = vec![0x55];
    message.encode_delimited(&mut frame);
    let mut expected = vec![0x55];
    encode_delimited(&payload, &mut expected);
    assert_eq!(frame, expected);
    frame.push(0xff);
    let (parsed, used) = M::decode_delimited(&frame[1..])?;
    assert_eq!(&parsed, message);
    assert_eq!(used + 2, frame.len());
    Ok(())
}

fn malformed<T: Debug>(result: Result<T>) {
    assert_eq!(result.unwrap_err().code(), ErrorCode::Serialization);
}

#[test]
fn varints_and_twos_complement_integers_match_protobuf_bytes() -> Result<()> {
    for (number, expected) in [
        (0, &[0][..]),
        (127, &[127]),
        (128, &[0x80, 1]),
        (300, &[0xac, 2]),
        (u32::MAX as u64, &[0xff, 0xff, 0xff, 0xff, 15]),
        (
            u64::MAX,
            &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1],
        ),
    ] {
        let mut buf = Vec::new();
        encode_varint(number, &mut buf);
        assert_eq!(buf, expected);
        buf.push(0);
        assert_eq!(decode_varint(&buf)?, (number, expected.len()));
    }
    for n in [i32::MIN, -123, -1, 0, 123, i32::MAX] {
        let mut buf = Vec::new();
        encode_int32(n, &mut buf);
        if n < 0 {
            assert_eq!(buf.len(), 10);
        }
        assert_eq!(decode_int32(&buf)?, (n, buf.len()));
        assert_eq!(decode_enum(&buf)?, (n, buf.len()));
    }
    for n in [i64::MIN, -1, 0, 123, i64::MAX] {
        let mut buf = Vec::new();
        encode_int64(n, &mut buf);
        assert_eq!(decode_int64(&buf)?, (n, buf.len()));
    }
    let mut flags = Vec::new();
    encode_bool(true, &mut flags);
    encode_bool(false, &mut flags);
    assert_eq!(flags, [1, 0]);
    assert_eq!(decode_bool(&[0x80, 1])?, (true, 2));
    Ok(())
}

#[test]
fn zigzag_including_signed_extremes() -> Result<()> {
    for (n, unsigned) in [
        (0, 0),
        (-1, 1),
        (1, 2),
        (-2, 3),
        (2, 4),
        (-64, 127),
        (64, 128),
        (i32::MAX, u32::MAX - 1),
        (i32::MIN, u32::MAX),
    ] {
        assert_eq!(zigzag_encode32(n), unsigned);
        assert_eq!(zigzag_decode32(unsigned), n);
        let mut buf = Vec::new();
        encode_sint32(n, &mut buf);
        assert_eq!(decode_uint32(&buf)?.0, unsigned);
        assert_eq!(decode_sint32(&buf)?, (n, buf.len()));
    }
    for (n, unsigned) in [
        (0, 0),
        (-1, 1),
        (1, 2),
        (i64::MAX, u64::MAX - 1),
        (i64::MIN, u64::MAX),
    ] {
        assert_eq!(zigzag_encode64(n), unsigned);
        assert_eq!(zigzag_decode64(unsigned), n);
        let mut buf = Vec::new();
        encode_sint64(n, &mut buf);
        assert_eq!(decode_varint(&buf)?.0, unsigned);
        assert_eq!(decode_sint64(&buf)?, (n, buf.len()));
    }
    Ok(())
}

#[test]
fn fixed_values_strings_and_successive_frames_are_bounded() -> Result<()> {
    let mut buf = Vec::new();
    encode_fixed32(0x04030201, &mut buf);
    encode_fixed64(0x0c0b0a0908070605, &mut buf);
    assert_eq!(buf, (1..=12).collect::<Vec<_>>());
    assert_eq!(decode_fixed32(&buf)?, (0x04030201, 4));
    assert_eq!(decode_fixed64(&buf[4..])?, (0x0c0b0a0908070605, 8));

    buf.clear();
    encode_string("λ", &mut buf);
    encode_bytes(&[0xff, 0], &mut buf);
    encode_delimited(&[], &mut buf);
    assert_eq!(buf, [2, 0xce, 0xbb, 2, 0xff, 0, 0]);
    assert_eq!(decode_string(&buf)?, ("λ", 3));
    assert_eq!(decode_bytes(&buf[3..])?, (&[0xff, 0][..], 3));
    assert_eq!(decode_delimited(&buf[6..])?, (&[][..], 1));

    let mut stream = Vec::new();
    let first = NodeIdProto {
        host: Some("a".repeat(126)),
        port: None,
    };
    encode_message(&first, &mut stream);
    assert_eq!(&stream[..4], &[0x80, 1, 0x0a, 126]);
    NodeIdProto::default().encode_delimited(&mut stream);
    let (message, used) = decode_message::<NodeIdProto>(&stream)?;
    assert_eq!(message, first);
    assert_eq!(used, 130);
    assert_eq!(
        NodeIdProto::decode_delimited(&stream[used..])?,
        (NodeIdProto::default(), 1)
    );
    for len in [0, 125, 126, 127, 128, 16_380, 16_381, 16_384, 70_000] {
        round_trip(&NodeIdProto {
            host: Some("x".repeat(len)),
            port: None,
        })?;
    }
    Ok(())
}

#[test]
fn unknown_fields_of_every_wire_type_are_skipped_between_known_fields() -> Result<()> {
    let mut buf = vec![0x0a, 1, b'h'];
    for (wire, bytes) in [
        (WireType::Varint, &[0x80, 1][..]),
        (WireType::Fixed64, &[0xff; 8]),
        (WireType::LengthDelimited, &[2, 0, 0xff]),
        (WireType::Fixed32, &[0xff; 4]),
    ] {
        let start = buf.len();
        encode_key(0x1fff_ffff, wire, &mut buf);
        assert_eq!(decode_key(&buf[start..])?, (0x1fff_ffff, wire, 5));
        buf.extend_from_slice(bytes);
        assert_eq!(skip_field(wire, bytes)?, bytes.len());
        for end in 0..bytes.len() {
            malformed(skip_field(wire, &bytes[..end]));
        }
    }
    buf.extend_from_slice(&[0x10, 80]);
    let node = NodeIdProto::decode_proto(&buf)?;
    assert_eq!(node.host.as_deref(), Some("h"));
    assert_eq!(node.port, Some(80));
    assert_eq!(node.to_proto_bytes(), [0x0a, 1, b'h', 0x10, 80]);
    Ok(())
}

#[test]
fn unknown_optional_enums_preserve_prior_values_and_required_status_is_checked() -> Result<()> {
    let status = ContainerStatusProto::decode_proto(&[16, 42, 32, 0])?;
    assert_eq!(status.state, None);
    assert_eq!(status.exit_status, Some(0));
    let status = ContainerStatusProto::decode_proto(&[16, 2, 16, 42])?;
    assert_eq!(status.state, Some(ContainerStateProto::Running));
    malformed(ContainerStatusProto::decode_proto(&[16, 0x80]));
    malformed(RpcResponseHeaderProto::decode_proto(&[8, 0, 16, 42]));
    Ok(())
}

#[test]
fn malformed_lengths_tags_types_and_required_fields_are_rejected() {
    for n in 0..=10 {
        malformed(decode_varint(&vec![0x80; n]));
    }
    let mut overflow = [0xff; 10];
    overflow[9] = 2;
    malformed(decode_varint(&overflow));
    malformed(decode_int32(&[0x80, 0x80, 0x80, 0x80, 0x10]));
    malformed(decode_sint32(&[0x80, 0x80, 0x80, 0x80, 0x10]));
    malformed(decode_string(&[1, 0xff]));
    for bad in [
        &[][..],
        &[0x80],
        &[2, 1],
        &[0xff, 0xff, 0xff, 0xff, 0x0f],
        &[0x80, 0x80, 0x80, 0x80, 0x10],
        &[0x80, 0x80, 0x80, 0x80, 0x80, 0],
    ] {
        malformed(decode_delimited(bad));
    }
    for bad in [
        &[0][..],
        &[1],
        &[0x0b],
        &[0x0c],
        &[0x0e],
        &[0x0f],
        &[0x80, 0x80, 0x80, 0x80, 0x10], // field number too large
        &[0x08, 1],                      // wrong type for host
        &[0x0a, 1, 0xff],                // invalid UTF-8
        &[0x0a, 2, b'x'],                // truncated string
        &[0x18, 0x80],                   // truncated unknown value
    ] {
        malformed(NodeIdProto::decode_proto(bad));
    }
    // A nested message cannot take a missing byte from the following field.
    malformed(IpcConnectionContextProto::decode_proto(&[
        0x12, 2, 0x0a, 1, 0x1a, 0,
    ]));
    malformed(RpcRequestHeaderProto::decode_proto(&[0x18, 0]));
    malformed(RpcResponseHeaderProto::decode_proto(&[0x08, 1, 0x10, 99]));
    malformed(RequestHeaderProto::decode_proto(&[0x0a, 0, 0x12, 0]));
    malformed(TokenProto::decode_proto(&[0x0a, 0, 0x12, 0, 0x1a, 0]));
    malformed(StartContainerRequestProto::decode_proto(&[0x12, 0]));
}

#[test]
fn rpc_headers_distinguish_zigzag_calls_from_unsigned_responses() -> Result<()> {
    let request = RpcRequestHeaderProto {
        rpc_kind: Some(RpcKindProto::RPC_PROTOCOL_BUFFER),
        rpc_op: Some(OperationProto::RPC_FINAL_PACKET),
        call_id: -3,
        client_id: vec![0, 0xff],
        retry_count: Some(-1),
    };
    assert_eq!(
        request.to_proto_bytes(),
        [8, 2, 16, 0, 24, 5, 34, 2, 0, 255, 40, 1]
    );
    round_trip(&request)?;
    let absent = RpcRequestHeaderProto::decode_proto(&[24, 0, 34, 0])?;
    assert_eq!(absent.retry_count(), -1);
    assert_eq!(absent.to_proto_bytes(), [24, 0, 34, 0]);

    let response = RpcResponseHeaderProto {
        call_id: u32::MAX,
        status: RpcStatusProto::Fatal,
        server_ipc_version_num: Some(9),
        exception_class_name: Some("E".into()),
        error_msg: Some("!".into()),
        error_detail: Some(RpcErrorCodeProto::FATAL_UNAUTHORIZED),
        client_id: Some(vec![1, 2]),
        retry_count: Some(-2),
    };
    assert_eq!(
        response.to_proto_bytes(),
        [
            8, 255, 255, 255, 255, 15, 16, 2, 24, 9, 34, 1, b'E', 42, 1, b'!', 48, 15, 58, 2, 1, 2,
            64, 3,
        ]
    );
    round_trip(&response)?;
    let success = RpcResponseHeaderProto::decode_proto(&[8, 0, 16, 0])?;
    assert_eq!(success.status, RpcStatusProto::SUCCESS);
    assert_eq!(success.retry_count(), -1);
    for code in (1..=6).chain(10..=15) {
        assert_eq!(RpcErrorCodeProto::try_from(code)? as i32, code);
    }
    malformed(RpcErrorCodeProto::try_from(7));
    Ok(())
}

#[test]
fn method_header_and_connection_context_follow_hadoop_tags() -> Result<()> {
    let method = RequestHeaderProto {
        method_name: "m".into(),
        declaring_class_protocol_name: "P".into(),
        client_protocol_version: 300,
    };
    assert_eq!(
        method.to_proto_bytes(),
        [10, 1, b'm', 18, 1, b'P', 24, 0xac, 2]
    );
    round_trip(&method)?;
    let user = UserInformationProto {
        effective_user: Some("e".into()),
        real_user: Some("r".into()),
    };
    round_trip(&user)?;
    let context = IpcConnectionContextProto {
        user_info: Some(user),
        protocol: Some("p".into()),
    };
    assert_eq!(
        context.to_proto_bytes(),
        [18, 6, 10, 1, b'e', 18, 1, b'r', 26, 1, b'p']
    );
    round_trip(&context)?;
    // Split a singular submessage across two occurrences. The last scalar wins.
    let split = [18, 3, 10, 1, b'e', 26, 0, 18, 3, 18, 1, b'r', 26, 1, b'p'];
    assert_eq!(IpcConnectionContextProto::decode_proto(&split)?, context);
    Ok(())
}

fn token() -> TokenProto {
    TokenProto {
        identifier: vec![0, 1, 2, 255],
        password: vec![255, 0, 255],
        kind: "ContainerToken".into(),
        service: "node:8041".into(),
    }
}

fn launch_context() -> ContainerLaunchContextProto {
    let url = URLProto {
        scheme: Some("hdfs".into()),
        host: Some("namenode".into()),
        port: Some(8020),
        file: Some("/staging/app.jar".into()),
        user_info: Some("flink".into()),
    };
    let jar = LocalResourceProto {
        resource: Some(url),
        size: Some(1 << 36),
        timestamp: Some(1_740_000_000_000),
        resource_type: Some(LocalResourceTypeProto::Pattern),
        visibility: Some(LocalResourceVisibilityProto::Application),
        pattern: Some("classes/.*".into()),
        should_be_uploaded_to_shared_cache: Some(false),
    };
    ContainerLaunchContextProto {
        local_resources: vec![StringLocalResourceMapProto {
            key: Some("app.jar".into()),
            value: Some(jar),
        }],
        tokens: Some(b"HDTS\0\0\0".to_vec()),
        service_data: vec![StringBytesMapProto {
            key: Some("shuffle".into()),
            value: Some(vec![0, 128, 255]),
        }],
        environment: vec![
            StringStringMapProto {
                key: Some("LANG".into()),
                value: Some("en_US.UTF-8".into()),
            },
            StringStringMapProto {
                key: Some("EMPTY".into()),
                value: Some(String::new()),
            },
        ],
        command: vec!["echo hello".into(), "exec ./taskmanager".into()],
        application_acls: vec![ApplicationACLMapProto {
            access_type: Some(ApplicationAccessTypeProto::ViewApp),
            acl: Some("alice,bob users".into()),
        }],
    }
}

#[test]
fn localization_and_launch_fields_preserve_explicit_defaults_and_order() -> Result<()> {
    let launch = launch_context();
    round_trip(&launch)?;
    let local = &launch.local_resources[0];
    round_trip(local)?;
    let jar = local.value.as_ref().unwrap();
    round_trip(jar)?;
    round_trip(jar.resource.as_ref().unwrap())?;
    round_trip(&launch.service_data[0])?;
    round_trip(&launch.environment[1])?;
    round_trip(&launch.application_acls[0])?;
    let minimal = LocalResourceProto {
        resource: Some(URLProto::default()),
        size: Some(0),
        timestamp: Some(1),
        resource_type: Some(LocalResourceTypeProto::FILE),
        visibility: Some(LocalResourceVisibilityProto::PRIVATE),
        pattern: Some("x".into()),
        should_be_uploaded_to_shared_cache: Some(false),
    };
    assert_eq!(
        minimal.to_proto_bytes(),
        [10, 0, 16, 0, 24, 1, 32, 2, 40, 2, 50, 1, b'x', 56, 0]
    );
    round_trip(&minimal)?;
    let empty_fields = [
        10, 0, 18, 0, 26, 0, 34, 0, 42, 1, b'a', 42, 1, b'b', 50, 2, 8, 2,
    ];
    let parsed = ContainerLaunchContextProto::decode_proto(&empty_fields)?;
    assert_eq!(parsed.tokens, Some(vec![]));
    assert_eq!(parsed.command, ["a", "b"]);
    assert_eq!(
        parsed.application_acls[0].access_type,
        Some(ApplicationAccessTypeProto::ModifyApp)
    );
    assert_eq!(parsed.to_proto_bytes(), empty_fields);
    assert!(!format!("{launch:?}").contains("HDTS"));
    Ok(())
}

fn container_id(id: i64) -> ContainerIdProto {
    let app = ApplicationIdProto {
        id: Some(3),
        cluster_timestamp: Some(1_700_000_000_000),
    };
    ContainerIdProto {
        app_id: Some(app.clone()),
        app_attempt_id: Some(ApplicationAttemptIdProto {
            application_id: Some(app),
            attempt_id: Some(2),
        }),
        id: Some((3 << 40) | id),
    }
}

fn completed(id: i64) -> ContainerStatusProto {
    ContainerStatusProto {
        container_id: Some(container_id(id)),
        state: Some(ContainerStateProto::Complete),
        diagnostics: Some("preempted".into()),
        exit_status: Some(-102),
    }
}

#[test]
fn register_allocate_and_finish_master_messages_round_trip() -> Result<()> {
    let capability = ResourceProto {
        memory: Some(1 << 33),
        virtual_cores: Some(4),
    };
    let priority = PriorityProto { priority: Some(1) };
    let id = container_id(19);
    round_trip(&capability)?;
    round_trip(&priority)?;
    round_trip(&id)?;
    round_trip(id.app_id.as_ref().unwrap())?;
    round_trip(id.app_attempt_id.as_ref().unwrap())?;
    round_trip(&RegisterApplicationMasterRequestProto {
        host: Some("am".into()),
        rpc_port: Some(-1),
        tracking_url: Some("http://am:8081".into()),
    })?;
    round_trip(&RegisterApplicationMasterResponseProto {
        maximum_capability: Some(capability.clone()),
        client_to_am_token_master_key: Some(vec![0, 255, 1]),
        queue: Some("default".into()),
    })?;
    let ask = ResourceRequestProto {
        priority: Some(priority.clone()),
        resource_name: Some("*".into()),
        capability: Some(capability.clone()),
        num_containers: Some(0),
        relax_locality: Some(false),
        node_label_expression: Some("batch".into()),
    };
    assert!(!ask.relax_locality());
    assert!(ResourceRequestProto::default().relax_locality());
    round_trip(&ask)?;
    round_trip(&AllocateRequestProto {
        ask: vec![ask],
        release: vec![container_id(4), container_id(5)],
        response_id: Some(63),
        progress: Some(0.625),
    })?;
    let allocated = ContainerProto {
        id: Some(id),
        node_id: Some(NodeIdProto {
            host: Some("node".into()),
            port: Some(8041),
        }),
        node_http_address: Some("node:8042".into()),
        resource: Some(capability.clone()),
        priority: Some(priority),
        container_token: Some(token()),
    };
    round_trip(&allocated)?;
    round_trip(&completed(1))?;
    assert_eq!(ContainerStatusProto::default().diagnostics(), "N/A");
    assert_eq!(ContainerStatusProto::default().exit_status(), -1000);
    round_trip(&AllocateResponseProto {
        a_m_command: Some(AMCommandProto::Resync),
        response_id: Some(64),
        allocated_containers: vec![allocated],
        completed_container_statuses: vec![completed(1), completed(2)],
        limit: Some(capability),
        num_cluster_nodes: Some(8192),
    })?;
    let finish = FinishApplicationMasterRequestProto {
        diagnostics: Some("d".into()),
        tracking_url: Some("u".into()),
        final_application_status: Some(FinalApplicationStatusProto::APP_ENDED),
    };
    assert_eq!(finish.to_proto_bytes(), [10, 1, b'd', 18, 1, b'u', 24, 4]);
    round_trip(&finish)?;
    round_trip(&FinishApplicationMasterResponseProto {
        is_unregistered: Some(false),
    })
}

#[test]
fn amrm_field_numbers_and_float_wire_type_are_explicit() -> Result<()> {
    let register = RegisterApplicationMasterResponseProto {
        queue: Some("q".into()),
        ..Default::default()
    };
    assert_eq!(register.to_proto_bytes(), [0x1a, 1, b'q']);
    let ask = AllocateRequestProto {
        response_id: Some(9),
        progress: Some(0.5),
        ..Default::default()
    };
    assert_eq!(ask.to_proto_bytes(), [0x18, 9, 0x25, 0, 0, 0, 0x3f]);
    let response = AllocateResponseProto {
        a_m_command: Some(AMCommandProto::Shutdown),
        response_id: Some(10),
        allocated_containers: vec![Default::default()],
        completed_container_statuses: vec![Default::default()],
        limit: Some(Default::default()),
        num_cluster_nodes: Some(5),
    };
    assert_eq!(
        response.to_proto_bytes(),
        [8, 2, 16, 10, 26, 0, 34, 0, 42, 0, 48, 5]
    );
    malformed(AllocateRequestProto::decode_proto(&[0x25, 0, 0, 0]));

    // Apache reserves registration fields 3 and 4 for ACLs and prior containers.
    let register = apache::RegisterApplicationMasterResponseProto::decode_proto(&[
        0x1a, 2, 8, 1, 0x22, 0, 0x2a, 1, b'q',
    ])?;
    assert_eq!(register.queue.as_deref(), Some("q"));
    assert_eq!(register.to_proto_bytes(), [0x2a, 1, b'q']);
    round_trip(&register)?;
    // Apache inserts a blacklist at request field 3 and node reports at response field 6.
    let ask = apache::AllocateRequestProto::decode_proto(&[0x1a, 0, 0x20, 9, 0x2d, 0, 0, 0, 0x3f])?;
    assert_eq!(ask.response_id, Some(9));
    assert_eq!(ask.progress, Some(0.5));
    assert_eq!(ask.to_proto_bytes(), [0x20, 9, 0x2d, 0, 0, 0, 0x3f]);
    round_trip(&ask)?;
    let response = apache::AllocateResponseProto::decode_proto(&[0x32, 0, 0x38, 5])?;
    assert_eq!(response.num_cluster_nodes, Some(5));
    assert_eq!(response.to_proto_bytes(), [0x38, 5]);
    round_trip(&response)
}

#[test]
fn apache_nm_tokens_use_allocation_tag_nine_and_registration_tag_six() -> Result<()> {
    // NMTokenProto { nodeId: n:7, token: { identifier, password, kind, service } }
    let mut bytes = [
        0x4a, 29, 10, 5, 10, 1, b'n', 16, 7, 18, 20, 10, 1, 42, 18, 1, 99, 26, 7, b'N', b'M', b'T',
        b'o', b'k', b'e', b'n', 34, 3, b'n', b':', b'7',
    ];
    let response = apache::AllocateResponseProto::decode_proto(&bytes)?;
    assert_eq!(response.to_proto_bytes(), bytes);
    let entry = &response.nm_tokens[0];
    assert_eq!(entry.node_id.as_ref().unwrap().port, Some(7));
    assert_eq!(entry.token.as_ref().unwrap().kind, "NMToken");
    assert_eq!(entry.token.as_ref().unwrap().password, [99]);
    assert_eq!(format!("{entry:?}"), "NMTokenProto(<redacted>)");
    bytes[0] = 0x32;
    let registration = apache::RegisterApplicationMasterResponseProto::decode_proto(&bytes)?;
    assert_eq!(
        registration.nm_tokens_from_previous_attempts,
        response.nm_tokens
    );
    assert_eq!(registration.to_proto_bytes(), bytes);
    malformed(apache::AllocateResponseProto::decode_proto(&[
        0x4a, 2, 18, 0,
    ]));
    Ok(())
}

#[test]
fn node_manager_batches_preserve_successes_failures_and_nested_causes() -> Result<()> {
    let start = StartContainerRequestProto {
        container_launch_context: Some(launch_context()),
        container_token: Some(token()),
    };
    round_trip(&start)?;
    round_trip(&StartContainersRequestProto {
        start_container_request: vec![start.clone(), start],
    })?;
    let error = SerializedExceptionProto {
        message: Some("launch failed".into()),
        trace: Some("at ...".into()),
        class_name: Some("org.apache.hadoop.yarn.exceptions.YarnException".into()),
        cause: Some(Box::new(SerializedExceptionProto {
            message: Some("missing file".into()),
            class_name: Some("java.io.IOException".into()),
            ..Default::default()
        })),
    };
    round_trip(&error)?;
    let failed = ContainerExceptionMapProto {
        container_id: Some(container_id(9)),
        exception: Some(error),
    };
    round_trip(&failed)?;
    let ids = vec![container_id(1), container_id(2)];
    round_trip(&StartContainersResponseProto {
        services_meta_data: launch_context().service_data,
        succeeded_requests: ids.clone(),
        failed_requests: vec![failed.clone()],
    })?;
    round_trip(&StopContainersRequestProto {
        container_id: ids.clone(),
    })?;
    round_trip(&StopContainersResponseProto {
        succeeded_requests: ids.clone(),
        failed_requests: vec![failed.clone()],
    })?;
    round_trip(&GetContainerStatusesRequestProto { container_id: ids })?;
    round_trip(&GetContainerStatusesResponseProto {
        status: vec![completed(1), completed(2)],
        failed_requests: vec![failed],
    })
}

#[test]
fn recursive_exception_depth_is_limited_before_stack_exhaustion() -> Result<()> {
    let mut data = Vec::new();
    for _ in 0..100 {
        let mut next = vec![0x22];
        encode_delimited(&data, &mut next);
        data = next;
    }
    let parsed = SerializedExceptionProto::decode_proto(&data)?;
    assert_eq!(parsed.to_proto_bytes(), data);
    let mut too_deep = vec![0x22];
    encode_delimited(&data, &mut too_deep);
    malformed(SerializedExceptionProto::decode_proto(&too_deep));
    Ok(())
}
