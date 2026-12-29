use super::*;
use crate::client::state::{ImmutableMapState, KvStateSerializer};
use crate::network::{Frame, JavaThrowable, MessageSerializer};
use crate::{
    KvStateException, KvStateID, KvStateInternalRequest, KvStateKey, KvStateResponse,
    KvStateServerImpl, QueryableStateClient, QueryableStateError, UnknownKeyOrNamespaceException,
};
use flink_core::{
    IntSerializer, JobID, LongSerializer, MapStateDescriptor, StringSerializer,
    ValueStateDescriptor,
};
use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio::time::timeout;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const JOB: JobID = JobID::from_bytes([1; 16]);

#[test]
fn job_oracles_can_be_replaced_and_removed_independently() {
    let proxy = KvStateClientProxyImpl::default();
    let other = JobID::from_bytes([2; 16]);
    let first: Arc<KvStateLocationOracle> = Arc::new(|_, _, _| None);
    let second: Arc<KvStateLocationOracle> = Arc::new(|_, _, _| None);
    proxy.update_kv_state_location_oracle(JOB, Some(first.clone()));
    assert!(proxy.get_kv_state_location_oracle(other).is_none());
    proxy.update_kv_state_location_oracle(other, Some(second.clone()));
    assert!(Arc::ptr_eq(
        &proxy.get_kv_state_location_oracle(JOB).unwrap(),
        &first
    ));
    proxy.update_kv_state_location_oracle(JOB, Some(second.clone()));
    assert!(Arc::ptr_eq(
        &proxy.get_kv_state_location_oracle(JOB).unwrap(),
        &second
    ));
    proxy.update_kv_state_location_oracle(JOB, None);
    assert!(proxy.get_kv_state_location_oracle(JOB).is_none());
    assert!(Arc::ptr_eq(
        &proxy.get_kv_state_location_oracle(other).unwrap(),
        &second
    ));
}

#[test]
fn default_oracle_takes_precedence_until_removed() {
    let proxy = KvStateClientProxyImpl::default();
    let legacy: Arc<KvStateLocationOracle> = Arc::new(|_, _, _| None);
    let specific: Arc<KvStateLocationOracle> = Arc::new(|_, _, _| None);
    proxy.update_kv_state_location_oracle(JobID::from_parts(0, 0), Some(legacy.clone()));
    proxy.update_kv_state_location_oracle(JOB, Some(specific.clone()));
    for job in [JOB, JobID::from_bytes([2; 16])] {
        assert!(Arc::ptr_eq(
            &proxy.get_kv_state_location_oracle(job).unwrap(),
            &legacy
        ));
    }
    proxy.update_kv_state_location_oracle(DEFAULT_JOB_ID, None);
    assert!(Arc::ptr_eq(
        &proxy.get_kv_state_location_oracle(JOB).unwrap(),
        &specific
    ));
}

fn request_failure(error: QueryableStateError, expected_id: i64) -> KvStateException {
    let QueryableStateError::RequestFailure(failure) = error else {
        panic!("expected REQUEST_FAILURE, got {error:?}");
    };
    assert_eq!(failure.request_id, expected_id);
    failure.cause.exception().clone()
}

fn route_to(proxy: &KvStateClientProxyImpl, server_address: SocketAddr, kv_state_id: KvStateID) {
    let location = KvStateLocation {
        server_address,
        kv_state_id,
    };
    proxy.update_kv_state_location_oracle(JOB, Some(Arc::new(move |_, _, _| Some(location))));
}

#[tokio::test]
async fn routes_by_job_name_and_key_and_forwards_namespace_and_map_entries() -> TestResult {
    let mut left = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], Arc::default());
    let mut right = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], Arc::default());
    let left_addr = left.start().await?;
    let right_addr = right.start().await?;
    assert_ne!(left_addr, right_addr);
    let alice = KvStateKey::new("alice").with_namespace("morning");
    let bob = KvStateKey::new("bob");
    let left_id = left.registry().register_value_state(JOB, "count")?;
    let right_id = right.registry().register_value_state(JOB, "count")?;
    let map_id = right.registry().register_map_state(JOB, "cart")?;
    left.registry().put_value(left_id, alice.clone(), "1")?;
    right.registry().put_value(right_id, bob, "2")?;
    right.registry().put_map_entry(
        map_id,
        alice,
        b"\x04tea".to_vec(),
        3i32.to_be_bytes().to_vec(),
    )?;

    let mut proxy = KvStateClientProxyImpl::default();
    proxy.update_kv_state_location_oracle(
        DEFAULT_JOB_ID,
        Some(Arc::new(move |job, name, key| {
            let (server_address, kv_state_id) = match (job, name, key) {
                (JOB, "count", b"alice") => (left_addr, left_id),
                (JOB, "count", b"bob") => (right_addr, right_id),
                (JOB, "cart", b"alice") => (right_addr, map_id),
                _ => return None,
            };
            Some(KvStateLocation {
                server_address,
                kv_state_id,
            })
        })),
    );
    let mut client = QueryableStateClient::connect(proxy.start().await?).await?;
    let alice = b"alice\x2amorning";
    assert_eq!(
        client.get_kv_state(JOB, "count", 0, alice).await?.content,
        b"1"
    );
    assert_eq!(
        client
            .get_kv_state(JOB, "count", 0, b"bob\x2a")
            .await?
            .content,
        b"2"
    );
    let map = client.get_kv_state(JOB, "cart", 0, alice).await?;
    let view = ImmutableMapState::from_bytes(&map.content, &StringSerializer, &IntSerializer)?;
    assert_eq!(view.entries().count(), 1);
    assert_eq!(view.get(&"tea".to_owned()), Some(&3));
    let error = client
        .get_kv_state(JOB, "count", 0, b"alice\x2a")
        .await
        .unwrap_err();
    assert!(matches!(
        request_failure(error, 3),
        KvStateException::UnknownKeyOrNamespace(_)
    ));
    Ok(())
}

#[tokio::test]
async fn missing_oracle_and_unresolved_location_fail_explicitly() -> TestResult {
    let mut proxy = KvStateClientProxyImpl::default();
    let mut client = QueryableStateClient::connect(proxy.start().await?).await?;
    for id in 0..2 {
        let error = client
            .get_kv_state(JOB, "missing", 0, [b'k', 42])
            .await
            .unwrap_err();
        assert!(matches!(
            request_failure(error, id),
            KvStateException::UnknownLocation(_)
        ));
        proxy.update_kv_state_location_oracle(JOB, Some(Arc::new(|_, _, _| None)));
    }
    Ok(())
}

#[tokio::test]
async fn stale_locations_cannot_read_replacements_or_stopped_servers() -> TestResult {
    let mut server = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], Arc::default());
    let server_address = server.start().await?;
    let key = KvStateKey::new("k");
    let kv_state_id = server.registry().register_value_state(JOB, "count")?;
    server
        .registry()
        .put_value(kv_state_id, key.clone(), "old")?;
    let mut proxy = KvStateClientProxyImpl::default();
    route_to(&proxy, server_address, kv_state_id);
    let mut client = QueryableStateClient::connect(proxy.start().await?).await?;
    let wire = [b'k', 42];
    assert_eq!(
        client.get_kv_state(JOB, "count", 0, wire).await?.content,
        b"old"
    );
    server.registry().unregister(JOB, "count");
    let replacement = server.registry().register_value_state(JOB, "count")?;
    server.registry().put_value(replacement, key, "new")?;
    let error = client
        .get_kv_state(JOB, "count", 0, wire)
        .await
        .unwrap_err();
    assert!(matches!(
        request_failure(error, 1),
        KvStateException::UnknownKvStateId(_)
    ));
    route_to(&proxy, server_address, replacement);
    assert_eq!(
        client.get_kv_state(JOB, "count", 0, wire).await?.content,
        b"new"
    );
    server.shutdown().await;
    let error = client
        .get_kv_state(JOB, "count", 0, wire)
        .await
        .unwrap_err();
    assert!(matches!(
        request_failure(error, 3),
        KvStateException::UnknownLocation(_)
    ));
    proxy.update_kv_state_location_oracle(JOB, None);
    let error = client
        .get_kv_state(JOB, "count", 0, wire)
        .await
        .unwrap_err();
    assert!(matches!(
        request_failure(error, 4),
        KvStateException::UnknownLocation(_)
    ));
    Ok(())
}

#[tokio::test]
async fn concurrent_value_lookups_keep_client_ids_and_keys_isolated() -> TestResult {
    let mut server = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], Arc::default());
    let id = server.registry().register_value_state(JOB, "count")?;
    let mut proxy = KvStateClientProxyImpl::default();
    route_to(&proxy, server.start().await?, id);
    let address = proxy.start().await?;
    let mut queries = JoinSet::new();
    for key in 1i32..=8 {
        server.registry().put_value(
            id,
            KvStateKey::new(key.to_be_bytes().to_vec()),
            (i64::from(key) * 100).to_be_bytes().to_vec(),
        )?;
        queries.spawn(async move {
            let mut client = QueryableStateClient::connect(address).await.unwrap();
            let descriptor = ValueStateDescriptor::new("value", Arc::new(LongSerializer));
            for query_key in [key, 9 - key] {
                let state = client
                    .get_state(JOB, "count", &query_key, &IntSerializer, &descriptor)
                    .await
                    .unwrap();
                assert_eq!(*state.value(), i64::from(query_key) * 100);
            }
        });
    }
    while let Some(query) = queries.join_next().await {
        query?;
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_map_lookups_decode_complete_distinct_snapshots() -> TestResult {
    let mut server = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], Arc::default());
    let id = server.registry().register_map_state(JOB, "cart")?;
    let mut proxy = KvStateClientProxyImpl::default();
    route_to(&proxy, server.start().await?, id);
    let address = proxy.start().await?;
    let mut queries = JoinSet::new();
    for key in 1i32..=8 {
        let outer_key = KvStateKey::new(key.to_be_bytes().to_vec());
        for item in [1i32, 42, 99] {
            server.registry().put_map_entry(
                id,
                outer_key.clone(),
                item.to_be_bytes().to_vec(),
                (key * 100 + item).to_be_bytes().to_vec(),
            )?;
        }
        queries.spawn(async move {
            let mut client = QueryableStateClient::connect(address).await.unwrap();
            let descriptor =
                MapStateDescriptor::new("map", Arc::new(IntSerializer), Arc::new(IntSerializer));
            let state = client
                .get_state(JOB, "cart", &key, &IntSerializer, &descriptor)
                .await
                .unwrap();
            assert_eq!(state.entries().count(), 3);
            for item in [1, 42, 99] {
                assert_eq!(state.get(&item), Some(&(key * 100 + item)));
            }
        });
    }
    while let Some(query) = queries.join_next().await {
        query?;
    }
    Ok(())
}

#[tokio::test]
async fn failed_lookups_preserve_exception_types_and_the_client_connection() -> TestResult {
    let mut server = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], Arc::default());
    let id = server.registry().register_value_state(JOB, "count")?;
    server
        .registry()
        .put_value(id, KvStateKey::new("k"), "ok")?;
    let mut proxy = KvStateClientProxyImpl::default();
    route_to(&proxy, server.start().await?, id);
    let mut client = QueryableStateClient::connect(proxy.start().await?).await?;
    let missing_key = KvStateSerializer::serialize_key(&0, &IntSerializer)?;
    let error = client
        .get_kv_state(JOB, "count", 0, missing_key)
        .await
        .unwrap_err();
    assert!(matches!(
        request_failure(error, 0),
        KvStateException::UnknownKeyOrNamespace(_)
    ));
    let other = JobID::from_bytes([2; 16]);
    let error = client
        .get_kv_state(other, "count", 0, [b'k', 42])
        .await
        .unwrap_err();
    assert!(matches!(
        request_failure(error, 1),
        KvStateException::UnknownLocation(_)
    ));
    let error = client
        .get_kv_state(JOB, "count", 0, b"k")
        .await
        .unwrap_err();
    assert!(matches!(
        request_failure(error, 2),
        KvStateException::BadRequest(_)
    ));
    assert_eq!(
        client
            .get_kv_state(JOB, "count", 0, [b'k', 42])
            .await?
            .content,
        b"ok"
    );
    Ok(())
}

#[tokio::test]
async fn proxy_validates_upstream_ids_and_preserves_java_failure_bytes() -> TestResult {
    let backend = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let id = KvStateID::new();
    let mut proxy = KvStateClientProxyImpl::default();
    route_to(&proxy, backend.local_addr()?, id);
    let mut client = QueryableStateClient::connect(proxy.start().await?).await?;
    let cause = JavaThrowable::new(UnknownKeyOrNamespaceException::new("test backend"))?;
    let failure = MessageSerializer::serialize_request_failure(1, &cause)?;
    let peer = tokio::spawn(async move {
        for request_id in 0..2 {
            let (mut stream, _) = backend.accept().await.unwrap();
            let frame: Frame<KvStateInternalRequest> =
                MessageSerializer::read_frame(&mut stream).await.unwrap();
            assert_eq!(
                frame,
                Frame::Request {
                    request_id,
                    request: KvStateInternalRequest::new(id, [1, 42, 2]),
                }
            );
            // The same response is misaddressed for the first request only.
            stream.write_all(&failure).await.unwrap();
        }
    });
    let error = client
        .get_kv_state(JOB, "count", 0, [1, 42, 2])
        .await
        .unwrap_err();
    assert!(matches!(
        request_failure(error, 0),
        KvStateException::BadRequest(_)
    ));
    let error = client
        .get_kv_state(JOB, "count", 0, [1, 42, 2])
        .await
        .unwrap_err();
    let QueryableStateError::RequestFailure(failure) = error else {
        panic!("expected a forwarded REQUEST_FAILURE");
    };
    assert_eq!(failure.request_id, 1);
    assert_eq!(failure.cause.as_bytes(), cause.as_bytes());
    peer.await?;
    Ok(())
}

#[tokio::test]
async fn a_pending_lookup_does_not_block_another_client_with_the_same_id() -> TestResult {
    let mut server = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], Arc::default());
    let id = server.registry().register_value_state(JOB, "count")?;
    server
        .registry()
        .put_value(id, KvStateKey::new("k"), "current")?;
    let mut proxy = KvStateClientProxyImpl::default();
    route_to(&proxy, server.start().await?, id);
    let backend = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let legacy = KvStateLocation {
        server_address: backend.local_addr()?,
        kv_state_id: KvStateID::new(),
    };
    proxy.update_kv_state_location_oracle(
        DEFAULT_JOB_ID,
        Some(Arc::new(move |_, _, _| Some(legacy))),
    );
    let address = proxy.start().await?;
    let mut first = QueryableStateClient::connect(address).await?;
    let pending =
        tokio::spawn(async move { first.get_kv_state(JOB, "count", 0, [b'k', 42]).await });
    let limit = Duration::from_secs(5);
    let (mut stream, _) = timeout(limit, backend.accept()).await??;
    let frame: Frame<KvStateInternalRequest> = MessageSerializer::read_frame(&mut stream).await?;
    assert_eq!(
        frame,
        Frame::Request {
            request_id: 0,
            request: KvStateInternalRequest::new(legacy.kv_state_id, [b'k', 42]),
        }
    );

    // Remove the default oracle while the first lookup is waiting. The second
    // connection also starts at ID zero and must reach the job-specific server.
    proxy.update_kv_state_location_oracle(DEFAULT_JOB_ID, None);
    let mut second = QueryableStateClient::connect(address).await?;
    let reply = timeout(limit, second.get_kv_state(JOB, "count", 0, [b'k', 42])).await??;
    assert_eq!(reply.content, b"current");
    let response = MessageSerializer::serialize_response(0, &KvStateResponse::new(b"legacy"))?;
    stream.write_all(&response).await?;
    assert_eq!(timeout(limit, pending).await???.content, b"legacy");
    proxy.shutdown().await;
    server.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn proxy_shutdown_cancels_pending_forward_and_releases_port() -> TestResult {
    let backend = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let mut proxy = KvStateClientProxyImpl::default();
    route_to(&proxy, backend.local_addr()?, KvStateID::new());
    let address = proxy.start().await?;
    assert_eq!(proxy.server_address(), Some(address));
    let mut client = QueryableStateClient::connect(address).await?;
    let query = tokio::spawn(async move { client.get_kv_state(JOB, "count", 0, [1, 42]).await });
    let (mut stream, _) = backend.accept().await?;
    let _: Frame<KvStateInternalRequest> = MessageSerializer::read_frame(&mut stream).await?;
    timeout(Duration::from_secs(5), proxy.shutdown()).await?;
    assert_eq!(proxy.server_address(), None);
    let _rebound = TcpListener::bind(address).await?;
    assert_eq!(
        timeout(Duration::from_secs(5), stream.read(&mut [0])).await??,
        0
    );
    assert!(matches!(
        timeout(Duration::from_secs(5), query).await??,
        Err(QueryableStateError::Local(_))
    ));
    Ok(())
}
