use super::*;
use crate::messages::{KvStateInternalRequest, KvStateResponse};
use crate::network::{Frame, MessageSerializer};
use crate::KvStateException;
use std::{
    collections::BTreeMap,
    net::Ipv4Addr,
    sync::{Arc, Barrier},
    thread,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const JOB: JobID = JobID::from_bytes([1; 16]);

#[test]
fn value_reads_see_updates_and_distinguish_namespaces() -> Result<(), KvStateError> {
    let registry = KvStateRegistry::default();
    let id = registry.register_value_state(JOB, "count")?;
    let key = KvStateKey::new("alice");
    let window = key.clone().with_namespace("morning");
    let empty = key.clone().with_namespace("");
    registry.put_value(id, key.clone(), "1")?;
    registry.put_value(id, window.clone(), "2")?;
    registry.put_value(id, key.clone(), "3")?;
    assert_eq!(
        registry.query(JOB, "count", &key, None)?,
        KvStateReadResponse::Value("3".into())
    );
    assert_eq!(
        registry.query(JOB, "count", &window, None)?,
        KvStateReadResponse::Value("2".into())
    );
    assert_eq!(
        registry.query(JOB, "count", &empty, None),
        Err(KvStateError::UnknownKeyOrNamespace)
    );
    Ok(())
}

#[test]
fn keys_registrations_and_jobs_are_isolated() -> Result<(), KvStateError> {
    let registry = KvStateRegistry::default();
    let other = JobID::from_bytes([2; 16]);
    let count = registry.register_value_state(JOB, "count")?;
    let sum = registry.register_value_state(JOB, "sum")?;
    let other_count = registry.register_value_state(other, "count")?;
    let alice = KvStateKey::new("alice");
    let bob = KvStateKey::new("bob");
    registry.put_value(count, alice.clone(), "1")?;
    registry.put_value(count, bob.clone(), "2")?;
    registry.put_value(sum, alice.clone(), "3")?;
    registry.put_value(other_count, alice.clone(), "4")?;

    for (job, name, key, expected) in [
        (JOB, "count", &alice, "1"),
        (JOB, "count", &bob, "2"),
        (JOB, "sum", &alice, "3"),
        (other, "count", &alice, "4"),
    ] {
        assert_eq!(
            registry.query(job, name, key, None)?,
            KvStateReadResponse::Value(expected.into())
        );
    }
    assert_eq!(
        registry.query(JOB, "sum", &bob, None),
        Err(KvStateError::UnknownKeyOrNamespace)
    );
    Ok(())
}

#[test]
fn map_snapshot_and_entry_lookups_are_scoped_to_the_outer_key() -> Result<(), KvStateError> {
    let registry = KvStateRegistry::default();
    let id = registry.register_map_state(JOB, "cart")?;
    let alice = KvStateKey::new("alice");
    let bob = KvStateKey::new("bob");
    registry.put_map_entry(id, alice.clone(), "milk", "1")?;
    registry.put_map_entry(id, alice.clone(), "apples", "2")?;
    registry.put_map_entry(id, bob.clone(), "milk", "3")?;
    let snapshot = registry.query(JOB, "cart", &alice, None)?;
    registry.put_map_entry(id, alice.clone(), "milk", "4")?;
    assert_eq!(
        snapshot,
        KvStateReadResponse::Map(BTreeMap::from([
            ("milk".into(), "1".into()),
            ("apples".into(), "2".into()),
        ]))
    );
    assert_eq!(
        registry.query(JOB, "cart", &alice, Some(b"milk"))?,
        KvStateReadResponse::Value("4".into())
    );
    assert_eq!(
        registry.query(JOB, "cart", &bob, Some(b"milk"))?,
        KvStateReadResponse::Value("3".into())
    );
    assert_eq!(
        registry.query(JOB, "cart", &bob, Some(b"apples")),
        Err(KvStateError::UnknownMapKey)
    );
    assert_eq!(
        registry.query(JOB, "cart", &KvStateKey::new("unknown"), None),
        Err(KvStateError::UnknownKeyOrNamespace)
    );
    Ok(())
}

#[test]
fn duplicate_names_and_wrong_state_operations_preserve_the_original() -> Result<(), KvStateError> {
    let registry = KvStateRegistry::default();
    let key = KvStateKey::new("k");
    let id = registry.register_value_state(JOB, "value")?;
    registry.put_value(id, key.clone(), "v")?;
    assert_eq!(
        registry.register_map_state(JOB, "value"),
        Err(KvStateError::DuplicateRegistration(JOB, "value".into()))
    );
    assert_eq!(registry.kv_state_id(JOB, "value")?, id);
    assert_eq!(
        registry.put_map_entry(id, key.clone(), "a", "b"),
        Err(KvStateError::StateTypeMismatch)
    );
    assert_eq!(
        registry.query(JOB, "value", &key, Some(b"a")),
        Err(KvStateError::StateTypeMismatch)
    );
    assert_eq!(
        registry.query(JOB, "value", &key, None)?,
        KvStateReadResponse::Value("v".into())
    );
    let map_id = registry.register_map_state(JOB, "map")?;
    assert_eq!(
        registry.put_value(map_id, key, "v"),
        Err(KvStateError::StateTypeMismatch)
    );
    Ok(())
}

#[test]
fn concurrent_registration_publishes_exactly_one_id() -> Result<(), KvStateError> {
    let registry = KvStateRegistry::default();
    let barrier = Barrier::new(2);
    let register = || {
        barrier.wait();
        registry.register_value_state(JOB, "count")
    };
    let results = thread::scope(|scope| {
        let other = scope.spawn(register);
        [register(), other.join().unwrap()]
    });
    let id = registry.kv_state_id(JOB, "count")?;
    assert!(results.contains(&Ok(id)));
    assert!(results.contains(&Err(KvStateError::DuplicateRegistration(
        JOB,
        "count".into()
    ))));
    Ok(())
}

#[test]
fn unregister_invalidates_the_name_and_old_handler_id() -> Result<(), KvStateError> {
    let registry = Arc::new(KvStateRegistry::default());
    let handler = KvStateServerHandler::new(registry.clone());
    let key = KvStateKey::new("k");
    let missing = KvStateError::UnknownRegistration(JOB, "count".into());
    assert_eq!(
        registry.query(JOB, "count", &key, None),
        Err(missing.clone())
    );
    let id = registry.register_value_state(JOB, "count")?;
    registry.put_value(id, key.clone(), "old")?;
    let request = KvStateReadRequest {
        kv_state_id: id,
        key: &key,
        map_key: None,
    };
    assert_eq!(
        handler.handle_request(request)?,
        KvStateReadResponse::Value("old".into())
    );

    assert_eq!(registry.unregister(JOB, "count"), Some(id));
    assert_eq!(registry.unregister(JOB, "count"), None);
    assert_eq!(registry.query(JOB, "count", &key, None), Err(missing));
    let new_id = registry.register_value_state(JOB, "count")?;
    assert_ne!(new_id, id);
    registry.put_value(new_id, key.clone(), "new")?;
    assert_eq!(
        handler.handle_request(request),
        Err(KvStateError::UnknownKvStateId(id))
    );
    assert_eq!(
        registry.put_value(id, key, "late"),
        Err(KvStateError::UnknownKvStateId(id))
    );
    Ok(())
}

#[tokio::test]
async fn port_selection_and_release_on_shutdown_and_drop() -> Result<(), KvStateError> {
    let mut first = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], Arc::default());
    assert_eq!(first.server_address(), None);
    let address = first.start().await?;
    assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
    assert_ne!(address.port(), 0);
    assert_eq!(first.server_address(), Some(address));
    assert_eq!(
        first.start().await,
        Err(KvStateError::AlreadyStarted(address))
    );
    let mut next = KvStateServerImpl::new(address.ip(), [address.port(), 0], Arc::default());
    assert_ne!(next.start().await?, address);
    let mut waiting = KvStateServerImpl::new(address.ip(), [address.port()], Arc::default());
    assert_eq!(waiting.start().await, Err(KvStateError::NoAvailablePort));
    first.shutdown().await;
    assert_eq!(first.server_address(), None);
    assert_eq!(waiting.start().await?, address);
    first.shutdown().await;
    let mut contender = KvStateServerImpl::new(address.ip(), [address.port(), 0], Arc::default());
    drop(waiting);
    assert_eq!(contender.start().await?, address);
    drop(contender);
    let _rebound = TcpListener::bind(address).await.unwrap();
    let mut empty = KvStateServerImpl::new(address.ip(), [], Arc::default());
    assert_eq!(empty.start().await, Err(KvStateError::NoAvailablePort));
    Ok(())
}

#[tokio::test]
async fn malformed_key_keeps_stream_open_until_shutdown() -> Result<(), Box<dyn std::error::Error>>
{
    let mut server = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], Arc::default());
    let id = server.registry().register_value_state(JOB, "count")?;
    let key = KvStateKey::new("k").with_namespace("a*b");
    server.registry().put_value(id, key, "value")?;
    let address = server.start().await?;
    let mut stream = TcpStream::connect(address).await?;
    let malformed = KvStateInternalRequest::new(id, b"k");
    let valid = KvStateInternalRequest::new(id, b"k\x2aa*b");
    for (request_id, request) in [(-9, malformed), (17, valid)] {
        let bytes = MessageSerializer::serialize_request(request_id, &request)?;
        stream.write_all(&bytes).await?;
    }
    let first: Frame<KvStateInternalRequest> = MessageSerializer::read_frame(&mut stream).await?;
    let Frame::RequestFailure(failure) = first else {
        panic!("expected a request failure");
    };
    assert_eq!(failure.request_id, -9);
    assert!(matches!(
        failure.cause.exception(),
        KvStateException::BadRequest(_)
    ));
    let second: Frame<KvStateInternalRequest> = MessageSerializer::read_frame(&mut stream).await?;
    assert_eq!(
        second,
        Frame::RequestResult {
            request_id: 17,
            response: KvStateResponse::new(b"value"),
        }
    );
    server.shutdown().await;
    assert_eq!(stream.read(&mut [0]).await?, 0);
    let _rebound = TcpListener::bind(address).await?;
    Ok(())
}
