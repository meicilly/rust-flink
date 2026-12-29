//! Independent fixtures for TFramedTransport + strict TBinaryProtocol.
//! These tests deliberately don't use the catalog's encoder or decoder.
use flink_table_api::{HiveCatalog, HiveCatalogConfig, MockHiveMetastoreServer, Result};
use rh_common_error::ErrorCode;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

fn frame(kind: u8, method: &str, seq: i32, fields: &[u8]) -> Vec<u8> {
    let size = 12 + method.len() + fields.len() + 1;
    let mut frame = (size as u32).to_be_bytes().to_vec();
    frame.extend([0x80, 0x01, 0, kind]);
    frame.extend((method.len() as i32).to_be_bytes());
    frame.extend(method.as_bytes());
    frame.extend(seq.to_be_bytes());
    frame.extend(fields);
    frame.push(0); // STOP
    frame
}

fn expect_frame(stream: &mut TcpStream, expected: Vec<u8>) -> Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    let mut received = vec![0; expected.len()];
    stream.read_exact(&mut received)?;
    assert_eq!(received, expected);
    Ok(())
}

#[test]
fn raw_thrift_client_can_create_and_enumerate_on_one_connection() -> Result<()> {
    let mock = MockHiveMetastoreServer::start()?;
    let mut stream = TcpStream::connect(mock.addr())?;
    // create_database_args.database (STRUCT 1) contains Database.name (STRING 1).
    let create = frame(
        1,
        "create_database",
        42,
        b"\x0c\0\x01\x0b\0\x01\0\0\0\x02db\0",
    );
    stream.write_all(&create[..2])?;
    stream.write_all(&create[2..])?;
    expect_frame(&mut stream, frame(2, "create_database", 42, &[]))?;

    stream.write_all(&frame(1, "get_all_databases", 43, &[]))?;
    // Result field 0 is a LIST of two strings.
    let list = b"\x0f\0\0\x0b\0\0\0\x02\0\0\0\x02db\0\0\0\x07default";
    expect_frame(&mut stream, frame(2, "get_all_databases", 43, list))?;
    Ok(())
}

#[test]
fn malformed_or_oversized_frames_are_isolated_from_other_connections() -> Result<()> {
    let mock = MockHiveMetastoreServer::start()?;
    for bytes in [
        vec![0xff; 4],
        vec![0; 4],
        frame(1, "get_database", 1, b"\x0b\0\x01\xff\xff\xff\xff"),
        frame(1, "get_all_databases", 1, b"\0\x01"),
    ] {
        let mut stream = TcpStream::connect(mock.addr())?;
        stream.set_read_timeout(Some(Duration::from_secs(2)))?;
        stream.write_all(&bytes)?;
        assert_eq!(stream.read(&mut [0])?, 0);
    }
    HiveCatalog::new(
        "live",
        HiveCatalogConfig::default().with_metastore_uris(mock.uri()),
    )?;
    Ok(())
}

#[test]
fn client_checks_wire_method_and_sequence_before_accepting_replies() -> Result<()> {
    for (method, seq) in [("get_database", 2), ("get_table", 1)] {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let uri = format!("thrift://{}", listener.local_addr()?);
        let peer = thread::spawn(move || -> Result<()> {
            let (mut stream, _) = listener.accept()?;
            let name = b"\x0b\0\x01\0\0\0\x07default";
            expect_frame(&mut stream, frame(1, "get_database", 1, name))?;
            stream.write_all(&frame(2, method, seq, b"\x0c\0\0\0"))?;
            Ok(())
        });
        let result = HiveCatalog::new(
            "remote",
            HiveCatalogConfig::default().with_metastore_uris(uri),
        );
        peer.join().unwrap()?;
        let Err(error) = result else {
            panic!("mismatched reply was accepted")
        };
        assert_eq!(error.code(), ErrorCode::Rpc);
        assert!(error.message.contains("mismatched"));
    }
    Ok(())
}
