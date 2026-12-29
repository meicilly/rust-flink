//! Offline wire peers for exercising YARN clients through their public APIs.
#![deny(missing_docs)]

pub mod hrpc_harness;
pub mod sasl_harness;
pub mod tls_harness;
pub mod token_harness;

use std::{future::Future, net::SocketAddr, time::Duration};
use tokio::{net::TcpListener, time::timeout};

/// Reserve a loopback port, retaining the bound socket until the peer accepts.
pub async fn listen() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    (listener, address)
}

/// Drive both sides under one deadline so peer assertions propagate to the test.
pub async fn exchange<S: Future, C: Future>(server: S, client: C) -> (S::Output, C::Output) {
    timeout(Duration::from_secs(15), async {
        tokio::join!(server, client)
    })
    .await
    .expect("YARN loopback exchange stalled")
}
