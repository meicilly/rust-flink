//! A real REST v2 endpoint with access to its backing session registry.

use crate::{fixtures::run_scenario, TestResult};
use flink_sql_gateway::{SqlGatewayRestServer, SqlGatewayService};
use flink_test_utils::PortAllocator;
use std::future::Future;
use tokio::net::TcpListener;

pub struct Gateway {
    pub endpoint: String,
    pub jdbc_url: String,
    pub service: SqlGatewayService,
}

pub async fn with_gateway<F>(test: impl FnOnce(Gateway) -> F) -> TestResult
where
    F: Future<Output = TestResult> + Send + 'static,
{
    let lease = PortAllocator::allocate_one()?;
    let service = SqlGatewayService::new();
    let server = SqlGatewayRestServer::bind(("127.0.0.1", lease.port()), service.clone()).await?;
    let address = server.local_addr();
    let result = run_scenario(test(Gateway {
        endpoint: format!("http://{address}"),
        jdbc_url: format!("jdbc:flink://{address}"),
        service,
    }))
    .await;
    server.shutdown().await?;
    // Check the listener was released while the port is still leased to us.
    drop(TcpListener::bind(address).await?);
    result
}
