use async_trait::async_trait;
use flink_rpc::FencingToken;
use rh_common_error::{Result, RhError};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LeaderSessionID(pub [u8; 16]);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JobMasterId(pub LeaderSessionID);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ResourceManagerId(pub LeaderSessionID);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DispatcherId(pub LeaderSessionID);
impl FencingToken for JobMasterId {}
impl FencingToken for ResourceManagerId {}
impl FencingToken for DispatcherId {}

pub trait LeaderContender: Send + Sync {
    fn grant_leadership(&self, session: LeaderSessionID);
    fn revoke_leadership(&self);
    fn handle_error(&self, error: RhError);
}

pub trait LeaderElectionService: Send + Sync {
    fn create_leader_election(&self, component_id: &str) -> Result<Box<dyn LeaderElection>>;
}

#[async_trait]
pub trait LeaderElection: Send + Sync {
    fn start_leader_election(&mut self, contender: Arc<dyn LeaderContender>) -> Result<()>;
    async fn confirm_leadership(&self, session: LeaderSessionID, address: &str) -> Result<()>;
    async fn has_leadership(&self, session: LeaderSessionID) -> Result<bool>;
    fn close(&mut self) -> Result<()>;
}

pub trait LeaderRetrievalListener: Send + Sync {
    fn notify_leader_address(&self, leader: Option<(&str, LeaderSessionID)>);
    fn handle_error(&self, error: RhError);
}

pub trait LeaderRetrievalService: Send + Sync {
    fn start(&mut self, listener: Arc<dyn LeaderRetrievalListener>) -> Result<()>;
    fn stop(&mut self) -> Result<()>;
}
