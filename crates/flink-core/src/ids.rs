use serde::{Deserialize, Serialize};
use std::{
    fmt,
    hash::{Hash, Hasher},
    str::FromStr,
};
use uuid::Uuid;

// uuid::serde::simple expects borrowed strings, but REST clients may pass owned JSON.
fn deserialize_id<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Uuid, D::Error> {
    let text = String::deserialize(de)?;
    if text.len() != 32 {
        return Err(serde::de::Error::custom("expected a 32-digit Flink ID"));
    }
    Uuid::parse_str(&text).map_err(serde::de::Error::custom)
}

// AbstractID is rendered as 32 hex digits, lower 64-bit word first.
macro_rules! abstract_ids {
    ($($id:ident),+ $(,)?) => {$(
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        pub struct $id(#[serde(serialize_with = "uuid::serde::simple::serialize", deserialize_with = "deserialize_id")] Uuid);

        impl $id {
            pub fn new() -> Self { Self(Uuid::new_v4()) }
            pub const fn from_bytes(bytes: [u8; 16]) -> Self { Self(Uuid::from_bytes(bytes)) }
            pub const fn as_bytes(&self) -> &[u8; 16] { self.0.as_bytes() }
            pub fn from_parts(lower: u64, upper: u64) -> Self {
                Self(Uuid::from_u64_pair(lower, upper))
            }
        }
        impl Default for $id { fn default() -> Self { Self::new() } }
        impl fmt::Display for $id {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.simple().fmt(f) }
        }
        impl FromStr for $id {
            type Err = uuid::Error;
            fn from_str(s: &str) -> Result<Self, Self::Err> { Uuid::parse_str(s).map(Self) }
        }
    )+};
}

abstract_ids!(
    JobID,
    JobVertexID,
    OperatorID,
    ExecutionGraphID,
    AllocationID,
    IntermediateDataSetID
);

/// As in ResourceID.java, metadata is diagnostic and does not affect identity.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceID {
    pub resource_id: String,
    pub metadata: String,
}

impl ResourceID {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            resource_id: id.into(),
            metadata: String::new(),
        }
    }
}
impl PartialEq for ResourceID {
    fn eq(&self, other: &Self) -> bool {
        self.resource_id == other.resource_id
    }
}
impl Eq for ResourceID {}
impl Hash for ResourceID {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.resource_id.hash(state);
    }
}
impl fmt::Display for ResourceID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.resource_id.fmt(f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SubtaskIndex(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct AttemptNumber(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExecutionVertexID {
    pub job_vertex_id: JobVertexID,
    pub subtask_index: SubtaskIndex,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExecutionAttemptID {
    pub execution_graph_id: ExecutionGraphID,
    pub execution_vertex_id: ExecutionVertexID,
    pub attempt_number: AttemptNumber,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IntermediateResultPartitionID {
    pub intermediate_data_set_id: IntermediateDataSetID,
    pub partition_number: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ResultPartitionID {
    pub partition_id: IntermediateResultPartitionID,
    pub producer_id: ExecutionAttemptID,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn abstract_id_word_order_and_resource_identity() {
        let id = JobID::from_parts(1, 2);
        assert_eq!(id.to_string(), "00000000000000010000000000000002");
        assert_eq!(id.to_string().parse(), Ok(id));
        let mut resource = ResourceID::new("tm");
        resource.metadata = "host".into();
        assert_eq!(resource, ResourceID::new("tm"));
    }
}
