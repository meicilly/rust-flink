//! Backend samples are separate from the REST projection. The monitor derives
//! levels and subtask numbers consistently for all sample providers.
use crate::{dto::now_ms, JobVertexInfo};
use flink_core::KeyGroupRangeAssignment;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Serialize;

#[derive(Debug, Clone)]
pub struct BackPressureSample {
    pub end_timestamp: i64,
    /// One measurement per subtask in index order.
    pub subtasks: Vec<SubtaskSample>,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubtaskSample {
    pub ratio: f64,
    pub idle_ratio: f64,
    pub busy_ratio: f64,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct BackPressureInfo {
    status: &'static str,
    backpressure_level: &'static str,
    end_timestamp: i64,
    subtasks: Vec<SubtaskInfo>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct SubtaskInfo {
    subtask: usize,
    backpressure_level: &'static str,
    #[serde(flatten)]
    sample: SubtaskSample,
}

fn level(ratio: f64) -> &'static str {
    if ratio <= 0.10 {
        "ok"
    } else if ratio <= 0.50 {
        "low"
    } else {
        "high"
    }
}

impl JobVertexInfo {
    pub(crate) fn subtask_count(&self) -> Result<usize> {
        // Legacy counter reports use -1 for an unknown parallelism.
        let count = self.parallelism.max(1);
        if count > i64::from(KeyGroupRangeAssignment::UPPER_BOUND_MAX_PARALLELISM) {
            return Err(RhError::new(
                ErrorCode::Internal,
                "Invalid vertex parallelism",
            ));
        }
        Ok(count as usize)
    }
}

impl BackPressureSample {
    pub(crate) fn valid_for(&self, parallelism: i64) -> bool {
        (parallelism < 0 || self.subtasks.len() as i64 == parallelism)
            && !self.subtasks.is_empty()
            && self.subtasks.iter().all(|s| {
                [s.ratio, s.idle_ratio, s.busy_ratio]
                    .into_iter()
                    .all(|r| (0.0..=1.0).contains(&r))
            })
    }

    pub(crate) fn resolve(vertex: &JobVertexInfo, sample: Option<Self>) -> Result<Self> {
        if let Some(sample) = sample {
            if !sample.valid_for(vertex.parallelism) {
                return Err(RhError::new(
                    ErrorCode::Internal,
                    "Invalid backpressure sample",
                ));
            }
            return Ok(sample);
        }
        let count = vertex.subtask_count()?;
        let subtasks = (0..count)
            .map(|index| {
                let ratio = if vertex.status.is_terminal() {
                    0.0
                } else {
                    [0.05, 0.25, 0.75][index % 3]
                };
                let idle_ratio = if vertex.status.is_terminal() {
                    1.0
                } else {
                    0.1
                };
                SubtaskSample {
                    ratio,
                    idle_ratio,
                    busy_ratio: 1.0 - ratio - idle_ratio,
                }
            })
            .collect();
        Ok(Self {
            end_timestamp: now_ms(),
            subtasks,
        })
    }
}

impl BackPressureInfo {
    pub(crate) fn new(vertex: &JobVertexInfo, sample: Option<BackPressureSample>) -> Result<Self> {
        let sample = BackPressureSample::resolve(vertex, sample)?;
        let max = sample.subtasks.iter().map(|s| s.ratio).fold(0.0, f64::max);
        let subtasks = sample
            .subtasks
            .into_iter()
            .enumerate()
            .map(|(subtask, sample)| SubtaskInfo {
                subtask,
                backpressure_level: level(sample.ratio),
                sample,
            })
            .collect();
        Ok(Self {
            status: "ok",
            backpressure_level: level(max),
            end_timestamp: sample.end_timestamp,
            subtasks,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FlameGraphType {
    OnCpu,
    OffCpu,
    Full,
}

impl FlameGraphType {
    pub(crate) fn parse(value: Option<&str>) -> Result<Self> {
        match value.unwrap_or("on_cpu").to_ascii_lowercase().as_str() {
            "on_cpu" | "on-cpu" => Ok(Self::OnCpu),
            "off_cpu" | "off-cpu" => Ok(Self::OffCpu),
            "full" => Ok(Self::Full),
            _ => Err(RhError::new(
                ErrorCode::Config,
                "Expected type=on_cpu, off_cpu or full",
            )),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct FlameGraphNode {
    pub name: String,
    pub value: u64,
    pub children: Vec<FlameGraphNode>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FlameGraphSample {
    pub end_timestamp: i64,
    pub data: FlameGraphNode,
}

#[derive(Serialize)]
pub(crate) struct FlameGraphInfo {
    #[serde(rename = "type")]
    kind: FlameGraphType,
    #[serde(rename = "graphType")]
    graph_type: FlameGraphType,
    #[serde(flatten)]
    sample: FlameGraphSample,
}

impl FlameGraphInfo {
    pub(crate) fn new(
        vertex: &JobVertexInfo,
        kind: FlameGraphType,
        subtask: Option<usize>,
        sample: Option<FlameGraphSample>,
    ) -> Self {
        let sample = sample.unwrap_or_else(|| {
            // One aggregate branch per activity, with inclusive sample counts.
            let count = if subtask.is_some() {
                1
            } else {
                vertex.parallelism.max(1) as u64
            };
            let mut children = Vec::new();
            if kind != FlameGraphType::OffCpu {
                children.push(FlameGraphNode {
                    name: "StreamTask.processInput".into(),
                    value: count,
                    children: vec![],
                });
            }
            if kind != FlameGraphType::OnCpu {
                children.push(FlameGraphNode {
                    name: "StreamTask.waitForInput".into(),
                    value: count,
                    children: vec![],
                });
            }
            let value = children.iter().map(|node| node.value).sum();
            FlameGraphSample {
                end_timestamp: now_ms(),
                data: FlameGraphNode {
                    name: "root".into(),
                    value,
                    children: vec![FlameGraphNode {
                        name: vertex.name.clone(),
                        value,
                        children,
                    }],
                },
            }
        });
        Self {
            kind,
            graph_type: kind,
            sample,
        }
    }
}
