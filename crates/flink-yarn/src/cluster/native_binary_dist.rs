//! Localization and launch of the native JobManager and TaskManager.
use super::FLINK_CONF_FILENAME;
use crate::{
    ContainerLaunchContext, ContainerLaunchContextBuilder, ResourceType, Visibility,
    YarnApplicationFileUploader, YarnResourceSource,
};
use rh_common_error::Result;

/// Identifies native submissions independently of the AM's local configuration.
/// A similarly named user artifact alone must never change the executable.
const TM_BINARY_ENV: &str = "_FLINK_TM_BINARY";

/// Native executables and optional application files shared by YARN containers.
///
/// The descriptor supplies the rendered configuration for each new application.
/// Sources can be mixed, for example a local JobManager and a shared HDFS
/// TaskManager. Shared files retain their original URIs and ownership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeBinaryDistribution {
    job_manager: YarnResourceSource,
    task_manager: YarnResourceSource,
    job_graph: Option<YarnResourceSource>,
    artifacts: Vec<(String, YarnResourceSource)>,
}

impl NativeBinaryDistribution {
    /// Container-relative JobManager executable.
    pub const JOB_MANAGER_BINARY: &'static str = "flink-jobmanager";
    /// Container-relative TaskManager executable.
    pub const TASK_MANAGER_BINARY: &'static str = "flink-taskmanager";
    /// Opaque, serialized job graph exposed to the AM via `FLINK_JOB_GRAPH_FILE`.
    pub const JOB_GRAPH_FILENAME: &'static str = "jobgraph";

    /// Choose the source of each executable independently.
    pub fn new(job_manager: YarnResourceSource, task_manager: YarnResourceSource) -> Self {
        Self {
            job_manager,
            task_manager,
            job_graph: None,
            artifacts: Vec::new(),
        }
    }

    /// Supply both executables as in-memory images.
    pub fn from_bytes(job_manager: impl Into<Vec<u8>>, task_manager: impl Into<Vec<u8>>) -> Self {
        Self::new(
            YarnResourceSource::Bytes(job_manager.into()),
            YarnResourceSource::Bytes(task_manager.into()),
        )
    }

    /// Copy both executables from local paths or `file://` URIs at deployment time.
    pub fn from_local_paths(
        job_manager: impl Into<String>,
        task_manager: impl Into<String>,
    ) -> Self {
        Self::new(
            YarnResourceSource::LocalPath(job_manager.into()),
            YarnResourceSource::LocalPath(task_manager.into()),
        )
    }

    /// Use two pre-staged executables without copying them into application storage.
    pub fn from_remote_uris(
        job_manager: impl Into<String>,
        task_manager: impl Into<String>,
    ) -> Self {
        Self::new(
            YarnResourceSource::RemoteUri(job_manager.into()),
            YarnResourceSource::RemoteUri(task_manager.into()),
        )
    }

    /// Include the exact serialized graph bytes without decoding or rewriting them.
    pub fn with_job_graph(self, graph: impl Into<Vec<u8>>) -> Self {
        self.with_job_graph_source(YarnResourceSource::Bytes(graph.into()))
    }

    /// Supply an existing graph using the same upload or read-only policy as a binary.
    pub fn with_job_graph_source(mut self, source: YarnResourceSource) -> Self {
        self.job_graph = Some(source);
        self
    }

    /// Localized graph filename, if a graph was supplied for this distribution.
    pub fn job_graph_file(&self) -> Option<&'static str> {
        self.job_graph.as_ref().map(|_| Self::JOB_GRAPH_FILENAME)
    }

    /// Localize a user file under a container-relative key. Staging rejects
    /// unsafe keys and collisions, including collisions with the executables.
    pub fn with_artifact(mut self, key: impl Into<String>, source: YarnResourceSource) -> Self {
        self.artifacts.push((key.into(), source));
        self
    }

    /// Add this distribution and the rendered `config.yaml` to an open transaction.
    /// The caller retains ownership of the transaction until submission succeeds.
    pub fn stage(
        &self,
        uploader: &mut YarnApplicationFileUploader<'_>,
        rendered_config: &[u8],
    ) -> Result<()> {
        let executables = [
            (Self::JOB_MANAGER_BINARY, &self.job_manager),
            (Self::TASK_MANAGER_BINARY, &self.task_manager),
        ];
        let graph = self
            .job_graph
            .as_ref()
            .map(|source| (Self::JOB_GRAPH_FILENAME, source));
        let artifacts = self
            .artifacts
            .iter()
            .map(|(key, source)| (key.as_str(), source));
        for (key, source) in executables.into_iter().chain(graph).chain(artifacts) {
            uploader.register_single_local_resource(
                key,
                source,
                Visibility::Application,
                ResourceType::File,
            )?;
        }
        uploader.upload_bytes(
            FLINK_CONF_FILENAME,
            rendered_config,
            Visibility::Application,
            ResourceType::File,
        )?;
        Ok(())
    }

    fn command(binary: &str) -> ContainerLaunchContextBuilder {
        ContainerLaunchContextBuilder::new(format!("./{binary}"))
            .args(["--serve"])
            .env("FLINK_CONFIG_FILE", FLINK_CONF_FILENAME)
    }

    /// Start a long-running native AM with the localized graph, when supplied.
    pub fn job_manager_command(&self) -> ContainerLaunchContextBuilder {
        let mut command =
            Self::command(Self::JOB_MANAGER_BINARY).env(TM_BINARY_ENV, Self::TASK_MANAGER_BINARY);
        if let Some(file) = self.job_graph_file() {
            command = command.env("FLINK_JOB_GRAPH_FILE", file);
        }
        command
    }

    /// Start the localized TaskManager with the same configuration as the AM.
    pub fn task_manager_command() -> ContainerLaunchContextBuilder {
        Self::command(Self::TASK_MANAGER_BINARY)
    }

    /// Check the explicit native launch selection carried by the AM submission.
    pub(crate) fn is_native(am: &ContainerLaunchContext) -> bool {
        am.environment
            .get(TM_BINARY_ENV)
            .is_some_and(|binary| binary == Self::TASK_MANAGER_BINARY)
    }
}
