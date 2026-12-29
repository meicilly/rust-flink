//! YARN records, ApplicationMaster resource negotiation and NodeManager calls.
//!
//! Fields beyond this subset are skipped. Use [`apache`] for registration and
//! allocation against Apache ResourceManagers that reserve intermediate tags.
use super::{
    schema::{enumeration, message, redacted_debug},
    TokenProto,
};

message! {
    /// YARN application identifier.
    #[derive(Debug, Eq)]
    pub struct ApplicationIdProto {
        /// Application sequence in this RM epoch.
        1 optional id: i32,
        /// Epoch timestamp in milliseconds.
        2 optional cluster_timestamp: i64,
    }
}

message! {
    /// An ApplicationMaster attempt within an application.
    #[derive(Debug, Eq)]
    pub struct ApplicationAttemptIdProto {
        /// Owning application.
        1 optional application_id: ApplicationIdProto,
        /// Attempt sequence.
        2 optional attempt_id: i32,
    }
}

message! {
    /// Container identity including the packed failover epoch.
    #[derive(Debug, Eq)]
    pub struct ContainerIdProto {
        /// Application identity used by older clients.
        1 optional app_id: ApplicationIdProto,
        /// Application and attempt owning the container.
        2 optional app_attempt_id: ApplicationAttemptIdProto,
        /// Container sequence and epoch.
        3 optional id: i64,
    }
}

message! {
    /// NodeManager RPC endpoint.
    #[derive(Debug, Eq)]
    pub struct NodeIdProto {
        /// Node's host name.
        1 optional host: String,
        /// Container management port.
        2 optional port: i32,
    }
}

message! {
    /// Scheduler resource capability.
    #[derive(Debug, Eq)]
    pub struct ResourceProto {
        /// Memory in MiB.
        1 optional memory: i64,
        /// Virtual CPU cores.
        2 optional virtual_cores: i32,
    }
}

message! {
    /// Scheduling priority.
    #[derive(Debug, Eq)]
    pub struct PriorityProto {
        /// Numeric priority assigned by the AM.
        1 optional priority: i32,
    }
}

message! {
    /// Components of a YARN resource URL.
    #[derive(Debug, Eq)]
    pub struct URLProto {
        /// Filesystem scheme.
        1 optional scheme: String,
        /// Filesystem host.
        2 optional host: String,
        /// Port, or -1 for the scheme default.
        3 optional port: i32,
        /// Path and optional query.
        4 optional file: String,
        /// User information in the authority.
        5 optional user_info: String,
    }
}

enumeration! {
    /// Action taken during localization.
    pub enum LocalResourceTypeProto {
        Archive = 1 (ARCHIVE),
        File = 2 (FILE),
        Pattern = 3 (PATTERN),
    }
}

enumeration! {
    /// Scope of the NodeManager's localization cache.
    pub enum LocalResourceVisibilityProto {
        Public = 1 (PUBLIC),
        Private = 2 (PRIVATE),
        Application = 3 (APPLICATION),
    }
}

message! {
    /// A file or archive for localization by the NodeManager.
    #[derive(Debug, Eq)]
    pub struct LocalResourceProto {
        /// Remote resource location.
        1 optional resource: URLProto,
        /// Length in bytes.
        2 optional size: i64,
        /// Modification time in Unix milliseconds.
        3 optional timestamp: i64,
        /// Localization operation.
        4 optional resource_type: LocalResourceTypeProto,
        /// Cache scope.
        5 optional visibility: LocalResourceVisibilityProto,
        /// Pattern used for selective unpacking.
        6 optional pattern: String,
        /// Whether to upload the resource to the shared cache.
        7 optional should_be_uploaded_to_shared_cache: bool,
    }
}

message! {
    /// Container-relative name and localization metadata.
    #[derive(Debug, Eq)]
    pub struct StringLocalResourceMapProto {
        /// Name within the container.
        1 optional key: String,
        /// Location and cache attributes.
        2 optional value: LocalResourceProto,
    }
}

message! {
    /// Named binary payload for a NodeManager auxiliary service.
    #[derive(Eq)]
    pub struct StringBytesMapProto {
        /// Service name.
        1 optional key: String,
        /// Opaque service data.
        2 optional value: Vec<u8>,
    }
}
redacted_debug!(StringBytesMapProto);

message! {
    /// String map entry, including an environment variable.
    #[derive(Debug, Eq)]
    pub struct StringStringMapProto {
        /// Entry name.
        1 optional key: String,
        /// Entry value.
        2 optional value: String,
    }
}

enumeration! {
    /// Operation covered by an application ACL.
    pub enum ApplicationAccessTypeProto {
        ViewApp = 1 (APPACCESS_VIEW_APP),
        ModifyApp = 2 (APPACCESS_MODIFY_APP),
    }
}

message! {
    /// A YARN application permission and its user/group list.
    #[derive(Debug, Eq)]
    pub struct ApplicationACLMapProto {
        /// Application operation.
        1 optional access_type: ApplicationAccessTypeProto,
        /// Access control list in Hadoop text format.
        2 optional acl: String,
    }
}

message! {
    /// Instructions and credentials for starting a container.
    #[derive(Eq)]
    pub struct ContainerLaunchContextProto {
        /// Files to localize.
        1 repeated local_resources: StringLocalResourceMapProto,
        /// Serialized Hadoop credentials, including the HDTS header.
        2 optional tokens: Vec<u8>,
        /// Payloads passed to NodeManager auxiliary services.
        3 repeated service_data: StringBytesMapProto,
        /// Environment entries.
        4 repeated environment: StringStringMapProto,
        /// Shell commands in execution order.
        5 repeated command: String,
        /// Application view and modify permissions.
        6 repeated application_acls: ApplicationACLMapProto,
    }
}
redacted_debug!(ContainerLaunchContextProto);

message! {
    /// Remote exception and its chain of causes.
    #[derive(Debug, Eq)]
    pub struct SerializedExceptionProto {
        /// Exception message.
        1 optional message: String,
        /// Remote stack trace.
        2 optional trace: String,
        /// Java exception class.
        3 optional class_name: String,
        /// Underlying exception, if available.
        4 optional cause: Box<SerializedExceptionProto> as SerializedExceptionProto,
    }
}

enumeration! {
    /// Terminal outcome reported to the ResourceManager.
    pub enum FinalApplicationStatusProto {
        AppUndefined = 0 (APP_UNDEFINED),
        AppSucceeded = 1 (APP_SUCCEEDED),
        AppFailed = 2 (APP_FAILED),
        AppKilled = 3 (APP_KILLED),
        AppEnded = 4 (APP_ENDED),
    }
}

enumeration! {
    /// Lifecycle state reported by the NodeManager.
    pub enum ContainerStateProto {
        New = 1 (C_NEW),
        Running = 2 (C_RUNNING),
        Complete = 3 (C_COMPLETE),
    }
}

enumeration! {
    /// ResourceManager instruction returned with an allocation.
    pub enum AMCommandProto {
        Resync = 1 (AM_RESYNC),
        Shutdown = 2 (AM_SHUTDOWN),
    }
}

message! {
    /// An allocated container, including its NodeManager authorization.
    #[derive(Debug, Eq)]
    pub struct ContainerProto {
        /// Assigned identity.
        1 optional id: ContainerIdProto,
        /// NodeManager RPC address.
        2 optional node_id: NodeIdProto,
        /// NodeManager HTTP address.
        3 optional node_http_address: String,
        /// Granted resources.
        4 optional resource: ResourceProto,
        /// Priority matched to the request.
        5 optional priority: PriorityProto,
        /// Token authorizing this container's launch.
        6 optional container_token: TokenProto,
    }
}

message! {
    /// Current or final state of a container.
    #[derive(Debug, Eq)]
    pub struct ContainerStatusProto {
        /// Container being reported.
        1 optional container_id: ContainerIdProto,
        /// Current lifecycle state.
        2 optional state: ContainerStateProto,
        /// Diagnostics from the NodeManager.
        3 optional diagnostics: String,
        /// Process exit status or YARN failure code.
        4 optional exit_status: i32,
    }
}

impl ContainerStatusProto {
    /// Return the diagnostics or the Hadoop default.
    pub fn diagnostics(&self) -> &str {
        self.diagnostics.as_deref().unwrap_or("N/A")
    }

    /// Return the exit code or YARN's invalid status when absent.
    pub fn exit_status(&self) -> i32 {
        self.exit_status.unwrap_or(-1000)
    }
}

message! {
    /// Desired container count for a capability, priority and location.
    #[derive(Debug, Eq)]
    pub struct ResourceRequestProto {
        /// Request priority.
        1 optional priority: PriorityProto,
        /// Host, rack or wildcard location.
        2 optional resource_name: String,
        /// Resources per container.
        3 optional capability: ResourceProto,
        /// Desired count, including zero to cancel a request.
        4 optional num_containers: i32,
        /// Whether scheduling may relax the locality constraint.
        5 optional relax_locality: bool,
        /// Node label constraint.
        6 optional node_label_expression: String,
    }
}

impl ResourceRequestProto {
    /// Hadoop permits locality relaxation by default.
    pub fn relax_locality(&self) -> bool {
        self.relax_locality.unwrap_or(true)
    }
}

message! {
    /// Register an ApplicationMaster with the ResourceManager.
    #[derive(Debug, Eq)]
    pub struct RegisterApplicationMasterRequestProto {
        /// ApplicationMaster host.
        1 optional host: String,
        /// ApplicationMaster RPC port.
        2 optional rpc_port: i32,
        /// Web interface for tracking the application.
        3 optional tracking_url: String,
    }
}

message! {
    /// Unregister an ApplicationMaster and report its final status.
    #[derive(Debug, Eq)]
    pub struct FinishApplicationMasterRequestProto {
        /// Final diagnostic information.
        1 optional diagnostics: String,
        /// Final tracking address.
        2 optional tracking_url: String,
        /// Terminal application outcome.
        3 optional final_application_status: FinalApplicationStatusProto,
    }
}

message! {
    /// Acknowledgment of an unregister request.
    #[derive(Debug, Eq)]
    pub struct FinishApplicationMasterResponseProto {
        /// Whether the ResourceManager has completed unregistration.
        1 optional is_unregistered: bool,
    }
}

// The extra tags used by Apache can overlap the compact fields, even with the
// same wire type (queue versus ACL). Select the schema before parsing.
macro_rules! amrm_layout {
    (queue = $queue:literal, response_id = $response:literal, progress = $progress:literal,
     num_cluster_nodes = $nodes:literal $(, previous_nm_tokens = $previous:literal, nm_tokens = $tokens:literal)?) => {
        message! {
            /// Resource limits and credentials returned at registration.
            #[derive(Eq)]
            pub struct RegisterApplicationMasterResponseProto {
                /// Largest capability allowed for one container.
                1 optional maximum_capability: ResourceProto,
                /// Key for validating client-to-AM tokens.
                2 optional client_to_am_token_master_key: Vec<u8>,
                /// Queue selected by the scheduler.
                $queue optional queue: String,
                $(
                    /// NodeManager credentials for containers surviving an AM restart.
                    $previous repeated nm_tokens_from_previous_attempts: NMTokenProto,
                )?
            }
        }
        redacted_debug!(RegisterApplicationMasterResponseProto);

        message! {
            /// Heartbeat carrying new resource requests and releases.
            #[derive(Debug)]
            pub struct AllocateRequestProto {
                /// Per-location resource requests.
                1 repeated ask: ResourceRequestProto,
                /// Containers returned to the scheduler.
                2 repeated release: ContainerIdProto,
                /// Last allocation response processed by the AM.
                $response optional response_id: i32,
                /// Application progress as a single-precision fraction.
                $progress optional progress: f32,
            }
        }

        message! {
            /// ResourceManager heartbeat response.
            #[derive(Debug, Eq)]
            pub struct AllocateResponseProto {
                /// Exceptional instruction for the AM.
                1 optional a_m_command: AMCommandProto,
                /// Sequence number for the next heartbeat.
                2 optional response_id: i32,
                /// Newly granted containers.
                3 repeated allocated_containers: ContainerProto,
                /// Containers that have finished.
                4 repeated completed_container_statuses: ContainerStatusProto,
                /// Available scheduler headroom.
                5 optional limit: ResourceProto,
                /// Number of nodes in the cluster.
                $nodes optional num_cluster_nodes: i32,
                $(
                    /// RPC credentials issued per node, distinct from container launch tokens.
                    $tokens repeated nm_tokens: NMTokenProto,
                )?
            }
        }
    };
}

amrm_layout!(
    queue = 3,
    response_id = 3,
    progress = 4,
    num_cluster_nodes = 6
);

/// Apache `yarn_service_protos.proto` layouts for the three AMRM records with
/// intervening ACL, previous container, blacklist and node report fields.
/// Other records use the same tags as their counterparts in the parent module.
pub mod apache {
    use super::{
        message, redacted_debug, AMCommandProto, ContainerIdProto, ContainerProto,
        ContainerStatusProto, NodeIdProto, ResourceProto, ResourceRequestProto, TokenProto,
    };

    message! {
        /// A scheduler-issued credential for one NodeManager RPC endpoint.
        #[derive(Eq)]
        pub struct NMTokenProto {
            /// Node to which this token belongs.
            1 optional node_id: NodeIdProto,
            /// SASL credential for the application attempt.
            2 optional token: TokenProto,
        }
    }
    redacted_debug!(NMTokenProto);

    amrm_layout!(
        queue = 5,
        response_id = 4,
        progress = 5,
        num_cluster_nodes = 7,
        previous_nm_tokens = 6,
        nm_tokens = 9
    );
}

message! {
    /// One container launch and the token authorizing it.
    #[derive(Debug, Eq)]
    pub struct StartContainerRequestProto {
        /// Files, credentials and process configuration.
        1 optional container_launch_context: ContainerLaunchContextProto,
        /// Container token obtained from an allocation.
        2 optional container_token: TokenProto,
    }
}

message! {
    /// Launch several containers on a NodeManager.
    #[derive(Debug, Eq)]
    pub struct StartContainersRequestProto {
        /// Individual launches in request order.
        1 repeated start_container_request: StartContainerRequestProto,
    }
}

message! {
    /// A failure attributed to one container in a batch.
    #[derive(Debug, Eq)]
    pub struct ContainerExceptionMapProto {
        /// Failed container.
        1 optional container_id: ContainerIdProto,
        /// Remote exception details.
        2 optional exception: SerializedExceptionProto,
    }
}

message! {
    /// Per-container results and auxiliary service metadata.
    #[derive(Debug, Eq)]
    pub struct StartContainersResponseProto {
        /// Metadata returned by auxiliary services.
        1 repeated services_meta_data: StringBytesMapProto,
        /// Containers started successfully.
        2 repeated succeeded_requests: ContainerIdProto,
        /// Individual launch failures.
        3 repeated failed_requests: ContainerExceptionMapProto,
    }
}

message! {
    /// Stop the listed containers.
    #[derive(Debug, Eq)]
    pub struct StopContainersRequestProto {
        /// Containers to stop.
        1 repeated container_id: ContainerIdProto,
    }
}

message! {
    /// Per-container results of a stop request.
    #[derive(Debug, Eq)]
    pub struct StopContainersResponseProto {
        /// Containers stopped successfully.
        1 repeated succeeded_requests: ContainerIdProto,
        /// Individual stop failures.
        2 repeated failed_requests: ContainerExceptionMapProto,
    }
}

message! {
    /// Query a NodeManager for current container states.
    #[derive(Debug, Eq)]
    pub struct GetContainerStatusesRequestProto {
        /// Containers to query.
        1 repeated container_id: ContainerIdProto,
    }
}

message! {
    /// NodeManager states and failures for a batch of queries.
    #[derive(Debug, Eq)]
    pub struct GetContainerStatusesResponseProto {
        /// Successfully retrieved container states.
        1 repeated status: ContainerStatusProto,
        /// Individual query failures.
        2 repeated failed_requests: ContainerExceptionMapProto,
    }
}
