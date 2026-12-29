//! Conversion at the boundary between the driver and Apache YARN records.
use super::super::rpc;
use crate::{
    config_error, ipc::*, ApplicationId, Container, ContainerId, ContainerLaunchContext,
    ContainerRequest, ContainerStatus, LocalResource, ResourceSpec, ResourceType, Visibility,
};
use flink_filesystems::Path;
use rh_common_error::{Result, RhError};
use std::net::Ipv6Addr;

impl TryFrom<ContainerId> for ContainerIdProto {
    type Error = RhError;

    fn try_from(id: ContainerId) -> Result<Self> {
        let invalid = || config_error("invalid YARN container ID");
        let app = ApplicationIdProto {
            id: Some(id.application_id.id.try_into().map_err(|_| invalid())?),
            cluster_timestamp: Some(
                id.application_id
                    .cluster_timestamp
                    .try_into()
                    .map_err(|_| invalid())?,
            ),
        };
        let attempt = i32::try_from(id.attempt).map_err(|_| invalid())?;
        if attempt == 0 {
            return Err(invalid());
        }
        Ok(Self {
            app_id: None,
            app_attempt_id: Some(ApplicationAttemptIdProto {
                application_id: Some(app),
                attempt_id: Some(attempt),
            }),
            // Preserve the packed epoch bits even when Java's long is negative.
            id: Some(id.sequence as i64),
        })
    }
}

impl TryFrom<&ContainerIdProto> for ContainerId {
    type Error = RhError;

    fn try_from(value: &ContainerIdProto) -> Result<Self> {
        let invalid = || rpc("invalid YARN container ID");
        let attempt = value.app_attempt_id.as_ref().ok_or_else(invalid)?;
        let app = attempt
            .application_id
            .as_ref()
            .or(value.app_id.as_ref())
            .ok_or_else(invalid)?;
        if value.app_id.as_ref().is_some_and(|legacy| legacy != app) {
            return Err(invalid());
        }
        let attempt = attempt.attempt_id.filter(|n| *n > 0).ok_or_else(invalid)?;
        Ok(Self {
            application_id: ApplicationId::new(
                app.cluster_timestamp
                    .ok_or_else(invalid)?
                    .try_into()
                    .map_err(|_| invalid())?,
                app.id
                    .ok_or_else(invalid)?
                    .try_into()
                    .map_err(|_| invalid())?,
            ),
            attempt: attempt as u32,
            sequence: value.id.ok_or_else(invalid)? as u64,
        })
    }
}

pub(super) fn container_id(
    id: Option<&ContainerIdProto>,
    app: ApplicationId,
) -> Result<ContainerId> {
    let id = ContainerId::try_from(id.ok_or_else(|| rpc("missing YARN container ID"))?)?;
    if id.application_id != app {
        return Err(rpc("foreign YARN container ID"));
    }
    Ok(id)
}

pub(super) fn ask(priority: i32, request: &ContainerRequest, count: i32) -> ResourceRequestProto {
    ResourceRequestProto {
        priority: Some(PriorityProto {
            priority: Some(priority),
        }),
        resource_name: Some("*".into()),
        capability: Some(ResourceProto {
            memory: Some(request.resource.memory_mb.into()),
            virtual_cores: Some(request.resource.vcores as i32),
        }),
        num_containers: Some(count),
        relax_locality: Some(true),
        node_label_expression: request.node_label.clone(),
    }
}

pub(super) fn grant(
    id: ContainerId,
    request: &ContainerRequest,
    value: &ContainerProto,
) -> Result<Container> {
    let invalid = || rpc("invalid YARN resource grant");
    let resource = value.resource.as_ref().ok_or_else(invalid)?;
    let resource = ResourceSpec::new(
        resource
            .memory
            .and_then(|n| n.try_into().ok())
            .ok_or_else(invalid)?,
        resource
            .virtual_cores
            .and_then(|n| n.try_into().ok())
            .ok_or_else(invalid)?,
    );
    resource.validate().map_err(|_| invalid())?;
    Ok(Container {
        id,
        request_id: request.request_id,
        node_id: node_address(value.node_id.as_ref())?,
        resource,
        node_label: request.node_label.clone(),
    })
}

pub(super) fn node_address(node: Option<&NodeIdProto>) -> Result<String> {
    let invalid = || rpc("invalid YARN NodeManager address");
    let node = node.ok_or_else(invalid)?;
    let port = node
        .port
        .and_then(|n| u16::try_from(n).ok())
        .filter(|n| *n != 0)
        .ok_or_else(invalid)?;
    let host = node.host.as_deref().ok_or_else(invalid)?;
    if host.parse::<Ipv6Addr>().is_ok() {
        Ok(format!("[{host}]:{port}"))
    } else if !host.is_empty()
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
    {
        Ok(format!("{host}:{port}"))
    } else {
        Err(invalid())
    }
}

pub(super) fn completion(
    status: ContainerStatusProto,
    app: ApplicationId,
) -> Result<ContainerStatus> {
    Ok(ContainerStatus {
        container_id: container_id(status.container_id.as_ref(), app)?,
        exit_status: status.exit_status().into(),
        diagnostics: status.diagnostics.unwrap_or_default(),
    })
}

fn resource_url(uri: &str) -> Result<URLProto> {
    let path = Path::parse(uri)?;
    let mut url = URLProto {
        scheme: Some(path.scheme().to_owned()),
        file: Some(path.path().to_owned()),
        port: Some(-1),
        ..Default::default()
    };
    let Some(authority) = path.authority() else {
        return Ok(url);
    };
    let authority = match authority.rsplit_once('@') {
        Some((user, host)) => {
            url.user_info = Some(user.to_owned());
            host
        }
        None => authority,
    };
    let invalid = || config_error("invalid authority in YARN local resource URL");
    let (host, suffix) = if let Some(ip) = authority.strip_prefix('[') {
        let (ip, suffix) = ip.split_once(']').ok_or_else(invalid)?;
        ip.parse::<Ipv6Addr>().map_err(|_| invalid())?;
        (ip, suffix)
    } else {
        authority.split_at(authority.find(':').unwrap_or(authority.len()))
    };
    if host.is_empty() {
        return Err(invalid());
    }
    if !suffix.is_empty() {
        let port = suffix
            .strip_prefix(':')
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or_else(invalid)?;
        url.port = Some(port.into());
    }
    url.host = Some(host.into());
    Ok(url)
}

impl TryFrom<LocalResource> for LocalResourceProto {
    type Error = RhError;

    fn try_from(value: LocalResource) -> Result<Self> {
        Ok(Self {
            resource: Some(resource_url(&value.remote_path)?),
            size: Some(
                value
                    .size
                    .try_into()
                    .map_err(|_| config_error("YARN local resource too large"))?,
            ),
            timestamp: Some(value.timestamp),
            resource_type: Some(match value.resource_type {
                ResourceType::File => LocalResourceTypeProto::File,
                ResourceType::Archive => LocalResourceTypeProto::Archive,
                ResourceType::Pattern => LocalResourceTypeProto::Pattern,
            }),
            visibility: Some(match value.visibility {
                Visibility::Private => LocalResourceVisibilityProto::Private,
                Visibility::Public => LocalResourceVisibilityProto::Public,
                Visibility::Application => LocalResourceVisibilityProto::Application,
            }),
            ..Default::default()
        })
    }
}

impl TryFrom<ContainerLaunchContext> for ContainerLaunchContextProto {
    type Error = RhError;

    fn try_from(context: ContainerLaunchContext) -> Result<Self> {
        context.validate()?;
        let local_resources = context
            .local_resources
            .into_iter()
            .map(|(key, value)| {
                Ok(StringLocalResourceMapProto {
                    key: Some(key),
                    value: Some(value.try_into()?),
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            local_resources,
            // The complete HDTS stream is already serialized, including its
            // version byte. The RM's container token is a separate RPC field.
            tokens: (!context.tokens.0.is_empty()).then_some(context.tokens.0),
            service_data: vec![],
            environment: context
                .environment
                .into_iter()
                .map(|(key, value)| StringStringMapProto {
                    key: Some(key),
                    value: Some(value),
                })
                .collect(),
            command: context.commands,
            application_acls: context
                .application_acls
                .into_iter()
                .map(|(key, acl)| ApplicationACLMapProto {
                    access_type: Some(if key == "VIEW_APP" {
                        ApplicationAccessTypeProto::ViewApp
                    } else {
                        ApplicationAccessTypeProto::ModifyApp
                    }),
                    acl: Some(acl),
                })
                .collect(),
        })
    }
}
