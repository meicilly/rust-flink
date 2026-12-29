use super::*;

async fn serve_resource(listener: &TcpListener, api: &str, kind: &str, plural: &str) -> Result<()> {
    let collection = format!("/{api}/namespaces/analytics/{plural}");
    let (socket, mut object) = request(listener, "POST", &collection).await?;
    assert_eq!(object["kind"], kind);
    assert_eq!(object["apiVersion"], api.split_once('/').unwrap().1);
    assert_eq!(object["metadata"]["namespace"], "analytics");
    assert!(object["metadata"].get("resourceVersion").is_none());
    if kind == "Lease" {
        assert_eq!(
            object["spec"],
            json!({
                "holderIdentity":"jm-a", "leaseDurationSeconds":10,
                "acquireTime":"2024-02-29T12:00:00.000000Z",
                "renewTime":"2024-02-29T12:00:05.123000Z", "leaseTransitions":1
            })
        );
    }
    if kind == "ConfigMap" {
        assert!(object["data"]["config.yaml"].is_string());
    }
    let item = format!(
        "{collection}/{}",
        object["metadata"]["name"].as_str().unwrap()
    );
    object["metadata"]["uid"] = json!("uid-1");
    object["metadata"]["resourceVersion"] = json!("v1");
    respond(socket, 201, &object).await?;
    let (socket, _) = request(listener, "GET", &item).await?;
    respond(socket, 200, &object).await?;
    let query = if matches!(kind, "Pod" | "ConfigMap") {
        "?labelSelector=app%3Dstream-42%2Cteam%3Ddata"
    } else {
        ""
    };
    let (socket, _) = request(listener, "GET", &format!("{collection}{query}")).await?;
    let mut listed = object.clone();
    for key in ["apiVersion", "kind"] {
        listed.as_object_mut().unwrap().remove(key);
    }
    respond(
        socket,
        200,
        &json!({"metadata":{"resourceVersion":"v2"}, "items":[listed]}),
    )
    .await?;

    let (socket, mut updated) = request(listener, "PUT", &item).await?;
    assert_eq!(updated["metadata"]["resourceVersion"], "v1");
    assert_eq!(updated["metadata"]["annotations"]["test"], "updated");
    updated["metadata"]["resourceVersion"] = json!("v3");
    respond(socket, 200, &updated).await?;
    let (socket, stale) = request(listener, "PUT", &item).await?;
    assert_eq!(stale["metadata"]["resourceVersion"], "v1");
    respond(socket, 409, &json!({"reason":"Conflict","code":409})).await?;
    for (method, status) in [("DELETE", 200), ("GET", 404), ("DELETE", 404)] {
        let (socket, _) = request(listener, method, &item).await?;
        respond(socket, status, &json!({"code":status})).await?;
    }
    Ok(())
}

#[tokio::test]
async fn all_namespaced_crud_over_loopback_and_status_mapping() -> Result<()> {
    let (listener, config) = bind().await?;
    let client = Arc::new(HttpKubeClient::new(config)?);
    let server = async {
        for (api, kind, plural) in [
            ("apis/apps/v1", "Deployment", "deployments"),
            ("api/v1", "Service", "services"),
            ("api/v1", "Pod", "pods"),
            ("api/v1", "ConfigMap", "configmaps"),
            ("apis/coordination.k8s.io/v1", "Lease", "leases"),
        ] {
            serve_resource(&listener, api, kind, plural).await?;
        }
        for status in [410, 403] {
            let (socket, _) =
                request(&listener, "GET", "/api/v1/namespaces/analytics/pods/p").await?;
            respond(socket, status, &json!({"message":"410 Gone"})).await?;
        }
        Ok::<_, rh_common_error::RhError>(())
    };
    let calls = kube_call(client, |client| {
        let opts = options();
        let manifest = build_jobmanager_manifest(&opts, None)?;
        let mut jm = manifest.deployment.clone();
        jm.metadata.uid = Some("owner".into());
        let pod = build_taskmanager_pod(&opts, &jm, 1, 1, WorkerSpec::from(&opts))?;
        let selector = Labels::from([
            ("app".into(), "stream-42".into()),
            ("team".into(), "data".into()),
        ]);
        macro_rules! check {
            ($object:expr, $create:ident, $get:ident, $list:ident, $update:ident, $delete:ident $(, $selector:expr)?) => {{
                let persisted = client.$create($object)?;
                let name = &persisted.metadata.name;
                assert_eq!(persisted.metadata.uid.as_deref(), Some("uid-1"));
                assert_eq!(client.$get("analytics", name)?.as_ref(), Some(&persisted));
                assert_eq!(client.$list("analytics" $(, $selector)?)?, vec![persisted.clone()]);
                let mut changed = persisted.clone();
                changed.metadata.annotations.insert("test".into(), "updated".into());
                assert_eq!(client.$update(changed)?.metadata.resource_version.as_deref(), Some("v3"));
                assert_eq!(client.$update(persisted.clone()).unwrap_err().code, ErrorCode::Fencing);
                client.$delete("analytics", name)?;
                assert!(client.$get("analytics", name)?.is_none());
                client.$delete("analytics", name)?;
            }};
        }
        check!(
            manifest.deployment,
            create_deployment,
            get_deployment,
            list_deployments,
            update_deployment,
            delete_deployment
        );
        check!(
            manifest.rest_service,
            create_service,
            get_service,
            list_services,
            update_service,
            delete_service
        );
        check!(pod, create_pod, get_pod, list_pods, update_pod, delete_pod, &selector);
        check!(
            manifest.config_map,
            create_config_map,
            get_config_map,
            list_config_maps,
            update_config_map,
            delete_config_map,
            &selector
        );
        let mut lease = lease();
        lease.metadata.namespace.clear();
        assert_eq!(
            client.update_lease(lease.clone()).unwrap_err().code,
            ErrorCode::Fencing
        );
        check!(
            lease,
            create_lease,
            get_lease,
            list_leases,
            update_lease,
            delete_lease
        );
        assert!(is_too_old_resource_version(
            &client.get_pod("", "p").unwrap_err()
        ));
        assert!(!is_too_old_resource_version(
            &client.get_pod("", "p").unwrap_err()
        ));
        Ok(())
    });
    timeout(LIMIT, async { tokio::try_join!(server, calls) })
        .await
        .unwrap()?;
    Ok(())
}

#[test]
fn lease_versions_are_atomic_even_across_recreation() -> Result<()> {
    let client = InMemoryKubernetesClient::new();
    let first = client.create_lease(lease())?;
    assert_eq!(
        client.create_lease(lease()).unwrap_err().code,
        ErrorCode::Fencing
    );
    let current = client.update_lease(first.clone())?;
    let mut missing = current.clone();
    missing.metadata.resource_version = None;
    for stale in [first, missing] {
        assert_eq!(
            client.update_lease(stale).unwrap_err().code,
            ErrorCode::Fencing
        );
    }
    assert_eq!(
        client.get_lease("analytics", "leader")?.as_ref(),
        Some(&current)
    );
    client.delete_lease("analytics", "leader")?;
    client.delete_lease("analytics", "leader")?;
    let recreated = client.create_lease(lease())?;
    assert_ne!(recreated.metadata.uid, current.metadata.uid);
    assert_eq!(
        client.update_lease(current).unwrap_err().code,
        ErrorCode::Fencing
    );
    assert_eq!(client.list_leases("analytics")?, vec![recreated]);
    Ok(())
}

#[tokio::test]
async fn injected_transport_supports_async_worker_helpers_and_metadata_only_reads() -> Result<()> {
    struct MockTransport;
    #[async_trait::async_trait]
    impl KubeTransport for MockTransport {
        async fn request(&self, method: &str, path: &str, body: &[u8]) -> Result<KubeResponse> {
            match (method, path) {
                ("POST", "/api/v1/namespaces/analytics/pods") => {
                    let mut value: Value = serde_json::from_slice(body).unwrap();
                    value["metadata"]["uid"] = json!("injected");
                    Ok(KubeResponse::new(201, std::io::Cursor::new(value.to_string().into_bytes())))
                }
                ("DELETE", "/api/v1/namespaces/analytics/pods/worker") => Ok(KubeResponse::new(204, tokio::io::empty())),
                ("GET", "/api/v1/namespaces/analytics/services") => Ok(KubeResponse::new(200, br#"{"items":[{"metadata":{"name":"kubernetes"},"spec":{"type":"ClusterIP","ports":[{"port":443,"targetPort":6443}]}}]}"#.as_slice())),
                _ => panic!("unexpected {method} {path}"),
            }
        }
    }
    let config = KubeClientConfig::new("http://mock");
    let client = Arc::new(HttpKubeClient::with_transport(
        config,
        Arc::new(MockTransport),
    )?);
    let worker: Pod =
        serde_json::from_value(json!({"metadata":{"name":"worker","namespace":"analytics"}}))
            .unwrap();
    let persisted = create_taskmanager_pod(client.clone(), worker).await?;
    assert_eq!(persisted.metadata.uid.as_deref(), Some("injected"));
    stop_pod(
        client.clone(),
        persisted.metadata.namespace,
        persisted.metadata.name,
    )
    .await?;
    let services = kube_call(client, |c| c.list_services("analytics")).await?;
    assert_eq!(services[0].metadata.name, "kubernetes");
    assert!(services[0].spec.selector.is_empty());
    Ok(())
}
