use super::*;

pub(super) async fn chunked(listener: &TcpListener, path: &str) -> Result<TcpStream> {
    let (mut socket, _) = request(listener, "GET", path).await?;
    socket.write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: Chunked\r\nContent-Type: application/json\r\n\r\n").await?;
    Ok(socket)
}

pub(super) async fn chunk(socket: &mut TcpStream, data: &[u8]) -> Result<()> {
    socket
        .write_all(format!("{:x};mock=1\r\n", data.len()).as_bytes())
        .await?;
    socket.write_all(data).await?;
    socket.write_all(b"\r\n").await?;
    Ok(())
}

#[tokio::test]
async fn chunked_watch_recovers_http_and_stream_410_without_waiting_for_eof() -> Result<()> {
    let (listener, config) = bind().await?;
    let client = HttpKubeClient::new(config)?;
    let selector = Labels::from([("flink.io/job".into(), "data".into())]);
    let mut watch = client.watch_config_maps("analytics", &selector, Some("old/1"))?;
    let list_path = "/api/v1/namespaces/analytics/configmaps?labelSelector=flink.io%2Fjob%3Ddata";
    let path = |rv: &str| {
        format!("/api/v1/namespaces/analytics/configmaps?watch=true&resourceVersion={rv}&labelSelector=flink.io%2Fjob%3Ddata")
    };
    let object = json!({"metadata":{"name":"map","namespace":"analytics","resourceVersion":"8","uid":"a"},"data":{"hello":"世界"}});
    let server = async {
        let (socket, _) = request(&listener, "GET", &path("old%2F1")).await?;
        respond(socket, 410, &json!({"code":410,"reason":"Expired"})).await?;
        let (socket, _) = request(&listener, "GET", list_path).await?;
        respond(
            socket,
            200,
            &json!({"metadata":{"resourceVersion":"r+7"},"items":[]}),
        )
        .await?;

        let mut stream = chunked(&listener, &path("r%2B7")).await?;
        let first = json!({"type":"ADDED","object":object});
        let bookmark = json!({"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"9"}}});
        let expired = json!({"type":"ERROR","object":{"code":410,"reason":"Expired"}});
        let text = format!("{first}\r\n\n{bookmark}\n{expired}\n");
        let split = text.find('世').unwrap() + 1;
        chunk(&mut stream, &text.as_bytes()[..split]).await?;
        chunk(&mut stream, &text.as_bytes()[split..]).await?;
        // Do not send a zero chunk. The client must act on ERROR immediately.
        let (socket, _) = request(&listener, "GET", list_path).await?;
        let mut updated = object.clone();
        updated["metadata"]["resourceVersion"] = json!("10");
        respond(
            socket,
            200,
            &json!({"metadata":{"resourceVersion":"11"},"items":[updated]}),
        )
        .await?;
        let mut resumed = chunked(&listener, &path("11")).await?;
        let deleted = json!({"type":"DELETED","object":updated});
        chunk(&mut resumed, format!("{deleted}\n").as_bytes()).await?;
        let mut buf = [0; 1];
        assert_eq!(
            resumed.read(&mut buf).await?,
            0,
            "cancel must close the idle socket"
        );
        Ok::<_, rh_common_error::RhError>(())
    };
    let receive = async {
        assert!(
            matches!(watch.recv().await, Some(WatchEvent::Added(map)) if map.spec.data["hello"] == "世界")
        );
        assert!(
            matches!(watch.recv().await, Some(WatchEvent::Bookmark(map)) if map.metadata.resource_version.as_deref() == Some("9"))
        );
        assert!(
            matches!(watch.recv().await, Some(WatchEvent::Modified(map)) if map.metadata.resource_version.as_deref() == Some("10"))
        );
        assert!(
            matches!(watch.recv().await, Some(WatchEvent::Deleted(map)) if map.metadata.name == "map")
        );
        watch.handle().close();
        assert_eq!(watch.recv().await, None);
        Ok(())
    };
    timeout(LIMIT, async { tokio::try_join!(server, receive) })
        .await
        .unwrap()?;
    Ok(())
}

#[tokio::test]
async fn pod_watcher_skips_bookmarks_resumes_on_clean_eof_and_reports_errors() -> Result<()> {
    let (listener, config) = bind().await?;
    let client = HttpKubeClient::new(config)?;
    let mut watcher = KubernetesPodsWatcher::subscribe(&client, "", &Labels::new(), None)?;
    let path = "/api/v1/namespaces/analytics/pods?watch=true&resourceVersion=";
    let server = async {
        let mut first = chunked(&listener, path).await?;
        chunk(
            &mut first,
            b"{\"type\":\"BOOKMARK\",\"object\":{\"metadata\":{\"resourceVersion\":\"rv:5\"}}}\n",
        )
        .await?;
        first.write_all(b"0\r\n\r\n").await?;
        let mut resumed = chunked(&listener, &format!("{path}rv%3A5")).await?;
        for action in ["ADDED", "MODIFIED", "DELETED"] {
            let event = json!({"type":action,"object":{"metadata":{"name":"tm","resourceVersion":"6"},"spec":{"containers":[]}}});
            chunk(&mut resumed, format!("{event}\n").as_bytes()).await?;
        }
        chunk(
            &mut resumed,
            b"{\"type\":\"ERROR\",\"object\":{\"code\":403,\"reason\":\"Forbidden\"}}\n",
        )
        .await?;
        Ok::<_, rh_common_error::RhError>(())
    };
    let receive = async {
        assert!(matches!(watcher.recv().await?, Some(PodEvent::Added(pod)) if pod.kind == "Pod"));
        assert!(matches!(watcher.recv().await?, Some(PodEvent::Modified(_))));
        assert!(matches!(watcher.recv().await?, Some(PodEvent::Deleted(_))));
        assert!(watcher.recv().await.unwrap_err().message.contains("403"));
        assert_eq!(watcher.recv().await?, None);
        Ok(())
    };
    timeout(LIMIT, async { tokio::try_join!(server, receive) })
        .await
        .unwrap()?;
    Ok(())
}

#[tokio::test]
async fn memory_watch_is_linearized_with_selectors_replay_and_legacy_events() -> Result<()> {
    let client = InMemoryKubernetesClient::new();
    let opts = options();
    let manifest = build_jobmanager_manifest(&opts, None)?;
    let deployment = client.create_deployment(manifest.deployment)?;
    let labels = Labels::from([("team".into(), "data".into())]);
    let mut pods = KubernetesPodsWatcher::subscribe(&client, "analytics", &labels, None)?;
    let pod = build_taskmanager_pod(&opts, &deployment, 1, 1, WorkerSpec::from(&opts))?;
    let pod = client.create_pod(pod)?;
    client.simulate_pod_failure("analytics", &pod.metadata.name)?;
    client.delete_pod("analytics", &pod.metadata.name)?;
    assert_eq!(client.drain_pod_events()?.len(), 3);
    assert_eq!(pods.recv().await?, Some(PodEvent::Added(pod)));
    assert!(matches!(pods.recv().await?, Some(PodEvent::Modified(p)) if p.is_terminated()));
    assert!(matches!(pods.recv().await?, Some(PodEvent::Deleted(_))));
    let mut maps = client.watch_config_maps("analytics", &labels, None)?;
    let mut other = manifest.config_map.clone();
    other.metadata.namespace = "elsewhere".into();
    client.create_config_map(other)?;
    let mut map = client.create_config_map(manifest.config_map)?;
    assert_eq!(maps.try_recv().unwrap(), WatchEvent::Added(map.clone()));
    // The legacy client keeps its original conflict category and failed
    // creates never publish a second Added event.
    assert_eq!(
        client.create_config_map(map.clone()).unwrap_err().code,
        ErrorCode::State
    );
    let version = map.metadata.resource_version.clone();
    map.spec.data.clear();
    let mut changed = client.update_config_map(map)?;
    assert_eq!(
        maps.try_recv().unwrap(),
        WatchEvent::Modified(changed.clone())
    );
    let mut replay = client.watch_config_maps("analytics", &labels, version.as_deref())?;
    assert_eq!(
        replay.try_recv().unwrap(),
        WatchEvent::Modified(changed.clone())
    );
    changed.metadata.labels.clear();
    let mut hidden = client.update_config_map(changed)?;
    assert!(matches!(maps.try_recv(), Ok(WatchEvent::Deleted(_))));
    assert!(maps.try_recv().is_err());
    hidden.metadata.labels = labels;
    let visible = client.update_config_map(hidden)?;
    assert_eq!(maps.try_recv().unwrap(), WatchEvent::Added(visible.clone()));
    client.delete_config_map("analytics", &visible.metadata.name)?;
    assert!(matches!(maps.try_recv(), Ok(WatchEvent::Deleted(_))));
    let handle = maps.handle();
    tokio::spawn(async move { handle.close() });
    assert_eq!(timeout(LIMIT, maps.recv()).await.unwrap(), None);
    let handle = replay.handle();
    drop(replay);
    assert!(handle.is_closed());
    Ok(())
}
