use super::*;
use std::collections::BTreeMap;
use tokio::sync::mpsc;

struct Subscription<T> {
    client: HttpKubeClient,
    collection: String,
    selector: Labels,
    version: String,
    known: BTreeMap<String, T>,
    sender: mpsc::Sender<WatchEvent<T>>,
}

impl HttpKubeClient {
    pub(super) fn watch<T: Resource>(
        &self,
        namespace: &str,
        selector: &Labels,
        version: Option<&str>,
    ) -> Result<KubernetesWatch<T>> {
        let (sender, watch) = KubernetesWatch::channel(128);
        let mut stream = Subscription {
            client: self.clone(),
            collection: self.collection::<T>(namespace)?,
            selector: selector.clone(),
            version: version.unwrap_or_default().into(),
            known: BTreeMap::new(),
            sender,
        };
        let handle = watch.handle();
        self.io.handle.spawn(async move {
            tokio::select! {
                biased;
                _ = handle.cancelled() => {}
                _ = async {
                    if let Err(error) = stream.run().await {
                        let _ = stream.send(WatchEvent::Error {
                            code: 0, reason: "WatchFailed".into(), message: error.to_string(),
                        }).await;
                    }
                } => {}
            }
        });
        Ok(watch)
    }
}

enum Action {
    Continue,
    Relist,
    Stop,
}

impl<T: Resource> Subscription<T> {
    async fn send(&self, event: WatchEvent<T>) -> Result<()> {
        self.sender
            .send(event)
            .await
            .map_err(|_| state_error("watch closed"))
    }

    async fn run(&mut self) -> Result<()> {
        loop {
            let path = format!(
                "{}?watch=true&resourceVersion={}{}",
                self.collection,
                encode(&self.version),
                selector_query(&self.selector, '&')
            );
            let mut response = self.client.request("GET", &path, &[]).await?;
            let action = match response.status {
                410 => Action::Relist,
                200..=299 => self.read_stream(&mut response).await?,
                code => {
                    let status = timeout(REQUEST_TIMEOUT, response.into_bytes())
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
                        .unwrap_or_default();
                    return self
                        .send(WatchEvent::Error {
                            code,
                            reason: status["reason"].as_str().unwrap_or("HTTPError").into(),
                            message: status["message"]
                                .as_str()
                                .unwrap_or("watch request failed")
                                .into(),
                        })
                        .await;
                }
            };
            drop(response);
            match action {
                Action::Stop => return Ok(()),
                Action::Relist => self.relist().await?,
                Action::Continue => {}
            }
            // Kubernetes periodically terminates successful watches. Resume
            // after the last event or bookmark, with a delay to avoid hot loops.
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn read_stream(&mut self, response: &mut KubeResponse) -> Result<Action> {
        let mut buf = [0; 8192];
        let mut record = Vec::new();
        loop {
            let n = response.read(&mut buf).await?;
            if n == 0 {
                return self.record(&record).await;
            }
            for part in buf[..n].split_inclusive(|&b| b == b'\n') {
                if record.len() + part.len() > 16 * 1024 * 1024 {
                    return Err(state_error("watch record exceeds 16 MiB"));
                }
                record.extend_from_slice(part);
                if part.ends_with(b"\n") {
                    match self.record(&record).await? {
                        Action::Continue => record.clear(),
                        other => return Ok(other),
                    }
                }
            }
        }
    }

    async fn record(&mut self, record: &[u8]) -> Result<Action> {
        if record.iter().all(u8::is_ascii_whitespace) {
            return Ok(Action::Continue);
        }
        let event = serde_json::from_slice::<WatchEvent<T>>(record).map_err(json_error)?;
        let meta = match &event {
            WatchEvent::Error { code: 410, .. } => return Ok(Action::Relist),
            WatchEvent::Error { .. } => {
                self.send(event).await?;
                return Ok(Action::Stop);
            }
            WatchEvent::Bookmark(item) => item.metadata(),
            WatchEvent::Added(item) | WatchEvent::Modified(item) => {
                self.known
                    .insert(item.metadata().name.clone(), item.clone());
                item.metadata()
            }
            WatchEvent::Deleted(item) => {
                self.known.remove(&item.metadata().name);
                item.metadata()
            }
        };
        if let Some(version) = &meta.resource_version {
            self.version.clone_from(version);
        }
        self.send(event).await?;
        Ok(Action::Continue)
    }

    // The list version is the cursor, even if the collection is empty or the
    // last individual item has an older version. Reconcile changes in the gap.
    async fn relist(&mut self) -> Result<()> {
        let path = self.collection.clone() + &selector_query(&self.selector, '?');
        let bytes = self
            .client
            .fetch("GET", &path, &[])
            .await?
            .ok_or_else(|| api_error(404, "watch collection not found"))?;
        let snapshot = serde_json::from_slice::<ResourceList<T>>(&bytes).map_err(json_error)?;
        self.version = snapshot
            .metadata
            .resource_version
            .filter(|v| !v.is_empty())
            .ok_or_else(|| state_error("watch relist lacks metadata.resourceVersion"))?;
        let mut old = std::mem::take(&mut self.known);
        for item in snapshot.items {
            let meta = item.metadata();
            let previous = old.remove(&meta.name);
            self.known.insert(meta.name.clone(), item.clone());
            let event = match previous {
                Some(last) if last.metadata().uid != meta.uid => {
                    self.send(WatchEvent::Deleted(last)).await?;
                    WatchEvent::Added(item)
                }
                Some(last) if last.metadata().resource_version == meta.resource_version => continue,
                Some(_) => WatchEvent::Modified(item),
                None => WatchEvent::Added(item),
            };
            self.send(event).await?;
        }
        for last in old.into_values() {
            self.send(WatchEvent::Deleted(last)).await?;
        }
        Ok(())
    }
}
