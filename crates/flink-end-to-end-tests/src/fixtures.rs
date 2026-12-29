//! Filesystem and asynchronous lifetimes shared by the end-to-end suites.

use crate::TestResult;
use flink_test_utils::TempDirGuard;
use std::{collections::BTreeMap, fs, future::Future, path::Path, time::Duration};
use tokio::time::timeout;

/// Keep generated releases, projects and data outside the checkout.
pub fn with_workspace(test: impl FnOnce(&TempDirGuard) -> TestResult) -> TestResult {
    let workspace = TempDirGuard::new("flink_e2e")?;
    let root = workspace.path().to_owned();
    let result = test(&workspace);
    drop(workspace);
    assert!(!root.try_exists()?, "workspace still exists: {root:?}");
    result
}

/// Both generators emit flat keys with plain or JSON-quoted scalar values.
pub fn read_settings(path: impl AsRef<Path>) -> TestResult<BTreeMap<String, String>> {
    let mut settings = BTreeMap::new();
    for line in fs::read_to_string(path)?.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) = line.split_once(": ").ok_or("expected a flat setting")?;
        let value = if value.starts_with('"') {
            serde_json::from_str(value)?
        } else {
            value.to_owned()
        };
        assert!(
            settings.insert(key.to_owned(), value).is_none(),
            "duplicate {key}"
        );
    }
    Ok(settings)
}

/// Join even a panicking scenario before its owner shuts down the servers.
/// The timeout lives inside the task so it cannot leave a detached test.
pub(crate) async fn run_scenario(
    scenario: impl Future<Output = TestResult> + Send + 'static,
) -> TestResult {
    let outcome = tokio::spawn(timeout(Duration::from_secs(15), scenario)).await?;
    outcome?
}
