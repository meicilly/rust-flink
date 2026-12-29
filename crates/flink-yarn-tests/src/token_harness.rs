//! Isolated Hadoop token files and binary fixture credentials.
use flink_yarn::{HadoopCredentials, TokenProto};
use rh_common_error::Result;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{ErrorKind, Write},
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

/// Name of the Hadoop-localized credentials file in a container environment.
pub const TOKEN_LOCATION: &str = "HADOOP_TOKEN_FILE_LOCATION";

/// Make distinct binary test credentials for the selected kind and service.
pub fn token(kind: &str, service: &str) -> TokenProto {
    TokenProto {
        identifier: [service.as_bytes(), &[0xff, 0]].concat(),
        password: [b"test-password-".as_slice(), kind.as_bytes(), &[0, 0x80]].concat(),
        kind: kind.into(),
        service: service.into(),
    }
}

/// Unique, automatically removed HDTS file owned by one test.
pub struct TokenFile(PathBuf);

impl TokenFile {
    /// Create a new file without overwriting a path left by an earlier run.
    pub fn create(bytes: &[u8]) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        loop {
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("flink-hdts-{}-{n}", std::process::id()));
            match File::create_new(&path) {
                Ok(mut file) => {
                    let guard = Self(path);
                    file.write_all(bytes).unwrap();
                    return guard;
                }
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("cannot create test token file: {e}"),
            }
        }
    }

    /// Model one container's environment without modifying the process environment.
    pub fn environment(&self) -> BTreeMap<String, String> {
        BTreeMap::from([(TOKEN_LOCATION.into(), self.0.to_str().unwrap().into())])
    }
}

impl Drop for TokenFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Load the path supplied by the simulated container and run the real HDTS decoder.
pub fn load_credentials(environment: &BTreeMap<String, String>) -> Result<HadoopCredentials> {
    let bytes = fs::read(&environment[TOKEN_LOCATION])?;
    HadoopCredentials::read_token_storage(&bytes)
}

/// Issue a distinct ticket and delegation token for each HTTP attempt.
#[derive(Default)]
pub struct RotatingProvider(AtomicUsize);

// Implement the public boxed-future trait directly. The test crate has no async-trait dependency.
impl flink_yarn::DelegationTokenProvider for RotatingProvider {
    fn credentials<'a, 'f>(
        &'a self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<flink_yarn::YarnSecurityConfig>> + Send + 'f>,
    >
    where
        'a: 'f,
        Self: 'f,
    {
        let n = self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            Ok(flink_yarn::YarnSecurityConfig {
                spnego_token: Some(format!("ticket{n}")),
                delegation_token: Some(format!("dt{n}+/=")),
                ..Default::default()
            })
        })
    }
}

/// An AM credential file with independent login, filesystem and RM tokens.
pub fn credentials() -> HadoopCredentials {
    let mut values = HadoopCredentials::new();
    for (alias, kind, service) in [
        ("amrm", "YARN_AM_RM_TOKEN", "scheduler"),
        ("node", "NMToken", "node"),
        ("archive", "HDFS_DELEGATION_TOKEN", "ns-archive"),
        ("work", "HDFS_DELEGATION_TOKEN", "ns-work"),
        ("other", "OTHER_TOKEN", "ns-work"),
        ("rm", "RM_DELEGATION_TOKEN", "rm-ha"),
    ] {
        values.add_token(alias, token(kind, service));
    }
    values.add_secret_key("shuffle", [0, 1, 128, 255]);
    values
}

/// Model the caller's provider allowlist before passing credentials to the descriptor.
/// Only the working namespace and the HA RM are part of this test deployment.
pub fn launch_credentials(
    input: &HadoopCredentials,
    providers: &[String],
) -> Result<HadoopCredentials> {
    let mut proto = flink_yarn::CredentialsProto::from(input);
    proto.tokens.retain(|entry| {
        let token = entry.token.as_ref().unwrap();
        let provider = match (token.kind.as_str(), token.service.as_str()) {
            ("HDFS_DELEGATION_TOKEN", "ns-work") => "hadoopfs",
            ("RM_DELEGATION_TOKEN", "rm-ha") => "yarn",
            _ => return false,
        };
        providers.iter().any(|p| p == provider)
    });
    proto.try_into()
}

/// A lease already expired or safely within the one-hour renewal window.
pub fn lease(expired: bool) -> flink_yarn::YarnSecurityConfig {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    flink_yarn::YarnSecurityConfig {
        principal: Some("flink@EXAMPLE.TEST".into()),
        spnego_token: Some("Negotiate service-ticket".into()),
        delegation_token: Some(
            if expired {
                "expired-token"
            } else {
                "current-token"
            }
            .into(),
        ),
        token_expiry_ms: Some(if expired { 1 } else { now + 600_000 }),
        renew_interval_ms: 3_600_000,
        ..Default::default()
    }
}
