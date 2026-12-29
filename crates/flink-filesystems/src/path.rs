use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::FsPath;
use std::{fmt, str::FromStr};

/// A hierarchical filesystem URI or a bare local path. Only the scheme is
/// case-folded. Remote authorities and object names are passed through to plugins.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Path {
    scheme: String,
    authority: Option<String>,
    path: String,
}

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

pub(crate) fn scheme_name(scheme: &str) -> Result<String> {
    let mut bytes = scheme.bytes();
    if !bytes.next().is_some_and(|b| b.is_ascii_alphabetic())
        || !bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    {
        return Err(invalid(format!("invalid filesystem scheme '{scheme}'")));
    }
    Ok(scheme.to_ascii_lowercase())
}

impl Path {
    pub fn parse(input: &str) -> Result<Self> {
        if input.is_empty() || input.contains('\0') {
            return Err(invalid("empty path or NUL in path"));
        }
        // A colon within a local path, including a Windows drive, is not a URI.
        let prefix = input.split_once(':').filter(|(prefix, rest)| {
            !prefix.contains(['/', '\\'])
                && (rest.starts_with("//") || (prefix.len() != 1 && rest.starts_with('/')))
        });
        let Some((prefix, rest)) = prefix else {
            return Ok(Self {
                scheme: "file".into(),
                authority: None,
                path: input.into(),
            });
        };
        let scheme = scheme_name(prefix)?;
        let (authority, path) = match rest.strip_prefix("//") {
            Some(uri) => uri.split_at(uri.find('/').unwrap_or(uri.len())),
            None => ("", rest),
        };
        if authority.contains(char::is_whitespace) {
            return Err(invalid("whitespace in filesystem authority"));
        }
        let authority = if authority.is_empty() {
            None
        } else if scheme == "file" {
            if !authority.eq_ignore_ascii_case("localhost") {
                return Err(invalid(format!("non-local file authority '{authority}'")));
            }
            None
        } else {
            Some(authority.to_owned())
        };
        Ok(Self {
            scheme,
            authority,
            path: if path.is_empty() { "/" } else { path }.into(),
        })
    }

    pub fn scheme(&self) -> &str {
        &self.scheme
    }

    pub fn authority(&self) -> Option<&str> {
        self.authority.as_deref()
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    /// Append a relative child within this scheme and authority.
    pub fn join(&self, child: &str) -> Result<Self> {
        if child.is_empty() || child.starts_with('/') || child.contains('\0') {
            return Err(invalid("expected a relative child path"));
        }
        let mut joined = self.clone();
        if !joined.path.ends_with('/') {
            joined.path.push('/');
        }
        joined.path.push_str(child);
        Ok(joined)
    }

    pub(crate) fn ensure_scheme(&self, expected: &str) -> Result<()> {
        if self.scheme() != expected {
            return Err(invalid(format!("expected {expected}:// path, got {self}")));
        }
        Ok(())
    }

    /// Convert a local path to the shared checkpoint stream API.
    pub fn to_local(&self) -> Result<FsPath> {
        self.ensure_scheme("file")?;
        let path = self.path();
        // Windows drive URIs have one extra slash, as in file:///C:/data.
        #[cfg(windows)]
        let path = match path.as_bytes() {
            [b'/', drive, b':', b'/' | b'\\', ..] if drive.is_ascii_alphabetic() => &path[1..],
            _ => path,
        };
        Ok(FsPath::new(path))
    }
}

impl FromStr for Path {
    type Err = RhError;

    fn from_str(input: &str) -> Result<Self> {
        Self::parse(input)
    }
}

impl fmt::Display for Path {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.scheme != "file" || self.path.starts_with('/') {
            write!(f, "{}://{}", self.scheme, self.authority().unwrap_or(""))?;
        }
        f.write_str(&self.path)
    }
}
