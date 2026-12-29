//! Hadoop token storage in Writable (HDTS v0) and protobuf (HDTS v1) format.
//! Credential values and aliases are omitted from debug output and errors.
use crate::{
    ipc::{
        protobuf_wire::{encode_delimited, invalid},
        schema::{message, redacted_debug},
        ProtoMessage,
    },
    DelegationTokens,
};
use rh_common_error::{Result, RhError};
use std::collections::BTreeMap;

message! {
    /// Hadoop `SecurityProtos.TokenProto`, also used for container authorization.
    #[derive(Eq)]
    pub struct TokenProto {
        /// Token identifier serialized by its issuing service.
        1 required identifier: Vec<u8>,
        /// Secret supplied by the issuer.
        2 required password: Vec<u8>,
        /// Token type understood by the issuer.
        3 required kind: String,
        /// Service to which the token applies.
        4 required service: String,
    }
}
redacted_debug!(TokenProto);

/// A single decoded token. [`DelegationTokens`] holds a whole launch buffer.
pub type DelegationToken = TokenProto;

message! {
    /// Named token or secret in a protobuf credentials stream.
    #[derive(Eq)]
    pub struct CredentialsKVProto {
        /// Alias used for lookup within the credentials.
        1 required alias: String,
        /// Value for a token entry.
        2 optional token: TokenProto,
        /// Value for a secret key entry.
        3 optional secret: Vec<u8>,
    }
}
redacted_debug!(CredentialsKVProto);

message! {
    /// The delimited payload of an HDTS version 1 stream.
    #[derive(Debug, Eq)]
    pub struct CredentialsProto {
        /// Token entries.
        1 repeated tokens: CredentialsKVProto,
        /// Secret key entries.
        2 repeated secrets: CredentialsKVProto,
    }
}

/// Write a Hadoop `WritableUtils` signed VInt. Multi-byte values use a
/// signed length marker followed by a big-endian magnitude.
pub fn write_vint(value: i32, buf: &mut Vec<u8>) {
    if (-112..=127).contains(&value) {
        buf.push(value as u8);
        return;
    }
    let (marker, magnitude): (i8, i32) = if value < 0 {
        (-120, !value)
    } else {
        (-112, value)
    };
    let start = (magnitude.leading_zeros() / 8) as usize;
    let bytes = &magnitude.to_be_bytes()[start..];
    buf.push((marker - bytes.len() as i8) as u8);
    buf.extend_from_slice(bytes);
}

/// Read one signed VInt and advance the input past it.
pub fn read_vint(buf: &mut &[u8]) -> Result<i32> {
    let (&first, rest) = buf
        .split_first()
        .ok_or_else(|| invalid("missing Writable VInt"))?;
    let marker = first as i8;
    if marker >= -112 {
        *buf = rest;
        return Ok(marker.into());
    }
    let negative = marker < -120;
    let len = if negative {
        -120 - marker
    } else {
        -112 - marker
    };
    let (bytes, rest) = rest
        .split_at_checked(len as usize)
        .ok_or_else(|| invalid("truncated Writable VInt"))?;
    let magnitude = bytes.iter().fold(0u64, |n, &b| (n << 8) | u64::from(b));
    let value = i32::try_from(magnitude).map_err(|_| invalid("Writable VInt overflow"))?;
    *buf = rest;
    Ok(if negative { !value } else { value })
}

fn java_len(len: usize) -> Result<i32> {
    i32::try_from(len).map_err(|_| invalid("Hadoop credentials length exceeds Java int"))
}

fn read_length(buf: &mut &[u8]) -> Result<usize> {
    usize::try_from(read_vint(buf)?).map_err(|_| invalid("negative Writable length"))
}

fn write_bytes(value: &[u8], buf: &mut Vec<u8>) -> Result<()> {
    write_vint(java_len(value.len())?, buf);
    buf.extend_from_slice(value);
    Ok(())
}

fn read_bytes<'a>(buf: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = read_length(buf)?;
    let (bytes, rest) = buf
        .split_at_checked(len)
        .ok_or_else(|| invalid("truncated Writable bytes"))?;
    *buf = rest;
    Ok(bytes)
}

/// Write a Hadoop `Text` as a VInt byte count followed by UTF-8.
pub fn write_text(value: &str, buf: &mut Vec<u8>) -> Result<()> {
    write_bytes(value.as_bytes(), buf)
}

/// Read and validate a Hadoop `Text`, borrowing the original UTF-8.
pub fn read_text<'a>(buf: &mut &'a [u8]) -> Result<&'a str> {
    std::str::from_utf8(read_bytes(buf)?).map_err(|_| invalid("invalid Writable Text UTF-8"))
}

/// Alias-indexed Hadoop tokens and secret keys, serialized in sorted alias order.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct HadoopCredentials {
    tokens: BTreeMap<String, TokenProto>,
    secrets: BTreeMap<String, Vec<u8>>,
}
redacted_debug!(HadoopCredentials);

impl HadoopCredentials {
    /// Start with no tokens or secret keys.
    pub fn new() -> Self {
        Self::default()
    }

    /// Install a token, replacing any previous token for this alias.
    pub fn add_token(&mut self, alias: impl Into<String>, token: TokenProto) {
        self.tokens.insert(alias.into(), token);
    }

    /// Look up a token by its storage alias.
    pub fn get_token(&self, alias: &str) -> Option<&TokenProto> {
        self.tokens.get(alias)
    }

    /// Install a secret key, replacing any previous key for this alias.
    pub fn add_secret_key(&mut self, alias: impl Into<String>, value: impl Into<Vec<u8>>) {
        self.secrets.insert(alias.into(), value.into());
    }

    /// Borrow the secret bytes for an alias.
    pub fn get_secret_key(&self, alias: &str) -> Option<&[u8]> {
        self.secrets.get(alias).map(Vec::as_slice)
    }

    /// Copy missing entries while preserving local values, like Hadoop `mergeAll`.
    pub fn merge_from(&mut self, other: &Self) {
        for (alias, token) in &other.tokens {
            self.tokens
                .entry(alias.clone())
                .or_insert_with(|| token.clone());
        }
        for (alias, key) in &other.secrets {
            self.secrets
                .entry(alias.clone())
                .or_insert_with(|| key.clone());
        }
    }

    /// Serialize a complete HDTS version 0 stream in Hadoop Writable format.
    pub fn write_token_storage_v0(&self) -> Result<Vec<u8>> {
        let mut buf = b"HDTS\x00".to_vec();
        write_vint(java_len(self.tokens.len())?, &mut buf);
        for (alias, token) in &self.tokens {
            write_text(alias, &mut buf)?;
            write_bytes(&token.identifier, &mut buf)?;
            write_bytes(&token.password, &mut buf)?;
            write_text(&token.kind, &mut buf)?;
            write_text(&token.service, &mut buf)?;
        }
        write_vint(java_len(self.secrets.len())?, &mut buf);
        for (alias, key) in &self.secrets {
            write_text(alias, &mut buf)?;
            write_bytes(key, &mut buf)?;
        }
        Ok(buf)
    }

    /// Serialize a complete HDTS version 1 stream with a delimited CredentialsProto.
    pub fn write_token_storage_v1(&self) -> Result<Vec<u8>> {
        let payload = CredentialsProto::from(self).to_proto_bytes();
        java_len(payload.len())?;
        let mut buf = b"HDTS\x01".to_vec();
        encode_delimited(&payload, &mut buf);
        Ok(buf)
    }

    /// Parse one complete HDTS stream, selecting its codec from the version byte.
    pub fn read_token_storage(buf: &[u8]) -> Result<Self> {
        let (&version, mut input) = buf
            .strip_prefix(b"HDTS")
            .and_then(|rest| rest.split_first())
            .ok_or_else(|| invalid("invalid Hadoop HDTS header"))?;
        let credentials = match version {
            0 => Self::read_writable(&mut input)?,
            1 => {
                let (proto, used) = CredentialsProto::decode_delimited(input)?;
                input = &input[used..];
                proto.try_into()?
            }
            _ => return Err(invalid("unsupported Hadoop credentials version")),
        };
        if !input.is_empty() {
            return Err(invalid("trailing Hadoop credentials data"));
        }
        Ok(credentials)
    }

    fn read_writable(input: &mut &[u8]) -> Result<Self> {
        let mut credentials = Self::new();
        for _ in 0..read_length(input)? {
            let alias = read_text(input)?;
            let token = TokenProto {
                identifier: read_bytes(input)?.to_vec(),
                password: read_bytes(input)?.to_vec(),
                kind: read_text(input)?.to_owned(),
                service: read_text(input)?.to_owned(),
            };
            credentials.add_token(alias, token);
        }
        for _ in 0..read_length(input)? {
            let alias = read_text(input)?;
            credentials.add_secret_key(alias, read_bytes(input)?);
        }
        Ok(credentials)
    }
}

impl From<&HadoopCredentials> for CredentialsProto {
    fn from(value: &HadoopCredentials) -> Self {
        Self {
            tokens: value
                .tokens
                .iter()
                .map(|(alias, token)| CredentialsKVProto {
                    alias: alias.clone(),
                    token: Some(token.clone()),
                    secret: None,
                })
                .collect(),
            secrets: value
                .secrets
                .iter()
                .map(|(alias, key)| CredentialsKVProto {
                    alias: alias.clone(),
                    token: None,
                    secret: Some(key.clone()),
                })
                .collect(),
        }
    }
}

impl TryFrom<CredentialsProto> for HadoopCredentials {
    type Error = RhError;

    fn try_from(proto: CredentialsProto) -> Result<Self> {
        let mut credentials = Self::new();
        for entry in proto.tokens {
            let (Some(token), None) = (entry.token, entry.secret) else {
                return Err(invalid("invalid Hadoop token entry"));
            };
            credentials.add_token(entry.alias, token);
        }
        for entry in proto.secrets {
            let (None, Some(key)) = (entry.token, entry.secret) else {
                return Err(invalid("invalid Hadoop secret key entry"));
            };
            credentials.add_secret_key(entry.alias, key);
        }
        Ok(credentials)
    }
}

impl TryFrom<&DelegationTokens> for HadoopCredentials {
    type Error = RhError;

    fn try_from(tokens: &DelegationTokens) -> Result<Self> {
        Self::read_token_storage(&tokens.0)
    }
}

impl TryFrom<&HadoopCredentials> for DelegationTokens {
    type Error = RhError;

    /// Produce Hadoop's default Writable storage format for a launch context.
    fn try_from(credentials: &HadoopCredentials) -> Result<Self> {
        Ok(Self(credentials.write_token_storage_v0()?))
    }
}
