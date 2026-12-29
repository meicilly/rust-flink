//! Hadoop TOKEN uses the Base64 text of the two binary token fields as
//! DIGEST-MD5 credentials. Neither secret nor H(A1) is transmitted.
use super::{auth_error, equal, md5::md5, random_bytes, SaslQop, SaslSecurityLayer};
use crate::ipc::{SaslAuth, TokenProto};
use flink_filesystems::crypto::{base64, hex};
use rh_common_error::Result;
use std::collections::BTreeMap;

pub(super) struct DigestClient<'a> {
    token: &'a TokenProto,
    qops: &'a [SaslQop],
    uri: String,
    proof: Option<Proof>,
    verified: bool,
}

impl<'a> DigestClient<'a> {
    pub(super) fn new(auth: &SaslAuth, token: &'a TokenProto, qops: &'a [SaslQop]) -> Result<Self> {
        let uri = format!(
            "{}/{}",
            auth.protocol.as_deref().unwrap_or_default(),
            auth.server_id.as_deref().unwrap_or("default")
        );
        if uri.contains(char::is_control) {
            return Err(auth_error("invalid DIGEST-MD5 service"));
        }
        Ok(Self {
            token,
            qops,
            uri,
            proof: None,
            verified: false,
        })
    }

    pub(super) fn challenge(&mut self, input: &[u8]) -> Result<Vec<u8>> {
        if let Some(proof) = &self.proof {
            if self.verified {
                return Err(auth_error("unexpected DIGEST-MD5 challenge"));
            }
            proof.verify(input)?;
            self.verified = true;
            return Ok(Vec::new());
        }
        let fields = directives(input)?;
        if fields
            .get("algorithm")
            .is_some_and(|v| !v.eq_ignore_ascii_case("md5-sess"))
            || fields
                .get("charset")
                .is_some_and(|v| !v.eq_ignore_ascii_case("utf-8"))
        {
            return Err(auth_error("unsupported DIGEST-MD5 algorithm or charset"));
        }
        let realm = fields.get("realm").map_or("", String::as_str);
        let nonce = fields
            .get("nonce")
            .filter(|v| !v.is_empty())
            .ok_or_else(|| auth_error("missing DIGEST-MD5 nonce"))?;
        let cnonce = base64(&random_bytes::<18>()?);
        let qops = fields.get("qop").map_or("auth", String::as_str);
        let rc4 = fields
            .get("cipher")
            .is_some_and(|v| v.split(',').any(|c| c.trim().eq_ignore_ascii_case("rc4")));
        let qop = SaslQop::select(self.qops, |q| {
            (q != SaslQop::AuthConf || rc4) && q.offered(qops)
        })?;
        let maxbuf = fields
            .get("maxbuf")
            .map_or(Ok(65536), |s| s.parse::<u32>())
            .map_err(|_| auth_error("invalid DIGEST-MD5 maxbuf"))?;
        if qop != SaslQop::Auth && maxbuf <= 16 {
            return Err(auth_error("DIGEST-MD5 maxbuf too small"));
        }
        let username = base64(&self.token.identifier);
        let proof = Proof::new(
            &username,
            realm,
            &base64(&self.token.password),
            nonce,
            &cnonce,
            &self.uri,
            qop,
        );
        let mut response = format!(
            "username=\"{username}\",realm=\"{}\",nonce=\"{}\",cnonce=\"{cnonce}\",nc=00000001,qop={},digest-uri=\"{}\",response={},maxbuf=65536",
            escape(realm), escape(nonce), qop.as_str(), escape(&self.uri), proof.response,
        );
        if fields.contains_key("charset") {
            response.push_str(",charset=utf-8");
        }
        if qop == SaslQop::AuthConf {
            response.push_str(",cipher=\"rc4\"");
        }
        self.proof = Some(Proof {
            maxbuf: maxbuf as usize,
            ..proof
        });
        Ok(response.into_bytes())
    }

    pub(super) fn finish(self, input: Option<&[u8]>) -> Result<SaslSecurityLayer> {
        let proof = self
            .proof
            .ok_or_else(|| auth_error("premature DIGEST-MD5 success"))?;
        match (self.verified, input) {
            (false, Some(token)) => proof.verify(token)?,
            (true, None | Some([])) => {}
            _ => return Err(auth_error("missing or repeated DIGEST-MD5 rspauth")),
        }
        let mut layer = SaslSecurityLayer::digest_client(proof.qop, proof.key);
        if proof.qop != SaslQop::Auth {
            layer.max_plaintext = (proof.maxbuf - 16).min(layer.max_plaintext);
        }
        Ok(layer)
    }
}

pub(super) struct Proof {
    pub(super) response: String,
    pub(super) rspauth: String,
    pub(super) key: [u8; 16],
    qop: SaslQop,
    maxbuf: usize,
}

impl Proof {
    pub(super) fn new(
        username: &str,
        realm: &str,
        password: &str,
        nonce: &str,
        cnonce: &str,
        uri: &str,
        qop: SaslQop,
    ) -> Self {
        let secret = md5(&[
            username.as_bytes(),
            b":",
            realm.as_bytes(),
            b":",
            password.as_bytes(),
        ]);
        let key = md5(&[&secret, b":", nonce.as_bytes(), b":", cnonce.as_bytes()]);
        let prefix = format!("{}:{nonce}:00000001:{cnonce}:{}:", hex(&key), qop.as_str());
        let entity = if qop == SaslQop::Auth {
            ""
        } else {
            ":00000000000000000000000000000000"
        };
        let digest = |method: &str| {
            let a2 = md5(&[method.as_bytes(), b":", uri.as_bytes(), entity.as_bytes()]);
            hex(&md5(&[prefix.as_bytes(), hex(&a2).as_bytes()]))
        };
        Self {
            response: digest("AUTHENTICATE"),
            rspauth: digest(""),
            key,
            qop,
            maxbuf: 65536,
        }
    }

    pub(super) fn verify(&self, input: &[u8]) -> Result<()> {
        let fields = directives(input)?;
        if !fields
            .get("rspauth")
            .is_some_and(|s| equal(self.rspauth.as_bytes(), s.as_bytes()))
        {
            return Err(auth_error("invalid DIGEST-MD5 rspauth"));
        }
        Ok(())
    }
}

fn escape(text: &str) -> String {
    text.replace('\\', "\\\\").replace('"', "\\\"")
}

// Split directives outside quoted strings. In particular, neither the commas
// in qop/cipher lists nor escaped quotes in a nonce delimit a new directive.
pub(super) fn directives(input: &[u8]) -> Result<BTreeMap<String, String>> {
    let bad = || auth_error("malformed DIGEST-MD5 directives");
    if input.len() > 65536 {
        return Err(bad());
    }
    let mut rest = std::str::from_utf8(input).map_err(|_| bad())?.trim();
    let mut fields = BTreeMap::new();
    while !rest.is_empty() {
        let (name, value) = rest.split_once('=').ok_or_else(bad)?;
        let name = name.trim().to_ascii_lowercase();
        if name.is_empty() || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-') {
            return Err(bad());
        }
        let mut value = value.trim_start();
        let mut decoded = String::new();
        if let Some(quoted) = value.strip_prefix('"') {
            let mut chars = quoted.chars();
            loop {
                match chars.next().ok_or_else(bad)? {
                    '"' => break,
                    '\\' => decoded.push(chars.next().ok_or_else(bad)?),
                    c => decoded.push(c),
                }
            }
            value = chars.as_str().trim_start();
        } else {
            let end = value.find(',').unwrap_or(value.len());
            decoded.push_str(value[..end].trim_end());
            if decoded.is_empty() || decoded.contains(['"', '\\']) {
                return Err(bad());
            }
            value = &value[end..];
        }
        if decoded.contains(char::is_control) || (name != "realm" && fields.contains_key(&name)) {
            return Err(bad());
        }
        // Java's RealmCallback selects the first realm offered by Hadoop.
        fields.entry(name).or_insert(decoded);
        if value.is_empty() {
            break;
        }
        rest = value.strip_prefix(',').ok_or_else(bad)?.trim_start();
        if rest.is_empty() {
            return Err(bad());
        }
    }
    Ok(fields)
}
