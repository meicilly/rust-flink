//! RFC 2831 sections 2.3 and 2.4. The Java DIGEST-MD5 implementation keeps
//! independent signing keys, stream state and sequence numbers per direction.
use super::{
    auth_error, equal,
    md5::{mac, md5},
    GssapiContext, SaslQop,
};
use rh_common_error::Result;

/// Protection negotiated for one connection. Never reuse a session key on
/// another connection. A failed verification is fatal to the connection.
pub struct SaslSecurityLayer {
    qop: SaslQop,
    protection: Protection,
    pub(crate) max_plaintext: usize,
}

enum Protection {
    Plain,
    Digest(Box<DigestContext>),
    Gssapi(Box<dyn GssapiContext>),
}

impl SaslSecurityLayer {
    /// A stream without SASL record framing, including SIMPLE and QOP auth.
    pub fn plain() -> Self {
        Self {
            qop: SaslQop::Auth,
            protection: Protection::Plain,
            max_plaintext: usize::MAX,
        }
    }

    /// RFC 2831 client protection using the negotiated binary H(A1).
    /// Confidentiality uses the legacy 128-bit rc4 cipher for Java interop.
    pub fn digest_client(qop: SaslQop, session_key: [u8; 16]) -> Self {
        Self::digest(qop, session_key, true)
    }

    /// Reciprocal RFC 2831 state for a server using the same H(A1).
    pub fn digest_server(qop: SaslQop, session_key: [u8; 16]) -> Self {
        Self::digest(qop, session_key, false)
    }

    fn digest(qop: SaslQop, key: [u8; 16], client: bool) -> Self {
        if qop == SaslQop::Auth {
            return Self::plain();
        }
        Self {
            qop,
            protection: Protection::Digest(Box::new(DigestContext::new(key, client))),
            max_plaintext: 65536 - 16,
        }
    }

    pub(super) fn gssapi(
        qop: SaslQop,
        context: Box<dyn GssapiContext>,
        max_plaintext: usize,
    ) -> Self {
        if qop == SaslQop::Auth {
            return Self::plain();
        }
        Self {
            qop,
            protection: Protection::Gssapi(context),
            max_plaintext,
        }
    }

    /// The negotiated quality of protection.
    pub fn qop(&self) -> SaslQop {
        self.qop
    }

    /// Protect a single record, advancing the outbound sequence only.
    pub fn wrap(&mut self, data: &[u8]) -> Result<Vec<u8>> {
        let confidential = self.qop == SaslQop::AuthConf;
        match &mut self.protection {
            Protection::Plain => Ok(data.to_vec()),
            Protection::Digest(ctx) => ctx.wrap(data, confidential),
            Protection::Gssapi(ctx) => ctx.wrap(data, confidential),
        }
    }

    /// Check the next inbound record before releasing any of its plaintext.
    pub fn unwrap(&mut self, token: &[u8]) -> Result<Vec<u8>> {
        let confidential = self.qop == SaslQop::AuthConf;
        match &mut self.protection {
            Protection::Plain => Ok(token.to_vec()),
            Protection::Digest(ctx) => ctx.unwrap(token, confidential),
            Protection::Gssapi(ctx) => ctx.unwrap(token, confidential),
        }
    }
}

pub(super) struct DigestContext {
    tx: Direction,
    rx: Direction,
}

impl DigestContext {
    pub(super) fn new(key: [u8; 16], client: bool) -> Self {
        Self {
            tx: Direction::new(&key, client),
            rx: Direction::new(&key, !client),
        }
    }

    pub(super) fn wrap(&mut self, data: &[u8], confidential: bool) -> Result<Vec<u8>> {
        let seq = self.tx.next_sequence()?;
        let tag = mac(&self.tx.sign, &seq, data);
        let mut token = Vec::with_capacity(data.len() + 16);
        token.extend_from_slice(data);
        token.extend_from_slice(&tag[..10]);
        if confidential {
            self.tx.seal.apply(&mut token);
        }
        token.extend_from_slice(&[0, 1]);
        token.extend_from_slice(&seq);
        Ok(token)
    }

    pub(super) fn unwrap(&mut self, token: &[u8], confidential: bool) -> Result<Vec<u8>> {
        let invalid = || auth_error("invalid SASL record MAC, type or sequence");
        let (body, trailer) = token
            .split_at_checked(token.len().checked_sub(6).ok_or_else(invalid)?)
            .ok_or_else(invalid)?;
        let n = body.len().checked_sub(10).ok_or_else(invalid)?;
        let seq = self.rx.next_sequence()?;
        if trailer[..2] != [0, 1] || trailer[2..] != seq {
            return Err(invalid());
        }
        let mut plain = body.to_vec();
        if confidential {
            self.rx.seal.apply(&mut plain);
        }
        let tag = mac(&self.rx.sign, &seq, &plain[..n]);
        if !equal(&tag[..10], &plain[n..]) {
            return Err(invalid());
        }
        plain.truncate(n);
        Ok(plain)
    }
}

struct Direction {
    sign: [u8; 16],
    seal: Rc4,
    sequence: u64,
}

impl Direction {
    fn new(key: &[u8; 16], client: bool) -> Self {
        let direction = if client {
            "client-to-server"
        } else {
            "server-to-client"
        };
        let sign = format!("Digest session key to {direction} signing key magic constant");
        let seal = format!("Digest H(A1) to {direction} sealing key magic constant");
        Self {
            sign: md5(&[key, sign.as_bytes()]),
            seal: Rc4::new(md5(&[key, seal.as_bytes()])),
            sequence: 0,
        }
    }

    fn next_sequence(&mut self) -> Result<[u8; 4]> {
        let seq =
            u32::try_from(self.sequence).map_err(|_| auth_error("SASL sequence exhausted"))?;
        self.sequence += 1;
        Ok(seq.to_be_bytes())
    }
}

// Legacy RFC 2831 rc4 only. One continuous stream across records, including
// their encrypted MACs. Never restart the keystream at a frame boundary.
struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    fn new(key: [u8; 16]) -> Self {
        let mut s = std::array::from_fn(|i| i as u8);
        let mut j = 0u8;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % 16]);
            s.swap(i, j as usize);
        }
        Self { s, i: 0, j: 0 }
    }

    fn apply(&mut self, data: &mut [u8]) {
        for byte in data {
            self.i = self.i.wrapping_add(1);
            let i = self.i as usize;
            self.j = self.j.wrapping_add(self.s[i]);
            let j = self.j as usize;
            self.s.swap(i, j);
            *byte ^= self.s[self.s[i].wrapping_add(self.s[j]) as usize];
        }
    }
}
