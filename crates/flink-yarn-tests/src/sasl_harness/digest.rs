//! Independent RFC 2831 peer for Hadoop TOKEN. Only the binary session key
//! crosses into the public server record layer, never the client proof.
use super::{mechanism, Peer};
use flink_filesystems::crypto::{base64, hex};
use flink_yarn::ipc::*;
use std::{collections::BTreeMap, num::Wrapping};
use tokio::net::TcpListener;

/// Authentication error to exercise after the DIGEST challenge.
#[derive(Clone, Copy, Debug)]
pub enum InvalidDigest {
    /// The client uses a different password from the peer's credential.
    WrongPassword,
    /// The server sends an invalid mutual authentication proof.
    ForgedProof,
    /// The server reports success without a proof.
    MissingProof,
}

struct Exchange {
    authenticated: bool,
    rspauth: Vec<u8>,
    key: [u8; 16],
}

impl Peer {
    async fn challenge_digest(
        &mut self,
        credential: &TokenProto,
        qop: SaslQop,
        initial: bool,
    ) -> Exchange {
        let challenge = format!(
            r#"realm="loopback",nonce="rm-nonce",algorithm=md5-sess,charset=utf-8,qop="{}",cipher="rc4",maxbuf=64"#,
            qop.as_str()
        ).into_bytes();
        let mut auth = mechanism("TOKEN", "DIGEST-MD5");
        let reply = if initial {
            auth.challenge = Some(challenge);
            self.initiate(auth).await.unwrap()
        } else {
            assert!(self.initiate(auth).await.unwrap().is_empty());
            self.sasl(SaslState::Challenge, Some(challenge)).await;
            self.answer().await
        };
        // Fixture values and client-generated Base64 never contain commas or escapes.
        let fields: BTreeMap<_, _> = std::str::from_utf8(&reply)
            .unwrap()
            .split(',')
            .map(|part| {
                let (name, value) = part.split_once('=').unwrap();
                (name, value.trim_matches('"'))
            })
            .collect();
        let user = base64(&credential.identifier);
        assert_eq!(fields["username"], user);
        assert_eq!(fields["realm"], "loopback");
        assert_eq!(fields["nonce"], "rm-nonce");
        assert_eq!(fields["nc"], "00000001");
        assert_eq!(fields["digest-uri"], "yarn/rm.test");
        assert_eq!(fields["qop"], qop.as_str());
        assert_eq!(fields["charset"], "utf-8");
        assert_eq!(
            fields.get("cipher").copied(),
            (qop == SaslQop::AuthConf).then_some("rc4")
        );
        let cnonce = fields["cnonce"];
        assert!(!cnonce.is_empty());
        let secret = md5(format!("{user}:loopback:{}", base64(&credential.password)).as_bytes());
        let key = md5(&[secret.as_slice(), b":rm-nonce:", cnonce.as_bytes()].concat());
        let entity = if qop == SaslQop::Auth {
            ""
        } else {
            ":00000000000000000000000000000000"
        };
        let proof = |method: &str| {
            let a2 = md5(format!("{method}:yarn/rm.test{entity}").as_bytes());
            let data = format!(
                "{}:rm-nonce:00000001:{cnonce}:{}:{}",
                hex(&key),
                qop.as_str(),
                hex(&a2)
            );
            hex(&md5(data.as_bytes()))
        };
        Exchange {
            authenticated: fields["response"] == proof("AUTHENTICATE"),
            rspauth: format!("rspauth={}", proof("")).into_bytes(),
            key,
        }
    }

    /// Authenticate both parties. Exercise challenge-carried and SUCCESS-carried rspauth.
    pub async fn digest(
        listener: TcpListener,
        protocol: &'static str,
        credential: &TokenProto,
        qop: SaslQop,
        initial: bool,
    ) -> Self {
        let mut peer = Self::negotiate(listener, protocol).await;
        let proof = peer.challenge_digest(credential, qop, initial).await;
        assert!(proof.authenticated, "invalid client DIGEST response");
        if initial {
            peer.sasl(SaslState::Success, Some(proof.rspauth)).await;
        } else {
            peer.sasl(SaslState::Challenge, Some(proof.rspauth)).await;
            assert!(peer.answer().await.is_empty());
            peer.sasl(SaslState::Success, None).await;
        }
        peer.layer = SaslSecurityLayer::digest_server(qop, proof.key);
        peer.max_token = 64;
        peer.context(None, None).await;
        peer
    }

    /// Reject an invalid client proof or send a broken server proof, then require EOF.
    pub async fn reject_digest(&mut self, expected: &TokenProto, fault: InvalidDigest) {
        let proof = self.challenge_digest(expected, SaslQop::Auth, true).await;
        assert_eq!(
            proof.authenticated,
            !matches!(fault, InvalidDigest::WrongPassword)
        );
        match fault {
            InvalidDigest::WrongPassword => {
                self.exception(
                    -33,
                    RpcStatusProto::Fatal,
                    RpcErrorCodeProto::FatalUnauthorized,
                )
                .await;
            }
            InvalidDigest::ForgedProof => {
                let mut forged = proof.rspauth;
                let last = forged.last_mut().unwrap();
                *last = if *last == b'0' { b'1' } else { b'0' };
                self.sasl(SaslState::Success, Some(forged)).await;
            }
            InvalidDigest::MissingProof => self.sasl(SaslState::Success, None).await,
        }
        self.eof().await;
    }
}

// One-shot RFC 1321 for the short test transcript. The production digest is
// private, and using it to compute the expected response would mask regressions.
fn md5(input: &[u8]) -> [u8; 16] {
    const ROTATE: [[u32; 4]; 4] = [
        [7, 12, 17, 22],
        [5, 9, 14, 20],
        [4, 11, 16, 23],
        [6, 10, 15, 21],
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];
    let mut padded = input.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&(input.len() as u64 * 8).to_le_bytes());
    let mut state = [0x67452301_u32, 0xefcdab89, 0x98badcfe, 0x10325476].map(Wrapping);
    for block in padded.chunks_exact(64) {
        let mut words = [Wrapping(0); 16];
        for (word, bytes) in words.iter_mut().zip(block.chunks_exact(4)) {
            *word = Wrapping(u32::from_le_bytes(bytes.try_into().unwrap()));
        }
        let [mut a, mut b, mut c, mut d] = state;
        for (i, k) in K.into_iter().enumerate() {
            let (f, index) = match i / 16 {
                0 => (d ^ (b & (c ^ d)), i),
                1 => (c ^ (d & (b ^ c)), (5 * i + 1) % 16),
                2 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let t = a + f + words[index] + Wrapping(k);
            let next = b + Wrapping(t.0.rotate_left(ROTATE[i / 16][i % 4]));
            [a, b, c, d] = [d, next, b, c];
        }
        for (word, delta) in state.iter_mut().zip([a, b, c, d]) {
            *word += delta;
        }
    }
    state
        .map(|word| word.0.to_le_bytes())
        .concat()
        .try_into()
        .unwrap()
}
