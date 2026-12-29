//! `org.apache.flink.queryablestate.messages`

pub mod kv_state_id;
pub mod kv_state_internal_request;
pub mod kv_state_request;
pub mod kv_state_response;

pub use kv_state_id::KvStateID;
pub use kv_state_internal_request::KvStateInternalRequest;
pub use kv_state_request::KvStateRequest;
pub use kv_state_response::KvStateResponse;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::network::MessageBody;
    use flink_core::JobID;
    use rh_common_error::Result;

    const LOWER: u64 = 0x0102030405060708;
    const UPPER: u64 = 0xf1f2f3f4f5f6f7f8;

    // Captured from the corresponding Flink 2.0.0 Java serialize() methods.
    const REQUEST: &[u8] = &[
        1, 2, 3, 4, 5, 6, 7, 8, 0xf1, 0xf2, 0xf3, 0xf4, 0xf5, 0xf6, 0xf7, 0xf8, 0, 0, 0, 4, b'a',
        0xe6, 0xb0, 0xb4, 0xff, 0xff, 0xff, 0xfe, 0, 0, 0, 3, 0, 42, 255,
    ];
    const RESPONSE: &[u8] = &[0, 0, 0, 3, 0, 42, 255];
    const INTERNAL: &[u8] = &[
        1, 2, 3, 4, 5, 6, 7, 8, 0xf1, 0xf2, 0xf3, 0xf4, 0xf5, 0xf6, 0xf7, 0xf8, 0, 0, 0, 3, 0, 42,
        255,
    ];

    fn check_body<M: MessageBody + std::fmt::Debug + PartialEq>(
        body: M,
        wire: &[u8],
    ) -> Result<()> {
        assert_eq!(body.serialize()?, wire);
        assert_eq!(M::deserialize(wire)?, body);
        for end in 0..wire.len() {
            assert!(
                M::deserialize(&wire[..end]).is_err(),
                "accepted {end} bytes"
            );
        }
        assert!(M::deserialize(&[wire, &[0]].concat()).is_err());
        Ok(())
    }

    #[test]
    fn external_request_uses_utf8_byte_length_and_signed_hash() -> Result<()> {
        let job = JobID::from_parts(LOWER, UPPER);
        check_body(KvStateRequest::new(job, "a水", -2, [0, 42, 255]), REQUEST)?;
        check_body(
            KvStateRequest::new(JobID::from_parts(0, 0), "", 0, []),
            &[0; 28],
        )
    }

    #[test]
    fn response_is_length_prefixed_bytes() -> Result<()> {
        check_body(KvStateResponse::new([0, 42, 255]), RESPONSE)?;
        check_body(KvStateResponse::new([]), &[0; 4])
    }

    #[test]
    fn internal_request_and_id_use_lower_long_first() -> Result<()> {
        let id = KvStateID::from_parts(LOWER, UPPER);
        assert_eq!(id.to_string(), "0102030405060708f1f2f3f4f5f6f7f8");
        check_body(KvStateInternalRequest::new(id, [0, 42, 255]), INTERNAL)?;
        check_body(
            KvStateInternalRequest::new(KvStateID::from_parts(0, 0), []),
            &[0; 20],
        )
    }

    #[test]
    fn reject_negative_and_unavailable_field_lengths() {
        for length in [-1, i32::MIN, i32::MAX] {
            let bad = length.to_be_bytes();
            for offset in [16, 28] {
                let mut request = REQUEST.to_vec();
                request[offset..offset + 4].copy_from_slice(&bad);
                assert!(KvStateRequest::deserialize(&request).is_err());
            }
            let mut internal = INTERNAL.to_vec();
            internal[16..20].copy_from_slice(&bad);
            assert!(KvStateInternalRequest::deserialize(&internal).is_err());
            assert!(KvStateResponse::deserialize(&bad).is_err());
        }
    }
}
