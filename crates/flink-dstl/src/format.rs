use crate::{invalid, SequenceNumber, StateChange};
use flink_core::KeyGroupRange;
use rh_common_error::Result;

// Big endian. Header: magic, version, first sequence, key-group bounds, CRC.
// Frame: body length, sequence, key group, operation, payload, CRC. The
// length prefix is covered by the frame CRC as well.
pub(crate) const HEADER_SIZE: usize = 28;
pub(crate) const FIXED_BODY: usize = 8 + 4 + 1;

const CRC_TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut x = i as u32;
        let mut bit = 0;
        while bit < 8 {
            x = (x >> 1) ^ if x & 1 != 0 { 0xedb88320 } else { 0 };
            bit += 1;
        }
        table[i] = x;
        i += 1;
    }
    table
};

/// IEEE CRC-32 (reflected polynomial 0xedb88320).
pub fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0u32, |crc, b| {
        (crc >> 8) ^ CRC_TABLE[(crc as u8 ^ b) as usize]
    })
}

pub(crate) fn header(first: SequenceNumber, groups: KeyGroupRange) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_SIZE);
    out.extend(b"DSTL");
    out.extend(1u32.to_be_bytes());
    out.extend(first.0.to_be_bytes());
    out.extend(groups.start().to_be_bytes());
    out.extend(groups.end().to_be_bytes());
    out.extend(crc32(&out).to_be_bytes());
    out
}

pub(crate) fn frame(sqn: SequenceNumber, change: &StateChange) -> Result<Vec<u8>> {
    let len = u32::try_from(change.payload.len())
        .ok()
        .and_then(|n| n.checked_add(FIXED_BODY as u32))
        .ok_or_else(|| invalid("oversized DSTL frame"))?;
    let mut out = Vec::with_capacity(len as usize + 8);
    out.extend(len.to_be_bytes());
    out.extend(sqn.0.to_be_bytes());
    out.extend(change.key_group.to_be_bytes());
    out.push(change.operation as u8);
    out.extend(&change.payload);
    out.extend(crc32(&out).to_be_bytes());
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ieee_crc32_check_values() {
        assert_eq!(crc32(b"123456789"), 0xcbf43926);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn sequence_numbers_are_numeric_and_never_wrap() {
        let first = SequenceNumber::initial();
        assert!(first < first.next());
        assert!(SequenceNumber(9) < SequenceNumber(10));
        assert_eq!(first.next().to_string(), "1");
        assert_eq!(SequenceNumber(u64::MAX).checked_next(), None);
    }
}
