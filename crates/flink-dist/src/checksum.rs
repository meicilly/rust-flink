//! IEEE CRC-32, reflected polynomial, with a fixed-size buffer for large binaries.
use std::io::{self, Read};

const TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        let mut crc = index as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 0 {
                crc >> 1
            } else {
                (crc >> 1) ^ 0xedb8_8320
            };
            bit += 1;
        }
        table[index] = crc;
        index += 1;
    }
    table
};

pub(crate) fn crc32(mut input: impl Read) -> io::Result<String> {
    let mut buffer = [0; 32 * 1024];
    let mut crc = u32::MAX;
    loop {
        let n = match input.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        for &byte in &buffer[..n] {
            crc = TABLE[(crc as u8 ^ byte) as usize] ^ (crc >> 8);
        }
    }
    Ok(format!("{:08x}", !crc))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ieee_reference_vectors() {
        assert_eq!(crc32(&b""[..]).unwrap(), "00000000");
        assert_eq!(crc32(&b"123456789"[..]).unwrap(), "cbf43926");
        assert_eq!(crc32(io::repeat(b'a').take(1_000_000)).unwrap(), "dc25bfbc");
    }
}
