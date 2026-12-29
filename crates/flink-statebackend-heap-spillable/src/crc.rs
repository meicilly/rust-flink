//! Incremental reflected IEEE CRC-32 for both spill records and FKGS streams.

const TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < table.len() {
        let mut x = i as u32;
        let mut bit = 0;
        while bit < 8 {
            x = (x >> 1) ^ if x & 1 == 0 { 0 } else { 0xedb88320 };
            bit += 1;
        }
        table[i] = x;
        i += 1;
    }
    table
};

#[derive(Default)]
pub(crate) struct Crc32(u32);

impl Crc32 {
    pub fn update(&mut self, bytes: &[u8]) {
        self.0 = !bytes.iter().fold(!self.0, |crc, byte| {
            (crc >> 8) ^ TABLE[(crc as u8 ^ byte) as usize]
        });
    }

    pub fn finish(self) -> u32 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ieee_check_value_across_chunks() {
        let mut crc = Crc32::default();
        crc.update(b"123");
        crc.update(b"456789");
        assert_eq!(crc.finish(), 0xcbf43926);
    }
}
