//! One append-only file pair per subpartition. Only a sealed index can be
//! reopened. Readers check each payload on demand, including uncompressed
//! data and events. Dropping a finished store preserves it for recovery.
use crate::buffer::is_data;
use crate::codec::{crc32, owned_buffer};
use crate::pipeline::network_error;
use crate::tcp::{buffer_data_type, data_type_tag};
use crate::{BufferCompressor, BufferDecompressor, CompressionConfig, MAX_FRAME_SIZE};
use bytes::{Buf, BufMut};
use flink_core::{Buffer, DataType};
use rh_common_error::Result;
use std::fs::{self, File};
use std::io::{BufReader, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub trait BoundedData: Send + Sync {
    fn write_buffer(&mut self, buffer: Buffer) -> Result<()>;
    fn finish(&mut self) -> Result<()>;
    fn create_reader(&self) -> Result<BoundedDataReader>;
    fn release(&mut self) -> Result<()>;
}

/// All lengths and offsets refer to the .data file except uncompressed_length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BufferIndexEntry {
    pub sequence_number: i32,
    pub data_type: DataType,
    pub compressed: bool,
    pub uncompressed_length: u32,
    pub offset: u64,
    pub length: u32,
    pub checksum: u32,
}

// Big endian, in field order, followed by CRC32 of the preceding 26 bytes.
// A fixed-size footer commits the version, entry count and exact data length.
const ENTRY_SIZE: usize = 30;
const MAGIC: &[u8; 8] = b"FLNKIDX1";
const FOOTER_SIZE: u64 = 24;

impl BufferIndexEntry {
    fn encode(self) -> Result<[u8; ENTRY_SIZE]> {
        let mut entry = [0; ENTRY_SIZE];
        let mut out = entry.as_mut_slice();
        out.put_i32(self.sequence_number);
        out.put_u8(data_type_tag(self.data_type)?);
        out.put_u8(self.compressed.into());
        out.put_u32(self.uncompressed_length);
        out.put_u64(self.offset);
        out.put_u32(self.length);
        out.put_u32(self.checksum);
        let checksum = crc32(&entry[..ENTRY_SIZE - 4]);
        entry[ENTRY_SIZE - 4..].copy_from_slice(&checksum.to_be_bytes());
        Ok(entry)
    }

    fn read(input: &mut impl Read, index: usize) -> Result<Self> {
        let mut bytes = [0; ENTRY_SIZE];
        input.read_exact(&mut bytes)?;
        let (mut fields, checksum) = bytes.split_last_chunk::<4>().unwrap();
        if crc32(fields) != u32::from_be_bytes(*checksum) {
            return Err(network_error("corrupt shuffle index entry"));
        }
        let sequence_number = fields.get_i32();
        let data_type = buffer_data_type(fields.get_u8())?;
        let flags = fields.get_u8();
        let entry = Self {
            sequence_number,
            data_type,
            compressed: flags == 1,
            uncompressed_length: fields.get_u32(),
            offset: fields.get_u64(),
            length: fields.get_u32(),
            checksum: fields.get_u32(),
        };
        if sequence_number < 0
            || sequence_number as usize != index
            || flags > 1
            || entry.uncompressed_length as usize > MAX_FRAME_SIZE
            || if entry.compressed {
                !is_data(data_type) || entry.length >= entry.uncompressed_length
            } else {
                entry.length != entry.uncompressed_length
            }
        {
            return Err(network_error("invalid shuffle buffer metadata"));
        }
        Ok(entry)
    }
}

struct Writer {
    data: File,
    index: File,
    compressor: BufferCompressor,
    // A partially written entry must never be followed by a commit footer.
    failed: bool,
}

pub struct FileChannelBoundedData {
    data_path: PathBuf,
    index_path: PathBuf,
    writer: Option<Writer>,
    data_size: u64,
    kinds: Arc<Vec<DataType>>,
    data_count: usize,
    released: Arc<AtomicBool>,
}

fn paths(base: &Path) -> (PathBuf, PathBuf) {
    let path = |suffix: &str| {
        let mut name = base.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name)
    };
    (path(".data"), path(".index"))
}

fn remove(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

impl FileChannelBoundedData {
    /// Appends .data and .index to the base path. Never truncates existing files.
    pub fn create(base: impl AsRef<Path>) -> Result<Self> {
        Self::create_with_compression(base, CompressionConfig::default())
    }

    pub fn create_with_compression(
        base: impl AsRef<Path>,
        compression: CompressionConfig,
    ) -> Result<Self> {
        let compressor = BufferCompressor::new(compression)?;
        let (data_path, index_path) = paths(base.as_ref());
        if let Some(parent) = data_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let data = File::create_new(&data_path)?;
        let index = match File::create_new(&index_path) {
            Ok(file) => file,
            Err(err) => {
                drop(data);
                remove(&data_path)?;
                return Err(err.into());
            }
        };
        Ok(Self {
            data_path,
            index_path,
            writer: Some(Writer {
                data,
                index,
                compressor,
                failed: false,
            }),
            data_size: 0,
            kinds: Arc::default(),
            data_count: 0,
            released: Arc::default(),
        })
    }

    pub fn open_existing(base: impl AsRef<Path>) -> Result<Self> {
        let (data_path, index_path) = paths(base.as_ref());
        let mut files = DiskReader::open(&data_path, &index_path)?;
        let (count, data_size) = files.footer()?;
        files.index.rewind()?;
        let mut index = BufReader::new(files.index);
        let mut kinds = Vec::new();
        let mut offset = 0;
        let mut data_count = 0;
        for i in 0..count {
            let entry = BufferIndexEntry::read(&mut index, i)?;
            if entry.offset != offset {
                return Err(network_error("non-contiguous shuffle offsets"));
            }
            offset += u64::from(entry.length);
            kinds.push(entry.data_type);
            data_count += usize::from(is_data(entry.data_type));
        }
        if offset != data_size {
            return Err(network_error("shuffle data length mismatch"));
        }
        Ok(Self {
            data_path,
            index_path,
            writer: None,
            data_size,
            kinds: Arc::new(kinds),
            data_count,
            released: Arc::default(),
        })
    }

    pub fn data_path(&self) -> &Path {
        &self.data_path
    }

    pub fn index_path(&self) -> &Path {
        &self.index_path
    }

    pub fn size(&self) -> u64 {
        self.data_size
    }

    pub fn len(&self) -> usize {
        self.kinds.len()
    }

    pub fn is_empty(&self) -> bool {
        self.kinds.is_empty()
    }

    pub fn is_finished(&self) -> bool {
        self.writer.is_none() && !self.is_released()
    }

    pub fn is_released(&self) -> bool {
        self.released.load(Ordering::Acquire)
    }

    pub(super) fn kinds(&self) -> &[DataType] {
        &self.kinds
    }

    pub(super) fn check_end(&self) -> Result<()> {
        let Some((DataType::EndOfPartition, prefix)) = self.kinds.split_last() else {
            return Err(network_error("missing end of partition"));
        };
        if prefix.contains(&DataType::EndOfPartition) {
            return Err(network_error("premature end of partition"));
        }
        Ok(())
    }

    fn writer(&mut self) -> Result<&mut Writer> {
        self.writer
            .as_mut()
            .filter(|w| !w.failed)
            .ok_or_else(|| network_error("shuffle file is closed or failed"))
    }

    pub fn flush(&mut self) -> Result<()> {
        let writer = self.writer()?;
        writer.data.sync_data()?;
        writer.index.sync_data()?;
        Ok(())
    }

    // Hybrid readers may read committed entries of an unsealed file. The
    // memory manager publishes their indices only after both writes succeed.
    pub(super) fn disk_reader(&self) -> Result<DiskReader> {
        if self.is_released() {
            return Err(network_error("shuffle file released"));
        }
        DiskReader::open(&self.data_path, &self.index_path)
    }
}

impl BoundedData for FileChannelBoundedData {
    fn write_buffer(&mut self, buffer: Buffer) -> Result<()> {
        let sequence_number =
            i32::try_from(self.len()).map_err(|_| network_error("too many buffers"))?;
        let offset = self.data_size;
        let writer = self.writer()?;
        if buffer.readable_bytes() > MAX_FRAME_SIZE {
            return Err(network_error("oversized shuffle buffer"));
        }
        let (buffer, original) = if buffer.compressed {
            let decoded =
                BufferDecompressor::new(CompressionConfig::default()).decompress(buffer.clone())?;
            (buffer, decoded.readable_bytes())
        } else {
            let original = buffer.readable_bytes();
            (writer.compressor.compress(buffer)?, original)
        };
        let entry = BufferIndexEntry {
            sequence_number,
            data_type: buffer.data_type,
            offset,
            compressed: buffer.compressed,
            uncompressed_length: original as u32,
            length: buffer.readable_bytes() as u32,
            checksum: crc32(buffer.as_slice()),
        };
        let encoded = entry.encode()?;
        writer.failed = true;
        writer.data.write_all(buffer.as_slice())?;
        writer.index.write_all(&encoded)?;
        writer.failed = false;
        self.data_size += u64::from(entry.length);
        self.data_count += usize::from(is_data(entry.data_type));
        Arc::make_mut(&mut self.kinds).push(entry.data_type);
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        if self.is_finished() {
            return Ok(());
        }
        let count = self.len() as u64;
        let size = self.data_size;
        let writer = self.writer()?;
        writer.failed = true;
        writer.data.sync_all()?;
        writer.index.write_all(MAGIC)?;
        writer.index.write_all(&count.to_be_bytes())?;
        writer.index.write_all(&size.to_be_bytes())?;
        writer.index.sync_all()?;
        self.writer = None;
        Ok(())
    }

    fn create_reader(&self) -> Result<BoundedDataReader> {
        if !self.is_finished() {
            return Err(network_error("bounded data not finished or released"));
        }
        let mut files = self.disk_reader()?;
        if files.footer()? != (self.len(), self.data_size) {
            return Err(network_error("shuffle file changed after finish"));
        }
        Ok(BoundedDataReader {
            files,
            kinds: self.kinds.clone(),
            released: self.released.clone(),
            next: 0,
            remaining_data: self.data_count,
        })
    }

    fn release(&mut self) -> Result<()> {
        if !self.released.swap(true, Ordering::AcqRel) {
            self.writer = None;
            let data = remove(&self.data_path);
            let index = remove(&self.index_path);
            data.and(index)?;
        }
        Ok(())
    }
}

impl Drop for FileChannelBoundedData {
    fn drop(&mut self) {
        if self.writer.is_some() {
            let _ = self.release();
        }
    }
}

// Each consumer has independent file positions. No disk I/O or decompression
// needs a lock shared with the producer or another reader.
pub(super) struct DiskReader {
    data: File,
    index: File,
}

impl DiskReader {
    fn open(data: &Path, index: &Path) -> Result<Self> {
        Ok(Self {
            data: File::open(data)?,
            index: File::open(index)?,
        })
    }

    fn footer(&mut self) -> Result<(usize, u64)> {
        let len = self.index.metadata()?.len();
        let mut footer = [0; FOOTER_SIZE as usize];
        self.index.seek(SeekFrom::End(-(FOOTER_SIZE as i64)))?;
        self.index.read_exact(&mut footer)?;
        let mut input = footer.as_slice();
        let version = input.get_u64();
        let count = input.get_u64();
        let size = input.get_u64();
        if version != u64::from_be_bytes(*MAGIC)
            || count > i32::MAX as u64 + 1
            || len != count * ENTRY_SIZE as u64 + FOOTER_SIZE
            || size != self.data.metadata()?.len()
        {
            return Err(network_error("invalid shuffle file footer"));
        }
        Ok((count as usize, size))
    }

    fn entry(&mut self, index: usize) -> Result<BufferIndexEntry> {
        self.index
            .seek(SeekFrom::Start(index as u64 * ENTRY_SIZE as u64))?;
        BufferIndexEntry::read(&mut self.index, index)
    }

    pub(super) fn read_buffer(&mut self, index: usize, kind: DataType) -> Result<Buffer> {
        let entry = self.entry(index)?;
        if entry.data_type != kind {
            return Err(network_error("shuffle data type mismatch"));
        }
        self.data.seek(SeekFrom::Start(entry.offset))?;
        let mut bytes = vec![0; entry.length as usize];
        self.data.read_exact(&mut bytes)?;
        if crc32(&bytes) != entry.checksum {
            return Err(network_error("corrupt shuffle data"));
        }
        if entry.compressed {
            bytes =
                BufferDecompressor::decode_payload(&bytes, 0, entry.uncompressed_length as usize)?;
            if bytes.len() != entry.uncompressed_length as usize {
                return Err(network_error("incorrect decoded shuffle length"));
            }
        }
        Ok(owned_buffer(bytes, kind))
    }
}

pub struct BoundedDataReader {
    files: DiskReader,
    kinds: Arc<Vec<DataType>>,
    released: Arc<AtomicBool>,
    next: usize,
    remaining_data: usize,
}

impl BoundedDataReader {
    fn check(&self) -> Result<()> {
        if self.is_released() {
            return Err(network_error("bounded data released"));
        }
        Ok(())
    }

    pub fn is_released(&self) -> bool {
        self.released.load(Ordering::Acquire)
    }

    pub fn entry(&mut self, index: usize) -> Result<BufferIndexEntry> {
        self.check()?;
        if index >= self.kinds.len() {
            return Err(network_error("invalid shuffle buffer index"));
        }
        self.files.entry(index)
    }

    /// Random access does not advance the sequential cursor.
    pub fn read_buffer(&mut self, index: usize) -> Result<Buffer> {
        self.check()?;
        let kind = self
            .kinds
            .get(index)
            .ok_or_else(|| network_error("invalid shuffle buffer index"))?;
        self.files.read_buffer(index, *kind)
    }

    pub fn next_buffer(&mut self) -> Result<Option<Buffer>> {
        let Some(kind) = self.peek_data_type()? else {
            return Ok(None);
        };
        let buffer = self.files.read_buffer(self.next, kind)?;
        self.next += 1;
        self.remaining_data -= usize::from(is_data(kind));
        Ok(Some(buffer))
    }

    pub fn peek_data_type(&self) -> Result<Option<DataType>> {
        self.check()?;
        Ok(self.kinds.get(self.next).copied())
    }

    pub fn position(&self) -> usize {
        self.next
    }

    pub fn backlog(&self) -> usize {
        self.remaining_data
    }
}
