use crate::common::*;
use flink_filesystems::{FileSystem, FileSystemRegistry, Path, WriteMode};
use flink_table_common::*;
use rh_common_error::Result;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

pub struct FileSystemTableFactory {
    registry: FactoryRegistry,
    filesystems: FileSystemRegistry,
}
factory!(
    FileSystemTableFactory,
    "filesystem",
    ["path", "format"],
    ["projection"]
);
impl FileSystemTableFactory {
    pub fn new(registry: FactoryRegistry) -> Self {
        Self {
            registry,
            filesystems: FileSystemRegistry::new(),
        }
    }
    pub fn filesystems(&self) -> &FileSystemRegistry {
        &self.filesystems
    }
}
struct FileTableSource {
    fs: Arc<dyn FileSystem>,
    path: Path,
    decoder: Box<dyn RowDataDeserializer>,
    mode: ChangelogMode,
}
impl DynamicTableSourceFactory for FileSystemTableFactory {
    fn create_dynamic_table_source(
        &self,
        c: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>> {
        let mut helper = FactoryUtil::create_table_factory_helper(&self.registry, self, c);
        let format = helper.discover_decoding_format(FORMAT)?;
        helper.validate()?;
        let (fs, path) = self.filesystems.resolve(required(c, "path")?)?;
        let decoder = if let Some(projection) = c.options().get("projection") {
            let columns = projection
                .split(',')
                .map(|s| {
                    let s = s.trim();
                    s.parse::<usize>()
                        .ok()
                        .or_else(|| c.schema().index_of(s))
                        .ok_or_else(|| invalid(format!("invalid projection {s}")))
                })
                .collect::<Result<Vec<_>>>()?;
            format.apply_projection(c.schema(), &columns)?
        } else {
            format.create_runtime_decoder(c.schema())?
        };
        Ok(Box::new(FileTableSource {
            fs,
            path,
            decoder,
            mode: format.changelog_mode(),
        }))
    }
}
impl DynamicTableSource for FileTableSource {
    fn as_summary_string(&self) -> String {
        "filesystem".into()
    }
    fn changelog_mode(&self) -> ChangelogMode {
        self.mode.clone()
    }
    fn scan_rows(&self) -> Result<Vec<RowData>> {
        let mut rows = vec![];
        for file in self.fs.list_status(&self.path)? {
            if file.is_dir
                || file
                    .path
                    .path()
                    .rsplit('/')
                    .next()
                    .is_some_and(|n| n.starts_with(['.', '_']))
            {
                continue;
            }
            rows.extend(self.decoder.deserialize_batch(&self.fs.read(&file.path)?)?);
        }
        Ok(rows)
    }
}
struct FileTableSink {
    fs: Arc<dyn FileSystem>,
    path: Path,
    encoder: Box<dyn RowDataSerializer>,
    mode: ChangelogMode,
}
impl DynamicTableSinkFactory for FileSystemTableFactory {
    fn create_dynamic_table_sink(
        &self,
        c: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>> {
        let mut helper = FactoryUtil::create_table_factory_helper(&self.registry, self, c);
        let format = helper.discover_encoding_format(FORMAT)?;
        helper.validate()?;
        let (fs, path) = self.filesystems.resolve(required(c, "path")?)?;
        Ok(Box::new(FileTableSink {
            fs,
            path,
            encoder: format.create_runtime_encoder(c.schema())?,
            mode: format.changelog_mode(),
        }))
    }
}
impl DynamicTableSink for FileTableSink {
    fn as_summary_string(&self) -> String {
        "filesystem".into()
    }
    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        self.mode.clone()
    }
    fn write_rows(&self, rows: &[RowData]) -> Result<u64> {
        // Each part is a complete format message, including for binary formats.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        self.fs.mkdirs(&self.path)?;
        let batch = NEXT.fetch_add(1, Ordering::Relaxed);
        let id = flink_core::OperatorID::new();
        for (i, row) in rows.iter().enumerate() {
            let path = self.path.join(&format!("part-{batch:020}-{id}-{i:020}"))?;
            self.fs
                .write_atomic(&path, &self.encoder.serialize(row)?, WriteMode::NoOverwrite)?;
        }
        Ok(rows.len() as u64)
    }
}
