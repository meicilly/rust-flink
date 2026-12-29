//! Publish typed JSON, then transcode the stored rows to CSV on each scheme.
use flink_filesystems::{
    FileSystem, FileSystemFactory, FileSystemRegistry, MemoryFileSystem, Path, WriteMode,
};
use flink_formats::{
    CsvFormat, CsvOptions, CsvRecord, DeserializationSchema, JsonFormat, SerializationSchema,
};
use rh_common_error::{ErrorCode, Result};
use serde::{Deserialize, Serialize};
use std::{env, sync::Arc};

struct Plugin(Arc<MemoryFileSystem>);

impl FileSystemFactory for Plugin {
    fn create(&self, path: &Path) -> Result<Arc<dyn FileSystem>> {
        assert_eq!(path.authority(), Some("bucket"));
        Ok(self.0.clone())
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Event {
    id: u64,
    name: String,
    note: Option<String>,
}

impl Event {
    fn csv(&self) -> CsvRecord {
        CsvRecord::new(vec![
            Some(self.id.to_string()),
            Some(self.name.clone()),
            self.note.clone(),
        ])
    }
}

fn publish(registry: &FileSystemRegistry, uri: &str, data: &[u8]) -> Result<Vec<u8>> {
    let (fs, path) = registry.resolve(uri)?;
    let (_, staged) = registry.resolve(&format!("{uri}.pending"))?;
    assert_eq!(fs.scheme(), uri.split_once(':').unwrap().0);
    fs.write(&staged, data, WriteMode::NoOverwrite)?;
    fs.write_atomic(&path, b"old", WriteMode::NoOverwrite)?;
    assert!(fs
        .rename_atomic(&staged, &path, WriteMode::NoOverwrite)
        .is_err());
    assert_eq!(fs.read(&path)?, b"old");
    assert_eq!(fs.read(&staged)?, data);
    fs.rename_atomic(&staged, &path, WriteMode::Overwrite)?;
    assert!(!fs.exists(&staged)?);
    let (reader, published) = registry.resolve(uri)?;
    assert_eq!(reader.stat(&published)?.len, data.len() as u64);
    let bytes = reader.read(&published)?;
    assert_eq!(bytes, data);
    Ok(bytes)
}

fn main() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let plugin = "archive://bucket/records";
    assert!(registry.resolve(plugin).is_err());
    let factory = Plugin(Arc::new(MemoryFileSystem::with_scheme("archive")?));
    assert!(registry
        .register_factory("archive", Arc::new(factory))?
        .is_none());

    let json = JsonFormat::<Vec<Event>>::new();
    let csv = CsvFormat::with_options(CsvOptions {
        null_literal: Some("NULL".into()),
        ..Default::default()
    })?;
    let rows = vec![
        Event {
            id: 1,
            name: "quoted \"name\"".into(),
            note: None,
        },
        Event {
            id: 2,
            name: "上海,浦东".into(),
            note: Some("line 1\nline 2".into()),
        },
        Event {
            id: 3,
            name: String::new(),
            note: Some("NULL".into()),
        },
    ];
    let file = format!("file://{}/records", env::current_dir()?.display());
    for base in [&file, "mem://bucket/records", plugin] {
        let bytes = publish(
            &registry,
            &format!("{base}/data.json"),
            &json.serialize(&rows)?,
        )?;
        let decoded = json.deserialize(&bytes)?;
        assert_eq!(decoded, rows);
        let records: Vec<_> = decoded.iter().map(Event::csv).collect();
        let mut document = Vec::new();
        for row in &records {
            let message = csv.serialize(row)?;
            assert_eq!(&csv.deserialize(&message)?, row);
            document.extend(message);
        }
        let bytes = publish(&registry, &format!("{base}/data.csv"), &document)?;
        assert_eq!(csv.deserialize_records(&bytes)?, records);
    }
    assert!(registry.unregister_factory("archive")?.is_some());
    assert!(registry.resolve(plugin).is_err());

    for bad in [b"[{".as_slice(), br#"[{"id":"oops","name":"x"}]"#, &[0xff]] {
        assert_eq!(
            json.deserialize(bad).unwrap_err().code(),
            ErrorCode::Serialization
        );
    }
    for bad in [b"1,\"unfinished".as_slice(), b"1,\"a\"b", &[0xff]] {
        assert_eq!(
            csv.deserialize(bad).unwrap_err().code(),
            ErrorCode::Serialization
        );
    }
    Ok(())
}
