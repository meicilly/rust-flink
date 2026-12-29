use super::*;
use flink_table_common::{
    CatalogTable, ChangelogMode, ConfigOption, DynamicTableFactoryContext, Factory,
    FactoryRegistry, FactoryUtil, ObjectIdentifier, VALUE_FORMAT,
};
use std::collections::BTreeMap;
use std::sync::Arc;

const FORMATS: [&str; 6] = ["avro", "csv", "json", "orc", "parquet", "protobuf"];

fn builtins() -> Result<FactoryRegistry> {
    let mut registry = FactoryRegistry::new();
    register_builtin_format_factories(&mut registry)?;
    Ok(registry)
}

fn context(schema: Schema) -> DynamicTableFactoryContext {
    DynamicTableFactoryContext::new(
        ObjectIdentifier::new("catalog", "database", "events"),
        CatalogTable::new(schema, BTreeMap::new()),
    )
}

fn options(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|&(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

#[test]
fn registers_both_roles_and_propagates_duplicate_errors() -> Result<()> {
    let mut registry = builtins()?;
    assert_eq!(registry.list_decoding_format_factories(), FORMATS);
    assert_eq!(registry.list_encoding_format_factories(), FORMATS);
    let error = register_builtin_format_factories(&mut registry).unwrap_err();
    assert_eq!(error.code, ErrorCode::Config);
    assert!(error.message.contains("decoding format factory 'parquet'"));

    let mut registry = FactoryRegistry::new();
    let existing: Arc<dyn flink_table_common::SerializationFormatFactory> =
        Arc::new(ParquetFileFormatFactory);
    registry.register_encoding_format_factory(existing.clone())?;
    let error = register_builtin_format_factories(&mut registry).unwrap_err();
    assert!(error.message.contains("encoding format factory 'parquet'"));
    assert!(Arc::ptr_eq(
        &existing,
        &registry.discover_encoding_format_factory("parquet")?
    ));
    Ok(())
}

#[test]
fn all_formats_roundtrip_physical_types_and_project_in_requested_order() -> Result<()> {
    let registry = builtins()?;
    let (schema, mut row) = sample();
    row.kind = RowKind::Insert;
    let context = context(schema.clone());
    for id in FORMATS {
        let source = FactoryUtil::discover_decoding_format_factory(&registry, id)?;
        let sink = FactoryUtil::discover_encoding_format_factory(&registry, id)?;
        assert_eq!(source.factory_identifier(), id);
        assert_eq!(sink.factory_identifier(), id);
        let declared = source.optional_options();
        assert_eq!(declared, sink.optional_options());
        let forwarded = source.forward_options();
        assert_eq!(forwarded, sink.forward_options());
        assert!(forwarded.iter().all(|option| declared.contains(option)));
        assert!(forwarded
            .iter()
            .all(|option| option.key != "ignore-parse-errors"));
        if matches!(id, "json" | "csv") {
            assert!(!forwarded.is_empty());
        }
        let decoding = source.create_decoding_format(&context, &BTreeMap::new())?;
        let encoding = sink.create_encoding_format(&context, &BTreeMap::new())?;
        assert_eq!(decoding.changelog_mode(), ChangelogMode::insert_only());
        assert_eq!(encoding.changelog_mode(), decoding.changelog_mode());
        let encoder = encoding.create_runtime_encoder(&schema)?;
        let decoder = decoding.create_runtime_decoder(&schema)?;
        let bytes = encoder.serialize(&row)?;
        assert_eq!(decoder.deserialize(&bytes)?, Some(row.clone()), "{id}");
        let projected = decoding.apply_projection(&schema, &[1, 0])?;
        assert_eq!(
            projected.deserialize(&bytes)?,
            Some(RowData::insert(vec![
                row.fields[1].clone(),
                row.fields[0].clone()
            ])),
            "{id}"
        );
        assert!(decoding.apply_projection(&schema, &[row.arity()]).is_err());
        assert!(encoder.serialize(&RowData::insert(vec![])).is_err());
        assert!(decoder.deserialize(&[0xff]).is_err());
    }
    Ok(())
}

#[test]
fn rejects_unknown_and_malformed_options_in_both_directions() -> Result<()> {
    let registry = builtins()?;
    let context = context(sample().0);
    for (id, key, value) in [
        ("parquet", "row-group-size", "0"),
        ("orc", "stripe-size", "-1"),
        ("avro", "ignore-parse-errors", "yes"),
        ("protobuf", "ignore-parse-errors", "1"),
        ("json", "ignore-parse-errors", "bad"),
        ("json", "timestamp-format.standard", "epoch"),
        ("csv", "ignore-parse-errors", "not-bool"),
        ("csv", "field-delimiter", "||"),
        ("csv", "quote-character", ""),
        ("csv", "escape-character", ","),
        ("csv", "null-literal", "a,b"),
    ] {
        let source = registry.discover_decoding_format_factory(id)?;
        let sink = registry.discover_encoding_format_factory(id)?;
        for opts in [options(&[(key, value)]), options(&[("unknown", "x")])] {
            let decode_error = source
                .create_decoding_format(&context, &opts)
                .err()
                .expect(id);
            let encode_error = sink
                .create_encoding_format(&context, &opts)
                .err()
                .expect(id);
            assert_eq!(decode_error.code, ErrorCode::Config);
            assert_eq!(encode_error.code, ErrorCode::Config);
        }
    }
    let conflict = options(&[
        ("ignore-parse-errors", "true"),
        ("fail-on-missing-field", "true"),
    ]);
    assert!(registry
        .discover_decoding_format_factory("json")?
        .create_decoding_format(&context, &conflict)
        .is_err());
    assert!(registry
        .discover_encoding_format_factory("json")?
        .create_encoding_format(&context, &conflict)
        .is_err());
    Ok(())
}

struct ValueFormatTable;

impl Factory for ValueFormatTable {
    fn factory_identifier(&self) -> &str {
        "test-table"
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        vec![ConfigOption::new(VALUE_FORMAT)]
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        vec![]
    }
}

#[test]
fn helper_projects_prefixed_csv_options_and_handles_quoted_nulls() -> Result<()> {
    let registry = builtins()?;
    let schema = Schema::new(vec![
        Column::new("id", L::Int).not_null(),
        Column::new("text", L::VarChar),
        Column::new("literal", L::VarChar),
        Column::new("missing", L::VarChar),
    ]);
    let mut context = context(schema.clone());
    context.catalog_table.options = options(&[
        (VALUE_FORMAT, "csv"),
        ("value.csv.field-delimiter", r"\t"),
        ("value.csv.quote-character", "'"),
        ("value.csv.escape-character", "\\"),
        ("value.csv.null-literal", "NULL"),
        ("value.csv.line-delimiter", r"\n"),
    ]);
    let mut helper =
        FactoryUtil::create_table_factory_helper(&registry, &ValueFormatTable, &context);
    let source = helper.discover_decoding_format(VALUE_FORMAT)?;
    let sink = helper.discover_encoding_format(VALUE_FORMAT)?;
    helper.validate()?;
    let row = RowData::insert(vec![
        V::Int(42),
        V::VarChar("a\tb'c\n".into()),
        V::VarChar("NULL".into()),
        V::Null,
    ]);
    let bytes = sink.create_runtime_encoder(&schema)?.serialize(&row)?;
    assert_eq!(bytes, b"42\t'a\tb\\'c\n'\t'NULL'\tNULL\n");
    let decoder = source.create_runtime_decoder(&schema)?;
    assert_eq!(decoder.deserialize(&bytes)?, Some(row));
    assert!(decoder.deserialize(b"1\tshort").is_err());
    assert!(decoder.deserialize(b"NULL\ta\tb\tc").is_err());
    Ok(())
}

#[test]
fn json_is_a_named_object_and_distinguishes_missing_from_null() -> Result<()> {
    let registry = builtins()?;
    let schema = Schema::new(vec![
        Column::new("id", L::Int).not_null(),
        Column::new("note", L::VarChar),
    ]);
    let context = context(schema.clone());
    let source = registry.discover_decoding_format_factory("json")?;
    let sink = registry.discover_encoding_format_factory("json")?;
    let row = RowData::insert(vec![V::Int(1), V::Null]);
    let strict = options(&[("fail-on-missing-field", "true")]);
    let strict = source
        .create_decoding_format(&context, &strict)?
        .create_runtime_decoder(&schema)?;
    assert_eq!(
        strict.deserialize(br#"{"note":null,"other":true,"id":1}"#)?,
        Some(row.clone())
    );
    assert!(strict.deserialize(br#"{"id":1}"#).is_err());
    let normal = source
        .create_decoding_format(&context, &BTreeMap::new())?
        .create_runtime_decoder(&schema)?;
    assert_eq!(normal.deserialize(br#"{"id":1}"#)?, Some(row.clone()));
    for bad in [
        r#"{"id":null}"#,
        "{}",
        r#"{"id":"1"}"#,
        r#"{"id":2147483648}"#,
        "[]",
        "null",
    ] {
        assert!(normal.deserialize(bad.as_bytes()).is_err(), "{bad}");
    }
    let compact = options(&[("encode.ignore-null-fields", "true")]);
    let encoder = sink
        .create_encoding_format(&context, &compact)?
        .create_runtime_encoder(&schema)?;
    assert_eq!(encoder.serialize(&row)?, br#"{"id":1}"#);
    assert!(encoder
        .serialize(&RowData::insert(vec![V::Null, V::Null]))
        .is_err());
    assert!(encoder
        .serialize(&RowData::insert(vec![V::BigInt(1), V::Null]))
        .is_err());
    Ok(())
}

#[test]
fn ignore_parse_errors_skips_corrupt_messages_and_type_errors() -> Result<()> {
    let registry = builtins()?;
    let schema = Schema::new(vec![Column::new("id", L::TinyInt).not_null()]);
    let context = context(schema.clone());
    let ignore = options(&[("ignore-parse-errors", "true")]);
    for id in ["avro", "protobuf", "json", "csv"] {
        let decoder = registry
            .discover_decoding_format_factory(id)?
            .create_decoding_format(&context, &ignore)?
            .create_runtime_decoder(&schema)?;
        assert_eq!(decoder.deserialize(&[0xff])?, None, "{id}");
        assert!(decoder.deserialize_batch(&[0xff])?.is_empty());
        if id == "json" {
            assert_eq!(decoder.deserialize(br#"{"id":128}"#)?, None);
            assert_eq!(
                decoder.deserialize(br#"{"id":1}"#)?,
                Some(RowData::insert(vec![V::TinyInt(1)]))
            );
        } else if id == "csv" {
            assert_eq!(decoder.deserialize(b"128")?, None);
            assert_eq!(decoder.deserialize(b"\"unterminated")?, None);
            assert_eq!(
                decoder.deserialize(b"1")?,
                Some(RowData::insert(vec![V::TinyInt(1)]))
            );
        }
    }
    Ok(())
}

#[test]
fn columnar_factories_read_all_groups_from_bulk_writers() -> Result<()> {
    let registry = builtins()?;
    let (schema, first) = sample();
    let mut second = first.clone();
    second.kind = RowKind::Insert;
    second.fields[0] = V::Int(2);
    let context = context(schema.clone());
    let mut parquet =
        ParquetBulkWriter::new(schema.clone(), ParquetFormatOptions { row_group_size: 1 });
    let mut orc = OrcBulkWriter::new(schema.clone(), OrcFormatOptions { stripe_size: 1 });
    for row in [&first, &second] {
        parquet.write(row)?;
        orc.write(row)?;
    }
    for (id, bytes) in [("parquet", parquet.finish()?), ("orc", orc.finish()?)] {
        let format = registry
            .discover_decoding_format_factory(id)?
            .create_decoding_format(&context, &BTreeMap::new())?;
        let decoder = format.create_runtime_decoder(&schema)?;
        assert!(decoder.deserialize(&bytes).is_err());
        assert_eq!(
            decoder.deserialize_batch(&bytes)?,
            [first.clone(), second.clone()]
        );
        let projected = format.apply_projection(&schema, &[0])?;
        assert_eq!(
            projected.deserialize_batch(&bytes)?,
            [
                RowData::with_kind(first.kind, vec![V::Int(-4)]),
                RowData::insert(vec![V::Int(2)]),
            ]
        );
    }
    Ok(())
}

#[test]
fn text_wire_values_use_base64_scaled_decimals_and_local_timestamps() -> Result<()> {
    let registry = builtins()?;
    let schema = Schema::new(vec![
        Column::new("ts", L::Timestamp { precision: 3 }),
        Column::new(
            "amount",
            L::Decimal {
                precision: 6,
                scale: 2,
            },
        ),
        Column::new("bytes", L::VarBinary),
    ]);
    let context = context(schema.clone());
    let row = RowData::insert(vec![
        V::Timestamp(-1),
        V::BigInt(-5),
        V::VarBinary(vec![0, 1, 2, 255, 254]),
    ]);
    let iso = options(&[("timestamp-format.standard", "ISO-8601")]);
    let json = br#"{"ts":"1969-12-31T23:59:59.999","amount":-0.05,"bytes":"AAEC//4="}"#;
    let csv = b"1969-12-31 23:59:59.999,-0.05,AAEC//4=\r\n";
    for (id, opts, expected) in [
        ("json", iso, json.as_slice()),
        ("csv", BTreeMap::new(), csv.as_slice()),
    ] {
        let encoder = registry
            .discover_encoding_format_factory(id)?
            .create_encoding_format(&context, &opts)?
            .create_runtime_encoder(&schema)?;
        let decoder = registry
            .discover_decoding_format_factory(id)?
            .create_decoding_format(&context, &opts)?
            .create_runtime_decoder(&schema)?;
        let bytes = encoder.serialize(&row)?;
        if id == "json" {
            let parse = |bytes: &[u8]| serde_json::from_slice::<serde_json::Value>(bytes).unwrap();
            assert_eq!(parse(&bytes), parse(expected));
        } else {
            assert_eq!(bytes, expected);
        }
        assert_eq!(decoder.deserialize(expected)?, Some(row.clone()));
    }
    let csv = registry
        .discover_decoding_format_factory("csv")?
        .create_decoding_format(&context, &BTreeMap::new())?
        .create_runtime_decoder(&schema)?;
    assert_eq!(
        csv.deserialize(b"2000-02-29 00:00:00,1.2e1,/w==")?,
        Some(RowData::insert(vec![
            V::Timestamp(951_782_400_000),
            V::BigInt(1200),
            V::VarBinary(vec![255])
        ]))
    );
    for bad in [
        "1900-02-29 00:00:00,,",
        ",10000.00,",
        ",0.001,",
        ",,A===",
        ",,!!!!",
    ] {
        assert!(csv.deserialize(bad.as_bytes()).is_err(), "{bad}");
    }
    Ok(())
}

#[test]
fn csv_default_null_literal_preserves_empty_strings() -> Result<()> {
    let registry = builtins()?;
    let schema = Schema::new(vec![Column::new("value", L::VarChar)]);
    let context = context(schema.clone());
    let encoder = registry
        .discover_encoding_format_factory("csv")?
        .create_encoding_format(&context, &BTreeMap::new())?
        .create_runtime_encoder(&schema)?;
    let decoder = registry
        .discover_decoding_format_factory("csv")?
        .create_decoding_format(&context, &BTreeMap::new())?
        .create_runtime_decoder(&schema)?;
    for (value, bytes) in [(V::Null, "\r\n"), (V::VarChar(String::new()), "\"\"\r\n")] {
        let row = RowData::insert(vec![value]);
        assert_eq!(encoder.serialize(&row)?, bytes.as_bytes());
        assert_eq!(decoder.deserialize(bytes.as_bytes())?, Some(row));
    }
    Ok(())
}
