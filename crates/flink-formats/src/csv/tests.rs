use super::*;
use rh_common_error::ErrorCode;

#[test]
fn simple_roundtrip_keeps_empty_fields_spaces_and_unicode() -> Result<()> {
    let format = CsvFormat::new();
    let row = CsvRecord::from(vec!["", " abc ", "", "東京🌊", ""]);
    let bytes = format.serialize(&row)?;
    assert_eq!(bytes, ", abc ,,東京🌊,\r\n".as_bytes());
    assert_eq!(format.deserialize(&bytes)?, row);
    assert_eq!(format.deserialize(&bytes[..bytes.len() - 2])?, row);
    assert_eq!(format.deserialize(b"\r\n")?, CsvRecord::from(vec![""]));
    assert!(!format.is_end_of_stream(&row));
    Ok(())
}

#[test]
fn rfc4180_quotes_commas_double_quotes_cr_lf_and_crlf() -> Result<()> {
    let format = CsvFormat::default();
    let row = CsvRecord::from(vec!["a,b", "say \"hi\"", "a\r\nb", "c\nd", "e\rf", "\""]);
    let encoded = b"\"a,b\",\"say \"\"hi\"\"\",\"a\r\nb\",\"c\nd\",\"e\rf\",\"\"\"\"\r\n";
    assert_eq!(format.serialize(&row)?, encoded);
    assert_eq!(format.deserialize(encoded)?, row);
    Ok(())
}

#[test]
fn custom_delimiter_quotes_and_escapes_roundtrip() -> Result<()> {
    let format = CsvFormat::with_options(CsvOptions {
        delimiter: ';',
        quote: '\'',
        escape: Some('\\'),
        line_delimiter: "\n".into(),
        ..Default::default()
    })?;
    let row = CsvRecord::from(vec!["one;two", r"it's \ here", "a,b", "line\nbreak"]);
    let bytes = format.serialize(&row)?;
    assert_eq!(bytes, b"'one;two';'it\\'s \\\\ here';a,b;'line\nbreak'\n");
    assert_eq!(format.deserialize(&bytes)?, row);
    assert_eq!(format.deserialize(b"'x''y'")?, CsvRecord::from(vec!["x'y"]));
    assert!(format.deserialize(b"'dangling\\").is_err());
    Ok(())
}

#[test]
fn multibyte_dialect_and_custom_record_terminator() -> Result<()> {
    let format = CsvFormat::with_options(CsvOptions {
        delimiter: '§',
        quote: '«',
        line_delimiter: "||".into(),
        ..Default::default()
    })?;
    let rows = [
        CsvRecord::from(vec!["left§right", "a||b"]),
        CsvRecord::from(vec!["«hey", "end|"]),
        CsvRecord::from(vec!["line\nbreak", "tail"]),
    ];
    let bytes = format.serialize_records(&rows)?;
    assert_eq!(
        bytes,
        "«left§right«§«a||b«||«««hey«§«end|«||«line\nbreak«§tail||".as_bytes()
    );
    assert_eq!(format.deserialize_records(&bytes)?, rows);
    assert!(format.deserialize(b"a\nb").is_err());
    Ok(())
}

#[test]
fn custom_terminator_can_share_a_prefix_with_the_null_literal() -> Result<()> {
    let format = CsvFormat::with_options(CsvOptions {
        line_delimiter: "<END>".into(),
        null_literal: Some("<NULL>".into()),
        ..Default::default()
    })?;
    let row = CsvRecord::new(vec![Some("<NULL>".into()), Some("X<END>Y".into()), None]);
    let bytes = format.serialize(&row)?;
    assert_eq!(bytes, b"\"<NULL>\",\"X<END>Y\",<NULL><END>");
    assert_eq!(format.deserialize(&bytes)?, row);
    Ok(())
}

#[test]
fn null_literal_cannot_consume_quoted_strings_or_empty_fields() -> Result<()> {
    let format = CsvFormat::with_options(CsvOptions {
        null_literal: Some(r"\N".into()),
        escape: Some('\\'),
        ..Default::default()
    })?;
    let row = CsvRecord::new(vec![
        None,
        Some(r"\N".into()),
        Some("".into()),
        Some("NULL".into()),
        None,
    ]);
    let bytes = format.serialize(&row)?;
    assert_eq!(bytes, b"\\N,\"\\\\N\",,NULL,\\N\r\n");
    assert_eq!(format.deserialize(&bytes)?, row);
    assert!(CsvFormat::new().serialize(&row).is_err());
    Ok(())
}

#[test]
fn empty_null_literal_roundtrips_as_distinct_from_empty_text() -> Result<()> {
    let format = CsvFormat::with_options(CsvOptions {
        null_literal: Some(String::new()),
        ..Default::default()
    })?;
    let row = CsvRecord::new(vec![Some(String::new()), None, Some("a".into()), None]);
    assert_eq!(format.serialize(&row)?, b"\"\",,a,\r\n");
    assert_eq!(format.deserialize(b"\"\",,a,")?, row);
    Ok(())
}

#[test]
fn header_written_and_verified_once_per_document() -> Result<()> {
    let format = CsvFormat::with_options(CsvOptions {
        header: Some(vec!["id".into(), "last, first".into()]),
        ..Default::default()
    })?;
    let rows = [
        CsvRecord::from(vec!["1", "a\nb"]),
        CsvRecord::from(vec!["2", "c"]),
    ];
    let document = b"id,\"last, first\"\r\n1,\"a\nb\"\r\n2,c\r\n";
    assert_eq!(format.serialize_records(&rows)?, document);
    assert_eq!(format.deserialize_records(document)?, rows);
    assert!(format.deserialize(document).is_err());
    assert_eq!(format.deserialize(&format.serialize(&rows[0])?)?, rows[0]);
    let header = format.serialize_records(&[])?;
    assert!(format.deserialize_records(&header)?.is_empty());
    assert!(format.deserialize(&header).is_err());
    Ok(())
}

#[test]
fn header_and_row_width_errors() -> Result<()> {
    let format = CsvFormat::with_options(CsvOptions {
        header: Some(vec!["id".into(), "name".into()]),
        ..Default::default()
    })?;
    for bytes in [
        "",
        "1,amy",
        "name,id\namy,1",
        "id,name\n1",
        "id,name\n1,amy,x",
    ] {
        assert_eq!(
            format
                .deserialize_records(bytes.as_bytes())
                .unwrap_err()
                .code,
            ErrorCode::Serialization
        );
    }
    assert!(format.serialize(&CsvRecord::from(vec!["missing"])).is_err());
    let plain = CsvFormat::default();
    assert!(plain.deserialize_records(b"a,b\nc").is_err());
    assert!(plain
        .serialize_records(&[CsvRecord::from(vec!["a"]), CsvRecord::from(vec!["a", "b"])])
        .is_err());
    Ok(())
}

#[test]
fn single_row_schema_rejects_empty_and_multiple_records() -> Result<()> {
    let format = CsvFormat::default();
    assert!(format.deserialize(b"").is_err());
    assert!(format.deserialize(b"x,y\nu,v").is_err());
    assert!(format.serialize(&CsvRecord::new(vec![])).is_err());
    let rows = format.deserialize_records(b"x,y\nu,v\r\nq,\"a\nb\"")?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2], CsvRecord::from(vec!["q", "a\nb"]));
    Ok(())
}

#[test]
fn malformed_quotes_newlines_and_utf8_are_errors() {
    let format = CsvFormat::default();
    for message in [
        b"\"unclosed".as_slice(),
        b"x\"y,z",
        b"\"a\"junk,b",
        b"\"a\" ,b",
        b"\"abc\"\"",
        b"a\rb",
        &[0xff],
    ] {
        let error = format.deserialize(message).unwrap_err();
        assert_eq!(error.code, ErrorCode::Serialization);
        assert!(error.message.contains("CSV"));
    }
}

#[test]
fn invalid_or_ambiguous_dialects_fail_at_construction() {
    for options in [
        CsvOptions {
            delimiter: '"',
            ..Default::default()
        },
        CsvOptions {
            quote: '\r',
            ..Default::default()
        },
        CsvOptions {
            escape: Some(','),
            ..Default::default()
        },
        CsvOptions {
            escape: Some('"'),
            ..Default::default()
        },
        CsvOptions {
            line_delimiter: "".into(),
            ..Default::default()
        },
        CsvOptions {
            line_delimiter: ",,".into(),
            ..Default::default()
        },
        CsvOptions {
            null_literal: Some("n,a".into()),
            ..Default::default()
        },
        CsvOptions {
            header: Some(vec![]),
            ..Default::default()
        },
    ] {
        assert_eq!(
            CsvFormat::with_options(options).unwrap_err().code,
            ErrorCode::Config
        );
    }
}

#[test]
fn short_field_combinations_roundtrip_in_multiple_dialects() -> Result<()> {
    let alphabet = ["", "a", ",", "\"", "\r", "\n", "\\", "🌊", "NULL", "|"];
    for escape in [None, Some('\\')] {
        let format = CsvFormat::with_options(CsvOptions {
            escape,
            null_literal: Some("NULL".into()),
            ..Default::default()
        })?;
        for a in alphabet {
            for b in alphabet {
                for c in alphabet {
                    let row =
                        CsvRecord::new(vec![Some(format!("{a}{b}{c}")), None, Some(c.into())]);
                    assert_eq!(format.deserialize(&format.serialize(&row)?)?, row);
                }
            }
        }
    }
    Ok(())
}
