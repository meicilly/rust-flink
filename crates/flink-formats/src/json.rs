//! Typed JSON messages with optional row schema validation.

use crate::{config, invalid, DeserializationSchema, SerializationSchema};
use rh_common_error::Result;
use serde::{
    de::{DeserializeOwned, Error, Visitor},
    Deserializer, Serialize,
};
use serde_json::Value;
use std::marker::PhantomData;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct JsonOptions {
    /// Skip malformed rows, including rows that cannot be decoded into T.
    pub ignore_parse_errors: bool,
    /// Require all declared top-level fields, including nullable ones.
    pub fail_on_missing_field: bool,
    /// Explicit JSON field names for dynamic maps, aliases or flattened rows.
    /// Otherwise strict mode checks the top-level names declared by a Serde struct.
    pub fields: Vec<String>,
    pub pretty: bool,
}

impl JsonOptions {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.fail_on_missing_field && self.ignore_parse_errors {
            return Err(config(
                "JSON cannot both fail on missing fields and ignore parse errors",
            ));
        }
        Ok(())
    }
}

/// Compact, strict Serde decoding by default. A row schema distinguishes an
/// absent field from an explicit null even when T is a dynamic JSON value.
#[derive(Debug, Clone)]
pub struct JsonFormat<T> {
    options: JsonOptions,
    marker: PhantomData<fn() -> T>,
}

impl<T> Default for JsonFormat<T> {
    fn default() -> Self {
        Self {
            options: JsonOptions::default(),
            marker: PhantomData,
        }
    }
}

impl<T> JsonFormat<T> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_options(options: JsonOptions) -> Result<Self> {
        options.validate()?;
        Ok(Self {
            options,
            marker: PhantomData,
        })
    }
}

impl<T: DeserializeOwned> JsonFormat<T> {
    fn decode(&self, message: &[u8]) -> Result<T> {
        if self.options.fields.is_empty() && !self.options.fail_on_missing_field {
            return serde_json::from_slice(message).map_err(|e| invalid("JSON", e));
        }
        let mut value: Value = serde_json::from_slice(message).map_err(|e| invalid("JSON", e))?;
        if self.options.fields.is_empty() {
            return T::deserialize(StrictRow(value)).map_err(|e| invalid("JSON", e));
        }
        let row = value
            .as_object_mut()
            .ok_or_else(|| invalid("JSON", "expected a row object"))?;
        for field in &self.options.fields {
            if !row.contains_key(field) {
                if self.options.fail_on_missing_field {
                    return Err(invalid("JSON", format!("missing field '{field}'")));
                }
                row.insert(field.clone(), Value::Null);
            }
        }
        serde_json::from_value(value).map_err(|e| invalid("JSON", e))
    }
}

// Serde gives a struct visitor its field names before applying defaults or
// treating missing Option fields as None. Check presence at that boundary.
struct StrictRow(Value);

impl<'de> Deserializer<'de> for StrictRow {
    type Error = serde_json::Error;

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> serde_json::Result<V::Value> {
        for field in fields {
            if self.0.get(*field).is_none() {
                return Err(Self::Error::missing_field(field));
            }
        }
        self.0.deserialize_struct(name, fields, visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> serde_json::Result<V::Value> {
        if self.0.is_null() {
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> serde_json::Result<V::Value> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> serde_json::Result<V::Value> {
        self.0.deserialize_enum(name, variants, visitor)
    }

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> serde_json::Result<V::Value> {
        self.0.deserialize_any(visitor)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map identifier ignored_any
    }
}

impl<T: DeserializeOwned> DeserializationSchema<T> for JsonFormat<T> {
    /// An ignored record becomes JSON null for nullable targets (Option or Value).
    /// Use deserialize_or_skip for non-nullable T or to distinguish a valid null.
    fn deserialize(&self, message: &[u8]) -> Result<T> {
        match self.deserialize_or_skip(message)? {
            Some(value) => Ok(value),
            None => serde_json::from_value(Value::Null).map_err(|_| {
                invalid(
                    "JSON",
                    "ignored row has no null representation in this type, use deserialize_or_skip",
                )
            }),
        }
    }

    fn deserialize_or_skip(&self, message: &[u8]) -> Result<Option<T>> {
        match self.decode(message) {
            Ok(value) => Ok(Some(value)),
            Err(_) if self.options.ignore_parse_errors => Ok(None),
            Err(e) => Err(e),
        }
    }
}

impl<T: Serialize> SerializationSchema<T> for JsonFormat<T> {
    fn serialize(&self, element: &T) -> Result<Vec<u8>> {
        if self.options.pretty {
            serde_json::to_vec_pretty(element)
        } else {
            serde_json::to_vec(element)
        }
        .map_err(|e| invalid("JSON", e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rh_common_error::ErrorCode;
    use serde::Deserialize;
    use serde_json::json;
    use std::collections::BTreeMap;

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Event {
        id: u64,
        name: String,
        note: Option<String>,
    }

    #[test]
    fn typed_compact_roundtrip_through_schema_objects() -> Result<()> {
        let format = JsonFormat::<Event>::new();
        let encoder: &dyn SerializationSchema<Event> = &format;
        let decoder: &dyn DeserializationSchema<Event> = &format;
        let event = Event {
            id: 42,
            name: "Zürich\n水".into(),
            note: None,
        };
        let bytes = encoder.serialize(&event)?;
        assert_eq!(
            bytes,
            "{\"id\":42,\"name\":\"Zürich\\n水\",\"note\":null}".as_bytes()
        );
        assert_eq!(decoder.deserialize(&bytes)?, event);
        assert!(!decoder.is_end_of_stream(&event));
        assert_eq!(decoder.produced_type(), std::any::type_name::<Event>());
        Ok(())
    }

    #[test]
    fn pretty_roundtrip_handles_nested_values() -> Result<()> {
        let format = JsonFormat::<Value>::with_options(JsonOptions {
            pretty: true,
            ..Default::default()
        })?;
        let value = json!({"rows": [true, null, {"words": "two words"}]});
        let bytes = format.serialize(&value)?;
        assert_eq!(bytes, serde_json::to_vec_pretty(&value).unwrap());
        assert!(bytes.contains(&b'\n'));
        assert_eq!(format.deserialize(&bytes)?, value);
        Ok(())
    }

    #[test]
    fn strict_decoding_reports_syntax_utf8_type_and_trailing_data() {
        let format = JsonFormat::<Event>::new();
        for bytes in [
            b"{".as_slice(),
            &[0xff],
            b"[]",
            b"{}",
            br#"{"id":"x","name":"y"}"#,
            br#"{"id":1,"name":"y"} true"#,
        ] {
            let error = format.deserialize(bytes).unwrap_err();
            assert_eq!(error.code, ErrorCode::Serialization);
            assert!(error.message.contains("JSON"));
            assert!(format.deserialize_or_skip(bytes).is_err());
        }
    }

    #[test]
    fn ignored_errors_are_distinct_from_a_valid_null() -> Result<()> {
        let options = JsonOptions {
            ignore_parse_errors: true,
            ..Default::default()
        };
        let format = JsonFormat::<Value>::with_options(options.clone())?;
        assert_eq!(format.deserialize(b"malformed")?, Value::Null);
        assert_eq!(format.deserialize_or_skip(b"{")?, None);
        assert_eq!(format.deserialize_or_skip(b"null")?, Some(Value::Null));
        let nullable = JsonFormat::<Option<Event>>::with_options(options.clone())?;
        assert_eq!(nullable.deserialize(&[0xff])?, None);
        let typed = JsonFormat::<Event>::with_options(options)?;
        assert_eq!(typed.deserialize_or_skip(b"{}")?, None);
        assert_eq!(typed.deserialize_or_skip(b"bad syntax")?, None);
        assert!(typed
            .deserialize(b"bad syntax")
            .unwrap_err()
            .message
            .contains("deserialize_or_skip"));
        let event = typed
            .deserialize_or_skip(br#"{"id":1,"name":"ok"}"#)?
            .unwrap();
        assert_eq!(event.name, "ok");
        Ok(())
    }

    #[test]
    fn row_schema_distinguishes_absent_from_explicit_null() -> Result<()> {
        let options = JsonOptions {
            fields: vec!["id".into(), "note".into()],
            fail_on_missing_field: true,
            ..Default::default()
        };
        let typed = JsonFormat::<Event>::with_options(options.clone())?;
        let missing = br#"{"id":7,"name":"a"}"#;
        let error = typed.deserialize(missing).unwrap_err();
        assert_eq!(error.code, ErrorCode::Serialization);
        assert!(error.message.contains("note"));
        assert_eq!(
            typed
                .deserialize(br#"{"id":7,"name":"a","note":null}"#)?
                .note,
            None
        );
        let lenient = JsonFormat::<Value>::with_options(JsonOptions {
            fail_on_missing_field: false,
            ..options
        })?;
        assert_eq!(
            lenient.deserialize(missing)?,
            json!({"id": 7, "name":"a", "note": null})
        );
        assert!(lenient.deserialize(b"[]").is_err());
        Ok(())
    }

    #[test]
    fn strict_struct_fields_are_checked_before_serde_supplies_defaults() -> Result<()> {
        #[derive(Debug, PartialEq, Deserialize)]
        struct Row {
            #[serde(rename = "displayName")]
            name: Option<String>,
            #[serde(default)]
            count: u32,
        }
        let strict = JsonFormat::<Option<Row>>::with_options(JsonOptions {
            fail_on_missing_field: true,
            ..Default::default()
        })?;
        let missing = strict.deserialize(br#"{"count":1}"#).unwrap_err();
        assert!(missing.message.contains("displayName"));
        let missing = strict.deserialize(br#"{"displayName":null}"#).unwrap_err();
        assert!(missing.message.contains("count"));
        assert_eq!(
            strict.deserialize(br#"{"displayName":null,"count":2}"#)?,
            Some(Row {
                name: None,
                count: 2
            })
        );
        assert_eq!(strict.deserialize(b"null")?, None);
        assert_eq!(
            JsonFormat::<Row>::new().deserialize(b"{}")?,
            Row {
                name: None,
                count: 0
            }
        );
        Ok(())
    }

    #[test]
    fn contradictory_json_options_are_configuration_errors() {
        let error = JsonFormat::<Value>::with_options(JsonOptions {
            fail_on_missing_field: true,
            ignore_parse_errors: true,
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::Config);
    }

    #[test]
    fn encoding_errors_keep_the_shared_serialization_code() {
        let value = BTreeMap::from([((1, 2), 3)]);
        let error = JsonFormat::new().serialize(&value).unwrap_err();
        assert_eq!(error.code, ErrorCode::Serialization);
        assert!(error.message.contains("JSON"));
    }
}
