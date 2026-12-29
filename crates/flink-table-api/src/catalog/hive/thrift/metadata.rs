//! Field numbers follow Hive's Database, Table, FieldSchema, StorageDescriptor
//! and Partition structs. Optional fields >= 100 carry Flink-only information
//! (column order/nullability, timestamp precision, constraints and comments).
use super::super::{
    metastore::{partition_keys, Partition},
    HiveDatabase, HivePartition,
};
use super::binary::{protocol, Fields, Value};
use crate::{CatalogTable, Column, LogicalType, Result, Schema};

pub(super) fn database(name: &str, db: &HiveDatabase) -> Value {
    Value::Struct(
        Fields::default()
            .with(1, name)
            .optional(2, &db.comment)
            .optional(3, &db.location_uri)
            .with(4, Value::Map(db.properties.clone())),
    )
}

pub(super) fn read_database(fields: &Fields) -> Result<HiveDatabase> {
    Ok(HiveDatabase {
        comment: fields.optional_text(2)?,
        location_uri: fields.optional_text(3)?,
        properties: fields.properties(4)?,
    })
}

fn field_schema(index: usize, column: &Column) -> Fields {
    use LogicalType as T;
    let mut fields = Fields::default()
        .with(1, column.name.as_str())
        .with(100, Value::Bool(column.nullable))
        .with(101, Value::I32(index as i32));
    let ty = match &column.data_type {
        T::Boolean => "boolean",
        T::TinyInt => "tinyint",
        T::SmallInt => "smallint",
        T::Int => "int",
        T::BigInt => "bigint",
        T::Float => "float",
        T::Double => "double",
        T::VarChar => "string",
        T::VarBinary => "binary",
        T::Timestamp { precision } => {
            fields = fields.with(102, Value::I32(i32::from(*precision)));
            "timestamp"
        }
        T::Decimal { precision, scale } => {
            return fields.with(2, Value::Text(format!("decimal({precision},{scale})")))
        }
    };
    fields.with(2, ty)
}

fn read_column(fields: &Fields) -> Result<Column> {
    use LogicalType as T;
    let data_type = match fields.text(2)? {
        "boolean" => T::Boolean,
        "tinyint" => T::TinyInt,
        "smallint" => T::SmallInt,
        "int" => T::Int,
        "bigint" => T::BigInt,
        "float" => T::Float,
        "double" => T::Double,
        "string" => T::VarChar,
        "binary" => T::VarBinary,
        "timestamp" => T::Timestamp {
            precision: match fields.get(102) {
                Some(Value::I32(p)) => {
                    u8::try_from(*p).map_err(|_| protocol("invalid timestamp precision"))?
                }
                None => 9,
                _ => return Err(protocol("invalid timestamp precision")),
            },
        },
        ty => {
            let (p, s) = ty
                .strip_prefix("decimal(")
                .and_then(|x| x.strip_suffix(')'))
                .and_then(|x| x.split_once(','))
                .ok_or_else(|| protocol(format!("unsupported Hive type '{ty}'")))?;
            T::Decimal {
                precision: p
                    .parse()
                    .map_err(|_| protocol("invalid decimal precision"))?,
                scale: s.parse().map_err(|_| protocol("invalid decimal scale"))?,
            }
        }
    };
    Ok(Column {
        name: fields.text(1)?.into(),
        data_type,
        nullable: fields.flag(100, true)?,
    })
}

pub(super) fn table(db: &str, name: &str, definition: &CatalogTable) -> Result<Value> {
    let schema = &definition.schema;
    let keys = partition_keys(definition)?;
    let columns = schema
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| !keys.contains(&c.name.as_str()))
        .map(|(i, c)| field_schema(i, c))
        .collect();
    let partitions = keys
        .iter()
        .map(|k| {
            let i = schema.index_of(k).expect("validated partition key");
            field_schema(i, &schema.columns[i])
        })
        .collect();
    let sd = Fields::default().with(1, Value::Structs(columns));
    Ok(Value::Struct(
        Fields::default()
            .with(1, name)
            .with(2, db)
            .with(7, Value::Struct(sd))
            .with(8, Value::Structs(partitions))
            .with(9, Value::Map(definition.options.clone()))
            .with(12, "EXTERNAL_TABLE")
            .with(100, Value::Strings(schema.primary_key.clone()))
            .optional(101, &schema.watermark_column)
            .optional(102, &definition.comment),
    ))
}

pub(super) fn read_table(fields: &Fields) -> Result<CatalogTable> {
    let keys = fields.objects(8)?;
    let mut columns = Vec::new();
    for field in fields.object(7)?.objects(1)?.iter().chain(keys) {
        let index = match field.get(101) {
            Some(Value::I32(index)) if *index >= 0 => *index as usize,
            None => columns.len(),
            _ => return Err(protocol("invalid column index")),
        };
        columns.push((index, read_column(field)?));
    }
    columns.sort_by_key(|(i, _)| *i);
    let mut schema = Schema::new(columns.into_iter().map(|(_, c)| c).collect());
    if fields.get(100).is_some() {
        schema.primary_key = fields.strings(100)?.to_vec();
    }
    schema.watermark_column = fields.optional_text(101)?;
    let mut options = fields.properties(9)?;
    if !keys.is_empty() && !options.contains_key("partition-keys") {
        let names = keys
            .iter()
            .map(|key| key.text(1))
            .collect::<Result<Vec<_>>>()?;
        options.insert("partition-keys".into(), names.join(","));
    }
    Ok(CatalogTable {
        schema,
        options,
        comment: fields.optional_text(102)?,
    })
}

pub(super) fn partition(db: &str, table: &str, values: &[String], part: &HivePartition) -> Fields {
    let sd = Fields::default().optional(2, &part.location);
    Fields::default()
        .with(1, Value::Strings(values.to_vec()))
        .with(2, db)
        .with(3, table)
        .with(6, Value::Struct(sd))
        .with(7, Value::Map(part.properties.clone()))
        .optional(100, &part.comment)
}

pub(super) fn read_partition(fields: &Fields) -> Result<Partition> {
    Ok(Partition {
        values: fields.strings(1)?.to_vec(),
        metadata: HivePartition {
            properties: fields.properties(7)?,
            location: fields.object(6)?.optional_text(2)?,
            comment: fields.optional_text(100)?,
        },
    })
}
