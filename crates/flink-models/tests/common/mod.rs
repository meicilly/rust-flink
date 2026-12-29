use flink_models::{Column, FieldValue, LogicalType, ModelSchema, RowData, Schema};

pub fn int(value: i32) -> RowData {
    RowData::insert(vec![FieldValue::Int(value)])
}

pub fn signature() -> ModelSchema {
    let column = Column::new("x", LogicalType::Int).not_null();
    let schema = Schema::new(vec![column]);
    ModelSchema::new(schema.clone(), schema).unwrap()
}
