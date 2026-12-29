use flink_table_api::*;
use flink_table_common::{Column, FieldValue, LogicalType, RowData, Schema};
use rh_common_error::Result;

fn main() -> Result<()> {
    let env = TableEnvironment::new();
    let schema = Schema::new(vec![
        Column::new("fruit", LogicalType::VarChar),
        Column::new("units", LogicalType::Int),
    ]);
    let sales = [("apple", 2), ("pear", 1), ("apple", 3)]
        .into_iter()
        .map(|(fruit, units)| {
            RowData::insert(vec![
                FieldValue::VarChar(fruit.into()),
                FieldValue::Int(units),
            ])
        })
        .collect();

    // SELECT fruit, units * 2 AS revenue FROM sales WHERE units > 1
    let result = env
        .from_values(schema, sales)?
        .filter(col("units").gt(lit(1)))?
        .select([col("fruit"), col("units").mul(lit(2)).alias("revenue")])?
        .execute();
    result.print();
    Ok(())
}
