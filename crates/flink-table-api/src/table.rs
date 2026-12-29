use crate::expression::{compare, integer, value_type, Aggregate, BoundAggregate, Scalar};
use crate::{
    invalid, Expression, FieldValue as Value, LogicalType as Type, Result, RowData, RowKind,
    Schema, TableEnvironment,
};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

pub(crate) fn validate_schema(schema: &Schema) -> Result<()> {
    let mut names = HashSet::new();
    for c in &schema.columns {
        if c.name.trim().is_empty() || !names.insert(&c.name) {
            return Err(invalid(format!(
                "empty or duplicate column name '{}'",
                c.name
            )));
        }
    }
    for name in schema.primary_key.iter().chain(&schema.watermark_column) {
        if !names.contains(name) {
            return Err(invalid(format!("unknown key or watermark column '{name}'")));
        }
    }
    Ok(())
}

pub(crate) fn validate_row(schema: &Schema, row: &RowData) -> Result<()> {
    if row.arity() != schema.columns.len() {
        return Err(invalid(format!(
            "expected {} fields, got {}",
            schema.columns.len(),
            row.arity()
        )));
    }
    for (v, c) in row.fields.iter().zip(&schema.columns) {
        let valid = match (value_type(v), &c.data_type) {
            (None, _) => c.nullable,
            (Some(Type::Timestamp { .. }), Type::Timestamp { .. }) => true,
            (Some(ty), expected) => ty == *expected,
        };
        if !valid {
            return Err(invalid(format!(
                "invalid value for column '{}': expected {:?}, got {v:?}",
                c.name, c.data_type
            )));
        }
    }
    Ok(())
}

#[derive(Clone)]
pub struct Table {
    pub(crate) env: TableEnvironment,
    pub(crate) data: TableResult,
}

impl fmt::Debug for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Table")
            .field("schema", self.schema())
            .field("row_count", &self.data.row_count())
            .finish()
    }
}

impl Table {
    pub fn from_values(schema: Schema, rows: Vec<RowData>) -> Result<Self> {
        TableEnvironment::new().from_values(schema, rows)
    }

    pub(crate) fn new(env: &TableEnvironment, schema: Schema, rows: Vec<RowData>) -> Self {
        Self {
            env: env.clone(),
            data: TableResult::new(schema, rows),
        }
    }

    pub fn schema(&self) -> &Schema {
        self.data.schema()
    }

    pub fn filter(&self, predicate: Expression) -> Result<Self> {
        let predicate = predicate.bind(self.schema())?;
        predicate.check_boolean()?;
        let mut rows = Vec::new();
        for row in self.data.rows() {
            if predicate.eval(row)? == Value::Boolean(true) {
                rows.push(row.clone());
            }
        }
        Ok(Self::new(&self.env, self.schema().clone(), rows))
    }

    pub fn select(&self, expressions: impl IntoIterator<Item = Expression>) -> Result<Self> {
        let expressions: Vec<_> = expressions.into_iter().collect();
        if expressions.iter().any(Expression::is_aggregate) {
            return self.group_by([]).aggregate(expressions);
        }
        let (mut schema, scalars) = bind_columns(self.schema(), &expressions)?;
        // Retain constraints only when the original columns survive the projection.
        let projected = |name: &String| {
            let source = self.schema().index_of(name)?;
            let output = scalars
                .iter()
                .position(|s| s.input_index() == Some(source))?;
            Some(schema.columns[output].name.clone())
        };
        schema.primary_key = self
            .schema()
            .primary_key
            .iter()
            .map(projected)
            .collect::<Option<Vec<_>>>()
            .unwrap_or_default();
        schema.watermark_column = self.schema().watermark_column.as_ref().and_then(projected);
        let rows = self
            .data
            .rows()
            .iter()
            .map(|row| Ok(RowData::with_kind(row.kind, evaluate(&scalars, row)?)))
            .collect::<Result<_>>()?;
        Ok(Self::new(&self.env, schema, rows))
    }

    pub fn group_by(&self, keys: impl IntoIterator<Item = Expression>) -> GroupedTable<'_> {
        GroupedTable {
            source: self,
            keys: keys.into_iter().collect(),
        }
    }

    pub fn limit(&self, n: usize) -> Self {
        let rows = self.data.rows().iter().take(n).cloned().collect();
        Self::new(&self.env, self.schema().clone(), rows)
    }

    pub fn execute(&self) -> TableResult {
        self.data.clone()
    }

    pub async fn execute_insert(&self, target_table: &str) -> Result<TableResult> {
        self.env.execute_insert(target_table, self).await
    }
}

fn bind_columns(schema: &Schema, expressions: &[Expression]) -> Result<(Schema, Vec<Scalar>)> {
    let (columns, scalars) = expressions
        .iter()
        .enumerate()
        .map(|(i, e)| e.bind_column(schema, i))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .unzip();
    let result = Schema::new(columns);
    validate_schema(&result)?;
    Ok((result, scalars))
}

fn evaluate(expressions: &[Scalar], row: &RowData) -> Result<Vec<Value>> {
    expressions.iter().map(|expr| expr.eval(row)).collect()
}

pub struct GroupedTable<'a> {
    source: &'a Table,
    keys: Vec<Expression>,
}

impl GroupedTable<'_> {
    /// Grouping columns precede aggregates. Groups follow first occurrence order.
    /// An empty global group yields one row, with COUNT = 0 and NULL for other aggregates.
    pub fn aggregate(&self, expressions: impl IntoIterator<Item = Expression>) -> Result<Table> {
        let (mut schema, keys) = bind_columns(self.source.schema(), &self.keys)?;
        let aggregates = expressions
            .into_iter()
            .enumerate()
            .map(|(i, e)| e.bind_aggregate(self.source.schema(), keys.len() + i))
            .collect::<Result<Vec<_>>>()?;
        for agg in &aggregates {
            let mut column = agg.column.clone();
            if !keys.is_empty() && !agg.input.nullable {
                column.nullable = false;
            }
            schema.columns.push(column);
        }
        validate_schema(&schema)?;

        let mut indices = HashMap::new();
        let mut groups = Vec::new();
        let new_group = |key| (key, vec![Accumulator::default(); aggregates.len()]);
        if keys.is_empty() {
            indices.insert(Vec::new(), 0);
            groups.push(new_group(Vec::new()));
        }
        for row in materialized_rows(self.source.data.rows())? {
            let key = evaluate(&keys, row)?;
            let index = *indices.entry(hash_key(&key)).or_insert_with(|| {
                groups.push(new_group(key));
                groups.len() - 1
            });
            for (state, agg) in groups[index].1.iter_mut().zip(&aggregates) {
                state.add(agg, row)?;
            }
        }
        let mut rows = Vec::with_capacity(groups.len());
        for (mut fields, states) in groups {
            for (state, agg) in states.into_iter().zip(&aggregates) {
                fields.push(state.finish(agg)?);
            }
            rows.push(RowData::insert(fields));
        }
        Ok(Table::new(&self.source.env, schema, rows))
    }
}

// Every position has a fixed logical type. Normalize signed zero and NaN so
// floating-point keys have an equivalence relation suitable for grouping.
#[derive(PartialEq, Eq, Hash)]
enum KeyPart {
    Null,
    Bool(bool),
    Integer(i64),
    Real(u64),
    Text(String),
    Bytes(Vec<u8>),
}

fn hash_key(values: &[Value]) -> Vec<KeyPart> {
    values
        .iter()
        .map(|v| match v {
            Value::Null => KeyPart::Null,
            Value::Boolean(b) => KeyPart::Bool(*b),
            Value::VarChar(s) => KeyPart::Text(s.clone()),
            Value::VarBinary(b) => KeyPart::Bytes(b.clone()),
            Value::Float(_) | Value::Double(_) => {
                let f = v.as_f64().unwrap();
                KeyPart::Real(if f == 0.0 {
                    0
                } else if f.is_nan() {
                    f64::NAN.to_bits()
                } else {
                    f.to_bits()
                })
            }
            _ => KeyPart::Integer(v.as_i64().unwrap()),
        })
        .collect()
}

// Resolve retractions as a multiset before aggregating a bounded changelog.
fn materialized_rows(rows: &[RowData]) -> Result<Box<dyn Iterator<Item = &RowData> + '_>> {
    let retract = |r: &RowData| matches!(r.kind, RowKind::Delete | RowKind::UpdateBefore);
    if !rows.iter().any(retract) {
        return Ok(Box::new(rows.iter()));
    }
    let mut positions: HashMap<_, Vec<usize>> = HashMap::new();
    let mut active = Vec::new();
    for row in rows {
        let indices = positions.entry(hash_key(&row.fields)).or_default();
        if retract(row) {
            let removed = indices
                .pop()
                .ok_or_else(|| invalid("retraction without matching input row"))?;
            active[removed] = None;
        } else {
            indices.push(active.len());
            active.push(Some(row));
        }
    }
    Ok(Box::new(active.into_iter().flatten()))
}

#[derive(Default, Clone)]
struct Accumulator {
    count: i64,
    integer_sum: i128,
    real_sum: f64,
    extreme: Option<Value>,
}

impl Accumulator {
    fn add(&mut self, agg: &BoundAggregate, row: &RowData) -> Result<()> {
        let next = agg.input.eval(row)?;
        if next.is_null() {
            return Ok(());
        }
        self.count += 1;
        match agg.op {
            Aggregate::Count => {}
            Aggregate::Sum | Aggregate::Avg => {
                if let Some(v) = next.as_i64() {
                    self.integer_sum += i128::from(v);
                } else {
                    self.real_sum += next.as_f64().unwrap();
                }
            }
            Aggregate::Min | Aggregate::Max => {
                if let Some(old) = &self.extreme {
                    let order = compare(&next, old)?;
                    if (agg.op == Aggregate::Min && !order.is_lt())
                        || (agg.op == Aggregate::Max && !order.is_gt())
                    {
                        return Ok(());
                    }
                }
                self.extreme = Some(next);
            }
        }
        Ok(())
    }

    fn finish(self, agg: &BoundAggregate) -> Result<Value> {
        match agg.op {
            Aggregate::Count => Ok(Value::BigInt(self.count)),
            Aggregate::Min | Aggregate::Max => Ok(self.extreme.unwrap_or(Value::Null)),
            _ if self.count == 0 => Ok(Value::Null),
            Aggregate::Sum | Aggregate::Avg => {
                // Flink 2.0 keeps the argument type for non-decimal SUM and AVG.
                let divisor = if agg.op == Aggregate::Avg {
                    self.count
                } else {
                    1
                };
                match &agg.column.data_type {
                    Type::Float => Ok(Value::Float((self.real_sum / divisor as f64) as f32)),
                    Type::Double => Ok(Value::Double(self.real_sum / divisor as f64)),
                    ty => integer(self.integer_sum / i128::from(divisor), ty),
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionStatus {
    Finished,
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    schema: Schema,
    rows: Vec<RowData>,
}

/// A completed local result. Reading or cloning it shares the immutable rows.
#[derive(Debug, Clone, PartialEq)]
pub struct TableResult(Arc<Snapshot>);

impl TableResult {
    pub(crate) fn new(schema: Schema, rows: Vec<RowData>) -> Self {
        Self(Arc::new(Snapshot { schema, rows }))
    }
    pub fn schema(&self) -> &Schema {
        &self.0.schema
    }
    pub fn status(&self) -> ExecutionStatus {
        ExecutionStatus::Finished
    }
    pub fn rows(&self) -> &[RowData] {
        &self.0.rows
    }
    pub fn row_count(&self) -> usize {
        self.rows().len()
    }
    pub fn collect(self) -> Vec<RowData> {
        Arc::try_unwrap(self.0).map_or_else(|shared| shared.rows.clone(), |owned| owned.rows)
    }
    pub fn print(&self) {
        print!("{self}");
    }
}

impl fmt::Display for TableResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "| op |")?;
        for column in &self.schema().columns {
            write!(f, " {} |", column.name)?;
        }
        writeln!(f)?;
        for row in self.rows() {
            write!(f, "| {} |", row.kind.short_string())?;
            for field in &row.fields {
                match field {
                    Value::Null => write!(f, " NULL |")?,
                    Value::Boolean(v) => write!(f, " {v} |")?,
                    Value::VarChar(v) => write!(f, " {v} |")?,
                    Value::VarBinary(v) => write!(f, " {v:02x?} |")?,
                    Value::Float(v) => write!(f, " {v} |")?,
                    Value::Double(v) => write!(f, " {v} |")?,
                    _ => write!(f, " {} |", field.as_i64().unwrap())?,
                }
            }
            writeln!(f)?;
        }
        Ok(())
    }
}
