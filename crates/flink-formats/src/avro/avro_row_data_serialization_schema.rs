use crate::*;
pub type AvroType = L;
pub type AvroField = Column;
#[derive(Clone, Debug)]
pub struct AvroSchema {
    schema: Schema,
}
impl AvroSchema {
    pub fn from_schema(s: &Schema) -> Self {
        Self { schema: s.clone() }
    }
    pub fn to_schema(&self) -> Schema {
        self.schema.clone()
    }
}
#[derive(Clone, Debug, Default)]
pub struct AvroFormatOptions {
    pub ignore_parse_errors: bool,
}

pub struct AvroRowDataDeserializationSchema {
    schema: Schema,
    p: Vec<usize>,
    options: AvroFormatOptions,
}
impl AvroRowDataDeserializationSchema {
    pub fn new(schema: Schema) -> Self {
        Self {
            p: (0..schema.columns.len()).collect(),
            schema,
            options: Default::default(),
        }
    }
    pub fn with_projection(mut self, p: Vec<usize>) -> Result<Self> {
        check(&self.schema, &p)?;
        self.p = p;
        Ok(self)
    }
    pub fn with_projected_columns(self, n: &[impl AsRef<str>]) -> Result<Self> {
        let p = names(&self.schema, n)?;
        self.with_projection(p)
    }
    pub fn with_options(schema: Schema, options: AvroFormatOptions) -> Self {
        Self {
            options,
            ..Self::new(schema)
        }
    }
}

pub struct AvroRowDataSerializationSchema {
    schema: Schema,
}
impl AvroRowDataSerializationSchema {
    pub fn new(schema: Schema) -> Self {
        Self { schema }
    }
}
impl SerializationSchema<RowData> for AvroRowDataSerializationSchema {
    fn serialize(&self, r: &RowData) -> Result<Vec<u8>> {
        if r.fields.len() != self.schema.columns.len() {
            return Err(bad());
        }
        let mut b = vec![];
        for (c, v) in self.schema.columns.iter().zip(&r.fields) {
            let null = matches!(v, V::Null);
            if null && !c.nullable {
                return Err(bad());
            }
            if c.nullable {
                long(i64::from(!null), &mut b)
            }
            if !null {
                encode(&c.data_type, v, Mode::Avro, &mut b)?
            }
        }
        long(kind(&r.kind) as i64, &mut b);
        Ok(b)
    }
}
impl DeserializationSchema<RowData> for AvroRowDataDeserializationSchema {
    fn deserialize_or_skip(&self, b: &[u8]) -> Result<Option<RowData>> {
        match self.deserialize(b) {
            Err(_) if self.options.ignore_parse_errors => Ok(None),
            x => x.map(Some),
        }
    }
    fn deserialize(&self, mut b: &[u8]) -> Result<RowData> {
        let r = self.one(&mut b)?;
        if !b.is_empty() {
            return Err(bad());
        }
        Ok(r)
    }
}
impl AvroRowDataDeserializationSchema {
    fn one(&self, b: &mut &[u8]) -> Result<RowData> {
        let mut fields = vec![V::Null; self.p.len()];
        for (i, c) in self.schema.columns.iter().enumerate() {
            if c.nullable {
                match read_long(b)? {
                    0 => continue,
                    1 => {}
                    _ => return Err(bad()),
                }
            }
            let j = self.p.iter().position(|x| *x == i);
            let v = decode(&c.data_type, Mode::Avro, b, j.is_some())?;
            if let Some(j) = j {
                fields[j] = v
            }
        }
        let kind = row_kind(read_long(b)? as u64)?;
        Ok(RowData { kind, fields })
    }
}
impl AvroSchema {
    pub fn validate(&self) -> Result<()> {
        for (i, c) in self.schema.columns.iter().enumerate() {
            if c.name.is_empty() || self.schema.columns[..i].iter().any(|x| x.name == c.name) {
                return Err(bad());
            }
        }
        Ok(())
    }
    pub fn to_json(&self) -> Result<String> {
        self.validate()?;
        use serde_json::json;
        let mut fields = vec![];
        for c in &self.schema.columns {
            let t = match c.data_type {
                L::Boolean => "boolean",
                L::TinyInt | L::SmallInt | L::Int => "int",
                L::Float => "float",
                L::Double => "double",
                L::VarChar => "string",
                L::VarBinary => "bytes",
                _ => "long",
            };
            let ty = if c.nullable {
                json!(["null", t])
            } else {
                json!(t)
            };
            fields.push(json!({"name":c.name,"type":ty}))
        }
        fields.push(json!({"name":"_row_kind","type":"int"}));
        Ok(json!({"type":"record","name":"Row","fields":fields,"flink":self.schema}).to_string())
    }
    pub fn from_json(j: &str) -> Result<Self> {
        let v: serde_json::Value = serde_json::from_str(j).map_err(|_| bad())?;
        let a = Self {
            schema: serde_json::from_value(v["flink"].clone()).map_err(|_| bad())?,
        };
        a.validate()?;
        Ok(a)
    }
}
pub struct AvroBulkWriter {
    b: Vec<u8>,
    codec: AvroRowDataSerializationSchema,
}
const SYNC: &[u8; 16] = b"FlinkRustAvro001";
impl AvroBulkWriter {
    pub fn new(schema: Schema) -> Result<Self> {
        let mut b = b"Obj\x01".to_vec();
        long(1, &mut b);
        let j = AvroSchema::from_schema(&schema).to_json()?;
        for a in ["avro.schema", &j] {
            long(a.len() as i64, &mut b);
            b.extend(a.as_bytes())
        }
        long(0, &mut b);
        b.extend(SYNC);
        Ok(Self {
            b,
            codec: AvroRowDataSerializationSchema::new(schema),
        })
    }
    pub fn write(&mut self, r: &RowData) -> Result<()> {
        let x = self.codec.serialize(r)?;
        long(1, &mut self.b);
        long(x.len() as i64, &mut self.b);
        self.b.extend(x);
        self.b.extend(SYNC);
        Ok(())
    }
    pub fn finish(self) -> Vec<u8> {
        self.b
    }
}
pub struct AvroContainerReader;
impl AvroContainerReader {
    pub fn read(mut b: &[u8]) -> Result<Vec<RowData>> {
        if take(&mut b, 4)? != b"Obj\x01"
            || read_long(&mut b)? != 1
            || read_long(&mut b)? != 11
            || take(&mut b, 11)? != b"avro.schema"
        {
            return Err(bad());
        }
        let n = read_long(&mut b)?;
        let schema = AvroSchema::from_json(
            std::str::from_utf8(take(&mut b, n as usize)?).map_err(|_| bad())?,
        )?;
        if read_long(&mut b)? != 0 {
            return Err(bad());
        }
        let sync = take(&mut b, 16)?;
        let codec = AvroRowDataDeserializationSchema::new(schema.schema);
        let mut rows = vec![];
        while !b.is_empty() {
            let count = read_long(&mut b)?;
            let len = read_long(&mut b)?;
            let mut data = take(&mut b, len as usize)?;
            for _ in 0..count {
                rows.push(codec.one(&mut data)?)
            }
            if !data.is_empty() || take(&mut b, 16)? != sync {
                return Err(bad());
            }
        }
        Ok(rows)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roundtrip() -> Result<()> {
        let (s, r) = sample();
        assert_eq!(AvroSchema::from_schema(&s).to_schema(), s);
        let reader = || AvroRowDataDeserializationSchema::new(s.clone());
        assert!(reader().with_projection(vec![99]).is_err());
        let p = reader().with_projected_columns(&["f1"])?;
        let b = AvroRowDataSerializationSchema::new(s.clone()).serialize(&r)?;
        assert_eq!(reader().deserialize(&b)?, r);
        assert_eq!(p.deserialize(&b)?.fields[0], r.fields[1]);
        assert!(reader().deserialize(&b[..b.len() - 1]).is_err());
        let mut w = AvroBulkWriter::new(s.clone())?;
        w.write(&r)?;
        let mut x = w.finish();
        assert_eq!(AvroContainerReader::read(&x)?, vec![r]);
        x[0] = 0;
        assert!(AvroContainerReader::read(&x).is_err());
        Ok(())
    }
}
