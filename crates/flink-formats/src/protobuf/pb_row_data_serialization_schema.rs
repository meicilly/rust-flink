use crate::*;
pub type PbFieldType = L;
#[derive(Debug, Clone)]
pub struct PbFieldDescriptor {
    pub number: u32,
    pub column: Column,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PbWireType {
    Varint = 0,
    I64 = 1,
    Len = 2,
    I32 = 5,
}
fn wire(t: &L) -> u64 {
    match t {
        L::Double => 1,
        L::VarChar | L::VarBinary => 2,
        L::Float => 5,
        _ => 0,
    }
}

#[derive(Clone, Debug)]
pub struct PbMessageDescriptor {
    schema: Schema,
}
impl PbMessageDescriptor {
    pub fn from_schema(s: &Schema) -> Self {
        Self { schema: s.clone() }
    }
    pub fn to_schema(&self) -> Schema {
        self.schema.clone()
    }
    pub fn fields(&self) -> Vec<PbFieldDescriptor> {
        self.schema
            .columns
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, column)| PbFieldDescriptor {
                number: i as u32 + 1,
                column,
            })
            .collect()
    }
}
#[derive(Clone, Debug, Default)]
pub struct PbFormatOptions {
    pub ignore_parse_errors: bool,
}

pub struct PbRowDataDeserializationSchema {
    schema: Schema,
    p: Vec<usize>,
    options: PbFormatOptions,
}
impl PbRowDataDeserializationSchema {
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
    pub fn with_options(schema: Schema, options: PbFormatOptions) -> Self {
        Self {
            options,
            ..Self::new(schema)
        }
    }
}

pub struct PbRowDataSerializationSchema {
    schema: Schema,
}
impl PbRowDataSerializationSchema {
    pub fn new(schema: Schema) -> Self {
        Self { schema }
    }
}
impl SerializationSchema<RowData> for PbRowDataSerializationSchema {
    fn serialize(&self, r: &RowData) -> Result<Vec<u8>> {
        if r.fields.len() != self.schema.columns.len() {
            return Err(bad());
        }
        let mut b = vec![];
        for (i, (c, v)) in self.schema.columns.iter().zip(&r.fields).enumerate() {
            let null = matches!(v, V::Null);
            if null && !c.nullable {
                return Err(bad());
            }

            if !null {
                put(((i as u64 + 1) << 3) | wire(&c.data_type), &mut b);
                encode(&c.data_type, v, Mode::Pb, &mut b)?
            }
        }
        if kind(&r.kind) != 0 {
            put(536870911 << 3, &mut b);
            put(kind(&r.kind) as u64, &mut b)
        }
        Ok(b)
    }
}
impl DeserializationSchema<RowData> for PbRowDataDeserializationSchema {
    fn deserialize_or_skip(&self, b: &[u8]) -> Result<Option<RowData>> {
        match self.deserialize(b) {
            Err(_) if self.options.ignore_parse_errors => Ok(None),
            x => x.map(Some),
        }
    }
    fn deserialize(&self, mut b: &[u8]) -> Result<RowData> {
        let mut fields = vec![V::Null; self.p.len()];
        let mut kind = RowKind::Insert;
        while !b.is_empty() {
            let t = get(&mut b)?;
            let n = t >> 3;
            if !(1..=536870911).contains(&n) {
                return Err(bad());
            }
            if n == 536870911 && t & 7 == 0 {
                kind = row_kind(get(&mut b)?)?;
                continue;
            }
            if let Some(j) = self.p.iter().position(|x| *x + 1 == n as usize) {
                let ty = &self.schema.columns[self.p[j]].data_type;
                if wire(ty) != t & 7 {
                    return Err(bad());
                }
                fields[j] = decode(ty, Mode::Pb, &mut b, true)?
            } else {
                match t & 7 {
                    0 => {
                        get(&mut b)?;
                    }
                    1 => {
                        take(&mut b, 8)?;
                    }
                    2 => {
                        let len = get(&mut b)?;
                        take(&mut b, len as usize)?;
                    }
                    5 => {
                        take(&mut b, 4)?;
                    }
                    _ => return Err(bad()),
                }
            }
        }
        for (i, v) in fields.iter().enumerate() {
            if matches!(v, V::Null) && !self.schema.columns[self.p[i]].nullable {
                return Err(bad());
            }
        }
        Ok(RowData { kind, fields })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roundtrip() -> Result<()> {
        let (s, r) = sample();
        assert_eq!(PbMessageDescriptor::from_schema(&s).to_schema(), s);
        let reader = || PbRowDataDeserializationSchema::new(s.clone());
        assert!(reader().with_projection(vec![99]).is_err());
        let p = reader().with_projected_columns(&["f1"])?;
        let b = PbRowDataSerializationSchema::new(s.clone()).serialize(&r)?;
        assert_eq!(reader().deserialize(&b)?, r);
        assert_eq!(p.deserialize(&b)?.fields[0], r.fields[1]);
        assert!(reader().deserialize(&b[..b.len() - 1]).is_err());
        let mut x = b;
        x.extend([120, 1]);
        assert_eq!(reader().deserialize(&x)?, r);
        Ok(())
    }
}
