use crate::*;
pub type OrcTypeKind = L;
pub type OrcField = Column;
#[derive(Clone, Debug)]
pub struct OrcTypeDescription {
    schema: Schema,
}
impl OrcTypeDescription {
    pub fn from_schema(s: &Schema) -> Self {
        Self { schema: s.clone() }
    }
    pub fn to_schema(&self) -> Schema {
        self.schema.clone()
    }
}
#[derive(Clone, Debug)]
pub struct OrcFormatOptions {
    pub stripe_size: usize,
}
impl Default for OrcFormatOptions {
    fn default() -> Self {
        Self { stripe_size: 1024 }
    }
}
pub struct OrcColumnarRowInputFormat {
    schema: Schema,
    p: Vec<usize>,
}
impl OrcColumnarRowInputFormat {
    pub fn new(schema: Schema) -> Self {
        Self {
            p: (0..schema.columns.len()).collect(),
            schema,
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
    pub fn read_batches(&self, b: &[u8]) -> Result<Vec<OrcVectorizedBatch>> {
        groups(b, &self.schema, &self.p, true)
            .map(|g| g.into_iter().map(OrcVectorizedBatch::from_rows).collect())
    }
    pub fn read(&self, b: &[u8]) -> Result<Vec<RowData>> {
        Ok(groups(b, &self.schema, &self.p, true)?
            .into_iter()
            .flatten()
            .collect())
    }
}
pub struct OrcVectorizedBatch {
    pub columns: Vec<Vec<V>>,
    pub kinds: Vec<RowKind>,
}
impl OrcVectorizedBatch {
    pub fn from_rows(rows: Vec<RowData>) -> Self {
        let mut columns = vec![vec![]; rows.first().map_or(0, |r| r.fields.len())];
        let mut kinds = vec![];
        for r in rows {
            kinds.push(r.kind);
            for (a, v) in columns.iter_mut().zip(r.fields) {
                a.push(v)
            }
        }
        Self { columns, kinds }
    }
    pub fn to_rows(&self) -> Vec<RowData> {
        self.kinds
            .iter()
            .enumerate()
            .map(|(i, k)| RowData {
                kind: *k,
                fields: self.columns.iter().map(|c| c[i].clone()).collect(),
            })
            .collect()
    }
}
pub type OrcColumnVector = Vec<V>;
pub type OrcColumnarRowSplitReader = OrcColumnarRowInputFormat;
pub type RowDataVectorizer = OrcVectorizedBatch;
pub struct OrcBulkWriter {
    schema: Schema,
    options: OrcFormatOptions,
    rows: Vec<RowData>,
}
impl OrcBulkWriter {
    pub fn new(schema: Schema, options: OrcFormatOptions) -> Self {
        Self {
            schema,
            options,
            rows: vec![],
        }
    }
    pub fn write(&mut self, r: &RowData) -> Result<()> {
        if self.schema.columns.len() != r.fields.len() {
            return Err(bad());
        }
        self.rows.push(r.clone());
        Ok(())
    }
    pub fn finish(self) -> Result<Vec<u8>> {
        column_file(&self.schema, &self.rows, self.options.stripe_size, true)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roundtrip() -> Result<()> {
        let (s, r) = sample();
        assert_eq!(OrcTypeDescription::from_schema(&s).to_schema(), s);
        let reader = || OrcColumnarRowInputFormat::new(s.clone());
        assert!(reader().with_projection(vec![99]).is_err());
        let p = reader().with_projected_columns(&["f1"])?;
        let mut w = OrcBulkWriter::new(s.clone(), OrcFormatOptions { stripe_size: 1 });
        w.write(&r)?;
        w.write(&r)?;
        let mut b = w.finish()?;
        assert_eq!(reader().read_batches(&b)?.len(), 2);
        assert_eq!(reader().read(&b)?[0], r);
        assert_eq!(p.read(&b)?[0].fields[0], r.fields[1]);
        assert!(reader().read(&b[..b.len() - 1]).is_err());
        b[0] = 0;
        assert!(reader().read(&b).is_err());
        Ok(())
    }
}
