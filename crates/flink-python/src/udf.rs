//! Portable metadata for Python user-defined functions.

use crate::{config_error, invalid};
use flink_table_common::LogicalType;
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PythonFunctionKind {
    ScalarFunction,
    TableFunction,
    AggregateFunction,
    TableAggregateFunction,
    ProcessFunction,
}

/// Either an importable module and qualified name or opaque serialized
/// function bytes are required. The Rust bridge never unpickles user code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PythonUdfDescriptor {
    pub name: String,
    pub module: String,
    pub qualname: String,
    pub serialized_fn: Vec<u8>,
    pub kind: PythonFunctionKind,
    pub input_types: Vec<LogicalType>,
    pub output_type: LogicalType,
    pub deterministic: bool,
    pub takes_row_as_input: bool,
    pub extra_args: BTreeMap<String, String>,
}

impl PythonUdfDescriptor {
    /// Describe all columns produced by each table-function result. The
    /// optional input prefix is not part of `output_types`. A plain descriptor
    /// continues to describe a single result column without a prefix.
    pub fn with_table_output(
        mut self,
        output_types: Vec<LogicalType>,
        join_input: bool,
    ) -> Result<Self> {
        if self.kind != PythonFunctionKind::TableFunction || output_types.is_empty() {
            return Err(config_error(
                "expected a table function with at least one output column",
            ));
        }
        for ty in &output_types {
            validate_type(ty)?;
        }
        self.output_type = output_types[0].clone();
        self.extra_args.insert(
            "flink.table.output_types".into(),
            serde_json::to_string(&output_types).map_err(|e| invalid(e.to_string()))?,
        );
        self.extra_args
            .insert("flink.table.join_input".into(), join_input.to_string());
        Ok(self)
    }

    pub fn new(
        name: impl Into<String>,
        module: impl Into<String>,
        qualname: impl Into<String>,
        kind: PythonFunctionKind,
        input_types: Vec<LogicalType>,
        output_type: LogicalType,
    ) -> Self {
        Self {
            name: name.into(),
            module: module.into(),
            qualname: qualname.into(),
            serialized_fn: Vec::new(),
            kind,
            input_types,
            output_type,
            deterministic: true,
            takes_row_as_input: false,
            extra_args: BTreeMap::new(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() || self.name.contains('\0') {
            return Err(config_error("missing or invalid Python UDF name"));
        }
        if self.module.is_empty() && self.qualname.is_empty() {
            if self.serialized_fn.is_empty() {
                return Err(config_error(
                    "Python UDF requires an import or serialized function",
                ));
            }
        } else if !dotted_name(&self.module) || !dotted_name(&self.qualname) {
            return Err(config_error("invalid Python module or qualified name"));
        }
        for ty in self.input_types.iter().chain([&self.output_type]) {
            validate_type(ty)?;
        }
        self.arrow_call()?;
        Ok(())
    }

    /// Stable field order and sorted arguments make the registration bytes
    /// reproducible across processes.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.write_to(&mut bytes)?;
        Ok(bytes)
    }

    pub(crate) fn write_to(&self, writer: impl std::io::Write) -> Result<()> {
        self.validate()?;
        serde_json::to_writer(writer, self).map_err(|e| invalid(e.to_string()))
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let descriptor: Self = serde_json::from_slice(bytes).map_err(|e| invalid(e.to_string()))?;
        descriptor.validate().map_err(|e| invalid(e.message))?;
        Ok(descriptor)
    }
}

pub(crate) fn validate_type(ty: &LogicalType) -> Result<()> {
    match ty {
        LogicalType::Decimal { precision, scale }
            if !(1..=38).contains(precision) || scale > precision =>
        {
            Err(config_error(
                "invalid Python UDF decimal precision or scale",
            ))
        }
        LogicalType::Timestamp { precision } if *precision > 9 => {
            Err(config_error("invalid Python UDF timestamp precision"))
        }
        _ => Ok(()),
    }
}

fn dotted_name(name: &str) -> bool {
    name.split('.').all(|part| {
        let mut chars = part.chars();
        chars.next().is_some_and(|c| c == '_' || c.is_alphabetic())
            && chars.all(|c| c == '_' || c.is_alphanumeric())
    })
}

// Keep the existing exhaustive function-kind enum and registration bytes.
// Vectorization is a scalar calling convention carried by the descriptor.
const BATCH_SIZE: &str = "flink.arrow.max_batch_size";
const INPUT_NAMES: &str = "flink.arrow.input_names";

/// A scalar UDF invoked once per Arrow batch. By default each positional
/// argument is a Python list. Set takes_row_as_input for a name-to-column
/// dictionary, and use with_pandas for nullable Series when pandas is present.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorizedPythonUdf {
    descriptor: PythonUdfDescriptor,
}

pub type PandasScalarFunction = VectorizedPythonUdf;

impl VectorizedPythonUdf {
    pub fn new(mut descriptor: PythonUdfDescriptor, max_arrow_batch_size: usize) -> Result<Self> {
        descriptor
            .extra_args
            .insert(BATCH_SIZE.into(), max_arrow_batch_size.to_string());
        descriptor.validate()?;
        Ok(Self { descriptor })
    }

    pub fn with_input_names(mut self, names: Vec<String>) -> Result<Self> {
        self.descriptor.set_arrow_names(names)?;
        Ok(self)
    }

    pub fn with_pandas(mut self, enabled: bool) -> Self {
        self.descriptor
            .extra_args
            .insert("flink.arrow.pandas".into(), enabled.to_string());
        self
    }

    pub fn max_arrow_batch_size(&self) -> usize {
        self.descriptor.extra_args[BATCH_SIZE]
            .parse()
            .expect("validated Arrow limit")
    }

    pub fn descriptor(&self) -> &PythonUdfDescriptor {
        &self.descriptor
    }

    pub fn into_descriptor(self) -> PythonUdfDescriptor {
        self.descriptor
    }
}

impl From<VectorizedPythonUdf> for PythonUdfDescriptor {
    fn from(udf: VectorizedPythonUdf) -> Self {
        udf.into_descriptor()
    }
}

pub(crate) struct ArrowCall {
    pub schema: crate::ArrowSchema,
    pub max_arrow_batch_size: usize,
    pub output_type: LogicalType,
}

impl PythonUdfDescriptor {
    pub fn is_vectorized(&self) -> bool {
        self.extra_args.contains_key(BATCH_SIZE)
    }

    pub(crate) fn set_arrow_names(&mut self, names: Vec<String>) -> Result<()> {
        let names = serde_json::to_string(&names).map_err(|e| invalid(e.to_string()))?;
        self.extra_args.insert(INPUT_NAMES.into(), names);
        self.validate()
    }

    pub(crate) fn arrow_call(&self) -> Result<Option<ArrowCall>> {
        let Some(limit) = self.extra_args.get(BATCH_SIZE) else {
            return Ok(None);
        };
        if self.kind != PythonFunctionKind::ScalarFunction || self.input_types.is_empty() {
            return Err(config_error(
                "Arrow calls require a scalar function with input columns",
            ));
        }
        let max_arrow_batch_size = limit
            .parse::<usize>()
            .ok()
            .filter(|&n| n > 0)
            .ok_or_else(|| config_error("max_arrow_batch_size must be positive"))?;
        let names = match self.extra_args.get(INPUT_NAMES) {
            Some(value) => serde_json::from_str::<Vec<String>>(value)
                .map_err(|e| config_error(format!("invalid Arrow column names: {e}")))?,
            None => (0..self.input_types.len())
                .map(|i| format!("f{i}"))
                .collect(),
        };
        if names.len() != self.input_types.len() {
            return Err(config_error(
                "Arrow column names and input types differ in length",
            ));
        }
        let fields = names
            .into_iter()
            .zip(&self.input_types)
            .map(|(name, ty)| Ok(crate::ArrowField::new(name, arrow_type(ty)?, true)))
            .collect::<Result<_>>()?;
        let schema = crate::ArrowSchema::new(fields);
        schema.check_names().map_err(|e| config_error(e.message))?;
        arrow_type(&self.output_type)?;
        Ok(Some(ArrowCall {
            schema,
            max_arrow_batch_size,
            output_type: self.output_type.clone(),
        }))
    }
}

pub(crate) fn arrow_type(ty: &LogicalType) -> Result<crate::ArrowDataType> {
    use crate::ArrowDataType as A;
    use LogicalType as T;
    Ok(match ty {
        T::TinyInt | T::SmallInt | T::Int | T::BigInt => A::Int64,
        T::Float | T::Double => A::Float64,
        T::VarChar => A::Utf8,
        T::Boolean => A::Boolean,
        _ => return Err(config_error(format!("unsupported Arrow UDF type {ty:?}"))),
    })
}
