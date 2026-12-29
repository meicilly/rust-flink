use crate::invalid;
use rh_common_error::{Result, RhError};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

/// The job API and example to include in a new project.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum QuickstartTemplate {
    #[serde(rename = "datastream-v2", alias = "DataStreamV2")]
    DataStreamV2,
    #[serde(rename = "table-sql", alias = "TableSql")]
    TableSql,
}

impl QuickstartTemplate {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DataStreamV2 => "datastream-v2",
            Self::TableSql => "table-sql",
        }
    }

    pub fn from_name(name: &str) -> Result<Self> {
        match name {
            "datastream-v2" | "DataStreamV2" => Ok(Self::DataStreamV2),
            "table-sql" | "TableSql" => Ok(Self::TableSql),
            _ => Err(invalid(format!("unknown quickstart template {name:?}"))),
        }
    }

    pub fn description(self) -> &'static str {
        match self {
            Self::DataStreamV2 => "Rust-Flink DataStream V2 job tracking running sales by fruit",
            Self::TableSql => "Rust-Flink Table / SQL job filtering sales with the Table API",
        }
    }

    pub(crate) fn dependencies(self) -> &'static [&'static str] {
        match self {
            Self::DataStreamV2 => &["flink-datastream", "rh-common-error"],
            Self::TableSql => &["flink-table-api", "flink-table-common", "rh-common-error"],
        }
    }

    pub(crate) fn main_rs(self) -> &'static str {
        match self {
            Self::DataStreamV2 => include_str!("templates/datastream_v2.rs"),
            Self::TableSql => include_str!("templates/table_sql.rs"),
        }
    }
}

impl fmt::Display for QuickstartTemplate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for QuickstartTemplate {
    type Err = RhError;

    fn from_str(s: &str) -> Result<Self> {
        Self::from_name(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip_through_display_parser_and_serde() {
        for template in [
            QuickstartTemplate::DataStreamV2,
            QuickstartTemplate::TableSql,
        ] {
            assert_eq!(template.to_string(), template.as_str());
            assert_eq!(
                template.as_str().parse::<QuickstartTemplate>().unwrap(),
                template
            );
            let value = serde_json::to_value(template).unwrap();
            assert_eq!(value, template.as_str());
            assert_eq!(
                serde_json::from_value::<QuickstartTemplate>(value).unwrap(),
                template
            );
            assert!(!template.description().is_empty());
        }
        assert!(QuickstartTemplate::from_name("unknown").is_err());
    }
}
