//! SQL parser, logical/physical planner, and optimizer rules aligned with Apache Flink 2.0.0.
//!
//! Joins use the catalog schema's primary key and watermark column. A computed
//! `pt AS PROCTIME()` column is represented by the table option
//! `'proctime-column'='pt'`. For catalog tables supplied directly, the same
//! option identifies a processing-time TIMESTAMP. No column name implies time
//! semantics by itself. Source `changelog-mode` defaults to insert-only and
//! accepts `upsert`, `retract`, `all` or a row-kind list such as `I,UB,UA,D`.
//!
//! On the right of `FOR SYSTEM_TIME AS OF`, event time selects a versioned
//! table and processing time selects a lookup table. Planning uses catalog
//! metadata only and does not instantiate connectors or runtime operators.

pub mod ast;
mod explain;
pub mod lexer;
pub mod logical;
pub mod lookup_hint;
pub mod optimizer;
pub mod parser;
pub mod physical;
pub mod planner;
pub mod stream_physical_join;
mod types;

pub use ast::*;
pub use lexer::{Keyword, Lexer, Token, TokenKind};
pub use logical::RelNode;
pub use lookup_hint::*;
pub use optimizer::{OptimizeRule, Optimizer, PruneColumnsRule, PushFilterIntoTableScanRule};
pub use parser::{parse_sql, Parser};
pub use physical::ExecNode;
pub use planner::Planner;
pub use stream_physical_join::*;

use rh_common_error::{ErrorCode, RhError};

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

#[cfg(test)]
mod join_tests;
#[cfg(test)]
mod plan_tests;
#[cfg(test)]
mod sql_tests;
