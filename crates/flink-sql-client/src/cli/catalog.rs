//! Session metadata for the Rust gateway's CREATE/INSERT/SELECT dialect.
//! Only successful DDL creates a binding. The backing table stays in its
//! owning gateway session, including all connector state and row data.
use super::sql_parser::{tokens, unquote, Token};
use crate::{invalid, Executor, Result, StatementResult};
use flink_table_common::{FactoryUtil, ObjectIdentifier, Schema};
use std::collections::{BTreeMap, BTreeSet};

const CATALOG: &str = "default_catalog";
const DATABASE: &str = "default_database";

pub(super) enum Output {
    Ok,
    Listing(&'static str, Vec<String>),
    Text(String),
    Statement(StatementResult, Vec<usize>),
}

struct Table {
    physical: String,
    ddl: String,
    schema: Option<Schema>,
}

pub(super) struct Catalog {
    catalog: String,
    database: String,
    databases: BTreeMap<String, BTreeSet<String>>,
    tables: BTreeMap<ObjectIdentifier, Table>,
    allocated: BTreeSet<String>,
    singleton: Option<String>,
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            catalog: CATALOG.into(),
            database: DATABASE.into(),
            databases: BTreeMap::from([(CATALOG.into(), BTreeSet::from([DATABASE.into()]))]),
            tables: BTreeMap::new(),
            allocated: BTreeSet::new(),
            singleton: None,
        }
    }
}

impl Catalog {
    pub async fn execute(&mut self, executor: &Executor, sql: &str) -> Result<Output> {
        let words = tokens(sql);
        let t = words.as_slice();
        if starts(t, &["USE"]) {
            self.use_namespace(&t[1..])?;
            return Ok(Output::Ok);
        }
        if starts(t, &["SHOW"]) {
            return self.show(&t[1..]);
        }
        if starts(t, &["EXPLAIN"]) {
            let prefix = if starts(t, &["EXPLAIN", "PLAN", "FOR"]) {
                3
            } else {
                1
            };
            return self.explain(sql, &t[prefix..]);
        }
        if starts(t, &["CREATE", "CATALOG"]) || starts(t, &["CREATE", "DATABASE"]) {
            self.create_namespace(t)?;
            return Ok(Output::Ok);
        }
        if starts(t, &["CREATE"]) || starts(t, &["DROP"]) {
            let offset = if starts(&t[1..], &["TEMPORARY"]) {
                2
            } else {
                1
            };
            if starts(&t[offset..], &["TABLE"]) {
                let rest = &t[offset + 1..];
                if t[0].is("CREATE") {
                    return self.create_table(executor, sql, rest).await;
                }
                let optional = starts(rest, &["IF", "EXISTS"]);
                let name = self.table_name(if optional { &rest[2..] } else { rest })?;
                if self.tables.remove(&name).is_none() && !optional {
                    return Err(unknown_table(&name));
                }
                return Ok(Output::Ok);
            }
        }
        self.query(executor, sql, t).await
    }

    fn database_name(&self, parts: &[String]) -> Result<(String, String)> {
        match parts {
            [db] => Ok((self.catalog.clone(), db.clone())),
            [catalog, db] => Ok((catalog.clone(), db.clone())),
            _ => Err(invalid("Expected [catalog.]database")),
        }
    }

    fn table_id(&self, parts: &[String]) -> Result<ObjectIdentifier> {
        let id = match parts {
            [table] => ObjectIdentifier::new(&self.catalog, &self.database, table),
            [db, table] => ObjectIdentifier::new(&self.catalog, db, table),
            [catalog, db, table] => ObjectIdentifier::new(catalog, db, table),
            _ => return Err(invalid("Expected a table name")),
        };
        self.check_database(&id.catalog, &id.database)?;
        Ok(id)
    }

    fn table_name(&self, words: &[Token<'_>]) -> Result<ObjectIdentifier> {
        self.table_id(&name(words)?)
    }

    fn check_database(&self, catalog: &str, database: &str) -> Result<()> {
        let dbs = self
            .databases
            .get(catalog)
            .ok_or_else(|| invalid(format!("Unknown catalog {catalog}")))?;
        if !dbs.contains(database) {
            return Err(invalid(format!("Unknown database {database}")));
        }
        Ok(())
    }

    fn use_namespace(&mut self, t: &[Token<'_>]) -> Result<()> {
        let (catalog, database) = if starts(t, &["CATALOG"]) {
            (single(&t[1..])?, DATABASE.into())
        } else {
            self.database_name(&name(t)?)?
        };
        self.check_database(&catalog, &database)?;
        self.catalog = catalog;
        self.database = database;
        Ok(())
    }

    fn create_namespace(&mut self, t: &[Token<'_>]) -> Result<()> {
        let optional = starts(&t[2..], &["IF", "NOT", "EXISTS"]);
        let rest = if optional { &t[5..] } else { &t[2..] };
        let created = if t[1].is("CATALOG") {
            self.databases
                .entry(single(rest)?)
                .or_default()
                .insert(DATABASE.into())
        } else {
            let (catalog, database) = self.database_name(&name(rest)?)?;
            self.databases
                .get_mut(&catalog)
                .ok_or_else(|| invalid(format!("Unknown catalog {catalog}")))?
                .insert(database)
        };
        if !created && !optional {
            return Err(invalid("Catalog or database already exists"));
        }
        Ok(())
    }

    fn show(&self, t: &[Token<'_>]) -> Result<Output> {
        use Output::Listing;
        if equals(t, &["CURRENT", "CATALOG"]) {
            Ok(Listing("current catalog name", vec![self.catalog.clone()]))
        } else if equals(t, &["CURRENT", "DATABASE"]) {
            Ok(Listing(
                "current database name",
                vec![self.database.clone()],
            ))
        } else if equals(t, &["CATALOGS"]) {
            Ok(Listing(
                "catalog name",
                self.databases.keys().cloned().collect(),
            ))
        } else if equals(t, &["DATABASES"]) {
            Ok(Listing(
                "database name",
                self.databases[&self.catalog].iter().cloned().collect(),
            ))
        } else if starts(t, &["TABLES"]) {
            let (catalog, database) = if t.len() == 1 {
                (self.catalog.clone(), self.database.clone())
            } else if t[1].is("FROM") || t[1].is("IN") {
                self.database_name(&name(&t[2..])?)?
            } else {
                return Err(invalid("Expected SHOW TABLES [FROM [catalog.]database]"));
            };
            self.check_database(&catalog, &database)?;
            let tables = self
                .tables
                .keys()
                .filter(|id| id.catalog == catalog && id.database == database)
                .map(|id| id.object.clone())
                .collect();
            Ok(Listing("table name", tables))
        } else if starts(t, &["CREATE", "TABLE"])
            || starts(t, &["COLUMNS", "FROM"])
            || starts(t, &["COLUMNS", "IN"])
        {
            let id = self.table_name(&t[2..])?;
            let table = self.tables.get(&id).ok_or_else(|| unknown_table(&id))?;
            if t[0].is("CREATE") {
                return Ok(Output::Text(table.ddl.clone()));
            }
            let schema = table
                .schema
                .as_ref()
                .ok_or_else(|| invalid("Column metadata unavailable"))?;
            Ok(Listing(
                "column name",
                schema.columns.iter().map(|c| c.name.clone()).collect(),
            ))
        } else {
            Err(invalid(
                "Unsupported SHOW command. Enter HELP; for the available commands",
            ))
        }
    }

    fn fresh_name(&self) -> String {
        let mut id = self.allocated.len();
        loop {
            let name = format!("__flink_sql_client_{id}");
            if !self.allocated.contains(&name) {
                return name;
            }
            id += 1;
        }
    }

    async fn create_table(
        &mut self,
        executor: &Executor,
        sql: &str,
        t: &[Token<'_>],
    ) -> Result<Output> {
        let optional = starts(t, &["IF", "NOT", "EXISTS"]);
        let rest = if optional { &t[3..] } else { t };
        let (parts, count) = read_name(rest)?;
        let id = self.table_id(&parts)?;
        if self.tables.contains_key(&id) {
            if optional {
                return Ok(Output::Ok);
            }
            return Err(invalid(format!("Table {} already exists", id.object)));
        }
        let physical = if in_default(&id) && !self.allocated.contains(&id.object) {
            id.object.clone()
        } else {
            self.fresh_name()
        };
        let definition = &sql[rest[count - 1].end()..];
        let ddl = format!("CREATE TABLE {}{definition}", identifier(&physical));
        executor.execute(&ddl).await?;
        // FactoryUtil parses physical columns, including composite keys. The
        // gateway also accepts a missing WITH clause and computed columns.
        let metadata = if rest[count..].iter().any(|t| t.is("WITH")) {
            ddl
        } else {
            format!("{ddl} WITH ('connector' = 'memory')")
        };
        let schema = FactoryUtil::parse_create_table_with_options(&metadata)
            .ok()
            .map(|ddl| ddl.schema);
        self.allocated.insert(physical.clone());
        self.tables.insert(
            id,
            Table {
                physical,
                ddl: sql.into(),
                schema,
            },
        );
        Ok(Output::Ok)
    }

    async fn query(&mut self, executor: &Executor, sql: &str, t: &[Token<'_>]) -> Result<Output> {
        let mut rewritten = String::new();
        let mut offset = 0;
        let mut source = None;
        let mut target = None;
        for (index, keyword) in t.iter().enumerate() {
            if !keyword.is("FROM") && !keyword.is("JOIN") && !keyword.is("INTO") {
                continue;
            }
            let rest = &t[index + 1..];
            let (parts, count) = read_name(rest)?;
            let id = self.table_id(&parts)?;
            let Some(table) = self.tables.get(&id) else {
                if !in_default(&id) || self.allocated.contains(&id.object) {
                    return Err(unknown_table(&id));
                }
                // A programmatic user may have created a table on this
                // session before handing the executor to CliClient.
                continue;
            };
            if keyword.is("FROM") {
                source = Some(table);
            }
            if table.physical == id.object && in_default(&id) {
                continue;
            }
            if keyword.is("INTO") {
                target = Some(qualified(&id));
            }
            rewritten.push_str(&sql[offset..rest[0].start]);
            rewritten.push_str(&identifier(&table.physical));
            offset = rest[count - 1].end();
            // Keep a logical qualifier such as t.id valid after DROP/recreate.
            if !keyword.is("INTO")
                && rest.get(count).is_none_or(|token| {
                    ["WHERE", "GROUP", "JOIN", "INNER", "LEFT", "RIGHT", "FULL"]
                        .iter()
                        .any(|kw| token.is(kw))
                })
            {
                rewritten.push_str(" AS ");
                rewritten.push_str(&identifier(&id.object));
            }
        }
        // The Rust planner requires FROM. Evaluate constant projections with
        // the gateway's real expression engine over a hidden one-row source.
        if t.iter().any(|word| word.is("SELECT")) && !t.iter().any(|word| word.is("FROM")) {
            if self.singleton.is_none() {
                let name = self.fresh_name();
                executor.execute(&format!("CREATE TABLE {name} (__dummy INT) WITH ('connector'='datagen', 'number-of-rows'='1')")).await?;
                self.allocated.insert(name.clone());
                self.singleton = Some(name);
            }
            let before = t
                .iter()
                .find(|w| w.start >= offset && (w.is("WHERE") || w.is("GROUP")))
                .map_or(sql.len(), |w| w.start);
            rewritten.push_str(&sql[offset..before]);
            rewritten.push_str(&format!(" FROM {} ", self.singleton.as_deref().unwrap()));
            offset = before;
        }
        rewritten.push_str(&sql[offset..]);
        let mut result = executor.execute(&rewritten).await?;
        // INSERT returns a single count with the fully qualified sink as its
        // column name. Keep internal backing names out of user-facing output.
        if let (Some(target), [count]) = (target, result.columns.as_mut_slice()) {
            count.name = target;
        }
        let key = source
            .and_then(|table| table.schema.as_ref())
            .and_then(|schema| projected_key(t, schema, &result))
            .unwrap_or_default();
        Ok(Output::Statement(result, key))
    }

    // The Rust gateway has no planner endpoint. Describe the logical clauses
    // without submitting the explained statement (in particular, no INSERT).
    fn explain(&self, sql: &str, mut t: &[Token<'_>]) -> Result<Output> {
        let mut nodes = Vec::new();
        if starts(t, &["INSERT", "INTO"]) {
            let (table, count) = self.explain_table(&t[2..])?;
            nodes.push(format!("LogicalSink(table=[{table}])"));
            t = &t[2 + count..];
            if starts(t, &["VALUES"]) && t.len() > 1 {
                nodes.push(format!(
                    "LogicalValues(values=[{}])",
                    sql[t[1].start..].trim()
                ));
                t = &[];
            } else if !starts(t, &["SELECT"]) {
                return Err(invalid("Expected SELECT or VALUES after INSERT target"));
            }
        }
        if starts(t, &["SELECT"]) {
            let clause = |kw: &str| t.iter().position(|w| w.is(kw)).unwrap_or(t.len());
            let from = clause("FROM");
            let filter = clause("WHERE");
            let group = clause("GROUP");
            let slice = |start: usize, end: usize| -> Result<&str> {
                if start >= end || end > t.len() {
                    return Err(invalid("Incomplete EXPLAIN statement"));
                }
                Ok(&sql[t[start].start..t[end - 1].end()])
            };
            let projection = slice(1, from.min(filter).min(group))?;
            nodes.push(format!("LogicalProject(select=[{projection}])"));
            if group < t.len()
                || t.iter().any(|w| {
                    ["SUM", "AVG", "MIN", "MAX", "COUNT"]
                        .iter()
                        .any(|kw| w.is(kw))
                })
            {
                let keys = if group < t.len() {
                    if !starts(&t[group..], &["GROUP", "BY"]) {
                        return Err(invalid("Expected GROUP BY"));
                    }
                    slice(group + 2, t.len())?
                } else {
                    ""
                };
                nodes.push(format!("LogicalAggregate(groupBy=[{keys}])"));
            }
            if filter < t.len() {
                nodes.push(format!(
                    "LogicalFilter(where=[{}])",
                    slice(filter + 1, group)?
                ));
            }
            if from < t.len() {
                let (table, _) = self.explain_table(&t[from + 1..])?;
                nodes.push(format!("LogicalTableScan(table=[{table}])"));
            } else {
                nodes.push("LogicalValues(rows=1)".into());
            }
        } else if nodes.is_empty() {
            return Err(invalid("Expected EXPLAIN [PLAN FOR] SELECT or INSERT"));
        }
        let mut plan = String::from("== Logical Plan (SQL Client) ==");
        for (i, node) in nodes.iter().enumerate() {
            plan.push('\n');
            if i != 0 {
                plan.push_str(&"   ".repeat(i - 1));
                plan.push_str("+- ");
            }
            plan.push_str(node);
        }
        Ok(Output::Text(plan))
    }

    fn explain_table(&self, t: &[Token<'_>]) -> Result<(String, usize)> {
        let (parts, count) = read_name(t)?;
        let id = self.table_id(&parts)?;
        if !self.tables.contains_key(&id) {
            return Err(unknown_table(&id));
        }
        Ok((qualified(&id), count))
    }
}

fn projected_key(t: &[Token<'_>], schema: &Schema, result: &StatementResult) -> Option<Vec<usize>> {
    if !result.is_query_result
        || schema.primary_key.is_empty()
        || t.iter().any(|w| w.is("GROUP") || w.is("JOIN"))
    {
        return None;
    }
    let from = t.iter().position(|w| w.is("FROM"))?;
    let projection = t.get(1..from)?;
    let wildcard = projection.last().is_some_and(|w| w.is("*"));
    schema
        .primary_key
        .iter()
        .map(|key| {
            if wildcard {
                result.columns.iter().position(|c| &c.name == key)
            } else {
                // A renamed direct reference still identifies the same key.
                projection
                    .split(|w| w.is(","))
                    .position(|item| {
                        let end = item.iter().position(|w| w.is("AS")).unwrap_or(item.len());
                        let column = &item[..end];
                        column
                            .last()
                            .is_some_and(|w| unquote(w.text).as_ref().ok() == Some(key))
                            && (column.len() == 1
                                || column
                                    .get(column.len().saturating_sub(2))
                                    .is_some_and(|w| w.is(".")))
                    })
                    .filter(|&i| i < result.columns.len())
            }
        })
        .collect()
}

fn starts(words: &[Token<'_>], keywords: &[&str]) -> bool {
    words.len() >= keywords.len() && words.iter().zip(keywords).all(|(word, kw)| word.is(kw))
}

fn equals(words: &[Token<'_>], keywords: &[&str]) -> bool {
    words.len() == keywords.len() && starts(words, keywords)
}

fn identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn in_default(id: &ObjectIdentifier) -> bool {
    id.catalog == CATALOG && id.database == DATABASE
}

fn qualified(id: &ObjectIdentifier) -> String {
    format!("{}.{}.{}", id.catalog, id.database, id.object)
}

fn unknown_table(id: &ObjectIdentifier) -> crate::RhError {
    invalid(format!(
        "unknown table {}.{}.{}",
        id.catalog, id.database, id.object
    ))
}

fn read_name(t: &[Token<'_>]) -> Result<(Vec<String>, usize)> {
    let mut parts = Vec::new();
    let mut i = 0;
    loop {
        let token = t.get(i).ok_or_else(|| invalid("Missing SQL identifier"))?;
        if !token
            .text
            .starts_with(|c: char| c.is_alphabetic() || matches!(c, '_' | '`' | '"'))
        {
            return Err(invalid("Expected SQL identifier"));
        }
        let part = unquote(token.text)?;
        if part.trim().is_empty() || parts.len() == 3 {
            return Err(invalid("Invalid SQL identifier"));
        }
        parts.push(part);
        i += 1;
        if !t.get(i).is_some_and(|w| w.is(".")) {
            return Ok((parts, i));
        }
        i += 1;
    }
}

fn name(t: &[Token<'_>]) -> Result<Vec<String>> {
    let (parts, used) = read_name(t)?;
    if used != t.len() {
        return Err(invalid("Unexpected text after SQL identifier"));
    }
    Ok(parts)
}

fn single(t: &[Token<'_>]) -> Result<String> {
    let parts = name(t)?;
    if parts.len() != 1 {
        return Err(invalid("Expected one SQL identifier"));
    }
    Ok(parts.into_iter().next().unwrap())
}
