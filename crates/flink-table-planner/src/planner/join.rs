//! Resolve each FROM item before considering the next ON condition. A projection
//! gives join inputs distinct field names without changing catalog scan schemas.

use super::{join_rules::plan_join, *};
use crate::{LookupConfig, TimeAttribute};
use flink_table_common::{ChangelogMode, RowKind};
use std::collections::HashMap;

// Preserve the distinction between e.g. `a.b`.c and a.`b.c` in the flat
// field namespace of a joined row.
fn field_part(name: &str) -> std::borrow::Cow<'_, str> {
    if name.contains(['.', '`']) {
        format!("`{}`", name.replace('`', "``")).into()
    } else {
        name.into()
    }
}

pub(super) struct Input {
    pub node: RelNode,
    pub mode: ChangelogMode,
}

struct Binding {
    id: ObjectIdentifier,
    alias: Option<String>,
    schema: Schema,
}

impl Binding {
    fn name(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.id.object)
    }

    fn matches(&self, path: &[String]) -> bool {
        if path.is_empty() {
            return true;
        }
        if let Some(alias) = &self.alias {
            return path == std::slice::from_ref(alias);
        }
        let table = [&self.id.catalog, &self.id.database, &self.id.object];
        path.len() <= table.len()
            && path
                .iter()
                .rev()
                .zip(table.iter().rev())
                .all(|(part, &actual)| part == actual)
    }
}

#[derive(Default)]
struct Scope {
    bindings: Vec<Binding>,
    times: HashMap<String, TimeAttribute>,
    qualified: bool,
}

impl Scope {
    fn field(&self, table: &Binding, column: &str) -> String {
        if self.qualified {
            format!("{}.{}", field_part(table.name()), field_part(column))
        } else {
            column.to_owned()
        }
    }

    fn add(
        &mut self,
        id: ObjectIdentifier,
        table: CatalogTable,
        alias: Option<String>,
    ) -> Result<Input> {
        let binding = Binding {
            id,
            alias,
            schema: table.schema,
        };
        if self.bindings.iter().any(|b| b.name() == binding.name()) {
            return Err(invalid(format!(
                "duplicate table or alias {}",
                binding.name()
            )));
        }
        let schema = &binding.schema;
        let scan = RelNode::table_scan(binding.id.clone(), schema.clone());
        let mut input = Input {
            node: scan,
            mode: ChangelogMode::insert_only(),
        };
        if self.qualified {
            input.mode = source_changelog(&table.options)?;
            let proctime = table
                .options
                .get("proctime-column")
                .or_else(|| table.options.get("proctime"));
            for (name, kind) in [
                (schema.watermark_column.as_ref(), TimeAttribute::EventTime),
                (proctime, TimeAttribute::ProcessingTime),
            ] {
                if let Some(name) = name {
                    let field = self.field(&binding, name);
                    if !schema.index_of(name).is_some_and(|i| {
                        matches!(schema.columns[i].data_type, LogicalType::Timestamp { .. })
                    }) {
                        return Err(invalid(format!(
                            "{kind:?} requires a TIMESTAMP column: {field}"
                        )));
                    }
                    if self.times.insert(field.clone(), kind).is_some() {
                        return Err(invalid(format!("conflicting time attributes for {field}")));
                    }
                }
            }
            let mut output_schema = schema.clone();
            for col in &mut output_schema.columns {
                col.name = self.field(&binding, &col.name);
            }
            for key in &mut output_schema.primary_key {
                *key = self.field(&binding, key);
            }
            output_schema.watermark_column = schema
                .watermark_column
                .as_ref()
                .map(|col| self.field(&binding, col));
            input.node = RelNode::LogicalProject {
                input: Box::new(input.node),
                expressions: schema
                    .columns
                    .iter()
                    .map(|c| Expr::column(&c.name))
                    .collect(),
                output_schema,
            };
        }
        self.bindings.push(binding);
        Ok(input)
    }

    fn resolve(&self, col: &ObjectName) -> Result<String> {
        let mut matches = self
            .bindings
            .iter()
            .filter(|b| b.matches(&col.qualifiers) && b.schema.index_of(&col.name).is_some());
        let binding = matches
            .next()
            .ok_or_else(|| invalid(format!("unknown column {col}")))?;
        if matches.next().is_some() {
            return Err(invalid(format!("ambiguous column {col}")));
        }
        Ok(self.field(binding, &col.name))
    }

    fn bind(&self, expr: &mut Expr) -> Result<()> {
        expr.map_columns(&mut |col| {
            *col = ObjectName::simple(self.resolve(col)?);
            Ok(())
        })
    }

    fn bind_query(&self, mut query: Select) -> Result<Select> {
        let mut items = Vec::new();
        for mut item in query.items {
            if let Expr::QualifiedWildcard(name) = item.expr {
                let mut path = name.qualifiers;
                path.push(name.name);
                let table = self
                    .bindings
                    .iter()
                    .find(|b| b.matches(&path))
                    .ok_or_else(|| {
                        invalid(format!("unknown table qualifier {}", path.join(".")))
                    })?;
                items.extend(table.schema.columns.iter().map(|c| SelectItem {
                    expr: Expr::column(self.field(table, &c.name)),
                    alias: None,
                }));
            } else {
                self.bind(&mut item.expr)?;
                items.push(item);
            }
        }
        query.items = items;
        for expr in query.selection.iter_mut().chain(&mut query.group_by) {
            self.bind(expr)?;
        }
        Ok(query)
    }
}

// The catalog exposes no DynamicTableSource. Accept Flink's row-kind list or
// the conventional source mode names, with insert-only as the default.
fn source_changelog(options: &std::collections::BTreeMap<String, String>) -> Result<ChangelogMode> {
    let Some(mode) = options.get("changelog-mode") else {
        return Ok(ChangelogMode::insert_only());
    };
    let mode = mode.to_ascii_lowercase();
    match mode.as_str() {
        "insert-only" | "append" => Ok(ChangelogMode::insert_only()),
        "upsert" => Ok(ChangelogMode::upsert()),
        "all" | "retract" => Ok(ChangelogMode::all()),
        _ => {
            let mut kinds = ChangelogMode::new_builder();
            for kind in mode.split(',') {
                kinds.add_contained_kind(match kind.trim() {
                    "i" | "+i" => RowKind::Insert,
                    "ub" | "-u" => RowKind::UpdateBefore,
                    "ua" | "+u" => RowKind::UpdateAfter,
                    "d" | "-d" => RowKind::Delete,
                    _ => return Err(invalid(format!("invalid changelog-mode '{mode}'"))),
                });
            }
            kinds.build()
        }
    }
}

fn match_hints(query: &JoinSelect) -> Result<Vec<Option<LookupConfig>>> {
    let mut configs = vec![None; query.joins.len()];
    for hint in &query.hints {
        let mut matches = query.joins.iter().enumerate().filter(|(_, join)| {
            join.alias.as_ref() == Some(&hint.table)
                || hint.table == join.right.name
                || hint.table == join.right.to_string()
        });
        let Some((idx, _)) = matches.next() else {
            return Err(invalid(format!("unknown LOOKUP table '{}'", hint.table)));
        };
        if matches.next().is_some() || configs[idx].replace(hint.config.clone()).is_some() {
            return Err(invalid(format!(
                "ambiguous or duplicate LOOKUP hint for '{}'",
                hint.table
            )));
        }
    }
    Ok(configs)
}

impl Planner<'_> {
    pub(super) async fn resolve_from(
        &self,
        query: &Select,
        joined: Option<&JoinSelect>,
    ) -> Result<(RelNode, Select)> {
        let mut scope = Scope {
            qualified: joined.is_some_and(|q| !q.joins.is_empty()),
            ..Scope::default()
        };
        let (id, table) = self.lookup(&query.from).await?;
        let mut input = scope.add(id, table, joined.and_then(|q| q.from_alias.clone()))?;
        if let Some(joined) = joined {
            for (join, hint) in joined.joins.iter().zip(match_hints(joined)?) {
                // The snapshot period is correlated to the left input only.
                let as_of = join
                    .as_of
                    .as_ref()
                    .map(|col| {
                        scope.resolve(col).map_err(|e| {
                            invalid(format!(
                                "FOR SYSTEM_TIME AS OF requires a left time attribute: {}",
                                e.message
                            ))
                        })
                    })
                    .transpose()?;
                let (id, table) = self.lookup(&join.right).await?;
                let right = scope.add(id, table, join.alias.clone())?;
                let mut condition = join.condition.clone();
                scope.bind(&mut condition)?;
                input = plan_join(
                    input,
                    right,
                    join.join_type,
                    condition,
                    as_of,
                    hint,
                    &scope.times,
                )?;
            }
        }
        Ok((input.node, scope.bind_query(query.clone())?))
    }
}
