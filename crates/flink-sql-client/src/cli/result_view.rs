//! Render bounded v2 results, retaining SQL NULL and row identity until display.
use crate::{invalid, Result, ResultRow, RowKind, StatementResult};
use serde_json::Value;
use std::{collections::HashMap, io::Write, str::FromStr};

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultMode {
    #[default]
    Table,
    Changelog,
    Tableau,
}

impl FromStr for ResultMode {
    type Err = crate::RhError;

    fn from_str(mode: &str) -> Result<Self> {
        match mode.to_ascii_lowercase().as_str() {
            "table" => Ok(Self::Table),
            "changelog" => Ok(Self::Changelog),
            "tableau" => Ok(Self::Tableau),
            _ => Err(invalid(format!(
                "Invalid result mode '{mode}'. Expected table, changelog or tableau"
            ))),
        }
    }
}

impl ResultMode {
    pub fn render(self, result: &StatementResult, out: impl Write) -> Result<()> {
        self.render_with_key(result, &[], out)
    }

    /// Key indices refer to the projected result. Without a key, retractions
    /// match the most recent identical row, preserving duplicate inserts.
    pub fn render_with_key(
        self,
        result: &StatementResult,
        key: &[usize],
        mut out: impl Write,
    ) -> Result<()> {
        let mut headers: Vec<_> = result.columns.iter().map(|c| printable(&c.name)).collect();
        if result.data.iter().any(|r| r.fields.len() != headers.len())
            || key.iter().any(|&i| i >= headers.len())
        {
            return Err(invalid("Result row or key does not match the schema"));
        }
        let rows: Vec<_> = match self {
            Self::Changelog => {
                for row in &result.data {
                    writeln!(
                        out,
                        "{}[{}]",
                        row.kind.short_string(),
                        cells(row).join(", ")
                    )?;
                }
                return Ok(());
            }
            Self::Table => materialize(&result.data, key)
                .into_iter()
                .map(cells)
                .collect(),
            Self::Tableau => {
                let show_op = result.data.iter().any(|row| row.kind != RowKind::Insert);
                if show_op {
                    headers.insert(0, "op".into());
                }
                result
                    .data
                    .iter()
                    .map(|row| {
                        let mut fields = cells(row);
                        if show_op {
                            fields.insert(0, row.kind.short_string().into());
                        }
                        fields
                    })
                    .collect()
            }
        };
        grid(&headers, &rows, self == Self::Tableau, out)
    }
}

fn materialize<'a>(rows: &'a [ResultRow], primary_key: &[usize]) -> Vec<&'a ResultRow> {
    // Track live indices rather than shifting a long vector on every delete.
    let mut positions: HashMap<Vec<&Value>, Vec<usize>> = HashMap::new();
    let mut snapshot = Vec::new();
    for row in rows {
        let key = if primary_key.is_empty() {
            row.fields.iter().collect()
        } else {
            primary_key.iter().map(|&i| &row.fields[i]).collect()
        };
        let indices = positions.entry(key).or_default();
        let add = matches!(row.kind, RowKind::Insert | RowKind::UpdateAfter);
        if !add || !primary_key.is_empty() {
            if let Some(old) = indices.pop() {
                snapshot[old] = None;
            }
        }
        if add {
            indices.push(snapshot.len());
            snapshot.push(Some(row));
        }
    }
    snapshot.into_iter().flatten().collect()
}

fn cells(row: &ResultRow) -> Vec<String> {
    row.fields
        .iter()
        .map(|field| match field {
            Value::Null => "NULL".into(),
            Value::String(s) => printable(s),
            other => other.to_string(),
        })
        .collect()
}

fn printable(text: &str) -> String {
    let mut output = String::new();
    for ch in text.chars() {
        if ch.is_control() {
            output.extend(ch.escape_default());
        } else {
            output.push(ch);
        }
    }
    output
}

// Common combining marks and double-cell CJK/emoji ranges. Rust's format!
// padding counts scalar values rather than terminal cells.
fn width(text: &str) -> usize {
    text.chars()
        .map(|ch| match ch as u32 {
            0x300..=0x36f | 0x200b..=0x200f | 0xfe00..=0xfe0f => 0,
            0x1100..=0x115f
            | 0x2329..=0x232a
            | 0x2e80..=0xa4cf
            | 0xac00..=0xd7a3
            | 0xf900..=0xfaff
            | 0xfe10..=0xfe19
            | 0xfe30..=0xfe6f
            | 0xff01..=0xff60
            | 0xffe0..=0xffe6
            | 0x1f300..=0x1faff
            | 0x20000..=0x3fffd => 2,
            _ => 1,
        })
        .sum()
}

pub(super) fn grid(
    headers: &[String],
    rows: &[Vec<String>],
    tableau: bool,
    mut out: impl Write,
) -> Result<()> {
    let mut widths: Vec<_> = headers.iter().map(|s| width(s)).collect();
    for row in rows {
        for (w, cell) in widths.iter_mut().zip(row) {
            *w = (*w).max(width(cell));
        }
    }
    let mut border = String::from("+");
    for w in &widths {
        border.push_str(&"-".repeat(w + 2));
        border.push('+');
    }
    let line = |row: &[String]| {
        let mut text = String::from("|");
        for (w, cell) in widths.iter().zip(row) {
            text.push(' ');
            text.push_str(cell);
            text.push_str(&" ".repeat(w - width(cell) + 1));
            text.push('|');
        }
        text
    };
    writeln!(out, "{border}\n{}\n{border}", line(headers))?;
    for row in rows {
        writeln!(out, "{}", line(row))?;
    }
    if !rows.is_empty() {
        writeln!(out, "{border}")?;
    }
    let unit = if rows.len() == 1 { "row" } else { "rows" };
    let suffix = if tableau { " in set" } else { "" };
    writeln!(out, "{} {unit}{suffix}", rows.len())?;
    Ok(())
}
