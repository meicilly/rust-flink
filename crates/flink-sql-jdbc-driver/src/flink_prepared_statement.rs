use crate::{invalid, quote_string, temporal, FieldValue, FlinkResultSet, FlinkStatement, Result};
use std::fmt::Write;

/// The gateway accepts SQL text, so bind only complete, encoded SQL literals.
/// Stored offsets refer to the original template, never to a previous rendering.
#[derive(Debug)]
struct Parameters {
    sql: String,
    slots: Vec<(usize, Option<String>)>,
}

impl Parameters {
    fn parse(sql: &str) -> Result<Self> {
        let mut slots = Vec::new();
        let mut chars = sql.char_indices().peekable();
        while let Some((offset, ch)) = chars.next() {
            match ch {
                '?' => slots.push((offset, None)),
                '\'' | '"' | '`' => loop {
                    let (_, next) = chars
                        .next()
                        .ok_or_else(|| invalid("Unterminated SQL quote"))?;
                    if next == ch && chars.next_if(|&(_, c)| c == ch).is_none() {
                        break;
                    }
                },
                '-' if chars.next_if(|&(_, c)| c == '-').is_some() => {
                    chars.by_ref().find(|&(_, c)| c == '\n');
                }
                '/' if chars.next_if(|&(_, c)| c == '*').is_some() => loop {
                    let (_, next) = chars
                        .next()
                        .ok_or_else(|| invalid("Unterminated SQL comment"))?;
                    if next == '*' && chars.next_if(|&(_, c)| c == '/').is_some() {
                        break;
                    }
                },
                _ => {}
            }
        }
        Ok(Self {
            sql: sql.into(),
            slots,
        })
    }

    fn bind(&mut self, index: usize, literal: String) -> Result<()> {
        let (_, value) = index
            .checked_sub(1)
            .and_then(|i| self.slots.get_mut(i))
            .ok_or_else(|| invalid(format!("Parameter index {index} is out of range")))?;
        *value = Some(literal);
        Ok(())
    }

    fn clear(&mut self) {
        for (_, value) in &mut self.slots {
            *value = None;
        }
    }

    fn render(&self) -> Result<String> {
        let mut sql = String::with_capacity(self.sql.len());
        let mut start = 0;
        for (index, (offset, value)) in self.slots.iter().enumerate() {
            let value = value
                .as_deref()
                .ok_or_else(|| invalid(format!("Unbound parameter {}", index + 1)))?;
            sql.push_str(&self.sql[start..*offset]);
            // A negative value in "x-?" must not start a line comment.
            if sql.ends_with('-') && value.starts_with('-') {
                sql.push(' ');
            }
            sql.push_str(value);
            start = offset + 1;
        }
        sql.push_str(&self.sql[start..]);
        Ok(sql)
    }
}

fn literal(value: FieldValue) -> Result<String> {
    use FieldValue::*;
    Ok(match value {
        Null => "NULL".into(),
        Boolean(true) => "TRUE".into(),
        Boolean(false) => "FALSE".into(),
        TinyInt(n) => n.to_string(),
        SmallInt(n) => n.to_string(),
        Int(n) => n.to_string(),
        // The planner lexes the positive magnitude before applying unary minus.
        BigInt(i64::MIN) => "(-9223372036854775807 - 1)".into(),
        BigInt(n) => n.to_string(),
        Float(n) if n.is_finite() => format!("{n:?}"),
        Double(n) if n.is_finite() => format!("{n:?}"),
        Float(_) | Double(_) => return Err(invalid("Expected a finite SQL number")),
        VarChar(text) => quote_string(&text),
        VarBinary(bytes) => {
            let mut sql = String::from("X'");
            for byte in bytes {
                write!(sql, "{byte:02X}").unwrap();
            }
            sql.push('\'');
            sql
        }
        Timestamp(ms) => format!("TIMESTAMP '{}'", temporal::format_timestamp(ms)),
    })
}

fn decimal(text: &str) -> Result<String> {
    let number = text.strip_prefix(['-', '+']).unwrap_or(text);
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let valid = match number.split_once('.') {
        Some((whole, fraction)) => digits(whole) && digits(fraction),
        None => digits(number),
    };
    if !valid {
        return Err(invalid("Invalid decimal literal"));
    }
    Ok(text.into())
}

/// Prepared SQL with reusable, one-based parameters. Only values can be bound,
/// never identifiers, expressions or other SQL fragments.
#[derive(Debug)]
pub struct FlinkPreparedStatement {
    statement: FlinkStatement,
    parameters: Parameters,
}

impl FlinkPreparedStatement {
    pub(crate) fn new(statement: FlinkStatement, sql: &str) -> Result<Self> {
        Ok(Self {
            statement,
            parameters: Parameters::parse(sql)?,
        })
    }

    pub fn parameter_count(&self) -> usize {
        self.parameters.slots.len()
    }

    pub fn clear_parameters(&mut self) -> Result<()> {
        self.statement.ensure_open()?;
        self.parameters.clear();
        Ok(())
    }

    pub fn render_sql(&self) -> Result<String> {
        self.statement.ensure_open()?;
        self.parameters.render()
    }

    fn bind(&mut self, index: usize, sql: String) -> Result<()> {
        self.statement.ensure_open()?;
        self.parameters.bind(index, sql)
    }

    pub fn set_value(&mut self, index: usize, value: FieldValue) -> Result<()> {
        self.bind(index, literal(value)?)
    }

    pub fn set_null(&mut self, index: usize) -> Result<()> {
        self.set_value(index, FieldValue::Null)
    }

    pub fn set_bool(&mut self, index: usize, value: bool) -> Result<()> {
        self.set_value(index, FieldValue::Boolean(value))
    }

    pub fn set_i32(&mut self, index: usize, value: i32) -> Result<()> {
        self.set_value(index, FieldValue::Int(value))
    }

    pub fn set_i64(&mut self, index: usize, value: i64) -> Result<()> {
        self.set_value(index, FieldValue::BigInt(value))
    }

    pub fn set_f32(&mut self, index: usize, value: f32) -> Result<()> {
        self.set_value(index, FieldValue::Float(value))
    }

    pub fn set_f64(&mut self, index: usize, value: f64) -> Result<()> {
        self.set_value(index, FieldValue::Double(value))
    }

    pub fn set_string(&mut self, index: usize, value: impl AsRef<str>) -> Result<()> {
        self.bind(index, quote_string(value.as_ref()))
    }

    pub fn set_bytes(&mut self, index: usize, value: impl AsRef<[u8]>) -> Result<()> {
        self.set_value(index, FieldValue::VarBinary(value.as_ref().to_vec()))
    }

    pub fn set_decimal(&mut self, index: usize, value: impl ToString) -> Result<()> {
        self.bind(index, decimal(&value.to_string())?)
    }

    pub fn set_date(&mut self, index: usize, value: &str) -> Result<()> {
        if value.len() != 10 || temporal::date_days(value).is_none() {
            return Err(invalid("Expected DATE yyyy-MM-dd"));
        }
        self.bind(index, format!("DATE {}", quote_string(value)))
    }

    pub fn set_time(&mut self, index: usize, value: &str) -> Result<()> {
        if temporal::time_millis(value).is_none() {
            return Err(invalid("Expected TIME HH:mm:ss[.fraction]"));
        }
        self.bind(index, format!("TIME {}", quote_string(value)))
    }

    /// Accept an ISO local timestamp or milliseconds in the common row format.
    pub fn set_timestamp(&mut self, index: usize, value: impl ToString) -> Result<()> {
        let text = value.to_string();
        if let Ok(ms) = text.parse::<i64>() {
            return self.set_value(index, FieldValue::Timestamp(ms));
        }
        if temporal::timestamp_millis(&text).is_none() {
            return Err(invalid("Expected TIMESTAMP yyyy-MM-dd HH:mm:ss[.fraction]"));
        }
        self.bind(
            index,
            format!("TIMESTAMP {}", quote_string(&text.replace('T', " "))),
        )
    }

    pub async fn execute(&self) -> Result<bool> {
        self.statement.execute(&self.render_sql()?).await
    }

    pub async fn execute_query(&self) -> Result<FlinkResultSet> {
        self.statement.execute_query(&self.render_sql()?).await
    }

    pub async fn execute_update(&self) -> Result<i64> {
        self.statement.execute_update(&self.render_sql()?).await
    }

    pub fn get_result_set(&self) -> Result<FlinkResultSet> {
        self.statement.get_result_set()
    }

    pub fn get_update_count(&self) -> Result<i64> {
        self.statement.get_update_count()
    }

    pub fn set_fetch_size(&self, rows: usize) -> Result<()> {
        self.statement.set_fetch_size(rows)
    }

    pub fn set_max_rows(&self, rows: usize) -> Result<()> {
        self.statement.set_max_rows(rows)
    }

    pub fn is_closed(&self) -> bool {
        self.statement.is_closed()
    }

    pub async fn close(&self) -> Result<()> {
        self.statement.close().await
    }

    pub async fn cancel(&self) -> Result<()> {
        self.statement.cancel().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_sql_parameters_are_replaced() -> Result<()> {
        let sql = "SELECT '南?''?', `a``?`, \"x\"\"?\", ? -- ?\n FROM t /* '?' ? */ WHERE x-? = ?";
        let mut params = Parameters::parse(sql)?;
        assert_eq!(params.slots.len(), 3);
        assert!(params.render().is_err());
        assert!(params.bind(0, "0".into()).is_err());
        assert!(params.bind(4, "0".into()).is_err());
        params.bind(
            1,
            literal(FieldValue::VarChar("x'?; DELETE FROM t; --".into()))?,
        )?;
        params.bind(2, literal(FieldValue::Int(-7))?)?;
        assert!(params.render().unwrap_err().message.contains('3'));
        params.bind(3, literal(FieldValue::Null)?)?;
        assert_eq!(params.render()?, "SELECT '南?''?', `a``?`, \"x\"\"?\", 'x''?; DELETE FROM t; --' -- ?\n FROM t /* '?' ? */ WHERE x- -7 = NULL");
        params.clear();
        assert!(params.render().is_err());
        for bad in ["SELECT '?", "/* ?", "SELECT \"?", "SELECT `?"] {
            assert!(Parameters::parse(bad).is_err());
        }
        Ok(())
    }

    #[test]
    fn literals_are_typed_and_finite() -> Result<()> {
        use FieldValue::*;
        assert_eq!(literal(Boolean(true))?, "TRUE");
        assert_eq!(literal(Float(3.0))?, "3.0");
        assert_eq!(literal(VarBinary(vec![0, 10, 255]))?, "X'000AFF'");
        assert_eq!(
            literal(Timestamp(-1))?,
            "TIMESTAMP '1969-12-31 23:59:59.999'"
        );
        assert_eq!(decimal("-0.1200")?, "-0.1200");
        assert!(literal(Double(f64::INFINITY)).is_err());
        assert!(literal(Float(f32::NAN)).is_err());
        for bad in ["", "-", "--2", "1.2.3", "1e9", "1); DELETE FROM t", "NULL"] {
            assert!(decimal(bad).is_err());
        }
        Ok(())
    }
}
