//! UTF-8 CSV messages. A message is a self-contained document, so a configured
//! header appears once per message, even when it contains several records.

use crate::{config, invalid, DeserializationSchema, SerializationSchema};
use rh_common_error::{Result, RhError};

/// A null field is distinct from an empty string or a quoted null literal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvRecord {
    pub fields: Vec<Option<String>>,
}

impl CsvRecord {
    pub fn new(fields: Vec<Option<String>>) -> Self {
        Self { fields }
    }
}

impl<S: Into<String>> From<Vec<S>> for CsvRecord {
    fn from(fields: Vec<S>) -> Self {
        Self::new(fields.into_iter().map(|s| Some(s.into())).collect())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvOptions {
    pub delimiter: char,
    pub quote: char,
    /// Inside quotes, escape the following character. Doubled quotes are
    /// always accepted. With no escape configured, writers double quotes.
    pub escape: Option<char>,
    /// If set, emit and verify this exact sequence of column names.
    pub header: Option<Vec<String>>,
    /// The writer always terminates each record. Readers also accept a final
    /// unterminated record and either LF or CRLF in the newline dialects.
    pub line_delimiter: String,
    /// Only unquoted occurrences represent null. None disables nulls.
    pub null_literal: Option<String>,
}

impl Default for CsvOptions {
    fn default() -> Self {
        Self {
            delimiter: ',',
            quote: '"',
            escape: None,
            header: None,
            line_delimiter: "\r\n".into(),
            null_literal: None,
        }
    }
}

impl CsvOptions {
    fn requires_quotes(&self, text: &str) -> bool {
        let end = self.line_delimiter.as_str();
        text.contains([self.delimiter, self.quote, '\r', '\n'])
            || text.contains(end)
            // A suffix can overlap a repeated terminator, e.g. "a|" + "||".
            || end.char_indices().skip(1).any(|(i, _)| {
                text.ends_with(&end[..i]) && end.starts_with(&end[i..])
            })
    }

    fn validate(&self) -> Result<()> {
        let reserved = [self.delimiter, self.quote, '\r', '\n'];
        if self.delimiter == self.quote
            || ['\r', '\n'].contains(&self.delimiter)
            || ['\r', '\n'].contains(&self.quote)
            || self.escape.is_some_and(|e| reserved.contains(&e))
        {
            return Err(config(
                "CSV delimiter, quote, escape and newlines must be distinct",
            ));
        }
        if self.line_delimiter.is_empty()
            || (!matches!(self.line_delimiter.as_str(), "\r" | "\n" | "\r\n")
                && self.line_delimiter.contains(reserved))
        {
            return Err(config("invalid or ambiguous CSV line delimiter"));
        }
        if self
            .null_literal
            .as_ref()
            .is_some_and(|s| self.requires_quotes(s))
        {
            return Err(config(
                "CSV null literal must be representable without quotes",
            ));
        }
        if self.header.as_ref().is_some_and(Vec::is_empty) {
            return Err(config("CSV header must have at least one column"));
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone)]
pub struct CsvFormat {
    options: CsvOptions,
}

fn malformed(reason: &str) -> RhError {
    invalid("CSV", reason)
}

impl CsvFormat {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_options(options: CsvOptions) -> Result<Self> {
        options.validate()?;
        Ok(Self { options })
    }

    /// Serialize a document with one optional header and a consistent row width.
    pub fn serialize_records(&self, records: &[CsvRecord]) -> Result<Vec<u8>> {
        let mut out = String::new();
        let mut width = None;
        if let Some(names) = &self.options.header {
            width = Some(names.len());
            self.write_row(&mut out, names.iter().map(|s| Some(s.as_str())))?;
        }
        for record in records {
            let count = record.fields.len();
            if count == 0 || *width.get_or_insert(count) != count {
                return Err(malformed("empty record or inconsistent field count"));
            }
            self.write_row(&mut out, record.fields.iter().map(Option::as_deref))?;
        }
        Ok(out.into_bytes())
    }

    fn write_row<'a>(
        &self,
        out: &mut String,
        fields: impl Iterator<Item = Option<&'a str>>,
    ) -> Result<()> {
        let opts = &self.options;
        for (index, field) in fields.enumerate() {
            if index != 0 {
                out.push(opts.delimiter);
            }
            let Some(text) = field else {
                let literal = opts
                    .null_literal
                    .as_deref()
                    .ok_or_else(|| malformed("null field without a configured null literal"))?;
                out.push_str(literal);
                continue;
            };
            if !opts.requires_quotes(text) && opts.null_literal.as_deref() != Some(text) {
                out.push_str(text);
                continue;
            }
            out.push(opts.quote);
            for c in text.chars() {
                if c == opts.quote || Some(c) == opts.escape {
                    out.push(opts.escape.unwrap_or(opts.quote));
                }
                out.push(c);
            }
            out.push(opts.quote);
        }
        out.push_str(&opts.line_delimiter);
        Ok(())
    }

    fn data_rows<'a>(&self, message: &'a [u8]) -> Result<(&'a str, Option<usize>)> {
        let mut input = std::str::from_utf8(message).map_err(|e| invalid("CSV", e))?;
        if let Some(names) = &self.options.header {
            if input.is_empty() {
                return Err(malformed("missing header"));
            }
            let header = self.read_row(&mut input, true)?;
            if !header.fields.iter().flatten().eq(names) {
                return Err(malformed("unexpected header"));
            }
        }
        Ok((input, self.options.header.as_ref().map(Vec::len)))
    }

    /// Parse complete records without splitting quoted fields on newlines.
    pub fn deserialize_records(&self, message: &[u8]) -> Result<Vec<CsvRecord>> {
        let (mut input, mut width) = self.data_rows(message)?;
        let mut records = Vec::new();
        while !input.is_empty() {
            let row = self.read_row(&mut input, false)?;
            let count = row.fields.len();
            if *width.get_or_insert(count) != count {
                return Err(malformed("inconsistent field count"));
            }
            records.push(row);
        }
        Ok(records)
    }

    fn read_row(&self, input: &mut &str, header: bool) -> Result<CsvRecord> {
        let opts = &self.options;
        let mut fields = Vec::new();
        loop {
            if let Some(rest) = input.strip_prefix(opts.quote) {
                *input = rest;
                fields.push(Some(self.quoted_field(input)?));
            } else {
                let end = input
                    .char_indices()
                    .find(|&(i, c)| {
                        [opts.delimiter, opts.quote, '\r', '\n'].contains(&c)
                            || input[i..].starts_with(&opts.line_delimiter)
                    })
                    .map_or(input.len(), |(i, _)| i);
                let (text, rest) = input.split_at(end);
                *input = rest;
                fields.push(
                    (header || opts.null_literal.as_deref() != Some(text)).then(|| text.to_owned()),
                );
            }
            if let Some(rest) = input.strip_prefix(opts.delimiter) {
                *input = rest;
                continue;
            }
            if input.is_empty() {
                break;
            }
            let rest = match opts.line_delimiter.as_str() {
                "\r\n" | "\n" => input
                    .strip_prefix("\r\n")
                    .or_else(|| input.strip_prefix('\n')),
                terminator => input.strip_prefix(terminator),
            };
            *input =
                rest.ok_or_else(|| malformed("expected delimiter or record end after field"))?;
            break;
        }
        Ok(CsvRecord::new(fields))
    }

    fn quoted_field(&self, input: &mut &str) -> Result<String> {
        let opts = &self.options;
        let mut text = String::new();
        let mut chars = input.chars();
        while let Some(c) = chars.next() {
            if Some(c) == opts.escape {
                text.push(chars.next().ok_or_else(|| malformed("dangling escape"))?);
            } else if c == opts.quote {
                if !chars.as_str().starts_with(opts.quote) {
                    *input = chars.as_str();
                    return Ok(text);
                }
                chars.next();
                text.push(c);
            } else {
                text.push(c);
            }
        }
        Err(malformed("unterminated quoted field"))
    }
}

impl DeserializationSchema<CsvRecord> for CsvFormat {
    fn deserialize(&self, message: &[u8]) -> Result<CsvRecord> {
        let (mut input, width) = self.data_rows(message)?;
        if input.is_empty() {
            return Err(malformed("expected exactly one data record"));
        }
        let row = self.read_row(&mut input, false)?;
        if !input.is_empty() {
            return Err(malformed("expected exactly one data record"));
        }
        if width.is_some_and(|count| count != row.fields.len()) {
            return Err(malformed("inconsistent field count"));
        }
        Ok(row)
    }
}

impl SerializationSchema<CsvRecord> for CsvFormat {
    fn serialize(&self, element: &CsvRecord) -> Result<Vec<u8>> {
        self.serialize_records(std::slice::from_ref(element))
    }
}

#[cfg(test)]
mod tests;
