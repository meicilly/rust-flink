use super::standard;
use crate::{
    canonical_json, cell, code, invalid, ConnectorFormatDocGenerator, ConnectorFormatIndex, Result,
};
use rh_common_config::Configuration;
use serde::{Deserialize, Serialize};
use std::{fmt::Write, path::Path};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigOptionType {
    String,
    Bool,
    U16,
    U32,
    U64,
    Usize,
    I32,
    Float,
    MemorySize,
    Duration,
    Char,
    Json,
}

impl ConfigOptionType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Bool => "bool",
            Self::U16 => "u16",
            Self::U32 => "u32",
            Self::U64 => "u64",
            Self::Usize => "usize",
            Self::I32 => "i32",
            Self::Float => "float",
            Self::MemorySize => "memory_size",
            Self::Duration => "duration",
            Self::Char => "char",
            Self::Json => "json",
        }
    }
}

/// A missing default differs from an empty string. Alias order is significant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigOptionMeta {
    pub key: String,
    pub option_type: ConfigOptionType,
    pub default_value: Option<String>,
    pub description: String,
    pub aliases: Vec<String>,
    pub required: bool,
    pub forward: bool,
}

impl ConfigOptionMeta {
    pub fn new(
        key: impl Into<String>,
        option_type: ConfigOptionType,
        default: Option<&str>,
        description: &str,
    ) -> Self {
        Self {
            key: key.into(),
            option_type,
            default_value: default.map(str::to_owned),
            description: description.into(),
            aliases: Vec::new(),
            required: false,
            forward: false,
        }
    }

    pub fn aliases(mut self, keys: &[&str]) -> Self {
        self.aliases = keys.iter().map(|s| s.to_string()).collect();
        self
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.key.as_str()).chain(self.aliases.iter().map(String::as_str))
    }

    fn validate(&self, config: &Configuration, key: &str, check_default: bool) -> Result<()> {
        use ConfigOptionType::*;
        let Some(value) = config.get_string(key) else {
            return Ok(());
        };
        let valid = match self.option_type {
            Bool => config.get_bool(key)?.is_some(),
            U16 => config
                .get_u64(key)?
                .is_some_and(|n| u16::try_from(n).is_ok()),
            U32 => config
                .get_u64(key)?
                .is_some_and(|n| u32::try_from(n).is_ok()),
            U64 => config.get_u64(key)?.is_some(),
            Usize => config.get_usize(key)?.is_some(),
            I32 => value.parse::<i32>().is_ok(),
            Float => value.parse::<f64>().is_ok_and(f64::is_finite),
            Char => value.chars().count() == 1,
            Json => serde_json::from_str::<serde_json::Value>(value).is_ok(),
            MemorySize | Duration | String => true,
        };
        if !valid {
            return Err(invalid(format!(
                "expected {} for {key}",
                self.option_type.as_str()
            )));
        }
        if check_default {
            if let Some(expected) = &self.default_value {
                if value != expected {
                    return Err(invalid(format!(
                        "{key} has default {expected:?}, found {value:?}"
                    )));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigOptionSection {
    pub name: String,
    pub description: String,
    pub options: Vec<ConfigOptionMeta>,
}

impl ConfigOptionSection {
    pub fn new(name: &str, description: &str, mut options: Vec<ConfigOptionMeta>) -> Self {
        options.sort_by(|a, b| a.key.cmp(&b.key));
        Self {
            name: name.into(),
            description: description.into(),
            options,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigOptionsDocGenerator {
    pub sections: Vec<ConfigOptionSection>,
}

impl ConfigOptionsDocGenerator {
    /// Discover the standard sections from the linked libraries.
    pub fn new() -> Result<Self> {
        Ok(Self::from_index(
            &ConnectorFormatDocGenerator::new().build_index()?,
        ))
    }

    /// Use one snapshot of the factory registry for both generated documents.
    pub fn from_index(index: &ConnectorFormatIndex) -> Self {
        let mut sections = standard::sections();
        for connector in &index.connectors {
            if !connector.options.is_empty() {
                sections.push(ConfigOptionSection::new(
                    &format!("connector.{}", connector.identifier),
                    &format!("SQL WITH options for `connector = '{}'`. Keys are local to this connector.", connector.identifier),
                    connector.options.clone(),
                ));
            }
        }
        for format in &index.formats {
            let mut options = format.options.clone();
            for option in &mut options {
                option.key = format!("{}.{}", format.identifier, option.key);
                for alias in &mut option.aliases {
                    *alias = format!("{}.{alias}", format.identifier);
                }
            }
            sections.push(ConfigOptionSection::new(
                &format!("format.{}", format.identifier),
                "SQL WITH keys for `format`. For `value.format`, prefix each key with `value.`.",
                options,
            ));
        }
        sections.sort_by(|a, b| a.name.cmp(&b.name));
        Self { sections }
    }

    fn sorted(&self) -> Self {
        let mut result = self.clone();
        result.sections.sort_by(|a, b| a.name.cmp(&b.name));
        for section in &mut result.sections {
            section.options.sort_by(|a, b| a.key.cmp(&b.key));
        }
        result
    }

    pub fn to_json(&self) -> Result<String> {
        canonical_json(&self.sorted())
    }

    pub fn to_markdown(&self) -> String {
        let mut out = String::from("# Configuration options\n");
        for section in self.sorted().sections {
            writeln!(
                out,
                "\n## {}\n\n{}\n",
                cell(&section.name),
                cell(&section.description)
            )
            .unwrap();
            out.push_str("| Key | Default | Type | Description |\n| --- | --- | --- | --- |\n");
            for opt in section.options {
                let default = opt
                    .default_value
                    .as_deref()
                    .map(code)
                    .unwrap_or_else(|| "(none)".into());
                let required = if opt.required { "**Required.** " } else { "" };
                let mut description = cell(&opt.description);
                if !opt.aliases.is_empty() {
                    let aliases = opt.aliases.iter().map(|k| code(k)).collect::<Vec<_>>();
                    write!(description, " Aliases include {}.", aliases.join(", ")).unwrap();
                }
                if opt.forward {
                    description.push_str(" Forwarded by the factory.");
                }
                writeln!(
                    out,
                    "| {} | {} | {} | {required}{description} |",
                    code(&opt.key),
                    default,
                    opt.option_type.as_str()
                )
                .unwrap();
            }
        }
        out
    }

    /// Parse a partial TOML example with the production loader and exercise
    /// typed getters for the documented settings. Missing values stay absent.
    /// Component-specific constraints are left to the consuming component.
    pub fn validate_sample(&self, input: &str) -> Result<Configuration> {
        self.validate(input, false)
    }

    /// Check explicit values against documented defaults. Settings without
    /// a fixed default and omitted settings impose no equality constraint.
    pub fn validate_defaults(&self, input: &str) -> Result<()> {
        self.validate(input, true).map(|_| ())
    }

    fn validate(&self, input: &str, check_default: bool) -> Result<Configuration> {
        let config = Configuration::from_toml(input)?;
        for section in &self.sections {
            if matches!(section.name.as_str(), "memory" | "state")
                || section.name.starts_with("connector.")
            {
                continue;
            }
            for option in &section.options {
                for key in option.keys() {
                    option.validate(&config, key, check_default)?;
                }
            }
        }
        Ok(config)
    }

    /// Compare a section with keys discovered in a source file, Markdown
    /// document or directory. Return the missing canonical keys in order.
    pub fn missing_keys(&self, section: &str, path: &Path) -> Result<Vec<String>> {
        let group = self
            .sections
            .iter()
            .find(|s| s.name == section)
            .ok_or_else(|| invalid(format!("unknown section {section}")))?;
        let found = super::scan_config_keys(path)?;
        let mut missing: Vec<_> = group
            .options
            .iter()
            .filter(|option| !found.contains(&option.key))
            .map(|option| option.key.clone())
            .collect();
        missing.sort();
        Ok(missing)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialization_sorts_and_escapes_without_changing_values() -> Result<()> {
        let mut generator = ConfigOptionsDocGenerator::new()?;
        let json = generator.to_json()?;
        let markdown = generator.to_markdown();
        assert!(markdown.contains(r"`\r\n`"));
        assert!(markdown.contains("`csv.null-literal` | `\"\"`"));
        assert!(markdown.contains("`csv.escape-character` | (none)"));
        generator.sections.reverse();
        for section in &mut generator.sections {
            section.options.reverse();
        }
        assert_eq!(markdown, generator.to_markdown());
        assert_eq!(json, generator.to_json()?);
        let copy: ConfigOptionsDocGenerator = serde_json::from_str(&json).unwrap();
        assert_eq!(json, copy.to_json()?);
        assert_eq!(code("a|b\nc"), r"`a\|b\nc`");
        Ok(())
    }

    #[test]
    fn partial_examples_distinguish_overrides_from_bad_types() -> Result<()> {
        let generator = ConfigOptionsDocGenerator::new()?;
        let config = generator.validate_sample("[cluster]\nserve = true")?;
        assert_eq!(config.get_bool("cluster.serve")?, Some(true));
        assert_eq!(config.get_u64("heartbeat.timeout")?, None);
        assert!(generator
            .validate_defaults("[cluster]\nserve = true")
            .is_err());
        for bad in [
            "[unclosed",
            "heartbeat.timeout = -1",
            "rest.port = 65536",
            "cluster.serve = 1",
            "'a.b'=1\n[a]\nb=2",
        ] {
            assert!(generator.validate_sample(bad).is_err(), "{bad}");
        }
        Ok(())
    }
}
