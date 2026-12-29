//! Structured architecture check report and violation types.

use std::fmt;

use serde::{Deserialize, Serialize};

/// A single architecture or naming rule violation detected in a workspace crate.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ArchitectureViolation {
    /// Stable rule identifier (e.g. `"R-DAG-01"`, `"R-NAME-02"`).
    pub rule_id: String,
    /// Workspace crate associated with the violation.
    pub crate_name: String,
    /// Human-readable diagnostic explaining what failed.
    pub detail: String,
}

impl ArchitectureViolation {
    /// Creates a new violation record.
    pub fn new(
        rule_id: impl Into<String>,
        crate_name: impl Into<String>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            rule_id: rule_id.into(),
            crate_name: crate_name.into(),
            detail: detail.into(),
        }
    }
}

impl fmt::Display for ArchitectureViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}: {}", self.rule_id, self.crate_name, self.detail)
    }
}

/// Aggregated report produced by running architecture and naming checks across a workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchitectureReport {
    /// Total number of workspace crates checked.
    pub checked_crates: usize,
    /// All detected violations in deterministic order.
    pub violations: Vec<ArchitectureViolation>,
}

impl ArchitectureReport {
    /// Builds a new report from the checked crate count and collected violations.
    pub fn new(checked_crates: usize, violations: Vec<ArchitectureViolation>) -> Self {
        Self {
            checked_crates,
            violations,
        }
    }

    /// Returns `true` when zero architecture or naming violations were found.
    pub fn is_ok(&self) -> bool {
        self.violations.is_empty()
    }

    /// Returns the total number of violations.
    pub fn violation_count(&self) -> usize {
        self.violations.len()
    }

    /// Returns all violations matching the specified `rule_id`.
    pub fn violations_for_rule<'a>(&'a self, rule_id: &str) -> Vec<&'a ArchitectureViolation> {
        self.violations
            .iter()
            .filter(|v| v.rule_id == rule_id)
            .collect()
    }

    /// Formats a human-readable summary of the architecture check results.
    pub fn summary(&self) -> String {
        if self.is_ok() {
            format!(
                "Architecture check PASSED: {} workspace crate(s) verified, 0 violations.",
                self.checked_crates
            )
        } else {
            let mut out = format!(
                "Architecture check FAILED: {} workspace crate(s) verified, {} violation(s):",
                self.checked_crates,
                self.violations.len()
            );
            for violation in &self.violations {
                out.push_str("\n  - ");
                out.push_str(&violation.to_string());
            }
            out
        }
    }
}

impl fmt::Display for ArchitectureReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.summary())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_summary_and_json_roundtrip_work_for_ok_and_failed_reports() {
        let ok_report = ArchitectureReport::new(51, vec![]);
        assert!(ok_report.is_ok());
        assert_eq!(ok_report.violation_count(), 0);
        assert!(ok_report.summary().contains("PASSED"));

        let failed = ArchitectureReport::new(
            51,
            vec![ArchitectureViolation::new(
                "R-DAG-02",
                "flink-core",
                "reverse dependency",
            )],
        );
        assert!(!failed.is_ok());
        assert_eq!(failed.violation_count(), 1);
        assert_eq!(failed.violations_for_rule("R-DAG-02").len(), 1);
        assert!(failed.violations_for_rule("R-DAG-01").is_empty());
        let text = failed.to_string();
        assert!(text.contains("FAILED"));
        assert!(text.contains("[R-DAG-02] flink-core: reverse dependency"));

        let json = serde_json::to_string(&failed).expect("serialize failed report");
        let parsed: ArchitectureReport =
            serde_json::from_str(&json).expect("deserialize failed report");
        assert_eq!(parsed, failed);
    }
}
