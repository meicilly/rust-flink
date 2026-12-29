use crate::RowKind;
use rh_common_error::{ErrorCode, Result, RhError};

/// A non-empty set in Flink's canonical row-kind order.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChangelogMode(Vec<RowKind>);

impl ChangelogMode {
    pub fn insert_only() -> Self {
        Self(vec![RowKind::Insert])
    }

    pub fn upsert() -> Self {
        Self(vec![RowKind::Insert, RowKind::UpdateAfter, RowKind::Delete])
    }

    pub fn all() -> Self {
        Self(vec![
            RowKind::Insert,
            RowKind::UpdateBefore,
            RowKind::UpdateAfter,
            RowKind::Delete,
        ])
    }

    pub fn kinds(&self) -> &[RowKind] {
        &self.0
    }

    pub fn contains(&self, kind: &RowKind) -> bool {
        self.0.contains(kind)
    }

    pub fn contains_only(&self, kind: &RowKind) -> bool {
        self.0.len() == 1 && self.contains(kind)
    }

    pub fn new_builder() -> ChangelogModeBuilder {
        ChangelogModeBuilder::default()
    }
}

#[derive(Debug, Default)]
pub struct ChangelogModeBuilder {
    kinds: Vec<RowKind>,
}

impl ChangelogModeBuilder {
    pub fn add_contained_kind(&mut self, kind: RowKind) -> &mut Self {
        if !self.kinds.contains(&kind) {
            self.kinds.push(kind);
        }
        self
    }

    pub fn build(&self) -> Result<ChangelogMode> {
        if self.kinds.is_empty() {
            return Err(RhError::new(
                ErrorCode::Config,
                "a changelog mode requires at least one row kind",
            ));
        }
        let mut kinds = self.kinds.clone();
        kinds.sort_unstable_by_key(|kind| *kind as u8);
        Ok(ChangelogMode(kinds))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_non_empty_modes() -> Result<()> {
        use RowKind::*;
        assert!(ChangelogMode::insert_only().contains_only(&Insert));
        assert!(!ChangelogMode::upsert().contains(&UpdateBefore));
        assert_eq!(
            ChangelogMode::all().kinds(),
            &[Insert, UpdateBefore, UpdateAfter, Delete]
        );
        let mut builder = ChangelogMode::new_builder();
        assert_eq!(builder.build().unwrap_err().code, ErrorCode::Config);
        let mode = builder
            .add_contained_kind(Delete)
            .add_contained_kind(Insert)
            .add_contained_kind(Delete)
            .add_contained_kind(UpdateAfter)
            .build()?;
        assert_eq!(mode, ChangelogMode::upsert());
        Ok(())
    }
}
