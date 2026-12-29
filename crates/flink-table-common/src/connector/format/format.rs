use crate::ChangelogMode;

pub trait Format: Send + Sync {
    fn changelog_mode(&self) -> ChangelogMode;
}
