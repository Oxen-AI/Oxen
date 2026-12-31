use std::fmt;

// use crate::model::diff::dir_diff::DirDiff;
use crate::constants::{MAX_TEXT_DIFF_BYTES, MAX_TEXT_DIFF_LINES};
use crate::model::diff::tabular_diff::TabularDiff;
use crate::model::diff::text_diff::TextDiff;

// ignoring because we likely won't have enough of these in memory to matter
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum DiffResult {
    Tabular(TabularDiff),
    Text(TextDiff),
    Undiffable(UndiffableFiles),
}

/// What a diff gives as the name of a file that was added or removed, on the side without it.
pub const MISSING_FILE_NAME: &str = "/dev/null";

/// Two files that differ but have no row or line diff. A missing one has no name.
#[derive(Debug, Clone)]
pub struct UndiffableFiles {
    pub filename1: Option<String>,
    pub filename2: Option<String>,
    pub reason: UndiffableReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UndiffableReason {
    /// At least one file is not text.
    Binary,
    /// At least one file is over the line diff's size limits.
    TooLarge,
    /// Comparing them failed with this error.
    Failed(String),
}

impl fmt::Display for UndiffableFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let filename1 = self.filename1.as_deref().unwrap_or(MISSING_FILE_NAME);
        let filename2 = self.filename2.as_deref().unwrap_or(MISSING_FILE_NAME);
        match &self.reason {
            UndiffableReason::Binary => {
                write!(f, "Binary files {filename1} and {filename2} differ")
            }
            UndiffableReason::TooLarge => write!(
                f,
                "Files {filename1} and {filename2} differ (too large to compare line by line: the \
                 limits are {} MiB and {MAX_TEXT_DIFF_LINES} lines)",
                MAX_TEXT_DIFF_BYTES / (1024 * 1024),
            ),
            UndiffableReason::Failed(error) => write!(
                f,
                "Files {filename1} and {filename2} differ (could not compare them: {error})"
            ),
        }
    }
}
