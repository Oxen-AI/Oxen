use serde::{Deserialize, Serialize};
use std::hash::{Hash, Hasher};
use utoipa::ToSchema;

use crate::model::EntryDataType;

#[derive(Deserialize, Serialize, Debug, PartialEq, Eq, Clone, ToSchema)]
pub enum StagedEntryStatus {
    Added,
    Modified,
    Removed,
    Unmodified,
}

#[derive(Deserialize, Serialize, Debug, Clone)]
pub struct StagedEntry {
    pub hash: String,
    pub status: StagedEntryStatus,
    /// What the staged file node records about the file's content, absent for an entry no staged
    /// node backs.
    #[serde(skip)]
    pub(crate) content: Option<StagedContent>,
}

/// The size and type a staged file node records for its file: for an addition or edit, the content
/// staged, and for a removal, the content removed. A data frame edited through its index is the
/// exception: until a commit exports the edits, its node keeps the size and type of the file before
/// them.
#[derive(Debug, Clone)]
pub(crate) struct StagedContent {
    pub(crate) num_bytes: u64,
    pub(crate) data_type: EntryDataType,
    pub(crate) mime_type: String,
}

impl StagedEntry {
    pub fn empty_status(status: StagedEntryStatus) -> StagedEntry {
        StagedEntry {
            hash: String::from(""),
            status,
            content: None,
        }
    }
}

impl Hash for StagedEntry {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash.hash(state);
    }
}
