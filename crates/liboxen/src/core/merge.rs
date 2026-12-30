use crate::constants::{MERGE_DIR, MERGE_HEAD_FILE, MERGE_IN_PROGRESS_FILE, ORIG_HEAD_FILE};
use crate::error::OxenError;
use crate::model::{Commit, LocalRepository};
use crate::util;
use crate::util::fs::AtomicFile;

pub mod entry_merge_conflict_db_reader;
pub mod entry_merge_conflict_reader;
pub mod entry_merge_conflict_writer;
pub mod node_merge_conflict_db_reader;
pub mod node_merge_conflict_reader;
pub mod node_merge_conflict_writer;

use std::path::{Path, PathBuf};

pub fn db_path(repo: &LocalRepository) -> PathBuf {
    util::fs::oxen_hidden_dir(&repo.path).join(Path::new(MERGE_DIR))
}

/// Records an unfinished merge's two parents, so the next `oxen commit` makes the merge commit.
pub(crate) fn write_merge_heads(
    repo: &LocalRepository,
    merge_commit: &Commit,
    base_commit: &Commit,
) -> Result<(), OxenError> {
    // MERGE_HEAD goes last, since its presence is what marks a merge in progress. Writing ORIG_HEAD
    // first also makes the staged entries and conflicts synced before this durable: it syncs the
    // directory their databases are in, and on macOS drains the drive's cache.
    let hidden_dir = util::fs::oxen_hidden_dir(&repo.path);
    AtomicFile::new(hidden_dir.join(ORIG_HEAD_FILE)).write(base_commit.id.as_bytes())?;
    AtomicFile::new(hidden_dir.join(MERGE_HEAD_FILE)).write(merge_commit.id.as_bytes())
}

/// Whether a merge that stopped on conflicts is waiting for the commit that finishes it.
pub(crate) fn has_merge_head(repo: &LocalRepository) -> bool {
    util::fs::oxen_hidden_dir(&repo.path)
        .join(MERGE_HEAD_FILE)
        .exists()
}

/// The ids of the base and merge commits of the merge waiting to be finished, or `None` when there
/// is none.
pub(crate) fn read_merge_heads(
    repo: &LocalRepository,
) -> Result<Option<(String, String)>, OxenError> {
    if !has_merge_head(repo) {
        return Ok(None);
    }
    let hidden_dir = util::fs::oxen_hidden_dir(&repo.path);
    let base_id = util::fs::read_from_path(hidden_dir.join(ORIG_HEAD_FILE))?;
    let merge_id = util::fs::read_from_path(hidden_dir.join(MERGE_HEAD_FILE))?;
    Ok(Some((
        base_id.trim().to_string(),
        merge_id.trim().to_string(),
    )))
}

/// Removes the record [`write_merge_heads`] makes and the marker for resuming the merge, if there
/// are any, since the merge has finished or been abandoned.
pub(crate) fn clear_merge_record(repo: &LocalRepository) -> Result<(), OxenError> {
    let hidden_dir = util::fs::oxen_hidden_dir(&repo.path);
    for name in [MERGE_IN_PROGRESS_FILE, MERGE_HEAD_FILE, ORIG_HEAD_FILE] {
        let path = hidden_dir.join(name);
        if path.exists() {
            util::fs::remove_file(path)?;
        }
    }
    Ok(())
}
