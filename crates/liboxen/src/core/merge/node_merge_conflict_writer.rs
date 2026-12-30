use std::path::{Path, PathBuf};

use crate::core::db;
use crate::core::db::key_val::kv_db::write_synced;
use crate::core::merge;
use crate::core::merge::node_merge_conflict_db_reader::RESOLVED_KEY_PREFIX;
use crate::error::OxenError;
use crate::model::{Commit, LocalRepository, merge_conflict::NodeMergeConflict};
use crate::util::fs::sync_filesystem;

use rocksdb::{DB, IteratorMode, WriteBatch};

/// Creates the DB object then calls write_conflicts_to_disk
pub fn write_conflicts_to_db(
    repo: &LocalRepository,
    merge_commit: &Commit,
    base_commit: &Commit,
    conflicts: &[NodeMergeConflict],
) -> Result<(), OxenError> {
    let db_path = merge::db_path(repo);
    let opts = db::key_val::opts::default();
    let db = DB::open(&opts, dunce::simplified(&db_path))?;

    write_conflicts_to_disk(repo, &db, merge_commit, base_commit, conflicts)
}

/// Writes merge conflicts to database, and write merge commit and head commit to disk
pub fn write_conflicts_to_disk(
    repo: &LocalRepository,
    db: &DB,
    merge_commit: &Commit,
    base_commit: &Commit,
    conflicts: &[NodeMergeConflict],
) -> Result<(), OxenError> {
    let mut batch = WriteBatch::default();
    // An earlier merge committed by an older version can have left its conflicts
    for item in db.iterator(IteratorMode::Start) {
        batch.delete(item?.0);
    }

    for conflict in conflicts {
        let (_, base_path) = &conflict.base_entry;
        log::debug!("writing conflict to db: {base_path:?}");
        let key = base_path.to_string_lossy();
        batch.put(key.as_bytes(), serde_json::to_string(conflict)?);
    }
    write_synced(db, batch)?;

    // Last, since this record is what says the merge has stopped on conflicts, and only after the
    // conflicts are synced, so that a power loss can't keep the record and lose one of them
    merge::write_merge_heads(repo, merge_commit, base_commit)
}

/// Mark each conflict at `paths` resolved, in one synced write, so every resolution is durable when
/// this returns. A path without an unresolved conflict is skipped.
pub(crate) fn mark_conflicts_as_resolved_in_db(
    repo: &LocalRepository,
    paths: &[PathBuf],
) -> Result<(), OxenError> {
    if paths.is_empty() {
        return Ok(());
    }
    let db_path = merge::db_path(repo);
    let db = DB::open(&db::key_val::opts::default(), dunce::simplified(&db_path))?;
    let mut batch = WriteBatch::default();
    for path in paths {
        let path = path.to_string_lossy();
        if let Some(conflict) = db.get(path.as_bytes())? {
            batch.put([&[RESOLVED_KEY_PREFIX], path.as_bytes()].concat(), conflict);
            batch.delete(path.as_bytes());
        }
    }
    write_synced(&db, batch)
}

/// Mark each resolved conflict of the merge in progress at or under one of `paths` unresolved
/// again, durably by the time this returns. Call before unstaging those paths, so that not even a
/// power loss leaves a conflict resolved without its resolution.
pub(crate) fn reopen_conflicts_in_db(
    repo: &LocalRepository,
    paths: &[PathBuf],
) -> Result<(), OxenError> {
    if !merge::has_merge_head(repo) {
        return Ok(());
    }
    let db_path = merge::db_path(repo);
    let db = DB::open(&db::key_val::opts::default(), dunce::simplified(&db_path))?;
    let mut batch = WriteBatch::default();
    // Every resolved conflict's key sorts before any path's
    for item in db.iterator(IteratorMode::Start) {
        let (key, conflict) = item?;
        let Some((&RESOLVED_KEY_PREFIX, conflict_path)) = key.split_first() else {
            break;
        };
        let path = Path::new(str::from_utf8(conflict_path)?);
        if paths.iter().any(|unstaged| path.starts_with(unstaged)) {
            batch.put(conflict_path, conflict);
            batch.delete(&key);
        }
    }
    write_synced(&db, batch)?;
    sync_filesystem(&db_path)
}
