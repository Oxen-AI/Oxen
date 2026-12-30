//! Rebuild the workspace data frame tables that fail the fully-indexed check, so every staged table
//! a workspace commit exports is in the current index format.
//!
//! Releases before 0.52.0 tracked a staged edit in extra columns and kept a deleted row as a
//! tombstone, releases before 0.52.4 kept no row-order column, and an interrupted index can leave a
//! table short of its index columns too. Such a table at a path an editable workspace stages is
//! rebuilt from its own rows, keeping the staged edits. It is removed when no commit can export it:
//! its path isn't staged, its workspace directory holds no workspace config, or an upload replaced
//! the file it was built from and none of its rows were edited.
//!
//! Any other such table stays where it is and fails the run, so no staged edit is lost and a later
//! run tries it again: one that fails to rebuild, one with edited rows whose file was replaced, one
//! whose staged entry does not decode, and every one in a workspace that fails to load. A table
//! that cannot be read is left alone too, since it may be a current one. A read-only workspace's
//! tables are not looked at, since it stages nothing and re-indexing replaces them.
//!
//! Once a repository has no such table left, [`DONE_FILE`] records it, so nothing opens its tables
//! to check again. Current releases build a table in one transaction, so none leaves a new one.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

use futures::executor::block_on;

use super::{Direction, Migrate};

use crate::constants::TABLE_NAME;
use crate::core::db::data_frames::df_db::{self, with_db_closed, with_df_db_manager};
use crate::core::repo_locks::take_workspace_lock;
use crate::core::staged::staged_db_manager::{StagedDBManager, existing_staged_db_manager};
use crate::core::v_latest::index::CommitMerkleTree;
use crate::core::v_latest::workspaces::data_frames::{
    LEGACY_DIFF_STATUS_COL, db_parent, rebuild_preserving_rows,
};
use crate::error::OxenError;
use crate::model::merkle_tree::node::MerkleTreeNode;
use crate::model::{LocalRepository, MerkleHash, StagedEntryStatus, Workspace};
use crate::repositories::workspaces;
use crate::repositories::workspaces::data_frames::{
    IndexStatus, duckdb_path, index_sources_at, table_db_paths,
};
use crate::util;
use crate::util::fs::AtomicFile;

/// The file in a repository's `.oxen` directory recording that it has no unfinished table left.
const DONE_FILE: &str = "legacy_staged_tables_rebuilt";

pub struct RebuildLegacyStagedTablesMigration;

impl Migrate for RebuildLegacyStagedTablesMigration {
    fn name(&self) -> &'static str {
        "rebuild_legacy_staged_tables"
    }

    fn description(&self) -> &'static str {
        "Rebuilds workspace data frame tables left in an older format, keeping their staged edits, \
         and removes the ones no commit can export"
    }

    fn is_needed(&self, repo: &LocalRepository) -> Result<bool, OxenError> {
        if done_path(repo).exists() {
            return Ok(false);
        }
        let mut all_read = true;
        for workspace_dir in workspaces::list_dirs(repo)? {
            let tables = scan(&workspace_dir)?;
            if !tables.unfinished.is_empty() {
                return Ok(true);
            }
            all_read &= tables.all_read;
        }
        if all_read {
            record_done(repo)?;
        }
        Ok(false)
    }

    // The older format is not one to go back to, and a run up is needed or has nothing to do.
    fn is_applicable(&self, _: Direction, _repo: &LocalRepository) -> Result<bool, OxenError> {
        Ok(false)
    }

    fn up(&self, repo: LocalRepository) -> Result<(), OxenError> {
        let mut total = Settled::default();
        let mut all_read = true;
        for workspace_dir in workspaces::list_dirs(&repo)? {
            let tables = scan(&workspace_dir)?;
            all_read &= tables.all_read;
            if tables.unfinished.is_empty() {
                continue;
            }
            match workspaces::get_by_dir(&repo, &workspace_dir)
                .and_then(|workspace| settle(workspace.as_ref(), &tables.unfinished))
            {
                Ok(settled) => {
                    total.rebuilt += settled.rebuilt;
                    total.removed += settled.removed;
                    total.failures.extend(settled.failures);
                }
                Err(e) => total
                    .failures
                    .push(format!("{}: {e}", workspace_dir.display())),
            }
        }

        tracing::info!(
            oxen.repository_path = %repo.path.display(),
            oxen.rebuilt_count = total.rebuilt,
            oxen.removed_count = total.removed,
            oxen.failed_count = total.failures.len(),
            "Rebuilt the data frame tables left in an older format"
        );
        if !total.failures.is_empty() {
            return Err(OxenError::internal_error(format!(
                "rebuild_legacy_staged_tables left data frame tables in an older format where they \
                 are, since it could not rebuild or remove them. Fix each cause or delete the \
                 workspace's directory, then run the migration again:\n{}",
                total.failures.join("\n")
            )));
        }
        if all_read {
            record_done(&repo)?;
        }
        Ok(())
    }

    fn down(&self, _repo: LocalRepository) -> Result<(), OxenError> {
        Err(OxenError::internal_error(
            "rebuild_legacy_staged_tables cannot be reversed: the older table format is retired",
        ))
    }
}

fn done_path(repo: &LocalRepository) -> PathBuf {
    util::fs::oxen_hidden_dir(&repo.path).join(DONE_FILE)
}

fn record_done(repo: &LocalRepository) -> Result<(), OxenError> {
    AtomicFile::new(done_path(repo)).write(b"")
}

/// What [`scan`] found in one workspace directory.
struct Tables {
    unfinished: Vec<PathBuf>,
    /// Whether every table could be read, so `unfinished` leaves none out.
    all_read: bool,
}

/// The unfinished tables in `workspace_dir`, opening none when its workspace is read-only.
fn scan(workspace_dir: &Path) -> Result<Tables, OxenError> {
    let mut tables = Tables {
        unfinished: Vec::new(),
        all_read: true,
    };
    // A config that can't be read says nothing about the tables, so they are still looked at.
    if let Ok(Some(config)) = workspaces::read_config(workspace_dir)
        && !config.is_editable
    {
        return Ok(tables);
    }
    for db_path in table_db_paths(workspace_dir)? {
        match is_unfinished(&db_path) {
            Ok(true) => tables.unfinished.push(db_path),
            Ok(false) => {}
            Err(e) => {
                tracing::warn!(
                    file.path = %db_path.display(),
                    exception.message = %e,
                    "Skipped a data frame table that could not be read"
                );
                tables.all_read = false;
            }
        }
    }
    Ok(tables)
}

/// Whether the table in the DuckDB file at `db_path` fails the fully-indexed check.
fn is_unfinished(db_path: &Path) -> Result<bool, OxenError> {
    Ok(matches!(
        index_sources_at(db_path)?,
        ControlFlow::Break(IndexStatus::Unfinished)
    ))
}

/// How many tables were rebuilt and removed, and an error for each that was neither.
#[derive(Default)]
struct Settled {
    rebuilt: usize,
    removed: usize,
    failures: Vec<String>,
}

/// Rebuild or remove each of the tables `unfinished` lists, all of them `workspace`'s, or with no
/// workspace, a directory's that holds no workspace config. One that can be neither stays as it is.
fn settle(workspace: Option<&Workspace>, unfinished: &[PathBuf]) -> Result<Settled, OxenError> {
    // Edits to a data frame's table take the workspace's lock rather than the repository's.
    let _guard = workspace.map(|workspace| block_on(take_workspace_lock(workspace)));
    let staged = match workspace {
        Some(workspace) => Staged::read(workspace)?,
        None => None,
    };

    let mut settled = Settled::default();
    for db_path in unfinished {
        match settle_table(db_path, staged.as_ref()) {
            Ok(Outcome::Rebuilt) => settled.rebuilt += 1,
            Ok(Outcome::Removed) => settled.removed += 1,
            Ok(Outcome::Unchanged) => {}
            Err(e) => settled.failures.push(format!("{}: {e}", db_path.display())),
        }
    }
    Ok(settled)
}

enum Outcome {
    Rebuilt,
    Removed,
    /// An index built since the scan replaced the table.
    Unchanged,
}

/// Rebuild the unfinished table at `db_path` or remove it, where `staged` is what its workspace
/// stages.
fn settle_table(db_path: &Path, staged: Option<&Staged>) -> Result<Outcome, OxenError> {
    if !is_unfinished(db_path)? {
        return Ok(Outcome::Unchanged);
    }
    if let Some(staged) = staged
        && let Some(path) = staged.paths.get(db_path)
        && let Some(entry) = staged.db.read_staged_entry(path)?
        && entry.status != StagedEntryStatus::Removed
        && entry.node.is_file()
    {
        if staged.is_table_source(path, *entry.node.file()?.hash())? {
            rebuild_preserving_rows(staged.workspace, path)?;
            return Ok(Outcome::Rebuilt);
        }
        if may_have_edited_rows(db_path)? {
            return Err(OxenError::internal_error(format!(
                "{} is staged as a different file than its commit has, and this table may hold \
                 row edits to the earlier one",
                path.display()
            )));
        }
    }
    with_db_closed(db_path, || util::fs::remove_dir_all(db_parent(db_path)?))?;
    Ok(Outcome::Removed)
}

/// What a workspace stages, and where its commit's files are.
struct Staged<'a> {
    workspace: &'a Workspace,
    db: StagedDBManager,
    /// Each staged path, by where the table of a data frame at that path is.
    paths: HashMap<PathBuf, PathBuf>,
    dir_hashes: HashMap<PathBuf, MerkleHash>,
}

impl<'a> Staged<'a> {
    /// What `workspace` stages, or `None` when it has never staged anything.
    fn read(workspace: &'a Workspace) -> Result<Option<Self>, OxenError> {
        let Some(db) = existing_staged_db_manager(&workspace.workspace_repo)? else {
            return Ok(None);
        };
        let paths = db
            .read_staged_paths()?
            .into_iter()
            .map(|path| (duckdb_path(workspace, &path), path))
            .collect();
        let dir_hashes = CommitMerkleTree::dir_hashes(&workspace.base_repo, &workspace.commit)?;
        Ok(Some(Self {
            workspace,
            db,
            paths,
            dir_hashes,
        }))
    }

    /// Whether an unfinished table at `path`, where the file whose hash is `staged_hash` is staged,
    /// was built from that file. The releases that left these tables built them only from the
    /// commit's file, and a row edit staged that same file, so another file is one uploaded over
    /// it. A table where the commit has no file moved there with its data frame, whose old path is
    /// staged as removed.
    fn is_table_source(&self, path: &Path, staged_hash: MerkleHash) -> Result<bool, OxenError> {
        if let Some(committed_hash) = self.committed_hash(path)? {
            return Ok(committed_hash == staged_hash);
        }
        for old_path in self.paths.values() {
            if self.committed_hash(old_path)? == Some(staged_hash)
                && self
                    .db
                    .read_staged_entry(old_path)?
                    .is_some_and(|entry| entry.status == StagedEntryStatus::Removed)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The hash of the file at `path` in the workspace's commit.
    fn committed_hash(&self, path: &Path) -> Result<Option<MerkleHash>, OxenError> {
        let node = CommitMerkleTree::read_file(&self.workspace.base_repo, &self.dir_hashes, path)?;
        node.filter(MerkleTreeNode::is_file)
            .map(|node| Ok(*node.file()?.hash()))
            .transpose()
    }
}

/// Whether the table at `db_path` marks a row as added, modified, or removed, or is in a format
/// that marks none.
fn may_have_edited_rows(db_path: &Path) -> Result<bool, OxenError> {
    Ok(with_df_db_manager(db_path, |manager| {
        manager.with_conn(|conn| {
            let schema = df_db::get_schema(conn, TABLE_NAME)?;
            if !schema.has_field_name(LEGACY_DIFF_STATUS_COL) {
                return Ok(true);
            }
            let edited = format!("\"{LEGACY_DIFF_STATUS_COL}\" IS DISTINCT FROM 'unchanged'");
            Ok(df_db::count_where(conn, TABLE_NAME, &edited)? > 0)
        })
    })?)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use serde_json::json;

    use super::*;
    use crate::constants::{INDEX_META_TABLE, INDEX_SOURCE_TABLE, OXEN_ROW_ID_COL};
    use crate::core::staged::staged_db_manager::get_staged_db_manager;
    use crate::repositories::workspaces::data_frames::{
        count, duckdb_path_in_dir, has_staged_table, index, is_indexed, rows,
    };
    use crate::repositories::{branches, commits};
    use crate::test;

    /// Run `sql` against `workspace`'s table of the data frame at `path`.
    fn alter(workspace: &Workspace, path: &Path, sql: &str) -> Result<(), OxenError> {
        with_df_db_manager(&duckdb_path(workspace, path), |manager| {
            manager.with_conn(|conn| Ok(conn.execute_batch(sql)?))
        })?;
        Ok(())
    }

    /// Rewrite `workspace`'s table of the data frame at `path` the way a release before 0.52.0 left
    /// it: change-tracking columns, the row `file = 'train/cat_2.jpg'` tombstoned as removed, the
    /// row `file = 'stale.jpg'` marked added, no row-order column, no index marker, and no record
    /// of the file it was built from.
    fn downgrade(workspace: &Workspace, path: &Path) -> Result<(), OxenError> {
        alter(
            workspace,
            path,
            &format!(
                "ALTER TABLE \"{t}\" ADD COLUMN \"_oxen_diff_status\" VARCHAR DEFAULT 'unchanged'; \
                 ALTER TABLE \"{t}\" ADD COLUMN \"_oxen_diff_hash\" VARCHAR DEFAULT '0'; \
                 UPDATE \"{t}\" SET \"_oxen_diff_status\" = 'added' WHERE \"file\" = 'stale.jpg'; \
                 UPDATE \"{t}\" SET \"_oxen_diff_status\" = 'removed' \
                     WHERE \"file\" = 'train/cat_2.jpg'; \
                 ALTER TABLE \"{t}\" DROP COLUMN \"{row_id}\"; \
                 DROP TABLE \"{marker}\"; \
                 DROP TABLE \"{source}\";",
                t = TABLE_NAME,
                row_id = OXEN_ROW_ID_COL,
                marker = INDEX_META_TABLE,
                source = INDEX_SOURCE_TABLE,
            ),
        )
    }

    /// How many rows of `workspace`'s table of the data frame at `path` have `file` set to `file`.
    fn rows_for_file(workspace: &Workspace, path: &Path, file: &str) -> Result<usize, OxenError> {
        let found = with_df_db_manager(&duckdb_path(workspace, path), |manager| {
            manager.with_conn(|conn| {
                df_db::count_where(conn, TABLE_NAME, &format!("\"file\" = '{file}'"))
            })
        })?;
        Ok(found)
    }

    /// Stage another file at `path` in `workspace` and index it. A release before 0.68.2 left the
    /// earlier file's table in place on an upload, and [`downgrade`] turns this one into its like.
    async fn upload_over(workspace: &Workspace, path: &Path) -> Result<(), OxenError> {
        let upload = workspace.workspace_repo.path.join(path);
        util::fs::write_to_path(&upload, "file,label\nuploaded.jpg,dog\n")?;
        workspaces::files::add(workspace, &upload).await?;
        index(&workspace.base_repo, workspace, path).await
    }

    #[tokio::test]
    async fn test_up_rebuilds_staged_tables_and_removes_the_rest() -> Result<(), OxenError> {
        test::run_bounding_box_csv_repo_test_fully_committed_async(|repo| async move {
            let commit = commits::head_commit(&repo)?;
            let path = test::test_bounding_box_csv();
            let migration = RebuildLegacyStagedTablesMigration;

            let indexed_workspace = async |name: &str| -> Result<Workspace, OxenError> {
                branches::create(&repo, name, &commit.id)?;
                let workspace = workspaces::create(&repo, &commit, name, true)?;
                index(&repo, &workspace, &path).await?;
                Ok(workspace)
            };
            let staged = indexed_workspace("staged").await?;
            let unstaged = indexed_workspace("unstaged").await?;
            let empty = indexed_workspace("empty").await?;
            let unloadable = indexed_workspace("unloadable").await?;
            let orphaned = indexed_workspace("orphaned").await?;
            let undecodable = indexed_workspace("undecodable").await?;
            let replaced = indexed_workspace("replaced").await?;
            let replaced_edited = indexed_workspace("replaced_edited").await?;
            let moved = indexed_workspace("moved").await?;
            let read_only = workspaces::create(&repo, &commit, "read_only", false)?;
            index(&repo, &read_only, &path).await?;
            for workspace in [&replaced, &replaced_edited] {
                upload_over(workspace, &path).await?;
            }
            assert!(
                !migration.is_needed(&repo)?,
                "tables in the current format need nothing"
            );
            assert!(
                done_path(&repo).exists(),
                "a repository with nothing to rebuild is recorded as done"
            );
            // The tables below stand in for ones an older release left before any check ran.
            fs::remove_file(done_path(&repo))?;

            downgrade(&read_only, &path)?;
            assert!(
                !migration.is_needed(&repo)?,
                "a read-only workspace's table needs nothing"
            );
            fs::remove_file(done_path(&repo))?;

            // An appended row stages the data frame, or edits the upload staged in its place.
            let stale_row = json!({"file": "stale.jpg", "label": "dog"});
            for workspace in [
                &staged,
                &empty,
                &unloadable,
                &orphaned,
                &undecodable,
                &replaced_edited,
            ] {
                rows::add(workspace, &path, stale_row.clone()).await?;
            }
            let committed_rows = count(&unstaged, &path)?;
            for workspace in [
                &staged,
                &unstaged,
                &unloadable,
                &orphaned,
                &undecodable,
                &replaced,
                &replaced_edited,
                &moved,
            ] {
                downgrade(workspace, &path)?;
            }
            // Older releases marked no row as edited for a column edit.
            alter(
                &moved,
                &path,
                &format!("ALTER TABLE \"{TABLE_NAME}\" ADD COLUMN \"added_column\" VARCHAR"),
            )?;
            alter(
                &moved,
                &path,
                &format!("UPDATE \"{TABLE_NAME}\" SET \"_oxen_diff_status\" = 'unchanged'"),
            )?;
            let moved_path = path.with_file_name("moved.csv");
            workspaces::files::mv(&moved, &path, &moved_path).await?;
            // A staged table holding only the change-tracking columns can't be rebuilt.
            alter(
                &empty,
                &path,
                &format!(
                    "CREATE OR REPLACE TABLE \"{TABLE_NAME}\" AS \
                     SELECT 'added' AS \"_oxen_diff_status\" FROM \"{TABLE_NAME}\""
                ),
            )?;
            // A config that doesn't parse can be repaired, while a directory with none holds no
            // workspace.
            let config = fs::read(unloadable.config_path())?;
            fs::write(unloadable.config_path(), "not a config")?;
            fs::remove_file(orphaned.config_path())?;
            let key = path.to_string_lossy();
            get_staged_db_manager(&undecodable.workspace_repo)?
                .lock_for_write()
                .put(key.as_bytes(), b"not an entry")?;
            // A file that isn't a DuckDB database may be a current table that won't open, so it is
            // left alone.
            let unreadable = duckdb_path_in_dir(&staged.dir(), Path::new("unreadable.csv"));
            fs::create_dir_all(db_parent(&unreadable)?)?;
            fs::write(&unreadable, "not a database")?;
            assert!(
                migration.is_needed(&repo)?,
                "older tables need the migration"
            );

            let failure = migration
                .up(repo.clone())
                .expect_err("four workspaces hold tables that can't be settled")
                .to_string();

            for workspace in [&empty, &unloadable, &undecodable, &replaced_edited] {
                assert!(
                    failure.contains(&*workspace.dir().to_string_lossy()),
                    "the failure lists {}: {failure}",
                    workspace.id
                );
                assert!(
                    duckdb_path(workspace, &path).exists(),
                    "the table in {} stays",
                    workspace.id
                );
            }
            assert!(
                migration.is_needed(&repo)?,
                "the tables that failed are still there to retry"
            );
            assert!(
                is_indexed(&staged, &path)?,
                "the staged table is rebuilt in the current format"
            );
            assert_eq!(count(&staged, &path)?, committed_rows);
            assert_eq!(
                rows_for_file(&staged, &path, "stale.jpg")?,
                1,
                "the staged append is kept"
            );
            assert_eq!(
                rows_for_file(&staged, &path, "train/cat_2.jpg")?,
                0,
                "the tombstoned row stays deleted"
            );
            assert!(
                is_indexed(&moved, &moved_path)?,
                "a table that moved with its data frame is rebuilt"
            );
            let columns = with_df_db_manager(&duckdb_path(&moved, &moved_path), |manager| {
                manager.with_conn(|conn| Ok(df_db::get_schema(conn, TABLE_NAME)?))
            })?;
            assert!(
                columns.has_field_name("added_column"),
                "the moved table keeps its column edit"
            );
            assert!(
                !has_staged_table(&unstaged, &path)?,
                "a table at a path the workspace doesn't stage is removed"
            );
            assert!(
                !has_staged_table(&replaced, &path)?,
                "an unedited table of a file an upload replaced is removed, uncovering the upload"
            );
            assert!(
                !duckdb_path(&orphaned, &path).exists(),
                "the tables of a directory that holds no workspace are removed"
            );
            assert!(
                unreadable.exists(),
                "a table that can't be read is left alone"
            );

            // With one workspace repaired and the others deleted, a second run finishes the job.
            fs::write(unloadable.config_path(), config)?;
            for workspace in [&empty, &undecodable, &replaced_edited] {
                workspaces::delete(workspace).await?;
            }
            migration.up(repo.clone())?;
            assert!(!migration.is_needed(&repo)?, "no older table is left");
            assert!(
                !done_path(&repo).exists(),
                "a table that couldn't be read keeps the repository from being recorded as done"
            );
            fs::remove_file(&unreadable)?;
            migration.up(repo.clone())?;
            assert!(done_path(&repo).exists(), "every table was read");
            assert_eq!(
                rows_for_file(&unloadable, &path, "stale.jpg")?,
                1,
                "the repaired workspace keeps its staged append"
            );
            Ok(())
        })
        .await
    }
}
