//! Rebuild the workspace data frame tables that fail the fully-indexed check, so every staged table
//! a workspace commit exports is in the current index format.
//!
//! Releases before 0.52.0 tracked a staged edit in extra columns and kept a deleted row as a
//! tombstone, and an interrupted index can leave a table short of its index columns too. Such a
//! table at a path an editable workspace stages is rebuilt from its own rows, keeping the staged
//! edits, and one that fails to rebuild is moved to the workspace's quarantine directory, where its
//! edits can still be recovered by hand. Every other such table is removed, along with every such
//! table of a workspace that does not load: none of them can be edited or exported, since editing a
//! data frame re-indexes it from the committed file first. A table that cannot be read is left
//! alone, since it may be a current one.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

use super::{Direction, Migrate};
use uuid::Uuid;

use crate::constants::{MODS_DIR, OXEN_HIDDEN_DIR};
use crate::core::db::data_frames::df_db::with_db_closed;
use crate::core::repo_locks::take_workspace_lock;
use crate::core::staged::staged_db_manager::existing_staged_db_manager;
use crate::core::v_latest::workspaces::data_frames::{db_parent, rebuild_preserving_rows};
use crate::error::OxenError;
use crate::model::{LocalRepository, Workspace};
use crate::repositories::workspaces;
use crate::repositories::workspaces::data_frames::{
    IndexStatus, duckdb_path, index_sources_at, table_db_paths,
};
use crate::util;

/// The directory, beside the workspace's data frame indexes, that holds the staged tables the
/// migration could not rebuild.
const QUARANTINE_DIR: &str = "duckdb_quarantine";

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
        for workspace_dir in workspaces::list_dirs(repo)? {
            if table_db_paths(&workspace_dir)?
                .iter()
                .any(|db_path| is_unfinished(db_path))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    // Asked only once `is_needed` has said no, when a required migration has nothing to do, and the
    // older format is not one to go back to.
    fn is_applicable(&self, _: Direction, _repo: &LocalRepository) -> Result<bool, OxenError> {
        Ok(false)
    }

    fn up(&self, repo: LocalRepository) -> Result<(), OxenError> {
        let (mut rebuilt, mut quarantined, mut removed) = (0, 0, 0);
        let mut failures = Vec::new();
        for workspace_dir in workspaces::list_dirs(&repo)? {
            let unfinished: Vec<_> = table_db_paths(&workspace_dir)?
                .into_iter()
                .filter(|db_path| is_unfinished(db_path))
                .collect();
            if unfinished.is_empty() {
                continue;
            }
            let workspace = workspaces::get_by_dir(&repo, &workspace_dir)
                .inspect_err(|e| {
                    tracing::warn!(
                        file.path = %workspace_dir.display(),
                        exception.message = %e,
                        "Removing the older data frame tables of a workspace that does not load"
                    )
                })
                .ok()
                .flatten();
            match settle(workspace.as_ref(), &unfinished) {
                Ok(settled) => {
                    rebuilt += settled.rebuilt;
                    quarantined += settled.quarantined;
                    removed += settled.removed;
                }
                Err(e) => failures.push(format!("{}: {e}", workspace_dir.display())),
            }
        }

        tracing::info!(
            oxen.repository_path = %repo.path.display(),
            oxen.rebuilt_count = rebuilt,
            oxen.quarantined_count = quarantined,
            oxen.removed_count = removed,
            oxen.failed_count = failures.len(),
            "Rebuilt the data frame tables left in an older format"
        );
        if !failures.is_empty() {
            return Err(OxenError::internal_error(format!(
                "rebuild_legacy_staged_tables could neither rebuild nor remove the older data frame \
                 tables of {} workspaces: {}",
                failures.len(),
                failures.join("; ")
            )));
        }
        Ok(())
    }

    fn down(&self, _repo: LocalRepository) -> Result<(), OxenError> {
        Err(OxenError::internal_error(
            "rebuild_legacy_staged_tables cannot be reversed: the older table format is retired",
        ))
    }
}

/// How many of a workspace's tables [`settle`] rebuilt, quarantined, and removed.
struct Settled {
    rebuilt: usize,
    quarantined: usize,
    removed: usize,
}

/// Rebuild each of the tables `unfinished` lists that `workspace` stages to keep, if it is
/// editable, quarantining one that fails to rebuild, and remove the rest. With no workspace (one that does not load) every table is
/// removed, since nothing can open it.
fn settle(workspace: Option<&Workspace>, unfinished: &[PathBuf]) -> Result<Settled, OxenError> {
    // Edits to a data frame's table take the workspace's lock rather than the repository's.
    let _guard =
        workspace.map(|workspace| futures::executor::block_on(take_workspace_lock(workspace)));
    // A read-only workspace commits nothing, so its staged rows are never exported.
    let staged: HashMap<_, _> = match workspace.filter(|workspace| workspace.is_editable) {
        Some(workspace) => match existing_staged_db_manager(&workspace.workspace_repo)? {
            Some(staged_db) => staged_db
                .read_kept_file_paths()?
                .into_iter()
                .map(|path| (duckdb_path(workspace, &path), path))
                .collect(),
            None => HashMap::new(),
        },
        None => HashMap::new(),
    };

    let mut settled = Settled {
        rebuilt: 0,
        quarantined: 0,
        removed: 0,
    };
    for db_path in unfinished {
        // An index built since the scan may have replaced the table.
        if !is_unfinished(db_path) {
            continue;
        }
        if let (Some(workspace), Some(path)) = (workspace, staged.get(db_path)) {
            match rebuild_preserving_rows(workspace, path) {
                Ok(()) => settled.rebuilt += 1,
                Err(e) => {
                    let quarantine_path = quarantine(workspace, db_path)?;
                    tracing::warn!(
                        oxen.workspace_id = %workspace.id,
                        oxen.file_path = %path.display(),
                        file.path = %quarantine_path.display(),
                        exception.message = %e,
                        "Quarantined a staged data frame table in an older format that could not \
                         be rebuilt"
                    );
                    settled.quarantined += 1;
                }
            }
            continue;
        }
        with_db_closed(db_path, || util::fs::remove_dir_all(db_parent(db_path)?))?;
        settled.removed += 1;
    }
    Ok(settled)
}

/// Move the directory holding the table in the DuckDB file at `db_path` into `workspace`'s
/// quarantine directory, under a name no earlier run used, and return where it went.
fn quarantine(workspace: &Workspace, db_path: &Path) -> Result<PathBuf, OxenError> {
    let table_dir = db_parent(db_path)?;
    let table_name = table_dir.file_name().unwrap_or_default().to_string_lossy();
    let quarantine_dir = workspace
        .dir()
        .join(OXEN_HIDDEN_DIR)
        .join(MODS_DIR)
        .join(QUARANTINE_DIR);
    let destination = quarantine_dir.join(format!("{table_name}-{}", Uuid::new_v4()));
    with_db_closed(db_path, || {
        util::fs::create_dir_all(&quarantine_dir)?;
        util::fs::rename(table_dir, &destination)
    })?;
    Ok(destination)
}

/// Whether the table in the DuckDB file at `db_path` fails the fully-indexed check. One that cannot
/// be read counts as not, since it may be a current one.
fn is_unfinished(db_path: &Path) -> bool {
    match index_sources_at(db_path) {
        Ok(sources) => matches!(sources, ControlFlow::Break(IndexStatus::Unfinished)),
        Err(e) => {
            tracing::debug!(
                file.path = %db_path.display(),
                exception.message = %e,
                "Skipped a data frame table that could not be read"
            );
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::constants::{INDEX_META_TABLE, OXEN_ROW_ID_COL, TABLE_NAME};
    use crate::core::db::data_frames::df_db::{self, with_df_db_manager};
    use crate::repositories::workspaces::data_frames::{
        count, duckdb_path_in_dir, has_staged_table, index, is_indexed, rows,
    };
    use crate::repositories::{self, branches};
    use crate::test;

    /// Run `sql` against `workspace`'s table of the data frame at `path`.
    fn alter(workspace: &Workspace, path: &Path, sql: &str) -> Result<(), OxenError> {
        with_df_db_manager(&duckdb_path(workspace, path), |manager| {
            manager.with_conn(|conn| Ok(conn.execute_batch(sql)?))
        })?;
        Ok(())
    }

    /// Rewrite `workspace`'s table of the data frame at `path` the way a release before 0.52.0 left
    /// it: change-tracking columns, the row `file = 'train/cat_2.jpg'` tombstoned as removed, the row
    /// `file = 'stale.jpg'` marked added, no row-order column, and no index marker.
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
                 DROP TABLE \"{marker}\";",
                t = TABLE_NAME,
                row_id = OXEN_ROW_ID_COL,
                marker = INDEX_META_TABLE,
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

    #[tokio::test]
    async fn test_up_rebuilds_staged_tables_and_removes_the_rest() -> Result<(), OxenError> {
        test::run_bounding_box_csv_repo_test_fully_committed_async(|repo| async move {
            let commit = repositories::commits::head_commit(&repo)?;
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
            assert!(
                !migration.is_needed(&repo)?,
                "tables in the current format need nothing"
            );

            // An appended row stages the data frame in all but one workspace, which only indexed it.
            let stale_row = json!({"file": "stale.jpg", "label": "dog"});
            for workspace in [&staged, &empty, &unloadable] {
                rows::add(workspace, &path, stale_row.clone()).await?;
            }
            let committed_rows = count(&unstaged, &path)?;
            for workspace in [&staged, &unstaged, &unloadable] {
                downgrade(workspace, &path)?;
            }
            // A staged table holding only the change-tracking columns can't be rebuilt.
            alter(
                &empty,
                &path,
                &format!(
                    "CREATE OR REPLACE TABLE \"{TABLE_NAME}\" AS \
                     SELECT 'added' AS \"_oxen_diff_status\" FROM \"{TABLE_NAME}\""
                ),
            )?;
            // A workspace whose config is gone does not load, so nothing can commit its tables.
            std::fs::remove_file(unloadable.config_path())?;
            // A file that isn't a DuckDB database may be a current table that won't open, so it is
            // left alone.
            let unreadable = duckdb_path_in_dir(&staged.dir(), Path::new("unreadable.csv"));
            std::fs::create_dir_all(db_parent(&unreadable)?)?;
            std::fs::write(&unreadable, "not a database")?;
            assert!(
                migration.is_needed(&repo)?,
                "older tables need the migration"
            );

            migration.up(repo.clone())?;

            assert!(
                !migration.is_needed(&repo)?,
                "the migration leaves no older table"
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
                !has_staged_table(&unstaged, &path)?,
                "a table at a path the workspace doesn't stage is removed"
            );
            assert!(
                !has_staged_table(&empty, &path)?,
                "a staged table that can't be rebuilt leaves the index"
            );
            let quarantine_dir = empty
                .dir()
                .join(OXEN_HIDDEN_DIR)
                .join(MODS_DIR)
                .join(QUARANTINE_DIR);
            let quarantined = util::fs::list_dirs_in_dir(&quarantine_dir)?;
            assert_eq!(quarantined.len(), 1, "and is quarantined");
            assert!(quarantined[0].join("db").exists(), "with its DuckDB file");
            assert!(
                !duckdb_path(&unloadable, &path).exists(),
                "the tables of a workspace that does not load are removed"
            );
            assert!(
                unreadable.exists(),
                "a table that can't be read is left alone"
            );
            Ok(())
        })
        .await
    }
}
