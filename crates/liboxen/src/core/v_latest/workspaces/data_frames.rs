use duckdb::Connection;

use crate::constants::{
    EVAL_DURATION_COL, EVAL_ERROR_COL, EVAL_STATUS_COL, EXCLUDE_OXEN_COLS, OXEN_ID_COL,
    OXEN_ROW_ID_COL, TABLE_NAME,
};
use crate::core::db::data_frames::DataFrameError;
use crate::core::db::data_frames::df_db;
use crate::core::db::data_frames::df_db::{with_db_closed, with_df_db_manager};
use crate::core::db::data_frames::workspace_df_db::schema_without_oxen_cols;
use crate::core::staged::get_staged_db_manager;
use crate::core::staged::staged_db_manager::StagedDBManager;
use crate::core::v_latest::workspaces::base_gate::{StagingBase, with_base_held};
use crate::core::v_latest::workspaces::files::{
    PreparedAdd, current_committed_file, refuse_destination, refuse_destination_under_file,
    track_modified_data_frame,
};
use crate::repositories::workspaces::data_frames::{IndexStatus, duckdb_path_in_dir};
use crate::repositories::workspaces::{
    list_dirs as list_workspace_dirs, read_config as read_workspace_config,
};
use crate::tasks;
use parking_lot::Mutex;
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tempfile::{NamedTempFile, TempPath};

use crate::model::merkle_tree::node::{
    EMerkleTreeNode, FileNode, MerkleTreeNode, StagedMerkleTreeNode,
};
use crate::model::metadata::generic_metadata::GenericMetadata;
use crate::model::{
    Commit, EntryDataType, LocalRepository, MerkleHash, Schema, StagedEntryStatus, Workspace,
};
use crate::repositories;
use crate::util::fs::AtomicFile;
use crate::{error::OxenError, util};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

pub mod columns;
pub mod rows;
pub mod schemas;

/// Applies `edit` to the staged table of the data frame at `path` and stages the data frame as
/// modified, as one step a rebase of the workspace never lands inside. Takes the workspace's base
/// gate.
///
/// Fails with `WorkspaceStaleStagedIndex`, without running `edit`, unless the table is the
/// table of the file the workspace has at `path` now. A table of another file, such as one a
/// rebase moved the workspace past, would take the edit and never commit it.
fn edit_staged_table<T>(
    workspace: &Workspace,
    path: &Path,
    edit: impl FnOnce() -> Result<T, OxenError>,
) -> Result<T, OxenError> {
    with_base_held(workspace, |workspace| {
        let status = repositories::workspaces::data_frames::index_status(workspace, path)?;
        if status != IndexStatus::Current {
            return Err(OxenError::WorkspaceStaleStagedIndex(
                format!(
                    "The data frame {path:?} is not indexed from the file the workspace has \
                     there now. Index it again before editing it."
                )
                .into(),
            ));
        }
        let value = edit()?;
        track_modified_data_frame(workspace, path)?;
        Ok(value)
    })
}

/// Stage an edit to a data frame's tabular schema, applying `mutate` to the
/// schema on its staged file node. Returns the updated schema. Takes the workspace's base gate.
pub(crate) fn stage_schema_metadata_update<F>(
    repo: &LocalRepository,
    workspace: &Workspace,
    file_path: &Path,
    mutate: F,
) -> Result<Schema, OxenError>
where
    F: FnOnce(&mut Schema) -> Result<(), OxenError>,
{
    with_base_held(workspace, |workspace| {
        let path = util::fs::path_relative_to_dir(file_path, &workspace.workspace_repo.path)?;
        // Read everything the edit needs before taking the staged-db write lock.
        let committed_node = repositories::tree::get_file_by_path(repo, &workspace.commit, &path)?;
        // Only the table of the file being edited speaks for its columns. A table of another
        // file, such as one a rebase moved the workspace past, holds that file's columns.
        let table_schema =
            match repositories::workspaces::data_frames::index_status(workspace, &path)? {
                IndexStatus::Current => staged_table_schema(workspace, &path)?,
                _ => None,
            };

        let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
        let staged = staged_db_manager.edit_staged_node(&path, |staged| {
            let (mut file_node, status) = match staged {
                Some(staged) => (staged.node.file()?, staged.status),
                None => (
                    current_committed_file(workspace, &path, committed_node)?
                        .ok_or_else(|| OxenError::path_does_not_exist(&path))?,
                    StagedEntryStatus::Modified,
                ),
            };

            let Some(GenericMetadata::MetadataTabular(m)) = file_node.get_mut_metadata() else {
                return Err(OxenError::NotADataFrame(path.clone().into()));
            };
            // The staged table is authoritative for columns a workspace edit
            // added, removed, or retyped, and carries the metadata over by name.
            if let Some(mut table_schema) = table_schema {
                table_schema.update_metadata_from_schema(&m.tabular.schema);
                m.tabular.schema = table_schema;
            }
            mutate(&mut m.tabular.schema)?;
            m.tabular.width = m.tabular.schema.fields.len();
            m.tabular.schema.recompute_hash();

            file_node.set_name(path.to_string_lossy().as_ref());
            file_node.recompute_metadata_hashes()?;
            Ok(StagedMerkleTreeNode {
                status,
                node: MerkleTreeNode::from_file(file_node),
            })
        })?;

        let Some(GenericMetadata::MetadataTabular(m)) = staged.node.file()?.metadata() else {
            return Err(OxenError::InternalError(
                format!("Staged node for {path:?} lost its tabular metadata").into(),
            ));
        };
        Ok(m.tabular.schema)
    })
}

/// Schema of the workspace's staged DuckDB table, or `None` if the data frame
/// was never indexed. A db file without the staged table also yields `None`:
/// its empty schema would wipe the committed metadata.
fn staged_table_schema(workspace: &Workspace, path: &Path) -> Result<Option<Schema>, OxenError> {
    let db_path = repositories::workspaces::data_frames::duckdb_path(workspace, path);
    if !db_path.exists() {
        return Ok(None);
    }
    let table_schema = with_df_db_manager(&db_path, |manager| {
        manager.with_conn(|conn| {
            if !df_db::table_exists(conn, TABLE_NAME)? {
                return Ok(None);
            }
            Ok(Some(schema_without_oxen_cols(conn, TABLE_NAME)?))
        })
    })?;
    Ok(table_schema)
}

pub fn is_queryable_data_frame_indexed(
    repo: &LocalRepository,
    commit: &Commit,
    path: impl AsRef<Path>,
) -> Result<bool, OxenError> {
    match get_queryable_data_frame_workspace(repo, path, commit) {
        Ok(_workspace) => Ok(true),
        Err(e) => match e {
            OxenError::QueryableWorkspaceNotFound => Ok(false),
            _ => Err(e),
        },
    }
}

// Annoying that we have to pass in the path and the file node here
pub fn is_queryable_data_frame_indexed_from_file_node(
    repo: &LocalRepository,
    file_node: &FileNode,
    path: &Path,
) -> Result<bool, OxenError> {
    let dir = find_queryable_workspace_dir(repo, file_node.last_commit_id(), path)?;
    Ok(dir.is_some())
}

/// Directory of the non-editable workspace holding a fully-indexed queryable table for `path` at
/// `commit_id`, or `None` when no workspace holds one. Costs one config read per workspace in the
/// repo, and loads no workspace.
fn find_queryable_workspace_dir(
    repo: &LocalRepository,
    commit_id: &MerkleHash,
    path: &Path,
) -> Result<Option<PathBuf>, OxenError> {
    log::debug!("Looking for workspace with commit id {commit_id:?}");

    for workspace_dir in list_workspace_dirs(repo)? {
        let Some(config) = read_workspace_config(&workspace_dir)? else {
            // A workspace dir with no config is one being created or torn down.
            log::debug!("No workspace config in {workspace_dir:?}, skipping");
            continue;
        };
        // Matching on parsed hashes, not strings: an unparseable id names no commit at all.
        let Ok(workspace_commit_id) = config.workspace_commit_id.parse::<MerkleHash>() else {
            log::warn!(
                "Workspace {workspace_dir:?} is pinned to an unreadable commit id {:?}, skipping",
                config.workspace_commit_id
            );
            continue;
        };
        if config.is_editable || workspace_commit_id != *commit_id {
            continue;
        }

        let db_path = duckdb_path_in_dir(&workspace_dir, path);
        if !db_path.exists() {
            continue;
        }

        // Only treat this as the queryable workspace if its DuckDB table is
        // fully indexed (all OXEN_COLS present). A missing file, or a partial
        // table left by an interrupted index, is treated as not indexed so the
        // caller rebuilds rather than serving a table the read path can't bind.
        match with_df_db_manager(&db_path, |manager| {
            manager.with_conn(|conn| Ok(df_db::table_is_fully_indexed(conn, TABLE_NAME)?))
        }) {
            Ok(true) => return Ok(Some(workspace_dir)),
            Ok(false) => {}
            Err(e) => log::warn!("Failed to check index completeness for {db_path:?}: {e}"),
        }
    }

    Ok(None)
}

pub fn get_queryable_data_frame_workspace_from_file_node(
    repo: &LocalRepository,
    commit_id: &MerkleHash,
    path: &Path,
) -> Result<Workspace, OxenError> {
    let Some(workspace_dir) = find_queryable_workspace_dir(repo, commit_id, path)? else {
        return Err(OxenError::QueryableWorkspaceNotFound);
    };

    repositories::workspaces::get_by_dir(repo, &workspace_dir)?
        .ok_or(OxenError::QueryableWorkspaceNotFound)
}

/// The non-editable workspace holding a queryable index of `path` at `commit`. Refuses a file type
/// DuckDB cannot index, and fails with `QueryableWorkspaceNotFound` when no workspace holds one.
pub fn get_queryable_data_frame_workspace(
    repo: &LocalRepository,
    path: impl AsRef<Path>,
    commit: &Commit,
) -> Result<Workspace, OxenError> {
    let path = path.as_ref();
    log::debug!("get_queryable_data_frame_workspace path: {path:?}");
    let file_node = repositories::tree::get_file_by_path(repo, commit, path)?
        .ok_or_else(|| OxenError::path_does_not_exist(path))?;
    if *file_node.data_type() != EntryDataType::Tabular {
        return Err(OxenError::basic_str(
            "File format not supported, must be tabular.",
        ));
    }
    df_db::duckdb_reader(file_node.extension())?;
    get_queryable_data_frame_workspace_from_file_node(repo, &commit.id.parse()?, path)
}

/// The file the workspace has at `path`: what it stages there, which may have replaced the
/// committed file, or the base commit's file when it stages nothing there or stages the path for
/// removal. `None` when neither has a file there.
pub(crate) fn workspace_file(
    workspace: &Workspace,
    path: &Path,
) -> Result<Option<FileNode>, OxenError> {
    let staged = get_staged_db_manager(&workspace.workspace_repo)?.read_from_staged_db(path)?;
    match staged {
        Some(staged) if staged.status != StagedEntryStatus::Removed => {
            let EMerkleTreeNode::File(file_node) = staged.node.node else {
                return Err(OxenError::NotAFile(path.to_path_buf().into()));
            };
            Ok(Some(file_node))
        }
        _ => repositories::tree::get_file_by_path(&workspace.base_repo, &workspace.commit, path),
    }
}

pub async fn index(workspace: &Workspace, path: &Path) -> Result<(), OxenError> {
    let (file_hash, extension, db_path, parent) = {
        let workspace = workspace.clone();
        let path = path.to_path_buf();
        tasks::spawn_blocking(move || -> Result<_, OxenError> {
            let path = path.as_path();
            let file_node = workspace_file(&workspace, path)?
                .ok_or_else(|| OxenError::path_does_not_exist(path))?;
            if *file_node.data_type() != EntryDataType::Tabular {
                return Err(OxenError::basic_str(
                    "File format not supported, must be tabular.",
                ));
            }

            log::debug!("core::v_latest::workspaces::data_frames::index({path:?})");

            let file_hash = *file_node.hash();

            log::debug!(
                "core::v_latest::workspaces::data_frames::index({path:?}) got file hash {file_hash:?}"
            );

            let db_path = repositories::workspaces::data_frames::duckdb_path(&workspace, path);

            let Some(parent) = db_path.parent().map(Path::to_path_buf) else {
                return Err(OxenError::basic_str(format!(
                    "Failed to get parent directory for {db_path:?}"
                )));
            };
            util::fs::create_dir_all(&parent)?;

            Ok((file_hash, file_node.extension().to_string(), db_path, parent))
        })
        .await??
    };

    let version_store = workspace.base_repo.version_store();
    let hash_str = file_hash.to_string();

    // DuckDB's `read_*()` can only ingest a local filesystem path, so materialize the version file.
    // The guard `version_file` is held on the async side (its drop runs after the blocking index
    // below) so a materialized S3 temp outlives the read; the closure takes a plain path copy.
    let version_file = version_store.materialize(&hash_str, &parent).await?;
    let version_path = version_file.to_pathbuf();

    log::debug!(
        "core::v_latest::index::workspaces::data_frames::index({path:?}) got version path: {version_path:?}"
    );

    // DuckDB indexing is blocking file IO plus a full parse, so run it off the async runtime per
    // the sync-core / async-edge policy. The DuckDB connection lives entirely inside the closure
    // (it never crosses an `.await`), and `version_file` is held on the async side until the
    // blocking work finishes, so a materialized S3 temp file outlives the read.
    tasks::spawn_blocking(move || {
        with_df_db_manager(&db_path, |manager| {
            manager.with_conn(|conn| {
                // Drop any prior table (possibly partial or stale) and commit that
                // drop before the rebuild, so a failed rebuild leaves no table at
                // all rather than rolling back to a partial one.
                if df_db::table_exists(conn, TABLE_NAME)? {
                    df_db::drop_table(conn, TABLE_NAME)?;
                }

                // A workspace data frame is only queryable once the hidden
                // `_oxen_id` column is present, so build the table inside a
                // transaction and publish it only on success. On any failure, roll
                // back (and drop defensively) so the read path never sees a
                // half-built table.
                conn.execute_batch("BEGIN TRANSACTION")?;
                let build = (|| -> Result<(), DataFrameError> {
                    df_db::index_file_with_id(&version_path, conn, &extension)?;
                    // A new generation, so a commit writing out an earlier build of this table
                    // records nothing on this one.
                    df_db::record_index_sources(conn, None, &[file_hash])?;
                    Ok(())
                })();
                match build {
                    Ok(()) => {
                        conn.execute_batch("COMMIT")?;
                        // Fold the WAL into the db file right away. The
                        // indexing DDL includes function defaults (uuid(),
                        // nextval()) whose WAL entries the bundled DuckDB
                        // cannot replay after an unclean shutdown; once
                        // checkpointed they are out of the WAL entirely.
                        // Best-effort: a concurrent transaction can block a
                        // checkpoint, and the next clean open checkpoints too.
                        if let Err(e) = conn.execute_batch("CHECKPOINT") {
                            log::warn!("index: CHECKPOINT after build failed for {db_path:?}: {e}");
                        }
                        Ok(())
                    }
                    Err(e) => {
                        let _ = conn.execute_batch("ROLLBACK");
                        let _ = df_db::drop_table(conn, TABLE_NAME);
                        Err(e)
                    }
                }
            })
        })
    })
    .await??;

    log::debug!("core::v_latest::index::workspaces::data_frames::index({path:?}) finished!");

    Ok(())
}

/// Legacy per-row tracking columns older versions of oxen wrote into the staged
/// table and the current staged format dropped. Frozen here as literals rather
/// than references to the diff-feature's live constants: they name columns that
/// exist only in tables already written to disk, so their spelling must not
/// change even if a same-named live constant is later renamed or removed —
/// `_oxen_diff_hash` already lost its constant entirely.
const LEGACY_DIFF_STATUS_COL: &str = "_oxen_diff_status";
const LEGACY_DIFF_HASH_COL: &str = "_oxen_diff_hash";

/// Every column name Oxen has written internally to a staged DuckDB table, past
/// or present. When recovering a table left by an older version (or an
/// interrupted current index), a column matching one of these is Oxen-internal
/// and is dropped — never treated as user data — while rebuilding. Superset of
/// [`EXCLUDE_OXEN_COLS`], which lists only what the current indexer emits.
///
/// Columns the current format still writes reference their live constants, so
/// this list follows whatever today's indexer emits. Columns only older versions
/// wrote are frozen literals ([`LEGACY_DIFF_STATUS_COL`]/[`LEGACY_DIFF_HASH_COL`]):
/// they must keep their exact on-disk spelling regardless of what any current
/// constant is later renamed to. Treat the list as append-only — add names,
/// never repurpose one.
///
/// Matching is exact — a not-fully-indexed table was written by an indexer that
/// reserved all of these names, so a column named like one of them is never user
/// data in this context.
const LEGACY_AND_CURRENT_INTERNAL_COLS: [&str; 7] = [
    // Current staged-table columns (see index_file_with_id).
    OXEN_ID_COL,
    OXEN_ROW_ID_COL,
    // Auxiliary columns the eval flow may add.
    EVAL_STATUS_COL,
    EVAL_ERROR_COL,
    EVAL_DURATION_COL,
    // Present only in tables older versions wrote.
    LEGACY_DIFF_STATUS_COL,
    LEGACY_DIFF_HASH_COL,
];

/// Rebuild a staged DuckDB table left by an older version of oxen (or an
/// interrupted index) from its OWN current rows, preserving the staged edits —
/// unlike [`index`], which rebuilds from the committed base version file and so
/// discards anything staged but not yet committed.
///
/// Older versions tracked edits with extra internal columns and soft-deleted
/// rows by tombstoning them (`_oxen_diff_status = 'removed'`) instead of removing
/// them. This drops every historical internal column and omits tombstoned rows,
/// so the rebuilt table holds exactly the data the staged edits intended —
/// appended and modified rows kept, deleted rows gone — re-keyed in the current
/// index format (fresh `_oxen_id`/`_oxen_row_id` and the index marker).
///
/// Call only for a table whose `IndexStatus` is `Unfinished`, since one built from another file
/// holds that file's rows. Afterward it is complete and exports/commits like any freshly indexed
/// table. Returns [`OxenError::WorkspaceStaleStagedIndex`] when the table has no user columns to
/// recover.
pub async fn reindex_preserving_rows(workspace: &Workspace, path: &Path) -> Result<(), OxenError> {
    let db_path = repositories::workspaces::data_frames::duckdb_path(workspace, path);
    let extension = util::fs::extension_from_path(path);

    let Some(parent) = db_path.parent().map(Path::to_path_buf) else {
        return Err(OxenError::basic_str(format!(
            "Failed to get parent directory for {db_path:?}"
        )));
    };

    // Export to a sibling temp file, then re-index it through the current
    // indexer. The intermediate carries the data frame's own extension so the
    // rebuilt table matches what committing and then re-indexing would produce.
    let recover_path = parent.join(format!(".oxen-recover.{}.{extension}", std::process::id()));
    if !is_valid_export_extension(&recover_path) {
        return Err(OxenError::WorkspaceStaleStagedIndex(
            format!("Cannot recover staged data frame {path:?}: unsupported format {extension:?}.")
                .into(),
        ));
    }

    let recovered = tasks::spawn_blocking(move || -> Result<bool, OxenError> {
        let outcome = with_df_db_manager(&db_path, |manager| {
            manager.with_export_conn(|conn| -> Result<bool, DataFrameError> {
                let schema = df_db::get_schema(conn, TABLE_NAME)?;
                let has_col = |name: &str| schema.fields.iter().any(|f| f.name == name);
                let has_user_col = schema
                    .fields
                    .iter()
                    .any(|f| !LEGACY_AND_CURRENT_INTERNAL_COLS.contains(&f.name.as_str()));
                if !has_user_col {
                    // Nothing but internal columns — no user data to preserve.
                    return Ok(false);
                }

                let projection = build_export_projection_excluding(
                    conn,
                    TABLE_NAME,
                    &LEGACY_AND_CURRENT_INTERNAL_COLS,
                )?;

                // Keep row order: prefer the persisted ordering column, falling
                // back to DuckDB's physical rowid (insertion order) for older
                // tables that predate it.
                let order_by = if has_col(OXEN_ROW_ID_COL) {
                    format!("ORDER BY {OXEN_ROW_ID_COL}")
                } else {
                    "ORDER BY rowid".to_string()
                };

                // Honor the old soft-delete semantics: a row tombstoned as
                // 'removed' is a pending deletion and must not be resurrected.
                let where_clause = if has_col(LEGACY_DIFF_STATUS_COL) {
                    format!("WHERE \"{LEGACY_DIFF_STATUS_COL}\" IS DISTINCT FROM 'removed'")
                } else {
                    String::new()
                };

                // Quote the table name as an identifier so it binds as a table
                // reference rather than relying on DuckDB's string-literal
                // replacement-scan fallback.
                let select = format!(
                    "SELECT {projection} FROM {} {where_clause} {order_by}",
                    df_db::quote_ident(TABLE_NAME)
                );
                let copy = wrap_sql_for_export(&select, &recover_path);
                conn.execute(&copy, [])?;

                // Rebuild inside a transaction: drop the stale table, then index
                // the exported rows in the current format. On failure roll back
                // so the original stale table is left intact.
                conn.execute_batch("BEGIN TRANSACTION")?;
                let build = (|| -> Result<(), DataFrameError> {
                    df_db::drop_table(conn, TABLE_NAME)?;
                    df_db::index_file_with_id(&recover_path, conn, &extension)?;
                    Ok(())
                })();
                match build {
                    Ok(()) => {
                        conn.execute_batch("COMMIT")?;
                        if let Err(e) = conn.execute_batch("CHECKPOINT") {
                            log::warn!(
                                "reindex_preserving_rows: CHECKPOINT failed for {db_path:?}: {e}"
                            );
                        }
                    }
                    Err(e) => {
                        let _ = conn.execute_batch("ROLLBACK");
                        return Err(e);
                    }
                }
                Ok(true)
            })
        });
        // Clean up the intermediate export regardless of the rebuild's result.
        let _ = std::fs::remove_file(&recover_path);
        Ok(outcome?)
    })
    .await??;

    if !recovered {
        return Err(OxenError::WorkspaceStaleStagedIndex(
            format!(
                "Cannot recover staged data frame {path:?}: the staged table has no user \
                 columns. Re-index the data frame or unstage it, then commit again."
            )
            .into(),
        ));
    }

    Ok(())
}

/// Moves the workspace's version of the data frame at `path` (its staged entry and index, so its
/// edits) to `new_path`, both relative to the workspace, and returns `new_path` normalized. `path`
/// is left as the commit has it, unlike a [`super::files::mv`]. Refuses either path if it leaves the
/// workspace or is empty, and a destination the commit already has.
pub async fn rename(
    workspace: &Workspace,
    path: &Path,
    new_path: &Path,
) -> Result<PathBuf, OxenError> {
    let path = util::fs::validate_and_normalize_path(path)?;
    let new_path = util::fs::validate_and_normalize_path(new_path)?;

    // The rename reads the base commit's file, exports it, and stages it at the new path, so both
    // of its writes to the staged db are refused once a rebase has moved the base.
    let base = {
        let workspace = workspace.clone();
        tasks::spawn_blocking(move || StagingBase::read(&workspace)).await??
    };
    let workspace = base.workspace();

    let progress = {
        let base = base.clone();
        let path = path.clone();
        let new_path = new_path.clone();
        tasks::spawn_blocking(move || -> Result<ControlFlow<PathBuf, _>, OxenError> {
            base.stage(|| rename_staged(base.workspace(), &path, &new_path))
        })
        .await??
    };
    let existing_version = match progress {
        ControlFlow::Break(relative_path) => return Ok(relative_path),
        ControlFlow::Continue(existing_version) => existing_version,
    };

    // The base commit's file is exported and prepared for staging without publishing anything,
    // then the index move and the staged destination are published together, on the base the
    // export was read from. A rebase that overtakes the rename leaves nothing of it staged, so
    // nothing another operation staged since is taken back, and a retry starts from the new base.
    let workspace_file_path = workspace.workspace_repo.path.join(&new_path);
    let staged = {
        let (base, path, new_path) = (base.clone(), path.clone(), new_path.clone());
        let workspace_file_path = &workspace_file_path;
        async move {
            if let Some((hash, mtime)) = &existing_version {
                base.workspace()
                    .base_repo
                    .version_store()
                    .copy_version_to_path(hash, workspace_file_path, *mtime)
                    .await?;
            }
            let prepared = PreparedAdd::prepare(&base, workspace_file_path)
                .await?
                .ok_or_else(|| {
                    OxenError::basic_str(format!("rename: staged entry not found: {path:?}"))
                })?;

            let export = workspace_file_path.clone();
            tasks::spawn_blocking(move || {
                #[cfg(test)]
                super::commit::tests::pause_at(
                    super::commit::tests::PausePoint::RenameBeforePublish,
                    &base.workspace().workspace_repo.path,
                );
                base.stage(|| {
                    let workspace = base.workspace();
                    // The first step again: since it ran, another operation may have staged the
                    // destination, which refuses the rename, or the source, such as an edit of
                    // its rows. A staged source is renamed as it stands, carrying the edit, and
                    // the export of the committed file is dropped.
                    if let ControlFlow::Break(relative_path) =
                        rename_staged(workspace, &path, &new_path)?
                    {
                        if export.exists() {
                            util::fs::remove_file(&export)?;
                        }
                        return Ok(relative_path);
                    }
                    let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
                    move_index(workspace, &path, &new_path)?;
                    prepared.stage(workspace)?;
                    let staged_entry = staged_db_manager
                        .read_from_staged_db(&new_path)?
                        .ok_or_else(|| {
                            OxenError::basic_str(format!(
                                "rename: staged entry not found: {path:?}"
                            ))
                        })?;
                    move_staged_entry(
                        workspace,
                        &staged_db_manager,
                        staged_entry,
                        &path,
                        &new_path,
                    )
                })
            })
            .await?
        }
    }
    .await;

    // The export is removed unless something stages the destination, which is then another
    // operation's or this rename's, published whole.
    if staged.is_err() {
        let workspace = workspace.clone();
        let undone = tasks::spawn_blocking(move || {
            with_base_held(&workspace, |workspace| {
                let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
                if !staged_db_manager.exists(&new_path)? && workspace_file_path.exists() {
                    util::fs::remove_file(&workspace_file_path)?;
                }
                Ok(())
            })
        })
        .await;
        if let Ok(Err(err)) | Err(err) = undone.map_err(OxenError::from) {
            tracing::error!(
                oxen.workspace_id = %base.workspace().id,
                exception.message = ?err,
                "Could not remove the export of a data frame rename that failed"
            );
        }
    }
    staged
}

/// The hash of a version file to export, with the mtime its merkle record carries.
type ExistingVersion = Option<(String, SystemTime)>;

/// The first step of [`rename`]: refuses a destination the workspace can't take and, when the
/// workspace stages the data frame, moves its index and staged entry, which ends the rename.
/// Otherwise returns the base commit's version file to export to the new path, moving nothing.
fn rename_staged(
    workspace: &Workspace,
    path: &Path,
    new_path: &Path,
) -> Result<ControlFlow<PathBuf, ExistingVersion>, OxenError> {
    let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
    let staged_entry = staged_db_manager.read_from_staged_db(path)?;
    // Renaming it would restore content the workspace already deleted, as a file `mv`
    // also refuses.
    if staged_entry
        .as_ref()
        .is_some_and(|entry| entry.status == StagedEntryStatus::Removed)
    {
        return Err(OxenError::PathStagedForRemoval(path.to_path_buf().into()));
    }
    refuse_destination_under_file(workspace, new_path, |p| {
        staged_db_manager.read_from_staged_db(p)
    })?;
    refuse_destination(workspace, new_path, |p| staged_db_manager.exists(p))?;

    if let Some(staged_entry) = staged_entry {
        move_index(workspace, path, new_path)?;
        return move_staged_entry(workspace, &staged_db_manager, staged_entry, path, new_path)
            .map(ControlFlow::Break);
    }

    let existing_version =
        repositories::tree::get_file_by_path(&workspace.base_repo, &workspace.commit, path)?.map(
            |file_node| {
                let mtime = SystemTime::UNIX_EPOCH
                    + Duration::from_secs(file_node.last_modified_seconds() as u64)
                    + Duration::from_nanos(file_node.last_modified_nanoseconds() as u64);
                (file_node.hash().to_string(), mtime)
            },
        );

    Ok(ControlFlow::Continue(existing_version))
}

/// Stages `staged_entry` as added at `new_path` in place of `path`, returning `new_path` relative
/// to the workspace.
fn move_staged_entry(
    workspace: &Workspace,
    staged_db_manager: &StagedDBManager,
    mut staged_entry: StagedMerkleTreeNode,
    path: &Path,
    new_path: &Path,
) -> Result<PathBuf, OxenError> {
    // Update the file name in the staged entry
    if let EMerkleTreeNode::File(file) = &mut staged_entry.node.node {
        file.set_name(&new_path.to_string_lossy());
    }

    // Set status to Added since we're moving to a new location
    staged_entry.status = StagedEntryStatus::Added;

    // Get the file node from the staged entry
    let file_node = staged_entry.node.file()?;

    // Add the file node at the new path using staged_db_manager
    staged_db_manager.upsert_file_node(new_path, staged_entry.status, &file_node)?;

    // Delete the old path entry
    staged_db_manager.delete_entry(path)?;

    // Add parent directories for the new path
    let seen_dirs = Arc::new(Mutex::new(HashSet::new()));
    staged_db_manager.add_parent_directories(new_path, &seen_dirs)?;

    util::fs::path_relative_to_dir(new_path, &workspace.workspace_repo.path)
}

/// Move the DuckDB index of the data frame at `path` to `new_path`'s index location. Returns false,
/// moving nothing, when the data frame has no index.
pub(super) fn move_index(
    workspace: &Workspace,
    path: &Path,
    new_path: &Path,
) -> Result<bool, OxenError> {
    let og_db_path = repositories::workspaces::data_frames::duckdb_path(workspace, path);
    if !og_db_path.exists() {
        return Ok(false);
    }
    let og_db_path_parent = db_parent(&og_db_path)?;
    let new_db_path = repositories::workspaces::data_frames::duckdb_path(workspace, new_path);
    let new_db_path_parent = db_parent(&new_db_path)?;

    // The source database stays closed, and its registry entry locked, while its directory is
    // renamed, so nothing can write into it mid-move. Closing checkpoints the WAL into the database
    // file first, so the moved directory carries a whole database. An index already at the
    // destination is replaced.
    with_db_closed(&og_db_path, || -> Result<(), OxenError> {
        if new_db_path_parent.exists() {
            util::fs::remove_dir_all(new_db_path_parent)?;
        }
        util::fs::rename(og_db_path_parent, new_db_path_parent)
    })?;
    Ok(true)
}

/// A replacement for a data frame's DuckDB index, either a copy of another data frame's index or no
/// index, made by [`IndexReplacement::prepare`] and put in place by [`IndexReplacement::install`].
/// Dropping it deletes what it holds aside (the copy before `install`, the replaced index after),
/// except a replaced index it could not put back.
pub(super) struct IndexReplacement {
    db_path: PathBuf,
    aside: TempDir,
}

impl IndexReplacement {
    /// Prepare to replace the index of the data frame at `new_path` with a copy of `source`'s, or
    /// with none when `source` is `None` or has no index. Returns `None` when neither has one.
    pub(super) fn prepare(
        workspace: &Workspace,
        source: Option<&Path>,
        new_path: &Path,
    ) -> Result<Option<Self>, OxenError> {
        let source_db_path = source
            .map(|source| repositories::workspaces::data_frames::duckdb_path(workspace, source))
            .filter(|source_db_path| source_db_path.exists());
        let db_path = repositories::workspaces::data_frames::duckdb_path(workspace, new_path);
        let db_dir = db_parent(&db_path)?;
        if source_db_path.is_none() && !db_dir.exists() {
            return Ok(None);
        }
        let indexes_dir = db_parent(db_dir)?;
        util::fs::create_dir_all(indexes_dir)?;
        let aside = tempfile::Builder::new()
            .prefix(".replacing.")
            .tempdir_in(indexes_dir)?;
        if let Some(source_db_path) = source_db_path {
            // Closed, as in `move_index`, so the copy is of a whole, checkpointed database.
            with_db_closed(&source_db_path, || {
                util::fs::copy_dir_all(db_parent(&source_db_path)?, aside.path().join("copy"))
            })?;
        }
        Ok(Some(Self { db_path, aside }))
    }

    /// Put the prepared index in place, keeping the replaced one aside for [`Self::restore`].
    pub(super) fn install(&mut self) -> Result<(), OxenError> {
        let db_dir = db_parent(&self.db_path)?;
        let copy = self.aside.path().join("copy");
        let previous = self.previous();
        let result = with_db_closed(&self.db_path, || -> Result<(), OxenError> {
            if db_dir.exists() {
                util::fs::rename(db_dir, &previous)?;
            }
            if copy.exists()
                && let Err(err) = util::fs::rename(&copy, db_dir)
            {
                put_back(&previous, db_dir)?;
                return Err(err);
            }
            Ok(())
        });
        if let Err(err) = &result {
            self.keep_aside(err);
        }
        result
    }

    /// Best effort: put the replaced index back in place of the one [`Self::install`] put there.
    pub(super) fn restore(&mut self) {
        let previous = self.previous();
        let result = with_db_closed(&self.db_path, || -> Result<(), OxenError> {
            let db_dir = db_parent(&self.db_path)?;
            if db_dir.exists() {
                util::fs::remove_dir_all(db_dir)?;
            }
            put_back(&previous, db_dir)
        });
        if let Err(err) = result
            && !self.keep_aside(&err)
        {
            tracing::error!(
                file.path = %self.db_path.display(),
                exception.message = %err,
                "Could not put a data frame index back after a failed copy"
            );
        }
    }

    /// Where the replaced index waits while it is set aside.
    fn previous(&self) -> PathBuf {
        self.aside.path().join("previous")
    }

    /// When `err` left the replaced index set aside, keep it on disk rather than deleting it on
    /// drop, and log where it is. Returns whether there was one to keep.
    fn keep_aside(&mut self, err: &OxenError) -> bool {
        let previous = self.previous();
        if !previous.exists() {
            return false;
        }
        self.aside.disable_cleanup(true);
        tracing::error!(
            file.path = %previous.display(),
            exception.message = %err,
            "Kept a data frame's replaced index aside, since it could not be put back"
        );
        true
    }
}

/// Move the index set aside at `previous`, if there is one, back to `db_dir`.
fn put_back(previous: &Path, db_dir: &Path) -> Result<(), OxenError> {
    if previous.exists() {
        util::fs::rename(previous, db_dir)?;
    }
    Ok(())
}

/// The directory holding a data frame's DuckDB database.
fn db_parent(db_path: &Path) -> Result<&Path, OxenError> {
    db_path
        .parent()
        .ok_or_else(|| OxenError::basic_str(format!("{db_path:?} has no parent directory")))
}

pub fn extract_file_node_to_working_dir(
    workspace: &Workspace,
    dir_path: &Path,
    file_node: &FileNode,
) -> Result<PathBuf, OxenError> {
    log::debug!("extract_file_node_to_working_dir dir_path: {dir_path:?} file_node: {file_node}");
    let workspace_repo = &workspace.workspace_repo;
    let path = PathBuf::from(file_node.name());

    let working_path = workspace_repo.path.join(&path);
    log::debug!("extracting file node to working dir: {working_path:?}");
    let db_path = repositories::workspaces::data_frames::duckdb_path(workspace, &path);

    // Match on the extension
    if !working_path.exists() {
        util::fs::create_dir_all(
            working_path
                .parent()
                .expect("Failed to get parent directory"),
        )?;
    }

    // wrap_sql_for_export falls back to a bare SELECT (no COPY, no file) for extensions it
    // doesn't know how to export, and those files are left as they are.
    if !is_valid_export_extension(&working_path) {
        return Ok(working_path);
    }
    // Exports of consecutive rows joined end to end make the same file as one export of every row.
    // A Parquet file or a JSON array does not, and exports in one statement.
    let slice_bytes = matches!(
        working_path
            .extension()
            .and_then(|extension| extension.to_str()),
        Some("csv" | "tsv" | "jsonl" | "ndjson")
    )
    .then_some(EXPORT_SLICE_BYTES);
    with_df_db_manager(&db_path, |manager| {
        // A file error does not fit the connection's error type.
        // The export's own result comes back inside the Ok, for the second ? to return.
        manager.with_export_conn(|conn| Ok(publish_export(conn, &working_path, slice_bytes)))
    })??;

    Ok(working_path)
}

/// Bytes of the staged table, counted as text, that one export statement sorts.
///
/// DuckDB's sort fails once a table of wide rows outgrows the connection's memory limit, even
/// though other queries spill to disk. A slice this size usually sorts within the limit. Text size
/// does not bound what the sort allocates, though, and one huge row, many rows sharing a row id, or
/// many rows without one still go to a single statement that can run out of memory.
const EXPORT_SLICE_BYTES: u64 = 64 * 1024 * 1024;

/// Replace the file at `working_path` with the staged table in row order, in slices of about
/// `slice_bytes` when given. A concurrent reader never sees a partial file, and a failure leaves
/// the previous file in place with no scratch files beside it.
fn publish_export(
    conn: &Connection,
    working_path: &Path,
    slice_bytes: Option<u64>,
) -> Result<(), OxenError> {
    let (Some(dir), Some(file_name)) = (working_path.parent(), working_path.file_name()) else {
        return Err(OxenError::internal_error(format!(
            "Invalid export path: {working_path:?}"
        )));
    };
    // A failed COPY leaves its partial output behind, plus a tmp_ copy when the output existed.
    // Each COPY writes inside this directory, whose removal takes all of that with it.
    let scratch_dir = tempfile::Builder::new()
        .prefix(".oxentmp.export.")
        .tempdir_in(dir)?;
    let scratch = scratch_dir.path().join(file_name);
    let projection = build_export_projection(conn, TABLE_NAME)?;
    let Some(slice_bytes) = slice_bytes else {
        // Renaming one statement's output into place spares the disk a second copy of it.
        export_rows(conn, &projection, "", &scratch, true)?;
        let exported = NamedTempFile::from_parts(
            OpenOptions::new().write(true).open(&scratch)?,
            TempPath::try_from_path(&scratch)?,
        );
        return AtomicFile::new(working_path).move_from(exported, None);
    };
    AtomicFile::new(working_path).write_with(|writer| {
        for (slice, row_filter) in row_id_filters(conn, slice_bytes)?.iter().enumerate() {
            export_rows(conn, &projection, row_filter, &scratch, slice == 0)?;
            std::io::copy(&mut File::open(&scratch)?, writer)?;
            // DuckDB writes over an existing file through a tmp_ copy, which a fresh path avoids.
            util::fs::remove_file(&scratch)?;
        }
        Ok(())
    })
}

/// Export the staged rows that `row_filter` selects to `path` in row order, with a CSV or TSV
/// header row when `header` is true.
fn export_rows(
    conn: &Connection,
    projection: &str,
    row_filter: &str,
    path: &Path,
    header: bool,
) -> Result<(), duckdb::Error> {
    // Ordered so the committed file keeps the stable row order.
    // DuckDB UPDATEs physically relocate rows, so an unordered COPY
    // would reshuffle the file after any edit.
    let sql =
        format!("SELECT {projection} FROM '{TABLE_NAME}'{row_filter} ORDER BY {OXEN_ROW_ID_COL}");
    let query = wrap_sql_for_export_with_header(&sql, path, header);
    log::debug!("extracting file node to working dir query: {query:?}");
    conn.execute(&query, [])?;
    Ok(())
}

/// The `WHERE` clauses that split the staged table into ranges of row ids of about `slice_bytes`
/// each, in row order. Together they select every row, including any without a row id.
fn row_id_filters(conn: &Connection, slice_bytes: u64) -> Result<Vec<String>, duckdb::Error> {
    // Materialized so the running sum sorts only row ids and sizes, never the rows themselves.
    // The row is spelled out column by column because a bare table name means a column when one
    // shares its name.
    let starts: Vec<i64> = {
        let mut stmt = conn.prepare(&format!(
            "WITH row_bytes AS MATERIALIZED ( \
                 SELECT {OXEN_ROW_ID_COL}, strlen(CAST(row(*COLUMNS(*)) AS VARCHAR)) AS bytes \
                 FROM {TABLE_NAME}) \
             SELECT min({OXEN_ROW_ID_COL}) AS slice_start FROM ( \
                 SELECT {OXEN_ROW_ID_COL}, \
                 sum(bytes) OVER (ORDER BY {OXEN_ROW_ID_COL}) // {slice_bytes} AS slice \
                 FROM row_bytes) \
             GROUP BY slice HAVING min({OXEN_ROW_ID_COL}) IS NOT NULL ORDER BY slice_start"
        ))?;
        stmt.query_map([], |row| row.get(0))?
            .collect::<Result<_, _>>()?
    };
    // The first slice has no lower bound, since it starts at the smallest row id.
    let [_, bounds @ ..] = starts.as_slice() else {
        return Ok(vec![String::new()]);
    };
    let (Some(first), Some(last)) = (bounds.first(), bounds.last()) else {
        return Ok(vec![String::new()]);
    };
    let filters = std::iter::once(format!(" WHERE {OXEN_ROW_ID_COL} < {first}"))
        .chain(bounds.windows(2).map(|range| {
            format!(
                " WHERE {OXEN_ROW_ID_COL} >= {} AND {OXEN_ROW_ID_COL} < {}",
                range[0], range[1]
            )
        }))
        .chain(std::iter::once(format!(
            " WHERE {OXEN_ROW_ID_COL} >= {last} OR {OXEN_ROW_ID_COL} IS NULL"
        )))
        .collect();
    Ok(filters)
}

pub const VALID_EXPORT_EXTENSIONS: [&str; 6] = ["csv", "tsv", "parquet", "jsonl", "json", "ndjson"];

pub fn is_valid_export_extension(path: &Path) -> bool {
    let extension = path
        .extension()
        .unwrap_or_default()
        .to_str()
        .unwrap_or_default();
    VALID_EXPORT_EXTENSIONS.contains(&extension)
}

pub fn wrap_sql_for_export(sql: &str, path: &Path) -> String {
    wrap_sql_for_export_with_header(sql, path, true)
}

/// As [`wrap_sql_for_export`], leaving out the CSV or TSV header row when `header` is false.
fn wrap_sql_for_export_with_header(sql: &str, path: &Path, header: bool) -> String {
    let extension = path
        .extension()
        .unwrap_or_default()
        .to_str()
        .unwrap_or_default();
    match extension {
        "csv" => format!(
            "COPY ({}) TO '{}' (HEADER {header}, DELIMITER ',');",
            sql,
            path.to_string_lossy()
        ),
        "tsv" => format!(
            "COPY ({}) TO '{}' (HEADER {header}, DELIMITER '\t');",
            sql,
            path.to_string_lossy()
        ),
        "parquet" => format!(
            "COPY ({}) TO '{}' (FORMAT PARQUET);",
            sql,
            path.to_string_lossy()
        ),
        "jsonl" | "ndjson" => format!(
            "COPY ({}) TO '{}' (FORMAT JSON);",
            sql,
            path.to_string_lossy()
        ),
        "json" => format!(
            "COPY ({}) TO '{}' (FORMAT JSON, ARRAY true);",
            sql,
            path.to_string_lossy()
        ),
        _ => sql.to_string(),
    }
}

/// Build the explicit `SELECT` projection used when exporting the staged DuckDB
/// table to the working tree, omitting the oxen-internal columns
/// ([`EXCLUDE_OXEN_COLS`]).
///
/// Columns whose DuckDB `data_type` is `JSON` or `JSON[]` are wrapped so that a
/// stored value which isn't valid JSON is preserved as a JSON string rather than
/// aborting the export:
///
/// ```sql
/// CASE WHEN "col" IS NULL OR json_valid(CAST("col" AS VARCHAR))
///      THEN "col"
///      ELSE to_json(CAST("col" AS VARCHAR)) END AS "col"
/// ```
///
/// Rows written before insert-time JSON validation was added can hold raw
/// non-JSON text in JSON-typed columns. `COPY ... (FORMAT JSON)` re-parses each
/// value and throws a "Malformed JSON" error on those, failing the whole
/// data-frame export. `json_valid` returns false (it does not throw) on invalid
/// input, so the wrap is a no-op for valid data and only rewrites
/// genuinely-corrupt values. Only the JSON writer (jsonl/ndjson/json) re-parses
/// these values; the csv/tsv/parquet export paths are unaffected, and this
/// projection is a safe identity for them.
///
/// Columns are emitted in `ordinal_position` order so the exported schema matches
/// the table.
fn build_export_projection(conn: &Connection, table_name: &str) -> Result<String, duckdb::Error> {
    build_export_projection_excluding(conn, table_name, &EXCLUDE_OXEN_COLS)
}

/// As [`build_export_projection`], but omits exactly the columns in `exclude`
/// rather than the current [`EXCLUDE_OXEN_COLS`]. Recovering a table left by an
/// older version passes the full historical internal-column set
/// ([`LEGACY_AND_CURRENT_INTERNAL_COLS`]) so legacy tracking columns
/// (`_oxen_diff_status`, `_oxen_diff_hash`) don't leak into the export as user
/// data.
fn build_export_projection_excluding(
    conn: &Connection,
    table_name: &str,
    exclude: &[&str],
) -> Result<String, duckdb::Error> {
    let cols_query = format!(
        "SELECT column_name, data_type FROM information_schema.columns \
         WHERE table_name = '{table_name}' ORDER BY ordinal_position"
    );

    let cols: Vec<(String, String)> = {
        let mut stmt = conn.prepare(&cols_query)?;
        stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .filter_map(Result::ok)
        .collect()
    };

    let projection: Vec<String> = cols
        .into_iter()
        .filter(|(name, _)| !exclude.contains(&name.as_str()))
        .map(|(name, data_type)| {
            if data_type == "JSON" || data_type == "JSON[]" {
                json_tolerant_export_expr(&name)
            } else {
                df_db::quote_ident(&name)
            }
        })
        .collect();

    Ok(projection.join(", "))
}

/// Projection expression for a single `JSON`/`JSON[]` column that tolerates a
/// stored value which isn't valid JSON. `json_valid` returns false (never throws)
/// on invalid input, so valid values pass through unchanged (the `THEN` branch)
/// and only genuinely-corrupt values are rewritten into a valid JSON string (the
/// `ELSE` branch). See [`build_export_projection`] for why corrupt values exist.
fn json_tolerant_export_expr(name: &str) -> String {
    let ident = df_db::quote_ident(name);
    format!(
        "CASE WHEN {ident} IS NULL OR json_valid(CAST({ident} AS VARCHAR)) \
         THEN {ident} ELSE to_json(CAST({ident} AS VARCHAR)) END AS {ident}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db::data_frames::df_db;
    use crate::test;

    /// The export projection must wrap `JSON` and `JSON[]` columns in the
    /// invalid-JSON-tolerant `CASE` expression, project everything else as-is,
    /// drop the oxen-internal columns, and preserve `ordinal_position` order.
    #[test]
    fn test_build_export_projection_wraps_json_columns() -> Result<(), OxenError> {
        if std::env::consts::OS == "windows" {
            return Ok(());
        }
        test::run_empty_dir_test(|dir| {
            let conn = df_db::get_connection(&dir.join("db"))?;
            // Column order here is the order information_schema reports.
            conn.execute(
                &format!(
                    "CREATE TABLE {TABLE_NAME} (\
                       \"name\" VARCHAR, \
                       \"meta\" JSON, \
                       \"count\" BIGINT, \
                       \"tags\" JSON[], \
                       \"{oxen_id}\" VARCHAR, \
                       \"{eval_status}\" VARCHAR)",
                    oxen_id = crate::constants::OXEN_ID_COL,
                    eval_status = crate::constants::EVAL_STATUS_COL,
                ),
                [],
            )?;

            let projection = build_export_projection(&conn, TABLE_NAME)?;

            let expected = format!(
                "\"name\", {}, \"count\", {}",
                json_tolerant_export_expr("meta"),
                json_tolerant_export_expr("tags"),
            );
            assert_eq!(projection, expected);

            // The wrap must reference json_valid / to_json so a corrupt value
            // can't abort the COPY ... (FORMAT JSON) re-serialization.
            assert!(projection.contains("json_valid"));
            assert!(projection.contains("to_json"));
            // Oxen-internal columns are dropped, never emitted.
            assert!(!projection.contains(crate::constants::OXEN_ID_COL));
            assert!(!projection.contains(crate::constants::EVAL_STATUS_COL));
            Ok(())
        })
    }

    /// The tolerant `CASE` wrap must turn a value that isn't valid JSON into a
    /// JSON string that survives `COPY ... (FORMAT JSON)`, while valid values
    /// pass through untouched. DuckDB 1.5.2 validates JSON on every ingestion
    /// path (insert, cast, `read_json`, `read_parquet`), so the corrupt
    /// JSON-column state this guards against can only originate from data
    /// written by older engines and can't be synthesized here. We instead
    /// exercise the exact projection SQL: `CAST(json_col AS VARCHAR)` yields the
    /// raw stored bytes, so feeding the wrap a `VARCHAR` reproduces the runtime
    /// behavior on those bytes.
    #[test]
    fn test_json_tolerant_export_neutralizes_invalid_json() -> Result<(), OxenError> {
        if std::env::consts::OS == "windows" {
            return Ok(());
        }
        test::run_empty_dir_test(|dir| {
            let conn = df_db::get_connection(&dir.join("db"))?;
            // 'Insufficient credits' mimics a legacy value: a plain string
            // stored in a JSON-typed column; '{"a":1}' is genuinely valid
            // JSON; NULL takes the IS NULL guard.
            conn.execute("CREATE TABLE t (v VARCHAR, ord INTEGER)", [])?;
            conn.execute(
                "INSERT INTO t VALUES ('Insufficient credits', 1), ('{\"a\":1}', 2), (NULL, 3)",
                [],
            )?;

            let expr = json_tolerant_export_expr("v");
            let out = dir.join("out.jsonl");
            let query = wrap_sql_for_export(&format!("SELECT {expr} FROM t ORDER BY ord"), &out);

            // Must NOT raise "Malformed JSON" the way a bare `SELECT v` would on
            // a corrupt JSON column.
            conn.execute(&query, [])?;

            // Bad value is emitted as a valid JSON string, not raw text.
            let content = std::fs::read_to_string(&out)?;
            assert!(
                content.contains("{\"v\":\"Insufficient credits\"}"),
                "expected the invalid value to be wrapped as a JSON string, got:\n{content}"
            );
            assert!(
                content.contains("{\"v\":{\"a\":1}}"),
                "expected valid JSON to pass through unchanged, got:\n{content}"
            );

            // Output round-trips: read_json re-parses it without error.
            let count: i64 = conn.query_row(
                &format!(
                    "SELECT count(*) FROM read_json('{}')",
                    out.to_string_lossy()
                ),
                [],
                |row| row.get(0),
            )?;
            assert_eq!(count, 3);
            Ok(())
        })
    }

    /// Runs the export projection against a real `JSON[]` column to confirm the
    /// array round-trips — its CASE unifies a `JSON[]` (`THEN`) with a scalar
    /// `JSON` (`ELSE`), which only surfaces when the projection actually executes.
    #[test]
    fn test_export_executes_on_json_array_column() -> Result<(), OxenError> {
        if std::env::consts::OS == "windows" {
            return Ok(());
        }
        test::run_empty_dir_test(|dir| {
            let conn = df_db::get_connection(&dir.join("db"))?;
            conn.execute(
                &format!("CREATE TABLE {TABLE_NAME} (name VARCHAR, tags JSON[])"),
                [],
            )?;
            conn.execute(
                &format!(
                    "INSERT INTO {TABLE_NAME} VALUES ('a', ['{{\"k\":1}}', '[2,3]']), ('b', NULL)"
                ),
                [],
            )?;

            let projection = build_export_projection(&conn, TABLE_NAME)?;
            assert_eq!(
                projection,
                format!("\"name\", {}", json_tolerant_export_expr("tags"))
            );

            let out = dir.join("out.jsonl");
            let query = wrap_sql_for_export(
                &format!("SELECT {projection} FROM {TABLE_NAME} ORDER BY name"),
                &out,
            );
            // Must type-unify (JSON[] THEN vs scalar JSON ELSE) and execute.
            conn.execute(&query, [])?;

            // The valid array round-trips as a JSON array, not a stringified blob.
            let content = std::fs::read_to_string(&out)?;
            assert!(
                content.contains("{\"name\":\"a\",\"tags\":[{\"k\":1},[2,3]]}"),
                "expected the JSON[] value to round-trip as an array, got:\n{content}"
            );

            let count: i64 = conn.query_row(
                &format!(
                    "SELECT count(*) FROM read_json('{}')",
                    out.to_string_lossy()
                ),
                [],
                |row| row.get(0),
            )?;
            assert_eq!(count, 2);
            Ok(())
        })
    }

    /// DuckDB's sort fails once a table of wide rows outgrows the connection's memory limit. An
    /// export sliced by row bytes stays within the limit and writes the same bytes as one statement.
    /// A slice that still runs out of memory leaves the previous file in place.
    #[test]
    fn test_export_sliced_by_row_bytes_fits_memory_limit() -> Result<(), OxenError> {
        if std::env::consts::OS == "windows" {
            return Ok(());
        }
        test::run_empty_dir_test(|dir| {
            let conn = df_db::get_connection(&dir.join("db"))?;
            // The first 30,000 rows are wide, and slices of equal row counts would not fit in memory.
            // A column shares the table's name, the update moves rows to the end, and the delete
            // leaves a gap in the row ids, because the slicing has to handle each of those.
            conn.execute_batch(&format!(
                "SET memory_limit = '64MiB'; \
                 CREATE TABLE {TABLE_NAME} AS SELECT '' AS {TABLE_NAME}, \
                 CASE WHEN range < 30000 THEN repeat('x', 2000) ELSE '' END || range AS name, \
                 [range] AS tags, range + 1 AS {OXEN_ROW_ID_COL} FROM range(60000); \
                 UPDATE {TABLE_NAME} SET tags = [0] WHERE {OXEN_ROW_ID_COL} % 7 = 0; \
                 DELETE FROM {TABLE_NAME} WHERE {OXEN_ROW_ID_COL} BETWEEN 100 AND 400;"
            ))?;
            let working_dir = dir.join("working");
            util::fs::create_dir_all(&working_dir)?;
            let whole_path = working_dir.join("whole.jsonl");
            let sliced_path = working_dir.join("sliced.jsonl");

            let err = publish_export(&conn, &whole_path, None)
                .expect_err("one statement over the whole table runs out of memory");
            assert!(
                err.to_string().contains("Out of Memory"),
                "expected an out of memory error, got {err}"
            );
            let slice_bytes = 8 * 1024 * 1024;
            assert!(row_id_filters(&conn, slice_bytes)?.len() > 1);
            publish_export(&conn, &sliced_path, Some(slice_bytes))?;
            conn.execute_batch("SET memory_limit = '1GiB'")?;
            publish_export(&conn, &whole_path, None)?;
            assert!(
                std::fs::read(&sliced_path)? == std::fs::read(&whole_path)?,
                "the sliced JSON Lines export differs from one statement's"
            );

            // A sliced CSV matches one statement's export, has one header row, and puts the row
            // without a row id last.
            conn.execute_batch(&format!(
                "SET memory_limit = '64MiB'; \
                 DELETE FROM {TABLE_NAME} WHERE {OXEN_ROW_ID_COL} > 1000; \
                 INSERT INTO {TABLE_NAME} VALUES ('', 'no row id', [1], NULL);"
            ))?;
            let whole_path = working_dir.join("whole.csv");
            let sliced_path = working_dir.join("sliced.csv");
            let slice_bytes = 256 * 1024;
            assert!(row_id_filters(&conn, slice_bytes)?.len() > 1);
            publish_export(&conn, &whole_path, None)?;
            publish_export(&conn, &sliced_path, Some(slice_bytes))?;
            let sliced = std::fs::read_to_string(&sliced_path)?;
            assert!(
                sliced == std::fs::read_to_string(&whole_path)?,
                "the sliced CSV export differs from one statement's"
            );
            assert_eq!(sliced.matches("name,tags").count(), 1);
            assert!(sliced.trim_end().ends_with("no row id,[1]"));

            // Wide rows without a row id all land in the last slice, which runs out of memory after
            // the earlier slices succeed. The previous file stays and no scratch file is left.
            conn.execute_batch(&format!(
                "INSERT INTO {TABLE_NAME} SELECT '', repeat('y', 2000) || range, [range], NULL \
                 FROM range(30000);"
            ))?;
            assert!(row_id_filters(&conn, slice_bytes)?.len() > 1);
            let err = publish_export(&conn, &sliced_path, Some(slice_bytes))
                .expect_err("the last slice runs out of memory");
            assert!(err.to_string().contains("Out of Memory"), "{err}");
            assert!(
                std::fs::read_to_string(&sliced_path)? == sliced,
                "a failed export changed the previous file"
            );
            let mut left = std::fs::read_dir(&working_dir)?
                .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
                .collect::<Result<Vec<_>, std::io::Error>>()?;
            left.sort();
            assert_eq!(
                left,
                ["sliced.csv", "sliced.jsonl", "whole.csv", "whole.jsonl"]
            );
            Ok(())
        })
    }
}
