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
use crate::core::staged::staged_db_manager::existing_staged_db_manager;
use crate::core::v_latest::workspaces::files::{self, current_committed_file};
use crate::repositories::workspaces::data_frames::{
    IndexStatus, duckdb_path_in_dir, index_sources_at, index_status, record_read_only_index,
};
use crate::repositories::workspaces::{
    list_dirs as list_workspace_dirs, read_config as read_workspace_config,
};
use crate::tasks;
use std::fs::{File, OpenOptions};
use tempfile::{NamedTempFile, TempPath};

use crate::model::merkle_tree::node::{FileNode, MerkleTreeNode, StagedMerkleTreeNode};
use crate::model::metadata::generic_metadata::GenericMetadata;
use crate::model::workspace::WorkspaceConfig;
use crate::model::{
    Commit, EntryDataType, LocalRepository, MerkleHash, Schema, StagedEntryStatus, Workspace,
};
use crate::repositories;
use crate::util::fs::AtomicFile;
use crate::{error::OxenError, util};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

pub mod columns;
pub mod rows;
pub mod schemas;

/// The DuckDB path of the staged table of the data frame at `path`, for an edit made under the
/// workspace's lock. Fails with `WorkspaceStaleStagedIndex` unless the table is the table of the
/// file the workspace has at `path`: a table of another file, such as one a rebase or an upload
/// moved the workspace past, would take the edit, and the next commit would write that file's rows
/// over the one at the path.
fn staged_table_for_edit(workspace: &Workspace, path: &Path) -> Result<PathBuf, OxenError> {
    if !repositories::workspaces::data_frames::is_indexed(workspace, path)? {
        return Err(OxenError::WorkspaceStaleStagedIndex(
            format!(
                "The data frame {path:?} is not indexed from the file the workspace has there \
                 now. Index it again before editing it."
            )
            .into(),
        ));
    }
    Ok(repositories::workspaces::data_frames::duckdb_path(
        workspace, path,
    ))
}

/// Stage an edit to a data frame's tabular schema, applying `mutate` to the
/// schema on its staged file node. Returns the updated schema.
pub(crate) fn stage_schema_metadata_update<F>(
    repo: &LocalRepository,
    workspace: &Workspace,
    file_path: &Path,
    mutate: F,
) -> Result<Schema, OxenError>
where
    F: FnOnce(&mut Schema) -> Result<(), OxenError>,
{
    let path = util::fs::path_relative_to_dir(file_path, &workspace.workspace_repo.path)?;
    // Read everything the edit needs before taking the staged-db write lock.
    let committed_node = repositories::tree::get_file_by_path(repo, &workspace.commit, &path)?;
    let table_schema = staged_table_schema(workspace, &path)?;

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
}

/// Schema of the workspace's staged DuckDB table, or `None` if the data frame was never indexed or
/// its table was built from another file, whose columns are that file's. A db file without the
/// staged table also yields `None`: its empty schema would wipe the committed metadata.
fn staged_table_schema(workspace: &Workspace, path: &Path) -> Result<Option<Schema>, OxenError> {
    if matches!(
        index_status(workspace, path)?,
        IndexStatus::Missing | IndexStatus::OtherFile
    ) {
        return Ok(None);
    }
    let db_path = repositories::workspaces::data_frames::duckdb_path(workspace, path);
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

/// Whether a non-editable workspace holds a queryable index of `path` built from the file whose
/// hash is `file_hash`.
pub(crate) fn is_queryable_data_frame_indexed_by_hash(
    repo: &LocalRepository,
    file_hash: MerkleHash,
    path: &Path,
) -> Result<bool, OxenError> {
    Ok(find_queryable_workspace(repo, file_hash, path)?.is_some())
}

/// The non-editable workspace holding a fully-indexed queryable table of `path` built from the file
/// whose hash is `file_hash`, or `None` when no workspace holds one. Reads each workspace's config,
/// opens the index of `path` only in a non-editable workspace whose config doesn't record its
/// indexes, and loads each workspace whose index may hold the file, until one matches. When none
/// matches, a failure to read a workspace that might have is returned, since that workspace may
/// hold the index. An index DuckDB can't read, in a workspace that keeps no record, counts as
/// missing: every lookup of `path` reads it, so failing would block lookups at every commit.
fn find_queryable_workspace(
    repo: &LocalRepository,
    file_hash: MerkleHash,
    path: &Path,
) -> Result<Option<Workspace>, OxenError> {
    let key = util::fs::to_unix_str(path);
    let mut first_error = None;
    for workspace_dir in list_workspace_dirs(repo)? {
        let config = match read_workspace_config(&workspace_dir) {
            Ok(Some(config)) => config,
            // A workspace dir with no config is one being created or torn down.
            Ok(None) => continue,
            Err(e) => {
                first_error.get_or_insert(e);
                continue;
            }
        };
        if config.is_editable {
            continue;
        }
        let Some(sources_recorded) = index_of_file(&workspace_dir, &config, path, &key, file_hash)
        else {
            continue;
        };
        let workspace = match repositories::workspaces::get_by_dir(repo, &workspace_dir) {
            Ok(Some(workspace)) => workspace,
            Ok(None) => continue,
            // A workspace that cannot be loaded, such as one pinned to a commit the repo lacks,
            // cannot answer a query.
            Err(e) => {
                tracing::debug!(
                    file.path = %workspace_dir.display(),
                    exception.message = ?e,
                    "Skipping a read-only workspace that cannot be loaded"
                );
                continue;
            }
        };
        match workspace_holds_file(repo, &workspace, path, file_hash, sources_recorded) {
            Ok(true) => return Ok(Some(workspace)),
            Ok(false) => {}
            Err(e) => {
                first_error.get_or_insert(e);
            }
        }
    }
    first_error.map_or(Ok(None), Err)
}

/// Whether the read-only workspace in `workspace_dir`, whose config is `config`, may hold a
/// complete index of `path` built from the file whose hash is `file_hash`: `Some(true)` for an
/// index that records that file as its source, `Some(false)` for one built before indexes recorded
/// their sources, and `None` when it holds no such index or DuckDB can't read the one it holds.
/// `key` is `path` as the record keys it.
fn index_of_file(
    workspace_dir: &Path,
    config: &WorkspaceConfig,
    path: &Path,
    key: &str,
    file_hash: MerkleHash,
) -> Option<bool> {
    if let Some(indexed_files) = &config.indexed_files {
        // The workspace records each complete index it holds, so one it doesn't record is missing,
        // partial, or being rebuilt.
        return (indexed_files.get(key) == Some(&file_hash)).then_some(true);
    }
    // A missing table doesn't count, nor does a partial one left by an interrupted index, which
    // the caller rebuilds rather than serve a table the read path can't bind.
    let db_path = duckdb_path_in_dir(workspace_dir, path);
    match index_sources_at(&db_path) {
        Ok(ControlFlow::Continue(Some(sources))) => sources.contains(&file_hash).then_some(true),
        Ok(ControlFlow::Continue(None)) => Some(false),
        Ok(ControlFlow::Break(_)) => None,
        Err(e) => {
            tracing::warn!(
                file.path = %db_path.display(),
                exception.message = ?e,
                "Failed to read a queryable index's sources"
            );
            None
        }
    }
}

/// Whether read-only `workspace` already holds a complete index of `path` built from the file its
/// commit has there, for a caller that holds its index lock and would otherwise rebuild it.
pub(crate) fn read_only_index_is_current(
    workspace: &Workspace,
    path: &Path,
) -> Result<bool, OxenError> {
    let repo = &workspace.base_repo;
    let Some(file) = repositories::tree::get_file_by_path(repo, &workspace.commit, path)? else {
        return Ok(false);
    };
    let workspace_dir = workspace.dir();
    let Some(config) = read_workspace_config(&workspace_dir)? else {
        return Ok(false);
    };
    let key = util::fs::to_unix_str(path);
    if index_of_file(&workspace_dir, &config, path, &key, *file.hash()).is_none() {
        return Ok(false);
    }
    // The index is of the commit's file, whether it records its sources or predates them.
    workspace_holds_file(repo, workspace, path, *file.hash(), true)
}

/// Whether `workspace`'s index of `path` holds the rows of the file whose hash is `file_hash`: an
/// index that recorded no sources is of the file its commit has there, and the workspace stages
/// nothing at `path`, which an older release let a read-only workspace do without recording it in
/// the index.
fn workspace_holds_file(
    repo: &LocalRepository,
    workspace: &Workspace,
    path: &Path,
    file_hash: MerkleHash,
    sources_recorded: bool,
) -> Result<bool, OxenError> {
    let of_file = sources_recorded
        || repositories::tree::get_file_by_path(repo, &workspace.commit, path)?
            .is_some_and(|file| *file.hash() == file_hash);
    if !of_file {
        return Ok(false);
    }
    // Only a workspace whose index is of the file opens its staged db, so one holding another
    // file's index can't fail the lookup.
    Ok(
        match existing_staged_db_manager(&workspace.workspace_repo)? {
            Some(staged_db) => staged_db.read_from_staged_db(path)?.is_none(),
            None => true,
        },
    )
}

/// The non-editable workspace holding a queryable index of `path` built from the file whose hash is
/// `file_hash`, failing with `QueryableWorkspaceNotFound` when no workspace holds one.
pub(crate) fn get_queryable_data_frame_workspace_by_hash(
    repo: &LocalRepository,
    file_hash: MerkleHash,
    path: &Path,
) -> Result<Workspace, OxenError> {
    find_queryable_workspace(repo, file_hash, path)?.ok_or(OxenError::QueryableWorkspaceNotFound)
}

/// The non-editable workspace holding a queryable index of the file `commit` has at `path`. Refuses
/// a file type DuckDB cannot index, and fails with `QueryableWorkspaceNotFound` when no workspace
/// holds one.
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
    get_queryable_data_frame_workspace_by_hash(repo, *file_node.hash(), path)
}

pub(crate) async fn index(workspace: &Workspace, path: &Path) -> Result<(), OxenError> {
    let (file_hash, extension, db_path, parent) = {
        let workspace = workspace.clone();
        let path = path.to_path_buf();
        tasks::spawn_blocking(move || -> Result<_, OxenError> {
            let path = path.as_path();
            // A read-only workspace's index is of its commit's file. Whatever an older release let
            // it stage at the path is deleted once the rebuilt table commits, below.
            let file_node = if workspace.is_editable {
                files::get_file(&workspace, path)?
            } else {
                repositories::tree::get_file_by_path(&workspace.base_repo, &workspace.commit, path)?
            }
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

    let read_only = (!workspace.is_editable).then(|| (workspace.clone(), path.to_path_buf()));
    // DuckDB indexing is blocking file IO plus a full parse, so run it off the async runtime per
    // the sync-core / async-edge policy. The DuckDB connection lives entirely inside the closure
    // (it never crosses an `.await`), and `version_file` is held on the async side until the
    // blocking work finishes, so a materialized S3 temp file outlives the read.
    tasks::spawn_blocking(move || -> Result<(), OxenError> {
        if let Some((workspace, path)) = &read_only {
            record_read_only_index(workspace, path, None)?;
        }
        let checkpointed = with_df_db_manager(&db_path, |manager| {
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
                        match conn.execute_batch("CHECKPOINT") {
                            Ok(()) => Ok(true),
                            Err(e) => {
                                log::warn!(
                                    "index: CHECKPOINT after build failed for {db_path:?}: {e}"
                                );
                                Ok(false)
                            }
                        }
                    }
                    Err(e) => {
                        let _ = conn.execute_batch("ROLLBACK");
                        let _ = df_db::drop_table(conn, TABLE_NAME);
                        Err(e)
                    }
                }
            })
        })?;
        // Delete a read-only workspace's staged entry at the path (only an older release could
        // have left one) only after the rebuilt table commits. While it exists,
        // `find_queryable_workspace` passes over this workspace, so a table holding edited rows is
        // never served as the commit's file, even when the rebuild fails before replacing it.
        if let Some((workspace, path)) = &read_only {
            if let Some(staged_db) = existing_staged_db_manager(&workspace.workspace_repo)? {
                staged_db.delete_entry_and_empty_ancestors(path)?;
            }
            // A table still only in DuckDB's WAL is lost when a crash leaves a WAL it can't
            // replay, so only a checkpointed one is recorded. An unrecorded one gets rebuilt.
            if checkpointed {
                record_read_only_index(workspace, path, Some(file_hash))?;
            }
        }
        Ok(())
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
/// holds that file's rows, and only while holding the workspace's lock. Afterward it is complete and
/// exports/commits like any freshly indexed table. Fails with
/// [`OxenError::WorkspaceStaleStagedIndex`], changing nothing, when the table has no user columns to
/// recover or the data frame's format cannot be exported.
pub(crate) fn rebuild_preserving_rows(workspace: &Workspace, path: &Path) -> Result<(), OxenError> {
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
                        tracing::warn!(
                            file.path = %db_path.display(),
                            exception.message = %e,
                            "Could not checkpoint a rebuilt data frame table"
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
    if !outcome? {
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

/// [`rebuild_preserving_rows`] off the async worker.
pub(crate) async fn reindex_preserving_rows(
    workspace: &Workspace,
    path: &Path,
) -> Result<(), OxenError> {
    let (workspace, path) = (workspace.clone(), path.to_path_buf());
    tasks::spawn_blocking(move || rebuild_preserving_rows(&workspace, &path)).await?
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
pub(crate) fn db_parent(db_path: &Path) -> Result<&Path, OxenError> {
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
