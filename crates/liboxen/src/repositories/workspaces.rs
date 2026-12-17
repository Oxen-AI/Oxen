use crate::config::RepositoryConfig;
use crate::constants::OXEN_HIDDEN_DIR;
use crate::core;
use crate::core::db::data_frames::df_db;
use crate::core::repo_locks::{self, WorkspaceGuard};
use crate::core::staged::staged_db_manager::{
    close_staged_db, existing_staged_db_manager, get_staged_db_manager,
};
use crate::core::workspaces::workspace_name_index;
use crate::error::OxenError;
use crate::model::entry::metadata_entry::{WorkspaceChanges, WorkspaceMetadataEntry};
use crate::model::{MetadataEntry, StagedData, StagedEntryStatus};
use crate::repositories;
use crate::repositories::entries;
use crate::repositories::merkle_tree::node::{EMerkleTreeNode, StagedMerkleTreeNode};
use crate::repositories::metadata::{from_dir_node, from_file_node};
use crate::tasks;
use crate::util;

use crate::model::{Commit, LocalRepository, Workspace, workspace::WorkspaceConfig};
use crate::util::fs::AtomicFile;
use crate::view::entries::EMetadataEntry;
use time::OffsetDateTime;

pub mod data_frames;
pub mod df;
pub mod files;
pub mod status;
pub mod upload;

pub use df::df;
pub use upload::upload;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex as StdMutex, PoisonError};
use std::time::Duration;
use tokio::sync::Mutex as TokioMutex;
use uuid::Uuid;

/// Loads a workspace from the filesystem. Must call create() first to create the workspace.
///
/// Accepts either a workspace ID or a workspace name. Tries ID-based lookup first (O(1)),
/// then falls back to name lookup (O(1) with index, O(n) without).
///
/// Returns None if the workspace does not exist.
pub fn get(
    repo: &LocalRepository,
    workspace_id: impl AsRef<str>,
) -> Result<Option<Workspace>, OxenError> {
    let workspace_id = workspace_id.as_ref();
    let workspace_id_hash = util::hasher::hash_str_sha256(workspace_id);
    log::debug!("workspace::get workspace_id: {workspace_id:?} hash: {workspace_id_hash:?}");

    // First try: treat input as a workspace ID (O(1) directory lookup)
    let workspace_dir = Workspace::workspace_dir(repo, &workspace_id_hash);

    log::debug!("workspace::get directory: {workspace_dir:?}");
    if Workspace::existing_config_path_from_dir(&workspace_dir).is_some() {
        return get_by_dir(repo, workspace_dir);
    }

    // Second try: treat input as a workspace name (already returns a loaded Workspace)
    if let Some(workspace) = get_by_name(repo, workspace_id)? {
        return Ok(Some(workspace));
    }

    Ok(None)
}

/// [`get`], off the async worker.
pub async fn get_async(
    repo: &LocalRepository,
    workspace_id: &str,
) -> Result<Option<Workspace>, OxenError> {
    let repo = repo.clone();
    let workspace_id = workspace_id.to_string();
    tasks::spawn_blocking(move || get(&repo, workspace_id)).await?
}

pub fn get_by_dir(
    repo: &LocalRepository,
    workspace_dir: impl AsRef<Path>,
) -> Result<Option<Workspace>, OxenError> {
    let repo_config = RepositoryConfig::from_file(util::fs::config_filepath(&repo.path))?;
    load_from_dir(repo, workspace_dir.as_ref(), &repo_config)
}

/// The workspace in `workspace_dir`, or `None` when that directory holds no workspace config.
///
/// Takes `repo_config` rather than reading it, so loading many workspaces reads it once.
fn load_from_dir(
    repo: &LocalRepository,
    workspace_dir: &Path,
    repo_config: &RepositoryConfig,
) -> Result<Option<Workspace>, OxenError> {
    let Some(workspace_id) = workspace_dir.file_name().and_then(|name| name.to_str()) else {
        return Err(OxenError::internal_error(format!(
            "Workspace directory name is not valid UTF-8: {workspace_dir:?}"
        )));
    };

    let Some(config) = read_config(workspace_dir)? else {
        log::debug!("workspace::get workspace not found: {workspace_dir:?}");
        return Ok(None);
    };

    let Some(commit) = repositories::commits::get_by_id(repo, &config.workspace_commit_id)? else {
        return Err(OxenError::basic_str(format!(
            "Workspace {} has invalid commit_id {}",
            workspace_id, config.workspace_commit_id
        )));
    };

    Ok(Some(Workspace {
        id: config.workspace_id.unwrap_or(workspace_id.to_owned()),
        name: config.workspace_name,
        base_repo: repo.clone(),
        workspace_repo: LocalRepository::new_with_server_opts(
            workspace_dir,
            repo_config.clone(),
            repo.server_s3_opts(),
        )?,
        commit,
        is_editable: config.is_editable,
        created_at: config.created_at,
    }))
}

/// Config of the workspace whose directory is `workspace_dir`, or `None` when that directory holds
/// no workspace config. Much cheaper than [`get_by_dir`], which also resolves the pinned commit and
/// builds two `LocalRepository` values — prefer this when only the config's own fields are needed.
pub(crate) fn read_config(workspace_dir: &Path) -> Result<Option<WorkspaceConfig>, OxenError> {
    let Some(config_path) = Workspace::existing_config_path_from_dir(workspace_dir) else {
        return Ok(None);
    };

    let config_contents = util::fs::read_from_path(&config_path)?;
    let config = toml::from_str(&config_contents)
        .map_err(|e| OxenError::basic_str(format!("Failed to parse workspace config: {e}")))?;
    Ok(Some(config))
}

pub fn get_by_name(
    repo: &LocalRepository,
    workspace_name: impl AsRef<str>,
) -> Result<Option<Workspace>, OxenError> {
    let workspace_name = workspace_name.as_ref();

    // Fast path: use the name index if it exists (O(1))
    if workspace_name_index::index_exists(repo) {
        let idx = workspace_name_index::get_index(repo)?;
        let maybe_id = idx.get_id_by_name(workspace_name)?;
        if let Some(id) = maybe_id {
            let id_hash = util::hasher::hash_str_sha256(&id);
            let workspace_dir = Workspace::workspace_dir(repo, &id_hash);
            let result = get_by_dir(repo, &workspace_dir)?;
            if result.is_some() {
                return Ok(result);
            }
            // Stale index entry: workspace dir no longer exists. Clean it up.
            log::warn!(
                "workspace_name_index: stale entry for name '{workspace_name}' -> id '{id}', removing"
            );
            idx.delete(workspace_name)?;
        }
        return Ok(None);
    }

    // Slow path: iterate all workspaces (O(n)), used when index hasn't been created yet. A
    // workspace whose config cannot be read reads as absent here rather than as an error, since
    // matching on a name means having read the name.
    Ok(iter_workspaces(repo)?.find(|workspace| workspace.name.as_deref() == Some(workspace_name)))
}

/// [`get_by_name`], off the async worker.
pub async fn get_by_name_async(
    repo: &LocalRepository,
    workspace_name: &str,
) -> Result<Option<Workspace>, OxenError> {
    let repo = repo.clone();
    let workspace_name = workspace_name.to_string();
    tasks::spawn_blocking(move || get_by_name(&repo, workspace_name)).await?
}

/// Creates a new workspace and saves it to the filesystem
pub fn create(
    base_repo: &LocalRepository,
    commit: &Commit,
    workspace_id: impl AsRef<str>,
    is_editable: bool,
) -> Result<Workspace, OxenError> {
    create_on_disk(base_repo, commit, workspace_id, None, is_editable)
}

pub async fn create_with_name(
    base_repo: &LocalRepository,
    commit: &Commit,
    workspace_id: impl AsRef<str>,
    workspace_name: Option<String>,
    is_editable: bool,
) -> Result<Workspace, OxenError> {
    let workspace_id = workspace_id.as_ref();

    // Materialize the name index before `create_on_disk` so the one-time
    // `rebuild_from_disk` doesn't observe (and pre-claim) the workspace we are
    // about to create — which would make the closing `put_if_absent` look like
    // a collision against ourselves.
    if workspace_name.is_some() {
        ensure_name_index(base_repo).await?;
    }

    let (base_repo, commit, workspace_id) =
        (base_repo.clone(), commit.clone(), workspace_id.to_string());
    tasks::spawn_blocking(move || {
        let workspace = create_on_disk(
            &base_repo,
            &commit,
            &workspace_id,
            workspace_name,
            is_editable,
        )?;

        // `put_if_absent` closes the TOCTOU between `validate_create_constraints`'s
        // `has_name` check and the write — two concurrent `create_with_name` calls
        // for the same name will both pass validation, but only one wins the atomic
        // insert; the loser rolls back its just-created workspace dir.
        if let Some(ref name) = workspace.name {
            let idx = workspace_name_index::get_index(&base_repo)?;
            if idx.put_if_absent(name, &workspace_id)?.is_some() {
                if let Err(e) = util::fs::remove_dir_all(&workspace.workspace_repo.path) {
                    log::error!(
                        "Failed to clean up workspace dir {:?} after losing name-index race: {e}",
                        workspace.workspace_repo.path
                    );
                }
                return Err(OxenError::WorkspaceAlreadyExists(name.to_string()));
            }
        }

        Ok(workspace)
    })
    .await?
}

/// Core sync workspace creation logic shared by `create` and `create_with_name`.
/// Handles validation, directory setup, and TOML config writing — but NOT name indexing.
fn create_on_disk(
    base_repo: &LocalRepository,
    commit: &Commit,
    workspace_id: impl AsRef<str>,
    workspace_name: Option<String>,
    is_editable: bool,
) -> Result<Workspace, OxenError> {
    let workspace_id = workspace_id.as_ref();
    let workspace_id_hash = util::hasher::hash_str_sha256(workspace_id);
    let workspace_dir = Workspace::workspace_dir(base_repo, &workspace_id_hash);
    let oxen_dir = workspace_dir.join(OXEN_HIDDEN_DIR);

    log::debug!("index::workspaces::create called! {oxen_dir:?}");

    if oxen_dir.exists() {
        log::debug!("index::workspaces::create already have oxen repo directory {oxen_dir:?}");
        return Err(OxenError::basic_str(format!(
            "Workspace {workspace_id} already exists"
        )));
    }

    // Validate name uniqueness and non-editable constraints
    if workspace_name.is_some() || !is_editable {
        validate_create_constraints(base_repo, commit, &workspace_name, is_editable)?;
    }

    log::debug!("index::workspaces::create Initializing oxen repo! 🐂");

    let workspace_repo = init_workspace_repo(base_repo, &workspace_dir)?;

    // Serialize the workspace config to TOML
    let created_at = OffsetDateTime::now_utc();
    let workspace_config = WorkspaceConfig {
        workspace_commit_id: commit.id.clone(),
        is_editable,
        workspace_name: workspace_name.clone(),
        workspace_id: Some(workspace_id.to_string()),
        created_at: Some(created_at),
        indexed_files: (!is_editable).then(BTreeMap::new),
    };

    write_config(&workspace_dir, &workspace_config)?;

    Ok(Workspace {
        id: workspace_id.to_owned(),
        name: workspace_name,
        base_repo: base_repo.clone(),
        workspace_repo,
        commit: commit.clone(),
        is_editable,
        created_at: Some(created_at),
    })
}

/// Validates name uniqueness and non-editable constraints before workspace creation.
/// Uses the name index for O(1) checks when available, falls back to iterating every workspace.
fn validate_create_constraints(
    base_repo: &LocalRepository,
    commit: &Commit,
    workspace_name: &Option<String>,
    is_editable: bool,
) -> Result<(), OxenError> {
    let has_index = workspace_name_index::index_exists(base_repo);

    // Fast path: use the index for name checks when we don't need to iterate for non-editable
    if has_index && is_editable {
        if let Some(name) = workspace_name {
            // Check name doesn't collide with an existing workspace name
            let idx = workspace_name_index::get_index(base_repo)?;
            if idx.has_name(name)? {
                return Err(OxenError::WorkspaceAlreadyExists(name.to_string()));
            }
            // Check name doesn't collide with an existing workspace ID
            let name_as_id_hash = util::hasher::hash_str_sha256(name);
            let name_as_id_dir = Workspace::workspace_dir(base_repo, &name_as_id_hash);
            if Workspace::existing_config_path_from_dir(&name_as_id_dir).is_some() {
                return Err(OxenError::WorkspaceAlreadyExists(name.to_string()));
            }
        }
        return Ok(());
    }

    // Slow path: iterate all workspaces (needed when index doesn't exist or !is_editable)
    for workspace in iter_workspaces(base_repo)? {
        if !is_editable {
            check_non_editable_workspace(&workspace, commit)?;
        }
        if let Some(name) = workspace_name {
            check_existing_workspace_name(&workspace, name)?;
        }
    }
    Ok(())
}

// Serializes the one-time name-index build per repo. Without it, concurrent
// first callers each run `rebuild_from_disk`, which clears the index and
// rescans disk. One of those rebuilds can land between another caller's config
// write and its `put_if_absent`, pre-claiming that caller's name from disk so
// it collides with itself and rolls back. Keyed by repo path, in-process.
static NAME_INDEX_LOCKS: LazyLock<StdMutex<HashMap<PathBuf, Arc<TokioMutex<()>>>>> =
    LazyLock::new(|| StdMutex::new(HashMap::new()));

fn name_index_lock_for(key: &Path) -> Arc<TokioMutex<()>> {
    // Poisoning only means a holder panicked; the map of Arc handles is still
    // sound, so recover the guard.
    let mut locks = NAME_INDEX_LOCKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    locks.entry(key.to_path_buf()).or_default().clone()
}

fn cleanup_name_index_lock(key: &Path) {
    let mut locks = NAME_INDEX_LOCKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(lock) = locks.get(key) {
        // The registry's handle is the only one left — no holder, no waiter — so
        // the entry can be dropped. A late caller simply gets a fresh mutex, which
        // is equivalent since nobody holds this one.
        if Arc::strong_count(lock) == 1 {
            locks.remove(key);
        }
    }
}

/// Ensures the workspace name index exists, lazily creating it if needed.
/// On first call for a repo, rebuilds the index from disk (one-time O(n))
/// on a blocking thread to avoid stalling the async runtime.
async fn ensure_name_index(repo: &LocalRepository) -> Result<(), OxenError> {
    let lock = name_index_lock_for(&repo.path);
    if workspace_name_index::index_exists(repo) && lock.try_lock().is_ok() {
        drop(lock);
        cleanup_name_index_lock(&repo.path);
        return Ok(());
    }
    let result = {
        let _guard = lock.lock().await;
        // Re-check under the lock: the first caller builds the index (creating the
        // dir), so everyone waiting behind it sees the dir and skips the rebuild.
        if workspace_name_index::index_exists(repo) {
            Ok(())
        } else {
            let repo_for_task = repo.clone();
            match tasks::spawn_blocking(move || {
                let result = (|| {
                    let idx = workspace_name_index::get_index(&repo_for_task)?;
                    idx.rebuild_from_disk(&repo_for_task)
                })();
                // `get_index` creates the index dir before the rebuild populates it,
                // so a failed build would leave a dir that `index_exists` reports as
                // ready. Remove it so the next call rebuilds instead of trusting an
                // empty index.
                if result.is_err() {
                    invalidate_name_index(&repo_for_task);
                }
                result
            })
            .await
            {
                Ok(rebuild_result) => rebuild_result.map_err(OxenError::from),
                Err(join_err) => {
                    // The blocking task panicked after `get_index` may have created
                    // the dir; invalidate so a retry rebuilds rather than trusting a
                    // never-populated index. The cleanup does filesystem IO, so it
                    // runs on a blocking thread rather than the async worker.
                    let repo_for_cleanup = repo.clone();
                    let _ = tasks::spawn_blocking(move || {
                        invalidate_name_index(&repo_for_cleanup);
                    })
                    .await;
                    Err(OxenError::basic_str(format!(
                        "spawn_blocking join error: {join_err}"
                    )))
                }
            }
        }
    };
    drop(lock);
    cleanup_name_index_lock(&repo.path);
    result
}

/// Removes a partially-built workspace name index so the next `ensure_name_index`
/// rebuilds it from disk. Evicts the cached DB handle around the removal of the index dir.
fn invalidate_name_index(repo: &LocalRepository) {
    workspace_name_index::remove_from_cache(repo);
    let dir = workspace_name_index::index_dir(repo);
    if dir.exists()
        && let Err(e) = util::fs::remove_dir_all(&dir)
    {
        log::error!("ensure_name_index: failed to remove partial index dir {dir:?}: {e}");
    }
    // Again after the removal, so no handle opened during it survives.
    workspace_name_index::remove_from_cache(repo);
}

/// A wrapper around Workspace that automatically deletes the workspace when dropped
pub struct TemporaryWorkspace {
    workspace: Workspace,
}

impl TemporaryWorkspace {
    /// Get a reference to the underlying workspace
    pub fn workspace(&self) -> &Workspace {
        &self.workspace
    }
}

impl std::ops::Deref for TemporaryWorkspace {
    type Target = Workspace;

    fn deref(&self) -> &Self::Target {
        &self.workspace
    }
}

impl Drop for TemporaryWorkspace {
    fn drop(&mut self) {
        // A drop can run on an async worker, which must not wait for the lock or the staged db.
        // An edit that still holds the lock, such as a commit whose caller stopped waiting, or a
        // caller that still has the staged db open, leaves the delete to a thread that waits. A
        // lock the drop took goes to that thread, so no edit starts on the workspace before the
        // delete.
        let guard = repo_locks::try_lock_workspace(&self.workspace);
        if let Some(guard) = &guard
            && delete_locked_with_close_wait(&self.workspace, guard, Duration::ZERO).is_ok()
        {
            return;
        }
        let workspace = self.workspace.clone();
        std::thread::spawn(move || {
            let guard = guard.unwrap_or_else(|| {
                futures::executor::block_on(repo_locks::take_workspace_lock(&workspace))
            });
            if let Err(e) = delete_locked(&workspace, &guard) {
                log::error!("Failed to delete temporary workspace: {e}");
            }
        });
    }
}

/// Creates a new temporary workspace that will be deleted when the reference is dropped
pub async fn create_temporary(
    base_repo: &LocalRepository,
    commit: &Commit,
) -> Result<TemporaryWorkspace, OxenError> {
    let workspace_id = Uuid::new_v4().to_string();
    let workspace_name = format!("temporary-{workspace_id}");
    let workspace =
        create_with_name(base_repo, commit, workspace_id, Some(workspace_name), true).await?;
    Ok(TemporaryWorkspace { workspace })
}

fn check_non_editable_workspace(workspace: &Workspace, commit: &Commit) -> Result<(), OxenError> {
    if workspace.commit.id == commit.id && !workspace.is_editable {
        return Err(OxenError::basic_str(format!(
            "A non-editable workspace already exists for commit {}",
            commit.id
        )));
    }
    Ok(())
}

fn check_existing_workspace_name(
    workspace: &Workspace,
    workspace_name: &str,
) -> Result<(), OxenError> {
    if workspace.name == Some(workspace_name.to_string()) || *workspace_name == workspace.id {
        return Err(OxenError::WorkspaceAlreadyExists(
            workspace_name.to_string(),
        ));
    }
    Ok(())
}

/// Directory of every workspace in the repository, without loading any workspace state. Pair with
/// [`read_config`] to filter on config fields before paying for a full [`get_by_dir`] load.
pub(crate) fn list_dirs(repo: &LocalRepository) -> Result<Vec<PathBuf>, OxenError> {
    let workspaces_dir = Workspace::workspaces_dir(repo);
    if !workspaces_dir.exists() {
        return Ok(Vec::new());
    }

    util::fs::list_dirs_in_dir(&workspaces_dir)
        .map_err(|e| OxenError::basic_str(format!("Error listing workspace directories: {e}")))
}

/// Every workspace in the repository, loaded from the filesystem on demand.
///
/// A directory that cannot be loaded is logged and skipped, so one damaged workspace costs its own
/// entry rather than every entry. Repository-level failures still propagate, since they say nothing
/// about any individual workspace.
fn iter_workspaces(
    repo: &LocalRepository,
) -> Result<impl Iterator<Item = Workspace> + '_, OxenError> {
    let workspace_dirs = list_dirs(repo)?;

    log::debug!(
        "workspace::iter_workspaces got {} workspaces",
        workspace_dirs.len()
    );

    // Read once for the whole walk: this is repository state, so a failure to read it is not
    // attributable to any one workspace and must not be skipped like one.
    let repo_config = RepositoryConfig::from_file(util::fs::config_filepath(&repo.path))?;

    Ok(workspace_dirs.into_iter().filter_map(move |workspace_dir| {
        load_from_dir(repo, &workspace_dir, &repo_config)
            .inspect_err(|e| {
                log::warn!("[Skip workspace] could not load {workspace_dir:?}: {e}");
            })
            .ok()
            .flatten()
    }))
}

pub async fn list(repo: &LocalRepository) -> Result<Vec<Workspace>, OxenError> {
    let repo = repo.clone();
    tasks::spawn_blocking(move || Ok(iter_workspaces(&repo)?.collect())).await?
}

/// The non-editable workspace at the commit `commit_id`, or `None` when there is none. Reads each
/// workspace's config and loads only the one that matches.
pub(crate) fn get_non_editable_by_commit_id(
    repo: &LocalRepository,
    commit_id: &str,
) -> Result<Option<Workspace>, OxenError> {
    for workspace_dir in list_dirs(repo)? {
        let config = match read_config(&workspace_dir) {
            Ok(Some(config)) => config,
            Ok(None) => continue,
            // As `iter_workspaces` does, one damaged workspace costs only its own entry.
            Err(e) => {
                tracing::warn!(
                    file.path = %workspace_dir.display(),
                    exception.message = ?e,
                    "Skipping a workspace whose config cannot be read"
                );
                continue;
            }
        };
        if !config.is_editable && config.workspace_commit_id == commit_id {
            return get_by_dir(repo, &workspace_dir);
        }
    }
    Ok(None)
}

/// Delete `workspace`, waiting for its lock without holding a thread. Takes the lock without
/// loading the workspace again, so a workspace whose config is unreadable or missing still deletes.
/// The delete runs as a task of its own, so it finishes even when the caller stops waiting for it.
pub async fn delete(workspace: &Workspace) -> Result<(), OxenError> {
    let workspace = workspace.clone();
    tasks::spawn(async move {
        let guard = repo_locks::take_workspace_lock(&workspace).await;
        tasks::spawn_blocking(move || delete_locked(&workspace, &guard)).await?
    })
    .await?
}

/// How long, in wall-clock time, a workspace delete waits for other callers to drop the staged db.
const STAGED_DB_CLOSE_WAIT: Duration = Duration::from_millis(200);

/// [`delete`] for a caller that holds `workspace`'s lock.
pub(crate) fn delete_locked(
    workspace: &Workspace,
    guard: &WorkspaceGuard,
) -> Result<(), OxenError> {
    delete_locked_with_close_wait(workspace, guard, STAGED_DB_CLOSE_WAIT)
}

/// [`delete_locked`], waiting up to `close_wait` for the staged db to close.
fn delete_locked_with_close_wait(
    workspace: &Workspace,
    _guard: &WorkspaceGuard,
    close_wait: Duration,
) -> Result<(), OxenError> {
    let workspace_id = workspace.id.to_string();
    let workspace_dir = workspace.dir();
    if !workspace_dir.exists() {
        return Err(OxenError::WorkspaceNotFound(workspace_id.into()));
    }

    log::debug!("workspace::delete cleaning up workspace dir: {workspace_dir:?}");

    // Close the staged db before anything else is mutated: a refusal here leaves the whole
    // workspace intact for the caller to retry.
    close_staged_db(&workspace.workspace_repo.path, close_wait)?;

    // Remove from name index before deleting the workspace directory
    if let Some(ref name) = workspace.name
        && workspace_name_index::index_exists(&workspace.base_repo)
    {
        match workspace_name_index::get_index(&workspace.base_repo) {
            Ok(idx) => {
                if let Err(e) = idx.delete(name) {
                    log::error!("workspace::delete error removing workspace index: {e:?}");
                }
            }
            Err(e) => log::error!("workspace::delete error finding workspace index: {e:?}"),
        }
    }

    // Drop cached DuckDB connections rooted in this workspace before removing the dir. On NFS,
    // unlinking a still-open file leaves a hidden .nfsXXXX entry that fails the rmdir with ENOTEMPTY.
    df_db::remove_df_db_from_cache_with_children(&workspace_dir)?;
    let removed = util::fs::remove_dir_all(&workspace_dir);
    // A reader without the lock may have opened the staged db while the removal ran, and its
    // handle would keep the removed files open for a workspace created later with the same id.
    core::staged::remove_from_cache_with_children(&workspace_dir)?;
    removed?;
    log::debug!("workspace::delete removed workspace dir: {workspace_dir:?}");

    Ok(())
}

pub fn clear(repo: &LocalRepository) -> Result<(), OxenError> {
    let workspaces_dir = Workspace::workspaces_dir(repo);
    if !workspaces_dir.exists() {
        return Ok(());
    }

    // Evict the name index DB handle from cache before removing the directory
    workspace_name_index::remove_from_cache(repo);
    // Drop the staged database handles under any workspace before removing the dir. Windows
    // refuses to remove a directory holding an open RocksDB.
    core::staged::remove_from_cache_with_children(&workspaces_dir)?;
    // Drop cached DuckDB connections under any workspace before removing the dir. On NFS,
    // unlinking a still-open file leaves a hidden .nfsXXXX entry that fails the rmdir with ENOTEMPTY.
    df_db::remove_df_db_from_cache_with_children(&workspaces_dir)?;

    let removed = util::fs::remove_dir_all(&workspaces_dir);
    // Again after the removal, so no handle opened during it survives.
    workspace_name_index::remove_from_cache(repo);
    removed
}

/// Point `workspace` at `new_commit_id`, waiting for its lock.
pub async fn update_commit(workspace: &Workspace, new_commit_id: &str) -> Result<(), OxenError> {
    let new_commit_id = new_commit_id.to_string();
    repo_locks::with_workspace_lock_blocking(workspace, move |workspace, guard| {
        update_commit_locked(workspace, &new_commit_id, guard)
    })
    .await
}

/// [`update_commit`] for a caller that holds `workspace`'s lock, retiring the data frame indexes
/// the move leaves out of date before it records the new commit.
pub(crate) fn update_commit_locked(
    workspace: &Workspace,
    new_commit_id: &str,
    guard: &WorkspaceGuard,
) -> Result<(), OxenError> {
    let changed = data_frames::files_changed_for_indexes(workspace, new_commit_id)?;
    data_frames::retire_indexes(workspace, &changed)?;
    write_commit_id_locked(workspace, new_commit_id, guard)
}

/// Records `new_commit_id` as `workspace`'s base commit, for a caller that holds its lock and has
/// already called [`data_frames::retire_indexes`] for the files the move changes.
pub(crate) fn write_commit_id_locked(
    workspace: &Workspace,
    new_commit_id: &str,
    _guard: &WorkspaceGuard,
) -> Result<(), OxenError> {
    let workspace_dir = workspace.dir();
    let Some(config_path) = Workspace::existing_config_path_from_dir(&workspace_dir) else {
        log::error!("Workspace config not found in {workspace_dir:?}");
        return Err(OxenError::WorkspaceNotFound(workspace.id.as_str().into()));
    };

    let config_contents = util::fs::read_from_path(&config_path)?;
    let mut config: WorkspaceConfig = toml::from_str(&config_contents).map_err(|e| {
        log::error!("Failed to parse workspace config: {config_path:?}, err: {e}");
        OxenError::internal_error(format!("Failed to parse workspace config: {e}"))
    })?;

    log::debug!(
        "Updating workspace {} commit from {} to {}",
        workspace.id,
        config.workspace_commit_id,
        new_commit_id
    );
    config.workspace_commit_id = new_commit_id.to_string();

    write_config(&workspace_dir, &config)
}

/// Writes `config` into the workspace at `workspace_dir`, leaving exactly one config file there.
pub(crate) fn write_config(
    workspace_dir: &Path,
    config: &WorkspaceConfig,
) -> Result<(), OxenError> {
    let toml_string = toml::to_string(config).map_err(|e| {
        log::error!("Failed to serialize workspace config for {workspace_dir:?}, err: {e}");
        OxenError::internal_error(format!("Failed to serialize workspace config to TOML: {e}"))
    })?;

    // Write before clearing the former name so an interrupted rename leaves the config readable.
    let config_path = Workspace::config_path_from_dir(workspace_dir);
    log::debug!("workspaces::write_config writing workspace config to: {config_path:?}");
    AtomicFile::new(&config_path).write(toml_string.as_bytes())?;

    let legacy_path = Workspace::legacy_config_path_from_dir(workspace_dir);
    if legacy_path.exists() {
        util::fs::remove_file(&legacy_path)?;
    }

    Ok(())
}

pub use crate::core::v_latest::workspaces::commit::commit;

pub use crate::core::v_latest::workspaces::commit::mergeability;

pub use crate::core::v_latest::workspaces::commit::rebase;

fn init_workspace_repo(
    repo: &LocalRepository,
    workspace_dir: impl AsRef<Path>,
) -> Result<LocalRepository, OxenError> {
    let workspace_dir = workspace_dir.as_ref();
    core::v_latest::workspaces::init_workspace_repo(repo, workspace_dir)
}

pub fn populate_entries_with_workspace_data(
    repo: &LocalRepository,
    directory: &Path,
    workspace: &Workspace,
    entries: &[MetadataEntry],
) -> Result<Vec<EMetadataEntry>, OxenError> {
    let workspace_changes =
        repositories::workspaces::status::status_from_dir(workspace, directory)?;
    let mut dir_entries: Vec<EMetadataEntry> = Vec::new();
    let mut entries: Vec<WorkspaceMetadataEntry> = entries
        .iter()
        .map(|entry| WorkspaceMetadataEntry::from_metadata_entry(entry.clone()))
        .collect();

    let (additions_map, other_changes_map) =
        build_file_status_maps_for_directory(&workspace_changes);
    for entry in entries.iter_mut() {
        let status = other_changes_map.get(&entry.filename).cloned();
        match status {
            Some(status) => {
                entry.changes = Some(WorkspaceChanges {
                    status: status.clone(),
                });
                dir_entries.push(EMetadataEntry::WorkspaceMetadataEntry(entry.clone()));
            }
            _ => {
                dir_entries.push(EMetadataEntry::WorkspaceMetadataEntry(entry.clone()));
            }
        }
    }
    for (file_path, status) in additions_map.iter() {
        if *status == StagedEntryStatus::Added {
            let staged_node = get_staged_db_manager(&workspace.workspace_repo)?
                .read_from_staged_db(file_path)?
                .ok_or_else(|| {
                    OxenError::basic_str(format!(
                        "Staged entry disappeared while resolving workspace metadata: {file_path:?}"
                    ))
                })?;

            let metadata = staged_node_metadata(repo, staged_node, &workspace.commit)?;

            let mut ws_entry = WorkspaceMetadataEntry::from_metadata_entry(metadata);
            ws_entry.changes = Some(WorkspaceChanges {
                status: status.clone(),
            });
            dir_entries.push(EMetadataEntry::WorkspaceMetadataEntry(ws_entry));
        }
    }

    Ok(dir_entries)
}

/// The entry `workspace` has at `file_path`: the file it adds there, and otherwise its commit's
/// entry, with the status it stages for the path. `ResourceNotFound` when neither has the path.
pub async fn get_meta_entry_async(
    repo: &LocalRepository,
    workspace: &Workspace,
    file_path: &Path,
) -> Result<WorkspaceMetadataEntry, OxenError> {
    let (repo, workspace, file_path) = (repo.clone(), workspace.clone(), file_path.to_path_buf());
    tasks::spawn_blocking(move || {
        let staged = match existing_staged_db_manager(&workspace.workspace_repo) {
            Ok(Some(staged_db_manager)) => staged_db_manager.read_from_staged_db(&file_path),
            Ok(None) => Ok(None),
            Err(err) => Err(err),
        }
        .map_err(|source| OxenError::WorkspaceStagedDbCorrupted {
            workspace_id: workspace.id.clone(),
            source: Box::new(source),
        })?;
        let staged_file = staged.and_then(|staged| match staged.node.node {
            EMerkleTreeNode::File(file_node) => Some((staged.status, file_node)),
            // Staging a file also stages each of its directories as added.
            _ => None,
        });
        let status = staged_file.as_ref().map(|(status, _)| status.clone());
        let metadata = match staged_file {
            Some((StagedEntryStatus::Added, file_node)) => {
                from_file_node(&repo, &file_node, &workspace.commit)?
            }
            _ => entries::get_meta_entry(&repo, &workspace.commit, &file_path)?,
        };
        let mut entry = WorkspaceMetadataEntry::from_metadata_entry(metadata);
        entry.changes = status.map(|status| WorkspaceChanges { status });
        Ok(entry)
    })
    .await?
}

/// The metadata entry for `staged_node`, a file or directory staged in a workspace on `commit`.
fn staged_node_metadata(
    repo: &LocalRepository,
    staged_node: StagedMerkleTreeNode,
    commit: &Commit,
) -> Result<MetadataEntry, OxenError> {
    match staged_node.node.node {
        EMerkleTreeNode::File(file_node) => from_file_node(repo, &file_node, commit),
        EMerkleTreeNode::Directory(dir_node) => from_dir_node(repo, &dir_node, commit),
        _ => Err(OxenError::basic_str(
            "Unexpected node type found in staged db",
        )),
    }
}

/// Build a hashmap mapping file paths to their status from workspace_changes.staged_files.
///
/// Returns a tuple of two hashmaps:
/// - The first hashmap contains file paths mapped to their status if they are added.
/// - The second hashmap contains file paths mapped to their status if they are modified or removed.
///
/// This allows us to track files that were added to the workspace efficiently.
fn build_file_status_maps_for_directory(
    workspace_changes: &StagedData,
) -> (
    HashMap<String, StagedEntryStatus>,
    HashMap<String, StagedEntryStatus>,
) {
    let mut additions_map = HashMap::new();
    let mut other_changes_map = HashMap::new();
    workspace_changes.print();

    for (file_path, entry) in workspace_changes.staged_files.iter() {
        let status = entry.status.clone();
        if status == StagedEntryStatus::Added {
            // For added files, we use the full path as the key. As the staged files are relative to the repository root
            let key = file_path.to_str().unwrap().to_string();
            additions_map.insert(key, status);
        } else {
            // For modified or removed files, we use the file name as the key, as the file path is relative to the directory passed in.
            let key = file_path.file_name().unwrap().to_string_lossy().to_string();
            other_changes_map.insert(key, status);
        }
    }

    (additions_map, other_changes_map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api;
    use crate::constants::DEFAULT_BRANCH_NAME;
    use crate::core::db;
    use crate::model::{NewCommitBody, RemoteRepository};
    use crate::repositories;
    use crate::repositories::branches;
    use crate::repositories::commits::commit_writer::{
        pin_commit_timestamp, unpin_commit_timestamp,
    };
    use crate::test;
    use crate::util;
    use std::time::Duration as StdDuration;
    use time::Duration;

    // An edit waiting for a workspace's lock keeps no blocking thread, so blocking work still runs
    // on a runtime with only one. A test of its own, since other tests run blocking work that waits
    // on other blocking work.
    #[test]
    fn test_edit_waits_for_the_lock_without_a_thread() -> Result<(), OxenError> {
        tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()?
            .block_on(test::run_one_commit_local_repo_test_async(
                |repo| async move {
                    let head = repositories::commits::head_commit(&repo)?;
                    let workspace =
                        create_with_name(&repo, &head, "wid-waiting", None, true).await?;
                    let path = PathBuf::from("waiting.txt");
                    let file = workspace.dir().join(&path);
                    util::fs::write_to_path(&file, "edited")?;
                    tokio::time::timeout(
                        StdDuration::from_secs(10),
                        repositories::workspaces::files::add(&workspace, &file),
                    )
                    .await
                    .expect("an add should store its file on one blocking thread")?;
                    let lock = repo_locks::lock_workspace(&workspace).await?;
                    let waiting_unstage = {
                        let (workspace, path) = (workspace.clone(), path.clone());
                        tasks::spawn(async move {
                            repositories::workspaces::files::unstage(&workspace, &path).await
                        })
                    };
                    repo_locks::wait_for_lock_waiter(&workspace).await;
                    tokio::time::timeout(StdDuration::from_secs(10), tasks::spawn_blocking(|| ()))
                        .await
                        .expect("blocking work should run while an edit waits for the lock")?;
                    drop(lock);
                    let unstaged =
                        tokio::time::timeout(StdDuration::from_secs(10), waiting_unstage)
                            .await
                            .expect("the unstage should finish once it has the lock")??;
                    assert!(unstaged, "the workspace staged the path");
                    Ok(())
                },
            ))
    }

    // Each case works in a corner of the repository no other case touches, and a case that commits
    // through a workspace commits to a branch of its own. The first case adds a directory to the
    // repository before it has a commit and leaves one for the cases that need a head commit, and
    // the case that breaks the repository config runs last.
    #[tokio::test]
    async fn test_workspaces_local_repo() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            case_commit_different_files_with_merge_conflicts(&repo).await?;
            case_commit_different_files_without_merge_conflicts(&repo, Path::new(""), "top-level")
                .await?;
            case_commit_different_files_without_merge_conflicts(
                &repo,
                Path::new("salutations"),
                "in-subdirs",
            )
            .await?;
            case_rebase_onto_a_branch_that_moved(&repo).await?;
            #[cfg(not(windows))]
            case_temporary_workspace_cleanup(&repo).await?;
            case_edits_wait_only_for_their_own_workspace(&repo).await?;
            case_edits_reach_a_workspace_whose_config_lacks_its_id(&repo).await?;
            case_delete_removes_a_workspace_whose_config_is_gone(&repo).await?;
            case_commit_leaves_a_held_staged_db_handle_usable(&repo).await?;
            case_delete_keeps_the_workspace_while_the_staged_db_is_held(&repo).await?;
            case_concurrent_create_with_name_exactly_one_succeeds(&repo).await?;
            case_ensure_name_index_rebuilds_after_invalidation(&repo).await?;
            case_create_records_created_at(&repo).await?;
            case_config_without_created_at_still_loads_and_commits(&repo).await?;
            case_config_under_the_former_filename_still_loads(&repo).await?;
            case_list_skips_a_workspace_with_an_unparseable_config(&repo).await?;
            case_list_skips_a_workspace_pinned_to_a_missing_commit(&repo).await?;
            case_get_by_name_skips_a_damaged_sibling(&repo).await?;
            case_a_commit_whose_id_is_taken_is_refused_until_a_later_second(&repo).await?;
            case_list_propagates_an_unreadable_repository_config(&repo).await?;
            Ok(())
        })
        .await
    }

    /// Named workspaces a branch has moved past are rebased onto it: with nothing staged, with a
    /// staged file the branch has not touched, before moving a file the branch edited, and with a
    /// staged edit of that file, which is refused. Neither a rebase nor a commit creates a branch
    /// that does not exist.
    async fn case_rebase_onto_a_branch_that_moved(repo: &LocalRepository) -> Result<(), OxenError> {
        const BRANCH: &str = "rebased-onto";
        const EDITED_ON_BRANCH: &str = "Edited on the branch";
        let edited = Path::new("rebase").join("edited.txt");
        let untouched = Path::new("rebase").join("untouched.txt");
        util::fs::write_to_path(repo.path.join(&edited), "Original")?;
        util::fs::write_to_path(repo.path.join(&untouched), "Untouched")?;
        repositories::add(repo, repo.path.join("rebase")).await?;
        let base = repositories::commit(repo, "Adding files to rebase onto")?;
        repositories::branches::create(repo, BRANCH, &base.id)?;

        let named = |name: &'static str| {
            let base = &base;
            async move {
                create_with_name(
                    repo,
                    base,
                    format!("{name}-id"),
                    Some(name.to_string()),
                    true,
                )
                .await
            }
        };
        let stage = |workspace: &Workspace, path: &Path, content: &'static str| {
            let path = workspace.dir().join(path);
            let workspace = workspace.clone();
            async move {
                util::fs::write_to_path(&path, content)?;
                repositories::workspaces::files::add(&workspace, path).await
            }
        };
        let staged_entries = |workspace: &Workspace| -> Result<Vec<_>, OxenError> {
            Ok(get_staged_db_manager(&workspace.workspace_repo)?
                .read_entries_under(Path::new(""))?
                .into_iter()
                .map(|(path, entry)| (path, entry.status, entry.node.hash))
                .collect())
        };
        let nothing_staged = named("rebase-nothing-staged").await?;
        let unrelated_staged = named("rebase-unrelated-staged").await?;
        let mover = named("rebase-mover").await?;
        let unrebased_mover = named("rebase-unrebased-mover").await?;
        let conflicting = named("rebase-conflicting").await?;

        // A workspace already on the branch head stays where it is.
        let at_head = rebase(&nothing_staged, BRANCH).await?;
        assert_eq!(at_head.commit.id, base.id);

        // A branch that does not exist is not created.
        assert!(matches!(
            rebase(&nothing_staged, "rebase-no-such-branch").await,
            Err(OxenError::BranchNotFound(_))
        ));
        assert!(matches!(
            repositories::branches::get_by_name(repo, "rebase-no-such-branch"),
            Err(OxenError::BranchNotFound(_))
        ));

        // A read-only workspace is found by the commit it indexes, so it cannot move.
        let read_only = create(repo, &base, "rebase-read-only", false)?;
        assert!(matches!(
            rebase(&read_only, BRANCH).await,
            Err(OxenError::WorkspaceNotEditable(_))
        ));

        // The branch moves on from the workspaces' base commit, editing one file
        let branch_edit = {
            let temp_workspace = create_temporary(repo, &base).await?;
            stage(temp_workspace.workspace(), &edited, EDITED_ON_BRANCH).await?;
            repositories::workspaces::commit(
                temp_workspace.workspace(),
                &commit_body("Editing a file on the branch"),
                BRANCH,
            )
            .await?
        };

        // With nothing staged, the base moves, and the file the branch edited shows the edit.
        let rebased = rebase(&nothing_staged, BRANCH).await?;
        assert_eq!(rebased.commit.id, branch_edit.id);
        let reloaded = get(repo, &nothing_staged.id)?.expect("a rebase keeps the workspace");
        assert_eq!(
            reloaded.commit.id, branch_edit.id,
            "the rebase should persist the new base commit"
        );
        let file = core::v_latest::workspaces::files::get_file(&reloaded, &edited)?
            .expect("the workspace should have the file the branch edited");
        let content = repo
            .version_store()
            .get_version(&file.hash().to_string())
            .await?;
        assert_eq!(
            content,
            EDITED_ON_BRANCH.as_bytes(),
            "a file the workspace has not staged should match the branch head"
        );

        // A staged edit of the file the branch edited refuses the rebase, which leaves the base
        // and the staged entries as they were.
        stage(&conflicting, &edited, "Edited in the workspace").await?;
        let staged_before = staged_entries(&conflicting)?;
        match rebase(&conflicting, BRANCH).await {
            Err(OxenError::WorkspaceBehind(behind)) => assert_eq!(behind.commit.id, base.id),
            other => panic!("a conflicting rebase should be refused, got {other:?}"),
        }
        let reloaded = get(repo, &conflicting.id)?.expect("a refused rebase keeps the workspace");
        assert_eq!(reloaded.commit.id, base.id);
        assert_eq!(staged_entries(&conflicting)?, staged_before);

        // Moving the file the branch edited and committing is refused in a workspace still on the
        // old base, and lands in one rebased first, where the moved file carries the branch's edit.
        let renamed = Path::new("rebase").join("renamed.txt");
        files::mv(&unrebased_mover, &edited, &renamed).await?;
        let body = commit_body("Moving the file the branch edited");
        assert!(matches!(
            commit(&unrebased_mover, &body, BRANCH).await,
            Err(OxenError::WorkspaceBehind(_))
        ));
        let mover = rebase(&mover, BRANCH).await?;
        files::mv(&mover, &edited, &renamed).await?;
        let moved = commit(&mover, &body, BRANCH).await?;
        assert!(repositories::tree::get_file_by_path(repo, &moved, &edited)?.is_none());
        let moved_file = repositories::tree::get_file_by_path(repo, &moved, &renamed)?
            .expect("the moved file should be in the commit");
        assert_eq!(
            moved_file.hash(),
            file.hash(),
            "the moved file should carry the branch's edit"
        );

        // A staged file the branch has not touched stays staged across the rebase, and the
        // following commit lands it on the branch head.
        let added = Path::new("rebase").join("added.txt");
        stage(&unrelated_staged, &added, "Added in the workspace").await?;
        let staged_before = staged_entries(&unrelated_staged)?;
        // Nor does a commit create one, and the refused commit leaves its entries staged.
        assert!(matches!(
            commit(
                &unrelated_staged,
                &commit_body("Committing to a branch that does not exist"),
                "rebase-no-such-branch",
            )
            .await,
            Err(OxenError::BranchNotFound(_))
        ));
        assert!(matches!(
            branches::get_by_name(repo, "rebase-no-such-branch"),
            Err(OxenError::BranchNotFound(_))
        ));
        assert_eq!(staged_entries(&unrelated_staged)?, staged_before);
        let rebased = rebase(&unrelated_staged, BRANCH).await?;
        assert_eq!(rebased.commit.id, moved.id);
        assert_eq!(staged_entries(&rebased)?, staged_before);
        let landed = commit(
            &rebased,
            &commit_body("Adding a file after a rebase"),
            BRANCH,
        )
        .await?;
        assert_eq!(landed.parent_ids, vec![moved.id.clone()]);
        for path in [&added, &renamed, &untouched] {
            assert!(
                repositories::tree::get_file_by_path(repo, &landed, path)?.is_some(),
                "{path:?} should be on the branch after the rebased workspace commits"
            );
        }

        Ok(())
    }

    fn commit_body(message: &str) -> NewCommitBody {
        NewCommitBody {
            message: message.to_string(),
            author: "Bessie".to_string(),
            email: "bessie@oxen.ai".to_string(),
        }
    }

    /// The ids of the workspaces `list` returns, sorted.
    async fn listed_ids(repo: &LocalRepository) -> Result<Vec<String>, OxenError> {
        let mut ids: Vec<_> = repositories::workspaces::list(repo)
            .await?
            .into_iter()
            .map(|workspace| workspace.id)
            .collect();
        ids.sort();
        Ok(ids)
    }

    /// Two workspaces off one commit, each changing a different file in `dir`, both commit to
    /// `branch`.
    async fn case_commit_different_files_without_merge_conflicts(
        repo: &LocalRepository,
        dir: &Path,
        branch: &str,
    ) -> Result<(), OxenError> {
        // Write two files, hello.txt and goodbye.txt, and commit them
        let hello_file = repo.path.join(dir).join("hello.txt");
        let goodbye_file = repo.path.join(dir).join("goodbye.txt");
        util::fs::write_to_path(&hello_file, "Hello")?;
        util::fs::write_to_path(&goodbye_file, "Goodbye")?;
        repositories::add(repo, &hello_file).await?;
        repositories::add(repo, &goodbye_file).await?;
        let commit = repositories::commit(repo, "Adding hello and goodbye files")?;
        repositories::branches::create(repo, branch, &commit.id)?;

        {
            // Create temporary workspace in new scope
            let temp_workspace = create_temporary(repo, &commit).await?;

            // Update the hello file in the temporary workspace
            let workspace_hello_file = temp_workspace.dir().join(dir).join("hello.txt");
            util::fs::write_to_path(&workspace_hello_file, "Hello again")?;
            repositories::workspaces::files::add(&temp_workspace, workspace_hello_file).await?;
            repositories::workspaces::commit(
                &temp_workspace,
                &commit_body("Updating hello file"),
                branch,
            )
            .await?;
        } // temp_workspace goes out of scope here and gets cleaned up

        {
            // Create a new temporary workspace off of the same original commit
            let temp_workspace = create_temporary(repo, &commit).await?;

            // Update the goodbye file in the temporary workspace
            let workspace_goodbye_file = temp_workspace.dir().join(dir).join("goodbye.txt");
            util::fs::write_to_path(&workspace_goodbye_file, "Goodbye again")?;
            repositories::workspaces::files::add(&temp_workspace, workspace_goodbye_file).await?;
            repositories::workspaces::commit(
                &temp_workspace,
                &commit_body("Updating goodbye file"),
                branch,
            )
            .await?;
        } // temp_workspace goes out of scope here and gets cleaned up

        Ok(())
    }

    async fn case_commit_different_files_with_merge_conflicts(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        const BRANCH: &str = "conflicting-files";
        for (path, content) in [
            ("greetings/hello.txt", "Hello"),
            ("greetings/bye.txt", "Bye"),
            ("docs/readme.txt", "Read me"),
            ("other/notes.txt", "Notes"),
        ] {
            util::fs::write_to_path(repo.path.join(path), content)?;
        }
        repositories::add(repo, &repo.path).await?;
        let commit = repositories::commit(repo, "Adding greetings and docs")?;
        repositories::branches::create(repo, BRANCH, &commit.id)?;
        let body = commit_body("Updating greetings");

        {
            // The branch moves on from the original commit through a first workspace
            let temp_workspace = create_temporary(repo, &commit).await?;
            for (path, content) in [
                ("greetings/hello.txt", "Hello again"),
                ("greetings/new.txt", "Added on the branch"),
                ("docs/added.txt", "Added on the branch"),
            ] {
                let path = temp_workspace.dir().join(path);
                util::fs::write_to_path(&path, content)?;
                repositories::workspaces::files::add(&temp_workspace, path).await?;
            }
            repositories::workspaces::files::rm(
                &temp_workspace,
                &[Path::new("greetings").join("bye.txt")],
            )
            .await?;
            repositories::workspaces::commit(&temp_workspace, &body, BRANCH).await?;
        } // temp_workspace goes out of scope here and gets cleaned up

        {
            // A workspace off the original commit changes each path the branch changed since, each
            // differently from the branch
            let temp_workspace = create_temporary(repo, &commit).await?;
            for (path, content) in [
                ("greetings/hello.txt", "Hello from behind the branch"),
                (
                    "greetings/new.txt",
                    "Added in a workspace behind the branch",
                ),
                ("greetings/bye.txt", "Bye from behind the branch"),
            ] {
                let path = temp_workspace.dir().join(path);
                util::fs::write_to_path(&path, content)?;
                repositories::workspaces::files::add(&temp_workspace, path).await?;
            }
            // The branch has not touched `other`, so removing it is not a conflict
            repositories::workspaces::files::rm(
                &temp_workspace,
                &[PathBuf::from("docs"), PathBuf::from("other")],
            )
            .await?;

            let mut conflicts = mergeability(&temp_workspace, BRANCH)?
                .conflicts
                .into_iter()
                .map(|conflict| PathBuf::from(conflict.path))
                .collect::<Vec<_>>();
            conflicts.sort();
            let mut expected = vec![
                PathBuf::from("docs"),
                Path::new("greetings").join("bye.txt"),
                Path::new("greetings").join("hello.txt"),
                Path::new("greetings").join("new.txt"),
            ];
            expected.sort();
            assert_eq!(
                conflicts, expected,
                "a file the branch modified, added, or removed, and a directory the branch added \
                 to, each conflict with the workspace's own change to it"
            );

            let result = repositories::workspaces::commit(&temp_workspace, &body, BRANCH).await;
            assert!(
                matches!(result, Err(OxenError::WorkspaceBehind(_))),
                "a commit with conflicts is refused, got {result:?}"
            );
        } // temp_workspace goes out of scope here and gets cleaned up

        {
            // A workspace off the original commit stages exactly what the branch already holds
            let temp_workspace = create_temporary(repo, &commit).await?;
            let path = temp_workspace.dir().join("greetings").join("new.txt");
            util::fs::write_to_path(&path, "Added on the branch")?;
            repositories::workspaces::files::add(&temp_workspace, path).await?;
            let head = repositories::branches::get_by_name(repo, BRANCH)?;
            let landed = repositories::workspaces::commit(&temp_workspace, &body, BRANCH).await?;
            assert_eq!(
                landed.parent_ids,
                vec![head.commit_id],
                "a workspace staging what the branch already holds commits on top of the branch"
            );
        } // temp_workspace goes out of scope here and gets cleaned up

        Ok(())
    }

    // On Windows, the workspace repo's LMDB env still maps files under the workspace dir
    // during TemporaryWorkspace::drop, so remove_dir_all fails with a sharing violation and
    // the dir is not cleaned up. Skip until the store can be disconnected before deletion
    // (ENG-1159).
    #[cfg(not(windows))]
    async fn case_temporary_workspace_cleanup(repo: &LocalRepository) -> Result<(), OxenError> {
        use crate::constants::WORKSPACE_NAME_INDEX_DIR;
        use std::time::Instant;

        // Write a test file and commit it
        let test_file = repo.path.join("cleanup").join("test.txt");
        util::fs::write_to_path(&test_file, "Hello")?;
        repositories::add(repo, &test_file).await?;
        let commit = repositories::commit(repo, "Adding test file")?;
        let workspaces_dir = repo.path.join(".oxen").join("workspaces");
        let workspace_dir_count = || -> Result<usize, OxenError> {
            Ok(std::fs::read_dir(&workspaces_dir)?
                .filter(|e| {
                    e.as_ref()
                        .map(|e| e.file_name() != WORKSPACE_NAME_INDEX_DIR)
                        .unwrap_or(false)
                })
                .count())
        };
        // Earlier cases leave workspaces of their own behind
        let before = workspace_dir_count()?;

        {
            // Create temporary workspace in new scope
            let temp_workspace = create_temporary(repo, &commit).await?;

            // Verify workspace exists and contains our file
            assert!(temp_workspace.dir().exists());

            // Test deref functionality by accessing workspace fields/methods
            assert_eq!(temp_workspace.commit.id, commit.id);
            assert!(temp_workspace.is_editable);

            assert_eq!(workspace_dir_count()?, before + 1);
        } // temp_workspace goes out of scope here

        assert_eq!(
            workspace_dir_count()?,
            before,
            "the temporary workspace's directory should be gone after cleanup"
        );

        // A temporary workspace dropped while an edit holds its lock is deleted once the edit
        // releases it.
        let temp_workspace = create_temporary(repo, &commit).await?;
        let temp_dir = temp_workspace.dir();
        let lock = repo_locks::lock_workspace(&temp_workspace).await?;
        drop(temp_workspace);
        assert!(
            temp_dir.exists(),
            "the drop should leave the workspace to the edit holding its lock"
        );
        drop(lock);
        let deadline = Instant::now() + StdDuration::from_secs(10);
        while temp_dir.exists() {
            assert!(
                Instant::now() < deadline,
                "the workspace should be deleted once its lock is released"
            );
            tokio::time::sleep(StdDuration::from_millis(2)).await;
        }

        // One dropped while a caller has its staged db open is likewise deleted once that caller
        // lets go.
        let temp_workspace = create_temporary(repo, &commit).await?;
        let temp_dir = temp_workspace.dir();
        let workspace = temp_workspace.workspace().clone();
        let reader = get_staged_db_manager(&temp_workspace.workspace_repo)?;
        drop(temp_workspace);
        assert!(
            repo_locks::try_lock_workspace(&workspace).is_none(),
            "the drop should keep the workspace locked until its delete"
        );
        drop(reader);
        let deadline = Instant::now() + StdDuration::from_secs(10);
        while temp_dir.exists() {
            assert!(
                Instant::now() < deadline,
                "the workspace should be deleted once its staged db is let go"
            );
            tokio::time::sleep(StdDuration::from_millis(2)).await;
        }

        Ok(())
    }

    /// An edit to a workspace waits while another edit holds that workspace's lock, and edits to
    /// other workspaces of the repository go ahead.
    async fn case_edits_wait_only_for_their_own_workspace(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let head = repositories::commits::head_commit(repo)?;
        let locked_workspace = create_with_name(repo, &head, "wid-locked", None, true).await?;
        let other_workspace = create_with_name(repo, &head, "wid-unlocked", None, true).await?;
        let path = Path::new("locks").join("edit.txt");
        for workspace in [&locked_workspace, &other_workspace] {
            util::fs::write_to_path(workspace.dir().join(&path), "edited")?;
        }

        let lock = repo_locks::lock_workspace(&locked_workspace).await?;
        repositories::workspaces::files::add(&other_workspace, other_workspace.dir().join(&path))
            .await?;
        let waiting_add = {
            let (workspace, file) = (locked_workspace.clone(), locked_workspace.dir().join(&path));
            tasks::spawn(
                async move { repositories::workspaces::files::add(&workspace, file).await },
            )
        };
        repo_locks::wait_for_lock_waiter(&locked_workspace).await;
        assert!(
            !repositories::workspaces::files::exists(&locked_workspace, &path)?,
            "an add waiting on the lock should not have staged anything"
        );
        drop(lock);
        waiting_add.await??;
        assert!(repositories::workspaces::files::exists(
            &locked_workspace,
            &path
        )?);

        // An unstage waits on the lock too.
        let lock = repo_locks::lock_workspace(&locked_workspace).await?;
        let waiting_unstage = {
            let (workspace, path) = (locked_workspace.clone(), path.clone());
            tasks::spawn(async move {
                repositories::workspaces::files::unstage(&workspace, &path).await
            })
        };
        repo_locks::wait_for_lock_waiter(&locked_workspace).await;
        assert!(repositories::workspaces::files::exists(
            &locked_workspace,
            &path
        )?);
        drop(lock);
        assert!(waiting_unstage.await??);
        assert!(!repositories::workspaces::files::exists(
            &locked_workspace,
            &path
        )?);

        // An unstage with nothing staged to discard, read through the open staged db, returns
        // without waiting on the lock. The pinned handle keeps the staged db open however many
        // other tests open theirs.
        let pinned = get_staged_db_manager(&locked_workspace.workspace_repo)?;
        let lock = repo_locks::lock_workspace(&locked_workspace).await?;
        let unstaged = tokio::time::timeout(
            StdDuration::from_secs(10),
            repositories::workspaces::files::unstage(&locked_workspace, &path),
        )
        .await
        .expect("an unstage of a path with nothing staged should not wait on the lock")?;
        assert!(!unstaged);
        let failed = tokio::time::timeout(
            StdDuration::from_secs(10),
            repositories::workspaces::files::unstage_many(&locked_workspace, vec![path.clone()]),
        )
        .await
        .expect("a batch unstage of paths with nothing staged should not wait on the lock")?;
        assert!(failed.is_empty(), "{failed:?}");
        drop(lock);
        drop(pinned);

        // With the staged db closed, the unstage leaves the check to the locked pass, which waits.
        close_staged_db(&locked_workspace.workspace_repo.path, STAGED_DB_CLOSE_WAIT)?;
        let lock = repo_locks::lock_workspace(&locked_workspace).await?;
        let waiting_unstage = {
            let (workspace, path) = (locked_workspace.clone(), path.clone());
            tasks::spawn(async move {
                repositories::workspaces::files::unstage(&workspace, &path).await
            })
        };
        repo_locks::wait_for_lock_waiter(&locked_workspace).await;
        drop(lock);
        assert!(!waiting_unstage.await??);

        // Nor does one recreate a workspace deleted after its caller looked it up.
        delete(&locked_workspace).await?;
        assert!(!repositories::workspaces::files::unstage(&locked_workspace, &path).await?);
        let failed =
            repositories::workspaces::files::unstage_many(&locked_workspace, vec![path]).await?;
        assert!(failed.is_empty(), "{failed:?}");
        assert!(
            !locked_workspace.dir().exists(),
            "an unstage should not recreate a deleted workspace"
        );

        Ok(())
    }

    // A workspace whose config does not record its id, as older versions wrote it, takes edits under
    // its lock.
    async fn case_edits_reach_a_workspace_whose_config_lacks_its_id(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let head = repositories::commits::head_commit(repo)?;
        let dir = create(repo, &head, "wid-no-id", true)?.dir();
        let mut config = read_config(&dir)?.expect("a new workspace has a config");
        config.workspace_id = None;
        write_config(&dir, &config)?;
        let loaded = get_by_dir(repo, &dir)?.expect("the workspace loads without its id");
        let added = loaded.workspace_repo.path.join("no-id.txt");
        util::fs::write_to_path(&added, "added")?;
        repositories::workspaces::files::add(&loaded, &added).await?;
        assert!(
            repositories::workspaces::files::exists(&loaded, Path::new("no-id.txt"))?,
            "an add to a workspace whose config lacks its id should stage the file"
        );
        Ok(())
    }

    // A workspace whose config is gone still deletes.
    async fn case_delete_removes_a_workspace_whose_config_is_gone(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let head = repositories::commits::head_commit(repo)?;
        let configless = create(repo, &head, "wid-no-config", true)?;
        let dir = configless.dir();
        let config_path =
            Workspace::existing_config_path_from_dir(&dir).expect("a new workspace has a config");
        util::fs::remove_file(&config_path)?;
        delete(&configless).await?;
        assert!(
            !dir.exists(),
            "a workspace whose config is gone should still delete"
        );
        Ok(())
    }

    /// A workspace read that is in flight when a commit lands keeps the staged db handle it
    /// already holds, and a read arriving after the commit opens against that same handle
    /// instead of colliding with RocksDB's per-directory LOCK.
    async fn case_commit_leaves_a_held_staged_db_handle_usable(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        const BRANCH: &str = "held-staged-db";
        let hello_path = Path::new("held").join("hello.txt");
        let hello_file = repo.path.join(&hello_path);
        util::fs::write_to_path(&hello_file, "Hello")?;
        repositories::add(repo, &hello_file).await?;
        let commit = repositories::commit(repo, "Adding hello file")?;
        repositories::branches::create(repo, BRANCH, &commit.id)?;

        // Named, so the commit updates the workspace rather than deleting it.
        let workspace = repositories::workspaces::create_with_name(
            repo,
            &commit,
            "wid-held",
            Some("named-held".to_string()),
            true,
        )
        .await?;

        let workspace_hello_file = workspace.dir().join(&hello_path);
        util::fs::write_to_path(&workspace_hello_file, "Hello again")?;
        repositories::workspaces::files::add(&workspace, workspace_hello_file).await?;

        let reader = get_staged_db_manager(&workspace.workspace_repo)?;

        repositories::workspaces::commit(&workspace, &commit_body("Updating hello file"), BRANCH)
            .await?;

        let after = get_staged_db_manager(&workspace.workspace_repo)?;
        assert!(after.read_from_staged_db(&hello_path)?.is_none());
        assert!(
            repositories::workspaces::status::status_from_dir(&workspace, Path::new(""))?
                .is_clean()
        );

        drop(reader);
        Ok(())
    }

    /// A delete that cannot close the staged db leaves the workspace untouched (directory, name
    /// index, and registry entry), so the caller still holding the handle keeps reading through
    /// it and a later delete removes the workspace once that caller is gone.
    async fn case_delete_keeps_the_workspace_while_the_staged_db_is_held(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let hello_path = Path::new("held-delete").join("hello.txt");
        let hello_file = repo.path.join(&hello_path);
        util::fs::write_to_path(&hello_file, "Hello")?;
        repositories::add(repo, &hello_file).await?;
        let commit = repositories::commit(repo, "Adding hello file to delete")?;

        let workspace = repositories::workspaces::create_with_name(
            repo,
            &commit,
            "wid-held-delete",
            Some("named-held-delete".to_string()),
            true,
        )
        .await?;

        let workspace_hello_file = workspace.dir().join(&hello_path);
        util::fs::write_to_path(&workspace_hello_file, "Hello again")?;
        repositories::workspaces::files::add(&workspace, workspace_hello_file).await?;

        let reader = get_staged_db_manager(&workspace.workspace_repo)?;

        // One poll interval rather than none, so the refusal still runs the close's sleep without
        // waiting out the default budget.
        {
            let guard = repo_locks::take_workspace_lock(&workspace).await;
            let refused =
                delete_locked_with_close_wait(&workspace, &guard, db::OPEN_RETRY_INTERVAL);
            assert!(refused.is_err(), "a staged db in use refuses the delete");
        }
        assert!(workspace.dir().exists());
        assert!(
            repositories::workspaces::get_by_name(repo, "named-held-delete")?.is_some(),
            "the refused delete dropped the name index entry"
        );

        // The registry entry survived, so a caller arriving after the refused delete shares
        // the open handle instead of colliding with RocksDB's per-directory LOCK.
        let after = get_staged_db_manager(&workspace.workspace_repo)?;
        assert!(after.read_from_staged_db(&hello_path)?.is_some());

        drop(after);
        drop(reader);
        repositories::workspaces::delete(&workspace).await?;
        assert!(!workspace.dir().exists());

        let body = commit_body("Committing a deleted workspace");
        let result = repositories::workspaces::commit(&workspace, &body, DEFAULT_BRANCH_NAME).await;
        assert!(
            matches!(result, Err(OxenError::WorkspaceNotFound(_))),
            "a commit through a copy of a deleted workspace fails as not found, got {result:?}"
        );
        assert!(
            !workspace.dir().exists(),
            "the failed commit leaves no workspace directory behind"
        );

        Ok(())
    }

    async fn case_concurrent_create_with_name_exactly_one_succeeds(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        const NUM_TASKS: usize = 10;
        const SHARED_NAME: &str = "shared-workspace-name";

        let commit = repositories::commits::head_commit(repo)?;
        // Earlier cases built the name index, so drop it for the creates to race to rebuild it, as
        // they do in a repository with no workspaces yet.
        invalidate_name_index(repo);

        let mut handles = Vec::with_capacity(NUM_TASKS);
        for i in 0..NUM_TASKS {
            let repo = repo.clone();
            let commit = commit.clone();
            handles.push(tasks::spawn(async move {
                let workspace_id = format!("ws-id-{i}");
                create_with_name(
                    &repo,
                    &commit,
                    &workspace_id,
                    Some(SHARED_NAME.to_string()),
                    true,
                )
                .await
            }));
        }

        let mut winners = Vec::new();
        let mut already_exists_count = 0;
        for handle in handles {
            match handle.await.expect("task panicked") {
                Ok(ws) => winners.push(ws),
                Err(OxenError::WorkspaceAlreadyExists(_)) => already_exists_count += 1,
                Err(e) => return Err(e),
            }
        }

        assert_eq!(winners.len(), 1, "exactly one create_with_name must win");
        assert_eq!(
            already_exists_count,
            NUM_TASKS - 1,
            "every loser must return WorkspaceAlreadyExists",
        );

        // The winner's workspace dir must still be on disk; loser dirs are rolled back.
        let winner = &winners[0];
        assert!(winner.workspace_repo.path.exists());
        for i in 0..NUM_TASKS {
            let loser_id = format!("ws-id-{i}");
            if loser_id == winner.id {
                continue;
            }
            let loser_id_hash = util::hasher::hash_str_sha256(&loser_id);
            let loser_dir = Workspace::workspace_dir(repo, &loser_id_hash);
            assert!(
                !loser_dir.exists(),
                "loser workspace dir {loser_dir:?} should have been rolled back",
            );
        }

        // The index maps the name to the winner.
        let idx = workspace_name_index::get_index(repo)?;
        assert_eq!(idx.get_id_by_name(SHARED_NAME)?, Some(winner.id.clone()));

        Ok(())
    }

    // A failed rebuild leaves an index dir that `index_exists` would otherwise
    // report as ready, short-circuiting future `ensure_name_index` calls onto an
    // empty index. Invalidation must remove that dir so the next call rebuilds.
    async fn case_ensure_name_index_rebuilds_after_invalidation(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let commit = repositories::commits::head_commit(repo)?;

        // Create a named workspace so a correct rebuild has an entry to find.
        create_with_name(
            repo,
            &commit,
            "ws-rebuild-id",
            Some("named-ws".to_string()),
            true,
        )
        .await?;
        assert!(workspace_name_index::index_exists(repo));

        // Invalidation stands in for the cleanup done on a failed build: the
        // on-disk index dir is gone, so `index_exists` no longer short-circuits.
        invalidate_name_index(repo);
        assert!(!workspace_name_index::index_exists(repo));

        // The next call rebuilds from disk rather than trusting a missing index.
        ensure_name_index(repo).await?;
        assert!(workspace_name_index::index_exists(repo));

        let idx = workspace_name_index::get_index(repo)?;
        assert_eq!(
            idx.get_id_by_name("named-ws")?,
            Some("ws-rebuild-id".to_string())
        );

        Ok(())
    }

    async fn case_create_records_created_at(repo: &LocalRepository) -> Result<(), OxenError> {
        let commit = repositories::commits::head_commit(repo)?;
        let before = OffsetDateTime::now_utc();
        let workspace = repositories::workspaces::create(repo, &commit, "ws-created-at", true)?;
        let after = OffsetDateTime::now_utc();

        let created_at = workspace
            .created_at
            .expect("a freshly created workspace records created_at");
        assert!(
            created_at >= before && created_at <= after,
            "created_at {created_at} should sit between {before} and {after}"
        );

        // Survives the round trip through the on-disk config.
        let reloaded = repositories::workspaces::get(repo, "ws-created-at")?
            .expect("workspace should be found by id");
        assert_eq!(reloaded.created_at, workspace.created_at);

        Ok(())
    }

    async fn case_config_without_created_at_still_loads_and_commits(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let commit = repositories::commits::head_commit(repo)?;
        let workspace = repositories::workspaces::create(repo, &commit, "ws-legacy", true)?;

        // A config written before the server recorded creation time has no `created_at` key.
        let config_path = workspace.config_path();
        let contents = util::fs::read_from_path(&config_path)?;
        let legacy: String = contents
            .lines()
            .filter(|line| !line.starts_with("created_at"))
            .map(|line| format!("{line}\n"))
            .collect();
        assert!(!legacy.contains("created_at"));
        AtomicFile::new(&config_path).write(legacy.as_bytes())?;

        let reloaded = repositories::workspaces::get(repo, "ws-legacy")?
            .expect("a workspace without created_at should still load");
        assert_eq!(reloaded.created_at, None);

        // Rewriting the config must not choke on the absent timestamp.
        repositories::workspaces::update_commit(&reloaded, &commit.id).await?;
        let after_update = repositories::workspaces::get(repo, "ws-legacy")?
            .expect("workspace should still load after its commit is updated");
        assert_eq!(after_update.created_at, None);

        Ok(())
    }

    async fn case_config_under_the_former_filename_still_loads(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let commit = repositories::commits::head_commit(repo)?;
        let workspace = repositories::workspaces::create(repo, &commit, "ws-renamed", true)?;
        let workspace_dir = workspace.dir();

        // A workspace whose config was written before the file was renamed.
        let current_path = Workspace::config_path_from_dir(&workspace_dir);
        let legacy_path = Workspace::legacy_config_path_from_dir(&workspace_dir);
        let contents = util::fs::read_from_path(&current_path)?;
        AtomicFile::new(&legacy_path).write(contents.as_bytes())?;
        util::fs::remove_file(&current_path)?;

        let reloaded = repositories::workspaces::get(repo, "ws-renamed")?
            .expect("a workspace under the former config name should still load");
        assert_eq!(reloaded.created_at, workspace.created_at);

        // Writing moves it onto the current name and leaves only one config behind.
        repositories::workspaces::update_commit(&reloaded, &commit.id).await?;
        assert!(current_path.exists());
        assert!(!legacy_path.exists());

        Ok(())
    }

    /// One workspace whose config cannot be parsed costs its own entry in the listing, not every
    /// other workspace in the repository.
    async fn case_list_skips_a_workspace_with_an_unparseable_config(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let commit = repositories::commits::head_commit(repo)?;
        repositories::workspaces::create(repo, &commit, "ws-good", true)?;
        let broken = repositories::workspaces::create(repo, &commit, "ws-broken", true)?;
        let mut expected = listed_ids(repo).await?;
        expected.retain(|id| id != "ws-broken");
        assert!(expected.contains(&"ws-good".to_string()));
        AtomicFile::new(broken.config_path()).write(b"this is not toml {{{")?;

        assert_eq!(listed_ids(repo).await?, expected);

        Ok(())
    }

    /// A workspace pinned to a commit the repository no longer has is skipped by the listing too:
    /// `get_by_dir` reports that as an error rather than as an absent workspace.
    async fn case_list_skips_a_workspace_pinned_to_a_missing_commit(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let commit = repositories::commits::head_commit(repo)?;
        repositories::workspaces::create(repo, &commit, "ws-pinned-sibling", true)?;
        let dangling = repositories::workspaces::create(repo, &commit, "ws-dangling", true)?;
        let mut expected = listed_ids(repo).await?;
        expected.retain(|id| id != "ws-dangling");
        assert!(expected.contains(&"ws-pinned-sibling".to_string()));

        let mut config = read_config(&dangling.dir())?.expect("workspace should have a config");
        config.workspace_commit_id = "0123456789abcdef0123456789abcdef".to_string();
        write_config(&dangling.dir(), &config)?;

        assert_eq!(listed_ids(repo).await?, expected);

        Ok(())
    }

    /// Looking a workspace up by name walks the same directories, so a damaged sibling must not
    /// hide the one being asked for. Exercises the slow path taken before the name index exists.
    async fn case_get_by_name_skips_a_damaged_sibling(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let commit = repositories::commits::head_commit(repo)?;
        create_with_name(
            repo,
            &commit,
            "ws-wanted-id",
            Some("ws-wanted".to_string()),
            true,
        )
        .await?;
        let broken = repositories::workspaces::create(repo, &commit, "ws-damaged", true)?;
        AtomicFile::new(broken.config_path()).write(b"this is not toml {{{")?;

        // Drop the name index so the lookup falls back to scanning every directory.
        invalidate_name_index(repo);
        assert!(!workspace_name_index::index_exists(repo));

        let found = repositories::workspaces::get_by_name(repo, "ws-wanted")?
            .expect("a damaged sibling should not hide the workspace being looked up");
        assert_eq!(found.id, "ws-wanted-id");

        Ok(())
    }

    // A commit's parent, message, author, email, and second decide its id, so a second commit
    // matching all five is refused rather than written under the first one's id, and a retry in a
    // later second lands with an id of its own.
    async fn case_a_commit_whose_id_is_taken_is_refused_until_a_later_second(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let head = repositories::commits::head_commit(repo)?;
        // Both commits carry one timestamp, and each goes to a branch of its own made at `head`,
        // so both share that parent: only their contents differ.
        let mut staged = vec![];
        for name in ["first.txt", "second.txt"] {
            let workspace = create(repo, &head, Uuid::new_v4().to_string(), true)?;
            let path = workspace.workspace_repo.path.join(name);
            util::fs::write_to_path(&path, format!("content of {name}"))?;
            repositories::workspaces::files::add(&workspace, &path).await?;
            let branch = format!("branch-{name}");
            branches::create(repo, &branch, &head.id)?;
            staged.push((workspace, name, branch));
        }
        let body = commit_body("Same message");

        let now = OffsetDateTime::now_utc();
        pin_commit_timestamp(&repo.path, now);
        let [
            (first_workspace, first_name, first_branch),
            (second_workspace, second_name, second_branch),
        ] = &staged[..]
        else {
            unreachable!("two workspaces were staged");
        };
        let first = commit(first_workspace, &body, first_branch).await?;
        let refused = commit(second_workspace, &body, second_branch).await;
        assert!(
            matches!(refused, Err(OxenError::CommitIdTaken(id)) if id.to_string() == first.id),
            "a commit whose id is already taken is refused, got {refused:?}"
        );
        assert!(
            repositories::tree::get_file_by_path(repo, &first, Path::new(first_name))?.is_some()
                && repositories::tree::get_file_by_path(repo, &first, Path::new(second_name))?
                    .is_none(),
            "the refused commit leaves the first commit's tree as it was"
        );
        assert_eq!(
            branches::get_by_name(repo, second_branch)?.commit_id,
            head.id,
            "the refused commit leaves its branch where it was"
        );

        pin_commit_timestamp(&repo.path, now + Duration::seconds(1));
        let second = commit(second_workspace, &body, second_branch).await?;
        assert_eq!(
            second.parent_ids, first.parent_ids,
            "the retry shares the parent"
        );
        assert_ne!(
            second.id, first.id,
            "a retry in a later second gets its own id"
        );
        assert!(
            repositories::tree::get_file_by_path(repo, &second, Path::new(second_name))?.is_some(),
            "the retried commit's tree holds its own file"
        );
        unpin_commit_timestamp(&repo.path);

        Ok(())
    }

    /// A repository whose own config is unreadable fails the listing rather than reporting that it
    /// holds no workspaces: the fault is the repository's, not any one workspace's.
    async fn case_list_propagates_an_unreadable_repository_config(
        repo: &LocalRepository,
    ) -> Result<(), OxenError> {
        let commit = repositories::commits::head_commit(repo)?;
        repositories::workspaces::create(repo, &commit, "ws-listed", true)?;

        AtomicFile::new(util::fs::config_filepath(&repo.path)).write(b"not valid toml {{{")?;

        assert!(
            repositories::workspaces::list(repo).await.is_err(),
            "a broken repository config must not read as an empty workspace list"
        );

        Ok(())
    }

    // Each case makes its own workspaces and commits to its own branches, and the remote's main
    // branch moves only in the first.
    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_concurrent_remote_workspace_commits() -> Result<(), OxenError> {
        test::run_one_commit_sync_repo_test(|repo, remote_repo| async move {
            case_concurrent_workspace_commits(&repo, &remote_repo).await?;
            case_fully_concurrent_workspace_operations(&repo, &remote_repo).await?;
            Ok(remote_repo)
        })
        .await
    }

    async fn case_concurrent_workspace_commits(
        repo: &LocalRepository,
        remote_repo: &RemoteRepository,
    ) -> Result<(), OxenError> {
        // Create two files in different directories to avoid conflicts
        let file1 = repo.path.join("dir1").join("file1.txt");
        let file2 = repo.path.join("dir2").join("file2.txt");
        util::fs::write_to_path(&file1, "File 1 content")?;
        util::fs::write_to_path(&file2, "File 2 content")?;
        repositories::add(repo, &file1).await?;
        repositories::add(repo, &file2).await?;
        let _commit = repositories::commit(repo, "Adding initial files")?;
        repositories::push(repo).await?;

        // Create two workspaces
        let workspace1 =
            api::client::workspaces::create(remote_repo, DEFAULT_BRANCH_NAME, "workspace1").await?;
        let workspace2 =
            api::client::workspaces::create(remote_repo, DEFAULT_BRANCH_NAME, "workspace2").await?;

        // Modify files in each workspace
        util::fs::write_to_path(&file1, "Updated file 1")?;
        util::fs::write_to_path(&file2, "Updated file 2")?;
        api::client::workspaces::files::upload_single_file(
            remote_repo,
            &workspace1.id,
            "dir1",
            file1,
        )
        .await?;
        api::client::workspaces::files::upload_single_file(
            remote_repo,
            &workspace2.id,
            "dir2",
            file2,
        )
        .await?;

        // Create commit bodies
        let commit_body1 = commit_body("Update file 1");
        let commit_body2 = commit_body("Update file 2");

        // Clone necessary values for the second task
        let remote_repo_clone1 = remote_repo.clone();
        let remote_repo_clone2 = remote_repo.clone();

        // Spawn two concurrent commit tasks
        let commit_task1 = tasks::spawn(async move {
            api::client::workspaces::commit(
                &remote_repo_clone1,
                DEFAULT_BRANCH_NAME,
                &workspace1.id,
                &commit_body1,
            )
            .await
        });
        let commit_task2 = tasks::spawn(async move {
            api::client::workspaces::commit(
                &remote_repo_clone2,
                DEFAULT_BRANCH_NAME,
                &workspace2.id,
                &commit_body2,
            )
            .await
        });

        // Wait for both tasks to complete
        let result1 = commit_task1.await.expect("Task 1 panicked")?;
        let result2 = commit_task2.await.expect("Task 2 panicked")?;

        // Verify both commits were successful
        assert_ne!(result1.id, result2.id, "Commits should have different IDs");
        assert!(!result1.id.is_empty(), "Commit 1 should have valid ID");
        assert!(!result2.id.is_empty(), "Commit 2 should have valid ID");

        Ok(())
    }

    async fn case_fully_concurrent_workspace_operations(
        repo: &LocalRepository,
        remote_repo: &RemoteRepository,
    ) -> Result<(), OxenError> {
        // Number of concurrent tasks to run
        const NUM_TASKS: usize = 20;

        let mut handles = vec![];

        // Spawn NUM_TASKS concurrent tasks
        for i in 0..NUM_TASKS {
            let remote_repo = remote_repo.clone();
            let repo = repo.clone();
            let handle = tasks::spawn(async move {
                // Create a unique branch for this task
                let branch_name = format!("branch-{i}");
                api::client::branches::create_from_branch(
                    &remote_repo,
                    &branch_name,
                    DEFAULT_BRANCH_NAME,
                )
                .await?;

                // Create workspace from the new branch
                let workspace = api::client::workspaces::create(
                    &remote_repo,
                    &branch_name,
                    &format!("workspace-{i}"),
                )
                .await?;

                // Add a unique file
                let file_path = repo.path.join(format!("file-{i}.txt"));
                util::fs::write_to_path(&file_path, format!("content {i}"))?;
                api::client::workspaces::files::upload_single_file(
                    &remote_repo,
                    &workspace.id,
                    "",
                    file_path,
                )
                .await?;

                // Commit changes back to the task's branch
                api::client::workspaces::commit(
                    &remote_repo,
                    &branch_name,
                    &workspace.id,
                    &commit_body(&format!("Commit from task {i}")),
                )
                .await?;

                Ok::<_, OxenError>(())
            });
            handles.push(handle);
        }

        // Wait for all tasks to complete and collect results
        for handle in handles {
            handle
                .await
                .map_err(|e| OxenError::basic_str(format!("Task error: {e}")))??;
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_name_index_lock_registry_shares_and_cleans_up() -> Result<(), OxenError> {
        let key = PathBuf::from("test-name-index-lock-registry");

        // Two lookups for the same key must return the same underlying mutex.
        let lock_a = name_index_lock_for(&key);
        let lock_b = name_index_lock_for(&key);
        let guard = lock_a.lock().await;
        assert!(
            lock_b.try_lock().is_err(),
            "second handle should contend on the same mutex"
        );
        drop(guard);
        assert!(lock_b.try_lock().is_ok());

        // A different key gets an independent mutex.
        let other = name_index_lock_for(Path::new("test-name-index-lock-registry-other"));
        let _guard = lock_a.lock().await;
        assert!(other.try_lock().is_ok());

        // Once all handles are dropped, cleanup removes the entry.
        drop(_guard);
        drop(lock_a);
        drop(lock_b);
        cleanup_name_index_lock(&key);
        let registry = NAME_INDEX_LOCKS.lock().unwrap();
        assert!(!registry.contains_key(&key));

        Ok(())
    }
}
