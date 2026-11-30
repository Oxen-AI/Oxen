use std::collections::HashMap;
use std::hash::Hash;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex as StdMutex, PoisonError};
use tokio::fs::File;
use tokio::io::BufReader;
use tokio::sync::{Mutex as TokioMutex, OwnedMutexGuard};

use crate::constants::STAGED_DIR;
use crate::core;
use crate::core::db::data_frames::df_db::{self, with_df_db_manager};
use crate::core::refs::with_ref_manager;
use crate::core::repo_locks;
use crate::core::staged::get_staged_db_manager;
use crate::core::v_latest::index::CommitMerkleTree;
use crate::core::v_latest::workspaces;
use crate::error::OxenError;
use crate::model::merkle_tree::node::file_node::FileNodeOpts;
use crate::model::merkle_tree::node::{
    EMerkleTreeNode, FileNode, MerkleTreeNode, StagedMerkleTreeNode,
};
use crate::model::metadata::generic_metadata::GenericMetadata;
use crate::model::{
    Branch, Commit, EntryDataType, MerkleHash, NewCommitBody, StagedEntryStatus, Workspace,
};
use crate::repositories;
use crate::repositories::size;
use crate::repositories::workspaces::data_frames::IndexStatus;
use crate::tasks;
use crate::util;
use crate::util::progress_bar::FinishOnDropProgressBar;
use crate::view::merge::{MergeConflictFile, Mergeable};

use filetime::FileTime;
use indicatif::ProgressBar;

type LockRegistry<K> = StdMutex<HashMap<K, Arc<TokioMutex<()>>>>;

// Serializes commits of the same workspace so two concurrent commits can't
// tear each other's data-frame export mid-read or both commit the same staged entries.
// Keyed by the workspace repo path; in-process, and entries are dropped once
// no commit holds or waits on the lock.
static COMMIT_LOCKS: LazyLock<LockRegistry<PathBuf>> = LazyLock::new(Default::default);

// Serializes workspace commits to the same branch, so each one checks for conflicts against and
// builds on the head the one before it moved the branch to. Keyed by the base repo path and branch
// name. In-process, and entries are dropped once no commit holds or waits on the lock.
static BRANCH_LOCKS: LazyLock<LockRegistry<(PathBuf, String)>> = LazyLock::new(Default::default);

fn lock_for<K: Clone + Eq + Hash>(locks: &LockRegistry<K>, key: &K) -> Arc<TokioMutex<()>> {
    // Poisoning only means a holder panicked; the map of Arc handles is still
    // sound, so recover the guard.
    let mut locks = locks.lock().unwrap_or_else(PoisonError::into_inner);
    locks.entry(key.clone()).or_default().clone()
}

fn cleanup_lock<K: Eq + Hash>(locks: &LockRegistry<K>, key: &K) {
    let mut locks = locks.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(lock) = locks.get(key) {
        // The registry's reference is the only one left — no holder, no
        // waiter — so the entry can be dropped. A late-arriving committer
        // simply gets a fresh mutex, which is equivalent since nobody holds
        // this one.
        if Arc::strong_count(lock) == 1 {
            locks.remove(key);
        }
    }
}

/// The workspace and branch locks one commit holds until it has landed or failed.
struct CommitGuard {
    _workspace: OwnedMutexGuard<()>,
    _branch: OwnedMutexGuard<()>,
}

pub async fn commit(
    workspace: &Workspace,
    new_commit: &NewCommitBody,
    branch_name: impl AsRef<str>,
) -> Result<Commit, OxenError> {
    let branch_name = branch_name.as_ref();
    let workspace_key = workspace.workspace_repo.path.clone();
    let branch_key = (workspace.base_repo.path.clone(), branch_name.to_string());
    let workspace_lock = lock_for(&COMMIT_LOCKS, &workspace_key);
    let branch_lock = lock_for(&BRANCH_LOCKS, &branch_key);
    let result = {
        // Every commit takes the workspace lock before the branch lock. Each blocking task holds
        // a clone of the guard, so the locks outlive a caller that stops waiting.
        let workspace_guard = Arc::clone(&workspace_lock).lock_owned().await;
        let branch_guard = Arc::clone(&branch_lock).lock_owned().await;
        let guard = Arc::new(CommitGuard {
            _workspace: workspace_guard,
            _branch: branch_guard,
        });
        commit_inner(workspace, new_commit, branch_name, guard).await
    };
    drop(workspace_lock);
    drop(branch_lock);
    cleanup_lock(&COMMIT_LOCKS, &workspace_key);
    cleanup_lock(&BRANCH_LOCKS, &branch_key);

    // The commit is what makes the workspace's version files referenced, so the recorded size
    // is stale until this recalculation lands. A repository held for maintenance keeps the stale
    // figure rather than failing a commit that has already landed.
    if result.is_ok()
        && let Err(cause) = size::update_size(&workspace.base_repo)
    {
        log::warn!(
            "Could not start a size recalculation for {:?}: {cause}",
            workspace.base_repo.path
        );
    }

    result
}

async fn commit_inner(
    workspace: &Workspace,
    new_commit: &NewCommitBody,
    branch_name: &str,
    commit_guard: Arc<CommitGuard>,
) -> Result<Commit, OxenError> {
    let staged_db_path = util::fs::oxen_hidden_dir(&workspace.workspace_repo.path).join(STAGED_DIR);
    log::debug!("workspaces::commit staged db path: {staged_db_path:?}");
    let (workspace, dir_entries, staged_snapshot) = {
        let (workspace, branch_name, commit_guard) = (
            workspace.clone(),
            branch_name.to_string(),
            Arc::clone(&commit_guard),
        );
        tasks::spawn_blocking(move || {
            let _commit_guard = commit_guard;
            // Reload under the lock: a commit that held it may have moved this workspace's base
            // commit.
            let Some(workspace) = repositories::workspaces::get_by_dir(
                &workspace.base_repo,
                &workspace.workspace_repo.path,
            )?
            else {
                return Err(OxenError::WorkspaceNotFound(workspace.id.as_str().into()));
            };
            let repo = &workspace.base_repo;
            let branch = match repositories::branches::get_by_name(repo, &branch_name) {
                Ok(branch) => branch,
                Err(OxenError::BranchNotFound(_)) => {
                    log::debug!("commit creating branch: {branch_name}");
                    repositories::branches::create(repo, &branch_name, &workspace.commit.id)?
                }
                Err(e) => return Err(e),
            };
            log::debug!("commit looking up branch: {:#?}", branch);

            let commit_progress_bar = FinishOnDropProgressBar(ProgressBar::new_spinner());

            // Read all the staged entries
            let (dir_entries, staged_snapshot) = get_staged_db_manager(&workspace.workspace_repo)?
                .read_staged_entries_for_commit(&commit_progress_bar)?;

            let conflicts = list_conflicts(&workspace, &dir_entries, &branch)?;
            if !conflicts.is_empty() {
                return Err(OxenError::WorkspaceBehind(Box::new(workspace.clone())));
            }

            #[cfg(test)]
            tests::pause_at(
                tests::PausePoint::AfterStagedRead,
                &workspace.workspace_repo.path,
            );

            Ok((workspace, dir_entries, staged_snapshot))
        })
        .await??
    };
    let workspace = &workspace;

    let dir_entries = export_tabular_data_frames(workspace, dir_entries, &commit_guard).await?;

    let (workspace, new_commit, branch_name) = (
        workspace.clone(),
        new_commit.clone(),
        branch_name.to_string(),
    );
    tasks::spawn_blocking(move || {
        // Held until the write finishes, even when the caller stops waiting for it.
        let _commit_guard = commit_guard;
        let commit = repositories::commits::commit_writer::commit_dir_entries(
            &workspace.base_repo,
            dir_entries,
            &new_commit,
            &branch_name,
        )?;

        // DEBUG
        // let tree = repositories::tree::get_by_commit(&workspace.base_repo, &commit)?;
        // log::debug!("0.19.0::workspaces::commit tree");
        // tree.print();

        #[cfg(test)]
        tests::pause_at(
            tests::PausePoint::BeforeRefUpdate,
            &workspace.workspace_repo.path,
        );

        // Move the branch only from the head the commit was built on. A write outside workspace
        // commits that moved it since fails this commit rather than being discarded.
        let commit_id = commit.id.to_owned();
        let parent_id = commit.parent_ids.first().map(String::as_str);
        with_ref_manager(&workspace.base_repo, |manager| {
            manager.compare_and_swap_branch_commit_id(&branch_name, parent_id, &commit_id)
        })?;

        // Unstage through the shared handle rather than dropping it and removing the directory:
        // the next reader's open would collide with RocksDB's per-directory LOCK until the last
        // holder finishes. Anything staged or restaged since the read stays for the next commit.
        // The commit has already landed, so a failure here leaves its entries staged.
        log::debug!("Unstaging committed entries: {staged_db_path:?}");
        if let Err(err) = get_staged_db_manager(&workspace.workspace_repo)
            .and_then(|staged| staged.remove_unchanged(&staged_snapshot))
        {
            tracing::error!(
                oxen.workspace_id = %workspace.id,
                exception.message = ?err,
                "Workspace commit landed but its entries could not be unstaged"
            );
        }

        if workspace.name.is_some() {
            // Named workspaces aren't deleted on commit, instead we
            // update the workspace config to point to the new commit
            repositories::workspaces::update_commit(&workspace, &commit_id)?;
        } else {
            // Unnamed workspaces are deleted on commit. The commit has already landed at this
            // point: a delete that cannot run yet leaves the directory for a later delete to
            // remove.
            if let Err(err) = repositories::workspaces::delete(&workspace) {
                tracing::error!(
                    oxen.workspace_id = %workspace.id,
                    exception.message = ?err,
                    "Workspace commit landed but the workspace could not be deleted"
                );
            }
        }

        Ok(commit)
    })
    .await?
}

/// Moves `workspace`'s base commit to the head of the branch `branch_name` without committing,
/// and returns the workspace as it stands afterwards. Everything staged stays staged, and a path
/// the workspace has not staged reads as the branch head has it.
///
/// Fails with `WorkspaceBehind`, leaving the base commit and the staged entries as they were, when
/// the branch changed a staged path since the base commit, as a commit to the branch would. Fails
/// with `BranchNotFound` rather than creating a missing branch, and with `WorkspaceNotEditable`
/// for a workspace that holds a read-only index of its commit.
///
/// Takes the locks [`commit`] takes, so it never interleaves with a commit of the same workspace
/// or to the same branch.
///
/// Counts as a write on the repository until it has finished, and fails with `LockTimeout`
/// while an exclusive operation holds the repository.
pub async fn rebase(workspace: &Workspace, branch_name: &str) -> Result<Workspace, OxenError> {
    // The rebase writes under the repository's directory on a blocking task that outlives a
    // caller that stops waiting, so the task owns a write of its own for an exclusive operation
    // on the repository to wait for.
    let write = repo_locks::begin_write(&workspace.base_repo)?;
    // Declared before the guards, so it prunes the registries once they are released, whether the
    // rebase finishes or its caller stops waiting first.
    let prune = PruneRebaseLocks {
        workspace_key: workspace.workspace_repo.path.clone(),
        branch_key: (workspace.base_repo.path.clone(), branch_name.to_string()),
    };
    // The workspace lock before the branch lock, as every commit takes them.
    let workspace_guard = lock_for(&COMMIT_LOCKS, &prune.workspace_key)
        .lock_owned()
        .await;
    let branch_guard = lock_for(&BRANCH_LOCKS, &prune.branch_key)
        .lock_owned()
        .await;
    let guard = CommitGuard {
        _workspace: workspace_guard,
        _branch: branch_guard,
    };
    let (workspace, branch_name) = (workspace.clone(), branch_name.to_string());
    tasks::spawn_blocking(move || {
        // The task owns the write, the locks, and the pruning of their registry entries, so all
        // three last until the rebase has finished writing, even when the caller stops waiting.
        // Dropped in reverse: the locks, then their registry entries, then the write, so an
        // exclusive operation waiting on the write finds the registries already pruned.
        let _write = write;
        let _prune = prune;
        let _guard = guard;
        rebase_under_locks(&workspace, &branch_name)
    })
    .await?
}

/// Drops a rebase's entries in the lock registries, unless another operation holds or waits on
/// them, once the rebase has released its locks.
struct PruneRebaseLocks {
    workspace_key: PathBuf,
    branch_key: (PathBuf, String),
}

impl Drop for PruneRebaseLocks {
    fn drop(&mut self) {
        cleanup_lock(&COMMIT_LOCKS, &self.workspace_key);
        cleanup_lock(&BRANCH_LOCKS, &self.branch_key);
    }
}

/// The body of [`rebase`], for a caller holding the workspace's lock and the branch's.
fn rebase_under_locks(workspace: &Workspace, branch_name: &str) -> Result<Workspace, OxenError> {
    let reload = || {
        repositories::workspaces::get_by_dir(&workspace.base_repo, &workspace.workspace_repo.path)?
            .ok_or_else(|| OxenError::WorkspaceNotFound(workspace.id.as_str().into()))
    };
    // Reload under the lock: a commit that held it may have moved this workspace's base commit.
    let workspace = reload()?;
    // A read-only workspace is found by the commit it indexes, so it stays on that commit.
    if !workspace.is_editable {
        return Err(OxenError::WorkspaceNotEditable(workspace.id));
    }
    let branch = repositories::branches::get_by_name(&workspace.base_repo, branch_name)?;
    if branch.commit_id == workspace.commit.id {
        return Ok(workspace);
    }

    // With staging held, every change staged in the workspace is one the read below finds, so
    // the conflict check covers it, and whatever stages next reads the base the rebase moved to.
    workspaces::base_gate::with_staging_held(&workspace, |base_moves| {
        let (dir_entries, _) = get_staged_db_manager(&workspace.workspace_repo)?
            .read_staged_entries_for_commit(&ProgressBar::hidden())?;
        if !list_conflicts(&workspace, &dir_entries, &branch)?.is_empty() {
            return Err(OxenError::WorkspaceBehind(Box::new(workspace.clone())));
        }

        #[cfg(test)]
        tests::pause_at(
            tests::PausePoint::RebaseAfterStagedRead,
            &workspace.workspace_repo.path,
        );

        // Before the base moves, so a failure between the two leaves data frames to re-index
        // rather than indexes that pass for the new base's files.
        let mut staged_files = vec![];
        for entry in dir_entries.values().flatten() {
            if let EMerkleTreeNode::File(_) = &entry.node.node {
                staged_files.push(entry.node.maybe_path()?);
            }
        }
        let new_base = repositories::commits::get_by_id(&workspace.base_repo, &branch.commit_id)?
            .ok_or_else(|| OxenError::commit_id_does_not_exist(&branch.commit_id))?;
        repositories::workspaces::data_frames::retire_stale_indexes(
            &workspace,
            &staged_files,
            &new_base,
        )?;

        *base_moves = true;
        repositories::workspaces::update_commit(&workspace, &branch.commit_id)
    })?;
    reload()
}

pub fn mergeability(
    workspace: &Workspace,
    branch_name: impl AsRef<str>,
) -> Result<Mergeable, OxenError> {
    let branch_name = branch_name.as_ref();
    let branch = repositories::branches::get_by_name(&workspace.base_repo, branch_name)?;

    let base = &workspace.commit;
    let Some(head) = repositories::commits::get_by_id(&workspace.base_repo, &branch.commit_id)?
    else {
        return Err(OxenError::RevisionNotFound(
            branch.commit_id.as_str().into(),
        ));
    };

    log::debug!("workspaces::mergeability base: {base:?}");
    log::debug!("workspaces::mergeability head: {head:?}");

    // Get commits between the base and head
    let commits =
        repositories::merge::list_commits_between_commits(&workspace.base_repo, base, &head)?;

    log::debug!("workspaces::mergeability commits: {commits:?}");

    // Get conflicts between the base and head
    let staged_db_path = util::fs::oxen_hidden_dir(&workspace.workspace_repo.path).join(STAGED_DIR);

    log::debug!("workspaces::commit staged db path: {staged_db_path:?}");

    // Read all the staged entries
    let commit_progress_bar = ProgressBar::new_spinner();
    let (dir_entries, _) = core::v_latest::status::read_staged_entries_with_staged_db_manager(
        &workspace.workspace_repo,
        &commit_progress_bar,
    )?;

    let conflicts = list_conflicts(workspace, &dir_entries, &branch)?;
    if !conflicts.is_empty() {
        return Ok(Mergeable {
            is_mergeable: false,
            conflicts: conflicts
                .into_iter()
                .map(|path| MergeConflictFile {
                    path: path.to_string_lossy().to_string(),
                })
                .collect(),
            commits,
        });
    }

    Ok(Mergeable {
        is_mergeable: true,
        conflicts: vec![],
        commits,
    })
}

fn list_conflicts(
    workspace: &Workspace,
    dir_entries: &HashMap<PathBuf, Vec<StagedMerkleTreeNode>>,
    branch: &Branch,
) -> Result<Vec<PathBuf>, OxenError> {
    let workspace_commit = &workspace.commit;
    let Some(branch_commit) =
        repositories::commits::get_by_id(&workspace.base_repo, &branch.commit_id)?
    else {
        return Err(OxenError::RevisionNotFound(
            branch.commit_id.as_str().into(),
        ));
    };
    log::debug!(
        "checking if workspace is behind: {:?} {} == {}",
        branch.name,
        branch_commit,
        workspace_commit
    );
    if branch.commit_id == workspace_commit.id {
        // Nothing has changed on the branch since the workspace was created
        return Ok(vec![]);
    }

    // A staged path conflicts when the target branch changed it since the workspace's base commit
    // (added, modified, or removed it) and does not already hold what the workspace stages. Look
    // each staged file up in both commits with a strict, non-recursive `read_file`: it reports an
    // absent path as `None` but propagates read failures rather than masking them as a skipped
    // check. Loading each commit's dir hashes once and reading only the staged files keeps peak
    // memory flat, since neither whole Merkle tree is materialized.
    let branch_dir_hashes = CommitMerkleTree::dir_hashes(&workspace.base_repo, &branch_commit)?;
    let workspace_dir_hashes =
        CommitMerkleTree::dir_hashes(&workspace.base_repo, workspace_commit)?;

    let mut conflicts = vec![];
    for entries in dir_entries.values() {
        for entry in entries {
            let path = entry.node.maybe_path()?;
            let (base_hash, branch_hash) = match &entry.node.node {
                EMerkleTreeNode::File(_) => {
                    let read = |dir_hashes| {
                        CommitMerkleTree::read_file(&workspace.base_repo, dir_hashes, &path)
                            .map(|node| node.map(|node| node.hash))
                    };
                    (read(&workspace_dir_hashes)?, read(&branch_dir_hashes)?)
                }
                // A removed directory takes everything under it, so any change the branch made
                // inside it conflicts.
                EMerkleTreeNode::Directory(_) if entry.status == StagedEntryStatus::Removed => (
                    workspace_dir_hashes.get(&path).copied(),
                    branch_dir_hashes.get(&path).copied(),
                ),
                _ => continue,
            };
            if branch_hash == base_hash {
                continue;
            }
            let staged_hash =
                (entry.status != StagedEntryStatus::Removed).then_some(entry.node.hash);
            if branch_hash == staged_hash {
                log::debug!("branch already holds what the workspace stages: {path:?}");
                continue;
            }
            log::debug!("got conflict: {path:?}");
            conflicts.push(path);
        }
    }

    Ok(conflicts)
}

async fn export_tabular_data_frames(
    workspace: &Workspace,
    dir_entries: HashMap<PathBuf, Vec<StagedMerkleTreeNode>>,
    commit_guard: &Arc<CommitGuard>,
) -> Result<HashMap<PathBuf, Vec<StagedMerkleTreeNode>>, OxenError> {
    // Export all the workspace data frames and add them to the commit
    let mut new_dir_entries: HashMap<PathBuf, Vec<StagedMerkleTreeNode>> = HashMap::new();
    for (dir_path, entries) in dir_entries {
        for dir_entry in entries {
            log::debug!(
                "workspace commit checking if we want to export tabular data frame: {:?} -> {}",
                dir_path,
                dir_entry.node
            );
            match &dir_entry.node.node {
                EMerkleTreeNode::File(file_node) => {
                    // TODO: This is hacky - because we don't know if a file node is the full path or relative to the dir_path
                    // need a better way to distinguish
                    let mut node_path = PathBuf::from(file_node.name());
                    if !node_path.starts_with(&dir_path)
                        || (dir_path == Path::new("") && node_path.components().count() == 1)
                    {
                        node_path = dir_path.join(node_path);
                    }

                    // Recompute the metadata for tabular data frames that carry
                    // a staged DuckDB index (editable df and eval).
                    let is_tabular = *file_node.data_type() == EntryDataType::Tabular;
                    // An index of a file other than the one being committed
                    // (one the workspace replaced since) holds that file's
                    // rows, so the staged file commits as it is.
                    // The status comes with the build of the index it describes, so the hashes
                    // recorded after the export go only on that build.
                    let (index_status, generation) = if is_tabular {
                        let (workspace, node_path) = (workspace.clone(), node_path.clone());
                        let file_hash = *file_node.hash();
                        tasks::spawn_blocking(move || {
                            repositories::workspaces::data_frames::index_status_against(
                                &workspace, &node_path, file_hash,
                            )
                        })
                        .await??
                    } else {
                        (IndexStatus::Missing, None)
                    };
                    let mut should_export = index_status == IndexStatus::Current;

                    // An unfinished staged table was written by an older version of oxen (or left
                    // by an interrupted index). Rather than committing the base file and silently
                    // dropping the staged edits, recover the table from its own rows — preserving
                    // the staged edits and honoring the old tombstone deletes — then export it like
                    // any indexed table. reindex_preserving_rows only errors
                    // (WorkspaceStaleStagedIndex) when there is no user data to recover.
                    if index_status == IndexStatus::Unfinished {
                        log::warn!(
                            "workspace commit recovering stale staged data frame {node_path:?} before export"
                        );
                        repositories::workspaces::data_frames::reindex_preserving_rows(
                            workspace, &node_path,
                        )
                        .await?;
                        should_export = true;
                    }

                    if should_export {
                        log::debug!(
                            "Exporting tabular data frame: {:?} -> {:?}",
                            node_path,
                            file_node.name()
                        );

                        let exported_path = {
                            let (workspace, dir_path, file_node, commit_guard) = (
                                workspace.clone(),
                                dir_path.clone(),
                                file_node.clone(),
                                Arc::clone(commit_guard),
                            );
                            tasks::spawn_blocking(move || {
                                let _commit_guard = commit_guard;
                                workspaces::data_frames::extract_file_node_to_working_dir(
                                    &workspace, &dir_path, &file_node,
                                )
                            })
                            .await??
                        };

                        log::debug!("exported path: {exported_path:?}");

                        // Update the metadata in the new staged merkle tree node
                        let entry_status = dir_entry.status.clone();
                        let new_staged_merkle_tree_node = compute_staged_merkle_tree_node(
                            workspace,
                            &exported_path,
                            entry_status.clone(),
                            file_node.data_type().clone(),
                        )
                        .await?;

                        log::debug!(
                            "export_tabular_data_frames new_staged_merkle_tree_node: {new_staged_merkle_tree_node:?}"
                        );

                        // The index now holds the rows of the file just written out, which a named
                        // workspace has at the path once the commit lands. The workspace stages
                        // the file the index matched until then, and still does if the commit
                        // fails or an edit restages the path first, so the index counts as current
                        // for both. A table rebuilt since it was written out (a restore discards
                        // its edits) holds neither, so it gets no record.
                        {
                            let db_path = repositories::workspaces::data_frames::duckdb_path(
                                workspace, &node_path,
                            );
                            let sources = [
                                *file_node.hash(),
                                *new_staged_merkle_tree_node.node.file()?.hash(),
                            ];
                            let (log_path, commit_guard) =
                                (node_path.clone(), Arc::clone(commit_guard));
                            #[cfg(test)]
                            let workspace_path = workspace.workspace_repo.path.clone();
                            tasks::spawn_blocking(move || {
                                let _commit_guard = commit_guard;
                                #[cfg(test)]
                                tests::pause_at(
                                    tests::PausePoint::BeforeIndexSources,
                                    &workspace_path,
                                );
                                with_df_db_manager(&db_path, |manager| {
                                    manager.with_conn_mut(|conn| {
                                        let recorded = df_db::record_index_sources_on_build(
                                            conn,
                                            generation.as_deref(),
                                            &sources,
                                        )?;
                                        if !recorded {
                                            log::debug!(
                                                "workspace commit leaves the index of {log_path:?} unrecorded, since it was rebuilt after the export"
                                            );
                                        }
                                        Ok(())
                                    })
                                })
                            })
                            .await??;
                        }

                        // Drop the entry only when the re-export is identical
                        // (content and metadata) to the BASE commit's file node
                        // — i.e. the staged edits net to nothing — so a
                        // rewritten-but-unchanged file isn't committed. Compare
                        // against the base node, not the staged `file_node`: the
                        // staged node already carries the edit (e.g. a
                        // metadata-only change bumps its combined hash), so
                        // comparing against it would wrongly skip real edits.
                        // Only a Modified entry can be a no-op revert, so do
                        // the base-node lookup (a merkle traversal) only then —
                        // not for every Added/Removed export.
                        if entry_status == StagedEntryStatus::Modified
                            && let Some(base_node) = repositories::tree::get_file_by_path_async(
                                &workspace.base_repo,
                                &workspace.commit,
                                &node_path,
                            )
                            .await?
                            && new_staged_merkle_tree_node.node.file()?.combined_hash()
                                == base_node.combined_hash()
                        {
                            log::debug!(
                                "export_tabular_data_frames export identical to base, skipping: {node_path:?}"
                            );
                            continue;
                        }
                        new_dir_entries
                            .entry(dir_path.to_path_buf())
                            .or_default()
                            .push(new_staged_merkle_tree_node);
                    } else {
                        new_dir_entries
                            .entry(dir_path.to_path_buf())
                            .or_default()
                            .push(dir_entry);
                    }
                }
                _ => {
                    new_dir_entries
                        .entry(dir_path.to_path_buf())
                        .or_default()
                        .push(dir_entry);
                }
            }
        }
    }
    Ok(new_dir_entries)
}

async fn compute_staged_merkle_tree_node(
    workspace: &Workspace,
    path: &PathBuf,
    status: StagedEntryStatus,
    data_type: EntryDataType,
) -> Result<StagedMerkleTreeNode, OxenError> {
    // This logic is copied from add.rs but add has some optimizations that make it hard to be reused here
    let (mtime, num_bytes, hash, mime_type, metadata, metadata_hash, combined_hash) = {
        let workspace_repo = workspace.workspace_repo.clone();
        let (path, data_type) = (path.clone(), data_type.clone());
        tasks::spawn_blocking(move || {
            let metadata = util::fs::metadata(&path)?;
            let mtime = FileTime::from_last_modification_time(&metadata);
            let hash = util::hasher::get_hash_given_metadata(&path, &metadata)?;
            let num_bytes = metadata.len();
            let hash = MerkleHash::new(hash);

            log::debug!("compute_staged_merkle_tree_node path: {path:?}");
            // The guard below keys on the committed node's data type, not the one detected here.
            let (mime_type, _, mut metadata) = repositories::metadata::inspect_file(&path, &path)?;
            log::debug!("compute_staged_merkle_tree_node metadata: {metadata:?}");

            // A tabular file with no metadata or no columns must never be committed: every
            // subsequent read of it fails with `TabularFileMissingMetadata` or sees no columns.
            // An export with no rows produces one (e.g. all rows were staged as removed): an
            // empty jsonl infers no schema, and an empty json array infers one with no columns.
            // Failing the commit keeps the last good version readable.
            let has_columns = matches!(
                &metadata,
                Some(GenericMetadata::MetadataTabular(tabular))
                    if !tabular.tabular.schema.fields.is_empty()
            );
            if data_type == EntryDataType::Tabular && !has_columns {
                return Err(OxenError::TabularExportMissingMetadata(path));
            }

            // Here we give priority to the staged schema, as it can contained metadata that was
            // changed during the
            if let Ok(Some(staged_schema)) =
                core::v_latest::data_frames::schemas::get_staged_schema_with_staged_db_manager(
                    &workspace_repo,
                    &path,
                )
                && let Some(GenericMetadata::MetadataTabular(metadata)) = &mut metadata
            {
                metadata
                    .tabular
                    .schema
                    .update_metadata_from_schema(&staged_schema);
            }

            // Absent metadata leaves the metadata hash unset and the combined hash equal to the
            // content hash, the same convention `add` and `FileNode::recompute_metadata_hashes`
            // follow. A file's combined hash feeds the vnode and dir node hashes, so one convention
            // across every writer is what keeps identical content under one tree identity.
            let metadata_hash = util::hasher::maybe_get_metadata_hash(&metadata)?;
            let combined_hash = util::hasher::get_combined_hash(metadata_hash, hash.to_u128())?;
            let combined_hash = MerkleHash::new(combined_hash);
            Ok::<_, OxenError>((
                mtime,
                num_bytes,
                hash,
                mime_type,
                metadata,
                metadata_hash,
                combined_hash,
            ))
        })
        .await??
    };

    // Copy file to the version store
    log::debug!("compute_staged_merkle_tree_node writing file to version store");
    let file_size = tokio::fs::metadata(path).await?.len();
    let file = File::open(path).await?;
    let reader = BufReader::new(file);
    let version_store = workspace.base_repo.version_store();
    version_store
        .store_version_from_reader(&hash.to_string(), Box::new(reader), file_size)
        .await?;

    let file_extension = path.extension().unwrap_or_default().to_string_lossy();
    let relative_path = util::fs::path_relative_to_dir(path, &workspace.workspace_repo.path)?;
    let relative_path_str = relative_path.to_str().unwrap();
    let file_node = FileNode::new(FileNodeOpts {
        name: relative_path_str.to_string(),
        hash,
        combined_hash,
        metadata_hash: metadata_hash.map(MerkleHash::new),
        num_bytes,
        last_modified_seconds: mtime.unix_seconds(),
        last_modified_nanoseconds: mtime.nanoseconds(),
        data_type,
        metadata,
        mime_type: mime_type.clone(),
        extension: file_extension.to_string(),
    })?;

    Ok(StagedMerkleTreeNode {
        status,
        node: MerkleTreeNode::from_file(file_node),
    })
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::core::v_latest::add::stage_version_file;
    use crate::core::v_latest::workspaces::files::{
        CommittedFiles, InspectedVersionFile, VersionFileToStage,
    };
    use crate::model::LocalRepository;
    use crate::model::metadata::generic_metadata::GenericMetadata;
    use crate::repositories;
    use crate::test;
    use crate::util;
    use crate::util::hasher;
    use parking_lot::Mutex;
    use std::collections::HashSet;
    use std::time::{Duration, Instant};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn test_commit_lock_registry_shares_and_cleans_up() -> Result<(), OxenError> {
        let key = PathBuf::from("test-commit-lock-registry");

        // Two lookups for the same key must return the same underlying mutex.
        let lock_a = lock_for(&COMMIT_LOCKS, &key);
        let lock_b = lock_for(&COMMIT_LOCKS, &key);
        let guard = lock_a.lock().await;
        assert!(
            lock_b.try_lock().is_err(),
            "second handle should contend on the same mutex"
        );
        drop(guard);
        assert!(lock_b.try_lock().is_ok());

        // A different key gets an independent mutex.
        let other = lock_for(
            &COMMIT_LOCKS,
            &PathBuf::from("test-commit-lock-registry-other"),
        );
        let _guard = lock_a.lock().await;
        assert!(other.try_lock().is_ok());

        // Once all handles are dropped, cleanup removes the entry.
        drop(_guard);
        drop(lock_a);
        drop(lock_b);
        cleanup_lock(&COMMIT_LOCKS, &key);
        let registry = COMMIT_LOCKS.lock().unwrap();
        assert!(!registry.contains_key(&key));

        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_commits_to_same_workspace_are_serialized() -> Result<(), OxenError> {
        test::run_one_commit_local_repo_test_async(|repo| async move {
            let head = repositories::commits::head_commit(&repo)?;
            let workspace = repositories::workspaces::create_with_name(
                &repo,
                &head,
                "concurrent-commit-test",
                Some("concurrent-commit-test-ws".to_string()),
                true,
            )
            .await?;

            // Stage two files in the same workspace.
            for (name, content) in [
                ("file1.txt", "content of file1.txt"),
                ("file2.txt", "content of file2.txt"),
            ] {
                let path = workspace.workspace_repo.path.join(name);
                util::fs::write_to_path(&path, content)?;
                repositories::workspaces::files::add(&workspace, &path).await?;
            }

            let body_one = NewCommitBody {
                author: "author".to_string(),
                email: "email".to_string(),
                message: "concurrent commit one".to_string(),
            };
            let body_two = NewCommitBody {
                author: "author".to_string(),
                email: "email".to_string(),
                message: "concurrent commit two".to_string(),
            };

            // Without the per-workspace lock these interleave: both commit
            // the same staged entries (or rewrite each other's data-frame
            // exports). With the lock they serialize: the
            // first to acquire commits everything staged, the second finds a
            // clean staged db and reports "No changes to commit".
            let (result_one, result_two) = tokio::join!(
                commit(&workspace, &body_one, "main"),
                commit(&workspace, &body_two, "main"),
            );

            let ok_count = [result_one.is_ok(), result_two.is_ok()]
                .iter()
                .filter(|ok| **ok)
                .count();
            assert_eq!(
                ok_count, 1,
                "exactly one commit should land, got: {result_one:?} / {result_two:?}"
            );

            // Both staged files must be present at the branch head.
            let branch = repositories::branches::get_by_name(&repo, "main")?;
            let head = repositories::commits::get_by_id(&repo, &branch.commit_id)?
                .expect("branch head commit should exist");
            for name in ["file1.txt", "file2.txt"] {
                assert!(
                    repositories::tree::get_file_by_path(&repo, &head, Path::new(name))?.is_some(),
                    "{name} should be committed at the branch head"
                );
            }

            // A file staged, or a staged file uploaded again, after a commit has read the staged
            // entries is not part of that commit and stays staged for the next one. That next
            // commit is requested while the first is in flight, with the workspace as loaded
            // before the first commit moved its base, and must not report the file the first
            // commit changed and that was uploaded again since as a conflict.
            let workspace = repositories::workspaces::get(&repo, &workspace.id)?
                .expect("named workspace should survive its commit");
            let stage = |name: &'static str, content: &'static str| {
                let workspace = &workspace;
                async move {
                    let path = workspace.workspace_repo.path.join(name);
                    util::fs::write_to_path(&path, content)?;
                    repositories::workspaces::files::add(workspace, &path).await
                }
            };
            let reuploaded = Path::new("file2.txt");
            let staged_mid_commit = Path::new("uploads/staged_mid_commit.txt");
            stage("file2.txt", "first upload").await?;

            let workspace_path = &workspace.workspace_repo.path;
            let (reached, resume) = pause_commit_at(PausePoint::AfterStagedRead, workspace_path);
            let (start_next, next_started) = oneshot::channel();
            let paused_commit =
                commit_then_clear_pause(PausePoint::AfterStagedRead, &workspace, &body_one);
            let stage_mid_commit = async {
                if reached.await.is_err() {
                    return Ok(());
                }
                stage("uploads/staged_mid_commit.txt", "staged mid-commit").await?;
                stage("file2.txt", "second upload").await?;
                start_next
                    .send(())
                    .expect("the next commit should be waiting to start");
                // Resume only once the next commit waits on the lock the paused one holds: the
                // registry's handle, plus two per commit (its handle, and the one its guard or
                // pending lock call holds).
                let deadline = Instant::now() + Duration::from_secs(10);
                while COMMIT_LOCKS
                    .lock()
                    .expect("no test should panic while holding the commit lock registry")
                    .get(workspace_path)
                    .map_or(0, Arc::strong_count)
                    < 5
                {
                    assert!(
                        Instant::now() < deadline,
                        "the next commit should be waiting on the paused commit's lock"
                    );
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                resume
                    .send(())
                    .expect("the paused commit should be waiting to resume");
                Ok::<_, OxenError>(())
            };
            let next_commit = async {
                match next_started.await {
                    Ok(()) => commit(&workspace, &body_two, "main").await.map(Some),
                    Err(_) => Ok(None),
                }
            };
            let (paused_commit, staged, next_commit) =
                tokio::join!(paused_commit, stage_mid_commit, next_commit);
            let paused_commit = paused_commit?;
            staged?;
            let next_commit = next_commit?
                .expect("the paused commit should reach its pause after reading staged entries");
            assert!(
                repositories::tree::get_file_by_path(&repo, &paused_commit, staged_mid_commit)?
                    .is_none(),
                "a file staged after the commit's read should not be in it, or this test no \
                 longer stages inside the window between the commit's read and its unstaging"
            );
            let first_upload =
                repositories::tree::get_file_by_path(&repo, &paused_commit, reuploaded)?
                    .expect("the paused commit should carry the upload it read");

            assert!(
                repositories::tree::get_file_by_path(&repo, &next_commit, staged_mid_commit)?
                    .is_some(),
                "the next commit should carry the file staged mid-commit"
            );
            let second_upload =
                repositories::tree::get_file_by_path(&repo, &next_commit, reuploaded)?
                    .expect("the next commit should carry the reuploaded file");
            assert_eq!(
                second_upload.hash().to_u128(),
                util::hasher::u128_hash_file_contents(
                    &workspace.workspace_repo.path.join(reuploaded)
                )?,
                "the next commit should carry the second upload"
            );
            assert_ne!(
                first_upload.hash(),
                second_upload.hash(),
                "the paused commit should carry the first upload"
            );

            // A batch upload stages each directory entry once per batch, so a commit landing
            // partway through it leaves the batch's later files staged without the directory
            // entries that commit unstaged. The next commit keeps the branch and carries them.
            let seen_dirs = Arc::new(Mutex::new(HashSet::new()));
            stage_in_batch(&workspace, &seen_dirs, "uploads/batch_first.txt").await?;
            commit(&workspace, &body_one, "main").await?;
            let workspace = repositories::workspaces::get(&repo, &workspace.id)?
                .expect("named workspace should survive its commit");
            stage_in_batch(&workspace, &seen_dirs, "uploads/batch_second.txt").await?;
            assert!(
                !get_staged_db_manager(&workspace.workspace_repo)?.exists("")?,
                "the batch's later files should be staged without a root entry, or this test no \
                 longer reaches the state a commit mid-batch leaves"
            );
            let after_batch = commit(&workspace, &body_two, "main").await?;
            for name in [
                "file1.txt",
                "uploads/batch_first.txt",
                "uploads/batch_second.txt",
            ] {
                assert!(
                    repositories::tree::get_file_by_path(&repo, &after_batch, Path::new(name))?
                        .is_some(),
                    "{name} should be on main after committing files staged without their \
                     directory entries"
                );
            }

            // A commit can also read a file in a new directory after its entry is written and
            // before its directory entries are.
            let workspace = repositories::workspaces::get(&repo, &workspace.id)?
                .expect("named workspace should survive its commit");
            let in_new_dir = Path::new("new_dir/new.txt");
            let path = workspace.workspace_repo.path.join(in_new_dir);
            util::fs::write_to_path(&path, "staged without its directory entries")?;
            repositories::workspaces::files::add(&workspace, &path).await?;
            {
                let staged = get_staged_db_manager(&workspace.workspace_repo)?;
                for dir in in_new_dir.ancestors().skip(1) {
                    staged.delete_entry(dir)?;
                }
            }
            let after_window = commit(&workspace, &body_one, "main").await?;
            for name in [Path::new("file1.txt"), in_new_dir] {
                assert!(
                    repositories::tree::get_file_by_path(&repo, &after_window, name)?.is_some(),
                    "{name:?} should be on main after committing a file in a new directory staged \
                     without its directory entries"
                );
            }

            Ok(())
        })
        .await
    }

    /// Stages `name` as one file of a batch upload sharing `seen_dirs`, as the workspace upload
    /// endpoint does.
    async fn stage_in_batch(
        workspace: &Workspace,
        seen_dirs: &Arc<Mutex<HashSet<PathBuf>>>,
        name: &str,
    ) -> Result<(), OxenError> {
        let path = workspace.workspace_repo.path.join(name);
        util::fs::write_to_path(&path, name)?;
        let hash = hasher::hash_file_contents(&path)?.parse()?;
        let committed = CommittedFiles::load(workspace).await?;
        let file = VersionFileToStage::prepare(&committed, name.into(), hash, |dst_path| async {
            InspectedVersionFile::from_file(dst_path, hash, &path)
        })
        .await?;
        let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
        stage_version_file(workspace, file, &staged_db_manager, seen_dirs).await
    }

    // Commits of different workspaces to the same branch take turns, so the later one checks for
    // conflicts against and builds on the head the earlier one moved the branch to.
    #[tokio::test]
    async fn test_concurrent_commits_from_different_workspaces_both_land() -> Result<(), OxenError>
    {
        test::run_one_commit_local_repo_test_async(|repo| async move {
            let head = repositories::commits::head_commit(&repo)?;
            let stage = |base: Commit, name: &'static str| {
                let repo = &repo;
                async move {
                    let workspace = repositories::workspaces::create(
                        repo,
                        &base,
                        uuid::Uuid::new_v4().to_string(),
                        true,
                    )?;
                    let path = workspace.workspace_repo.path.join(name);
                    util::fs::write_to_path(&path, format!("content of {name}"))?;
                    repositories::workspaces::files::add(&workspace, &path).await?;
                    Ok::<_, OxenError>(workspace)
                }
            };
            let body = |name: &str| NewCommitBody {
                author: "author".to_string(),
                email: "email".to_string(),
                message: format!("commit {name}"),
            };
            let first = stage(head.clone(), "first.txt").await?;
            let second = stage(head.clone(), "second.txt").await?;
            let (first_body, second_body, third_body) =
                (body("first.txt"), body("second.txt"), body("third.txt"));

            let (reached, resume) =
                pause_commit_at(PausePoint::BeforeRefUpdate, &first.workspace_repo.path);
            let (start_second, second_started) = oneshot::channel();
            let branch_key = (repo.path.clone(), "main".to_string());
            let release_once_second_waits = async {
                if reached.await.is_err() {
                    return;
                }
                start_second
                    .send(())
                    .expect("the second commit should be waiting to start");
                // Resume only once the second commit waits on the branch lock the paused one
                // holds: the registry's handle, plus two per commit (its handle, and the one its
                // guard or pending lock call holds).
                let deadline = Instant::now() + Duration::from_secs(10);
                while BRANCH_LOCKS
                    .lock()
                    .expect("no test should panic while holding the branch lock registry")
                    .get(&branch_key)
                    .map_or(0, Arc::strong_count)
                    < 5
                {
                    assert!(
                        Instant::now() < deadline,
                        "the second commit should be waiting on the branch lock the paused \
                         commit holds"
                    );
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                resume
                    .send(())
                    .expect("the paused commit should be waiting to resume");
            };
            let second_commit = async {
                match second_started.await {
                    Ok(()) => commit(&second, &second_body, "main").await.map(Some),
                    Err(_) => Ok(None),
                }
            };
            let (first_commit, second_commit, ()) = tokio::join!(
                commit_then_clear_pause(PausePoint::BeforeRefUpdate, &first, &first_body),
                second_commit,
                release_once_second_waits,
            );
            let first_commit = first_commit?;
            let second_commit =
                second_commit?.expect("the first commit should pause before moving the branch");
            assert_eq!(
                second_commit.parent_ids,
                vec![first_commit.id.clone()],
                "the second commit should be built on the first, which held the branch while the \
                 second waited"
            );
            assert_eq!(
                repositories::branches::get_by_name(&repo, "main")?.commit_id,
                second_commit.id,
                "main should end on the commit that waited for the branch"
            );
            for name in ["first.txt", "second.txt"] {
                assert!(
                    repositories::tree::get_file_by_path(&repo, &second_commit, Path::new(name))?
                        .is_some(),
                    "{name} was in a commit that returned Ok, so it should be on main"
                );
            }

            // A write outside workspace commits that moves the branch while a commit is paused
            // before its own move refuses that commit, and leaves the branch where the write put
            // it and the commit's entries staged.
            let third = stage(second_commit.clone(), "third.txt").await?;
            let (reached, resume) =
                pause_commit_at(PausePoint::BeforeRefUpdate, &third.workspace_repo.path);
            let move_branch = async {
                if reached.await.is_err() {
                    return Ok(());
                }
                repositories::branches::update(&repo, "main", &head.id)?;
                resume
                    .send(())
                    .expect("the paused commit should be waiting to resume");
                Ok::<_, OxenError>(())
            };
            let (refused, moved) = tokio::join!(
                commit_then_clear_pause(PausePoint::BeforeRefUpdate, &third, &third_body),
                move_branch,
            );
            moved?;
            assert!(
                matches!(refused, Err(OxenError::BranchHeadMismatch { .. })),
                "a commit whose branch moved after it was built should be refused, got {refused:?}"
            );
            assert_eq!(
                repositories::branches::get_by_name(&repo, "main")?.commit_id,
                head.id,
                "the refused commit should leave the branch where the other write moved it"
            );
            assert!(
                get_staged_db_manager(&third.workspace_repo)?.exists("third.txt")?,
                "the refused commit's entries should stay staged"
            );

            Ok(())
        })
        .await
    }

    /// A restore that rebuilds a data frame's index after a commit wrote the data frame out, and
    /// before the commit records the file it wrote, discards the rows the commit carries, so the
    /// rebuilt index must not count as the committed file's.
    #[tokio::test]
    async fn test_restore_during_commit_leaves_rebuilt_index_unrecorded() -> Result<(), OxenError> {
        // Skip duckdb if on windows
        if std::env::consts::OS == "windows" {
            return Ok(());
        }

        test::run_bounding_box_csv_repo_test_fully_committed_async(|repo| async move {
            let head = repositories::commits::head_commit(&repo)?;
            let workspace = repositories::workspaces::create_with_name(
                &repo,
                &head,
                "restore-during-commit",
                Some("restore-during-commit".to_string()),
                true,
            )
            .await?;
            let path = test::test_bounding_box_csv();
            repositories::workspaces::data_frames::index(&repo, &workspace, &path).await?;
            let row = serde_json::json!({"file": "images/added.jpg", "label": "dog", "min_x": 1.0, "min_y": 2.0, "width": 3, "height": 4});
            repositories::workspaces::data_frames::rows::add(&repo, &workspace, &path, &row)?;

            let body = NewCommitBody {
                author: "author".to_string(),
                email: "email".to_string(),
                message: "Add a row".to_string(),
            };
            let (reached, resume) = pause_commit_at(
                PausePoint::BeforeIndexSources,
                &workspace.workspace_repo.path,
            );
            let paused_commit =
                commit_then_clear_pause(PausePoint::BeforeIndexSources, &workspace, &body);
            let restore = async {
                reached
                    .await
                    .expect("the commit should write the data frame out");
                repositories::workspaces::data_frames::restore(&repo, &workspace, &path).await?;
                resume
                    .send(())
                    .expect("the paused commit should be waiting to resume");
                Ok::<_, OxenError>(())
            };
            let (committed, restored) = tokio::join!(paused_commit, restore);
            let committed = committed?;
            restored?;

            assert_eq!(
                committed_rows(&repo, &committed, &path)?,
                7,
                "the commit carries the row added before it"
            );
            let workspace = repositories::workspaces::get(&repo, &workspace.id)?
                .expect("a named workspace outlives its commit");
            assert_eq!(
                repositories::workspaces::data_frames::index_status(&workspace, &path)?,
                IndexStatus::OtherFile,
                "the index the restore rebuilt lacks the committed row, so it is not the \
                 committed file's"
            );

            Ok(())
        })
        .await
    }

    /// A row edit that lands while a commit is in flight, before the commit moves the workspace to
    /// the commit it wrote, stages the file from before it. The index still matches that file, so
    /// the data frame stays indexed and the next commit carries the edit.
    #[tokio::test]
    async fn test_edit_during_commit_keeps_data_frame_indexed() -> Result<(), OxenError> {
        // Skip duckdb if on windows
        if std::env::consts::OS == "windows" {
            return Ok(());
        }

        test::run_bounding_box_csv_repo_test_fully_committed_async(|repo| async move {
            let head = repositories::commits::head_commit(&repo)?;
            let workspace = repositories::workspaces::create_with_name(
                &repo,
                &head,
                "edit-during-commit",
                Some("edit-during-commit".to_string()),
                true,
            )
            .await?;
            let path = test::test_bounding_box_csv();
            repositories::workspaces::data_frames::index(&repo, &workspace, &path).await?;
            let row = |file: &str| serde_json::json!({"file": file, "label": "dog", "min_x": 1.0, "min_y": 2.0, "width": 3, "height": 4});
            repositories::workspaces::data_frames::rows::add(
                &repo,
                &workspace,
                &path,
                &row("images/first.jpg"),
            )?;

            let body = |message: &str| NewCommitBody {
                author: "author".to_string(),
                email: "email".to_string(),
                message: message.to_string(),
            };
            let (reached, resume) =
                pause_commit_at(PausePoint::BeforeRefUpdate, &workspace.workspace_repo.path);
            let first_body = body("Add a row");
            let paused_commit =
                commit_then_clear_pause(PausePoint::BeforeRefUpdate, &workspace, &first_body);
            let edit = async {
                reached
                    .await
                    .expect("the commit should reach the branch update");
                repositories::workspaces::data_frames::rows::add(
                    &repo,
                    &workspace,
                    &path,
                    &row("images/during.jpg"),
                )?;
                resume
                    .send(())
                    .expect("the paused commit should be waiting to resume");
                Ok::<_, OxenError>(())
            };
            let (committed, edited) = tokio::join!(paused_commit, edit);
            committed?;
            edited?;

            let workspace = repositories::workspaces::get(&repo, &workspace.id)?
                .expect("a named workspace outlives its commit");
            assert!(
                repositories::workspaces::data_frames::is_indexed(&workspace, &path)?,
                "an edit made during the commit keeps the data frame indexed"
            );
            let next = commit(&workspace, &body("Commit the edit made during the commit"), "main")
                .await?;
            assert_eq!(
                committed_rows(&repo, &next, &path)?,
                8,
                "the next commit carries both added rows on the fixture's 6"
            );

            Ok(())
        })
        .await
    }

    /// An operation that stages a change and a rebase of the same workspace take turns. A row edit
    /// or a move in flight when the rebase starts is staged before the rebase reads the staged
    /// entries, so the rebase checks it for conflicts and keeps its index. One that starts while
    /// the rebase is deciding waits for the base to move and works on the new base: the edit is
    /// refused when its index is no longer the data frame's, rather than landing in an index
    /// nothing commits, and the move takes the branch's file. An upload that read the base before
    /// the rebase stages against the base the rebase moved to.
    #[tokio::test]
    async fn test_staging_and_a_rebase_take_turns() -> Result<(), OxenError> {
        // Skip duckdb if on windows
        if std::env::consts::OS == "windows" {
            return Ok(());
        }

        test::run_bounding_box_csv_repo_test_fully_committed_async(|repo| async move {
            let base = repositories::commits::head_commit(&repo)?;
            let path = test::test_bounding_box_csv();
            let row = |file: &str| serde_json::json!({"file": file, "label": "dog", "min_x": 1.0, "min_y": 2.0, "width": 3, "height": 4});
            let body = |message: &str| NewCommitBody {
                author: "author".to_string(),
                email: "email".to_string(),
                message: message.to_string(),
            };
            let indexed = |name: &'static str| {
                let (repo, base, path) = (&repo, &base, &path);
                async move {
                    let workspace = repositories::workspaces::create_with_name(
                        repo,
                        base,
                        name,
                        Some(name.to_string()),
                        true,
                    )
                    .await?;
                    repositories::workspaces::data_frames::index(repo, &workspace, path).await?;
                    Ok::<_, OxenError>(workspace)
                }
            };
            // An index built before sources were recorded, which a rebase stops counting as
            // current unless its data frame is staged.
            let forget_sources = |workspace: &Workspace| {
                let db_path = repositories::workspaces::data_frames::duckdb_path(workspace, &path);
                with_df_db_manager(&db_path, |manager| {
                    manager.with_conn(|conn| {
                        conn.execute_batch(&format!(
                            "DROP TABLE \"{}\"",
                            crate::constants::INDEX_SOURCE_TABLE
                        ))?;
                        Ok(())
                    })
                })
            };
            let add_row = |workspace: &Workspace, file: &'static str| {
                let (repo, workspace, path, row) =
                    (repo.clone(), workspace.clone(), path.clone(), row(file));
                async move {
                    tasks::spawn_blocking(move || {
                        repositories::workspaces::data_frames::rows::add(
                            &repo, &workspace, &path, &row,
                        )
                    })
                    .await?
                }
            };
            // Resumes the operation paused at `point` once `reached` fires and a second operation
            // waits on the workspace's edit gate: the registry's handle, the paused operation's,
            // and the waiting one's.
            let resume_once_other_waits =
                |workspace: &Workspace,
                 reached: oneshot::Receiver<()>,
                 resume: oneshot::Sender<()>,
                 start_other: oneshot::Sender<()>| {
                    let workspace = workspace.clone();
                    async move {
                        if reached.await.is_err() {
                            return;
                        }
                        start_other
                            .send(())
                            .expect("the other operation should be waiting to start");
                        let deadline = Instant::now() + Duration::from_secs(10);
                        while workspaces::base_gate::gate_handles(&workspace) < 3 {
                            assert!(
                                Instant::now() < deadline,
                                "the other operation should be waiting on the edit gate"
                            );
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                        resume
                            .send(())
                            .expect("the paused operation should be waiting to resume");
                    }
                };
            let clear_pause = |point: PausePoint, workspace: &Workspace| {
                PAUSES
                    .lock()
                    .expect("no test should panic while holding the pause registry")
                    .remove(&(point, workspace.workspace_repo.path.clone()));
            };

            // Two branches move on from the workspaces' base commit: one changes the data frame,
            // and the other adds a file beside it.
            repositories::branches::create(&repo, "changes-frame", &base.id)?;
            repositories::branches::create(&repo, "adds-file", &base.id)?;
            let writer = indexed("turns-frame-writer").await?;
            add_row(&writer, "images/branch.jpg").await?;
            commit(&writer, &body("Add a row on the branch"), "changes-frame").await?;
            let writer = repositories::workspaces::create(&repo, &base, "turns-file-writer", true)?;
            let note = writer.workspace_repo.path.join("note.txt");
            util::fs::write_to_path(&note, "A file beside the data frame")?;
            repositories::workspaces::files::add(&writer, &note).await?;
            let file_added = commit(&writer, &body("Add a file on the branch"), "adds-file").await?;

            // An edit in flight when a rebase starts, per case: the workspace, whether its index
            // records its source, and the branch.
            for (name, sourced, branch) in [
                ("turns-edit-first-conflict", true, "changes-frame"),
                ("turns-edit-first-unsourced", false, "adds-file"),
            ] {
                let workspace = indexed(name).await?;
                if !sourced {
                    forget_sources(&workspace)?;
                }
                let point = PausePoint::BaseHeld;
                let (reached, resume) = pause_commit_at(point, &workspace.workspace_repo.path);
                let (start_rebase, rebase_started) = oneshot::channel();
                let edit = async {
                    let result = add_row(&workspace, "images/in_flight.jpg").await;
                    clear_pause(point, &workspace);
                    result
                };
                let rebased = async {
                    match rebase_started.await {
                        Ok(()) => Some(rebase(&workspace, branch).await),
                        Err(_) => None,
                    }
                };
                let (edit, rebased, ()) = tokio::join!(
                    edit,
                    rebased,
                    resume_once_other_waits(&workspace, reached, resume, start_rebase),
                );
                edit?;
                let rebased = rebased.expect("the edit should pause before writing its row");
                let workspace = repositories::workspaces::get(&repo, name)?
                    .expect("a rebase keeps the workspace");
                assert!(
                    repositories::workspaces::data_frames::is_indexed(&workspace, &path)?,
                    "{name}: the rebase should keep the index holding the edit"
                );
                assert_eq!(
                    repositories::workspaces::data_frames::count(&workspace, &path)?,
                    7,
                    "{name}: the edit's row should read back on the fixture's 6"
                );
                if sourced {
                    assert!(
                        matches!(rebased, Err(OxenError::WorkspaceBehind(_))),
                        "{name}: the rebase should check the edit that was in flight for \
                         conflicts, got {rebased:?}"
                    );
                    assert_eq!(workspace.commit.id, base.id);
                } else {
                    rebased?;
                    assert_eq!(workspace.commit.id, file_added.id);
                    let landed = commit(&workspace, &body("Commit the edit"), branch).await?;
                    assert_eq!(
                        committed_rows(&repo, &landed, &path)?,
                        7,
                        "{name}: the commit after the rebase should carry the edit"
                    );
                }
            }

            // An edit that starts while a rebase is between its conflict check and moving the base
            for (name, sourced, branch) in [
                ("turns-rebase-first-changed", true, "changes-frame"),
                ("turns-rebase-first-unsourced", false, "adds-file"),
            ] {
                let workspace = indexed(name).await?;
                if !sourced {
                    forget_sources(&workspace)?;
                }
                let point = PausePoint::RebaseAfterStagedRead;
                let (reached, resume) = pause_commit_at(point, &workspace.workspace_repo.path);
                let (start_edit, edit_started) = oneshot::channel();
                let rebased = async {
                    let result = rebase(&workspace, branch).await;
                    clear_pause(point, &workspace);
                    result
                };
                let edit = async {
                    match edit_started.await {
                        Ok(()) => Some(add_row(&workspace, "images/late.jpg").await),
                        Err(_) => None,
                    }
                };
                let (rebased, edit, ()) = tokio::join!(
                    rebased,
                    edit,
                    resume_once_other_waits(&workspace, reached, resume, start_edit),
                );
                let rebased = rebased?;
                let edit = edit.expect("the rebase should pause before moving the base");
                assert!(
                    matches!(edit, Err(OxenError::WorkspaceStaleStagedIndex(_))),
                    "{name}: an edit to an index the rebase left behind should be refused, got \
                     {edit:?}"
                );
                assert!(
                    !get_staged_db_manager(&rebased.workspace_repo)?.exists(&path)?,
                    "{name}: the refused edit should not stage the data frame"
                );
                // Indexed again, the data frame takes the edit on the branch head's rows.
                repositories::workspaces::data_frames::index(&repo, &rebased, &path).await?;
                let head_rows = repositories::workspaces::data_frames::count(&rebased, &path)?;
                add_row(&rebased, "images/late.jpg").await?;
                let landed = commit(&rebased, &body("Commit the late edit"), branch).await?;
                assert_eq!(
                    committed_rows(&repo, &landed, &path)?,
                    head_rows + 1,
                    "{name}: the commit should carry the edit on the branch head's rows"
                );
            }

            // A move of the file the branch changed, in flight when a rebase starts: the rebase
            // waits for it, then finds the moved file staged and refuses.
            let branch = "changes-frame";
            let moved = Path::new("annotations").join("moved.csv");
            let move_file = |workspace: &Workspace| {
                let (workspace, path, moved) = (workspace.clone(), path.clone(), moved.clone());
                async move { repositories::workspaces::files::mv(&workspace, &path, &moved).await }
            };
            let workspace =
                repositories::workspaces::create(&repo, &base, "turns-move-first", true)?;
            let point = PausePoint::BaseHeld;
            let (reached, resume) = pause_commit_at(point, &workspace.workspace_repo.path);
            let (start_rebase, rebase_started) = oneshot::channel();
            let moving = async {
                let result = move_file(&workspace).await;
                clear_pause(point, &workspace);
                result
            };
            let rebased = async {
                match rebase_started.await {
                    Ok(()) => Some(rebase(&workspace, branch).await),
                    Err(_) => None,
                }
            };
            let (moving, rebased, ()) = tokio::join!(
                moving,
                rebased,
                resume_once_other_waits(&workspace, reached, resume, start_rebase),
            );
            moving?;
            let rebased = rebased.expect("the move should pause holding the base gate");
            assert!(
                matches!(rebased, Err(OxenError::WorkspaceBehind(_))),
                "the rebase should check the move that was in flight for conflicts, got \
                 {rebased:?}"
            );
            assert!(get_staged_db_manager(&workspace.workspace_repo)?.exists(&moved)?);

            // A move that starts while a rebase is between its conflict check and moving the
            // base, through the workspace as loaded before the rebase: it waits, then moves the
            // branch head's file rather than the one the workspace was on.
            let workspace =
                repositories::workspaces::create(&repo, &base, "turns-rebase-then-move", true)?;
            let point = PausePoint::RebaseAfterStagedRead;
            let (reached, resume) = pause_commit_at(point, &workspace.workspace_repo.path);
            let (start_move, move_started) = oneshot::channel();
            let rebased = async {
                let result = rebase(&workspace, branch).await;
                clear_pause(point, &workspace);
                result
            };
            let moving = async {
                match move_started.await {
                    Ok(()) => Some(move_file(&workspace).await),
                    Err(_) => None,
                }
            };
            let (rebased, moving, ()) = tokio::join!(
                rebased,
                moving,
                resume_once_other_waits(&workspace, reached, resume, start_move),
            );
            let rebased = rebased?;
            moving.expect("the rebase should pause before moving the base")?;
            let head_file = repositories::tree::get_file_by_path(&repo, &rebased.commit, &path)?
                .expect("the branch head should have the data frame");
            let landed = commit(&rebased, &body("Move the data frame"), branch).await?;
            assert!(repositories::tree::get_file_by_path(&repo, &landed, &path)?.is_none());
            let moved_file = repositories::tree::get_file_by_path(&repo, &landed, &moved)?
                .expect("the moved file should be in the commit");
            assert_eq!(
                moved_file.hash(),
                head_file.hash(),
                "a move that waited out the rebase should carry the branch's change"
            );

            // An upload reads the base to tell whether it changes the file, and waits on IO
            // before it stages. A rebase that lands in between is not held up, and the upload
            // then stages against the base the rebase moved to. Here it uploads the content the
            // branch head has, which changes the file of the base it first read and not the file
            // of the base it stages on, so nothing is staged.
            // The cases above that rebased onto this branch committed row edits to it, so its
            // head has changed the data frame as well as added a file, which the check below holds
            // this case to.
            let branch = "adds-file";
            let workspace =
                repositories::workspaces::create(&repo, &base, "turns-upload-overtaken", true)?;
            let head = repositories::commits::get_by_id(
                &repo,
                &repositories::branches::get_by_name(&repo, branch)?.commit_id,
            )?
            .expect("the branch head should exist");
            let head_file = repositories::tree::get_file_by_path(&repo, &head, &path)?
                .expect("the branch head should have the data frame");
            assert_ne!(
                Some(*head_file.hash()),
                repositories::tree::get_file_by_path(&repo, &base, &path)?.map(|file| *file.hash()),
                "the branch should have changed the data frame, or this case uploads nothing new"
            );
            let upload = workspace.workspace_repo.path.join(&path);
            repo.version_store()
                .copy_version_to_path(
                    &head_file.hash().to_string(),
                    &upload,
                    std::time::SystemTime::now(),
                )
                .await?;
            let point = PausePoint::AfterBaseRead;
            let (reached, resume) = pause_commit_at(point, &workspace.workspace_repo.path);
            let uploading = async {
                let result = repositories::workspaces::files::add(&workspace, &upload).await;
                clear_pause(point, &workspace);
                result
            };
            let rebased = async {
                if reached.await.is_err() {
                    return None;
                }
                // Bounded, and the upload resumes either way, so a rebase that waits on the
                // upload fails the test rather than hanging it.
                let rebased =
                    tokio::time::timeout(Duration::from_secs(10), rebase(&workspace, branch)).await;
                resume
                    .send(())
                    .expect("the paused upload should be waiting to resume");
                Some(rebased.expect("the rebase should not wait for the paused upload"))
            };
            let (uploading, rebased) = tokio::join!(uploading, rebased);
            uploading?;
            let rebased = rebased.expect("the upload should pause once it has read the base")?;
            assert_eq!(rebased.commit.id, head.id);
            assert!(
                !get_staged_db_manager(&rebased.workspace_repo)?.exists(&path)?,
                "an upload of the content the new base has should stage nothing"
            );

            // A rebase whose caller stops waiting keeps writing on its blocking task, and still
            // counts as a write on the repository, so an exclusive operation waits for it.
            let workspace =
                repositories::workspaces::create(&repo, &base, "turns-caller-gone", true)?;
            let point = PausePoint::RebaseAfterStagedRead;
            let (reached, resume) = pause_commit_at(point, &workspace.workspace_repo.path);
            tokio::select! {
                result = rebase(&workspace, branch) => {
                    clear_pause(point, &workspace);
                    panic!("the rebase should pause before moving the base, got {result:?}");
                }
                reached = reached => reached.expect("the rebase should reach its pause"),
            }
            assert!(
                matches!(
                    repo_locks::begin_exclusive_with_timeout(&repo, Duration::from_millis(50))
                        .await,
                    Err(OxenError::LockTimeout(_))
                ),
                "an exclusive operation should wait for a rebase its caller stopped waiting for"
            );
            resume
                .send(())
                .expect("the paused rebase should be waiting to resume");
            drop(
                repo_locks::begin_exclusive_with_timeout(&repo, Duration::from_secs(10)).await?,
            );
            let rebased = repositories::workspaces::get(&repo, &workspace.id)?
                .expect("a rebase keeps the workspace");
            assert_eq!(
                rebased.commit.id, head.id,
                "the rebase should finish once resumed, before the exclusive operation runs"
            );
            assert!(
                !COMMIT_LOCKS
                    .lock()
                    .expect("no test should panic while holding the commit lock registry")
                    .contains_key(&workspace.workspace_repo.path),
                "a rebase whose caller stopped waiting should still drop its lock entry"
            );

            // A data frame rename that a rebase overtakes after it exported the file and before
            // it published anything is refused, stages nothing, removes its export, and does not
            // move the index, so running it again works.
            let renamed = Path::new("annotations").join("renamed.csv");
            let workspace =
                repositories::workspaces::create(&repo, &base, "turns-rename-overtaken", true)?;
            repositories::workspaces::data_frames::index(&repo, &workspace, &path).await?;
            let point = PausePoint::RenameBeforePublish;
            let (prepared, resume) = pause_commit_at(point, &workspace.workspace_repo.path);
            let renaming = async {
                let result =
                    repositories::workspaces::data_frames::rename(&workspace, &path, &renamed)
                        .await;
                clear_pause(point, &workspace);
                result
            };
            let rebased = async {
                if prepared.await.is_err() {
                    return None;
                }
                let rebased =
                    tokio::time::timeout(Duration::from_secs(10), rebase(&workspace, branch)).await;
                resume
                    .send(())
                    .expect("the paused rename should be waiting to resume");
                Some(rebased.expect("the rebase should not wait for the paused rename"))
            };
            let (renaming, rebased) = tokio::join!(renaming, rebased);
            let rebased = rebased.expect("the rename should pause before publishing")?;
            assert!(
                matches!(renaming, Err(OxenError::WorkspaceBaseMoved(_))),
                "a rename a rebase overtook should be refused, got {renaming:?}"
            );
            assert!(
                !get_staged_db_manager(&rebased.workspace_repo)?.exists(&renamed)?,
                "the refused rename should leave its destination unstaged"
            );
            assert!(
                !rebased.workspace_repo.path.join(&renamed).exists(),
                "the refused rename should remove its export"
            );
            assert!(
                !repositories::workspaces::data_frames::duckdb_path(&rebased, &renamed).exists(),
                "the refused rename should not move the index"
            );
            repositories::workspaces::data_frames::rename(&rebased, &path, &renamed).await?;
            assert!(get_staged_db_manager(&rebased.workspace_repo)?.exists(&renamed)?);

            // A row edit that stages the data frame while a rename of it, not staged when the
            // rename began, is exporting the committed file: the rename carries the edit to the
            // new path instead of publishing the export over it.
            let renamed = Path::new("annotations").join("renamed-with-edit.csv");
            let workspace =
                repositories::workspaces::create(&repo, &base, "turns-rename-edited", true)?;
            repositories::workspaces::data_frames::index(&repo, &workspace, &path).await?;
            let point = PausePoint::RenameBeforePublish;
            let (prepared, resume) = pause_commit_at(point, &workspace.workspace_repo.path);
            let renaming = async {
                let result =
                    repositories::workspaces::data_frames::rename(&workspace, &path, &renamed)
                        .await;
                clear_pause(point, &workspace);
                result
            };
            let editing = async {
                if prepared.await.is_err() {
                    return None;
                }
                let added = add_row(&workspace, "edited-during-rename.jpg").await;
                resume
                    .send(())
                    .expect("the paused rename should be waiting to resume");
                Some(added)
            };
            let (renaming, edited) = tokio::join!(renaming, editing);
            edited.expect("the rename should pause before publishing")?;
            renaming?;
            let staged_db = get_staged_db_manager(&workspace.workspace_repo)?;
            assert!(
                staged_db.read_from_staged_db(&path)?.is_none(),
                "the rename should move the edited data frame off its old path"
            );
            assert!(
                staged_db.read_from_staged_db(&renamed)?.is_some(),
                "the rename should stage the new path"
            );
            let edited_rows = with_df_db_manager(
                &repositories::workspaces::data_frames::duckdb_path(&workspace, &renamed),
                |manager| {
                    manager.with_conn(|conn| {
                        if !df_db::table_exists(conn, crate::constants::TABLE_NAME)? {
                            return Ok(0);
                        }
                        Ok(conn.query_row(
                            &format!(
                                "SELECT count(*) FROM \"{}\" WHERE file = 'edited-during-rename.jpg'",
                                crate::constants::TABLE_NAME
                            ),
                            [],
                            |row| row.get::<_, i64>(0),
                        )?)
                    })
                },
            )?;
            assert_eq!(
                edited_rows, 1,
                "the new path's index should hold the row added during the rename"
            );

            // A named workspace whose commit wrote out its index keeps that index after the
            // commit. When the branch then reverts the file, a rebase onto it must not leave the
            // index standing in for the reverted file, though the index recorded that file as a
            // source when it was built.
            let head = repositories::commits::get_by_id(
                &repo,
                &repositories::branches::get_by_name(&repo, "main")?.commit_id,
            )?
            .expect("main should have a head");
            let before_edit = repositories::tree::get_file_by_path(&repo, &head, &path)?
                .expect("main should have the data frame");
            let editor = repositories::workspaces::create_with_name(
                &repo,
                &head,
                "turns-revert-editor",
                Some("turns-revert-editor".to_string()),
                true,
            )
            .await?;
            repositories::workspaces::data_frames::index(&repo, &editor, &path).await?;
            add_row(&editor, "reverted-later.jpg").await?;
            let edited = commit(&editor, &body("Add a row"), "main").await?;
            let reverter =
                repositories::workspaces::create(&repo, &edited, "turns-reverter", true)?;
            crate::core::v_latest::workspaces::files::add_version_file(
                &reverter,
                &path,
                &before_edit.hash().to_string(),
            )
            .await?;
            commit(&reverter, &body("Revert the row"), "main").await?;
            let editor = repositories::workspaces::get_by_dir(&repo, &editor.workspace_repo.path)?
                .expect("the named workspace should still exist");
            let rebased = rebase(&editor, "main").await?;
            assert_ne!(
                repositories::workspaces::data_frames::index_status(&rebased, &path)?,
                repositories::workspaces::data_frames::IndexStatus::Current,
                "a rebase onto a branch that reverted the file should not keep the index of the \
                 file it reverted"
            );

            // An index whose file the branch leaves alone is kept.
            let main_head = repositories::commits::get_by_id(
                &repo,
                &repositories::branches::get_by_name(&repo, "main")?.commit_id,
            )?
            .expect("main should have a head");
            let keeper = repositories::workspaces::create(&repo, &main_head, "turns-keeper", true)?;
            repositories::workspaces::data_frames::index(&repo, &keeper, &path).await?;
            let unrelated =
                repositories::workspaces::create(&repo, &main_head, "turns-unrelated", true)?;
            crate::core::v_latest::workspaces::files::add_version_file(
                &unrelated,
                Path::new("unrelated").join("copy.csv"),
                &before_edit.hash().to_string(),
            )
            .await?;
            commit(&unrelated, &body("Add an unrelated file"), "main").await?;
            let rebased = rebase(&keeper, "main").await?;
            assert_ne!(rebased.commit.id, main_head.id, "the rebase should move the base");
            assert_eq!(
                repositories::workspaces::data_frames::index_status(&rebased, &path)?,
                repositories::workspaces::data_frames::IndexStatus::Current,
                "a rebase onto a branch that left the file alone should keep its index"
            );

            Ok(())
        })
        .await
    }

    /// The number of rows `commit` records for the data frame at `path`.
    fn committed_rows(
        repo: &LocalRepository,
        commit: &Commit,
        path: &Path,
    ) -> Result<usize, OxenError> {
        match repositories::tree::get_file_by_path(repo, commit, path)?
            .expect("the data frame should be in the commit")
            .metadata()
        {
            Some(GenericMetadata::MetadataTabular(m)) => Ok(m.tabular.height),
            other => panic!("the data frame should have tabular metadata, got {other:?}"),
        }
    }

    /// Where a test can pause a commit, a rebase, or an operation that stages a change.
    #[derive(Clone, Copy, PartialEq, Eq, Hash)]
    pub(in crate::core::v_latest::workspaces) enum PausePoint {
        /// Once the staged entries have been read.
        AfterStagedRead,
        /// Once the commit has been built on the branch head, before the branch moves to it.
        BeforeRefUpdate,
        /// Once a data frame has been written out, before its index records the file written.
        BeforeIndexSources,
        /// Once a rebase has read the staged entries and found no conflict, before it moves the
        /// base commit.
        RebaseAfterStagedRead,
        /// Once an operation that stages a change shares the workspace's base gate, before it
        /// reads the base or stages anything.
        BaseHeld,
        /// Once an operation that stages a change has read the base commit it stages against,
        /// holding no gate.
        AfterBaseRead,
        /// Once a data frame rename has exported the file to its new path and prepared staging
        /// it, holding no gate, before it publishes anything.
        RenameBeforePublish,
    }

    type PauseHandles = (oneshot::Sender<()>, oneshot::Receiver<()>);

    // Pauses installed by `pause_commit_at`, keyed by point and workspace repo path so a pause
    // only ever stops the commit of the workspace that installed it, at the point it named.
    static PAUSES: LazyLock<StdMutex<HashMap<(PausePoint, PathBuf), PauseHandles>>> =
        LazyLock::new(|| StdMutex::new(HashMap::new()));

    /// Called at `point`, on a blocking thread. If a pause is installed there for this workspace,
    /// signals that the operation reached it and blocks until resumed. One-shot: the pause is
    /// removed when first reached.
    pub(in crate::core::v_latest::workspaces) fn pause_at(
        point: PausePoint,
        workspace_path: &Path,
    ) {
        let pause = PAUSES
            .lock()
            .expect("no test should panic while holding the pause registry")
            .remove(&(point, workspace_path.to_path_buf()));
        if let Some((reached, resume)) = pause {
            reached
                .send(())
                .expect("the test waiting on the pause should still be listening");
            resume
                .blocking_recv()
                .expect("the test should resume the paused commit");
        }
    }

    /// Commits `workspace` to `main`, then removes any pause at `point` the commit returned
    /// without reaching. That ends the wait on the pause's receiver, so a commit that fails before
    /// its pause makes the test fail with its error instead of hanging.
    async fn commit_then_clear_pause(
        point: PausePoint,
        workspace: &Workspace,
        body: &NewCommitBody,
    ) -> Result<Commit, OxenError> {
        let result = commit(workspace, body, "main").await;
        PAUSES
            .lock()
            .expect("no test should panic while holding the pause registry")
            .remove(&(point, workspace.workspace_repo.path.clone()));
        result
    }

    /// Makes the next commit of the workspace at `workspace_path` pause at `point`. Returns a
    /// receiver that fires once it pauses and a sender that resumes it.
    fn pause_commit_at(
        point: PausePoint,
        workspace_path: &Path,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached_tx, reached_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        PAUSES
            .lock()
            .expect("no test should panic while holding the pause registry")
            .insert(
                (point, workspace_path.to_path_buf()),
                (reached_tx, resume_rx),
            );
        (reached_rx, resume_tx)
    }
}
