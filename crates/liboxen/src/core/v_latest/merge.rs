use crate::config::UserConfig;
use crate::constants;
use crate::core::db;
use crate::core::db::key_val::kv_db::write_synced;
pub use crate::core::merge::entry_merge_conflict_db_reader::EntryMergeConflictDBReader;
pub use crate::core::merge::node_merge_conflict_db_reader::NodeMergeConflictDBReader;
use crate::core::merge::node_merge_conflict_reader::NodeMergeConflictReader;
use crate::core::merge::{clear_merge_record, db_path, has_merge_head, node_merge_conflict_writer};
use crate::core::refs::with_ref_manager;
use crate::core::staged::get_staged_db_manager;
use crate::core::staged::staged_db_manager::existing_staged_db_manager;
use crate::core::v_latest::branches::OnConflict;
use crate::core::v_latest::commits::{get_commit_or_head, list_between, list_from_with_depth};
use crate::core::v_latest::merge_marker;
use crate::error::OxenError;
use crate::model::StagedEntryStatus;
use crate::model::merge_conflict::NodeMergeConflict;
use crate::model::merkle_tree::node::StagedMerkleTreeNode;
use crate::model::merkle_tree::node::file_node::FileNode;
use crate::model::merkle_tree::node::{EMerkleTreeNode, MerkleTreeNode};
use crate::model::{Branch, Commit, LocalRepository, User};
use crate::model::{MerkleHash, PartialNode};
use crate::model::{NewCommit, NewCommitBody};
use crate::repositories;
use crate::repositories::commits::commit_writer;
use crate::repositories::merge::MergeCommits;
use crate::tasks;
use crate::util;

use rocksdb::{DB, WriteBatch};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::str;
use std::sync::Arc;

use super::index::CommitMerkleTree;
use super::index::restore;
use super::index::restore::FileToRestore;

// entries_to_restore: files that ought to be restored from the currently traversed tree
// I.e., In walk_merge_commit, it contains merge commit files that are not present in or have changed from the base tree
// cannot_overwrite_entries: files that would be restored, but are modified from the from_tree, and thus would erase work if overwritten

// for walk_base_dir, the 'entries to restore' are actually entries being removed
struct MergeResult {
    pub entries_to_restore: Vec<FileToRestore>,
    pub cannot_overwrite_entries: Vec<PathBuf>,
}

impl MergeResult {
    pub fn new() -> Self {
        MergeResult {
            entries_to_restore: vec![],
            cannot_overwrite_entries: vec![],
        }
    }
}

/// Whether a merge is attached to a local working tree.
#[derive(Debug, Clone, Copy)]
enum LocalCheckout {
    /// Server-side merge: operates on tree data only and does not touch the working tree.
    Absent,
    /// Client-side merge: restores files on disk and advances HEAD, bracketed by MERGE_IN_PROGRESS.
    ///
    /// `is_resume` is true when a prior attempt at this target was interrupted. A fast-forward then
    /// force-restores instead of conflict-checking, and a three-way merge accepts the changes that
    /// attempt staged.
    Present { is_resume: bool },
}

impl LocalCheckout {
    fn writes_to_disk(self) -> bool {
        matches!(self, Self::Present { .. })
    }

    fn is_resume(self) -> bool {
        matches!(self, Self::Present { is_resume: true })
    }
}

/// Result of a three-way merge conflict analysis: the conflicts, and what the merge branch changed
/// that base did not.
struct MergeConflictAnalysis {
    conflicts: Vec<NodeMergeConflict>,
    /// The files whose change on the merge branch applies to the base tree.
    entries: Vec<MergeEntry>,
}

/// A file the merge branch added, modified, or removed since the LCA, where base left it alone.
struct MergeEntry {
    /// The file's path, relative to the repository.
    path: PathBuf,
    /// Whether the merge branch added, modified, or removed the file.
    status: StagedEntryStatus,
    /// The merge branch's file, or for a removal the one it removed.
    file_node: FileNode,
    /// Base's file, or `None` for one the merge branch added.
    base_file_node: Option<FileNode>,
}

impl MergeEntry {
    fn to_staged_node(&self) -> StagedMerkleTreeNode {
        // The commit writer's existing children use full relative paths (e.g. "data/b.txt") as
        // their names, so a staged entry must match.
        let mut named_node = self.file_node.clone();
        named_node.set_name(&self.path.to_string_lossy());
        StagedMerkleTreeNode {
            status: self.status.clone(),
            node: MerkleTreeNode::from_file(named_node),
        }
    }
}

pub async fn has_conflicts(
    repo: &LocalRepository,
    base_branch: &Branch,
    merge_branch: &Branch,
) -> Result<bool, OxenError> {
    let base_commit =
        repositories::commits::get_commit_or_head(repo, Some(base_branch.commit_id.clone()))?;
    let merge_commit =
        repositories::commits::get_commit_or_head(repo, Some(merge_branch.commit_id.clone()))?;

    let res = can_merge_commits(repo, &base_commit, &merge_commit).await?;
    Ok(!res)
}

pub fn list_conflicts(repo: &LocalRepository) -> Result<Vec<NodeMergeConflict>, OxenError> {
    match NodeMergeConflictReader::new(repo) {
        Ok(reader) => reader.list_conflicts(),
        Err(e) => {
            log::debug!("Error creating NodeMergeConflictReader: {e}");
            Ok(Vec::new())
        }
    }
}

pub fn mark_conflict_as_resolved(repo: &LocalRepository, path: &Path) -> Result<(), OxenError> {
    node_merge_conflict_writer::mark_conflicts_as_resolved_in_db(repo, &[path.to_path_buf()])
}

/// Check if there are conflicts between the merge commit and the base commit
/// Returns true if there are no conflicts, false if there are conflicts
pub async fn can_merge_commits(
    repo: &LocalRepository,
    base_commit: &Commit,
    merge_commit: &Commit,
) -> Result<bool, OxenError> {
    let lca = lowest_common_ancestor_from_commits(repo, base_commit, merge_commit)?;

    let merge_commits = MergeCommits {
        lca,
        base: base_commit.clone(),
        merge: merge_commit.clone(),
    };

    if merge_commits.is_fast_forward_merge() {
        // If it is fast forward merge, there are no merge conflicts
        return Ok(true);
    }

    let analysis = find_merge_conflicts(repo, &merge_commits)?;
    Ok(analysis.conflicts.is_empty())
}

pub async fn list_conflicts_between_branches(
    repo: &LocalRepository,
    base_branch: &Branch,
    merge_branch: &Branch,
) -> Result<Vec<PathBuf>, OxenError> {
    let base_commit = get_commit_or_head(repo, Some(base_branch.commit_id.clone()))?;
    let merge_commit = get_commit_or_head(repo, Some(merge_branch.commit_id.clone()))?;

    list_conflicts_between_commits(repo, &base_commit, &merge_commit).await
}

pub fn list_commits_between_branches(
    repo: &LocalRepository,
    base_branch: &Branch,
    head_branch: &Branch,
) -> Result<Vec<Commit>, OxenError> {
    log::debug!("list_commits_between_branches() base: {base_branch:?} head: {head_branch:?}");
    let base_commit = get_commit_or_head(repo, Some(base_branch.commit_id.clone()))?;
    let head_commit = get_commit_or_head(repo, Some(head_branch.commit_id.clone()))?;

    let Some(lca) = lowest_common_ancestor_from_commits(repo, &base_commit, &head_commit)? else {
        return Err(OxenError::basic_str(format!(
            "Error: head commit {:?} and base commit {:?} have no common ancestor",
            head_commit.id, base_commit.id
        )));
    };

    log::debug!(
        "list_commits_between_branches {base_commit:?} -> {head_commit:?} found lca {lca:?}"
    );
    list_between(repo, &lca, &head_commit)
}

pub fn list_commits_between_commits(
    repo: &LocalRepository,
    base_commit: &Commit,
    head_commit: &Commit,
) -> Result<Vec<Commit>, OxenError> {
    log::debug!("list_commits_between_commits()\nbase: {base_commit}\nhead: {head_commit}");

    let Some(lca) = lowest_common_ancestor_from_commits(repo, base_commit, head_commit)? else {
        return Err(OxenError::basic_str(format!(
            "Error: head commit {:?} and base commit {:?} have no common ancestor",
            head_commit.id, base_commit.id
        )));
    };

    log::debug!("For commits {base_commit:?} -> {head_commit:?} found lca {lca:?}");

    log::debug!("Reading history from lca to head");
    list_between(repo, &lca, head_commit)
}

pub async fn list_conflicts_between_commits(
    repo: &LocalRepository,
    base_commit: &Commit,
    merge_commit: &Commit,
) -> Result<Vec<PathBuf>, OxenError> {
    let lca = lowest_common_ancestor_from_commits(repo, base_commit, merge_commit)?;

    let merge_commits = MergeCommits {
        lca,
        base: base_commit.clone(),
        merge: merge_commit.clone(),
    };
    let analysis = find_merge_conflicts(repo, &merge_commits)?;
    Ok(analysis
        .conflicts
        .iter()
        .map(|c| {
            let (_, path) = &c.base_entry;
            path.to_owned()
        })
        .collect())
}

/// Server-side merge: merge a branch into a base branch.
/// Updates the base branch ref on success. Does not modify the working directory or HEAD.
///
/// `author` attributes the merge commit to the user who initiated the merge.
///
/// See the docs for merge_commits for details on how three-way merging works, including definitions
/// of the terms used.
///
/// # Errors
/// - `OxenError::UpstreamMergeConflict` if the branches have conflicting changes.
/// - `OxenError::BranchHeadMismatch` if the base branch is no longer at `base_branch.commit_id`,
///   which leaves it where it is.
/// - `OxenError::BranchNotFound` if the base branch has been deleted.
/// - Other `OxenError` variants for internal failures (missing commits, tree corruption, etc.).
pub async fn merge_into_base(
    repo: &LocalRepository,
    merge_branch: &Branch,
    base_branch: &Branch,
    author: &User,
) -> Result<Commit, OxenError> {
    log::debug!("merge_into_base merge {merge_branch} into {base_branch}");

    let base_commit = get_commit_or_head(repo, Some(base_branch.commit_id.clone()))?;
    let merge_commit = get_commit_or_head(repo, Some(merge_branch.commit_id.clone()))?;

    let lca = lowest_common_ancestor_from_commits(repo, &base_commit, &merge_commit)?
        .ok_or_else(|| OxenError::basic_str("Cannot merge branches with no common ancestor"))?;
    log::debug!("merge_into_base base: {base_commit:?} merge: {merge_commit:?} lca: {lca:?}");

    let commits = MergeCommits {
        lca: Some(lca),
        base: base_commit,
        merge: merge_commit,
    };

    let commit = if commits.is_already_up_to_date() {
        // Merge branch is an ancestor of base (or equal tips) — base already contains everything
        // from merge. Mirrors `git merge`'s "Already up to date" outcome: no merge commit, base
        // unchanged.
        commits.base
    } else if commits.is_fast_forward_merge() {
        commits.merge
    } else {
        server_three_way_merge(repo, &commits, author).await?
    };

    // Move the base branch only from the head the merge was computed from, so a write that moved
    // it since fails this merge rather than being discarded. A merge that adds nothing goes
    // through the same check, so it never reports success for a head the branch has left.
    repositories::branches::update_async(
        repo,
        &base_branch.name,
        &commit.id,
        Some(&base_branch.commit_id),
    )
    .await?;
    Ok(commit)
}

/// Server-side three-way merge: creates a merge commit from tree data without touching the working
/// directory. Returns `Err(UpstreamMergeConflict)` if there are conflicts.
async fn server_three_way_merge(
    repo: &LocalRepository,
    merge_commits: &MergeCommits,
    author: &User,
) -> Result<Commit, OxenError> {
    log::debug!(
        "server_three_way_merge: base commit {} -> merge commit {}",
        merge_commits.base.id,
        merge_commits.merge.id
    );

    // 1. Find conflicts and collect merge entries in a single tree traversal
    let analysis = find_merge_conflicts(repo, merge_commits)?;

    if !analysis.conflicts.is_empty() {
        return Err(OxenError::UpstreamMergeConflict(
            format!(
                "Unable to merge {} into {} due to {} conflicts.",
                merge_commits.merge.id,
                merge_commits.base.id,
                analysis.conflicts.len()
            )
            .into(),
        ));
    }

    // 2. Build the merge commit from the trees and the collected entries
    create_merge_commit(repo, merge_commits, &analysis, author)
}

/// Client-side merge that alters the local checkout. Merge into the current branch. Returns the
/// merge commit if successful, and None if there are conflicts
pub async fn merge(
    repo: &LocalRepository,
    branch_name: impl AsRef<str>,
) -> Result<Option<Commit>, OxenError> {
    let branch_name = branch_name.as_ref();

    let merge_branch = repositories::branches::get_by_name(repo, branch_name)?;

    let base_commit = repositories::commits::head_commit(repo)?;
    let merge_commit = get_commit_or_head(repo, Some(merge_branch.commit_id.clone()))?;
    let lca = lowest_common_ancestor_from_commits(repo, &base_commit, &merge_commit)?
        .ok_or_else(|| OxenError::basic_str("Cannot merge branches with no common ancestor"))?;
    let commits = MergeCommits {
        lca: Some(lca),
        base: base_commit,
        merge: merge_commit,
    };
    merge_commits(repo, &commits, LocalCheckout::Present { is_resume: false }).await
}

/// Server-safe merge of two commits. Does not touch the working directory or
/// HEAD — the caller is responsible for updating the branch ref.
///
/// Use this variant from server code paths that must not mutate on-disk files.
/// For the client-side equivalent that updates the checkout and HEAD, see
/// [`merge_commit_into_base`].
pub async fn merge_commit_into_base_server_safe(
    repo: &LocalRepository,
    merge_commit: &Commit,
    base_commit: &Commit,
) -> Result<Option<Commit>, OxenError> {
    let maybe_lca = lowest_common_ancestor_from_commits(repo, base_commit, merge_commit)?;
    log::debug!(
        "merge_commit_into_base_server_safe has lca {maybe_lca:?} for merge commit {merge_commit:?} and base {base_commit:?}"
    );

    let commits = MergeCommits {
        lca: maybe_lca,
        base: base_commit.to_owned(),
        merge: merge_commit.to_owned(),
    };

    merge_commits(repo, &commits, LocalCheckout::Absent).await
}

/// Client-side merge of two commits. Updates files on disk and advances HEAD.
///
/// For the server-side equivalent that never touches the working directory,
/// see [`merge_commit_into_base_server_safe`].
pub async fn merge_commit_into_base(
    repo: &LocalRepository,
    merge_commit: &Commit,
    base_commit: &Commit,
) -> Result<Option<Commit>, OxenError> {
    let maybe_lca = lowest_common_ancestor_from_commits(repo, base_commit, merge_commit)?;
    log::debug!(
        "merge_commit_into_base has lca {maybe_lca:?} for merge commit {merge_commit:?} and base {base_commit:?}"
    );

    let commits = MergeCommits {
        lca: maybe_lca,
        base: base_commit.to_owned(),
        merge: merge_commit.to_owned(),
    };

    merge_commits(repo, &commits, LocalCheckout::Present { is_resume: false }).await
}

pub fn has_file(repo: &LocalRepository, path: &Path) -> Result<bool, OxenError> {
    let db_path = db_path(repo);
    log::debug!("Merger::new() DB {db_path:?}");
    let opts = db::key_val::opts::default();
    let merge_db = DB::open(&opts, dunce::simplified(&db_path))?;

    NodeMergeConflictDBReader::has_file(&merge_db, path)
}

pub fn remove_conflict_path(repo: &LocalRepository, path: &Path) -> Result<(), OxenError> {
    let db_path = db_path(repo);
    log::debug!("Merger::new() DB {db_path:?}");
    let opts = db::key_val::opts::default();
    let merge_db = DB::open(&opts, dunce::simplified(&db_path))?;

    let path_str = path.to_str().unwrap();
    let key = path_str.as_bytes();
    merge_db.delete(key)?;
    Ok(())
}

/// Abandon an interrupted or in-conflict merge: restore the working tree to HEAD, unstage
/// everything, and clear every piece of merge state on disk. Uncommitted changes to tracked files
/// are lost, even ones the merge left alone.
///
/// Returns `OxenError::NoMergeInProgress` if there is nothing to abort.
pub async fn abort_merge(repo: &LocalRepository) -> Result<(), OxenError> {
    let hidden_dir = util::fs::oxen_hidden_dir(&repo.path);
    let merge_head_path = hidden_dir.join(constants::MERGE_HEAD_FILE);
    let conflict_db_path = db_path(repo);

    // Gather the identifier of whatever target the in-progress merge was
    // restoring toward. Either the MERGE_IN_PROGRESS marker (a merge
    // interrupted part way) or MERGE_HEAD (3-way conflict state) will tell us. If
    // neither is present, there's no merge to abort. (The conflicts DB
    // directory can exist as an empty rocksdb dir left over from a previous
    // merge, so it is not a reliable "in progress" signal on its own.)
    let target_id = match merge_marker::read(repo).await? {
        Some(id) => Some(id),
        None if merge_head_path.exists() => Some(
            util::fs::read_from_path(&merge_head_path)?
                .trim()
                .to_string(),
        ),
        None => None,
    };

    if target_id.is_none() {
        return Err(OxenError::NoMergeInProgress);
    }

    let head_commit = repositories::commits::head_commit(repo)?;

    // If we know what the working tree was being pushed toward, synthesize that
    // as the "from" commit so checkout_commit performs the reverse restore.
    let from_commit = target_id
        .as_deref()
        .and_then(|id| repositories::commits::get_by_id(repo, id).ok().flatten());

    repositories::branches::checkout_commit_from_commit(
        repo,
        &head_commit,
        &from_commit,
        OnConflict::Overwrite,
    )
    .await?;

    // Unstage everything, as git's `merge --abort` resets its index. A merge that stopped on
    // conflicts leaves its other changes staged, and a later `oxen commit` would take them.
    let staged_repo = repo.clone();
    tasks::spawn_blocking(move || {
        if let Some(staged_db) = existing_staged_db_manager(&staged_repo)? {
            staged_db.clear()?;
        }
        Ok::<_, OxenError>(())
    })
    .await??;

    clear_merge_record(repo)?;
    if conflict_db_path.exists() {
        tokio::fs::remove_dir_all(&conflict_db_path).await?;
    }

    println!("Merge aborted. HEAD is {}", head_commit.id);
    Ok(())
}

pub fn find_merge_commits<S: AsRef<str>>(
    repo: &LocalRepository,
    branch_name: S,
) -> Result<MergeCommits, OxenError> {
    let branch_name = branch_name.as_ref();

    let current_branch = repositories::branches::current_branch(repo)?
        .ok_or_else(|| OxenError::basic_str("No current branch"))?;

    let head_commit =
        repositories::commits::get_commit_or_head(repo, Some(current_branch.name.clone()))?;

    let merge_commit = get_commit_or_head(repo, Some(branch_name))?;

    let lca = lowest_common_ancestor_from_commits(repo, &head_commit, &merge_commit)?;

    Ok(MergeCommits {
        lca,
        base: head_commit,
        merge: merge_commit,
    })
}

/// Check if HEAD is in the direct parent chain of the merge commit. If it is a direct parent, we can just fast forward
pub fn lowest_common_ancestor(
    repo: &LocalRepository,
    branch_name: impl AsRef<str>,
) -> Result<Option<Commit>, OxenError> {
    let branch_name = branch_name.as_ref();
    let current_branch = repositories::branches::current_branch(repo)?
        .ok_or_else(|| OxenError::basic_str("No current branch"))?;

    let base_commit =
        repositories::commits::get_commit_or_head(repo, Some(current_branch.name.clone()))?;
    let merge_commit = repositories::commits::get_commit_or_head(repo, Some(branch_name))?;

    lowest_common_ancestor_from_commits(repo, &base_commit, &merge_commit)
}

/// Fast-forward merge.
///
/// When `update_working_dir` is `true` (client-side), the function checks for
/// uncommitted local changes that would be overwritten, restores/removes files
/// on disk, and advances HEAD.
///
/// When `update_working_dir` is `false` (server-side), no working-directory or
/// HEAD operations are performed — only the merge commit is returned so the
/// caller can update the branch ref.
async fn fast_forward_merge(
    repo: &LocalRepository,
    base_commit: &Commit,
    merge_commit: &Commit,
    checkout: LocalCheckout,
) -> Result<Option<Commit>, OxenError> {
    log::debug!("FF merge!");

    if base_commit == merge_commit {
        // If the base commit is the same as the merge commit, there is nothing to merge
        return Ok(None);
    }

    if !checkout.writes_to_disk() {
        // Server-side: no checkout to update, just return the merge commit.
        return Ok(Some(merge_commit.clone()));
    }

    let is_resume = checkout.is_resume();

    // Collect all dir and vnode hashes while loading the merge tree
    // This is done to identify shared dirs/vnodes between the merge and base trees while loading the base tree
    let mut merge_hashes = HashSet::new();
    let Some(merge_tree) = repositories::tree::get_root_with_children_and_node_hashes(
        repo,
        merge_commit,
        None,
        Some(&mut merge_hashes),
        None,
    )?
    else {
        return Err(OxenError::basic_str("Cannot get root node for base commit"));
    };

    // Collect every shared dir/vnode hash between the trees, load the base tree's unique nodes and collect them as 'partial nodes'
    // These are done to skip checks for shared dirs/vnodes and avoid slow tree traversals when comparing files in the recursvie functions respectively
    let mut shared_hashes = HashSet::new();
    let mut partial_nodes = HashMap::new();
    let Some(base_tree) = repositories::tree::get_root_with_children_and_partial_nodes(
        repo,
        base_commit,
        Some(&merge_hashes),
        None,
        Some(&mut shared_hashes),
        &mut partial_nodes,
    )?
    else {
        return Err(OxenError::basic_str(
            "Cannot get root node for merge commit",
        ));
    };

    // Stop early if there are conflicts
    let (merge_tree_results, seen_files) =
        walk_merge_commit(repo, &merge_tree, &partial_nodes, &shared_hashes, is_resume).await?;

    if !merge_tree_results.cannot_overwrite_entries.is_empty() {
        return Err(OxenError::cannot_overwrite_files(
            &merge_tree_results.cannot_overwrite_entries,
        ));
    }

    let base_tree_results =
        walk_base_dir(repo, &base_tree, &shared_hashes, &seen_files, is_resume).await?;

    // If there are no conflicts, restore the entries
    // Grouping the processing of merge_tree_results and base_tree_results like this ensures no files are modified if the merge doesn't complete
    if base_tree_results.cannot_overwrite_entries.is_empty() {
        for entry in &merge_tree_results.entries_to_restore {
            util::fs::working_tree_path(&repo.path, &entry.path)?;
        }

        // All conflict checks have passed; the next lines mutate the working
        // tree. Write the resume marker *now* so a SIGTERM mid-restore is
        // recoverable, but no marker is left behind when the merge errors out
        // earlier for an unrelated reason.
        merge_marker::write(repo, &merge_commit.id).await?;

        let version_store = repo.version_store();
        for entry in merge_tree_results.entries_to_restore.iter() {
            restore::restore_file(repo, &entry.file_node, &entry.path, &version_store).await?;
        }

        // TODO: Make a new struct called 'BaseResults' that's exactly like MergeResults, but with 'entries_to_remove' instead
        for entry in base_tree_results.entries_to_restore.iter() {
            util::fs::remove_file(&entry.path)?;
        }
    } else {
        // If there are conflicts, return an error without removing anything
        return Err(OxenError::cannot_overwrite_files(
            &base_tree_results.cannot_overwrite_entries,
        ));
    }

    // Move the HEAD forward to this commit
    with_ref_manager(repo, |manager| manager.set_head_commit_id(&merge_commit.id))?;

    // Mutation complete; the marker is no longer load-bearing.
    merge_marker::clear(repo).await?;

    Ok(Some(merge_commit.clone()))
}

/// Walk the merge tree and decide, file by file, whether each entry can be safely restored
/// from the version store or whether the working copy looks like a local edit we shouldn't
/// stomp on. Returns the populated `MergeResult` plus the set of paths actually seen on the
/// merge side, which `walk_base_dir` consumes to find files HEAD has but the merge target
/// doesn't (i.e., deletions to apply).
async fn walk_merge_commit<'a>(
    repo: &LocalRepository,
    root: &'a MerkleTreeNode,
    base_files: &HashMap<PathBuf, PartialNode>,
    shared_hashes: &HashSet<MerkleHash>,
    is_resume: bool,
) -> Result<(MergeResult, HashSet<PathBuf>), OxenError> {
    let mut results = MergeResult::new();
    let mut seen_files: HashSet<PathBuf> = HashSet::new();
    let mut stack: Vec<(PathBuf, &'a MerkleTreeNode)> = vec![(PathBuf::new(), root)];

    while let Some((path, node)) = stack.pop() {
        match &node.node {
            EMerkleTreeNode::File(merge_file_node) => {
                let file_path = path.join(merge_file_node.name());
                seen_files.insert(file_path.clone());

                // If file_path is found in the base tree, look up the corresponding PartialNode —
                // the minimal representation needed to decide whether to restore. PartialNodes are
                // keyed by base-tree path so that a file moved between base and merge is correctly
                // detected as "shouldn't restore".
                if is_resume {
                    // Resuming an interrupted merge targeting this same commit: trust the target
                    // and force-restore every file the merge wants, regardless of working-tree state.
                    results.entries_to_restore.push(FileToRestore {
                        file_node: merge_file_node.clone(),
                        path: file_path.clone(),
                    });
                } else if let Some(base_file_node) = base_files.get(&file_path) {
                    if node.hash != base_file_node.hash {
                        let should_restore = restore::should_restore_partial_node(
                            repo,
                            Some(base_file_node.clone()),
                            merge_file_node,
                            &file_path,
                        )
                        .await?;
                        if should_restore {
                            results.entries_to_restore.push(FileToRestore {
                                file_node: merge_file_node.clone(),
                                path: file_path.clone(),
                            });
                        } else {
                            results.cannot_overwrite_entries.push(file_path.clone());
                        }
                    } else {
                        // Merge target matches base for this path — nothing to apply, so a
                        // locally modified working copy is not an overwrite conflict.
                        log::debug!("Merge entry has not changed: {file_path:?}");
                    }
                } else if restore::should_restore_file(repo, None, merge_file_node, &file_path)
                    .await?
                {
                    results.entries_to_restore.push(FileToRestore {
                        file_node: merge_file_node.clone(),
                        path: file_path.clone(),
                    });
                } else {
                    results.cannot_overwrite_entries.push(file_path.clone());
                }
            }
            EMerkleTreeNode::Directory(dir_node) => {
                // Early exit if the directory is the same in the from and target trees.
                if shared_hashes.contains(&node.hash) {
                    continue;
                }
                let dir_path = path.join(dir_node.name());
                // Only enqueue children of vnodes not shared between the trees.
                for vnode in &node.children {
                    if !shared_hashes.contains(&vnode.hash) {
                        for child in &vnode.children {
                            log::debug!("walk_merge_commit child_path {child}");
                            stack.push((dir_path.clone(), child));
                        }
                    }
                }
            }
            EMerkleTreeNode::Commit(_) => {
                // Skip the commit wrapper to its root directory.
                let root_dir = repositories::tree::get_root_dir(node)?;
                stack.push((path, root_dir));
            }
            _ => {
                return Err(OxenError::basic_str(
                    "Got an unexpected node type during checkout",
                ));
            }
        }
    }

    Ok((results, seen_files))
}

/// Walk the base (HEAD) tree to find files that exist in HEAD but not in the merge target —
/// those are deletions the FF merge must apply on disk. Same iterative async depth-first
/// search shape as `walk_merge_commit`. `merge_files` is the set of paths the merge walker
/// visited.
async fn walk_base_dir<'a>(
    repo: &LocalRepository,
    root: &'a MerkleTreeNode,
    shared_hashes: &HashSet<MerkleHash>,
    merge_files: &HashSet<PathBuf>,
    is_resume: bool,
) -> Result<MergeResult, OxenError> {
    let mut results = MergeResult::new();
    let mut stack: Vec<(PathBuf, &'a MerkleTreeNode)> = vec![(PathBuf::new(), root)];

    while let Some((path, node)) = stack.pop() {
        match &node.node {
            EMerkleTreeNode::File(base_file_node) => {
                let file_path = path.join(base_file_node.name());
                // Only consider paths in HEAD that aren't also in the merge tree — those are
                // the deletions to apply.
                if !merge_files.contains(&file_path) {
                    let Ok(full_path) = util::fs::working_tree_path(&repo.path, &file_path) else {
                        log::warn!("Leaving an invalid tree path untouched: {file_path:?}");
                        continue;
                    };
                    if full_path.exists() {
                        if is_resume
                            || restore::should_restore_file(repo, None, base_file_node, &file_path)
                                .await?
                        {
                            results.entries_to_restore.push(FileToRestore {
                                file_node: base_file_node.clone(),
                                path: full_path,
                            });
                        } else {
                            results.cannot_overwrite_entries.push(file_path);
                        }
                    }
                }
            }
            EMerkleTreeNode::Directory(dir_node) => {
                if shared_hashes.contains(&node.hash) {
                    continue;
                }
                let dir_path = path.join(dir_node.name());
                for vnode in &node.children {
                    if !shared_hashes.contains(&vnode.hash) {
                        for child in &vnode.children {
                            stack.push((dir_path.clone(), child));
                        }
                    }
                }
            }
            EMerkleTreeNode::Commit(_) => {
                let root_dir = repositories::tree::get_root_dir(node)?;
                stack.push((path, root_dir));
            }
            _ => {
                log::debug!("walk_base_dir unknown node type");
            }
        }
    }

    Ok(results)
}

/// Perform a merge between commits.
///
/// With `LocalCheckout::Present { .. }` (client-side), working-directory files
/// are checked, restored/removed, and HEAD is advanced.
///
/// With `LocalCheckout::Absent` (server-side), no working-directory or HEAD
/// operations are performed. For three-way merges the server-safe
/// `server_three_way_merge` path is used instead.
async fn merge_commits(
    repo: &LocalRepository,
    merge_commits: &MergeCommits,
    checkout: LocalCheckout,
) -> Result<Option<Commit>, OxenError> {
    // User output
    println!(
        "Merge commits {} -> {}",
        merge_commits.base.id, merge_commits.merge.id
    );

    log::debug!(
        "FOUND MERGE COMMITS:\nLCA: {} -> {}\nBASE: {} -> {}\nMerge: {} -> {}",
        merge_commits.lca.as_ref().map_or("None", |c| c.id.as_str()),
        merge_commits
            .lca
            .as_ref()
            .map_or("None", |c| c.message.as_str()),
        merge_commits.base.id,
        merge_commits.base.message,
        merge_commits.merge.id,
        merge_commits.merge.message,
    );

    // Inspect the resume marker. A prior merge of this same target was interrupted, so this one
    // resumes it, and one of a different target makes this merge abort. The marker is written just
    // before the working tree changes (fast_forward_merge / apply_to_working_tree), so a merge that
    // errors out cleanly on the conflict check never leaves a stale marker behind.
    let checkout = if checkout.writes_to_disk() {
        // The next commit finishes the merge recorded here, so another one can't start before it
        if has_merge_head(repo) {
            return Err(OxenError::MergeNotConcluded);
        }
        match merge_marker::read(repo).await? {
            Some(existing) if existing != merge_commits.merge.id => {
                return Err(OxenError::MergeInProgressMismatch {
                    expected: existing,
                    found: merge_commits.merge.id.clone(),
                });
            }
            Some(_) => {
                log::info!(
                    "Resuming interrupted merge for target commit {}",
                    merge_commits.merge.id
                );
                LocalCheckout::Present { is_resume: true }
            }
            None => LocalCheckout::Present { is_resume: false },
        }
    } else {
        LocalCheckout::Absent
    };

    // Check which type of merge we need to do.
    // "Already up to date" must be checked before the fast-forward case: when base == merge both
    // predicates are true, and we want the no-op outcome (return base unchanged) rather than
    // calling `fast_forward_merge`, which would return Ok(None).
    if merge_commits.is_already_up_to_date() {
        // Clear any stale marker for this target left by a prior interrupted attempt at the same
        // merge: the mismatch check above already rejected markers naming a different target, so
        // anything still on disk here is for the very merge we're now declaring done.
        if checkout.writes_to_disk() {
            merge_marker::clear(repo).await?;
        }
        // Merge branch is an ancestor of base (or equal tips) — `git merge`'s "Already up to
        // date" outcome. No merge commit, working tree and HEAD unchanged.
        println!("Already up to date.");
        Ok(Some(merge_commits.base.clone()))
    } else if merge_commits.is_fast_forward_merge() {
        let commit =
            fast_forward_merge(repo, &merge_commits.base, &merge_commits.merge, checkout).await?;
        Ok(commit)
    } else {
        log::debug!(
            "Three way merge! {} -> {}",
            merge_commits.base.id,
            merge_commits.merge.id
        );

        if !checkout.writes_to_disk() {
            // Server-safe: use the server three-way merge path which operates
            // only on tree data and never touches the working directory. Attribute the merge
            // commit to the author of the incoming commit.
            let author = User {
                name: merge_commits.merge.author.clone(),
                email: merge_commits.merge.email.clone(),
            };
            return server_three_way_merge(repo, merge_commits, &author)
                .await
                .map(Some);
        }

        let analysis = Arc::new(find_merge_conflicts(repo, merge_commits)?);
        log::debug!("Got {} conflicts", analysis.conflicts.len());

        let maybe_commit = if analysis.conflicts.is_empty() {
            // Read before the working tree changes, so a missing user config stops the merge first
            let author = UserConfig::get()?.to_user();
            apply_to_working_tree(repo, merge_commits, &analysis, checkout.is_resume()).await?;

            let repo = repo.clone();
            let merge_commits = merge_commits.clone();
            let commit = tasks::spawn_blocking(move || {
                let commit = create_merge_commit(&repo, &merge_commits, &analysis, &author)?;
                with_ref_manager(&repo, |manager| manager.set_head_commit_id(&commit.id))?;
                Ok::<_, OxenError>(commit)
            })
            .await??;
            println!("🐂 commit {commit}");
            Some(commit)
        } else {
            apply_to_working_tree(repo, merge_commits, &analysis, checkout.is_resume()).await?;
            println!(
                r"
Found {} conflicts, please resolve them before merging.

  oxen checkout --theirs path/to/file_1.txt
  oxen checkout --ours path/to/file_2.txt
  oxen add path/to/file_1.txt path/to/file_2.txt
  oxen commit -m 'Merge conflict resolution'

",
                analysis.conflicts.len()
            );

            let repo = repo.clone();
            let merge_commits = merge_commits.clone();
            tasks::spawn_blocking(move || {
                stage_entries(&repo, &analysis)?;
                node_merge_conflict_writer::write_conflicts_to_db(
                    &repo,
                    &merge_commits.merge,
                    &merge_commits.base,
                    &analysis.conflicts,
                )
            })
            .await??;
            None
        };

        // HEAD has moved, or the conflicts are recorded, so the merge no longer needs resuming
        merge_marker::clear(repo).await?;
        Ok(maybe_commit)
    }
}

/// Create the merge commit that applies what the merge branch changed to base's tree.
/// Its parents are base, then the merge branch's commit. The caller advances the appropriate ref.
fn create_merge_commit(
    repo: &LocalRepository,
    merge_commits: &MergeCommits,
    analysis: &MergeConflictAnalysis,
    author: &User,
) -> Result<Commit, OxenError> {
    if analysis.entries.is_empty() {
        // The merge branch contributes no new content on top of base — its changes are already
        // present in base via a separate path (e.g. base squash-replayed the merge branch). Build
        // an empty merge commit (two parents, base's tree) so the merge is preserved in commit
        // history. Mirrors `git merge`'s behavior on a 3-way merge with no content delta.
        log::info!(
            "merge {} contributes no new content to base {}; creating empty merge commit",
            merge_commits.merge.id,
            merge_commits.base.id,
        );
        return create_empty_merge_commit(repo, merge_commits, author);
    }

    // Build dir_entries HashMap (parent dir -> staged nodes) for the commit writer
    let mut dir_entries: HashMap<PathBuf, Vec<StagedMerkleTreeNode>> = HashMap::new();
    for entry in &analysis.entries {
        let parent = entry.path.parent().unwrap_or(Path::new("")).to_path_buf();
        dir_entries
            .entry(parent)
            .or_default()
            .push(entry.to_staged_node());
    }

    let new_commit = NewCommitBody {
        message: merge_commits.commit_message(),
        author: author.name.clone(),
        email: author.email.clone(),
    };

    commit_writer::commit_dir_entries_with_parents(
        repo,
        &merge_commits.base,
        &merge_commits.merge,
        dir_entries,
        &new_commit,
    )
}

/// Create an empty merge commit: a commit with two parents whose tree is identical to base's
/// tree. Used when a 3-way merge analysis produces no entries (the merge branch contributes no
/// new content on top of base) but the merge isn't a fast-forward / "already up to date" case
/// either. Mirrors `git merge`'s empty-merge-commit behavior on a 3-way merge with no content
/// delta.
///
/// This aliases base's existing root DirNode by hash — Merkle storage is content-addressed, so
/// the new commit and base share the underlying tree storage. Only a new CommitNode and a copy
/// of base's `dir_hash_db` are written. The caller is responsible for advancing the appropriate
/// ref (server-side: the base branch ref via `merge_into_base`; client-side: HEAD via the
/// `with_ref_manager` helper).
fn create_empty_merge_commit(
    repo: &LocalRepository,
    merge_commits: &MergeCommits,
    author: &User,
) -> Result<Commit, OxenError> {
    let new_commit = NewCommit {
        parent_ids: vec![
            merge_commits.base.id.clone(),
            merge_commits.merge.id.clone(),
        ],
        message: merge_commits.commit_message(),
        author: author.name.clone(),
        email: author.email.clone(),
        timestamp: time::OffsetDateTime::now_utc(),
    };
    commit_writer::write_commit_with_tree_of(repo, new_commit, merge_commits.base.id.parse()?)
}

/// The common ancestor of `base_commit` and `merge_commit` that is nearest to `base_commit`, or
/// `None` when the two share no history.
///
/// A criss-cross history (each branch merged the other before either was pushed) leaves several
/// common ancestors tied at that distance, all of them merge bases. The most recent one wins, as
/// it does in git, and an equal timestamp falls back to the lowest commit id so the same pair of
/// commits always resolves to the same base.
pub fn lowest_common_ancestor_from_commits(
    repo: &LocalRepository,
    base_commit: &Commit,
    merge_commit: &Commit,
) -> Result<Option<Commit>, OxenError> {
    log::debug!(
        "lowest_common_ancestor_from_commits: base: {} merge: {}",
        base_commit.id,
        merge_commit.id
    );
    // Traverse the base commit back to start, keeping map of Commit -> Depth(int)
    let commit_depths_from_head = list_from_with_depth(repo, base_commit)?;

    // Traverse the merge commit back
    //   check at each step if ID is in the HEAD commit history
    //   The lowest Depth Commit in HEAD should be the LCA
    let commit_depths_from_merge = list_from_with_depth(repo, merge_commit)?;

    let common: Vec<(usize, &Commit)> = commit_depths_from_merge
        .keys()
        .filter_map(|commit| {
            commit_depths_from_head
                .get(commit)
                .map(|depth| (*depth, commit))
        })
        .collect();

    // No shared history (e.g. unrelated repositories)
    let Some(&(min_depth, _)) = common.iter().min_by_key(|(depth, _)| *depth) else {
        return Ok(None);
    };

    let mut merge_bases: Vec<&Commit> = common
        .iter()
        .filter(|(depth, _)| *depth == min_depth)
        .map(|(_, commit)| *commit)
        .collect();
    merge_bases.sort_by(|a, b| b.timestamp.cmp(&a.timestamp).then_with(|| a.id.cmp(&b.id)));

    let Some(lca) = merge_bases.first() else {
        return Ok(None);
    };
    if merge_bases.len() > 1 {
        log::warn!(
            "multiple merge bases between {} and {}, using {}",
            base_commit.id,
            merge_commit.id,
            lca.id
        );
    }
    Ok(Some((*lca).clone()))
}

/// Analyze a three-way merge between commits, returning its conflicts and what the merge branch
/// changed. Reads only the commits' trees.
fn find_merge_conflicts(
    repo: &LocalRepository,
    merge_commits: &MergeCommits,
) -> Result<MergeConflictAnalysis, OxenError> {
    log::debug!("finding merge conflicts");
    /*
    https://en.wikipedia.org/wiki/Merge_(version_control)#Three-way_merge

    C = LCA
    A = Base
    B = Merge
    D = Resulting merge commit

    C - A - D
      \   /
        B

    The three-way merge looks for sections which are the same in only two of the three files.
    In this case, there are two versions of the section,
        and the version which is in the common ancestor "C" is discarded,
        while the version that differs is preserved in the output.
    If "A" and "B" agree, that is what appears in the output.
    A section that is the same in "A" and "C" outputs the changed version in "B",
    and likewise a section that is the same in "B" and "C" outputs the version in "A".

    Sections that are different in all three files are marked as a conflict situation and left for the user to resolve.
    */

    use StagedEntryStatus::*;

    let mut conflicts: Vec<NodeMergeConflict> = vec![];
    let mut entries: Vec<MergeEntry> = vec![];

    // Read all the entries from each commit into sets we can compare to one another
    let mut lca_hashes = HashSet::new();
    let mut base_hashes = HashSet::new();
    let mut shared_hashes = HashSet::new();

    // Load in every node from the LCA tree (if there is one)
    let lca_commit_tree = if let Some(lca) = &merge_commits.lca {
        repositories::tree::get_root_with_children_and_node_hashes(
            repo,
            lca,
            None,
            Some(&mut lca_hashes),
            None,
        )?
    } else {
        None
    };

    // Then, load in only the nodes of the base commit tree that weren't in the LCA tree
    let base_commit_tree = repositories::tree::get_root_with_children_and_node_hashes(
        repo,
        &merge_commits.base,
        Some(&lca_hashes),
        Some(&mut base_hashes),
        Some(&mut shared_hashes),
    )?
    .unwrap();

    // Then, we load in only the nodes of the merge tree that weren't in the Base tree (or the LCA tree)
    // After this, 'shared hashes' will have all the dir/vnode hashes shared between all 3 trees
    // This lets us skip checking these nodes

    let merge_commit_tree = repositories::tree::get_root_with_children_and_node_hashes(
        repo,
        &merge_commits.merge,
        Some(&base_hashes),
        None,
        Some(&mut shared_hashes),
    )?
    .unwrap();

    // Note: Remove this unless debugging
    // log::debug!("lca_hashes: {lca_hashes:?}");
    //lca_commit_tree.print();
    // log::debug!("base_hashes: {base_hashes:?}");
    //base_commit_tree.print();
    // log::debug!("merge_hashes: {merge_hashes:?}");

    let starting_path = PathBuf::from("");

    // Walk the full LCA tree without the shared_hashes filter. The LCA tree is fully loaded
    // (no exclusions), and pruning it would hide files in directories shared between LCA and
    // base — causing missed deletions and incorrect "not in LCA" classifications.
    let no_filter = HashSet::new();
    let lca_entries = if let Some(lca_tree) = &lca_commit_tree {
        repositories::tree::unique_dir_entries(&starting_path, lca_tree, &no_filter)?
    } else {
        HashMap::new()
    };
    let base_entries =
        repositories::tree::unique_dir_entries(&starting_path, &base_commit_tree, &shared_hashes)?;
    let merge_tree_entries =
        repositories::tree::unique_dir_entries(&starting_path, &merge_commit_tree, &shared_hashes)?;

    log::debug!("lca_entries.len() {}", lca_entries.len());
    log::debug!("base_entries.len() {}", base_entries.len());
    log::debug!("merge_tree_entries.len() {}", merge_tree_entries.len());

    // Check all the entries in the candidate merge
    for (entry_path, merge_file_node) in &merge_tree_entries {
        // log::debug!("Considering entry {}", entry_path.to_string_lossy());
        // Check if the entry exists in all 3 commits
        if let Some(base_file_node) = base_entries.get(entry_path) {
            if let Some(lca_file_node) = lca_entries.get(entry_path) {
                // File exists in all three trees
                let base_eq_lca = base_file_node.combined_hash() == lca_file_node.combined_hash();
                let base_eq_merge =
                    base_file_node.combined_hash() == merge_file_node.combined_hash();

                if base_eq_lca && !base_eq_merge {
                    // Changed only on merge branch — include in merge result
                    entries.push(MergeEntry {
                        path: entry_path.clone(),
                        status: Modified,
                        file_node: merge_file_node.clone(),
                        base_file_node: Some(base_file_node.clone()),
                    });
                }

                // If all three are different, mark as conflict
                let lca_eq_merge = lca_file_node.combined_hash() == merge_file_node.combined_hash();
                if !base_eq_lca && !lca_eq_merge && !base_eq_merge {
                    conflicts.push(NodeMergeConflict {
                        lca_entry: (lca_file_node.to_owned(), entry_path.to_path_buf()),
                        base_entry: (base_file_node.to_owned(), entry_path.to_path_buf()),
                        merge_entry: (merge_file_node.to_owned(), entry_path.to_path_buf()),
                    });
                }
            } else {
                // File in base and merge but not LCA — conflict if different
                if base_file_node.combined_hash() != merge_file_node.combined_hash() {
                    conflicts.push(NodeMergeConflict {
                        lca_entry: (base_file_node.to_owned(), entry_path.to_path_buf()),
                        base_entry: (base_file_node.to_owned(), entry_path.to_path_buf()),
                        merge_entry: (merge_file_node.to_owned(), entry_path.to_path_buf()),
                    });
                }
            }
        } else {
            // File in merge_tree_entries but not in base_entries. This could mean:
            // (a) base actually deleted it, or
            // (b) the file's parent dir was shared between LCA and base, so
            //     unique_dir_entries skipped it — the file still exists in base.
            // Look up the file in the full base commit tree (not the optimized one which
            // skips shared directories).
            let base_file_node =
                repositories::tree::get_file_by_path(repo, &merge_commits.base, entry_path)?;

            if base_file_node.is_some() {
                // Case (b): file exists in base via a shared directory.
                // It's changed on merge but not on base — include merge version.
                entries.push(MergeEntry {
                    path: entry_path.clone(),
                    status: Modified,
                    file_node: merge_file_node.clone(),
                    base_file_node,
                });
            } else if let Some(lca_node) = lca_entries.get(entry_path) {
                // Case (a): file was in LCA, base deleted it.
                if lca_node.combined_hash() != merge_file_node.combined_hash() {
                    // Merge modified it and base deleted it — conflict
                    conflicts.push(NodeMergeConflict {
                        lca_entry: (lca_node.to_owned(), entry_path.to_path_buf()),
                        base_entry: (lca_node.to_owned(), entry_path.to_path_buf()),
                        merge_entry: (merge_file_node.to_owned(), entry_path.to_path_buf()),
                    });
                }
                // If merge didn't change it from LCA, base's deletion wins
            } else {
                // Truly new file on merge branch
                entries.push(MergeEntry {
                    path: entry_path.clone(),
                    status: Added,
                    file_node: merge_file_node.clone(),
                    base_file_node: None,
                });
            }
        }
    }

    // Detect deletions: files in the LCA that are absent from the merge tree. `base_entries` is
    // pruned (shared dirs skipped), so we use `get_file_by_path` for base lookups.
    for (entry_path, lca_file_node) in &lca_entries {
        if merge_tree_entries.contains_key(entry_path)
            || repositories::tree::get_file_by_path(repo, &merge_commits.merge, entry_path)?
                .is_some()
        {
            continue;
        }
        // File is in LCA but absent from merge — check base to decide delete vs conflict.
        let base_file_node =
            repositories::tree::get_file_by_path(repo, &merge_commits.base, entry_path)?;
        if let Some(base_file_node) = base_file_node {
            if base_file_node.combined_hash() == lca_file_node.combined_hash() {
                // Unchanged on base, deleted on merge — delete it
                entries.push(MergeEntry {
                    path: entry_path.clone(),
                    status: Removed,
                    file_node: lca_file_node.clone(),
                    base_file_node: Some(base_file_node),
                });
            } else {
                // Base modified it, merge deleted it — conflict
                conflicts.push(NodeMergeConflict {
                    lca_entry: (lca_file_node.to_owned(), entry_path.to_path_buf()),
                    base_entry: (base_file_node.to_owned(), entry_path.to_path_buf()),
                    merge_entry: (lca_file_node.to_owned(), entry_path.to_path_buf()),
                });
            }
        }
    }

    log::debug!("three_way_merge conflicts.len() {}", conflicts.len());

    Ok(MergeConflictAnalysis { conflicts, entries })
}

/// Restore the files the merge branch added or modified, and delete the ones it removed. Writes the
/// resume marker first and leaves it in place.
///
/// Fails without touching the working tree when an entry or a conflict has a local or staged
/// change, or when the merge would replace a file with a directory or a directory with a file.
async fn apply_to_working_tree(
    repo: &LocalRepository,
    merge_commits: &MergeCommits,
    analysis: &Arc<MergeConflictAnalysis>,
    is_resume: bool,
) -> Result<(), OxenError> {
    let mut cannot_overwrite_entries = {
        let repo = repo.clone();
        let analysis = analysis.clone();
        let base = merge_commits.base.clone();
        tasks::spawn_blocking(move || {
            // TODO: Merge these once the commit writer can replace a directory with a file
            let swaps = file_directory_swaps(&repo, &base, &analysis)?;
            if !swaps.is_empty() {
                return Err(OxenError::MergeSwapsFileAndDirectory(swaps));
            }
            let mut blocked = staged_among(&repo, &analysis, is_resume)?;
            blocked.extend(obstructions(&repo, &analysis.entries));
            Ok::<_, OxenError>(blocked)
        })
        .await??
    };
    for entry in &analysis.entries {
        // `obstructions` answers for a directory where a file goes, and a removal leaves one alone
        if !cannot_overwrite_entries.contains(&entry.path)
            && !repo.path.join(&entry.path).is_dir()
            && !restore::should_restore_file(
                repo,
                entry.base_file_node.clone(),
                &entry.file_node,
                &entry.path,
            )
            .await?
        {
            cannot_overwrite_entries.insert(entry.path.clone());
        }
    }
    // Resolving a conflict overwrites the file at its path
    for conflict in &analysis.conflicts {
        let (base_node, path) = &conflict.base_entry;
        if !repo.path.join(path).is_dir()
            && !restore::should_restore_file(
                repo,
                Some(base_node.clone()),
                &conflict.merge_entry.0,
                path,
            )
            .await?
        {
            cannot_overwrite_entries.insert(path.clone());
        }
    }
    if !cannot_overwrite_entries.is_empty() {
        let paths: Vec<PathBuf> = cannot_overwrite_entries.into_iter().collect();
        return Err(OxenError::cannot_overwrite_files(&paths));
    }

    let mut to_remove = vec![];
    let mut to_restore = vec![];
    for entry in &analysis.entries {
        let full_path = util::fs::working_tree_path(&repo.path, &entry.path);
        if entry.status != StagedEntryStatus::Removed {
            full_path?;
            to_restore.push(entry);
        } else if full_path.is_ok() {
            to_remove.push(entry.path.clone());
        } else {
            log::warn!("Leaving an invalid tree path untouched: {:?}", entry.path);
        }
    }

    // Working-tree mutation starts here, so from now on a merge that stops part way is resumed by
    // merging the same commit again, or abandoned by `oxen merge --abort`
    merge_marker::write(repo, &merge_commits.merge.id).await?;

    let repo_path = repo.path.clone();
    tasks::spawn_blocking(move || {
        for path in to_remove {
            remove_merged_file(&repo_path, &path)?;
        }
        Ok::<_, OxenError>(())
    })
    .await??;

    let version_store = repo.version_store();
    for entry in to_restore {
        restore::restore_file(repo, &entry.file_node, &entry.path, &version_store).await?;
    }
    Ok(())
}

/// Delete the working tree's file at `path`, if there is one. A directory or a symlink there is
/// left alone, and so is a file reached through a symlinked directory, since Oxen does not track
/// symlinks or what is behind them.
fn remove_merged_file(repo_path: &Path, path: &Path) -> Result<(), OxenError> {
    let behind_symlink = path
        .ancestors()
        .skip(1)
        .any(|dir| dir != Path::new("") && repo_path.join(dir).is_symlink());
    let full_path = repo_path.join(path);
    if behind_symlink {
        return Ok(());
    }
    match full_path.symlink_metadata() {
        Ok(metadata) if metadata.is_file() => util::fs::remove_file(&full_path),
        Ok(_) => Ok(()),
        Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => Ok(()),
        Err(err) => Err(OxenError::file_error(&full_path, err)),
    }
}

/// The paths of the merge's additions and conflicts where `base` has a file and the merge branch a
/// directory, or the other way around.
fn file_directory_swaps(
    repo: &LocalRepository,
    base: &Commit,
    analysis: &MergeConflictAnalysis,
) -> Result<Vec<PathBuf>, OxenError> {
    let added = analysis
        .entries
        .iter()
        .filter(|entry| entry.status == StagedEntryStatus::Added)
        .map(|entry| entry.path.as_path());
    let conflicts = analysis
        .conflicts
        .iter()
        .map(|conflict| conflict.base_entry.1.as_path());

    // Each path with whether the merge has a directory there, by the path's parent, so each of
    // base's directories is loaded once. A path is here both ways when one branch edited a file
    // that the other replaced.
    let mut by_parent: HashMap<&Path, HashSet<(&Path, bool)>> = HashMap::new();
    for file in added.chain(conflicts) {
        for (depth, path) in file.ancestors().enumerate() {
            if let Some(parent) = path.parent() {
                by_parent
                    .entry(parent)
                    .or_default()
                    .insert((path, depth > 0));
            }
        }
    }

    // The tree says what base has at a path. Its directory hashes alone do not, since a commit that
    // replaced a directory with a file can still list the directory.
    let base_dirs = CommitMerkleTree::dir_hashes(repo, base)?;
    let mut swaps = BTreeSet::new();
    for (parent, paths) in by_parent {
        let Some(parent_node) =
            CommitMerkleTree::dir_with_children(repo, base, parent, Some(&base_dirs))?
        else {
            continue;
        };
        for (path, is_dir) in paths {
            let name = util::fs::path_relative_to_dir(path, parent)?;
            if let Some(node) = parent_node.get_by_path(name)?
                && node.is_dir() != is_dir
            {
                swaps.insert(path.to_path_buf());
            }
        }
    }
    Ok(swaps.into_iter().collect())
}

/// The untracked files and directories in the working tree that stop `entries` from being restored:
/// a directory where a file goes, or anything else where a directory goes.
fn obstructions(repo: &LocalRepository, entries: &[MergeEntry]) -> BTreeSet<PathBuf> {
    let mut dirs: HashSet<&Path> = HashSet::new();
    let mut blocked = BTreeSet::new();
    for entry in entries {
        if entry.status == StagedEntryStatus::Removed {
            continue;
        }
        if repo.path.join(&entry.path).is_dir() {
            blocked.insert(entry.path.clone());
        }
        dirs.extend(entry.path.ancestors().skip(1));
    }
    for dir in dirs {
        let full_path = repo.path.join(dir);
        if full_path.symlink_metadata().is_ok() && !full_path.is_dir() {
            blocked.insert(dir.to_path_buf());
        }
    }
    blocked
}

/// The paths of the merge's entries and conflicts that have a change staged at or under them, or
/// are under a directory staged for removal or a staged file. A commit after the merge would take
/// that change over the merge's.
/// With `is_resume`, an entry staged as [`stage_entries`] stages it is not one of them.
fn staged_among(
    repo: &LocalRepository,
    analysis: &MergeConflictAnalysis,
    is_resume: bool,
) -> Result<BTreeSet<PathBuf>, OxenError> {
    let mut blocked = BTreeSet::new();
    let Some(staged_db) = existing_staged_db_manager(repo)? else {
        return Ok(blocked);
    };

    let entries = analysis
        .entries
        .iter()
        .map(|entry| (&entry.path, Some(entry)));
    let conflicts = analysis
        .conflicts
        .iter()
        .map(|conflict| (&conflict.base_entry.1, None));
    let mut dirs: HashSet<&Path> = HashSet::new();
    for (path, entry) in entries.clone().chain(conflicts.clone()) {
        dirs.extend(path.ancestors().skip(1));
        let is_change = match staged_db.read_staged_entry(path)? {
            None => false,
            Some(staged) => !entry.is_some_and(|entry| {
                is_resume
                    && staged.status == entry.status
                    && matches!(&staged.node.node, EMerkleTreeNode::File(file)
                        if file.combined_hash() == entry.file_node.combined_hash())
            }),
        };
        if is_change {
            blocked.insert(path.clone());
        }
    }

    let mut replaced_dirs: HashSet<&Path> = HashSet::new();
    for dir in dirs {
        // Any other staged directory is only there for what is staged in it
        if let Some(staged) = staged_db.read_staged_entry(dir)?
            && staged.node.is_dir() == (staged.status == StagedEntryStatus::Removed)
        {
            replaced_dirs.insert(dir);
        }
    }
    for (path, _) in entries.chain(conflicts) {
        if path
            .ancestors()
            .skip(1)
            .any(|dir| replaced_dirs.contains(dir))
        {
            blocked.insert(path.clone());
        }
    }
    Ok(blocked)
}

/// Stage what the merge branch changed, so the commit that finishes a conflicted merge has it. The
/// staged entries are synced when this returns, so record the merge as stopped only after it.
fn stage_entries(
    repo: &LocalRepository,
    analysis: &MergeConflictAnalysis,
) -> Result<(), OxenError> {
    // Each key is the platform's path string, as `oxen add`, `oxen rm`, and `oxen restore` have it,
    // so that on Windows they replace and remove these entries rather than leave a second one
    let mut batch = WriteBatch::default();
    let mut dirs: HashSet<&Path> = HashSet::new();
    for entry in &analysis.entries {
        dirs.extend(entry.path.ancestors().skip(1));
        let key = entry.path.to_string_lossy();
        batch.put(key.as_bytes(), rmp_serde::to_vec(&entry.to_staged_node())?);
    }
    for dir in dirs {
        let node = StagedMerkleTreeNode {
            status: StagedEntryStatus::Added,
            node: MerkleTreeNode::default_dir_from_path(dir),
        };
        let key = dir.to_string_lossy();
        batch.put(key.as_bytes(), rmp_serde::to_vec(&node)?);
    }
    let staged_db = get_staged_db_manager(repo)?;
    write_synced(&staged_db.lock_for_write(), batch)
}
