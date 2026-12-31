use crate::core::v_latest::index::CommitMerkleTree;
use crate::error::OxenError;
use crate::model::diff::AddRemoveModifyCounts;
use crate::model::diff::diff_entries_counts::DiffEntriesCounts;
use crate::model::diff::diff_entry_status::DiffEntryStatus;
use crate::model::diff::diff_file_node::DiffFileNode;
use crate::model::diff::generic_diff_summary::GenericDiffSummary;
use crate::model::merkle_tree::node::{DirNodeWithPath, EMerkleTreeNode, FileNode, MerkleTreeNode};
use crate::model::{Commit, DiffEntry, LocalRepository, MerkleHash};
use crate::opts::DFOpts;
use crate::repositories;
use crate::tasks;
use crate::util;
use futures::{StreamExt, TryStreamExt, stream};

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

pub async fn list_diff_entries(
    repo: &LocalRepository,
    base_commit: &Commit,
    head_commit: &Commit,
    base_path: PathBuf,
    head_path: PathBuf,
    page: usize,
    page_size: usize,
) -> Result<DiffEntriesCounts, OxenError> {
    // Tree reads, directory/entry collection, and the first pagination are sync; run them off the
    // worker in one blocking unit, then keep the file-entry fan-out on the async side below.
    let base_path_for_fanout = base_path.clone();
    let (files, pagination, dir_entries, counts, combined_len) = {
        let repo = repo.clone();
        let base_commit = base_commit.clone();
        let head_commit = head_commit.clone();
        tasks::spawn_blocking(move || -> Result<_, OxenError> {
            let repo = &repo;
            let base_commit = &base_commit;
            let head_commit = &head_commit;

            let base_tree = read_tree(
                repo,
                base_commit,
                &dir_hashes(repo, base_commit)?,
                &base_path,
            )?;
            let head_tree = read_tree(
                repo,
                head_commit,
                &dir_hashes(repo, head_commit)?,
                &head_path,
            )?;
            let (base_files, base_dirs) = files_and_dirs(base_tree.as_ref())?;
            let (head_files, head_dirs) = files_and_dirs(head_tree.as_ref())?;
            let mut changed_files = pair_changed_files(base_files, head_files);

            let mut dir_entries: Vec<DiffEntry> = vec![];
            collect_added_directories(
                repo,
                &base_dirs,
                base_commit,
                &head_dirs,
                head_commit,
                &mut dir_entries,
                &base_path,
            )?;
            log::debug!(
                "list_diff_entries dir: '{:?}' collected {} added_dirs dir_entries",
                base_path,
                dir_entries.len()
            );
            collect_removed_directories(
                repo,
                &base_dirs,
                base_commit,
                &head_dirs,
                head_commit,
                &mut dir_entries,
                &base_path,
            )?;
            log::debug!(
                "list_diff_entries dir: '{:?}' collected {} removed_dirs dir_entries",
                base_path,
                dir_entries.len()
            );
            collect_modified_directories(
                repo,
                &base_dirs,
                base_commit,
                &head_dirs,
                head_commit,
                &mut dir_entries,
                &base_path,
                &changed_files,
            )?;
            dir_entries.sort_by(|a, b| a.filename.cmp(&b.filename));
            log::debug!(
                "list_diff_entries dir: '{:?}' collected {} modified_dirs dir_entries",
                base_path,
                dir_entries.len()
            );

            let counts = count_changes(&changed_files);
            for file in &mut changed_files {
                file.path = path_under(&base_path, &file.path);
            }

            // A DiffEntry takes a little time to compute, so pick the page's files first
            let (files, pagination) = util::paginate::paginate_files_assuming_dirs(
                &changed_files,
                dir_entries.len(),
                page,
                page_size,
            );
            log::debug!(
                "list_diff_entries dir: '{:?}' got {} initial dirs",
                base_path,
                dir_entries.len()
            );
            log::debug!(
                "list_diff_entries dir: '{:?}' got {} files",
                base_path,
                files.len()
            );
            Ok((files, pagination, dir_entries, counts, changed_files.len()))
        })
        .await??
    };

    let file_entries: Vec<DiffEntry> = stream::iter(files)
        .map(|entry| async move {
            DiffEntry::from_file_nodes(
                repo,
                entry.path,
                entry.base_entry,
                base_commit,
                entry.head_entry,
                head_commit,
                entry.status,
                false,
                None,
            )
            .await
        })
        .buffer_unordered(10) // TODO: make this configurable?
        .try_collect::<Vec<DiffEntry>>()
        .await?;

    let (dirs, _) =
        util::paginate::paginate_dirs_assuming_files(&dir_entries, combined_len, page, page_size);
    log::debug!(
        "list_diff_entries dir: '{:?}' got {} filtered dirs",
        base_path_for_fanout,
        dirs.len()
    );
    log::debug!(
        "list_diff_entries dir: '{base_path_for_fanout:?}' Page num {page} Page size {page_size}"
    );
    let all = dirs.into_iter().chain(file_entries).collect();

    Ok(DiffEntriesCounts {
        entries: all,
        counts,
        pagination,
    })
}

/// The files at and under `path` in `commit`, keyed by their paths from `path`, which is empty for
/// a file at `path` itself. In a clone of some subtrees, a directory above one of them holds only
/// what was cloned.
pub(crate) fn files_at(
    repo: &LocalRepository,
    commit: &Commit,
    path: &Path,
) -> Result<HashMap<PathBuf, FileNode>, OxenError> {
    let dir_hashes = dir_hashes(repo, commit)?;
    // Such a clone can lack the directories between the root and a subtree, which cuts the subtree
    // off from the root, so each one is read from its own path
    let subtrees = repo.subtree_paths().unwrap_or_default();
    let subtrees: Vec<_> = subtrees
        .iter()
        .filter_map(|subtree| subtree.strip_prefix(path).ok())
        .filter(|subtree| !subtree.as_os_str().is_empty())
        .collect();
    let is_missing = match dir_hashes.get(path) {
        Some(hash) => !repo.merkle_node_store().exists(hash)?,
        None => false,
    };
    let mut files = if is_missing && !subtrees.is_empty() {
        HashMap::new()
    } else {
        files_and_dirs(read_tree(repo, commit, &dir_hashes, path)?.as_ref())?.0
    };
    for subtree in subtrees {
        let tree = read_tree(repo, commit, &dir_hashes, &path.join(subtree))?;
        let (subtree_files, _) = files_and_dirs(tree.as_ref())?;
        files.extend(
            subtree_files
                .into_iter()
                .map(|(file, node)| (path_under(subtree, &file), node)),
        );
    }
    Ok(files)
}

/// The path of the file that [`files_at`] keys by `file` when it lists `path`.
pub(crate) fn path_under(path: &Path, file: &Path) -> PathBuf {
    // Joining an empty path would add a trailing separator
    if file.as_os_str().is_empty() {
        path.to_path_buf()
    } else {
        path.join(file)
    }
}

/// The files that only one of `base` and `head` has, or whose contents differ between them, in
/// order of their paths. Both are keyed as [`files_at`] keys them, and so are the paths returned.
pub(crate) fn pair_changed_files(
    base: HashMap<PathBuf, FileNode>,
    mut head: HashMap<PathBuf, FileNode>,
) -> Vec<DiffFileNode> {
    let mut changed = Vec::new();
    for (path, base_entry) in base {
        let head_entry = head.remove(&path);
        let status = match &head_entry {
            Some(head_entry) if head_entry.hash() == base_entry.hash() => continue,
            Some(_) => DiffEntryStatus::Modified,
            None => DiffEntryStatus::Removed,
        };
        changed.push(DiffFileNode {
            status,
            path,
            head_entry,
            base_entry: Some(base_entry),
        });
    }
    changed.extend(head.into_iter().map(|(path, head_entry)| DiffFileNode {
        status: DiffEntryStatus::Added,
        path,
        head_entry: Some(head_entry),
        base_entry: None,
    }));
    changed.sort_by(|a, b| a.path.cmp(&b.path));
    changed
}

fn count_changes<'a>(files: impl IntoIterator<Item = &'a DiffFileNode>) -> AddRemoveModifyCounts {
    let mut counts = AddRemoveModifyCounts::default();
    for file in files {
        match file.status {
            DiffEntryStatus::Added => counts.added += 1,
            DiffEntryStatus::Removed => counts.removed += 1,
            DiffEntryStatus::Modified => counts.modified += 1,
        }
    }
    counts
}

/// The hash of each directory in `commit`.
fn dir_hashes(
    repo: &LocalRepository,
    commit: &Commit,
) -> Result<HashMap<PathBuf, MerkleHash>, OxenError> {
    CommitMerkleTree::dir_hashes(repo, commit).map_err(|err| match err {
        // Raised with the path of the index in `.oxen`, which is not a path the caller asked for
        OxenError::PathDoesNotExist(_) => OxenError::internal_error(format!(
            "The directory index of commit {} is missing from this repository",
            commit.id
        )),
        err => err,
    })
}

/// The file or directory at `path` in `commit`, whose directories are `dir_hashes`, with everything
/// under it, or `None` when the commit has nothing there. It is an error when this repository lacks
/// the directory at `path`, or the one that would hold a file there. One further down that it lacks
/// is left empty.
fn read_tree(
    repo: &LocalRepository,
    commit: &Commit,
    dir_hashes: &HashMap<PathBuf, MerkleHash>,
    path: &Path,
) -> Result<Option<MerkleTreeNode>, OxenError> {
    let path = if path == Path::new(".") {
        Path::new("")
    } else {
        path
    };
    let missing = |dir: &Path| {
        OxenError::internal_error(format!(
            "The tree of {dir:?} in commit {} is missing from this repository",
            commit.id
        ))
    };
    if let Some(hash) = dir_hashes.get(path) {
        let tree = CommitMerkleTree::read_depth(repo, hash, -1)?;
        return Ok(Some(tree.ok_or_else(|| missing(path))?));
    }
    if let Some(parent) = path.parent()
        && let Some(hash) = dir_hashes.get(parent)
        && !repo.merkle_node_store().exists(hash)?
    {
        return Err(missing(parent));
    }
    CommitMerkleTree::read_file(repo, dir_hashes, path)
}

/// The files of `tree`, keyed as [`files_at`] keys them, and the directories under it.
fn files_and_dirs(
    tree: Option<&MerkleTreeNode>,
) -> Result<(HashMap<PathBuf, FileNode>, HashSet<DirNodeWithPath>), OxenError> {
    let Some(tree) = tree else {
        return Ok(Default::default());
    };
    if let EMerkleTreeNode::File(file) = &tree.node {
        return Ok((
            HashMap::from([(PathBuf::new(), file.clone())]),
            HashSet::new(),
        ));
    }
    let (files, dirs) = repositories::tree::list_files_and_dirs(tree)?;
    let files = files
        .into_iter()
        .map(|file| (file.dir.join(file.file_node.name()), file.file_node))
        .collect();
    Ok((files, dirs))
}

pub async fn list_changed_dirs(
    repo: &LocalRepository,
    base_commit: &Commit,
    head_commit: &Commit,
) -> Result<Vec<(PathBuf, DiffEntryStatus)>, OxenError> {
    let repo = repo.clone();
    let base_commit = base_commit.clone();
    let head_commit = head_commit.clone();
    tasks::spawn_blocking(move || list_changed_dirs_sync(&repo, &base_commit, &head_commit)).await?
}

fn list_changed_dirs_sync(
    repo: &LocalRepository,
    base_commit: &Commit,
    head_commit: &Commit,
) -> Result<Vec<(PathBuf, DiffEntryStatus)>, OxenError> {
    let base_dirs = CommitMerkleTree::dir_hashes(repo, base_commit)?;
    let head_dirs = CommitMerkleTree::dir_hashes(repo, head_commit)?;

    let mut changed_dirs: Vec<_> = head_dirs
        .iter()
        .filter_map(|(path, head_hash)| match base_dirs.get(path) {
            None => Some((path.clone(), DiffEntryStatus::Added)),
            Some(base_hash) if base_hash != head_hash => {
                Some((path.clone(), DiffEntryStatus::Modified))
            }
            Some(_) => None,
        })
        .chain(
            base_dirs
                .keys()
                .filter(|path| !head_dirs.contains_key(*path))
                .map(|path| (path.clone(), DiffEntryStatus::Removed)),
        )
        .collect();

    // Sort by path for consistency
    changed_dirs.sort_by(|a, b| a.0.cmp(&b.0));

    Ok(changed_dirs)
}

/// The paths of the files that differ between `base_commit` and `head_commit`: added, removed, or
/// changed. Reads only the directories whose hashes differ.
pub(crate) fn list_changed_files(
    repo: &LocalRepository,
    base_commit: &Commit,
    head_commit: &Commit,
) -> Result<HashSet<PathBuf>, OxenError> {
    let base_dirs = CommitMerkleTree::dir_hashes(repo, base_commit)?;
    let head_dirs = CommitMerkleTree::dir_hashes(repo, head_commit)?;
    let files_in = |commit: &Commit, dirs: &HashMap<PathBuf, MerkleHash>, dir: &Path| {
        let Some(node) = repositories::tree::get_dir_with_children(repo, commit, dir, Some(dirs))?
        else {
            return Ok(HashMap::new());
        };
        Ok::<_, OxenError>(
            CommitMerkleTree::dir_entries(&node)?
                .into_iter()
                .map(|file| (dir.join(file.name()), *file.hash()))
                .collect(),
        )
    };
    let mut changed = HashSet::new();
    for dir in differing_keys(&base_dirs, &head_dirs) {
        let before = files_in(base_commit, &base_dirs, dir)?;
        let after = files_in(head_commit, &head_dirs, dir)?;
        changed.extend(differing_keys(&before, &after).into_iter().cloned());
    }
    Ok(changed)
}

/// The keys whose values differ between `a` and `b`, counting a key only one of them has.
fn differing_keys<'a>(
    a: &'a HashMap<PathBuf, MerkleHash>,
    b: &'a HashMap<PathBuf, MerkleHash>,
) -> HashSet<&'a PathBuf> {
    a.keys()
        .chain(b.keys())
        .filter(|key| a.get(*key) != b.get(*key))
        .collect()
}

pub async fn get_dir_diff_entry_with_summary(
    repo: &LocalRepository,
    dir: PathBuf,
    base_commit: &Commit,
    head_commit: &Commit,
    summary: GenericDiffSummary,
) -> Result<Option<DiffEntry>, OxenError> {
    let repo = repo.clone();
    let base_commit = base_commit.clone();
    let head_commit = head_commit.clone();
    tasks::spawn_blocking(move || {
        get_dir_diff_entry_with_summary_sync(&repo, dir, &base_commit, &head_commit, summary)
    })
    .await?
}

fn get_dir_diff_entry_with_summary_sync(
    repo: &LocalRepository,
    dir: PathBuf,
    base_commit: &Commit,
    head_commit: &Commit,
    summary: GenericDiffSummary,
) -> Result<Option<DiffEntry>, OxenError> {
    let Some(base_tree) = repositories::tree::get_root_with_children(repo, base_commit)? else {
        return Err(OxenError::basic_str(format!(
            "Failed to get base tree for commit: {base_commit}"
        )));
    };
    let Some(head_tree) = repositories::tree::get_root_with_children(repo, head_commit)? else {
        return Err(OxenError::basic_str(format!(
            "Failed to get head tree for commit: {head_commit}"
        )));
    };

    let maybe_base_dir = base_tree.get_by_path(&dir)?;
    let maybe_head_dir = head_tree.get_by_path(&dir)?;

    match (maybe_base_dir, maybe_head_dir) {
        (Some(base_dir), Some(head_dir)) => {
            let base_dir_hash = base_dir.hash;
            let head_dir_hash = head_dir.hash;

            if base_dir_hash == head_dir_hash {
                Ok(None)
            } else {
                Ok(Some(DiffEntry::from_dir_with_summary(
                    repo,
                    Some(&dir),
                    base_commit,
                    Some(&dir),
                    head_commit,
                    summary,
                    DiffEntryStatus::Modified,
                )?))
            }
        }
        (None, Some(_)) => Ok(Some(DiffEntry::from_dir_with_summary(
            repo,
            None,
            base_commit,
            Some(&dir),
            head_commit,
            summary,
            DiffEntryStatus::Added,
        )?)),
        (Some(_), None) => Ok(Some(DiffEntry::from_dir_with_summary(
            repo,
            Some(&dir),
            base_commit,
            None,
            head_commit,
            summary,
            DiffEntryStatus::Removed,
        )?)),
        (None, None) => Err(OxenError::basic_str(
            "Could not calculate dir diff tree: dir does not exist in either commit.",
        )),
    }
}

pub async fn diff_entries(
    repo: &LocalRepository,
    file_path: impl AsRef<Path>,
    base_entry: Option<FileNode>,
    base_commit: &Commit,
    head_entry: Option<FileNode>,
    head_commit: &Commit,
    df_opts: DFOpts,
) -> Result<DiffEntry, OxenError> {
    if base_entry.is_none() && head_entry.is_none() {
        return Err(OxenError::DiffPathInNeitherRevision {
            path: file_path.as_ref().to_path_buf().into(),
            base: base_commit.id.clone(),
            head: head_commit.id.clone(),
        });
    }

    // Assume both entries exist
    let mut status = DiffEntryStatus::Modified;

    // If base entry is none, then it was added
    if base_entry.is_none() && head_entry.is_some() {
        status = DiffEntryStatus::Added;
    }

    // If head entry is none, then it was removed
    if head_entry.is_none() && base_entry.is_some() {
        status = DiffEntryStatus::Removed;
    }

    let should_do_full_diff = true;

    let entry = DiffEntry::from_file_nodes(
        repo,
        file_path,
        base_entry,
        base_commit,
        head_entry,
        head_commit,
        status,
        should_do_full_diff,
        Some(df_opts),
    )
    .await?;

    Ok(entry)
}

// Find the directories that are in HEAD but not in BASE
fn collect_added_directories(
    repo: &LocalRepository,
    base_dirs: &HashSet<DirNodeWithPath>,
    base_commit: &Commit,
    head_dirs: &HashSet<DirNodeWithPath>,
    head_commit: &Commit,
    diff_entries: &mut Vec<DiffEntry>,
    base_path: impl AsRef<Path>,
) -> Result<(), OxenError> {
    // DEBUG
    // for base_dir in base_dirs.iter() {
    //     log::debug!("collect_added_directories BASE dir {:?}", base_dir);
    // }

    // for head_dir in head_dirs.iter() {
    //     log::debug!("collect_added_directories HEAD dir {:?}", head_dir);
    // }
    let base_path = base_path.as_ref();
    for head_dir in head_dirs {
        // HEAD entry is *not* in BASE
        if !base_dirs.contains(head_dir) {
            log::debug!("collect_added_directories adding dir {head_dir:?}");
            diff_entries.push(DiffEntry::from_dir_nodes(
                repo,
                base_path.join(&head_dir.path),
                None,
                base_commit,
                Some(head_dir.dir_node.clone()),
                head_commit,
                DiffEntryStatus::Added,
            )?);
        }
    }
    Ok(())
}

// Find the directories that are in BASE but not in HEAD
fn collect_removed_directories(
    repo: &LocalRepository,
    base_dirs: &HashSet<DirNodeWithPath>,
    base_commit: &Commit,
    head_dirs: &HashSet<DirNodeWithPath>,
    head_commit: &Commit,
    diff_entries: &mut Vec<DiffEntry>,
    base_path: impl AsRef<Path>,
) -> Result<(), OxenError> {
    // DEBUG
    // for base_dir in base_dirs.iter() {
    //     log::debug!(
    //         "collect_removed_directories BASE dir {}",
    //         base_dir.display()
    //     );
    // }

    // for head_dir in head_dirs.iter() {
    //     log::debug!(
    //         "collect_removed_directories HEAD dir {}",
    //         head_dir.display()
    //     );
    // }
    let base_path = base_path.as_ref();
    for base_dir in base_dirs {
        // HEAD entry is *not* in BASE
        if !head_dirs.contains(base_dir) {
            log::debug!("collect_removed_directories adding dir {base_dir:?}");
            diff_entries.push(DiffEntry::from_dir_nodes(
                repo,
                base_path.join(&base_dir.path),
                Some(base_dir.dir_node.clone()),
                base_commit,
                None,
                head_commit,
                DiffEntryStatus::Removed,
            )?);
        }
    }
    Ok(())
}

// Find the directories that are in HEAD and are in BASE
#[allow(clippy::too_many_arguments)]
fn collect_modified_directories(
    repo: &LocalRepository,
    base_dirs: &HashSet<DirNodeWithPath>,
    base_commit: &Commit,
    head_dirs: &HashSet<DirNodeWithPath>,
    head_commit: &Commit,
    diff_entries: &mut Vec<DiffEntry>,
    base_path: impl AsRef<Path>,
    changed_files: &[DiffFileNode],
) -> Result<(), OxenError> {
    let base_path = base_path.as_ref();
    for head_dir in head_dirs {
        // HEAD entry is in BASE
        if let Some(base_dir) = base_dirs.get(head_dir) {
            log::debug!("collect_modified_directories adding dir {head_dir:?}");
            let mut diff_entry = DiffEntry::from_dir_nodes(
                repo,
                base_path.join(&head_dir.path),
                Some(base_dir.dir_node.clone()),
                base_commit,
                Some(head_dir.dir_node.clone()),
                head_commit,
                DiffEntryStatus::Modified,
            )?;

            if diff_entry.has_changes() {
                // Compute accurate per-directory counts from actual file diffs
                // rather than relying on net file-count differences.
                let file_counts = count_changes(
                    changed_files
                        .iter()
                        .filter(|file| file.path.starts_with(&head_dir.path)),
                );

                diff_entry.diff_summary = Some(GenericDiffSummary::DirDiffSummary(
                    crate::model::diff::dir_diff_summary::DirDiffSummary {
                        dir: crate::model::diff::dir_diff_summary::DirDiffSummaryImpl {
                            file_counts,
                        },
                    },
                ));

                diff_entries.push(diff_entry);
            }
        }
    }
    Ok(())
}
