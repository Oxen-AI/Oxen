use crate::core::v_latest::index::CommitMerkleTree;
use crate::error::OxenError;
use crate::model::diff::AddRemoveModifyCounts;
use crate::model::diff::diff_entries_counts::DiffEntriesCounts;
use crate::model::diff::diff_entry_status::DiffEntryStatus;
use crate::model::diff::diff_file_node::DiffFileNode;
use crate::model::diff::generic_diff_summary::GenericDiffSummary;
use crate::model::merkle_tree::node::{DirNodeWithPath, FileNode, FileNodeWithDir};
use crate::model::{Commit, DiffEntry, LocalRepository, MerkleHash, MerkleTreeNodeType};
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

            let base_tree =
                CommitMerkleTree::read_from_path_maybe(repo, base_commit, &base_path, true)?;
            let head_tree =
                CommitMerkleTree::read_from_path_maybe(repo, head_commit, &head_path, true)?;

            let mut base_files: HashSet<FileNodeWithDir> = HashSet::new();
            let mut head_files: HashSet<FileNodeWithDir> = HashSet::new();
            let mut base_dirs: HashSet<DirNodeWithPath> = HashSet::new();
            let mut head_dirs: HashSet<DirNodeWithPath> = HashSet::new();

            match (base_tree, head_tree) {
                (Some(base_tree), Some(head_tree)) => {
                    //we found some nodes

                    match (base_tree.node.node_type(), head_tree.node.node_type()) {
                        (MerkleTreeNodeType::File, MerkleTreeNodeType::File) => {
                            base_files.insert(FileNodeWithDir {
                                file_node: base_tree.file()?,
                                dir: base_path
                                    .parent()
                                    .unwrap_or(&PathBuf::from(""))
                                    .to_path_buf(),
                            });
                            head_files.insert(FileNodeWithDir {
                                file_node: head_tree.file()?,
                                dir: head_path
                                    .parent()
                                    .unwrap_or(&PathBuf::from(""))
                                    .to_path_buf(),
                            });
                        }
                        (MerkleTreeNodeType::Dir, MerkleTreeNodeType::Dir) => {
                            let (files, dirs) =
                                repositories::tree::list_files_and_dirs(&base_tree)?;

                            base_files.extend(files);
                            base_dirs.extend(dirs);

                            let (files, dirs) =
                                repositories::tree::list_files_and_dirs(&head_tree)?;

                            head_files.extend(files);
                            head_dirs.extend(dirs);
                        }
                        _ => {
                            return Err(OxenError::basic_str(format!(
                                "Failed to get base tree for commit: {base_commit}"
                            )));
                        }
                    }
                }

                (Some(base_tree), None) => match base_tree.node.node_type() {
                    MerkleTreeNodeType::File => {
                        base_files.insert(FileNodeWithDir {
                            file_node: base_tree.file()?,
                            dir: base_path
                                .parent()
                                .unwrap_or(&PathBuf::from(""))
                                .to_path_buf(),
                        });
                    }
                    MerkleTreeNodeType::Dir => {
                        let (files, dirs) = repositories::tree::list_files_and_dirs(&base_tree)?;

                        base_files.extend(files);
                        base_dirs.extend(dirs);
                    }
                    _ => {
                        return Err(OxenError::basic_str(format!(
                            "Failed to get base tree for commit: {base_commit}"
                        )));
                    }
                },

                (None, Some(head_tree)) => match head_tree.node.node_type() {
                    MerkleTreeNodeType::File => {
                        head_files.insert(FileNodeWithDir {
                            file_node: head_tree.file()?,
                            dir: head_path
                                .parent()
                                .unwrap_or(&PathBuf::from(""))
                                .to_path_buf(),
                        });
                    }
                    MerkleTreeNodeType::Dir => {
                        let (files, dirs) = repositories::tree::list_files_and_dirs(&head_tree)?;

                        head_files.extend(files);
                        head_dirs.extend(dirs);
                    }
                    _ => {
                        return Err(OxenError::basic_str(format!(
                            "Failed to get head tree for commit: {head_commit}"
                        )));
                    }
                },

                (None, None) => {
                    log::debug!("no trees found");
                }
            };

            log::debug!(
                "list_diff_entries dir: '{:?}' collected {} head_dirs",
                base_path,
                head_dirs.len()
            );
            log::debug!(
                "list_diff_entries dir: '{:?}' collected {} base_files",
                base_path,
                base_files.len()
            );
            log::debug!(
                "list_diff_entries dir: '{:?}' collected {} base_dirs",
                base_path,
                base_dirs.len()
            );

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
                &base_files,
                &head_files,
            )?;
            dir_entries.sort_by(|a, b| a.filename.cmp(&b.filename));
            log::debug!(
                "list_diff_entries dir: '{:?}' collected {} modified_dirs dir_entries",
                base_path,
                dir_entries.len()
            );

            // the DiffEntry takes a little bit of time to compute, so want to just find the commit entries
            // then filter them down to the ones we need
            let mut added_commit_entries: Vec<DiffFileNode> = vec![];
            collect_added_entries(
                &base_files,
                &head_files,
                &mut added_commit_entries,
                &base_path,
            )?;
            log::debug!(
                "list_diff_entries dir: '{:?}' collected {} collect_added_entries",
                base_path,
                added_commit_entries.len()
            );

            let mut removed_commit_entries: Vec<DiffFileNode> = vec![];
            collect_removed_entries(
                &base_files,
                &head_files,
                &mut removed_commit_entries,
                &base_path,
            )?;
            log::debug!(
                "list_diff_entries dir: '{:?}' collected {} collect_removed_entries",
                base_path,
                removed_commit_entries.len()
            );

            let mut modified_commit_entries: Vec<DiffFileNode> = vec![];
            collect_modified_entries(
                &base_files,
                &head_files,
                &mut modified_commit_entries,
                &base_path,
            )?;
            log::debug!(
                "list_diff_entries dir: '{:?}' collected {} collect_modified_entries",
                base_path,
                modified_commit_entries.len()
            );
            let counts = AddRemoveModifyCounts {
                added: added_commit_entries.len(),
                removed: removed_commit_entries.len(),
                modified: modified_commit_entries.len(),
            };
            let mut combined: Vec<_> = added_commit_entries
                .into_iter()
                .chain(removed_commit_entries)
                .chain(modified_commit_entries)
                .collect();
            combined.sort_by(|a, b| a.path.cmp(&b.path));

            log::debug!(
                "list_diff_entries dir: '{:?}' got {} combined files",
                base_path,
                combined.len()
            );

            let (files, pagination) = util::paginate::paginate_files_assuming_dirs(
                &combined,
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
            Ok((files, pagination, dir_entries, counts, combined.len()))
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
    base_files: &HashSet<FileNodeWithDir>,
    head_files: &HashSet<FileNodeWithDir>,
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
                let dir_path = &head_dir.path;
                let dir_base: HashSet<FileNodeWithDir> = base_files
                    .iter()
                    .filter(|f| f.dir.starts_with(dir_path))
                    .cloned()
                    .collect();
                let dir_head: HashSet<FileNodeWithDir> = head_files
                    .iter()
                    .filter(|f| f.dir.starts_with(dir_path))
                    .cloned()
                    .collect();

                let added = dir_head.difference(&dir_base).count();
                let removed = dir_base.difference(&dir_head).count();
                let modified = dir_head
                    .intersection(&dir_base)
                    .filter(|f| {
                        // FileNodeWithDir equality is by name — check if
                        // the actual content hash changed.
                        dir_base
                            .get(f)
                            .is_some_and(|b| b.file_node.hash() != f.file_node.hash())
                    })
                    .count();

                diff_entry.diff_summary = Some(GenericDiffSummary::DirDiffSummary(
                    crate::model::diff::dir_diff_summary::DirDiffSummary {
                        dir: crate::model::diff::dir_diff_summary::DirDiffSummaryImpl {
                            file_counts: AddRemoveModifyCounts {
                                added,
                                removed,
                                modified,
                            },
                        },
                    },
                ));

                diff_entries.push(diff_entry);
            }
        }
    }
    Ok(())
}

// Find the entries that are in HEAD but not in BASE
fn collect_added_entries(
    base_entries: &HashSet<FileNodeWithDir>,
    head_entries: &HashSet<FileNodeWithDir>,
    diff_entries: &mut Vec<DiffFileNode>,
    base_path: impl AsRef<Path>,
) -> Result<(), OxenError> {
    // log::debug!(
    //     "collect_added_entries Computing difference for add entries head {} base {}",
    //     head_entries.len(),
    //     base_entries.len()
    // );

    // for base in base_entries.iter() {
    //     log::debug!("collect_added_entries BASE {:?}", base);
    // }

    // for head in head_entries.iter() {
    //     log::debug!("collect_added_entries HEAD {:?}", head);
    // }
    let base_path = base_path.as_ref();
    let diff = head_entries.difference(base_entries);
    for head_entry in diff {
        // HEAD entry is *not* in BASE
        diff_entries.push(DiffFileNode {
            path: base_path.join(head_entry.dir.join(head_entry.file_node.name())),
            base_entry: None,
            head_entry: Some(head_entry.file_node.to_owned()),
            status: DiffEntryStatus::Added,
        });
    }
    Ok(())
}

// Find the entries that are in BASE but not in HEAD
fn collect_removed_entries(
    base_entries: &HashSet<FileNodeWithDir>,
    head_entries: &HashSet<FileNodeWithDir>,
    diff_entries: &mut Vec<DiffFileNode>,
    base_path: impl AsRef<Path>,
) -> Result<(), OxenError> {
    let base_path = base_path.as_ref();
    for base_entry in base_entries {
        // BASE entry is *not* in HEAD
        if !head_entries.contains(base_entry) {
            diff_entries.push(DiffFileNode {
                path: base_path.join(base_entry.dir.join(base_entry.file_node.name())),
                base_entry: Some(base_entry.file_node.to_owned()),
                head_entry: None,
                status: DiffEntryStatus::Removed,
            });
        }
    }
    Ok(())
}

// Find the entries that are in both base and head, but have different hashes
fn collect_modified_entries(
    base_entries: &HashSet<FileNodeWithDir>,
    head_entries: &HashSet<FileNodeWithDir>,
    diff_entries: &mut Vec<DiffFileNode>,
    base_path: impl AsRef<Path>,
) -> Result<(), OxenError> {
    let base_path = base_path.as_ref();
    log::debug!(
        "collect_modified_entries modified entries base.len() {} head.len() {}",
        base_entries.len(),
        head_entries.len()
    );
    for head_entry in head_entries {
        // HEAD entry *is* in BASE
        if let Some(base_entry) = base_entries.get(head_entry) {
            // log::debug!(
            //     "collect_modified_entries found in base! {:?} != {:?}",
            //     head_entry.file_node,
            //     base_entry.file_node
            // );
            // HEAD entry has a different hash than BASE entry
            if head_entry.file_node.hash() != base_entry.file_node.hash() {
                diff_entries.push(DiffFileNode {
                    path: base_path.join(base_entry.dir.join(base_entry.file_node.name())),
                    base_entry: Some(base_entry.file_node.to_owned()),
                    head_entry: Some(head_entry.file_node.to_owned()),
                    status: DiffEntryStatus::Modified,
                });
            }
        }
    }
    Ok(())
}
