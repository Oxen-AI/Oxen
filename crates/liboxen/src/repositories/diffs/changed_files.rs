//! Listing the files a diff compares, between two revisions or with the working tree.

use std::collections::{HashMap, HashSet};
use std::fs::{Metadata, symlink_metadata};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use indicatif::ProgressBar;
use rayon::prelude::*;

use super::DiffSide;
use crate::core::staged::staged_db_manager::existing_staged_db_manager;
use crate::core::v_latest::diff::{files_at, pair_changed_files, path_under};
use crate::error::OxenError;
use crate::model::merkle_tree::node::{EMerkleTreeNode, FileNode};
use crate::model::{Commit, LocalRepository, StagedEntryStatus};
use crate::repositories;
use crate::tasks;
use crate::util;

/// A file to compare. A side without it is `None`.
pub(super) struct ChangedFile {
    pub(super) left: Option<DiffSide>,
    pub(super) right: Option<DiffSide>,
    /// Whether the diff was asked for this file by its own path, rather than for a directory above
    /// it.
    pub(super) is_requested: bool,
}

/// Lists the files that differ between `path_1` in `revision_1` and `path_2` in `revision_2`, in
/// order of their paths. A file is paired with the one at the same path from the other directory,
/// and when both paths are files, those two are listed whether or not they differ.
pub(super) async fn changed_between_revisions(
    repo: &LocalRepository,
    revision_1: &str,
    path_1: &Path,
    revision_2: &str,
    path_2: &Path,
) -> Result<Vec<ChangedFile>, OxenError> {
    let repo = repo.clone();
    let (revision_1, revision_2) = (revision_1.to_string(), revision_2.to_string());
    let (path_1, path_2) = (path_1.to_path_buf(), path_2.to_path_buf());
    tasks::spawn_blocking(move || {
        let mut files_1 = files_at(&repo, &commit_of(&repo, &revision_1)?, &path_1)?;
        let mut files_2 = files_at(&repo, &commit_of(&repo, &revision_2)?, &path_2)?;
        let version = |path: &Path, node| DiffSide::version(&repo, path.to_path_buf(), node);

        let itself = Path::new("");
        if files_1.contains_key(itself) && files_2.contains_key(itself) {
            return Ok(vec![ChangedFile {
                left: files_1.remove(itself).map(|node| version(&path_1, node)),
                right: files_2.remove(itself).map(|node| version(&path_2, node)),
                is_requested: true,
            }]);
        }
        Ok(pair_changed_files(files_1, files_2)
            .into_iter()
            .map(|file| ChangedFile {
                left: file
                    .base_entry
                    .map(|node| version(&path_under(&path_1, &file.path), node)),
                right: file
                    .head_entry
                    .map(|node| version(&path_under(&path_2, &file.path), node)),
                is_requested: file.path == itself,
            })
            .collect())
    })
    .await?
}

/// Lists the files at or under `path` whose working copies differ from `revision`, or without one
/// from what is staged, which is HEAD's version where nothing is. They come in order of their
/// paths.
///
/// A file that is not tracked has no working copy here, so it is listed as removed when `revision`
/// has it and is left out otherwise.
pub(super) async fn changed_in_working_tree(
    repo: &LocalRepository,
    revision: Option<&str>,
    path: &Path,
) -> Result<Vec<ChangedFile>, OxenError> {
    let mtime_tolerance = repo.mtime_tolerance().await;
    let repo = repo.clone();
    let revision = revision.map(str::to_string);
    let path = path.to_path_buf();
    tasks::spawn_blocking(move || {
        let tracked = tracked_files(&repo, &path)?;
        let links = linked_dirs(&repo, &path, tracked.keys());
        // Each file with its version in the baseline and its tracked one
        let candidates: Vec<_> = match revision {
            None => tracked
                .into_iter()
                .map(|(file, node)| (file, Some(node.clone()), Some(node)))
                .collect(),
            Some(revision) => {
                let mut baseline = files_at(&repo, &commit_of(&repo, &revision)?, &path)?;
                let mut candidates: Vec<_> = tracked
                    .into_iter()
                    .map(|(file, node)| {
                        let baseline = baseline.remove(&file);
                        (file, baseline, Some(node))
                    })
                    .collect();
                candidates.extend(
                    baseline
                        .into_iter()
                        .map(|(file, node)| (file, Some(node), None)),
                );
                candidates
            }
        };

        // Stats every file, and hashes those whose size matches and whose mtime does not
        let mut changed = candidates
            .into_par_iter()
            .filter_map(|(file, node, tracked)| {
                let file_path = path_under(&path, &file);
                let is_behind_link = file_path.ancestors().any(|dir| links.contains(dir));
                // What is not tracked has no working copy
                let tracked = tracked.as_ref();
                let metadata = match tracked {
                    Some(_) if !is_behind_link => file_metadata(&repo.path.join(&file_path)),
                    _ => Ok(None),
                };
                let compared = metadata.and_then(|metadata| {
                    let baseline = node.as_ref();
                    working_copy(
                        &repo,
                        &file_path,
                        baseline,
                        tracked,
                        metadata,
                        mtime_tolerance,
                    )
                });
                match compared {
                    Ok(WorkingCopy::Same) => None,
                    Ok(WorkingCopy::Differs) => Some(Ok((file, node, true))),
                    Ok(WorkingCopy::Missing) => Some(Ok((file, node, false))),
                    Err(err) => Some(Err(err)),
                }
            })
            .collect::<Result<Vec<_>, OxenError>>()?;
        changed.sort_by(|(a, ..), (b, ..)| a.cmp(b));

        Ok(changed
            .into_iter()
            .map(|(file, node, has_working_copy)| {
                let file_path = path_under(&path, &file);
                ChangedFile {
                    left: node.map(|node| DiffSide::version(&repo, file_path.clone(), node)),
                    right: has_working_copy.then(|| {
                        DiffSide::working_copy(file_path.clone(), repo.path.join(&file_path))
                    }),
                    is_requested: file.as_os_str().is_empty(),
                }
            })
            .collect())
    })
    .await?
}

/// How a file's working copy compares with its baseline.
enum WorkingCopy {
    /// Nothing to show, including a file that neither the baseline nor the working tree has.
    Same,
    Differs,
    /// The baseline has the file, and the working tree does not.
    Missing,
}

/// Compares the working copy of the file at `path`, whose metadata is `metadata` when there is one,
/// with `baseline`. `tracked` is the file's tracked version.
fn working_copy(
    repo: &LocalRepository,
    path: &Path,
    baseline: Option<&FileNode>,
    tracked: Option<&FileNode>,
    metadata: Option<Metadata>,
    mtime_tolerance: Duration,
) -> Result<WorkingCopy, OxenError> {
    let location = repo.path.join(path);
    let matches = |node: &FileNode, metadata: &Metadata| {
        util::fs::compare_to_node_within(&location, node, metadata, mtime_tolerance)
            .map(|comparison| !comparison.is_modified())
    };
    Ok(match (baseline, metadata) {
        (Some(baseline), Some(metadata)) => {
            // A matching size and mtime vouch for the tracked version, which a checkout wrote or an
            // add read. Another revision's can match by chance, so the hashes settle that first.
            let is_same = match tracked {
                Some(tracked) if matches(tracked, &metadata)? => tracked.hash() == baseline.hash(),
                Some(tracked) if tracked.hash() == baseline.hash() => false,
                _ => matches(baseline, &metadata)?,
            };
            if is_same {
                WorkingCopy::Same
            } else {
                WorkingCopy::Differs
            }
        }
        (None, Some(_)) => WorkingCopy::Differs,
        // A file this repository never checked out was not deleted
        (Some(_), None) if tracked.is_some() && !repo.checks_out(path) => WorkingCopy::Same,
        (Some(_), None) => WorkingCopy::Missing,
        (None, None) => WorkingCopy::Same,
    })
}

/// The directories on the way to `files`, which are relative to `path`, that are symlinks in the
/// working tree. Oxen does not track symlinks, so no file has a working copy behind one.
fn linked_dirs<'a>(
    repo: &LocalRepository,
    path: &Path,
    files: impl Iterator<Item = &'a PathBuf>,
) -> HashSet<PathBuf> {
    let mut dirs = HashSet::new();
    for file in files {
        let file = path_under(path, file);
        for dir in file.ancestors().skip(1) {
            // The directories above one already seen have been seen too
            if dir.as_os_str().is_empty() || !dirs.insert(dir.to_path_buf()) {
                break;
            }
        }
    }
    dirs.into_par_iter()
        .filter(|dir| {
            symlink_metadata(repo.path.join(dir)).is_ok_and(|metadata| metadata.is_symlink())
        })
        .collect()
}

/// The metadata of the file at `location`, or `None` when there is no file there. A symlink is not
/// a file, since Oxen does not track them.
fn file_metadata(location: &Path) -> Result<Option<Metadata>, OxenError> {
    match symlink_metadata(location) {
        Ok(metadata) => Ok(metadata.is_file().then_some(metadata)),
        // The second is a path under what is now a file
        Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Ok(None)
        }
        Err(err) => Err(OxenError::file_metadata_error(location, err)),
    }
}

/// The files at or under `path` that the next commit would hold: HEAD's, with what is staged
/// applied. They are keyed as [`files_at`] keys them.
fn tracked_files(
    repo: &LocalRepository,
    path: &Path,
) -> Result<HashMap<PathBuf, FileNode>, OxenError> {
    let mut files = match repositories::commits::head_commit_maybe(repo)? {
        Some(head) => files_at(repo, &head, path)?,
        None => HashMap::new(),
    };
    let Some(staged_db) = existing_staged_db_manager(repo)? else {
        return Ok(files);
    };
    let (entries, _) = staged_db.read_staged_entries_below_path(path, &ProgressBar::hidden())?;
    for entry in entries.into_values().flatten() {
        // A staged file's node carries its path from the repository root as its name
        let EMerkleTreeNode::File(node) = entry.node.node else {
            continue;
        };
        let Ok(file) = Path::new(node.name())
            .strip_prefix(path)
            .map(Path::to_path_buf)
        else {
            continue;
        };
        match entry.status {
            StagedEntryStatus::Added | StagedEntryStatus::Modified => {
                files.insert(file, node);
            }
            StagedEntryStatus::Removed => {
                files.remove(&file);
            }
            StagedEntryStatus::Unmodified => {}
        }
    }
    Ok(files)
}

fn commit_of(repo: &LocalRepository, revision: &str) -> Result<Commit, OxenError> {
    repositories::revisions::get(repo, revision)?
        .ok_or_else(|| OxenError::RevisionNotFound(revision.into()))
}
