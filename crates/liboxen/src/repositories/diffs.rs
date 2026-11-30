//! # oxen diff
//!
//! Compare two files to find changes between them.
//!
//! ## Usage
//!
//! ```shell
//! oxen diff <file_1> <file_2> [options]
//! ```

use crate::constants::{
    CACHE_DIR, COMPARES_DIR, LEFT_COMPARE_COMMIT, MAX_TEXT_DIFF_BYTES, MAX_TEXT_DIFF_LINES,
    RIGHT_COMPARE_COMMIT,
};
use crate::core::merge::entry_merge_conflict_reader::EntryMergeConflictReader;
use crate::core::staged::get_staged_db_manager;
use crate::model::entry::commit_entry::CommitPath;
use crate::model::merkle_tree::node::{FileNode, StagedMerkleTreeNode};
use crate::tasks;

use crate::core::df::tabular;
use crate::error::OxenError;
use crate::model::diff::diff_entry_status::DiffEntryStatus;
use crate::model::diff::tabular_diff::{
    TabularDiff, TabularDiffDupes, TabularDiffMods, TabularDiffParameters, TabularDiffSchemas,
    TabularDiffSummary, TabularSchemaDiff,
};

use crate::model::parsed_resource::ParsedResourceView;
use crate::model::staged_data::StagedDataOpts;
use crate::model::{
    Commit, CommitEntry, DataFrameDiff, DiffEntry, EntryDataType, LocalRepository, Schema,
};
use crate::storage::version_store::VersionStore;
use crate::util::fs::AtomicFile;
use crate::view::Pagination;
use crate::{constants, repositories, util};

use polars::prelude::DataFrame;
use polars::prelude::IntoLazy;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use crate::model::diff::DiffResult;
use crate::model::diff::diff_entries_counts::DiffEntriesCounts;
use crate::model::diff::schema_diff::SchemaDiff;
use crate::model::diff::{AddRemoveModifyCounts, TextDiff};

use crate::opts::{DFOpts, DiffOpts};

pub mod join_diff;
pub mod utf8_diff;

const TARGETS_HASH_COL: &str = "_targets_hash";
const KEYS_HASH_COL: &str = "_keys_hash";
const DUPES_PATH: &str = "dupes.json";

fn is_files_tabular(file_1: impl AsRef<Path>, file_2: impl AsRef<Path>) -> bool {
    util::fs::is_tabular(file_1.as_ref()) && util::fs::is_tabular(file_2.as_ref())
}
fn is_files_utf8(file_1: impl AsRef<Path>, file_2: impl AsRef<Path>) -> bool {
    util::fs::is_utf8(file_1.as_ref()) && util::fs::is_utf8(file_2.as_ref())
}

pub async fn diff(opts: DiffOpts) -> Result<Vec<DiffResult>, OxenError> {
    log::debug!(
        "Starting diff function with keys: {:?} and targets: {:?}",
        opts.keys,
        opts.targets
    );

    log::debug!("opts: {opts:?}");

    let repo = match &opts.repo_dir {
        Some(dir) => {
            log::debug!("dir: {dir:?}");
            LocalRepository::from_dir(dir)
        }
        None => {
            log::debug!("current dir");
            LocalRepository::from_current_dir()
        }
    };

    let repo = match repo {
        Err(e) => {
            log::error!("Failed to get repo: {e}. Comparing files...");

            let path_1 = opts.path_1;
            let Some(path_2) = opts.path_2 else {
                return Err(OxenError::basic_str(
                    "Error: `oxen diff` requires a repo or file paths",
                ));
            };

            let result = diff_files(
                path_1,
                path_2,
                opts.keys.clone(),
                opts.targets.clone(),
                vec![],
            )
            .await?;
            return Ok(vec![result]);
        }
        Ok(repo) => repo,
    };

    log::debug!(
        "Processing paths and revisions - path_2: {:?}, revision_1: {:?}, revision_2: {:?}, path_1: {:?}",
        opts.path_2,
        opts.revision_1,
        opts.revision_2,
        opts.path_1
    );

    match (&opts.path_2, &opts.revision_1, &opts.revision_2) {
        (Some(path_2), Some(rev_1), Some(rev_2)) => {
            diff_revs(&repo, rev_1, &opts.path_1.clone(), rev_2, path_2, &opts).await
        }

        // Compare same path with two revisions
        (None, Some(rev_1), Some(rev_2)) => {
            diff_revs(
                &repo,
                rev_1,
                &opts.path_1.clone(),
                rev_2,
                &opts.path_1.clone(),
                &opts,
            )
            .await
        }

        // Compare rev_1 with current changes.
        // (Some(path_2), Some(rev_1), None) => {

        //     // diff_uncommitted(&repo, rev_1, &opts.path_1.clone(), path_2, &opts)
        // }

        // Compare rev_1, or without it what is staged and else HEAD, with current changes
        (None, rev_1, None) => diff_uncommitted(&repo, rev_1.as_deref(), &opts.path_1, &opts).await,

        (Some(path_2), None, None) => {
            // Direct file comparison mode

            let result = diff_files(
                opts.path_1,
                path_2,
                opts.keys.clone(),
                opts.targets.clone(),
                vec![],
            )
            .await?;
            log::debug!("🚀 Direct file comparison completed successfully");
            Ok(vec![result])
        }

        _ => Err(OxenError::basic_str(
            "Single file comparison mode not supported",
        )),
    }
}

/// Diff each file under `path_1` whose working copy has changes against `rev_1`'s version of it.
/// Without `rev_1`, a file is diffed against the version staged for it, or HEAD's where none is,
/// as `git diff` compares the working tree with the index.
pub async fn diff_uncommitted(
    repo: &LocalRepository,
    rev_1: Option<&str>,
    path_1: &Path,
    opts: &DiffOpts,
) -> Result<Vec<DiffResult>, OxenError> {
    let status_opts = StagedDataOpts::from_paths(&[path_1.to_path_buf()]);
    let status = repositories::status::status_from_opts(repo, &status_opts).await?;
    let unstaged_files = status.unstaged_files();
    log::debug!("unstaged_files: {unstaged_files:?}");
    let baselines = {
        let repo = repo.clone();
        let rev_1 = rev_1.map(str::to_string);
        // A non-empty staged set means the staged db exists, so reading it creates nothing
        let compare_staged = rev_1.is_none() && !status.staged_files.is_empty();
        tasks::spawn_blocking(move || -> Result<Vec<_>, OxenError> {
            let commit_1 = match &rev_1 {
                Some(rev_1) => Some(
                    repositories::revisions::get(&repo, rev_1)?
                        .ok_or_else(|| OxenError::RevisionNotFound(rev_1.as_str().into()))?,
                ),
                None => repositories::commits::head_commit_maybe(&repo)?,
            };
            log::debug!("commit_1: {commit_1:?}");
            let staged_db_manager = compare_staged
                .then(|| get_staged_db_manager(&repo))
                .transpose()?;
            unstaged_files
                .into_iter()
                .map(|file| {
                    let staged_node = match &staged_db_manager {
                        Some(manager) => manager
                            .read_staged_entry(&file)?
                            .and_then(StagedMerkleTreeNode::into_staged_file),
                        None => None,
                    };
                    let node_1 = staged_node.or_else(|| {
                        let commit_1 = commit_1.as_ref()?;
                        repositories::entries::get_file(&repo, commit_1, &file)
                            .inspect_err(|err| {
                                tracing::error!(
                                    oxen.file_path = %file.display(),
                                    exception.message = ?err,
                                    "Failed to get file for diff baseline"
                                )
                            })
                            .ok()
                            .flatten()
                    });
                    Ok((file, node_1))
                })
                .collect()
        })
        .await??
    };

    let mut diff_result = Vec::new();
    for (file, node_1) in baselines {
        log::debug!("file: {file:?}, node_1: {node_1:?}");
        diff_result.push(
            diff_file_and_node(
                repo,
                node_1,
                file.as_path(),
                opts.keys.clone(),
                opts.targets.clone(),
                vec![],
            )
            .await?,
        );
        log::debug!("diff_result: {diff_result:?}");
    }

    Ok(diff_result)
}

/// Diffs a path between two revisions. A path that is a file in either commit gets that file's
/// diff or the error it fails with, such as [`OxenError::TextDiffTooLarge`] for a version over the
/// line diff's limits. A directory gets a diff for each changed file under it, leaving out any file
/// whose diff fails.
pub async fn diff_revs(
    repo: &LocalRepository,
    rev_1: &str,
    path_1: &Path,
    rev_2: &str,
    path_2: &Path,
    opts: &DiffOpts,
) -> Result<Vec<DiffResult>, OxenError> {
    log::debug!(
        "Comparing revisions: {}:{} with {}:{}",
        rev_1,
        path_1.display(),
        rev_2,
        path_2.display()
    );
    let commit_1 = repositories::revisions::get(repo, rev_1)?
        .ok_or_else(|| OxenError::RevisionNotFound(rev_1.into()))?;
    let commit_2 = repositories::revisions::get(repo, rev_2)?
        .ok_or_else(|| OxenError::RevisionNotFound(rev_2.into()))?;

    if repositories::entries::get_file(repo, &commit_1, path_1)?.is_some()
        || repositories::entries::get_file(repo, &commit_2, path_2)?.is_some()
    {
        let result = diff_commit_paths(repo, &commit_1, path_1, &commit_2, path_2, opts).await?;
        return Ok(vec![result]);
    }

    let dir_diff = diff_path(repo, &commit_1, &commit_2, path_1, path_2, opts).await?;
    log::debug!(
        "Directory structural diff found {} entries",
        dir_diff.entries.len()
    );

    let mut content_diffs = vec![];

    for entry in dir_diff.entries {
        log::debug!("entry: {entry:#?}");

        let (entry_path_1, entry_path_2) = match (entry.head_resource, entry.base_resource) {
            (Some(head_res), Some(base_res)) => (head_res.path, base_res.path),
            (Some(res), None) | (None, Some(res)) => (res.path.clone(), res.path),
            (None, None) => continue,
        };
        match diff_commit_paths(
            repo,
            &commit_1,
            &entry_path_1,
            &commit_2,
            &entry_path_2,
            opts,
        )
        .await
        {
            Ok(result) => content_diffs.push(result),
            Err(err) => tracing::debug!(
                oxen.file_path = %entry_path_1.display(),
                exception.message = %err,
                "Could not compute a file's diff between revisions"
            ),
        }
    }
    log::debug!(
        "Directory diff completed with {} content diffs",
        content_diffs.len()
    );
    Ok(content_diffs)
}

/// Calls [`diff_commits`] for `path_1` in `commit_1` and `path_2` in `commit_2`, with the keys and
/// targets in `opts`.
async fn diff_commit_paths(
    repo: &LocalRepository,
    commit_1: &Commit,
    path_1: &Path,
    commit_2: &Commit,
    path_2: &Path,
    opts: &DiffOpts,
) -> Result<DiffResult, OxenError> {
    let cpath_1 = CommitPath {
        commit: Some(commit_1.clone()),
        path: path_1.to_path_buf(),
    };
    let cpath_2 = CommitPath {
        commit: Some(commit_2.clone()),
        path: path_2.to_path_buf(),
    };
    diff_commits(
        repo,
        cpath_1,
        cpath_2,
        opts.keys.clone(),
        opts.targets.clone(),
        vec![],
    )
    .await
}

pub async fn diff_commits(
    repo: &LocalRepository,
    cpath_1: CommitPath,
    cpath_2: CommitPath,
    keys: Vec<String>,
    targets: Vec<String>,
    display: Vec<String>,
) -> Result<DiffResult, OxenError> {
    log::debug!("Compare command called with: {cpath_1:?} and {cpath_2:?}");

    let (node_1, node_2) = match (cpath_1.commit, cpath_2.commit) {
        (Some(commit_1), Some(commit_2)) => {
            log::debug!("Diffing commits: {commit_1:?} and {commit_2:?}");
            let node_1 = repositories::entries::get_file(repo, &commit_1, &cpath_1.path)?;

            // log::debug!("Diffing nodes: {:?} and {:?}", node_1, node_2);
            log::debug!("Diffing commits: {commit_1:?} and {commit_2:?}");
            let merger = EntryMergeConflictReader::new(repo)?;
            log::debug!("Diffing merger:",);

            let node_2 = match merger.has_conflicts()? {
                true => {
                    let merger = EntryMergeConflictReader::new(repo)?;
                    log::debug!("Diffing merger: ");

                    repositories::entries::get_file(
                        repo,
                        &merger.get_conflict_commit()?.unwrap(),
                        &cpath_2.path,
                    )?
                }
                false => repositories::entries::get_file(repo, &commit_2, &cpath_2.path)?,
            };

            (node_1, node_2)
        }
        (Some(commit_1), None) => {
            let node_1 = repositories::entries::get_file(repo, &commit_1, &cpath_1.path)?;

            (node_1, None)
        }
        (None, Some(commit_2)) => {
            let node_2 = repositories::entries::get_file(repo, &commit_2, &cpath_2.path)?;
            (None, node_2)
        }
        (None, None) => (None, None),
    };

    let compare_result =
        repositories::diffs::diff_file_nodes(repo, node_1, node_2, keys, targets, display).await?;
    Ok(compare_result)
}

/// Diffs a directory between two commits, returning a summary of changes.
pub async fn diff_path(
    repo: &LocalRepository,
    base_commit: &Commit,
    head_commit: &Commit,
    base_path: impl AsRef<Path>,
    head_path: impl AsRef<Path>,
    opts: &DiffOpts,
) -> Result<DiffEntriesCounts, OxenError> {
    match (base_path.as_ref().is_file(), head_path.as_ref().is_file()) {
        (true, true) => {
            let diff_entry = DiffEntry {
                filename: head_path.as_ref().to_string_lossy().to_string(),
                head_resource: Some(ParsedResourceView {
                    commit: Some(head_commit.clone()),
                    path: head_path.as_ref().to_path_buf(),
                    ..ParsedResourceView::default()
                }),
                base_resource: Some(ParsedResourceView {
                    commit: Some(base_commit.clone()),
                    path: base_path.as_ref().to_path_buf(),
                    ..ParsedResourceView::default() //TODO: Fill in other fields as well
                }),
                ..DiffEntry::default()
            };

            let diff_entries = DiffEntriesCounts {
                entries: vec![diff_entry],
                counts: AddRemoveModifyCounts {
                    added: 0,
                    removed: 0,
                    modified: 1, // Since we are comparing two files
                },
                pagination: Pagination::default(), // Assuming no pagination needed for file diff
            };
            Ok(diff_entries)
        }
        (false, false) => {
            list_diff_entries(
                repo,
                base_commit,
                head_commit,
                base_path.as_ref().to_path_buf(),
                head_path.as_ref().to_path_buf(),
                opts.page,
                opts.page_size,
            )
            .await
        }
        _ => {
            println!("Unable to compare directory and file");
            Err(OxenError::basic_str(
                "Cannot compare a directory with a file",
            ))
        }
    }
}

pub async fn diff_files(
    path_1: impl AsRef<Path>,
    path_2: impl AsRef<Path>,
    keys: Vec<String>,
    targets: Vec<String>,
    display: Vec<String>,
) -> Result<DiffResult, OxenError> {
    log::debug!(
        "Compare command called with: {:?} and {:?}",
        path_1.as_ref(),
        path_2.as_ref()
    );
    if is_files_tabular(&path_1, &path_2) {
        let result = tabular(path_1, path_2, keys, targets, display).await?;
        Ok(DiffResult::Tabular(result))
    } else if is_files_utf8(&path_1, &path_2) {
        let file_content_1 = util::fs::read_file(Some(&path_1))?;
        let file_content_2 = util::fs::read_file(Some(&path_2))?;
        let result = utf8_diff::diff(
            Some(file_content_1),
            Some(path_1.as_ref().to_path_buf()),
            Some(file_content_2),
            Some(path_2.as_ref().to_path_buf()),
        )?;
        Ok(DiffResult::Text(result))
    } else {
        Err(OxenError::invalid_file_type(format!(
            "Compare not supported for files, found {:?} and {:?}",
            path_1.as_ref(),
            path_2.as_ref()
        )))
    }
}

// TODO: merge this and diff_file_and_node
/// Diffs the working copy at a path relative to `repo`'s root against `file_node`.
pub async fn diff_file_and_node(
    repo: &LocalRepository,
    file_node: Option<FileNode>,
    file_path: impl AsRef<Path>,
    keys: Vec<String>,
    targets: Vec<String>,
    display: Vec<String>,
) -> Result<DiffResult, OxenError> {
    match file_node {
        Some(file_node) => match file_node.data_type() {
            EntryDataType::Tabular => {
                let result = diff_tabular_file_and_file_node(
                    repo,
                    Some(&file_node),
                    file_path,
                    keys,
                    targets,
                    display,
                )
                .await?;
                Ok(DiffResult::Tabular(result))
            }
            EntryDataType::Text => {
                log::debug!(
                    "diff_file_and_node: diffing text files {:?} and {:?}",
                    file_path.as_ref(),
                    file_node.hash().to_string()
                );
                let result = diff_text_file_and_node(repo, Some(&file_node), file_path).await?;
                log::debug!(
                    "diff_file_and_node: diffing text files {:?} and {:?}",
                    file_node.hash().to_string(),
                    result
                );
                Ok(result)
            }
            _ => Err(OxenError::invalid_file_type(format!(
                "Compare not supported for files, found {:?} and {:?}",
                file_path.as_ref(),
                file_node.hash().to_string()
            ))),
        },
        None => {
            //we didn't get the file node, so we are comparing to a new file

            let file_type = util::fs::file_data_type(&repo.path.join(file_path.as_ref()));
            match file_type {
                EntryDataType::Tabular => {
                    let result = diff_tabular_file_and_file_node(
                        repo, None, file_path, keys, targets, display,
                    )
                    .await?;

                    Ok(DiffResult::Tabular(result))
                }
                EntryDataType::Text => {
                    log::debug!(
                        "diff_file_and_node: diffing text files {:?}",
                        file_path.as_ref()
                    );
                    let result = diff_text_file_and_node(repo, None, file_path).await?;
                    log::debug!("diff_file_and_node: diffing text files {result:?}");
                    Ok(result)
                }
                _ => Err(OxenError::invalid_file_type(format!(
                    "Compare not supported for files, found {:?}",
                    file_path.as_ref(),
                ))),
            }
        }
    }
}

pub async fn diff_file_nodes(
    repo: &LocalRepository,
    file_1: Option<FileNode>,
    file_2: Option<FileNode>,
    keys: Vec<String>,
    targets: Vec<String>,
    display: Vec<String>,
) -> Result<DiffResult, OxenError> {
    match (file_1, file_2) {
        (Some(file_1), Some(file_2)) => {
            log::debug!(
                " version_path_1: {:?}",
                *file_1.data_type() == EntryDataType::Tabular
                    && *file_2.data_type() == EntryDataType::Tabular
            );

            match (file_1.data_type(), file_2.data_type()) {
                // is there no better way to do this?
                (EntryDataType::Tabular, EntryDataType::Tabular) => {
                    let mut result = diff_tabular_file_nodes(
                        repo,
                        Some(&file_1),
                        Some(&file_2),
                        keys,
                        targets,
                        display,
                    )
                    .await?;
                    result.filename1 = Some(file_1.name().to_string());
                    result.filename2 = Some(file_2.name().to_string());
                    Ok(DiffResult::Tabular(result))
                }
                (EntryDataType::Text, EntryDataType::Text) => {
                    let mut result =
                        diff_text_file_nodes(repo, Some(&file_1), Some(&file_2)).await?;
                    result.filename1 = Some(file_1.name().to_string());
                    result.filename2 = Some(file_2.name().to_string());
                    Ok(DiffResult::Text(result))
                }
                _ => Err(OxenError::invalid_file_type(format!(
                    "Compare not supported for files, found {:?} and {:?}",
                    file_1.data_type(),
                    file_2.data_type()
                ))),
            }
        }
        (Some(file_1), None) => match file_1.data_type() {
            EntryDataType::Tabular => {
                let mut result =
                    diff_tabular_file_nodes(repo, Some(&file_1), None, keys, targets, display)
                        .await?;
                result.filename1 = Some(file_1.name().to_string());
                Ok(DiffResult::Tabular(result))
            }
            EntryDataType::Text => {
                let mut result = diff_text_file_nodes(repo, Some(&file_1), None).await?;
                result.filename1 = Some(file_1.name().to_string());
                Ok(DiffResult::Text(result))
            }
            _ => Err(OxenError::invalid_file_type(format!(
                "Compare not supported for files, found {:?}",
                file_1.data_type()
            ))),
        },
        (None, Some(file_2)) => match file_2.data_type() {
            EntryDataType::Tabular => {
                let result =
                    diff_tabular_file_nodes(repo, None, Some(&file_2), keys, targets, display)
                        .await?;
                Ok(DiffResult::Tabular(result))
            }
            EntryDataType::Text => {
                let result = diff_text_file_nodes(repo, None, Some(&file_2)).await?;
                Ok(DiffResult::Text(result))
            }
            _ => Err(OxenError::invalid_file_type(format!(
                "Compare not supported for files, found {:?}",
                file_2.data_type()
            ))),
        },
        (None, None) => Err(OxenError::basic_str(
            "Could not find one or both of the files to compare",
        )),
    }
}

/// Diffs the working copy at a path relative to `repo`'s root against `file_node`.
pub async fn diff_tabular_file_and_file_node(
    repo: &LocalRepository,
    file_node: Option<&FileNode>,
    file_1_path: impl AsRef<Path>,
    keys: Vec<String>,
    targets: Vec<String>,
    display: Vec<String>,
) -> Result<TabularDiff, OxenError> {
    let df_1 = match file_node {
        Some(file_node) => {
            let version_store = repo.version_store();
            tabular::read_version_df(
                &version_store,
                *file_node.hash(),
                file_node.num_bytes(),
                file_node.extension(),
                &DFOpts::empty(),
            )
            .await?
        }
        None => tabular::new_df(), //TODO: should we create a new df with the schema of the file?
    };
    let df_2 = tabular::read_df(repo.path.join(file_1_path), DFOpts::empty()).await?;

    let schema_1 = Schema::from_polars(df_1.schema());
    let schema_2 = Schema::from_polars(df_2.schema());

    validate_required_fields(schema_1, schema_2, keys.clone(), targets.clone())?;

    diff_dfs(df_1, df_2, keys, targets, display).await
}

pub async fn diff_tabular_file_nodes(
    repo: &LocalRepository,
    file_1: Option<&FileNode>,
    file_2: Option<&FileNode>,
    keys: Vec<String>,
    targets: Vec<String>,
    display: Vec<String>,
) -> Result<TabularDiff, OxenError> {
    match (file_1, file_2) {
        (Some(file_1), Some(file_2)) => {
            let version_store = repo.version_store();
            let df_1 = tabular::read_version_df(
                &version_store,
                *file_1.hash(),
                file_1.num_bytes(),
                file_1.extension(),
                &DFOpts::empty(),
            )
            .await?;
            let df_2 = tabular::read_version_df(
                &version_store,
                *file_2.hash(),
                file_2.num_bytes(),
                file_2.extension(),
                &DFOpts::empty(),
            )
            .await?;
            let schema_1 = Schema::from_polars(df_1.schema());
            let schema_2 = Schema::from_polars(df_2.schema());
            validate_required_fields(schema_1, schema_2, keys.clone(), targets.clone())?;
            diff_dfs(df_1, df_2, keys, targets, display).await
        }
        (Some(file_1), None) => {
            let version_store = repo.version_store();
            let df_1 = tabular::read_version_df(
                &version_store,
                *file_1.hash(),
                file_1.num_bytes(),
                file_1.extension(),
                &DFOpts::empty(),
            )
            .await?;
            let schema_1 = Schema::from_polars(df_1.schema());
            let df_2 = tabular::new_df();

            validate_required_fields(schema_1.clone(), schema_1, keys.clone(), targets.clone())?;
            diff_dfs(df_1, df_2, keys, targets, display).await
        }
        (None, Some(file_2)) => {
            let version_store = repo.version_store();
            let df_1 = tabular::new_df();
            let df_2 = tabular::read_version_df(
                &version_store,
                *file_2.hash(),
                file_2.num_bytes(),
                file_2.extension(),
                &DFOpts::empty(),
            )
            .await?;
            let schema_2 = Schema::from_polars(df_2.schema());
            validate_required_fields(schema_2.clone(), schema_2, keys.clone(), targets.clone())?;
            diff_dfs(df_1, df_2, keys, targets, display).await
        }
        _ => Err(OxenError::basic_str(
            "Could not find one or both of the files to compare",
        )),
    }
}

/// Diffs the working copy at a path relative to `repo`'s root against `file_node`.
pub async fn diff_text_file_and_node(
    repo: &LocalRepository,
    file_node: Option<&FileNode>,
    file_path: impl AsRef<Path>,
) -> Result<DiffResult, OxenError> {
    let version_store = repo.version_store();
    let file_node_content = if let Some(node) = file_node {
        let file_hash = node.hash().to_string();
        Some(read_version_file_to_string(&version_store, &file_hash).await?)
    } else {
        None
    };

    let file_path_content = util::fs::read_file(Some(repo.path.join(file_path.as_ref())))?;
    let result = utf8_diff::diff(
        file_node_content,
        Some(file_path.as_ref().to_path_buf()), // The display path for the file node is the same as the locally-changed file
        Some(file_path_content),
        Some(file_path.as_ref().to_path_buf()),
    )?;
    Ok(DiffResult::Text(result))
}

/// A line diff of two versions of a text file, either of which may be missing (an added or removed
/// file). Refuses with [`OxenError::TextDiffTooLarge`] a version over [`MAX_TEXT_DIFF_BYTES`] or
/// [`MAX_TEXT_DIFF_LINES`].
pub async fn diff_text_file_nodes(
    repo: &LocalRepository,
    file_1: Option<&FileNode>,
    file_2: Option<&FileNode>,
) -> Result<TextDiff, OxenError> {
    if file_1.is_none() && file_2.is_none() {
        return Err(OxenError::basic_str(
            "Could not find one or both of the files to compare",
        ));
    }
    let version_store = repo.version_store();
    // Check both sizes before reading either. The store's size, not the node's, is the size of
    // the bytes a read returns.
    for node in [file_1, file_2].into_iter().flatten() {
        if version_store
            .get_version_size(&node.hash().to_string())
            .await?
            > MAX_TEXT_DIFF_BYTES
        {
            return Err(OxenError::TextDiffTooLarge(
                PathBuf::from(node.name()).into(),
            ));
        }
    }
    let content_1 = match file_1 {
        Some(node) => Some(read_text_for_line_diff(&version_store, node).await?),
        None => None,
    };
    let content_2 = match file_2 {
        Some(node) => Some(read_text_for_line_diff(&version_store, node).await?),
        None => None,
    };
    let name_1 = file_1.map(|node| PathBuf::from(node.name()));
    let name_2 = file_2.map(|node| PathBuf::from(node.name()));
    tasks::spawn_blocking(move || utf8_diff::diff(content_1, name_1, content_2, name_2)).await?
}

/// A text file version's content, refused with [`OxenError::TextDiffTooLarge`] when it is over
/// [`MAX_TEXT_DIFF_LINES`].
async fn read_text_for_line_diff(
    version_store: &Arc<dyn VersionStore>,
    node: &FileNode,
) -> Result<String, OxenError> {
    let content = read_version_file_to_string(version_store, &node.hash().to_string()).await?;
    if content.lines().count() > MAX_TEXT_DIFF_LINES {
        return Err(OxenError::TextDiffTooLarge(
            PathBuf::from(node.name()).into(),
        ));
    }
    Ok(content)
}

pub async fn tabular(
    file_1: impl AsRef<Path>,
    file_2: impl AsRef<Path>,
    keys: Vec<String>,
    targets: Vec<String>,
    display: Vec<String>,
) -> Result<TabularDiff, OxenError> {
    let df_1 = tabular::read_df(file_1, DFOpts::empty()).await?;
    let df_2 = tabular::read_df(file_2, DFOpts::empty()).await?;

    let schema_1 = Schema::from_polars(df_1.schema());
    let schema_2 = Schema::from_polars(df_2.schema());

    validate_required_fields(schema_1, schema_2, keys.clone(), targets.clone())?;

    diff_dfs(df_1, df_2, keys, targets, display).await
}

async fn read_version_file_to_string(
    version_store: &Arc<dyn VersionStore>,
    hash: impl AsRef<str>,
) -> Result<String, OxenError> {
    match version_store.get_version(hash.as_ref()).await {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(s) => Ok(s),
            Err(_) => {
                let err = format!("could not decode version {} as UTF-8", hash.as_ref());
                log::warn!("{err}");
                Err(OxenError::basic_str(&err))
            }
        },
        Err(err) => Err(err),
    }
}
fn validate_required_fields(
    schema_1: Schema,
    schema_2: Schema,
    keys: Vec<String>,
    targets: Vec<String>,
) -> Result<(), OxenError> {
    // Keys must be in both dfs
    if !schema_1.has_field_names(&keys) {
        return Err(OxenError::incompatible_schemas(schema_1.clone()));
    };

    if !schema_2.has_field_names(&keys) {
        return Err(OxenError::incompatible_schemas(schema_2));
    };

    // Targets must be in either df
    for target in targets {
        if !schema_1.has_field_name(&target) && !schema_2.has_field_name(&target) {
            return Err(OxenError::incompatible_schemas(schema_1));
        }
    }

    Ok(())
}

pub async fn diff_dfs(
    df_1: DataFrame,
    df_2: DataFrame,
    keys: Vec<String>,
    targets: Vec<String>,
    display: Vec<String>,
) -> Result<TabularDiff, OxenError> {
    tasks::spawn_blocking(move || {
        let schema_diff = get_schema_diff(&df_1, &df_2);

        let (keys, targets) = get_keys_targets_smart_defaults(keys, targets, &schema_diff)?;
        let display = get_display_smart_defaults(&keys, &targets, display, &schema_diff);

        log::debug!("df_1 is {df_1:?}");
        log::debug!("df_2 is {df_2:?}");

        let (df_1, df_2) = hash_dfs(df_1, df_2, &keys, &targets)?;

        join_diff::diff(&df_1, &df_2, schema_diff, &keys, &targets, &display)
    })
    .await?
}

fn get_schema_diff(df1: &DataFrame, df2: &DataFrame) -> SchemaDiff {
    let df1_cols = df1.get_column_names();
    let df2_cols = df2.get_column_names();

    let mut df1_set = HashSet::new();
    let mut df2_set = HashSet::new();

    for col in df1_cols.iter() {
        df1_set.insert(col);
    }

    for col in df2_cols.iter() {
        df2_set.insert(col);
    }

    let added_cols: Vec<String> = df2_set
        .difference(&df1_set)
        .map(|s| (*s).to_string())
        .collect();
    let removed_cols: Vec<String> = df1_set
        .difference(&df2_set)
        .map(|s| (*s).to_string())
        .collect();
    let unchanged_cols: Vec<String> = df1_set
        .intersection(&df2_set)
        .map(|s| (*s).to_string())
        .collect();

    SchemaDiff {
        added_cols,
        removed_cols,
        unchanged_cols,
    }
}

fn get_keys_targets_smart_defaults(
    keys: Vec<String>,
    targets: Vec<String>,
    schema_diff: &SchemaDiff,
) -> Result<(Vec<String>, Vec<String>), OxenError> {
    log::debug!("get_keys_targets_smart_defaults keys {keys:?} targets {targets:?}");
    let has_keys = !keys.is_empty();
    let has_targets = !targets.is_empty();

    match (has_keys, has_targets) {
        (true, true) => Ok((keys, targets)),
        (true, false) => {
            let filled_targets = schema_diff
                .unchanged_cols
                .iter()
                .filter(|c| !keys.contains(c))
                .cloned()
                .collect();
            Ok((keys, filled_targets))
        }
        (false, true) => Err(OxenError::basic_str(
            "Must specify at least one key column if specifying target columns.",
        )),
        (false, false) => {
            let filled_keys = schema_diff.unchanged_cols.to_vec();

            let filled_targets = schema_diff
                .added_cols
                .iter()
                .chain(schema_diff.removed_cols.iter())
                .cloned()
                .collect();
            Ok((filled_keys, filled_targets))
        }
    }
}

fn get_display_smart_defaults(
    keys: &[String],
    targets: &[String],
    display: Vec<String>,
    schema_diff: &SchemaDiff,
) -> Vec<String> {
    if !display.is_empty() {
        return display;
    }

    // All non-key non-target columns, with the appropriate suffix(es)
    let mut display_default = vec![];
    for col in &schema_diff.unchanged_cols {
        if !keys.contains(col) && !targets.contains(col) {
            display_default.push(format!("{col}.left"));
            display_default.push(format!("{col}.right"));
        }
    }

    for col in &schema_diff.removed_cols {
        if !keys.contains(col) && !targets.contains(col) {
            display_default.push(format!("{col}.left"));
        }
    }

    for col in &schema_diff.added_cols {
        if !keys.contains(col) && !targets.contains(col) {
            display_default.push(format!("{col}.right"));
        }
    }

    display_default
}

fn hash_dfs(
    mut left_df: DataFrame,
    mut right_df: DataFrame,
    keys: &[String],
    targets: &[String],
) -> Result<(DataFrame, DataFrame), OxenError> {
    left_df = tabular::df_hash_rows_on_cols(left_df, targets, TARGETS_HASH_COL)?;
    right_df = tabular::df_hash_rows_on_cols(right_df, targets, TARGETS_HASH_COL)?;

    left_df = tabular::df_hash_rows_on_cols(left_df, keys, KEYS_HASH_COL)?;
    right_df = tabular::df_hash_rows_on_cols(right_df, keys, KEYS_HASH_COL)?;
    Ok((left_df, right_df))
}

pub fn compute_new_row_indices(
    base_df: &DataFrame,
    head_df: &DataFrame,
) -> Result<(Vec<u32>, Vec<u32>), OxenError> {
    // Hash the rows
    let base_df = tabular::df_hash_rows(base_df.clone())?;
    let head_df = tabular::df_hash_rows(head_df.clone())?;

    log::debug!("diff_current got current hashes base_df {base_df:?}");
    log::debug!("diff_current got current hashes head_df {head_df:?}");

    let base_hash_indices: HashMap<String, u32> = base_df
        .column(constants::ROW_HASH_COL_NAME)
        .unwrap()
        .str()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, v)| (v.unwrap().to_string(), i as u32))
        .collect();

    let head_hash_indices: HashMap<String, u32> = head_df
        .column(constants::ROW_HASH_COL_NAME)
        .unwrap()
        .str()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, v)| (v.unwrap().to_string(), i as u32))
        .collect();

    // Added is all the row hashes that are in head that are not in base
    let mut added_indices: Vec<u32> = head_hash_indices
        .iter()
        .filter(|(hash, _indices)| !base_hash_indices.contains_key(*hash))
        .map(|(_hash, index_pair)| *index_pair)
        .collect();
    added_indices.sort(); // so is deterministic and returned in correct order

    // Removed is all the row hashes that are in base that are not in head
    let mut removed_indices: Vec<u32> = base_hash_indices
        .iter()
        .filter(|(hash, _indices)| !head_hash_indices.contains_key(*hash))
        .map(|(_hash, index_pair)| *index_pair)
        .collect();
    removed_indices.sort(); // so is deterministic and returned in correct order

    log::debug!("diff_current added_indices {:?}", added_indices.len());
    log::debug!("diff_current removed_indices {:?}", removed_indices.len());

    Ok((added_indices, removed_indices))
}

pub async fn compute_new_rows(
    base_df: &DataFrame,
    head_df: &DataFrame,
    schema: &Schema,
) -> Result<DataFrameDiff, OxenError> {
    // Row hashing and the set-diff are sync CPU over both full frames; run them off the worker.
    let (added_indices, removed_indices) = {
        let base_df = base_df.clone();
        let head_df = head_df.clone();
        tasks::spawn_blocking(move || compute_new_row_indices(&base_df, &head_df)).await??
    };

    // Take added from the current df
    let added_rows = if !added_indices.is_empty() {
        let opts = DFOpts::from_schema_columns(schema);
        let head_df = tabular::transform(head_df.clone(), opts).await?;
        let taken =
            tasks::spawn_blocking(move || tabular::take(head_df.lazy(), added_indices)).await??;
        Some(taken)
    } else {
        None
    };
    log::debug!("diff_current added_rows {added_rows:?}");

    // Take removed from versioned df
    let removed_rows = if !removed_indices.is_empty() {
        let opts = DFOpts::from_schema_columns(schema);
        let base_df = tabular::transform(base_df.clone(), opts).await?;
        let taken =
            tasks::spawn_blocking(move || tabular::take(base_df.lazy(), removed_indices)).await??;
        Some(taken)
    } else {
        None
    };
    log::debug!("diff_current removed_rows {removed_rows:?}");

    Ok(DataFrameDiff {
        head_schema: Some(schema.to_owned()),
        base_schema: Some(schema.to_owned()),
        added_rows,
        removed_rows,
        added_cols: None,
        removed_cols: None,
    })
}

pub async fn compute_new_rows_proj(
    // the lowest common schema dataframes
    base_df: &DataFrame,
    head_df: &DataFrame,
    // the original dataframes
    proj_base_df: &DataFrame,
    proj_head_df: &DataFrame,
    // have to pass in the correct schemas to select the new rows
    base_schema: &Schema,
    head_schema: &Schema,
) -> Result<DataFrameDiff, OxenError> {
    // Row hashing and the set-diff are sync CPU over both full frames; run them off the worker.
    let (added_indices, removed_indices) = {
        let base_df = base_df.clone();
        let head_df = head_df.clone();
        tasks::spawn_blocking(move || compute_new_row_indices(&base_df, &head_df)).await??
    };

    // Take added from the current df
    let added_rows = if !added_indices.is_empty() {
        let opts = DFOpts::from_schema_columns(head_schema);
        let proj_head_df = tabular::transform(proj_head_df.clone(), opts).await?;
        let taken =
            tasks::spawn_blocking(move || tabular::take(proj_head_df.lazy(), added_indices))
                .await??;
        Some(taken)
    } else {
        None
    };
    log::debug!("diff_current added_rows {added_rows:?}");

    // Take removed from versioned df
    let removed_rows = if !removed_indices.is_empty() {
        let opts = DFOpts::from_schema_columns(base_schema);
        let proj_base_df = tabular::transform(proj_base_df.clone(), opts).await?;
        let taken =
            tasks::spawn_blocking(move || tabular::take(proj_base_df.lazy(), removed_indices))
                .await??;
        Some(taken)
    } else {
        None
    };
    log::debug!("diff_current removed_rows {removed_rows:?}");

    Ok(DataFrameDiff {
        head_schema: Some(base_schema.to_owned()),
        base_schema: Some(head_schema.to_owned()),
        added_rows,
        removed_rows,
        added_cols: None,
        removed_cols: None,
    })
}

pub async fn compute_new_columns_from_dfs(
    base_df: DataFrame,
    head_df: DataFrame,
    base_schema: &Schema,
    head_schema: &Schema,
) -> Result<DataFrameDiff, OxenError> {
    let added_fields = head_schema.added_fields(base_schema);
    let removed_fields = head_schema.removed_fields(base_schema);

    let added_cols = if !added_fields.is_empty() {
        let opts = DFOpts::from_columns(added_fields);
        let df_added = tabular::transform(head_df, opts).await?;
        log::debug!("Got added col df: {df_added}");
        if df_added.width() > 0 {
            Some(df_added)
        } else {
            None
        }
    } else {
        None
    };

    let removed_cols = if !removed_fields.is_empty() {
        let opts = DFOpts::from_columns(removed_fields);
        let df_removed = tabular::transform(base_df, opts).await?;
        log::debug!("Got removed col df: {df_removed}");
        if df_removed.width() > 0 {
            Some(df_removed)
        } else {
            None
        }
    } else {
        None
    };

    Ok(DataFrameDiff {
        head_schema: Some(base_schema.to_owned()),
        base_schema: Some(base_schema.to_owned()),
        added_rows: None,
        removed_rows: None,
        added_cols,
        removed_cols,
    })
}

pub use crate::core::v_latest::diff::diff_entries;

pub use crate::core::v_latest::diff::list_changed_dirs;

/// Record `diff` under `compare_id`, with the commits of the two entries it compares, off the async
/// worker.
pub async fn cache_tabular_diff(
    repo: &LocalRepository,
    compare_id: &str,
    commit_entry_1: CommitEntry,
    commit_entry_2: CommitEntry,
    diff: &TabularDiff,
) -> Result<(), OxenError> {
    let repo = repo.clone();
    let compare_id = compare_id.to_string();
    // A data frame's columns are reference counted, so this clone copies no rows.
    let contents = diff.contents.clone();
    let dupes = diff.summary.dupes.clone();
    tasks::spawn_blocking(move || {
        write_diff_commit_ids(
            &repo,
            &compare_id,
            &Some(commit_entry_1),
            &Some(commit_entry_2),
        )?;
        write_diff_df_cache(&repo, &compare_id, contents)?;
        write_diff_dupes(&repo, &compare_id, &dupes)
    })
    .await?
}

/// Remove the diff cached under `compare_id`, if there is one, off the async worker.
pub async fn delete_df_diff(repo: &LocalRepository, compare_id: &str) -> Result<(), OxenError> {
    let compare_dir = get_diff_dir(repo, compare_id);
    tasks::spawn_blocking(move || {
        if compare_dir.exists() {
            log::debug!("delete_df_compare() found compare_dir, deleting: {compare_dir:?}");
            std::fs::remove_dir_all(&compare_dir)?;
        }
        Ok(())
    })
    .await?
}

fn write_diff_dupes(
    repo: &LocalRepository,
    compare_id: &str,
    dupes: &TabularDiffDupes,
) -> Result<(), OxenError> {
    let dupes_path = get_diff_dir(repo, compare_id).join(DUPES_PATH);

    AtomicFile::new(dupes_path).write(serde_json::to_string(&dupes)?.as_bytes())?;

    Ok(())
}

pub async fn get_cached_diff(
    repo: &LocalRepository,
    compare_id: &str,
    compare_entry_1: Option<CommitEntry>,
    compare_entry_2: Option<CommitEntry>,
) -> Result<Option<DiffResult>, OxenError> {
    // Check if commits have changed since LEFT and RIGHT files were last cached
    let (cached_left_id, cached_right_id, dupes) = {
        let repo = repo.clone();
        let compare_id = compare_id.to_string();
        tasks::spawn_blocking(move || -> Result<_, OxenError> {
            let (left_id, right_id) = get_diff_commit_ids(&repo, &compare_id)?;
            // Read only for a diff whose commits are both recorded, the only one served from here.
            let dupes = if left_id.is_some() && right_id.is_some() {
                read_dupes(&repo, &compare_id)?
            } else {
                TabularDiffDupes::empty()
            };
            Ok((left_id, right_id, dupes))
        })
        .await??
    };

    // If commits cache files do not exist or have changed since last hash (via branch name) then return None to recompute
    if cached_left_id.is_none() || cached_right_id.is_none() {
        return Ok(None);
    }

    if compare_entry_1.is_none() || compare_entry_2.is_none() {
        return Ok(None);
    }

    // Checked these above
    let left_entry = compare_entry_1.unwrap();
    let right_entry = compare_entry_2.unwrap();

    // TODO this should be cached
    let version_store = repo.version_store();
    let left_full_df = tabular::maybe_read_version_df(
        repo,
        &version_store,
        &left_entry.hash,
        &left_entry.path,
        &left_entry.commit_id,
        &DFOpts::empty(),
    )
    .await?;
    let right_full_df = tabular::maybe_read_version_df(
        repo,
        &version_store,
        &right_entry.hash,
        &right_entry.path,
        &right_entry.commit_id,
        &DFOpts::empty(),
    )
    .await?;

    let schema_diff = TabularSchemaDiff::from_schemas(
        &Schema::from_polars(left_full_df.schema()),
        &Schema::from_polars(right_full_df.schema()),
    )?;

    let diff_df = tabular::read_df(get_diff_cache_path(repo, compare_id), DFOpts::empty()).await?;

    let schemas = TabularDiffSchemas {
        left: Schema::from_polars(left_full_df.schema()),
        right: Schema::from_polars(right_full_df.schema()),
        diff: Schema::from_polars(diff_df.schema()),
    };

    let row_mods = AddRemoveModifyCounts::from_diff_df(&diff_df)?;

    let tab_diff_summary = TabularDiffSummary {
        schemas,
        modifications: TabularDiffMods {
            row_counts: row_mods,
            col_changes: schema_diff,
        },
        dupes,
    };

    let diff_results = TabularDiff {
        summary: tab_diff_summary,
        // Don't have or need server-updated keys, targets, display on cache hit
        parameters: TabularDiffParameters::empty(),
        contents: diff_df,
        filename1: None,
        filename2: None,
    };

    Ok(Some(DiffResult::Tabular(diff_results)))
}

fn read_dupes(repo: &LocalRepository, compare_id: &str) -> Result<TabularDiffDupes, OxenError> {
    let compare_dir = get_diff_dir(repo, compare_id);
    let dupes_path = compare_dir.join(DUPES_PATH);

    if !dupes_path.exists() {
        return Ok(TabularDiffDupes::empty());
    }

    let dupes: TabularDiffDupes = serde_json::from_str(&std::fs::read_to_string(dupes_path)?)?;

    Ok(dupes)
}

pub use crate::core::v_latest::diff::list_diff_entries;

fn write_diff_df_cache(
    repo: &LocalRepository,
    compare_id: &str,
    mut df: DataFrame,
) -> Result<(), OxenError> {
    let compare_dir = get_diff_dir(repo, compare_id);
    if !compare_dir.exists() {
        util::fs::create_dir_all(&compare_dir)?;
    }

    log::debug!("getting diff cache path");
    let diff_path = get_diff_cache_path(repo, compare_id);
    log::debug!("about to create at path {diff_path:?}");
    tabular::write_df(&mut df, &diff_path)?;
    Ok(())
}

fn get_diff_commit_ids(
    repo: &LocalRepository,
    compare_id: &str,
) -> Result<(Option<String>, Option<String>), OxenError> {
    let compare_dir = get_diff_dir(repo, compare_id);

    if !compare_dir.exists() {
        return Ok((None, None));
    }

    let left_path = compare_dir.join(LEFT_COMPARE_COMMIT);
    let right_path = compare_dir.join(RIGHT_COMPARE_COMMIT);

    // Should exist together or not at all, but recalculate if for some reaosn one not present
    if !left_path.exists() || !right_path.exists() {
        return Ok((None, None));
    }

    let left_id = std::fs::read_to_string(left_path)?;
    let right_id = std::fs::read_to_string(right_path)?;

    Ok((Some(left_id), Some(right_id)))
}
fn write_diff_commit_ids(
    repo: &LocalRepository,
    compare_id: &str,
    left_entry: &Option<CommitEntry>,
    right_entry: &Option<CommitEntry>,
) -> Result<(), OxenError> {
    let compare_dir = get_diff_dir(repo, compare_id);

    let left_path = compare_dir.join(LEFT_COMPARE_COMMIT);
    let right_path = compare_dir.join(RIGHT_COMPARE_COMMIT);

    if let Some(commit_entry) = left_entry {
        let left_id = &commit_entry.commit_id;
        AtomicFile::new(left_path).write(left_id.as_bytes())?;
    }

    if let Some(commit_entry) = right_entry {
        let right_id = &commit_entry.commit_id;
        AtomicFile::new(right_path).write(right_id.as_bytes())?;
    }

    Ok(())
}

// TODO: linear scan is not the most efficient way to do this
pub fn get_add_remove_modify_counts(entries: &[DiffEntry]) -> AddRemoveModifyCounts {
    let mut added = 0;
    let mut removed = 0;
    let mut modified = 0;
    for entry in entries {
        if entry.is_dir {
            continue;
        }

        match DiffEntryStatus::from_str(&entry.status).unwrap() {
            DiffEntryStatus::Added => added += 1,
            DiffEntryStatus::Removed => removed += 1,
            DiffEntryStatus::Modified => modified += 1,
        }
    }
    AddRemoveModifyCounts {
        added,
        removed,
        modified,
    }
}

fn get_diff_cache_path(repo: &LocalRepository, compare_id: &str) -> PathBuf {
    let compare_dir = get_diff_dir(repo, compare_id);
    compare_dir.join("diff.parquet")
}

pub fn get_diff_dir(repo: &LocalRepository, compare_id: &str) -> PathBuf {
    util::fs::oxen_hidden_dir(&repo.path)
        .join(CACHE_DIR)
        .join(COMPARES_DIR)
        .join(compare_id)
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::path::PathBuf;

    use crate::error::OxenError;
    use crate::model::diff::diff_entry_status::DiffEntryStatus;
    use crate::opts::DiffOpts;
    use crate::opts::RmOpts;
    use crate::repositories;
    use crate::test;
    use crate::util;

    use crate::model::Commit;
    use crate::model::diff::{AddRemoveModifyCounts, ChangeType, DiffResult};
    use crate::model::entry::commit_entry::CommitPath;

    // Each case diffs a pair of commits along one history: modify the CSV, add two files, remove
    // the CSV, then add files in new and existing directories.
    #[tokio::test]
    async fn test_list_diff_entries_between_commits() -> Result<(), OxenError> {
        test::run_bounding_box_csv_repo_test_fully_committed_async(|repo| async move {
            let bbox_filename = Path::new("annotations")
                .join("train")
                .join("bounding_box.csv");
            let bbox_file = repo.path.join(&bbox_filename);
            let list_entries = |base: Commit, head: Commit, dir: &'static str| {
                let repo = repo.clone();
                async move {
                    repositories::diffs::list_diff_entries(
                        &repo,
                        &base,
                        &head,
                        PathBuf::from(dir),
                        PathBuf::from(dir),
                        0,
                        10,
                    )
                    .await
                }
            };

            let initial = repositories::commits::head_commit(&repo)?;
            let bbox_file = test::modify_txt_file(
                bbox_file,
                r"
file,label,min_x,min_y,width,height
train/dog_1.jpg,dog,101.5,32.0,385,330
train/dog_2.jpg,dog,7.0,29.5,246,247
train/cat_2.jpg,cat,30.5,44.0,333,396
",
            )?;
            repositories::add(&repo, &bbox_file).await?;
            let modified = repositories::commit(&repo, "Removing a row from train bbox data")?;
            let entries = list_entries(initial, modified.clone(), "").await?.entries;
            assert_eq!(
                3,
                entries.len(),
                "the CSV and both parent dirs are modified"
            );
            for entry in entries.iter() {
                assert_eq!(DiffEntryStatus::Modified.to_string(), entry.status);
            }

            let hello_file = repo.path.join("Hello.txt");
            let world_file = repo.path.join("World.txt");
            test::write_txt_file_to_path(&hello_file, "Hello")?;
            test::write_txt_file_to_path(&world_file, "World")?;
            repositories::add(&repo, &hello_file).await?;
            repositories::add(&repo, &world_file).await?;
            let added = repositories::commit(&repo, "Adding two files")?;
            let entries = list_entries(modified.clone(), added.clone(), "")
                .await?
                .entries;
            assert_eq!(2, entries.len());
            assert_eq!(DiffEntryStatus::Added.to_string(), entries[0].status);
            assert_eq!(DiffEntryStatus::Added.to_string(), entries[1].status);

            util::fs::remove_file(&bbox_file)?;
            repositories::rm(&repo, &RmOpts::from_path(&bbox_filename)).await?;
            let removed = repositories::commit(&repo, "Removing a the training data file")?;
            let diff = list_entries(added.clone(), removed.clone(), "").await?;
            assert_eq!(0, diff.counts.added);
            assert_eq!(1, diff.counts.removed);
            assert_eq!(0, diff.counts.modified);
            let entries = diff.entries;
            // There should be 2 modifications (directories) and 1 removal (file)
            assert_eq!(3, entries.len());
            // Dir is modified because a child was removed
            assert_eq!(entries[0].status, DiffEntryStatus::Modified.to_string());

            // Find the entry named "annotations" and check that it's modified
            let annotations_entry = entries.iter().find(|entry| entry.filename == "annotations");
            assert_eq!(
                annotations_entry.unwrap().status,
                DiffEntryStatus::Modified.to_string()
            );

            // Ensure the filename is correct across operating systems
            let annotations_path = Path::new("annotations").join(Path::new("train"));
            let annotations_filename = annotations_path.to_str().unwrap();

            // Check that "annotations/train" is modified
            let annotations_train_entry = entries
                .iter()
                .find(|entry| entry.filename == annotations_filename);
            assert_eq!(
                annotations_train_entry.unwrap().status,
                DiffEntryStatus::Modified.to_string()
            );

            // Check that "annotations/train/bounding_box.csv" is removed
            let bounding_box_filename = bbox_filename.to_str().unwrap();
            let bounding_box_entry = entries
                .iter()
                .find(|entry| entry.filename == bounding_box_filename);
            assert_eq!(
                bounding_box_entry.unwrap().status,
                DiffEntryStatus::Removed.to_string()
            );

            let entries = list_entries(modified, removed, "").await?.entries;
            let counts = repositories::diffs::get_add_remove_modify_counts(&entries);
            assert_eq!(5, entries.len());
            assert_eq!(2, counts.added);
            assert_eq!(1, counts.removed);

            let new_bbox_file = repo
                .path
                .join("annotations")
                .join("train")
                .join("new_bounding_box.csv");
            let add_dir = PathBuf::from("annotations").join("schmannotations");
            let add_root_dir = PathBuf::from("not_annotations");
            util::fs::create_dir_all(repo.path.join(&add_dir))?;
            util::fs::create_dir_all(repo.path.join(&add_root_dir))?;
            test::write_txt_file_to_path(repo.path.join("READMENOW.md"), "Hello,world")?;
            test::write_txt_file_to_path(&new_bbox_file, "Hello,world")?;
            test::write_txt_file_to_path(
                repo.path.join(add_dir).join("added_file.txt"),
                "Hello,world!!",
            )?;
            test::write_txt_file_to_path(
                repo.path.join(add_root_dir).join("added_file.txt"),
                "Hello,world!!",
            )?;
            repositories::add(&repo, &repo.path).await?;
            let in_dirs = repositories::commit(&repo, "Adding files in new and existing dirs")?;

            // The CSV's removal plus four added files, three of them in directories
            let entries = list_entries(added.clone(), in_dirs.clone(), "")
                .await?
                .entries;
            assert_eq!(9, entries.len());
            assert_eq!(entries[0].status, DiffEntryStatus::Modified.to_string());
            assert_eq!(entries[1].status, DiffEntryStatus::Added.to_string());
            assert_eq!(entries[2].status, DiffEntryStatus::Modified.to_string());
            assert_eq!(entries[3].status, DiffEntryStatus::Added.to_string());
            assert_eq!(entries[4].status, DiffEntryStatus::Added.to_string());
            assert_eq!(entries[5].status, DiffEntryStatus::Added.to_string());
            assert_eq!(entries[6].status, DiffEntryStatus::Removed.to_string());
            assert_eq!(entries[7].status, DiffEntryStatus::Added.to_string());
            assert_eq!(entries[8].status, DiffEntryStatus::Added.to_string());

            // 1. Schmannotations dir added
            // 2. Train dir modified
            let entries = list_entries(added, in_dirs, "annotations").await?.entries;
            assert_eq!(5, entries.len());
            assert_eq!(entries[0].status, DiffEntryStatus::Added.to_string());
            assert_eq!(entries[1].status, DiffEntryStatus::Modified.to_string());
            assert_eq!(entries[2].status, DiffEntryStatus::Added.to_string());
            assert_eq!(entries[3].status, DiffEntryStatus::Removed.to_string());
            assert_eq!(entries[4].status, DiffEntryStatus::Added.to_string());

            Ok(())
        })
        .await
    }

    // Diffing from the merge base (git three-dot base...head) excludes changes
    // that landed on the base branch after the fork. Diffing from the base tip
    // (two-dot) instead reports them as removals.
    #[tokio::test]
    async fn test_diff_entries_three_dot_excludes_base_changes() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let shared = repo.path.join("shared.txt");
            test::write_txt_file_to_path(&shared, "shared")?;
            repositories::add(&repo, &shared).await?;
            let fork = repositories::commit(&repo, "shared")?;

            let main_branch = repositories::branches::current_branch(&repo)?
                .expect("default branch exists after first commit");

            // Feature branch adds its own file.
            repositories::branches::create_checkout(&repo, "feature")?;
            let feature_file = repo.path.join("feature.txt");
            test::write_txt_file_to_path(&feature_file, "feature")?;
            repositories::add(&repo, &feature_file).await?;
            let head = repositories::commit(&repo, "feature")?;

            // Base branch advances past the fork with an unrelated file.
            repositories::checkout(&repo, &main_branch.name).await?;
            let main_side = repo.path.join("main_side.txt");
            test::write_txt_file_to_path(&main_side, "main side")?;
            repositories::add(&repo, &main_side).await?;
            let base = repositories::commit(&repo, "main side")?;

            let merge_base =
                repositories::merge::lowest_common_ancestor_from_commits(&repo, &base, &head)?
                    .expect("base and head share a merge base");
            assert_eq!(merge_base.id, fork.id);

            let two_dot = repositories::diffs::list_diff_entries(
                &repo,
                &base,
                &head,
                PathBuf::from(""),
                PathBuf::from(""),
                0,
                100,
            )
            .await?;
            let three_dot = repositories::diffs::list_diff_entries(
                &repo,
                &merge_base,
                &head,
                PathBuf::from(""),
                PathBuf::from(""),
                0,
                100,
            )
            .await?;

            assert_eq!(
                two_dot.counts.removed, 1,
                "two-dot keeps the base-side file"
            );
            assert_eq!(two_dot.counts.added, 1, "two-dot shows head's file");
            assert_eq!(
                three_dot.counts.removed, 0,
                "three-dot drops the base-side file"
            );
            assert_eq!(
                three_dot.counts.added, 1,
                "three-dot still shows head's file"
            );

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_diff_txt_files() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            let file1 = dir.join("file1.txt");
            let file2 = dir.join("file2.txt");
            println!("file1: {file1:?}");
            println!("file2: {file2:?}");

            util::fs::write_to_path(&file1, "hello\nhi\nhow are you?")?;
            util::fs::write_to_path(&file2, "hello\nhi\nhow are you doing?")?;

            let opts = DiffOpts {
                repo_dir: Some(util::fs::canonicalize(&dir)?),
                path_1: file1,
                path_2: Some(file2),
                keys: vec![],
                targets: vec![],
                revision_1: None,
                revision_2: None,
                output: None,
                page: 0,
                page_size: 10,
            };

            println!("!!!!!!!!!");
            let diff = repositories::diffs::diff(opts).await?;

            match diff.first() {
                Some(DiffResult::Text(result)) => {
                    let lines = &result.lines;
                    println!("!!!!");

                    for line in lines {
                        println!("!!!!");
                        println!("{line:?}");
                    }

                    assert_eq!(lines.len(), 4);

                    // should be 2 unchanged
                    assert_eq!(lines[0].modification, ChangeType::Unchanged);
                    assert_eq!(&lines[0].text, "hello");
                    assert_eq!(lines[1].modification, ChangeType::Unchanged);
                    assert_eq!(&lines[1].text, "hi");
                    // 1 removed
                    assert_eq!(lines[2].modification, ChangeType::Removed);
                    assert_eq!(&lines[2].text, "how are you?");
                    // 1 added
                    assert_eq!(lines[3].modification, ChangeType::Added);
                    assert_eq!(&lines[3].text, "how are you doing?");
                }
                _ => panic!("expected text result"),
            }

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_compare_one_added_one_removed_no_keys_no_targets() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let csv1 = "a,b,c\n1,2,3\n4,5,6\n";
            let csv2 = "a,b,c\n1,2,3\n4,5,2\n";

            let path_1 = PathBuf::from("file1.csv");
            let path_2 = PathBuf::from("file2.csv");

            // Write to file
            tokio::fs::write(repo.path.join(&path_1), csv1).await?;
            tokio::fs::write(repo.path.join(&path_2), csv2).await?;

            repositories::add(&repo, repo.path.clone()).await?;

            let commit = repositories::commit(&repo, "two files")?;

            let c1 = CommitPath {
                commit: Some(commit.clone()),
                path: path_1.clone(),
            };

            let c2 = CommitPath {
                commit: Some(commit.clone()),
                path: path_2.clone(),
            };

            let compare_result =
                repositories::diffs::diff_commits(&repo, c1, c2, vec![], vec![], vec![]).await?;

            match compare_result {
                DiffResult::Tabular(result) => {
                    let df = result.contents;
                    assert_eq!(df.height(), 2);
                    assert_eq!(df.width(), 4); // 3 (inferred) key columns + diff status
                    let counts = AddRemoveModifyCounts::from_diff_df(&df)?;
                    assert_eq!(counts.added, 1);
                    assert_eq!(counts.removed, 1);
                }
                _ => panic!("expected tabular result"),
            }

            Ok(())
        })
        .await
    }
    #[tokio::test]
    async fn test_compare_all_types_with_keys_and_targets() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Keying on "a" and "b" with target "c"
            // Removed: -> 5,6 and 7,8
            // Added: 9,10
            // Modified: 3,4 (1 -> 1234)
            // Unchanged: 1,2 (not included)

            let csv1 = "a,b,c\n1,2,1\n3,4,1\n5,6,1\n7,8,1";
            let csv2 = "a,b,c\n1,2,1\n3,4,1234\n9,10,1";

            let path_1 = PathBuf::from("file1.csv");
            let path_2 = PathBuf::from("file2.csv");

            // Write to file
            tokio::fs::write(repo.path.join(&path_1), csv1).await?;
            tokio::fs::write(repo.path.join(&path_2), csv2).await?;

            repositories::add(&repo, repo.path.clone()).await?;

            let commit = repositories::commit(&repo, "two files")?;

            let c1 = CommitPath {
                commit: Some(commit.clone()),
                path: path_1.clone(),
            };

            let c2 = CommitPath {
                commit: Some(commit.clone()),
                path: path_2.clone(),
            };

            let compare_result = repositories::diffs::diff_commits(
                &repo,
                c1,
                c2,
                vec!["a".to_string(), "b".to_string()],
                vec!["c".to_string()],
                vec![],
            )
            .await?;

            match compare_result {
                DiffResult::Tabular(result) => {
                    let df = result.contents;
                    assert_eq!(df.height(), 4);
                    assert_eq!(df.width(), 5); // 2 key columns, 1 target column * 2 views each, and diff status
                    let counts = AddRemoveModifyCounts::from_diff_df(&df)?;
                    assert_eq!(counts.added, 1);
                    assert_eq!(counts.removed, 2);
                    assert_eq!(counts.modified, 1);
                }
                _ => panic!("expected tabular result"),
            }

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_compare_all_types_with_keys_and_same_targets() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // If all the targets are 1 - aka, using targets but none are unchanged, we want to make sure that
            // the column namings of .left and .right are consistently handled

            let csv1 = "a,b,c\n1,2,1\n3,4,1\n5,6,1\n7,8,1";
            let csv2 = "a,b,c\n1,2,1\n3,4,1\n9,10,1";

            let path_1 = PathBuf::from("file1.csv");
            let path_2 = PathBuf::from("file2.csv");

            // Write to file
            tokio::fs::write(repo.path.join(&path_1), csv1).await?;
            tokio::fs::write(repo.path.join(&path_2), csv2).await?;

            repositories::add(&repo, repo.path.clone()).await?;

            let commit = repositories::commit(&repo, "two files")?;

            let c1 = CommitPath {
                commit: Some(commit.clone()),
                path: path_1.clone(),
            };

            let c2 = CommitPath {
                commit: Some(commit.clone()),
                path: path_2.clone(),
            };

            let compare_result = repositories::diffs::diff_commits(
                &repo,
                c1,
                c2,
                vec!["a".to_string(), "b".to_string()],
                vec!["c".to_string()],
                vec![],
            )
            .await?;

            match compare_result {
                DiffResult::Tabular(result) => {
                    let df = result.contents;
                    assert_eq!(df.height(), 3);
                    assert_eq!(df.width(), 5); // 2 key columns, 1 target column * 2 views each, and diff status
                    let counts = AddRemoveModifyCounts::from_diff_df(&df)?;
                    assert_eq!(counts.added, 1);
                    assert_eq!(counts.removed, 2);
                    assert_eq!(counts.modified, 0);
                }
                _ => panic!("expected tabular result"),
            }

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_compare_same_files_with_targets() -> Result<(), OxenError> {
        if std::env::consts::OS == "windows" {
            return Ok(());
        }
        test::run_empty_local_repo_test_async(|repo| async move {
            let csv1 = "a,b,c,d\n1,2,3,4\n4,5,6,7\n";
            let csv2 = "a,b,c,d\n1,2,3,4\n4,5,6,7\n";

            let path_1 = PathBuf::from("file1.csv");
            let path_2 = PathBuf::from("file2.csv");

            // Write to file
            tokio::fs::write(repo.path.join(&path_1), csv1).await?;
            tokio::fs::write(repo.path.join(&path_2), csv2).await?;

            repositories::add(&repo, repo.path.clone()).await?;

            let commit = repositories::commit(&repo, "two files")?;

            let c1 = CommitPath {
                commit: Some(commit.clone()),
                path: path_1.clone(),
            };

            let c2 = CommitPath {
                commit: Some(commit.clone()),
                path: path_2.clone(),
            };

            let compare_result = repositories::diffs::diff_commits(
                &repo,
                c1,
                c2,
                vec!["a".to_string(), "b".to_string()],
                vec!["c".to_string(), "d".to_string()],
                vec![],
            )
            .await?;

            // Should return empty df
            match compare_result {
                DiffResult::Tabular(result) => {
                    let df = result.contents;
                    assert_eq!(df.height(), 0);
                    assert_eq!(df.width(), 7); // 2 key columns, 2 targets * 2(right+left) + diff status
                    let counts = AddRemoveModifyCounts::from_diff_df(&df)?;
                    assert_eq!(counts.added, 0);
                    assert_eq!(counts.removed, 0);
                    assert_eq!(counts.modified, 0);
                }
                _ => panic!("expected tabular result"),
            }

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn compare_no_keys_no_targets_added_column() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let csv1 = "a,b,c,d\n1,2,3,4\n4,5,6,7\n8,7,6,5";
            let csv2 = "a,b,c,d,e\n1,2,3,4,5\n4,5,6,7,8\n9,8,7,6,5";
            // 2 modified (added row) 1 added 1 removed

            let path_1 = PathBuf::from("file1.csv");
            let path_2 = PathBuf::from("file2.csv");

            // Write to file
            tokio::fs::write(repo.path.join(&path_1), csv1).await?;
            tokio::fs::write(repo.path.join(&path_2), csv2).await?;

            repositories::add(&repo, repo.path.clone()).await?;

            let commit = repositories::commit(&repo, "two files")?;

            let c1 = CommitPath {
                commit: Some(commit.clone()),
                path: path_1.clone(),
            };

            let c2 = CommitPath {
                commit: Some(commit.clone()),
                path: path_2.clone(),
            };

            let compare_result =
                repositories::diffs::diff_commits(&repo, c1, c2, vec![], vec![], vec![]).await?;

            // Should return empty df
            match compare_result {
                DiffResult::Tabular(result) => {
                    let df = result.contents;
                    assert_eq!(df.height(), 4);
                    let counts = AddRemoveModifyCounts::from_diff_df(&df)?;
                    assert_eq!(counts.added, 1);
                    assert_eq!(counts.removed, 1);
                    assert_eq!(counts.modified, 2);
                }
                _ => panic!("expected tabular result"),
            }

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_compare_keys_no_targets_implies_modified() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // We'll key on a, b, and c.
            // D will then be an implicit target bc it's a shared column
            // (1 added, 1 removed, 1 modified)
            let csv1 = "a,b,c,d\n1,2,3,4\n4,5,6,7\n0,0,0,0\n";
            let csv2 = "a,b,c,d\n1,2,3,4\n4,5,6,8\n1,1,1,1\n";

            let path_1 = PathBuf::from("file1.csv");
            let path_2 = PathBuf::from("file2.csv");

            // Write to file
            tokio::fs::write(repo.path.join(&path_1), csv1).await?;
            tokio::fs::write(repo.path.join(&path_2), csv2).await?;

            repositories::add(&repo, repo.path.clone()).await?;

            let commit = repositories::commit(&repo, "two files")?;

            let c1 = CommitPath {
                commit: Some(commit.clone()),
                path: path_1.clone(),
            };

            let c2 = CommitPath {
                commit: Some(commit.clone()),
                path: path_2.clone(),
            };

            let compare_result = repositories::diffs::diff_commits(
                &repo,
                c1,
                c2,
                vec!["a".to_string(), "b".to_string(), "c".to_string()],
                vec![],
                vec![],
            )
            .await?;

            // Should return empty df
            match compare_result {
                DiffResult::Tabular(result) => {
                    let df = result.contents;
                    assert_eq!(df.height(), 3);
                    let counts = AddRemoveModifyCounts::from_diff_df(&df)?;
                    assert_eq!(counts.added, 1);
                    assert_eq!(counts.removed, 1);
                    assert_eq!(counts.modified, 1);
                }
                _ => panic!("expected tabular result"),
            }

            Ok(())
        })
        .await
    }

    // The compare route's single-file diff and `oxen diff` between commits read the same versions,
    // so one history checks both: a line diff under the limits, then a version over the line limit
    // and one over the byte limit, each of which gets no line diff.
    #[tokio::test]
    async fn test_text_diff_of_a_version_over_its_limits() -> Result<(), OxenError> {
        use crate::constants::{MAX_TEXT_DIFF_BYTES, MAX_TEXT_DIFF_LINES};
        use crate::model::diff::generic_diff::GenericDiff;
        use crate::model::{LocalRepository, diff::TextDiff};
        use crate::opts::DFOpts;

        async fn commit_text(
            repo: &LocalRepository,
            path: &Path,
            text: &str,
        ) -> Result<Commit, OxenError> {
            let full_path = repo.path.join(path);
            util::fs::write_to_path(&full_path, text)?;
            repositories::add(repo, &full_path).await?;
            repositories::commit(repo, "edit")
        }

        async fn compare(
            repo: &LocalRepository,
            path: &Path,
            base: &Commit,
            head: &Commit,
        ) -> Result<Option<TextDiff>, OxenError> {
            let base_entry = repositories::entries::get_file(repo, base, path)?;
            let head_entry = repositories::entries::get_file(repo, head, path)?;
            let entry = repositories::diffs::diff_entries(
                repo,
                path,
                base_entry,
                base,
                head_entry,
                head,
                DFOpts::empty(),
            )
            .await?;
            Ok(match entry.diff {
                Some(GenericDiff::TextDiff(diff)) => Some(diff),
                Some(other) => panic!("expected a text diff, got {other:?}"),
                None => None,
            })
        }

        test::run_empty_local_repo_test_async(|repo| async move {
            let path = Path::new("notes.txt");
            let first = commit_text(&repo, path, "first\nsecond\n").await?;
            let edited = commit_text(&repo, path, "first\nchanged\n").await?;
            let many_lines =
                commit_text(&repo, path, &"x\n".repeat(MAX_TEXT_DIFF_LINES + 1)).await?;
            let many_bytes =
                commit_text(&repo, path, &"y".repeat(MAX_TEXT_DIFF_BYTES as usize + 1)).await?;

            let diff = compare(&repo, path, &first, &edited)
                .await?
                .expect("versions under the limits get a line diff");
            let changed: Vec<_> = diff
                .lines
                .iter()
                .filter(|line| line.modification != ChangeType::Unchanged)
                .map(|line| (line.modification, line.text.as_str()))
                .collect();
            assert_eq!(
                changed,
                vec![
                    (ChangeType::Removed, "second"),
                    (ChangeType::Added, "changed")
                ]
            );

            // The CLI and the Python package diff two revisions through `diff`.
            let oxen_diff = |path: &Path, base: &Commit, head: &Commit| {
                repositories::diffs::diff(DiffOpts {
                    repo_dir: Some(repo.path.clone()),
                    path_1: path.to_path_buf(),
                    revision_1: Some(base.id.clone()),
                    revision_2: Some(head.id.clone()),
                    ..DiffOpts::default()
                })
            };
            let result = oxen_diff(path, &first, &edited).await?;
            assert!(
                matches!(result.as_slice(), [DiffResult::Text(_)]),
                "oxen diff of a file under the limits gets its line diff, got {result:?}"
            );

            for (head, limit) in [(&many_lines, "lines"), (&many_bytes, "bytes")] {
                assert!(
                    compare(&repo, path, &edited, head).await?.is_none(),
                    "a version over the {limit} limit gets no line diff"
                );
                let result = oxen_diff(path, &edited, head).await;
                assert!(
                    matches!(result, Err(OxenError::TextDiffTooLarge(_))),
                    "oxen diff of the file refuses a version over the {limit} limit, got {result:?}"
                );
                let result = oxen_diff(Path::new(""), &edited, head).await?;
                assert!(
                    result.is_empty(),
                    "oxen diff of the repository leaves out a version over the {limit} limit, got \
                     {result:?}"
                );
            }

            // Every other error a file's diff fails with reaches the caller too.
            let image = Path::new("photo.jpeg");
            util::fs::copy(test::test_img_file(), repo.path.join(image))?;
            repositories::add(&repo, &repo.path.join(image)).await?;
            let with_image = repositories::commit(&repo, "add an image")?;
            let result = oxen_diff(image, &many_bytes, &with_image).await;
            assert!(
                matches!(result, Err(OxenError::InvalidFileType(_))),
                "oxen diff of a file it cannot compare refuses it, got {result:?}"
            );

            Ok(())
        })
        .await
    }
}
