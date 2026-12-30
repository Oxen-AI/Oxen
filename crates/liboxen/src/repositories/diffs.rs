//! # oxen diff
//!
//! Compare two files to find changes between them.
//!
//! ## Usage
//!
//! ```shell
//! oxen diff <file_1> <file_2> [options]
//! ```

use crate::constants::{CACHE_DIR, COMPARES_DIR};
use crate::core::merge::entry_merge_conflict_reader::EntryMergeConflictReader;
use crate::core::staged::get_staged_db_manager;
use crate::model::merkle_tree::node::StagedMerkleTreeNode;
use crate::tasks;

use crate::core::df::tabular;
use crate::error::OxenError;
use crate::model::diff::diff_entry_status::DiffEntryStatus;
use crate::model::diff::tabular_diff::{TabularDiff, TabularDiffParameters};

use crate::model::parsed_resource::ParsedResourceView;
use crate::model::staged_data::StagedDataOpts;
use crate::model::{Commit, DataFrameDiff, DiffEntry, LocalRepository, Schema};
use crate::view::Pagination;
use crate::{constants, repositories, util};

use polars::prelude::DataFrame;
use polars::prelude::IntoLazy;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use crate::model::diff::AddRemoveModifyCounts;
use crate::model::diff::DiffResult;
use crate::model::diff::diff_entries_counts::DiffEntriesCounts;
use crate::model::diff::schema_diff::SchemaDiff;

use crate::opts::{DFOpts, DiffOpts};

mod file_diff;
mod join_diff;
mod utf8_diff;

pub(crate) use file_diff::diff_files;
pub use file_diff::{DiffSide, diff_tables};

const TARGETS_HASH_COL: &str = "_targets_hash";
const KEYS_HASH_COL: &str = "_keys_hash";

pub async fn diff(opts: DiffOpts) -> Result<Vec<DiffResult>, OxenError> {
    log::debug!(
        "Starting diff function with keys: {:?} and targets: {:?}",
        opts.keys,
        opts.targets
    );

    log::debug!("opts: {opts:?}");
    let parameters = TabularDiffParameters {
        keys: opts.keys.clone(),
        targets: opts.targets.clone(),
        ..Default::default()
    };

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

            return diff_files_on_disk(path_1, path_2, parameters).await;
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
            diff_revs(&repo, rev_1, &opts.path_1, rev_2, path_2, &opts, parameters).await
        }

        // Compare same path with two revisions
        (None, Some(rev_1), Some(rev_2)) => {
            diff_revs(
                &repo,
                rev_1,
                &opts.path_1,
                rev_2,
                &opts.path_1,
                &opts,
                parameters,
            )
            .await
        }

        // Compare rev_1 with current changes.
        // (Some(path_2), Some(rev_1), None) => {

        //     // diff_uncommitted(&repo, rev_1, &opts.path_1.clone(), path_2, &opts)
        // }

        // Compare rev_1, or without it what is staged and else HEAD, with current changes
        (None, rev_1, None) => {
            diff_uncommitted(&repo, rev_1.as_deref(), &opts.path_1, parameters).await
        }

        (Some(path_2), None, None) => {
            // Direct file comparison mode

            diff_files_on_disk(opts.path_1, path_2.clone(), parameters).await
        }

        _ => Err(OxenError::basic_str(
            "Single file comparison mode not supported",
        )),
    }
}

/// Diff each file under `path_1` whose working copy has changes against `rev_1`'s version of it.
/// Without `rev_1`, a file is diffed against the version staged for it, or HEAD's where none is,
/// as `git diff` compares the working tree with the index.
async fn diff_uncommitted(
    repo: &LocalRepository,
    rev_1: Option<&str>,
    path_1: &Path,
    parameters: TabularDiffParameters,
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
                    let node_1 = match (staged_node, &commit_1) {
                        (Some(node), _) => Some(node),
                        (None, Some(commit_1)) => {
                            repositories::entries::get_file(&repo, commit_1, &file)?
                        }
                        (None, None) => None,
                    };
                    Ok((file, node_1))
                })
                .collect()
        })
        .await??
    };

    let mut diff_result = Vec::new();
    for (file, node_1) in baselines {
        log::debug!("file: {file:?}, node_1: {node_1:?}");
        let baseline = node_1.map(|node| DiffSide::version(repo, file.clone(), node));
        let location = repo.path.join(&file);
        let working_copy = DiffSide::working_copy(file, location);
        diff_result
            .extend(diff_files(baseline.as_ref(), Some(&working_copy), parameters.clone()).await?);
    }

    Ok(diff_result)
}

/// Diffs a path between two revisions. A path that is a file in either commit gets that file's
/// diff or the error it fails with. A directory gets a diff for each changed file under it, leaving
/// out any file whose diff fails.
async fn diff_revs(
    repo: &LocalRepository,
    rev_1: &str,
    path_1: &Path,
    rev_2: &str,
    path_2: &Path,
    opts: &DiffOpts,
    parameters: TabularDiffParameters,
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
        let result = diff_commits(repo, &commit_1, path_1, &commit_2, path_2, parameters).await?;
        return Ok(result.into_iter().collect());
    }

    let dir_diff = diff_path(repo, &commit_1, &commit_2, path_1, path_2, opts).await?;
    log::debug!(
        "Directory structural diff found {} entries",
        dir_diff.entries.len()
    );

    let mut content_diffs = vec![];

    for entry in dir_diff.entries {
        log::debug!("entry: {entry:#?}");
        if entry.is_dir {
            continue;
        }

        let (entry_path_1, entry_path_2) = match (entry.base_resource, entry.head_resource) {
            (Some(base_res), Some(head_res)) => (base_res.path, head_res.path),
            (Some(res), None) | (None, Some(res)) => (res.path.clone(), res.path),
            (None, None) => continue,
        };
        match diff_commits(
            repo,
            &commit_1,
            &entry_path_1,
            &commit_2,
            &entry_path_2,
            parameters.clone(),
        )
        .await
        {
            Ok(result) => content_diffs.extend(result),
            Err(err) => tracing::warn!(
                oxen.file_path = %entry_path_1.display(),
                exception.message = ?err,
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

/// Diffs the file at `path_1` in `commit_1` with the one at `path_2` in `commit_2`, or during a
/// merge with conflicts, in the commit being merged.
async fn diff_commits(
    repo: &LocalRepository,
    commit_1: &Commit,
    path_1: &Path,
    commit_2: &Commit,
    path_2: &Path,
    parameters: TabularDiffParameters,
) -> Result<Option<DiffResult>, OxenError> {
    let (node_1, node_2) = {
        let repo = repo.clone();
        let (commit_1, path_1) = (commit_1.clone(), path_1.to_path_buf());
        let (commit_2, path_2) = (commit_2.clone(), path_2.to_path_buf());
        tasks::spawn_blocking(move || -> Result<_, OxenError> {
            let merger = EntryMergeConflictReader::new(&repo)?;
            let commit_2 = if merger.has_conflicts()? {
                merger.get_conflict_commit()?.unwrap_or(commit_2)
            } else {
                commit_2
            };
            Ok((
                repositories::entries::get_file(&repo, &commit_1, &path_1)?,
                repositories::entries::get_file(&repo, &commit_2, &path_2)?,
            ))
        })
        .await??
    };
    let left = node_1.map(|node| DiffSide::version(repo, path_1.to_path_buf(), node));
    let right = node_2.map(|node| DiffSide::version(repo, path_2.to_path_buf(), node));
    diff_files(left.as_ref(), right.as_ref(), parameters).await
}

/// Diffs a directory between two commits, returning a summary of changes.
async fn diff_path(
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

/// Diffs two files on disk, which need no repository.
async fn diff_files_on_disk(
    path_1: PathBuf,
    path_2: PathBuf,
    parameters: TabularDiffParameters,
) -> Result<Vec<DiffResult>, OxenError> {
    let left = DiffSide::working_copy(path_1.clone(), path_1);
    let right = DiffSide::working_copy(path_2.clone(), path_2);
    let result = diff_files(Some(&left), Some(&right), parameters).await?;
    Ok(result.into_iter().collect())
}

fn validate_required_fields(
    schema_1: Schema,
    schema_2: Schema,
    parameters: &TabularDiffParameters,
) -> Result<(), OxenError> {
    // Keys must be in both dfs
    if !schema_1.has_field_names(&parameters.keys) {
        return Err(OxenError::incompatible_schemas(schema_1.clone()));
    };

    if !schema_2.has_field_names(&parameters.keys) {
        return Err(OxenError::incompatible_schemas(schema_2));
    };

    // Targets must be in either df
    for target in &parameters.targets {
        if !schema_1.has_field_name(target) && !schema_2.has_field_name(target) {
            return Err(OxenError::incompatible_schemas(schema_1));
        }
    }

    Ok(())
}

async fn diff_dfs(
    df_1: DataFrame,
    df_2: DataFrame,
    parameters: TabularDiffParameters,
) -> Result<TabularDiff, OxenError> {
    tasks::spawn_blocking(move || {
        let schema_diff = get_schema_diff(&df_1, &df_2);

        let (keys, targets) =
            get_keys_targets_smart_defaults(parameters.keys, parameters.targets, &schema_diff)?;
        let display = get_display_smart_defaults(&keys, &targets, parameters.display, &schema_diff);

        log::debug!("df_1 is {df_1:?}");
        log::debug!("df_2 is {df_2:?}");

        let (df_1, df_2) = hash_dfs(df_1, df_2, &keys, &targets)?;

        join_diff::diff(&df_1, &df_2, schema_diff, &keys, &targets, &display)
    })
    .await?
}

/// The columns each data frame has and the other lacks, and the ones both have, each in the order
/// its data frame has them.
fn get_schema_diff(df1: &DataFrame, df2: &DataFrame) -> SchemaDiff {
    let (added_cols, unchanged_cols) = split_by_membership(df2, df1);
    let (removed_cols, _) = split_by_membership(df1, df2);
    SchemaDiff {
        added_cols,
        removed_cols,
        unchanged_cols,
    }
}

/// The names of `df`'s columns that `other` lacks, and of those it has.
fn split_by_membership(df: &DataFrame, other: &DataFrame) -> (Vec<String>, Vec<String>) {
    let (shared, missing) = df
        .get_column_names()
        .into_iter()
        .map(|name| name.to_string())
        .partition(|name| other.schema().contains(name));
    (missing, shared)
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

/// Record the rows of `diff` under `compare_id`, off the async worker.
pub async fn cache_tabular_diff(
    repo: &LocalRepository,
    compare_id: &str,
    diff: &TabularDiff,
) -> Result<(), OxenError> {
    let diff_path = get_diff_cache_path(repo, compare_id);
    // A data frame's columns are reference counted, so this clone copies no rows.
    let mut contents = diff.contents.clone();
    tasks::spawn_blocking(move || tabular::write_df(&mut contents, &diff_path)).await?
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

pub use crate::core::v_latest::diff::list_diff_entries;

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

/// The file holding the rows of the diff cached under `compare_id`.
pub fn get_diff_cache_path(repo: &LocalRepository, compare_id: &str) -> PathBuf {
    get_diff_dir(repo, compare_id).join("diff.parquet")
}

fn get_diff_dir(repo: &LocalRepository, compare_id: &str) -> PathBuf {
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

    use super::diff_commits;
    use crate::model::Commit;
    use crate::model::diff::tabular_diff::TabularDiffParameters;
    use crate::model::diff::{AddRemoveModifyCounts, ChangeType, DiffResult, UndiffableReason};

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

            let compare_result = diff_commits(
                &repo,
                &commit,
                &path_1,
                &commit,
                &path_2,
                TabularDiffParameters::default(),
            )
            .await?;

            match compare_result {
                Some(DiffResult::Tabular(result)) => {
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

            let compare_result = diff_commits(
                &repo,
                &commit,
                &path_1,
                &commit,
                &path_2,
                TabularDiffParameters {
                    keys: vec!["a".to_string(), "b".to_string()],
                    targets: vec!["c".to_string()],
                    display: vec![],
                },
            )
            .await?;

            match compare_result {
                Some(DiffResult::Tabular(result)) => {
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

            let compare_result = diff_commits(
                &repo,
                &commit,
                &path_1,
                &commit,
                &path_2,
                TabularDiffParameters {
                    keys: vec!["a".to_string(), "b".to_string()],
                    targets: vec!["c".to_string()],
                    display: vec![],
                },
            )
            .await?;

            match compare_result {
                Some(DiffResult::Tabular(result)) => {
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

            let compare_result = diff_commits(
                &repo,
                &commit,
                &path_1,
                &commit,
                &path_2,
                TabularDiffParameters {
                    keys: vec!["a".to_string(), "b".to_string()],
                    targets: vec!["c".to_string(), "d".to_string()],
                    display: vec![],
                },
            )
            .await?;

            // Should return empty df
            match compare_result {
                Some(DiffResult::Tabular(result)) => {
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

            let compare_result = diff_commits(
                &repo,
                &commit,
                &path_1,
                &commit,
                &path_2,
                TabularDiffParameters::default(),
            )
            .await?;

            // Should return only the rows that differ
            match compare_result {
                Some(DiffResult::Tabular(result)) => {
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

            let compare_result = diff_commits(
                &repo,
                &commit,
                &path_1,
                &commit,
                &path_2,
                TabularDiffParameters {
                    keys: vec!["a".to_string(), "b".to_string(), "c".to_string()],
                    targets: vec![],
                    display: vec![],
                },
            )
            .await?;

            // Should return only the rows that differ
            match compare_result {
                Some(DiffResult::Tabular(result)) => {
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

    // The compare route's single-file diff and every form of `oxen diff` compare a file the same
    // way, so one history checks them all: a line diff under the limits, a file over the line limit
    // and one over the byte limit, an image, and a CSV that is added and then removed.
    #[tokio::test]
    async fn test_every_form_of_diff_compares_a_file_the_same_way() -> Result<(), OxenError> {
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
            let oxen_diff_by_keys = |path: &Path, base: &Commit, head: &Commit, keys: &[String]| {
                repositories::diffs::diff(DiffOpts {
                    repo_dir: Some(repo.path.clone()),
                    path_1: path.to_path_buf(),
                    keys: keys.to_vec(),
                    revision_1: Some(base.id.clone()),
                    revision_2: Some(head.id.clone()),
                    ..Default::default()
                })
            };
            let oxen_diff = |path: &Path, base: &Commit, head: &Commit| {
                oxen_diff_by_keys(path, base, head, &[])
            };
            let result = oxen_diff(path, &first, &edited).await?;
            assert!(
                matches!(result.as_slice(), [DiffResult::Text(_)]),
                "oxen diff of a file under the limits gets its line diff, got {result:?}"
            );

            let undiffable = |result: &[DiffResult]| match result {
                [DiffResult::Undiffable(files)] => files.clone(),
                other => panic!("expected one undiffable file, got {other:?}"),
            };
            for (head, limit) in [(&many_lines, "lines"), (&many_bytes, "bytes")] {
                assert!(
                    compare(&repo, path, &edited, head).await?.is_none(),
                    "a version over the {limit} limit gets no line diff"
                );
                for path in [path, Path::new("")] {
                    let files = undiffable(&oxen_diff(path, &edited, head).await?);
                    assert_eq!(
                        files.reason,
                        UndiffableReason::TooLarge,
                        "{limit}, {path:?}"
                    );
                    assert_eq!(files.filename1.as_deref(), Some("notes.txt"));
                    assert_eq!(files.filename2.as_deref(), Some("notes.txt"));
                }
            }

            // An image, added in a commit, unchanged, then edited in the working tree
            let image = &Path::new("photos").join("photo.jpeg");
            let image_path = repo.path.join(image);
            util::fs::create_dir_all(repo.path.join("photos"))?;
            util::fs::copy(test::test_img_file(), &image_path)?;
            repositories::add(&repo, &image_path).await?;
            let with_image = repositories::commit(&repo, "add an image")?;
            for path in [image.as_path(), Path::new("")] {
                let files = undiffable(&oxen_diff(path, &many_bytes, &with_image).await?);
                assert_eq!(
                    files.to_string(),
                    format!("Binary files /dev/null and {} differ", image.display())
                );
            }
            let result = oxen_diff(image, &with_image, &with_image).await?;
            assert!(result.is_empty(), "the image is the same, got {result:?}");

            let working_tree_diff = |path: &Path, keys: &[String]| {
                repositories::diffs::diff(DiffOpts {
                    repo_dir: Some(repo.path.clone()),
                    path_1: path.to_path_buf(),
                    keys: keys.to_vec(),
                    ..Default::default()
                })
            };
            util::fs::copy(test::test_img_file_with_name("cat_1.jpg"), &image_path)?;
            util::fs::write_to_path(
                repo.path.join(path),
                "z".repeat(MAX_TEXT_DIFF_BYTES as usize + 1),
            )?;
            let results = working_tree_diff(Path::new(""), &[]).await?;
            assert_eq!(
                results.len(),
                2,
                "one result per changed file, got {results:?}"
            );
            for (path, reason) in [
                (path, UndiffableReason::TooLarge),
                (image, UndiffableReason::Binary),
            ] {
                let files = undiffable(&working_tree_diff(path, &[]).await?);
                assert_eq!(files.reason, reason, "{path:?}");
                assert_eq!(files.filename1.as_deref(), path.to_str());
                assert_eq!(files.filename2.as_deref(), path.to_str());
            }

            // Text that stops being UTF-8 past the sample that its data type comes from
            let log = Path::new("log.txt");
            commit_text(&repo, log, "z").await?;
            let mut late_binary = vec![b'z'; 5000];
            late_binary.push(0xff);
            util::fs::write(repo.path.join(log), &late_binary)?;
            let files = undiffable(&working_tree_diff(log, &[]).await?);
            assert_eq!(files.reason, UndiffableReason::Binary);

            // Two files on disk, one an image, and then the image with itself
            let two_files = |path_2: &Path| {
                repositories::diffs::diff(DiffOpts {
                    repo_dir: Some(repo.path.clone()),
                    path_1: image_path.clone(),
                    path_2: Some(path_2.to_path_buf()),
                    ..Default::default()
                })
            };
            let files = undiffable(&two_files(&repo.path.join(path)).await?);
            assert_eq!(files.reason, UndiffableReason::Binary);
            assert!(two_files(&image_path).await?.is_empty());
            let result = two_files(&repo.path).await;
            assert!(
                matches!(result, Err(OxenError::NotAFile(_))),
                "a directory is no file to compare, got {result:?}"
            );

            // A CSV added, edited, and then removed, whose rows' first column is empty in one row
            let csv = Path::new("table.csv");
            let with_csv = commit_text(&repo, csv, "a,b\n,1\nx,2\n").await?;
            let edited_csv = commit_text(&repo, csv, "a,b\n,3\nx,2\n").await?;
            repositories::rm(&repo, &RmOpts::from_path(csv)).await?;
            let without_csv = repositories::commit(&repo, "remove the CSV")?;
            let name = Some("table.csv");
            let by_a = ["a".to_string()];
            // Counts of added, removed, and modified rows
            for (base, head, names, keys, counts) in [
                (&with_image, &with_csv, (None, name), &[][..], (2, 0, 0)),
                (&with_image, &with_csv, (None, name), &by_a[..], (2, 0, 0)),
                (&with_csv, &edited_csv, (name, name), &[][..], (1, 1, 0)),
                (&with_csv, &edited_csv, (name, name), &by_a[..], (0, 0, 1)),
                (&edited_csv, &without_csv, (name, None), &[][..], (0, 2, 0)),
                (
                    &edited_csv,
                    &without_csv,
                    (name, None),
                    &by_a[..],
                    (0, 2, 0),
                ),
                (&with_csv, &with_csv, (name, name), &[][..], (0, 0, 0)),
                (&with_csv, &with_csv, (name, name), &by_a[..], (0, 0, 0)),
            ] {
                let results = oxen_diff_by_keys(csv, base, head, keys).await?;
                let [DiffResult::Tabular(diff)] = results.as_slice() else {
                    panic!("expected one tabular diff, got {results:?}");
                };
                assert_eq!(
                    (diff.filename1.as_deref(), diff.filename2.as_deref()),
                    names
                );
                let rows = &diff.summary.modifications.row_counts;
                assert_eq!(
                    (rows.added, rows.removed, rows.modified),
                    counts,
                    "{names:?} with keys {keys:?}"
                );
                assert!(diff.summary.modifications.col_changes.added.is_empty());
                assert!(diff.summary.modifications.col_changes.removed.is_empty());
            }

            // Tables whose rows cannot be compared: one that shares no column with its other
            // version, and one that was empty, and so not a table, when it was first committed
            for (path, before, after) in [
                ("renamed_column.csv", "a\n1\n", "b\n1\n"),
                ("once_empty.csv", "", "a,b\n1,2\n"),
            ] {
                let path = Path::new(path);
                let before = commit_text(&repo, path, before).await?;
                let after = commit_text(&repo, path, after).await?;
                for diffed in [path, Path::new("")] {
                    let results = oxen_diff(diffed, &before, &after).await?;
                    assert!(
                        matches!(results.as_slice(), [DiffResult::Text(_)]),
                        "{path:?} diffed through {diffed:?} gets a line diff, got {results:?}"
                    );
                }
            }
            // A CSV that was once empty, by keys and then grown past what a line diff reads
            let once_empty = Path::new("grown.csv");
            let empty = commit_text(&repo, once_empty, "").await?;
            let filled = commit_text(&repo, once_empty, "a,b\n1,2\n").await?;
            let result = oxen_diff_by_keys(once_empty, &empty, &filled, &by_a).await;
            assert!(result.is_err(), "an empty CSV has no keys, got {result:?}");
            let rows = "1,2\n".repeat(MAX_TEXT_DIFF_LINES + 1);
            let grown = commit_text(&repo, once_empty, &format!("a,b\n{rows}")).await?;
            let files = undiffable(&oxen_diff(once_empty, &empty, &grown).await?);
            assert_eq!(files.reason, UndiffableReason::TooLarge);

            let jsonl = Path::new("rows.jsonl");
            commit_text(&repo, jsonl, "{\"a\":1}\n").await?;
            util::fs::write_to_path(repo.path.join(jsonl), "{\"a\":1}\n{\"a\":")?;
            let results = working_tree_diff(jsonl, &[]).await?;
            assert!(
                matches!(results.as_slice(), [DiffResult::Text(_)]),
                "a table that does not parse gets a line diff, got {results:?}"
            );
            let result = working_tree_diff(jsonl, &by_a).await;
            assert!(result.is_err(), "its rows have no keys, got {result:?}");

            Ok(())
        })
        .await
    }
}
