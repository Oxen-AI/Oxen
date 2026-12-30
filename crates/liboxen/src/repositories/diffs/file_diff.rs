//! Comparing one file with another, or with nothing, wherever each one's content is.

use std::path::PathBuf;
use std::sync::Arc;

use polars::prelude::DataFrame;
use tokio::try_join;

use super::{diff_dfs, utf8_diff, validate_required_fields};
use crate::constants::{MAX_TEXT_DIFF_BYTES, MAX_TEXT_DIFF_LINES};
use crate::core::df::tabular;
use crate::error::OxenError;
use crate::model::diff::tabular_diff::TabularDiffParameters;
use crate::model::diff::{DiffResult, TabularDiff, TextDiff, UndiffableFiles, UndiffableReason};
use crate::model::merkle_tree::node::FileNode;
use crate::model::{EntryDataType, LocalRepository, MerkleHash, Schema};
use crate::opts::DFOpts;
use crate::storage::version_store::VersionStore;
use crate::tasks;
use crate::util;

const BOTH_SIDES_MISSING: &str = "Could not find one or both of the files to compare";

/// One of the two files a diff compares, with the path to report it under.
#[derive(Debug)]
pub struct DiffSide {
    path: PathBuf,
    content: SideContent,
}

/// Where a [`DiffSide`]'s content is.
#[derive(Debug)]
enum SideContent {
    /// The version file of a committed or staged file.
    Version {
        node: Box<FileNode>,
        store: Arc<dyn VersionStore>,
    },
    /// The file on disk at this path.
    WorkingCopy(PathBuf),
}

impl DiffSide {
    /// The version file of `node`, a file committed or staged in `repo`.
    pub fn version(repo: &LocalRepository, path: PathBuf, node: FileNode) -> DiffSide {
        DiffSide {
            path,
            content: SideContent::Version {
                node: Box::new(node),
                store: repo.version_store(),
            },
        }
    }

    /// The file on disk at `location`.
    pub(super) fn working_copy(path: PathBuf, location: PathBuf) -> DiffSide {
        DiffSide {
            path,
            content: SideContent::WorkingCopy(location),
        }
    }

    pub(crate) fn name(&self) -> String {
        self.path.to_string_lossy().to_string()
    }

    async fn data_type(&self) -> Result<EntryDataType, OxenError> {
        match &self.content {
            // `add` records a tabular file that does not parse, such as an empty CSV, as binary.
            SideContent::Version { node, .. }
                if *node.data_type() == EntryDataType::Binary
                    && node.mime_type().starts_with("text/") =>
            {
                Ok(EntryDataType::Tabular)
            }
            SideContent::Version { node, .. } => Ok(node.data_type().clone()),
            SideContent::WorkingCopy(location) => {
                let location = location.clone();
                tasks::spawn_blocking(move || {
                    if util::fs::metadata(&location)?.is_dir() {
                        return Err(OxenError::NotAFile(location.into()));
                    }
                    Ok(util::fs::file_data_type(&location))
                })
                .await?
            }
        }
    }

    /// The size in bytes of what [`DiffSide::read`] returns, which a version file's node may not
    /// match.
    async fn size(&self) -> Result<u64, OxenError> {
        match &self.content {
            SideContent::Version { node, store } => {
                store.get_version_size(&node.hash().to_string()).await
            }
            SideContent::WorkingCopy(location) => {
                let location = location.clone();
                tasks::spawn_blocking(move || Ok(util::fs::metadata(&location)?.len())).await?
            }
        }
    }

    async fn read(&self) -> Result<Vec<u8>, OxenError> {
        match &self.content {
            SideContent::Version { node, store } => {
                store.get_version(&node.hash().to_string()).await
            }
            SideContent::WorkingCopy(location) => {
                let location = location.clone();
                tasks::spawn_blocking(move || {
                    std::fs::read(&location)
                        .map_err(|err| OxenError::file_read_error(&location, err))
                })
                .await?
            }
        }
    }

    /// The whole data frame, for a tabular file.
    pub(crate) async fn read_table(&self) -> Result<DataFrame, OxenError> {
        match &self.content {
            SideContent::Version { node, store } => {
                tabular::read_version_df(
                    store,
                    *node.hash(),
                    node.num_bytes(),
                    node.extension(),
                    &DFOpts::empty(),
                )
                .await
            }
            SideContent::WorkingCopy(location) => tabular::read_df(location, DFOpts::empty()).await,
        }
    }

    async fn content_hash(&self) -> Result<MerkleHash, OxenError> {
        match &self.content {
            SideContent::Version { node, .. } => Ok(*node.hash()),
            SideContent::WorkingCopy(location) => {
                let location = location.clone();
                tasks::spawn_blocking(move || {
                    util::hasher::u128_hash_file_contents(&location).map(MerkleHash::new)
                })
                .await?
            }
        }
    }

    async fn has_same_content(&self, other: &DiffSide) -> Result<bool, OxenError> {
        if let (SideContent::Version { node, .. }, SideContent::Version { node: other, .. }) =
            (&self.content, &other.content)
        {
            return Ok(node.hash() == other.hash());
        }
        // Hashing reads a whole working copy, so rule out files of different sizes first.
        Ok(self.size().await? == other.size().await?
            && self.content_hash().await? == other.content_hash().await?)
    }
}

/// Compares two files, either of which may be missing (an added or removed file). Two tabular files
/// get a diff of their rows by `parameters`, and any others a line diff. So do tabular files whose
/// rows cannot be compared, unless `parameters` picks the columns, when that is an error.
///
/// Files with no such diff come back as [`DiffResult::Undiffable`] when their content differs, and
/// as `None` when it is the same.
pub(crate) async fn diff_files(
    left: Option<&DiffSide>,
    right: Option<&DiffSide>,
    parameters: TabularDiffParameters,
) -> Result<Option<DiffResult>, OxenError> {
    let mut data_types = Vec::new();
    for side in [left, right].into_iter().flatten() {
        data_types.push(side.data_type().await?);
    }
    if data_types.is_empty() {
        return Err(OxenError::basic_str(BOTH_SIDES_MISSING));
    }

    if data_types.iter().all(|it| *it == EntryDataType::Tabular) {
        let picks_columns = !parameters.keys.is_empty() || !parameters.targets.is_empty();
        match diff_tables(left, right, parameters).await {
            Ok(diff) => return Ok(Some(DiffResult::Tabular(diff))),
            Err(err) if picks_columns => return Err(err),
            // Usually content that does not parse, or tables with no column in common
            Err(err) => tracing::warn!(
                oxen.file_path = left.or(right).map(DiffSide::name),
                exception.message = ?err,
                "Could not compare two files' rows, so comparing their lines"
            ),
        }
    }

    let reason = if data_types
        .iter()
        .all(|it| matches!(it, EntryDataType::Text | EntryDataType::Tabular))
    {
        match diff_lines(left, right).await? {
            Ok(diff) => return Ok(Some(DiffResult::Text(diff))),
            Err(reason) => reason,
        }
    } else {
        UndiffableReason::Binary
    };

    if let (Some(left), Some(right)) = (left, right)
        && left.has_same_content(right).await?
    {
        return Ok(None);
    }
    Ok(Some(DiffResult::Undiffable(UndiffableFiles {
        filename1: left.map(DiffSide::name),
        filename2: right.map(DiffSide::name),
        reason,
    })))
}

/// Diffs the rows of two tabular files, either of which may be missing. A missing one has the other
/// one's columns and no rows.
pub async fn diff_tables(
    left: Option<&DiffSide>,
    right: Option<&DiffSide>,
    parameters: TabularDiffParameters,
) -> Result<TabularDiff, OxenError> {
    let (df_1, df_2) = match (left, right) {
        (Some(left), Some(right)) => try_join!(left.read_table(), right.read_table())?,
        (Some(left), None) => {
            let df_1 = left.read_table().await?;
            let df_2 = df_1.clear();
            (df_1, df_2)
        }
        (None, Some(right)) => {
            let df_2 = right.read_table().await?;
            (df_2.clear(), df_2)
        }
        (None, None) => return Err(OxenError::basic_str(BOTH_SIDES_MISSING)),
    };
    validate_required_fields(
        Schema::from_polars(df_1.schema()),
        Schema::from_polars(df_2.schema()),
        &parameters,
    )?;

    let mut diff = diff_dfs(df_1, df_2, parameters).await?;
    diff.filename1 = left.map(DiffSide::name);
    diff.filename2 = right.map(DiffSide::name);
    Ok(diff)
}

/// Diffs the lines of two files, either of which may be missing, or says why they have no line diff.
async fn diff_lines(
    left: Option<&DiffSide>,
    right: Option<&DiffSide>,
) -> Result<Result<TextDiff, UndiffableReason>, OxenError> {
    // Check both sizes before reading either.
    for side in [left, right].into_iter().flatten() {
        if side.size().await? > MAX_TEXT_DIFF_BYTES {
            return Ok(Err(UndiffableReason::TooLarge));
        }
    }
    let content_1 = match left {
        Some(side) => Some(side.read().await?),
        None => None,
    };
    let content_2 = match right {
        Some(side) => Some(side.read().await?),
        None => None,
    };
    let path_1 = left.map(|side| side.path.clone());
    let path_2 = right.map(|side| side.path.clone());

    tasks::spawn_blocking(move || {
        let (Ok(text_1), Ok(text_2)) = (
            content_1.map(String::from_utf8).transpose(),
            content_2.map(String::from_utf8).transpose(),
        ) else {
            return Ok(Err(UndiffableReason::Binary));
        };
        if [&text_1, &text_2]
            .into_iter()
            .flatten()
            .any(|text| text.lines().count() > MAX_TEXT_DIFF_LINES)
        {
            return Ok(Err(UndiffableReason::TooLarge));
        }
        utf8_diff::diff(text_1, path_1, text_2, path_2).map(Ok)
    })
    .await?
}
