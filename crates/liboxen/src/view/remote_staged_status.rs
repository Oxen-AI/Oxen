use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::{
    model::{
        EntryDataType, MetadataEntry, StagedData, StagedEntry, StagedEntryStatus,
        SummarizedStagedDirStats,
    },
    util,
};

use super::{PaginatedDirEntries, Pagination, StatusMessage, entries::EMetadataEntry};

// TODO: Removed dirs
#[derive(Deserialize, Serialize, Debug, ToSchema)]
pub struct RemoteStagedStatus {
    pub added_dirs: SummarizedStagedDirStats,
    pub added_files: PaginatedDirEntries,
    pub modified_files: PaginatedDirEntries,
    pub removed_files: PaginatedDirEntries,
}

#[derive(Deserialize, Serialize, Debug, ToSchema)]
pub struct RemoteStagedStatusResponse {
    #[serde(flatten)]
    pub status: StatusMessage,
    pub staged: RemoteStagedStatus,
}

/// A workspace's staged files by path alone. Every field here is also in the full listing of staged
/// files, with the same name, place, and value, so a client that reads only these fields can read
/// either.
#[derive(Serialize, Debug, ToSchema)]
pub struct StagedPaths {
    added_files: PaginatedStagedPaths,
    modified_files: PaginatedStagedPaths,
    removed_files: PaginatedStagedPaths,
}

#[derive(Serialize, Debug, ToSchema)]
struct PaginatedStagedPaths {
    entries: Vec<StagedPath>,
    #[serde(flatten)]
    pagination: Pagination,
}

#[derive(Serialize, Debug, ToSchema)]
struct StagedPath {
    /// The file's path in the repository
    #[schema(example = "images/train/dog_1.jpg")]
    filename: String,
}

#[derive(Serialize, Debug, ToSchema)]
pub struct StagedPathsResponse {
    #[serde(flatten)]
    pub status: StatusMessage,
    pub staged: StagedPaths,
}

impl StagedPaths {
    /// Lists the same files, in the same order and with the same totals, as
    /// [`RemoteStagedStatus::from_staged`] does for the same page.
    pub fn from_staged(staged: &StagedData, page_num: usize, page_size: usize) -> StagedPaths {
        let list = |status| {
            let (page, pagination) = page_with_status(staged, status, page_num, page_size);
            PaginatedStagedPaths {
                entries: page
                    .into_iter()
                    .map(|(path, _)| StagedPath {
                        filename: path.to_string_lossy().to_string(),
                    })
                    .collect(),
                pagination,
            }
        };

        StagedPaths {
            added_files: list(StagedEntryStatus::Added),
            modified_files: list(StagedEntryStatus::Modified),
            removed_files: list(StagedEntryStatus::Removed),
        }
    }
}

impl RemoteStagedStatus {
    pub fn from_staged(
        staged: &StagedData,
        page_num: usize,
        page_size: usize,
    ) -> RemoteStagedStatus {
        let list = |status| {
            let (page, pagination) = page_with_status(staged, status, page_num, page_size);
            PaginatedDirEntries {
                dir: None,
                entries: page
                    .into_iter()
                    .map(|(path, entry)| EMetadataEntry::MetadataEntry(metadata_entry(path, entry)))
                    .collect(),
                page_number: pagination.page_number,
                page_size: pagination.page_size,
                total_pages: pagination.total_pages,
                total_entries: pagination.total_entries,
                metadata: None,
                resource: None,
            }
        };

        RemoteStagedStatus {
            added_dirs: staged.staged_dirs.to_owned(),
            added_files: list(StagedEntryStatus::Added),
            modified_files: list(StagedEntryStatus::Modified),
            removed_files: list(StagedEntryStatus::Removed),
        }
    }
}

/// A page of `staged`'s files whose entry carries `status`, in path order, so a page holds the same
/// files for every `StagedData` read from the same staged files.
fn page_with_status(
    staged: &StagedData,
    status: StagedEntryStatus,
    page_num: usize,
    page_size: usize,
) -> (Vec<(&PathBuf, &StagedEntry)>, Pagination) {
    // The staged files are in a hash map, whose order differs from one `StagedData` to the next.
    let mut files: Vec<_> = staged.files_with_status(status).collect();
    files.sort_unstable_by_key(|(path, _)| *path);
    util::paginate(files, page_num, page_size)
}

/// The entry listing `path`, a file staged with `entry`, from what its staged node records.
fn metadata_entry(path: &Path, entry: &StagedEntry) -> MetadataEntry {
    let (size, data_type, mime_type) = match &entry.content {
        Some(content) => (
            content.num_bytes,
            content.data_type.clone(),
            content.mime_type.clone(),
        ),
        None => (
            0,
            EntryDataType::Binary,
            String::from("application/octet-stream"),
        ),
    };
    MetadataEntry {
        filename: path.to_string_lossy().to_string(),
        hash: "".to_string(),
        is_dir: false,
        size,
        latest_commit: None,
        data_type,
        mime_type,
        // From the path, since a move to another extension keeps the source's node (ENG-3664)
        extension: util::fs::file_extension(path),
        // not committed so does not have a resource or meta data computed
        resource: None,
        metadata: None,
        is_queryable: None,
        children: None,
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{RemoteStagedStatus, StagedPaths};
    use crate::model::{StagedData, StagedEntry, StagedEntryStatus};
    use crate::view::entries::EMetadataEntry;

    /// Pages of staged files, each read from its own `StagedData` as each request reads one, list
    /// the staged paths in path order, and a listing by path alone pages through the same paths.
    #[test]
    fn test_staged_files_page_in_path_order() {
        let paths_in = |list: &str, count: usize| -> Vec<PathBuf> {
            (0..count)
                .map(|i| PathBuf::from(format!("{list}_{i:02}.txt")))
                .collect()
        };
        let added = paths_in("added", 11);
        let modified = paths_in("modified", 5);
        let removed = paths_in("removed", 2);
        let staged = || {
            let mut staged = StagedData::empty();
            for (status, paths) in [
                (StagedEntryStatus::Added, &added),
                (StagedEntryStatus::Modified, &modified),
                (StagedEntryStatus::Removed, &removed),
            ] {
                for path in paths {
                    let entry = StagedEntry::empty_status(status.clone());
                    staged.staged_files.insert(path.clone(), entry);
                }
            }
            staged
        };

        for page in 1..=3 {
            let full = RemoteStagedStatus::from_staged(&staged(), page, 4);
            let by_path = StagedPaths::from_staged(&staged(), page, 4);
            for (paths, total_pages, full, by_path) in [
                (&added, 3, full.added_files, by_path.added_files),
                (&modified, 2, full.modified_files, by_path.modified_files),
                (&removed, 1, full.removed_files, by_path.removed_files),
            ] {
                let expected: Vec<PathBuf> =
                    paths.iter().skip((page - 1) * 4).take(4).cloned().collect();
                let listed: Vec<PathBuf> = full
                    .entries
                    .into_iter()
                    .map(|entry| match entry {
                        EMetadataEntry::MetadataEntry(entry) => PathBuf::from(entry.filename),
                        other => {
                            panic!("a staged file should be a metadata entry, got {other:?}")
                        }
                    })
                    .collect();
                assert_eq!(
                    listed, expected,
                    "page {page} should hold the next paths in order"
                );
                let listed: Vec<PathBuf> = by_path
                    .entries
                    .into_iter()
                    .map(|entry| PathBuf::from(entry.filename))
                    .collect();
                assert_eq!(
                    listed, expected,
                    "page {page} by path alone should hold the same paths in order"
                );

                let totals = (page, 4, total_pages, paths.len());
                assert_eq!(
                    (
                        full.page_number,
                        full.page_size,
                        full.total_pages,
                        full.total_entries
                    ),
                    totals
                );
                let by_path = by_path.pagination;
                assert_eq!(
                    (
                        by_path.page_number,
                        by_path.page_size,
                        by_path.total_pages,
                        by_path.total_entries
                    ),
                    totals,
                    "page {page} by path alone should carry the same totals"
                );
            }
        }
    }
}
