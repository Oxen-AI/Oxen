use std::path::Path;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::{
    model::{
        LocalRepository, MetadataEntry, StagedData, StagedEntryStatus, SummarizedStagedDirStats,
    },
    util,
};

use super::{PaginatedDirEntries, StatusMessage, entries::EMetadataEntry};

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

impl RemoteStagedStatus {
    pub fn from_staged(
        repo: &LocalRepository,
        staged: &StagedData,
        page_num: usize,
        page_size: usize,
    ) -> RemoteStagedStatus {
        let page_with_status = |status| {
            // In path order, so a page lists the same paths on every request: the staged files
            // are in a hash map, whose order differs from one `StagedData` to the next.
            let mut paths: Vec<_> = staged.paths_with_status(status).collect();
            paths.sort();
            let (page, pagination) = util::paginate(paths, page_num, page_size);
            PaginatedDirEntries {
                dir: None,
                entries: page
                    .into_iter()
                    .map(|path| EMetadataEntry::MetadataEntry(metadata_entry(repo, path)))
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
            added_files: page_with_status(StagedEntryStatus::Added),
            modified_files: page_with_status(StagedEntryStatus::Modified),
            removed_files: page_with_status(StagedEntryStatus::Removed),
        }
    }
}

/// The entry listing `path`, a file staged in `repo`, read from its working copy.
fn metadata_entry(repo: &LocalRepository, path: &Path) -> MetadataEntry {
    let full_path = repo.path.join(path);
    let len = match util::fs::metadata(&full_path) {
        Ok(m) => m.len(),
        Err(_) => 0,
    };
    MetadataEntry {
        filename: path.to_string_lossy().to_string(),
        hash: "".to_string(),
        is_dir: false,
        size: len,
        latest_commit: None,
        data_type: util::fs::file_data_type(&full_path),
        mime_type: util::fs::file_mime_type(&full_path),
        extension: util::fs::file_extension(&full_path),
        // not committed so does not have a resource or meta data computed
        resource: None,
        metadata: None,
        is_queryable: None,
        children: None,
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::RemoteStagedStatus;
    use crate::config::RepositoryConfig;
    use crate::error::OxenError;
    use crate::model::{LocalRepository, StagedData, StagedEntry, StagedEntryStatus};
    use crate::test;
    use crate::view::entries::EMetadataEntry;

    /// Pages of staged files, each read from its own `StagedData` as each request reads one, list
    /// the staged paths in path order.
    #[test]
    fn test_staged_files_page_in_path_order() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir: &Path| {
            let repo = LocalRepository::new(dir, RepositoryConfig::default())?;
            let paths: Vec<PathBuf> = (0..11)
                .map(|i| PathBuf::from(format!("file_{i:02}.txt")))
                .collect();
            let staged = || {
                let mut staged = StagedData::empty();
                for path in &paths {
                    let entry = StagedEntry::empty_status(StagedEntryStatus::Added);
                    staged.staged_files.insert(path.clone(), entry);
                }
                staged
            };

            for (page, expected) in (1..).zip(paths.chunks(4)) {
                let added = RemoteStagedStatus::from_staged(&repo, &staged(), page, 4).added_files;
                assert_eq!((added.total_entries, added.total_pages), (11, 3));
                let listed: Vec<PathBuf> = added
                    .entries
                    .into_iter()
                    .map(|entry| match entry {
                        EMetadataEntry::MetadataEntry(entry) => PathBuf::from(entry.filename),
                        other => panic!("a staged file should be a metadata entry, got {other:?}"),
                    })
                    .collect();
                assert_eq!(
                    listed, expected,
                    "page {page} should hold the next paths in order"
                );
            }
            Ok(())
        })
    }
}
