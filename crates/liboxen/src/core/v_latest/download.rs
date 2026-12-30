use crate::config::RepositoryConfig;
use crate::core::progress::pull_progress::PullProgress;
use crate::core::v_latest::fetch;
use crate::error::OxenError;
use crate::model::LocalRepository;
use crate::model::MetadataEntry;
use crate::model::RemoteRepository;
use crate::model::merkle_tree::node::MerkleTreeNode;
use crate::{api, repositories};
use std::path::Path;
use std::sync::Arc;

pub async fn download_dir(
    remote_repo: &RemoteRepository,
    entry: &MetadataEntry,
    remote_path: impl AsRef<Path>,
    local_path: impl AsRef<Path>,
) -> Result<(), OxenError> {
    let remote_path = remote_path.as_ref();
    let local_path = local_path.as_ref();
    log::debug!("downloading dir {remote_path:?}");
    // Initialize temp repo to download node into
    // TODO: Where should this repo be?
    let tmp_repo = LocalRepository::new(local_path, RepositoryConfig::default())?;

    // Find and download dir node and its children from remote repo
    let commit_id = &entry.latest_commit.as_ref().unwrap().id;
    let dir_node = api::client::tree::download_tree_from_path(
        &tmp_repo,
        remote_repo,
        commit_id,
        remote_path.to_string_lossy(),
        true,
    )
    .await?;

    download_files(remote_repo, &dir_node, remote_path, &tmp_repo.path).await
}

pub async fn download_dir_entries(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    entry: &MetadataEntry,
    remote_path: impl AsRef<Path>,
    local_path: impl AsRef<Path>,
) -> Result<(), OxenError> {
    let remote_path = remote_path.as_ref();
    let local_path = local_path.as_ref();
    log::debug!("downloading dir {remote_path:?}");

    // Get tree from local repos
    let commit = &entry.latest_commit.as_ref().unwrap();
    let Some(dir_node) =
        repositories::tree::get_dir_with_children_recursive(local_repo, commit, remote_path, None)?
    else {
        log::warn!("Dir node not found for path {local_path:?}");
        return Ok(());
    };

    download_files(remote_repo, &dir_node, remote_path, &local_repo.path).await
}

/// Download every file under `dir_node`, the directory at `remote_path`, to its path under `dst`,
/// and fail if the server has no version file for any of them.
async fn download_files(
    remote_repo: &RemoteRepository,
    dir_node: &MerkleTreeNode,
    remote_path: &Path,
    dst: &Path,
) -> Result<(), OxenError> {
    let entries = fetch::file_entries(dir_node, remote_path);
    let pull_progress = Arc::new(PullProgress::new());
    let downloaded =
        fetch::download_entries_to_working_dir(remote_repo, entries, dst, &pull_progress).await;
    pull_progress.finish();
    downloaded
}
