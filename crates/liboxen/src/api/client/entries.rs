use crate::api::client;
use crate::config::UserConfig;
use crate::constants::{DEFAULT_BRANCH_NAME, max_retries, stream_segment_size};
use crate::error::OxenError;
use crate::model::{
    EntryDataType, LocalRepository, MerkleHash, MetadataEntry, NewCommitBody, RemoteRepository,
};
use crate::opts::UploadOpts;
use crate::repositories;
use crate::storage::VersionStore;
use crate::tasks;
use crate::util;
use crate::util::fs::AtomicFile;
use crate::view::OxenResponse;
use crate::view::entries::{EMetadataEntry, PaginatedMetadataEntriesResponse};
use crate::view::http::ERROR_VERSION_BLOB_MISSING;
use crate::{api, constants};

use bytes::Bytes;
use futures_util::{StreamExt, stream};
use reqwest::{Response, StatusCode};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tokio_util::io::StreamReader;

/// Returns the metadata given a file path
pub async fn get_entry(
    remote_repo: &RemoteRepository,
    remote_path: impl AsRef<Path>,
    revision: impl AsRef<str>,
) -> Result<Option<EMetadataEntry>, OxenError> {
    let remote_path = remote_path.as_ref();

    let Some(response) =
        api::client::metadata::get_file(remote_repo, &revision, &remote_path).await?
    else {
        return Ok(None);
    };
    Ok(Some(response.entry))
}

pub async fn list_entries_with_type(
    remote_repo: &RemoteRepository,
    path: impl AsRef<Path>,
    revision: impl AsRef<str>,
    data_type: &EntryDataType,
) -> Result<Vec<MetadataEntry>, OxenError> {
    let path = path.as_ref().to_string_lossy();
    let revision = revision.as_ref();
    let uri = if path.is_empty() || path == "/" {
        format!("/{data_type}/{revision}")
    } else {
        format!("/{data_type}/{revision}/{path}")
    };
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    let client = client::new_for_url(&url)?;
    let response = client.get(&url).send().await?;
    let body = client::parse_json_body(&url, response).await?;
    let paginated_response: PaginatedMetadataEntriesResponse = serde_json::from_str(&body)?;
    Ok(paginated_response.entries.entries)
}

pub async fn upload_entries(
    remote_repo: &RemoteRepository,
    opts: &UploadOpts,
) -> Result<(), OxenError> {
    if opts.paths.is_empty() {
        return Err(OxenError::basic_str("No files to upload"));
    }

    // Filter down to only files
    let mut file_paths: Vec<PathBuf> = Vec::new();
    for path in &opts.paths {
        if path.is_dir() {
            eprintln!("Directory upload not yet supported: {path:?}");
            continue;
        }

        file_paths.push(path.to_owned());
    }

    let branch_name = if let Some(branch) = &opts.branch {
        api::client::branches::create_from_branch(remote_repo, branch, DEFAULT_BRANCH_NAME).await?;
        branch.to_owned()
    } else {
        DEFAULT_BRANCH_NAME.to_string()
    };

    log::debug!("Uploading to {branch_name}");

    // The server may assign its own id instead of this one.
    let proposed_id = uuid::Uuid::new_v4().to_string();
    let workspace = api::client::workspaces::create(remote_repo, &branch_name, proposed_id).await?;

    api::client::workspaces::files::add(
        remote_repo,
        &workspace.id,
        &opts.dst.to_string_lossy(),
        file_paths,
        &None,
    )
    .await?;

    log::debug!("Committing on {branch_name}");

    // Commit the data
    let user = UserConfig::get()?.to_user();
    let commit = NewCommitBody {
        message: opts.message.clone(),
        author: user.name,
        email: user.email,
    };
    let commit =
        api::client::workspaces::commit(remote_repo, &branch_name, &workspace.id, &commit).await?;

    println!("Commit {} done.", commit.id);

    Ok(())
}

/// Pings the remote server first to see if the entry exists
/// and get the size before downloading
pub async fn download_entry(
    remote_repo: &RemoteRepository,
    remote_path: impl AsRef<Path>,
    local_path: impl AsRef<Path>,
    revision: impl AsRef<str>,
) -> Result<(), OxenError> {
    let remote_path = remote_path.as_ref();
    let download_path = util::fs::remove_leading_slash(remote_path);

    let entry = get_entry(remote_repo, download_path.clone(), &revision).await?;

    let entry = match entry {
        Some(EMetadataEntry::MetadataEntry(entry)) => entry,
        Some(EMetadataEntry::WorkspaceMetadataEntry(_entry)) => {
            return Err(OxenError::basic_str(
                "Workspace entries are not supported for download",
            ));
        }
        None => {
            return Err(OxenError::path_does_not_exist(download_path));
        }
    };

    let remote_file_name = download_path.file_name();
    let mut local_path = local_path.as_ref().to_path_buf();

    // Following the similar logic as cp or scp

    // * if the dst parent is a file, we error because cannot copy to a file subdirectory
    if let Some(parent) = local_path.parent() {
        if parent.is_file() {
            return Err(OxenError::basic_str(format!(
                "{parent:?} is not a directory"
            )));
        }

        // * if the dst parent does not exist, we error because cannot copy a directory to a non-existent location
        if !parent.exists() && parent != Path::new("") {
            return Err(OxenError::basic_str(format!("{parent:?} does not exist")));
        }
    }

    // * if the dst is a directory, and it exists, then we download the file to the dst
    // given by the dst + the file name
    if local_path.is_dir()
        && local_path.exists()
        && let Some(file_name) = &remote_file_name
    {
        // Only append if the remote entry is a file
        if !entry.is_dir {
            local_path = local_path.join(file_name);
        }
    }

    if entry.is_dir {
        repositories::download::download_dir(remote_repo, &entry, download_path, &local_path).await
    } else {
        download_file(remote_repo, &entry, download_path, local_path, revision).await
    }
}

/// Get entry status in batch and download them to a specific local repo
pub async fn download_entries_to_repo(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    paths_to_download: &[(PathBuf, PathBuf)],
    revision: impl AsRef<str>,
) -> Result<(), OxenError> {
    let revision = revision.as_ref();
    for (local_path, remote_path) in paths_to_download.iter() {
        // TODO: Refactor to get the entries for all paths in one API call
        let entry = get_entry(remote_repo, remote_path, &revision).await?;
        let entry = match entry {
            Some(EMetadataEntry::MetadataEntry(entry)) => entry,
            Some(EMetadataEntry::WorkspaceMetadataEntry(_entry)) => {
                return Err(OxenError::basic_str(
                    "Workspace entries are not supported for download",
                ));
            }
            None => {
                return Err(OxenError::path_does_not_exist(remote_path));
            }
        };

        // * if the dst parent is a file, we error because cannot copy to a file subdirectory
        if let Some(parent) = local_path.parent() {
            if parent.is_file() {
                return Err(OxenError::basic_str(format!(
                    "{parent:?} is not a directory"
                )));
            }

            if !parent.exists() && parent != Path::new("") {
                util::fs::create_dir_all(parent)?;
            }
        }

        if entry.is_dir {
            repositories::download::download_dir_to_repo(
                local_repo,
                remote_repo,
                &entry,
                &remote_path,
                &local_path,
            )
            .await?
        } else {
            // Download file contents to working directory
            download_file(remote_repo, &entry, &remote_path, &local_path, revision).await?;

            // Save contents to version store
            let version_store = local_repo.version_store();

            let file_bytes = tokio::fs::read(local_path).await?;
            let hash = util::hasher::hash_buffer(&file_bytes);
            let size = file_bytes.len() as u64;
            let cursor = std::io::Cursor::new(file_bytes);
            version_store
                .store_version_from_reader(&hash, Box::new(cursor), size)
                .await?;
        }
    }

    Ok(())
}

pub async fn download_file(
    remote_repo: &RemoteRepository,
    entry: &MetadataEntry,
    remote_path: impl AsRef<Path>,
    local_path: impl AsRef<Path>,
    revision: impl AsRef<str>,
) -> Result<(), OxenError> {
    let expected_hash: MerkleHash = entry.hash.parse()?;
    if entry.size > stream_segment_size() {
        let remote_path = remote_path.as_ref();
        download_large_file(
            remote_repo,
            remote_path,
            revision.as_ref(),
            entry.size,
            expected_hash,
            ChunkStore::for_path(local_path.as_ref(), remote_path)?,
        )
        .await
    } else {
        download_small_entry(
            remote_repo,
            remote_path,
            local_path,
            revision,
            expected_hash,
        )
        .await
    }
}

pub async fn download_small_entry(
    remote_repo: &RemoteRepository,
    remote_path: impl AsRef<Path>,
    dest: impl AsRef<Path>,
    revision: impl AsRef<str>,
    expected_hash: MerkleHash,
) -> Result<(), OxenError> {
    let path = remote_path.as_ref().to_string_lossy();
    let revision = revision.as_ref();
    let uri = format!("/file/{revision}/{path}");
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;
    let client = client::new_for_url(&url)?;
    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|_| OxenError::resource_not_found(&url))?;

    let status = response.status();
    match status {
        StatusCode::OK => {
            let dest = dest.as_ref();
            if let Some(parent) = dest.parent() {
                util::fs::create_dir_all(parent)?;
            }

            // Adapt the response's `bytes_stream` to an `AsyncRead`, then stream into the
            // verify-before-commit atomic-write helper. It hashes in-passing and skips the
            // rename if the digest doesn't match `expected_hash`, so on either a SIGTERM
            // mid-stream or a content mismatch, `dest` is never created — only an
            // `AtomicTempFile` scratch sibling that drops cleanly.
            let stream = response
                .bytes_stream()
                .map(|result| result.map_err(std::io::Error::other));
            let mut reader = StreamReader::new(stream);

            AtomicFile::new(dest)
                .with_hash(expected_hash)
                .stream_async(&mut reader)
                .await?;
            Ok(())
        }
        _ => Err(refused_download(url, response, expected_hash, remote_path.as_ref()).await),
    }
}

/// Why the server's answer to a request at `url` for the file at `remote_path`, whose version file
/// `hash` gives, is not the file: [`OxenError::VersionFilesMissingOnServer`] when it has no version
/// file for it.
async fn refused_download(
    url: String,
    response: Response,
    hash: MerkleHash,
    remote_path: &Path,
) -> OxenError {
    let status = response.status();
    match status {
        StatusCode::NOT_FOUND => return OxenError::path_does_not_exist(remote_path),
        StatusCode::UNAUTHORIZED => return OxenError::must_supply_valid_api_key(),
        _ => {}
    }
    let answer = match response.text().await {
        Ok(body) => serde_json::from_str::<OxenResponse>(&body),
        Err(err) => return err.into(),
    };
    match answer {
        Ok(answer) if answer.error_type() == Some(ERROR_VERSION_BLOB_MISSING) => {
            OxenError::VersionFilesMissingOnServer {
                files: vec![(hash.to_string(), remote_path.to_path_buf())],
            }
        }
        Ok(answer) => OxenError::HttpStatusError {
            url,
            status,
            message: answer.full_err_msg(),
        },
        Err(_) => OxenError::HttpDeserializeError { url, status },
    }
}

/// Where [`download_large_file`] keeps a file's chunks until every one of them has arrived, and
/// puts the file they make.
pub(crate) enum ChunkStore {
    /// A local version store, which joins them under the file's hash.
    VersionStore(Arc<dyn VersionStore>),
    /// `chunks_dir`, from which they are joined into the file at `path`.
    Directory { chunks_dir: PathBuf, path: PathBuf },
}

impl ChunkStore {
    /// Keep the chunks of the file at `remote_path` in a temp directory of their own, and put the
    /// file at `path`.
    pub(crate) fn for_path(path: &Path, remote_path: &Path) -> Result<Self, OxenError> {
        let name = util::hasher::hash_str(format!("{remote_path:?}_{path:?}"));
        Ok(Self::Directory {
            chunks_dir: util::fs::oxen_tmp_dir()?.join("tmp").join(name),
            path: path.to_path_buf(),
        })
    }

    /// Keep the chunk at byte `offset` of the file `hash` gives.
    async fn store(&self, hash: MerkleHash, offset: u64, data: Bytes) -> Result<(), OxenError> {
        match self {
            Self::VersionStore(version_store) => {
                version_store
                    .store_version_chunk(&hash.to_string(), offset, data)
                    .await
            }
            Self::Directory { chunks_dir, .. } => {
                let chunk = AtomicFile::new(chunks_dir.join(offset.to_string()));
                tasks::spawn_blocking(move || chunk.write(&data)).await?
            }
        }
    }

    /// Join the chunks at `offsets` into the file `hash` gives, checked against it.
    async fn join(self, hash: MerkleHash, offsets: Vec<u64>) -> Result<(), OxenError> {
        match self {
            Self::VersionStore(version_store) => {
                version_store
                    .combine_version_chunks(&hash.to_string())
                    .await
            }
            Self::Directory { chunks_dir, path } => {
                tasks::spawn_blocking(move || {
                    let chunk_paths: Vec<PathBuf> = offsets
                        .iter()
                        .map(|offset| chunks_dir.join(offset.to_string()))
                        .collect();
                    AtomicFile::new(&path)
                        .with_hash(hash)
                        .stream_from_paths(&chunk_paths)?;
                    // The file is in place and every chunk handle closed, so this removes nothing
                    // still in use
                    util::fs::remove_dir_all(&chunks_dir)
                })
                .await?
            }
        }
    }

    /// Remove the chunks kept so far, except from a version store, which keeps its own.
    async fn discard(self) {
        if let Self::Directory { chunks_dir, .. } = self {
            let removed = tasks::spawn_blocking(move || util::fs::remove_dir_all(chunks_dir)).await;
            if let Err(err) | Ok(Err(err)) = removed.map_err(OxenError::from) {
                tracing::warn!(
                    exception.message = %err,
                    "Could not remove the chunks of a file that failed to download"
                );
            }
        }
    }
}

/// Download the `num_bytes`-byte file at `remote_path` in `revision`, whose version file `hash`
/// gives, in chunks requested in parallel and kept in `store`, which puts the file in place. Fails
/// with [`OxenError::VersionFilesMissingOnServer`] if the server has no version file for it.
#[tracing::instrument(skip_all)]
pub(crate) async fn download_large_file(
    remote_repo: &RemoteRepository,
    remote_path: &Path,
    revision: &str,
    num_bytes: u64,
    hash: MerkleHash,
    store: ChunkStore,
) -> Result<(), OxenError> {
    let download = ChunkedDownload {
        remote_repo,
        remote_path,
        revision,
        hash,
        store,
    };
    let chunk_size = stream_segment_size();
    let offsets: Vec<u64> = (0..num_bytes.div_ceil(chunk_size))
        .map(|i| i * chunk_size)
        .collect();
    let Some((&first, rest)) = offsets.split_first() else {
        return Err(OxenError::basic_str("No chunks to download"));
    };
    let chunk = |offset: u64| download.chunk(offset, chunk_size.min(num_bytes - offset));

    // The first chunk on its own, so a file the server cannot serve fails before the rest are
    // requested
    chunk(first).await?;
    let results: Vec<Result<(), OxenError>> = stream::iter(rest.iter().copied())
        .map(chunk)
        .buffer_unordered(constants::DEFAULT_NUM_WORKERS)
        .collect()
        .await;
    if let Some(err) = results.into_iter().find_map(Result::err) {
        download.store.discard().await;
        return Err(err);
    }

    download.store.join(hash, offsets).await
}

/// A download of the file at `remote_path` in `revision`, whose version file `hash` gives, chunk
/// by chunk into `store`.
struct ChunkedDownload<'a> {
    remote_repo: &'a RemoteRepository,
    remote_path: &'a Path,
    revision: &'a str,
    hash: MerkleHash,
    store: ChunkStore,
}

impl ChunkedDownload<'_> {
    /// Download the `size` bytes at `offset`, retrying a failure that a retry can fix.
    async fn chunk(&self, offset: u64, size: u64) -> Result<(), OxenError> {
        let attempts = max_retries() as u64;
        let mut attempt = 1;
        loop {
            match self.try_chunk(offset, size).await {
                Err(err) if !err.is_fatal_for_retry() && attempt < attempts => {
                    tracing::warn!(
                        oxen.file_hash = %self.hash,
                        exception.message = %err,
                        "Could not download a chunk of a file, so it is retried"
                    );
                    sleep(Duration::from_secs(attempt * attempt)).await;
                    attempt += 1;
                }
                result => return result,
            }
        }
    }

    /// One attempt at [`chunk`][Self::chunk].
    async fn try_chunk(&self, offset: u64, size: u64) -> Result<(), OxenError> {
        let uri = format!(
            "/chunk/{}/{}?chunk_start={offset}&chunk_size={size}",
            self.revision,
            self.remote_path.to_string_lossy(),
        );
        let url = api::endpoint::url_from_repo(self.remote_repo, &uri)?;
        let client = client::new_for_url(&url)?;
        let response = client.get(&url).send().await?;
        let status = response.status();
        log::debug!(
            "Chunk at {offset} of {size} bytes of {:?}: status {status}, request_id {}",
            self.remote_path,
            client::get_request_id(&response)
        );

        if status != StatusCode::OK {
            return Err(refused_download(url, response, self.hash, self.remote_path).await);
        }
        let data = response.bytes().await?;
        self.store.store(self.hash, offset, data).await
    }
}

#[cfg(test)]
mod tests {

    use super::{download_entry, download_small_entry, get_entry, upload_entries};
    use crate::constants::{DEFAULT_BRANCH_NAME, DEFAULT_REMOTE_NAME};
    use crate::error::OxenError;
    use crate::model::{EntryDataType, MerkleHash, Remote, RemoteRepository};
    use crate::opts::UploadOpts;
    use crate::storage::StorageKind;
    use crate::{api, util};
    use crate::{repositories, test};

    use std::path::Path;

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_list_tabular_entries() -> Result<(), OxenError> {
        if std::env::consts::OS == "windows" {
            return Ok(());
        }

        test::run_readme_remote_repo_test(|local_repo, remote_repo| async move {
            let root = get_entry(&remote_repo, Path::new(""), DEFAULT_BRANCH_NAME).await?;
            assert!(root.is_some(), "the root entry resolves");

            // Add a tabular file at the root and one in a directory
            let revision = DEFAULT_BRANCH_NAME;
            let root_path = Path::new("");
            let root_file_path = root_path.join("sample.csv");

            // Write a csv to the root
            let root_file_path = local_repo.path.join(root_file_path);
            util::fs::write_to_path(&root_file_path, "col1,col2,col3\n1,2,3\n4,5,6")?;

            // Commit the changes
            repositories::add(&local_repo, &root_file_path).await?;
            repositories::commit(&local_repo, "adding sample.csv")?;

            // Push the changes to the remote
            repositories::push(&local_repo).await?;

            // List the entries
            let entries = api::client::entries::list_entries_with_type(
                &remote_repo,
                "",
                revision,
                &EntryDataType::Tabular,
            )
            .await?;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].filename, "sample.csv");
            assert!(entries[0].resource.is_some());

            // Write the csv to the directory
            let dir_file_path = local_repo.path.join("annotations").join("bounding_box.csv");
            util::fs::create_dir_all(dir_file_path.parent().unwrap())?;
            util::fs::write_to_path(&dir_file_path, "col13,col23,col33\n13,23,33\n43,53,63")?;

            // Commit the changes
            repositories::add(&local_repo, &dir_file_path).await?;
            repositories::commit(&local_repo, "adding bounding_box.csv")?;

            // Push the changes to the remote
            repositories::push(&local_repo).await?;

            // List the entries
            let entries = api::client::entries::list_entries_with_type(
                &remote_repo,
                "",
                revision,
                &EntryDataType::Tabular,
            )
            .await?;
            assert_eq!(entries.len(), 2);

            // Order is not guaranteed
            assert!(
                entries[0].filename == "sample.csv"
                    || entries[0].filename == "annotations/bounding_box.csv"
            );
            assert!(
                entries[1].filename == "sample.csv"
                    || entries[1].filename == "annotations/bounding_box.csv"
            );
            assert!(entries[0].resource.is_some());
            assert!(entries[1].resource.is_some());

            Ok(remote_repo)
        })
        .await
    }

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_download_entry() -> Result<(), OxenError> {
        test::run_select_data_sync_remote(
            "annotations large_files",
            |local_repo, remote_repo| async move {
                let large_csv = Path::new("large_files").join("test.csv");
                let readme = Path::new("annotations").join("README.md");
                let revision = DEFAULT_BRANCH_NAME;

                let local_path = local_repo.path.join("data.csv");
                download_entry(&remote_repo, &large_csv, &local_path, revision).await?;
                assert!(
                    local_path.exists(),
                    "a download to a file path writes that file"
                );

                let local_dir = local_repo.path.join("I_DO_EXIST");
                util::fs::create_dir_all(&local_dir)?;
                download_entry(&remote_repo, &large_csv, &local_dir, revision).await?;
                assert!(
                    local_dir.join("test.csv").exists(),
                    "a download into an existing directory keeps the file's name"
                );

                let missing_dir = local_repo.path.join("I_DO_NOT_EXIST").join("put_it_here");
                let result = download_entry(&remote_repo, &large_csv, &missing_dir, revision).await;
                assert!(
                    result.is_err(),
                    "a download under a missing directory fails"
                );

                download_entry(&remote_repo, &readme, &local_dir, revision).await?;
                assert!(
                    local_dir.join("README.md").exists(),
                    "a small file downloads into an existing directory under its own name"
                );

                let data_dir = local_repo.path.join("data");
                download_entry(&remote_repo, Path::new("annotations"), &data_dir, revision).await?;
                let annotations = data_dir.join("annotations");
                assert!(
                    annotations.join("README.md").exists(),
                    "a directory downloads whole"
                );
                assert!(
                    annotations.join("train").join("bounding_box.csv").exists(),
                    "a directory download includes its subdirectories"
                );

                // A wrong expected hash leaves the destination unwritten and reports both hashes.
                let unpublished = local_repo.path.join("never-published.md");
                let bogus_expected = MerkleHash::new(0xdead_beef_dead_beef_dead_beef_dead_beefu128);
                let result = download_small_entry(
                    &remote_repo,
                    &readme,
                    &unpublished,
                    revision,
                    bogus_expected,
                )
                .await;
                match result {
                    Err(OxenError::HashMismatch {
                        path,
                        expected,
                        actual,
                    }) => {
                        assert_eq!(path, unpublished);
                        assert_eq!(expected, bogus_expected);
                        assert_ne!(actual, bogus_expected);
                    }
                    other => panic!("expected HashMismatch, got {other:?}"),
                }
                assert!(
                    !unpublished.exists(),
                    "destination should not have been published"
                );

                Ok(remote_repo)
            },
        )
        .await
    }

    /// `upload_entries` stages and commits in the workspace the server's response names, even when
    /// its id is not the one the request sent.
    #[tokio::test]
    async fn test_upload_entries_uses_the_workspace_id_the_server_returns() -> Result<(), OxenError>
    {
        test::run_empty_dir_test_async(|dir| async move {
            let file = dir.join("hello.txt");
            util::fs::write_to_path(&file, "hello")?;

            let mut server = mockito::Server::new_async().await;
            let commit = r#"{"id":"abc123","parent_ids":[],"message":"Add hello","author":"ox",
                "email":"ox@example.com","timestamp":"2025-01-01T10:00:00Z"}"#;
            let created = server
                .mock("PUT", "/api/repos/ox/upload/workspaces")
                .with_body(format!(
                    r#"{{"status":"success","status_message":"resource_created",
                        "workspace":{{"id":"assigned-by-server","commit":{commit}}}}}"#
                ))
                .create_async()
                .await;
            let workspace = "/api/repos/ox/upload/workspaces/assigned-by-server";
            let success = r#"{"status":"success","status_message":"resource_found"}"#;
            let validated = server
                .mock("POST", format!("{workspace}/validate").as_str())
                .with_body(success)
                .create_async()
                .await;
            let staged = server
                .mock("POST", format!("{workspace}/files/data").as_str())
                .with_body(
                    r#"{"status":"success","status_message":"resource_created",
                        "paths":["data/hello.txt"]}"#,
                )
                .create_async()
                .await;
            let committed = server
                .mock("POST", format!("{workspace}/commit/main").as_str())
                .with_body(format!(
                    r#"{{"status":"success","status_message":"resource_created","commit":{commit}}}"#
                ))
                .create_async()
                .await;
            let completed = server
                .mock("POST", "/api/repos/ox/upload/commits/abc123/complete")
                .with_body(success)
                .create_async()
                .await;

            let remote_repo = RemoteRepository {
                namespace: "ox".to_string(),
                name: "upload".to_string(),
                remote: Remote::new(
                    DEFAULT_REMOTE_NAME,
                    &format!("{}/ox/upload", server.url()),
                ),
                min_version: None,
                is_empty: false,
                storage_kind: StorageKind::Local,
            };
            let opts = UploadOpts {
                paths: vec![file],
                dst: "data".into(),
                branch: None,
                message: "Add hello".to_string(),
                host: server.host_with_port(),
                scheme: "http".to_string(),
                remote: DEFAULT_REMOTE_NAME.to_string(),
            };
            upload_entries(&remote_repo, &opts).await?;

            for mock in [created, validated, staged, committed, completed] {
                mock.assert_async().await;
            }
            Ok(())
        })
        .await
    }
}
