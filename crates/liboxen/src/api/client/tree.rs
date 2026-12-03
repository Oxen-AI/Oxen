use futures_util::TryStreamExt;
use std::collections::HashSet;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::io::{ReaderStream, StreamReader, SyncIoBridge};

use crate::api;
use crate::api::client;
use crate::core::progress::push_progress::PushProgress;
use crate::core::v_latest::index::CommitMerkleTree;
use crate::error::OxenError;
use crate::model::merkle_tree::merkle_transport::{PackOptions, UnpackOptions};
use crate::model::merkle_tree::node::MerkleTreeNode;
use crate::model::{LocalRepository, MerkleHash, RemoteRepository};
use crate::opts::download_tree_opts::DownloadTreeOpts;
use crate::opts::fetch_opts::FetchOpts;
use crate::repositories::tree::{NodeReport, pack_nodes, pack_nodes_byte_estimate, unpack};
use crate::tasks;
use crate::view::tree::MerkleHashResponse;
use crate::view::tree::merkle_hashes::MerkleHashes;
use crate::view::{MerkleHashesResponse, StatusMessage};

/// Check if a node exists in the remote repository merkle tree by hash
#[tracing::instrument(skip_all)]
pub async fn has_node(
    repository: &RemoteRepository,
    node_id: MerkleHash,
) -> Result<bool, OxenError> {
    let uri = format!("/tree/nodes/hash/{node_id}");
    let url = api::endpoint::url_from_repo(repository, &uri)?;
    log::debug!("api::client::tree::has_node {url}");

    let client = client::new_for_url(&url)?;
    let res = client.get(&url).send().await?;
    if res.status() == 404 {
        return Ok(false);
    }

    let body = client::parse_json_body(&url, res).await?;
    log::debug!("api::client::tree::get_by_id Got response {body}");
    let response: Result<StatusMessage, serde_json::Error> = serde_json::from_str(&body);
    match response {
        Ok(_) => Ok(true),
        Err(err) => Err(OxenError::basic_str(format!(
            "api::client::tree::get_by_id() Could not deserialize response [{err}]\n{body}"
        ))),
    }
}

/// Wraps a `Write` to call [`PushProgress::add_bytes`] on each `write` call.
struct CountingWriter<W> {
    inner: W,
    progress: Arc<PushProgress>,
}

impl<W: Write> Write for CountingWriter<W> {
    #[inline(always)]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.progress.add_bytes(n as u64);
        Ok(n)
    }
    #[inline(always)]
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// Upload a set of merkle nodes to the remote repository.
///
/// Packs the nodes into the canonical tar-gz wire format and streams the bytes straight
/// into the HTTP upload body — no intermediate `Vec<u8>` is materialized. The pack runs
/// on a blocking worker (`tasks::spawn_blocking`) that writes into one end of a
/// `tokio::io::duplex`; the HTTP body reads from the other end through `ReaderStream`,
/// so upload and pack progress together with back-pressure.
pub async fn create_nodes(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    nodes: HashSet<MerkleHash>,
    progress: &Arc<PushProgress>,
) -> Result<(), OxenError> {
    let n = nodes.len();
    progress.set_message(format!("Pushing {n} nodes"));

    // Extend the progress bar's total length by the uncompressed bytes on disk for
    // these Merkle tree nodes. The [`CountingWriter`] will update the progress bar
    // each time we write the uncompressed bytes of a Merkle tree node.
    let estimated_upload_bytes = pack_nodes_byte_estimate(local_repo, &nodes);
    progress.inc_total_bytes(estimated_upload_bytes);

    // Pack -> duplex writer (sync) -> duplex reader (async) -> HTTP body stream.
    // 64 KiB duplex buffer mirrors the server-side streaming pattern in
    // `crates/oxen-server/src/controllers/versions.rs`.
    let (async_writer, async_reader) = tokio::io::duplex(64 * 1024);
    let repo = local_repo.clone();
    let progress_for_pack = Arc::clone(progress);
    let pack_handle = tasks::spawn_blocking(move || -> Result<(), OxenError> {
        let mut counting_writer = CountingWriter {
            inner: SyncIoBridge::new(async_writer),
            progress: progress_for_pack,
        };
        pack_nodes(
            &repo,
            &nodes,
            // Legacy client-push wire format: required so older `oxen-server` deployments
            // (which pre-pend `tree/nodes/` server-side at install time) install entries
            // at the right paths.
            PackOptions::LegacyClientPush,
            &mut counting_writer,
        )?;
        Ok(())
    });

    let body_stream = ReaderStream::new(async_reader);

    let uri = "/tree/nodes".to_string();
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;
    let client = client::builder_for_url(&url)?.build()?;
    log::debug!("uploading {n} nodes to {url}");

    let res = client
        .post(&url)
        .body(reqwest::Body::wrap_stream(body_stream))
        .send()
        .await?;
    let body = client::parse_json_body(&url, res).await?;
    log::debug!("upload node complete {body}");
    progress.finish();

    // Surface any pack error after the upload completes (the duplex reader reaching EOF
    // signals pack end-of-stream; panics and Result::Err come through the join handle).
    pack_handle.await.map_err(|e| OxenError::JoinError {
        context: "pack task panicked: ".to_string(),
        cause: e,
    })??;

    Ok(())
}

/// Download a node from the remote repository merkle tree by hash
pub async fn download_node(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    node_id: &MerkleHash,
) -> Result<MerkleTreeNode, OxenError> {
    let node_hash_str = node_id.to_string();
    let uri = format!("/tree/nodes/hash/{node_hash_str}/download");
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    log::debug!("downloading node {node_hash_str} from {url}");

    node_download_request(local_repo, &url).await?;

    log::debug!("unpacked node {node_hash_str}");

    // We just downloaded, so unwrap is safe

    let node = CommitMerkleTree::read_node(local_repo, node_id, false)?.unwrap();

    log::debug!("read node {node}");

    Ok(node)
}

/// Downloads the full merkle tree from the remote repository
#[tracing::instrument(skip_all)]
pub async fn download_tree(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
) -> Result<(), OxenError> {
    let uri = "/tree/download".to_string();
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    log::debug!("downloading tree from {url}");

    node_download_request(local_repo, &url).await?;

    log::debug!("unpacked tree");

    Ok(())
}

/// Downloads a tree from the remote repository merkle tree by hash
#[tracing::instrument(skip_all)]
pub async fn download_tree_from(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    hash: &MerkleHash,
) -> Result<MerkleTreeNode, OxenError> {
    let hash_str = hash.to_string();
    let uri = format!("/tree/download/{hash_str}");
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    log::debug!("downloading tree from {hash_str} {url}");

    node_download_request(local_repo, &url).await?;

    log::debug!("unpacked tree from {hash_str}");

    // We just downloaded, so unwrap is safe
    let node = CommitMerkleTree::read_node(local_repo, hash, true)?.unwrap();

    log::debug!("read tree root from {node}");

    Ok(node)
}

pub async fn get_node_hash_by_path(
    remote_repo: &RemoteRepository,
    commit_id: impl AsRef<str>,
    path: PathBuf,
) -> Result<MerkleHash, OxenError> {
    let commit_id = commit_id.as_ref();
    let path_str = path.to_string_lossy();
    let uri = format!("/tree/nodes/resource/{commit_id}/{path_str}");
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    let client = client::new_for_url(&url)?;
    let res = client.get(&url).send().await?;
    let body = client::parse_json_body(&url, res).await?;
    let hash_response: MerkleHashResponse = serde_json::from_str(&body)?;
    Ok(hash_response.hash)
}

pub async fn download_tree_from_path(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    commit_id: impl AsRef<str>,
    path: impl AsRef<str>,
    is_dir: bool,
) -> Result<MerkleTreeNode, OxenError> {
    let download_tree_opts = DownloadTreeOpts {
        subtree_paths: path.as_ref().into(),
        depth: if is_dir { -1 } else { 0 },
        is_download: true,
    };
    let path: PathBuf = path.as_ref().into();
    let commit_id = commit_id.as_ref();
    let uri = append_download_tree_opts_to_uri(
        format!("/tree/download/{commit_id}"),
        &download_tree_opts,
    );
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    log::debug!("downloading trees {commit_id} from {url}");

    node_download_request(local_repo, &url).await?;

    if is_dir {
        let hash = get_node_hash_by_path(remote_repo, commit_id, path).await?;
        let node = CommitMerkleTree::read_node(local_repo, &hash, true)?.unwrap();
        Ok(node)
    } else {
        let parent_path = path
            .parent()
            .ok_or_else(|| OxenError::basic_str("Parent path not found"))?;
        let hash = get_node_hash_by_path(remote_repo, commit_id, parent_path.to_path_buf()).await?;
        let file_node = CommitMerkleTree::read_node(local_repo, &hash, true)?.unwrap();

        Ok(file_node)
    }
}

/// Download ALL the trees starting from the given commit id
#[tracing::instrument(skip_all)]
pub async fn download_trees_from(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    commit_id: impl AsRef<str>,
    fetch_opts: &FetchOpts,
) -> Result<(), OxenError> {
    let commit_id = commit_id.as_ref();
    let uri = append_fetch_opts_to_uri(format!("/tree/download/{commit_id}"), fetch_opts);
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    log::debug!("downloading trees {commit_id} from {url}");

    node_download_request(local_repo, &url).await?;

    log::debug!("unpacked trees {commit_id}");

    Ok(())
}

fn append_fetch_opts_to_uri(uri: String, fetch_opts: &FetchOpts) -> String {
    append_subtree_paths_and_depth_to_uri(uri, &fetch_opts.subtree_paths, &fetch_opts.depth, false)
}

fn append_download_tree_opts_to_uri(uri: String, download_tree_opts: &DownloadTreeOpts) -> String {
    append_subtree_paths_and_depth_to_uri(
        uri,
        &Some(vec![download_tree_opts.subtree_paths.clone()]),
        &Some(download_tree_opts.depth),
        download_tree_opts.is_download,
    )
}

fn append_subtree_paths_and_depth_to_uri(
    uri: String,
    subtree_paths: &Option<Vec<PathBuf>>,
    depth: &Option<i32>,
    is_download: bool,
) -> String {
    let mut uri = uri;

    // Start building the query string
    let mut query_params = Vec::new();

    // Add depth parameter if it exists
    if let Some(depth_value) = depth {
        query_params.push(format!("depth={depth_value}"));
    }

    // Add is_download parameter
    if is_download {
        query_params.push("is_download=true".to_string());
    }

    // Add subtree_paths parameter if it exists
    if let Some(paths) = subtree_paths {
        let subtree_str = paths
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<String>>()
            .join(",");
        // URI encode the subtree paths
        let encoded_subtree_str = urlencoding::encode(&subtree_str);
        query_params.push(format!("subtrees={encoded_subtree_str}"));
    }

    // Construct the final URI
    if !query_params.is_empty() {
        uri = format!("{}?{}", uri, query_params.join("&"));
    }

    uri
}

#[tracing::instrument(skip_all)]
pub async fn download_trees_between(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    base_id: impl AsRef<str>,
    head_id: impl AsRef<str>,
    fetch_opts: &FetchOpts,
) -> Result<(), OxenError> {
    let base_id = base_id.as_ref();
    let head_id = head_id.as_ref();
    let base_head = format!("{base_id}..{head_id}");
    let uri = append_fetch_opts_to_uri(format!("/tree/download/{base_head}"), fetch_opts);
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    log::debug!("downloading trees {base_head} from {url}");

    node_download_request(local_repo, &url).await?;

    log::debug!("unpacked trees {base_head}");

    Ok(())
}

/// Download a merkle-tree tarball from the remote repository and unpack it into the
/// local store. Streams the response body straight into the unpacker so nothing
/// buffers the whole payload in memory.
///
/// The VFS branch is preserved but no longer lives here: the `unpack` free function handles
/// the `is_vfs` case internally (tempdir + `copy_dir_all` dance). That keeps the client
/// logic generic across backends.
async fn node_download_request(
    local_repo: &LocalRepository,
    url: impl AsRef<str>,
) -> Result<(), OxenError> {
    let url = url.as_ref();

    let client = client::builder_for_url(url)?.build()?;
    log::debug!("node_download_request sending request {url}");
    let res = client.get(url).send().await?;
    let res = client::handle_non_json_response(url, res).await?;

    // async Stream<Item = Result<Bytes, _>> → AsyncRead → sync Read, bridged across
    // the spawn_blocking boundary so the blocking `unpack` consumes streamed bytes
    // incrementally.
    let async_reader = StreamReader::new(res.bytes_stream().map_err(std::io::Error::other));
    let mut sync_reader = SyncIoBridge::new(async_reader);

    let repo = local_repo.clone();
    tasks::spawn_blocking(move || -> Result<(), OxenError> {
        // Download path: overwrite existing files on disk
        unpack(
            &repo,
            &mut sync_reader,
            UnpackOptions::Overwrite,
            NodeReport::Skip,
        )?;
        Ok(())
    })
    .await
    .map_err(|e| OxenError::JoinError {
        context: "unpack task panicked: ".to_string(),
        cause: e,
    })??;

    Ok(())
}

pub async fn list_missing_node_hashes(
    remote_repo: &RemoteRepository,
    node_ids: HashSet<MerkleHash>,
) -> Result<HashSet<MerkleHash>, OxenError> {
    let uri = "/tree/nodes/missing_node_hashes".to_string();
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;
    let client = client::new_for_url(&url)?;
    let node_hashes = MerkleHashes { hashes: node_ids };
    let res = client.post(&url).json(&node_hashes).send().await?;
    let body = client::parse_json_body(&url, res).await?;
    let response: Result<MerkleHashesResponse, serde_json::Error> = serde_json::from_str(&body);
    match response {
        Ok(response) => Ok(response.hashes),
        Err(err) => Err(OxenError::basic_str(format!(
            "api::client::tree::list_missing_node_hashes() Could not deserialize response [{err}]\n{body}"
        ))),
    }
}

pub async fn list_missing_file_hashes(
    remote_repo: &RemoteRepository,
    node_id: &MerkleHash,
) -> Result<HashSet<MerkleHash>, OxenError> {
    let uri = format!("/tree/nodes/hash/{node_id}/missing_file_hashes");
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;
    let client = client::new_for_url(&url)?;
    let res = client.get(&url).send().await?;
    let body = client::parse_json_body(&url, res).await?;
    let response: Result<MerkleHashesResponse, serde_json::Error> = serde_json::from_str(&body);
    match response {
        Ok(response) => Ok(response.hashes),
        Err(err) => Err(OxenError::basic_str(format!(
            "api::client::tree::list_missing_file_hashes() Could not deserialize response [{err}]\n{body}"
        ))),
    }
}

pub async fn list_missing_file_hashes_from_commits(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    commit_ids: HashSet<MerkleHash>,
) -> Result<HashSet<MerkleHash>, OxenError> {
    let uri = "/tree/nodes/missing_file_hashes_from_commits".to_string();
    let uri = append_subtree_paths_and_depth_to_uri(
        uri,
        &local_repo.subtree_paths(),
        &local_repo.depth(),
        false,
    );
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;
    let client = client::new_for_url(&url)?;
    let commit_hashes = MerkleHashes { hashes: commit_ids };

    let res = client.post(&url).json(&commit_hashes).send().await?;
    let body = client::parse_json_body(&url, res).await?;
    let response: Result<MerkleHashesResponse, serde_json::Error> = serde_json::from_str(&body);
    match response {
        Ok(response) => Ok(response.hashes),
        Err(err) => Err(OxenError::basic_str(format!(
            "api::client::tree::list_missing_file_hashes_from_commits() Could not deserialize response [{err}]\n{body}"
        ))),
    }
}

pub async fn mark_nodes_as_synced(
    remote_repo: &RemoteRepository,
    commit_hashes: HashSet<MerkleHash>,
) -> Result<(), OxenError> {
    let uri = "/tree/nodes/mark_nodes_as_synced".to_string();
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;
    let client = client::new_for_url(&url)?;
    let res = client
        .post(&url)
        .json(&MerkleHashes {
            hashes: commit_hashes,
        })
        .send()
        .await?;
    let body = client::parse_json_body(&url, res).await?;
    let response: Result<MerkleHashesResponse, serde_json::Error> = serde_json::from_str(&body);
    match response {
        Ok(_response) => Ok(()),
        Err(err) => Err(OxenError::basic_str(format!(
            "api::client::tree::list_missing_hashes() Could not deserialize response [{err}]\n{body}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::{download_tree_from_path, download_trees_from, has_node, list_missing_node_hashes};
    use crate::error::OxenError;
    use crate::model::{LocalRepository, MerkleHash};
    use crate::opts::FetchOpts;
    use crate::repositories;
    use crate::test;

    use std::collections::HashSet;
    use std::path::PathBuf;

    /// The hashes of the nodes the repo's merkle node store holds.
    fn node_hashes(repo: &LocalRepository) -> Result<HashSet<MerkleHash>, OxenError> {
        Ok(repo
            .merkle_node_store()
            .list_hashes()?
            .into_iter()
            .collect())
    }

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_has_node_and_list_missing_node_hashes() -> Result<(), OxenError> {
        test::run_one_commit_sync_repo_test(|local_repo, remote_repo| async move {
            let commit = repositories::commits::head_commit(&local_repo)?;
            let commit_hash = commit.id.parse()?;
            assert!(
                has_node(&remote_repo, commit_hash).await?,
                "the pushed commit's node is there"
            );

            // This *should* be 0, but won't be until dir-level sync is re-implemented
            let _missing_node_hashes =
                list_missing_node_hashes(&remote_repo, HashSet::from([commit_hash])).await?;

            // Add and commit a new file
            let file_path = local_repo.path.join("test.txt");
            let file_path = test::write_txt_file_to_path(file_path, "image,label\n1,2\n3,4\n5,6")?;
            repositories::add(&local_repo, &file_path).await?;
            let commit = repositories::commit(&local_repo, "test")?;
            let commit_hash = commit.id.parse()?;

            let missing_node_hashes =
                list_missing_node_hashes(&remote_repo, HashSet::from([commit_hash])).await?;
            assert_eq!(missing_node_hashes.len(), 1);
            assert!(missing_node_hashes.contains(&commit_hash));
            assert!(
                download_trees_from(&local_repo, &remote_repo, &commit.id, &FetchOpts::new())
                    .await
                    .is_err(),
                "downloading the trees of a commit the server does not have fails"
            );

            Ok(remote_repo)
        })
        .await
    }

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_download_trees() -> Result<(), OxenError> {
        test::run_training_data_fully_sync_remote(|local_repo, remote_repo| async move {
            let commit = repositories::commits::head_commit(&local_repo)?;
            let commit_hash = commit.hash()?;
            let init = |name: &str| repositories::init(local_repo.path.join(name));
            let node = |path: &str| {
                repositories::tree::get_node_by_path_with_children(&local_repo, &commit, path)?
                    .ok_or_else(|| OxenError::basic_str(format!("no node at {path}")))
            };
            // The directory and vnode nodes of the head commit's tree under `path`, as the repo
            // that made the commit holds them, along with the commit's own node.
            let tree = |path: &str| -> Result<HashSet<MerkleHash>, OxenError> {
                let mut hashes = node(path)?.list_dir_and_vnode_hashes()?;
                hashes.insert(commit_hash);
                Ok(hashes)
            };
            let subtree_nodes = tree("annotations/test")?;

            let whole = init("download_tree_from_path")?;
            download_tree_from_path(&whole, &remote_repo, &commit.id, "", true).await?;
            assert_eq!(
                node_hashes(&whole)?,
                tree("")?,
                "the whole tree is the head commit's"
            );

            // Only the nodes that hold the subtree's files download, with no parent directories or
            // siblings.
            let subtree = init("download_tree_from_path_subtree")?;
            download_tree_from_path(&subtree, &remote_repo, &commit.id, "annotations/test", true)
                .await?;
            assert_eq!(
                node_hashes(&subtree)?,
                subtree_nodes,
                "a subtree download is the subtree's nodes"
            );

            let mut fetch_opts = FetchOpts::new();
            fetch_opts.remote = remote_repo.url().to_string();
            let whole = init("download_trees_from")?;
            download_trees_from(&whole, &remote_repo, &commit.id, &fetch_opts).await?;
            assert_eq!(
                node_hashes(&whole)?,
                node_hashes(&local_repo)?,
                "downloading every tree gets every node the repo that made them holds"
            );

            // The subtree's nodes download with their parents, which lets a push of changes to the
            // subset of files keep the remote repo intact.
            let fetch_opts = FetchOpts {
                subtree_paths: Some(vec![PathBuf::from("annotations/test")]),
                depth: Some(1),
                all: false,
                remote: remote_repo.url().to_string(),
                branch: "main".to_string(),
                should_update_branch_head: true,
                missing_files: false,
            };
            let subtree = init("download_trees_from_subtree")?;
            download_trees_from(&subtree, &remote_repo, &commit.id, &fetch_opts).await?;
            let subtree_with_parents = node_hashes(&subtree)?;
            assert!(
                subtree_with_parents.is_superset(&subtree_nodes),
                "the subtree's own nodes download"
            );
            assert!(
                subtree_with_parents.contains(&node("")?.hash),
                "the root directory downloads"
            );
            assert!(
                subtree_with_parents.contains(&node("annotations")?.hash),
                "the subtree's parent directory downloads"
            );
            assert!(
                !subtree_with_parents.contains(&node("annotations/train")?.hash),
                "a sibling of the subtree stays behind"
            );

            Ok(remote_repo)
        })
        .await
    }
}
