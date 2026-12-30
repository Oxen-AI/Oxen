use bytes::{Bytes, BytesMut};
use filetime::FileTime;
use futures::StreamExt;
use parking_lot::{Mutex, RwLockWriteGuard};
use rayon::prelude::*;
use reqwest::Client;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::HeaderValue;
use reqwest::redirect;
use rocksdb::DB;
use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{Read, Write};
use std::iter::successors;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use url::{Host, Url};
use zip::ZipArchive;

use crate::constants::STAGED_DIR;
use crate::core;
use crate::core::repo_locks::{self, WorkspaceGuard};
use crate::core::staged::staged_db_manager::{
    StagedDBManager, StagedWriteBatch, existing_staged_db_manager, get_staged_db_manager,
    live_staged_db_manager, read_from_db, staged_entries_under,
};
use crate::core::v_latest::add::{
    FileStatus, check_file_paths, get_file_node, stage_files, stage_version_files,
    status_against_node, version_file_node,
};
use crate::core::v_latest::index::CommitMerkleTree;
use crate::core::v_latest::workspaces::data_frames::IndexReplacement;
use crate::error::OxenError;
use crate::model::file::TempFilePathNew;
use crate::model::merkle_tree::node::{EMerkleTreeNode, FileNode};
use crate::model::merkle_tree::node::{MerkleTreeNode, StagedMerkleTreeNode};
use crate::model::metadata::generic_metadata::GenericMetadata;
use crate::model::user::User;
use crate::model::workspace::Workspace;
use crate::model::{Branch, Commit, EntryDataType, MerkleHash, StagedEntryStatus};
use crate::model::{LocalRepository, NewCommitBody};
use crate::repositories;
use crate::repositories::metadata::{StoredVersion, inspect_bytes, inspect_file, inspect_stored};
use crate::repositories::tree::get_dir_with_children;
use crate::storage::VersionLocation;
use crate::storage::version_store::store_all_versions_from_paths;
use crate::tasks;
use crate::util;
use crate::util::fs::{LineCounts, metadata as fs_metadata, path_relative_to_dir};
use crate::view::ErrorFileInfo;

const BUFFER_SIZE_THRESHOLD: usize = 262144; // 256kb
const MAX_CONTENT_LENGTH: u64 = 1024 * 1024 * 1024; // 1GB limit
const MAX_DECOMPRESSED_SIZE: u64 = 1024 * 1024 * 1024; // 1GB limit
const MAX_COMPRESSION_RATIO: u64 = 100; // Maximum allowed

// TODO: Do we deprecate this, if we always upload to version store?
pub async fn add(workspace: &Workspace, filepath: impl AsRef<Path>) -> Result<PathBuf, OxenError> {
    let filepath = filepath.as_ref();
    add_many(workspace, vec![filepath.to_path_buf()]).await?;

    // Return the relative path of the file in the workspace
    util::fs::path_relative_to_dir(filepath, &workspace.workspace_repo.path)
}

/// Store the version files of the files at `paths`, which are in `workspace`'s directory, then
/// stage them all. A path with no file at it, such as a directory, is skipped. A path that is
/// invalid, or that would be both a file and a folder, fails the call with nothing stored or
/// staged, and a file that can't be read or stored fails it with nothing staged. An error once
/// staging has begun can leave some of them staged.
pub async fn add_many(workspace: &Workspace, paths: Vec<PathBuf>) -> Result<(), OxenError> {
    repo_locks::with_workspace_lock(workspace, move |workspace, guard| async move {
        add_many_locked(&workspace, paths, &guard).await
    })
    .await
}

/// Stage each of `paths` for removal and return the ones that could not be staged. An error on one
/// path stops the rest, leaving the paths before it staged.
pub async fn rm(workspace: &Workspace, paths: &[PathBuf]) -> Result<Vec<ErrorFileInfo>, OxenError> {
    let paths = paths.to_vec();
    // Staging a removal reads the committed tree (a directory's whole subtree) and writes the
    // staged db, all synchronously, so every path goes through one blocking hop off the worker.
    repo_locks::with_workspace_lock_blocking(workspace, move |workspace, _| {
        let mut err_files = vec![];
        for path in &paths {
            err_files.extend(p_rm(workspace, path)?);
        }
        Ok(err_files)
    })
    .await
}

pub async fn add_version_file(
    workspace: &Workspace,
    dst_path: impl AsRef<Path>,
    file_hash: &str,
) -> Result<PathBuf, OxenError> {
    let size = workspace
        .base_repo
        .version_store()
        .get_version_size(file_hash)
        .await?;
    add_stored_version_file(workspace, dst_path.as_ref(), file_hash.parse()?, size, None).await
}

/// Stage the version file `file_hash`, `size` bytes long, which the store has, at `dst_path`,
/// reading what its metadata needs from the store unless the workspace's commit has it there.
/// `lines` are its line counts, when they were taken as it arrived.
pub(crate) async fn add_stored_version_file(
    workspace: &Workspace,
    dst_path: &Path,
    file_hash: MerkleHash,
    size: u64,
    lines: Option<LineCounts>,
) -> Result<PathBuf, OxenError> {
    let dst_path = dst_path.to_path_buf();
    repo_locks::with_workspace_lock(workspace, move |workspace, guard| async move {
        add_stored_version_file_locked(&workspace, &dst_path, file_hash, size, lines, &guard).await
    })
    .await
}

async fn add_stored_version_file_locked(
    workspace: &Workspace,
    dst_path: &Path,
    file_hash: MerkleHash,
    size: u64,
    lines: Option<LineCounts>,
    _guard: &WorkspaceGuard,
) -> Result<PathBuf, OxenError> {
    let inspect =
        |dst_path| inspect_stored_version(workspace, dst_path, file_hash, Some(size), lines);
    let committed = CommittedFiles::load(workspace).await?;
    let file =
        VersionFileToStage::prepare_stored(&committed, dst_path.to_path_buf(), file_hash, inspect)
            .await?;
    for (_, _, staged) in stage_version_files(workspace, committed, vec![file], false).await? {
        staged?;
    }
    Ok(dst_path.to_path_buf())
}

/// Inspect the version file `file_hash`, which the store has, to stage at `dst_path`. `size` is its
/// length in bytes, read from the store when `None`, and `lines` are its line counts, when they were
/// taken as it arrived.
async fn inspect_stored_version(
    workspace: &Workspace,
    dst_path: PathBuf,
    file_hash: MerkleHash,
    size: Option<u64>,
    lines: Option<LineCounts>,
) -> Result<InspectedVersionFile, OxenError> {
    let store = workspace.base_repo.version_store();
    match store.version_location(&file_hash.to_string()).await? {
        VersionLocation::Local(data_path) => {
            tasks::spawn_blocking(move || {
                InspectedVersionFile::from_file(dst_path, file_hash, &data_path)
            })
            .await?
        }
        VersionLocation::S3 {
            url,
            region,
            endpoint_url,
        } => {
            let size = match size {
                Some(size) => size,
                None => store.get_version_size(&file_hash.to_string()).await?,
            };
            let version = StoredVersion::new(
                store,
                file_hash,
                size,
                url,
                &region,
                endpoint_url.as_deref(),
            )
            .await?;
            InspectedVersionFile::from_stored(dst_path, file_hash, version, lines).await
        }
    }
}

/// The files a workspace's commit has, for looking them up by path.
pub struct CommittedFiles {
    repo: LocalRepository,
    commit_id: String,
    pub(in crate::core::v_latest) dir_hashes: HashMap<PathBuf, MerkleHash>,
}

impl CommittedFiles {
    /// Read the directories of `workspace`'s commit.
    pub async fn load(workspace: &Workspace) -> Result<Arc<Self>, OxenError> {
        let (repo, commit) = (workspace.base_repo.clone(), workspace.commit.clone());
        tasks::spawn_blocking(move || {
            let dir_hashes = CommitMerkleTree::dir_hashes(&repo, &commit)?;
            Ok(Arc::new(Self {
                repo,
                commit_id: commit.id,
                dir_hashes,
            }))
        })
        .await?
    }

    /// The file the commit has at `dst_path` in the workspace.
    async fn get(files: &Arc<Self>, dst_path: &Path) -> Result<Option<FileNode>, OxenError> {
        let path = util::fs::path_relative_to_dir(dst_path, &files.repo.path)?;
        let files = Arc::clone(files);
        tasks::spawn_blocking(move || {
            let node = CommitMerkleTree::read_file(&files.repo, &files.dir_hashes, &path)?;
            Ok(node.and_then(|node| match node.node {
                EMerkleTreeNode::File(file_node) => Some(file_node),
                _ => None,
            }))
        })
        .await?
    }
}

/// A version file to stage at a path in a workspace, checked against the file the workspace's
/// commit has there.
pub enum VersionFileToStage {
    /// The commit has this content at the path.
    AlreadyCommitted { dst_path: PathBuf, hash: MerkleHash },
    /// Content the commit does not have at the path, with `committed`, the file it has there.
    Changed {
        file: InspectedVersionFile,
        committed: Option<Box<FileNode>>,
    },
}

impl VersionFileToStage {
    /// The version file `hash`, to stage at `dst_path` in the workspace whose commit `committed`
    /// holds, stored and inspected by `store_and_inspect(dst_path)` only when the commit does not
    /// have it at that path or the store has lost the commit's copy.
    pub async fn prepare<F>(
        committed: &Arc<CommittedFiles>,
        dst_path: PathBuf,
        hash: MerkleHash,
        store_and_inspect: impl FnOnce(PathBuf) -> F,
    ) -> Result<Self, OxenError>
    where
        F: Future<Output = Result<InspectedVersionFile, OxenError>>,
    {
        let node = CommittedFiles::get(committed, &dst_path).await?;
        if node.as_ref().is_some_and(|node| *node.hash() == hash) {
            // The upload restores a committed version file the store has lost.
            if !committed
                .repo
                .version_store()
                .version_exists(&hash.to_string())
                .await?
            {
                store_and_inspect(dst_path.clone()).await?;
            }
            return Ok(Self::AlreadyCommitted { dst_path, hash });
        }
        Ok(Self::Changed {
            file: store_and_inspect(dst_path).await?,
            committed: node.map(Box::new),
        })
    }

    /// The version file `hash`, which the store has, to stage at `dst_path` in the workspace whose
    /// commit `committed` holds, inspected by `inspect(dst_path)` only when the commit does not
    /// have it at that path.
    pub(crate) async fn prepare_stored<F>(
        committed: &Arc<CommittedFiles>,
        dst_path: PathBuf,
        hash: MerkleHash,
        inspect: impl FnOnce(PathBuf) -> F,
    ) -> Result<Self, OxenError>
    where
        F: Future<Output = Result<InspectedVersionFile, OxenError>>,
    {
        let node = CommittedFiles::get(committed, &dst_path).await?;
        if node.as_ref().is_some_and(|node| *node.hash() == hash) {
            return Ok(Self::AlreadyCommitted { dst_path, hash });
        }
        Ok(Self::Changed {
            file: inspect(dst_path).await?,
            committed: node.map(Box::new),
        })
    }

    /// This file, prepared again against `committed`, the files of the commit `workspace` is on,
    /// reading what its metadata needs from the version store when it was prepared as content the
    /// earlier commit had.
    async fn prepare_again(
        self,
        workspace: &Workspace,
        committed: &Arc<CommittedFiles>,
    ) -> Result<Self, OxenError> {
        let (dst_path, hash) = (self.dst_path().to_path_buf(), self.hash());
        Self::prepare_stored(committed, dst_path, hash, |dst_path| async move {
            match self {
                Self::Changed { file, .. } => Ok(file),
                Self::AlreadyCommitted { .. } => {
                    inspect_stored_version(workspace, dst_path, hash, None, None).await
                }
            }
        })
        .await
    }

    /// The path in the workspace to stage it at.
    pub(crate) fn dst_path(&self) -> &Path {
        match self {
            Self::AlreadyCommitted { dst_path, .. } => dst_path,
            Self::Changed { file, .. } => &file.dst_path,
        }
    }

    /// The hash of its content.
    pub(crate) fn hash(&self) -> MerkleHash {
        match self {
            Self::AlreadyCommitted { hash, .. } => *hash,
            Self::Changed { file, .. } => file.hash,
        }
    }
}

/// A version file to stage at its destination path, with what staging records about its contents.
pub struct InspectedVersionFile {
    pub(crate) dst_path: PathBuf,
    pub(crate) hash: MerkleHash,
    pub(crate) num_bytes: u64,
    pub(crate) mtime: FileTime,
    pub(crate) mime_type: String,
    pub(crate) data_type: EntryDataType,
    pub(crate) metadata: Option<GenericMetadata>,
}

impl InspectedVersionFile {
    /// Inspect `data`, the bytes of the version file `hash`, to stage at `dst_path`. Blocks while
    /// it reads them.
    pub fn from_bytes(dst_path: PathBuf, hash: MerkleHash, data: Bytes) -> Result<Self, OxenError> {
        let num_bytes = data.len() as u64;
        let (mime_type, data_type, metadata) = inspect_bytes(data, &dst_path)?;
        Ok(Self {
            dst_path,
            hash,
            num_bytes,
            mtime: FileTime::now(),
            mime_type,
            data_type,
            metadata,
        })
    }

    /// Inspect `version`, the version file `hash` in an S3 store, to stage at `dst_path`, reading
    /// what the metadata needs from the store and its line counts from `lines` when they were taken
    /// as it arrived.
    pub(crate) async fn from_stored(
        dst_path: PathBuf,
        hash: MerkleHash,
        version: StoredVersion,
        lines: Option<LineCounts>,
    ) -> Result<Self, OxenError> {
        let num_bytes = version.size();
        let (mime_type, data_type, metadata) = inspect_stored(version, &dst_path, lines).await?;
        Ok(Self {
            dst_path,
            hash,
            num_bytes,
            mtime: FileTime::now(),
            mime_type,
            data_type,
            metadata,
        })
    }

    /// Inspect `data_path`, a local copy of the version file `hash`, to stage at `dst_path`.
    /// Blocks while it reads the file.
    pub fn from_file(
        dst_path: PathBuf,
        hash: MerkleHash,
        data_path: &Path,
    ) -> Result<Self, OxenError> {
        let file_metadata = fs_metadata(data_path)?;
        let (mime_type, data_type, metadata) = inspect_file(data_path, &dst_path)?;
        Ok(Self {
            dst_path,
            hash,
            num_bytes: file_metadata.len(),
            mtime: FileTime::from_last_modification_time(&file_metadata),
            mime_type,
            data_type,
            metadata,
        })
    }
}

/// Stage a batch of version files into the workspace, each prepared against `prepared_against`. The
/// version store must already hold every file. A file is checked again against the commit the
/// workspace is on when it stages, for a commit that lands after the files were prepared.
///
/// Returns staged paths, failures, and refusals. A path conflict, a path that turns invalid once its
/// backslashes become slashes, or an earlier refusal in `refused` prevents the entire batch from
/// staging.
pub async fn add_version_files(
    workspace: &Workspace,
    prepared_against: Arc<CommittedFiles>,
    files: Vec<VersionFileToStage>,
    refused: Vec<ErrorFileInfo>,
) -> Result<(Vec<PathBuf>, Vec<ErrorFileInfo>, Vec<ErrorFileInfo>), OxenError> {
    repo_locks::with_workspace_lock(workspace, move |workspace, guard| async move {
        add_version_files_locked(&workspace, prepared_against, files, refused, &guard).await
    })
    .await
}

async fn add_version_files_locked(
    workspace: &Workspace,
    prepared_against: Arc<CommittedFiles>,
    files: Vec<VersionFileToStage>,
    mut refused: Vec<ErrorFileInfo>,
    _guard: &WorkspaceGuard,
) -> Result<(Vec<PathBuf>, Vec<ErrorFileInfo>, Vec<ErrorFileInfo>), OxenError> {
    let moved_to = if workspace.commit.id == prepared_against.commit_id {
        None
    } else {
        Some(CommittedFiles::load(workspace).await?)
    };

    let mut prepared = Vec::with_capacity(files.len());
    let mut failed = vec![];
    for file in files {
        let (dst_path, hash) = (file.dst_path().to_path_buf(), file.hash());
        let file = match &moved_to {
            Some(committed) => file.prepare_again(workspace, committed).await,
            None => Ok(file),
        };
        match file {
            Ok(file) => prepared.push(file),
            Err(e) => failed.push((dst_path, hash, e)),
        }
    }

    let committed = moved_to.unwrap_or(prepared_against);
    let staged = stage_version_files(workspace, committed, prepared, !refused.is_empty()).await?;
    let mut staged_paths = Vec::with_capacity(staged.len());
    for (dst_path, hash, staged) in staged {
        match staged {
            Ok(()) => staged_paths.push(dst_path),
            Err(
                e @ (OxenError::FileFolderConflict(_)
                | OxenError::PathOutsideWorkingTree { .. }
                | OxenError::EmptyPath),
            ) => refused.push(ErrorFileInfo {
                hash: hash.to_string(),
                path: Some(dst_path),
                error: e.to_string(),
            }),
            Err(e) => failed.push((dst_path, hash, e)),
        }
    }

    let err_files = failed
        .into_iter()
        .map(|(dst_path, hash, e)| {
            tracing::error!(
                oxen.file_path = %dst_path.display(),
                oxen.file_hash = %hash,
                exception.message = %e,
                "Failed to stage a version file"
            );
            ErrorFileInfo {
                hash: hash.to_string(),
                path: Some(dst_path),
                error: "Failed to stage the file".to_string(),
            }
        })
        .collect();
    Ok((staged_paths, err_files, refused))
}

pub(crate) fn track_modified_data_frame(
    workspace: &Workspace,
    filepath: impl AsRef<Path>,
) -> Result<PathBuf, OxenError> {
    let filepath = filepath.as_ref();
    let workspace_repo = &workspace.workspace_repo;

    // Stage the file using the repositories::add method
    p_modify_file(workspace, filepath)?;

    // Return the relative path of the file in the workspace
    let relative_path = util::fs::path_relative_to_dir(filepath, &workspace_repo.path)?;
    Ok(relative_path)
}

/// Unstage each of `paths` as [`unstage`] does, all under one hold of the workspace's lock, and
/// return the ones that failed. Does not wait for the lock when none of `paths` is staged and the
/// workspace's staged db is open or absent.
pub async fn unstage_many(
    workspace: &Workspace,
    paths: Vec<PathBuf>,
) -> Result<Vec<PathBuf>, OxenError> {
    if !any_staged(workspace, &paths).await? {
        return Ok(vec![]);
    }
    repo_locks::with_workspace_lock_blocking(workspace, move |workspace, guard| {
        let staged_db = get_staged_db_manager(&workspace.workspace_repo)?;
        let mut failed = vec![];
        for path in paths {
            if let Err(e) = unstage_locked(workspace, &staged_db, &path, guard) {
                tracing::error!(
                    oxen.file_path = %path.display(),
                    exception.message = ?e,
                    "Failed to unstage a path in a batch"
                );
                failed.push(path);
            }
        }
        Ok(failed)
    })
    .await
}

/// Discard the workspace's staged changes for `path`, including the staged edits held in a data
/// frame's DuckDB index, and return whether it had any. Editing the path again re-indexes it from
/// the committed file. A staged entry that can't be decoded is discarded like any other. Does not
/// wait for the lock when `path` has nothing staged and the workspace's staged db is open or absent.
pub async fn unstage(workspace: &Workspace, path: &Path) -> Result<bool, OxenError> {
    let path = path.to_path_buf();
    if !any_staged(workspace, std::slice::from_ref(&path)).await? {
        return Ok(false);
    }
    repo_locks::with_workspace_lock_blocking(workspace, move |workspace, guard| {
        let staged_db = get_staged_db_manager(&workspace.workspace_repo)?;
        unstage_locked(workspace, &staged_db, &path, guard)
    })
    .await
}

/// Whether any of `paths` might have a staged entry, checked without `workspace`'s lock. Without
/// the lock, the workspace may be deleted at any moment, so the check never opens its staged db: a
/// path counts as staged when the staged db exists but has no open handle to read through, or
/// when the check fails, and the locked pass that follows settles it.
async fn any_staged(workspace: &Workspace, paths: &[PathBuf]) -> Result<bool, OxenError> {
    let workspace_repo = workspace.workspace_repo.clone();
    let paths = paths.to_vec();
    Ok(tasks::spawn_blocking(move || {
        let Some(staged_db) = live_staged_db_manager(&workspace_repo) else {
            return util::fs::oxen_hidden_dir(&workspace_repo.path)
                .join(STAGED_DIR)
                .join("CURRENT")
                .try_exists()
                .unwrap_or(true);
        };
        paths.iter().any(|path| {
            let staged = util::fs::path_relative_to_dir(path, &workspace_repo.path)
                .and_then(|path| staged_db.exists(&path));
            !matches!(staged, Ok(false))
        })
    })
    .await?)
}

/// [`unstage`] for a caller that holds `workspace`'s lock. A path with nothing staged keeps its
/// data frame index.
fn unstage_locked(
    workspace: &Workspace,
    staged_db: &StagedDBManager,
    path: &Path,
    _guard: &WorkspaceGuard,
) -> Result<bool, OxenError> {
    let path = util::fs::path_relative_to_dir(path, &workspace.workspace_repo.path)?;
    if !staged_db.exists(&path)? {
        return Ok(false);
    }
    // Drop the index first: a failure here leaves the path staged and indexed, which is coherent,
    // where dropping the entry first would leave the discarded edits waiting to be re-staged.
    unindex_if_staged_table(workspace, &path)?;
    staged_db.delete_entry(&path)?;
    Ok(true)
}

pub fn exists(workspace: &Workspace, path: impl AsRef<Path>) -> Result<bool, OxenError> {
    let workspace_repo = &workspace.workspace_repo;
    let path = util::fs::path_relative_to_dir(path.as_ref(), &workspace_repo.path)?;
    get_staged_db_manager(workspace_repo)?.exists(&path)
}

/// The file the workspace has at `path`, a path relative to the repository: the one it stages
/// there, else its base commit's. `None` when it stages the path for removal, or neither has a file
/// there, and `NotAFile` when it stages a directory there. Creates nothing on disk.
pub(crate) fn get_file(workspace: &Workspace, path: &Path) -> Result<Option<FileNode>, OxenError> {
    let staged = match existing_staged_db_manager(&workspace.workspace_repo)? {
        Some(staged_db_manager) => staged_db_manager.read_from_staged_db(path)?,
        None => None,
    };
    match staged {
        Some(staged) if staged.status == StagedEntryStatus::Removed => Ok(None),
        Some(staged) => match staged.node.node {
            EMerkleTreeNode::File(file_node) => Ok(Some(file_node)),
            _ => Err(OxenError::NotAFile(path.to_path_buf().into())),
        },
        None => repositories::tree::get_file_by_path(&workspace.base_repo, &workspace.commit, path),
    }
}

/// SSRF protection: checks whether an IP is non-globally-routable. Covers private,
/// loopback, link-local, and cloud-internal ranges (e.g. CGN used by AWS). Also handles
/// IPv6 encodings that embed IPv4 addresses (mapped, compatible, NAT64) to prevent
/// bypassing the check by encoding a private IPv4 inside an IPv6 address.
fn is_private_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()               // 127.0.0.0/8
                || v4.is_private()         // 10/8, 172.16/12, 192.168/16
                || v4.is_link_local()      // 169.254/16
                || v4.is_multicast()       // 224.0.0.0/4
                || v4.is_documentation()   // 192.0.2/24, 198.51.100/24, 203.0.113/24
                || is_cgn_or_reserved_v4(v4.octets())
        }
        IpAddr::V6(v6) => {
            if v6.is_loopback() || v6.is_unspecified() || v6.is_multicast() {
                return true;
            }
            let segments = v6.segments();
            // fc00::/7 (unique local)
            if segments[0] & 0xfe00 == 0xfc00 {
                return true;
            }
            // fe80::/10 (link-local) and fec0::/10 (deprecated site-local)
            if segments[0] & 0xff80 == 0xfe80 {
                return true;
            }
            // 2001:db8::/32 (documentation)
            if segments[0] == 0x2001 && segments[1] == 0x0db8 {
                return true;
            }
            // 64:ff9b::/96 (well-known NAT64 prefix) embeds an IPv4 address in its last 32 bits,
            // which is checked like any other IPv4 address. The rest of 64:ff9b::/32, including
            // the local-use 64:ff9b:1::/48, is not globally routable.
            if segments[0] == 0x0064 && segments[1] == 0xff9b {
                return segments[2..6] != [0; 4]
                    || is_private_ip(&IpAddr::V4(embedded_v4(segments[6], segments[7])));
            }
            // 2002::/16 (6to4) embeds an IPv4 address in its second and third segments.
            if segments[0] == 0x2002 {
                return is_private_ip(&IpAddr::V4(embedded_v4(segments[1], segments[2])));
            }
            // IPv4-mapped (::ffff:x.x.x.x) and IPv4-compatible (::x.x.x.x)
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_private_ip(&IpAddr::V4(v4));
            }
            if let Some(v4) = v6.to_ipv4() {
                return is_private_ip(&IpAddr::V4(v4));
            }
            false
        }
    }
}

/// The IPv4 address carried in two segments of an IPv6 address.
fn embedded_v4(high: u16, low: u16) -> Ipv4Addr {
    Ipv4Addr::from((u32::from(high) << 16) | u32::from(low))
}

/// Additional reserved IPv4 ranges not covered by std methods
fn is_cgn_or_reserved_v4(octets: [u8; 4]) -> bool {
    // 0.0.0.0/8 ("this network", RFC 791), including the unspecified address 0.0.0.0
    if octets[0] == 0 {
        return true;
    }
    // 240.0.0.0/4 (reserved, RFC 1112), including the broadcast address 255.255.255.255
    if octets[0] >= 240 {
        return true;
    }
    // 100.64.0.0/10 — Shared/CGN (RFC 6598), used internally by cloud providers
    if octets[0] == 100 && (octets[1] & 0xC0) == 64 {
        return true;
    }
    // 192.0.0.0/24 — IETF protocol assignments (RFC 6890)
    if octets[0] == 192 && octets[1] == 0 && octets[2] == 0 {
        return true;
    }
    // 198.18.0.0/15 — Benchmarking (RFC 2544)
    if octets[0] == 198 && (octets[1] & 0xFE) == 18 {
        return true;
    }
    false
}

#[derive(Debug, thiserror::Error)]
enum InvalidUrlError {
    #[error("URL has no host")]
    NoHost,

    #[error("DNS resolution failed for {host}: {source}")]
    DnsResolutionFailed {
        host: String,
        source: std::io::Error,
    },

    #[error("URL resolves to a private/reserved IP address: {0}")]
    PrivateIp(std::net::IpAddr),
}

/// Rejects an address `is_private_ip` reports, except a loopback one when `allow_loopback` is set.
fn check_target_ip(ip: IpAddr, allow_loopback: bool) -> Result<(), InvalidUrlError> {
    if (allow_loopback && ip.is_loopback()) || !is_private_ip(&ip) {
        Ok(())
    } else {
        Err(InvalidUrlError::PrivateIp(ip))
    }
}

/// Rejects a URL with no host, or whose host is a private or reserved IP literal, which the
/// import client connects to without consulting `PublicAddrResolver`.
fn validate_url_host(url: &Url, allow_loopback: bool) -> Result<(), InvalidUrlError> {
    match url.host().ok_or(InvalidUrlError::NoHost)? {
        Host::Domain(_) => Ok(()),
        Host::Ipv4(v4) => check_target_ip(IpAddr::V4(v4), allow_loopback),
        Host::Ipv6(v6) => check_target_ip(IpAddr::V6(v6), allow_loopback),
    }
}

/// Resolves host names for the import client, refusing a name with any private or reserved address.
struct PublicAddrResolver {
    allow_loopback: bool,
}

impl Resolve for PublicAddrResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let allow_loopback = self.allow_loopback;
        Box::pin(async move {
            let host = name.as_str();
            // Port 0 is replaced with the URL's port by the client.
            let addrs: Vec<_> = tokio::net::lookup_host((host, 0))
                .await
                .map_err(|source| InvalidUrlError::DnsResolutionFailed {
                    host: host.to_string(),
                    source,
                })?
                .collect();
            for addr in &addrs {
                check_target_ip(addr.ip(), allow_loopback)?;
            }
            let addrs: Addrs = Box::new(addrs.into_iter());
            Ok(addrs)
        })
    }
}

fn parse_content_disposition_filename(header: &str) -> Option<String> {
    // Look for filename="..." or filename=...
    let lower = header.to_lowercase();
    if let Some(pos) = lower.find("filename=") {
        let rest = &header[pos + 9..];
        if let Some(rest) = rest.strip_prefix('"') {
            // filename="..."
            rest.find('"').map(|end| rest[..end].to_string())
        } else {
            // filename=... (unquoted, until semicolon or end)
            let end = rest.find(';').unwrap_or(rest.len());
            let name = rest[..end].trim();
            if name.is_empty() {
                None
            } else {
                Some(name.to_string())
            }
        }
    } else {
        None
    }
}

fn filename_from_url(url: &Url) -> Option<String> {
    url.path_segments()
        .and_then(|mut segments| segments.next_back())
        .filter(|s| !s.is_empty())
        .and_then(|s| urlencoding::decode(s).ok())
        .map(|s| s.into_owned())
}

fn sanitize_filename(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_whitespace() { '_' } else { c })
        .filter(|&c| c.is_alphanumeric() || c == '.' || c == '-' || c == '_')
        .collect()
}

/// Downloads a file from a user-supplied URL into a workspace directory.
/// Validates the URL scheme, and connects only to addresses that are not private or reserved.
///
/// `allow_loopback` relaxes the SSRF guard for loopback targets for tests.
pub async fn import(
    url: &str,
    auth: &str,
    directory: PathBuf,
    filename: Option<String>,
    workspace: &Workspace,
    allow_loopback: bool,
) -> Result<(), OxenError> {
    let parsed_url =
        Url::parse(url).map_err(|_| OxenError::file_import_error(format!("Invalid URL: {url}")))?;

    let auth_header_value = HeaderValue::from_str(auth)
        .map_err(|_e| OxenError::file_import_error(format!("Invalid header auth value {auth}")))?;

    fetch_file(
        &parsed_url,
        auth_header_value,
        directory,
        filename,
        workspace,
        allow_loopback,
    )
    .await?;

    Ok(())
}

pub async fn upload_zip(
    commit_message: &str,
    user: &User,
    temp_files: Vec<TempFilePathNew>,
    workspace: &Workspace,
    branch: &Branch,
) -> Result<Commit, OxenError> {
    let files = tasks::spawn_blocking(move || {
        let mut files = vec![];
        for temp_file in &temp_files {
            files.extend(decompress_zip(&temp_file.temp_file_path)?);
        }
        Ok::<_, OxenError>(files)
    })
    .await??;
    add_many(workspace, files).await?;

    let data = NewCommitBody {
        message: commit_message.to_string(),
        author: user.name.clone(),
        email: user.email.clone(),
    };

    let res = repositories::workspaces::commit(workspace, &data, &branch.name).await;
    match res {
        Ok(commit) => {
            log::debug!("workspace::commit ✅ success! commit {commit:?}");
            Ok(commit)
        }
        workspace_behind_error @ Err(OxenError::WorkspaceBehind(_)) => {
            log::error!(
                "unable to commit branch {:?}. Workspace behind",
                branch.name
            );
            workspace_behind_error
        }
        Err(err) => {
            log::error!("unable to commit branch {:?}. Err: {}", branch.name, err);
            Err(err)
        }
    }
}

const MAX_REDIRECTS: usize = 10;

/// Fetches a file from the given URL, handling redirects manually for two reasons:
/// 1. Auth credentials are only sent on the first request, not leaked to redirect targets
///    (e.g. HuggingFace redirects to a CDN — we shouldn't send the HF token there)
/// 2. Each redirect target is validated against private/reserved IPs to prevent SSRF
///    via open redirects (an attacker's server could 302 to http://169.254.169.254/)
async fn fetch_file(
    url: &Url,
    auth_header_value: HeaderValue,
    directory: PathBuf,
    caller_filename: Option<String>,
    workspace: &Workspace,
    allow_loopback: bool,
) -> Result<(), OxenError> {
    // Every hop uses this client, which resolves each host itself rather than through a proxy.
    let client = Client::builder()
        .redirect(redirect::Policy::none())
        .dns_resolver(PublicAddrResolver { allow_loopback })
        .no_proxy()
        .build()
        .map_err(|e| OxenError::file_import_error(format!("Failed to build HTTP client: {e}")))?;

    let mut current_url = url.clone();
    let mut response = None;

    for hop in 0..=MAX_REDIRECTS {
        let scheme = current_url.scheme();
        if scheme != "http" && scheme != "https" {
            return Err(OxenError::file_import_error(
                "Only http and https URLs are allowed",
            ));
        }
        validate_url_host(&current_url, allow_loopback)
            .map_err(|e| OxenError::file_import_error(e.to_string()))?;

        let mut req = client.get(current_url.as_str());
        if hop == 0 {
            req = req.header("Authorization", auth_header_value.clone());
        }

        let resp = req.send().await.map_err(|e| {
            // A host `PublicAddrResolver` refused reaches here as the cause of a connect error.
            let refused = successors(e.source(), |&err| err.source())
                .find_map(|err| err.downcast_ref::<InvalidUrlError>());
            OxenError::file_import_error(match refused {
                Some(refused) => refused.to_string(),
                None => format!("Fetch file request failed: {e}"),
            })
        })?;

        let status = resp.status();
        if status.is_redirection() {
            if hop == MAX_REDIRECTS {
                return Err(OxenError::file_import_error("Too many redirects (max 10)"));
            }
            let location = resp
                .headers()
                .get("location")
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| {
                    OxenError::file_import_error("Redirect response missing Location header")
                })?;

            // Resolve relative redirects
            let next_url = current_url
                .join(location)
                .map_err(|e| OxenError::file_import_error(format!("Invalid redirect URL: {e}")))?;

            current_url = next_url;
            continue;
        }

        if !status.is_success() {
            return Err(OxenError::file_import_error(format!(
                "HTTP request failed with status {status}"
            )));
        }

        response = Some(resp);
        break;
    }

    let response = response
        .ok_or_else(|| OxenError::file_import_error("Failed to get a successful response"))?;

    let resp_headers = response.headers();

    let content_type = resp_headers
        .get("content-type")
        .and_then(|h| h.to_str().ok())
        .unwrap_or("application/octet-stream");

    let content_length = response.content_length();
    if let Some(content_length) = content_length
        && content_length > MAX_CONTENT_LENGTH
    {
        return Err(OxenError::file_import_error(format!(
            "Content length {content_length} exceeds maximum allowed size of 1GB"
        )));
    }

    // Resolve filename: caller-specified > Content-Disposition > URL path > UUID
    let raw_filename = caller_filename.clone().unwrap_or_else(|| {
        // caller specified
        resp_headers
            .get("content-disposition")
            .and_then(|h| h.to_str().ok())
            .and_then(parse_content_disposition_filename) // Content-Disposition
            .or_else(|| filename_from_url(&current_url)) // URL path
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()) // UUID
    });

    let filename = sanitize_filename(&raw_filename);
    if filename.is_empty() {
        return Err(OxenError::file_import_error(format!(
            "Could not determine a valid filename for {url}"
        )));
    }
    if util::fs::is_oxen_hidden_dir_name(OsStr::new(&filename)) {
        return Err(OxenError::file_import_error(format!(
            "Cannot import {url} as {filename}, which names a .oxen directory"
        )));
    }

    let is_zip = content_type.contains("zip");

    log::debug!("files::import_file Got filename : {filename:?}");

    let filepath = directory.join(&filename);
    log::debug!("files::import_file got download filepath: {filepath:?}");

    // handle download stream
    let mut stream = response.bytes_stream();
    let mut buffer = BytesMut::new();
    let mut save_path = PathBuf::new();
    let mut bytes_downloaded: u64 = 0;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| OxenError::file_import_error("Error reading file stream"))?;
        let processed_chunk = chunk.to_vec();
        buffer.extend_from_slice(&processed_chunk);
        bytes_downloaded += processed_chunk.len() as u64;

        if bytes_downloaded > MAX_CONTENT_LENGTH {
            delete_file(workspace, &filepath)?;
            return Err(OxenError::file_import_error(
                "Content length exceeds maximum allowed size of 1GB",
            ));
        }
        if buffer.len() > BUFFER_SIZE_THRESHOLD {
            save_path = save_stream(workspace, &filepath, buffer.split().freeze().to_vec())
                .await
                .map_err(|e| {
                    OxenError::file_import_error(format!(
                        "Error occurred when saving file stream: {e}"
                    ))
                })?;
        }
    }

    if !buffer.is_empty() {
        save_path = save_stream(workspace, &filepath, buffer.freeze().to_vec())
            .await
            .map_err(|e| {
                OxenError::file_import_error(format!("Error occurred when saving file stream: {e}"))
            })?;
    }
    log::debug!("workspace::files::import_file save_path is {save_path:?}");

    // check if the file size matches
    if let Some(content_length) = content_length {
        let bytes_written = if save_path.exists() {
            util::fs::metadata(&save_path)?.len()
        } else {
            0
        };

        log::debug!(
            "workspace::files::import_file has written {bytes_written:?} bytes. It's expecting {content_length:?} bytes"
        );

        if bytes_written != content_length {
            return Err(OxenError::file_import_error(
                "Content length does not match. File incomplete.",
            ));
        }
    }

    // decompress and stage file
    let files = if is_zip {
        tasks::spawn_blocking(move || decompress_zip(&save_path)).await??
    } else {
        vec![save_path]
    };
    add_many(workspace, files).await
}

fn delete_file(workspace: &Workspace, path: impl AsRef<Path>) -> Result<(), OxenError> {
    let path = path.as_ref();
    let workspace_repo = &workspace.workspace_repo;
    let relative_path = util::fs::path_relative_to_dir(path, &workspace_repo.path)?;
    let full_path = workspace_repo.path.join(&relative_path);

    if full_path.exists() {
        std::fs::remove_file(&full_path).map_err(|e| {
            OxenError::file_import_error(format!(
                "Failed to remove file {}: {}",
                full_path.display(),
                e
            ))
        })?;
    }
    Ok(())
}

pub async fn save_stream(
    workspace: &Workspace,
    filepath: &PathBuf,
    chunk: Vec<u8>,
) -> Result<PathBuf, OxenError> {
    // This function append and save file chunk
    log::debug!(
        "liboxen::workspace::files::save_stream writing {} bytes to file",
        chunk.len()
    );

    let workspace_dir = workspace.dir();

    log::debug!("liboxen::workspace::files::save_stream Got workspace dir: {workspace_dir:?}");

    let full_dir = workspace_dir.join(filepath);

    log::debug!("liboxen::workspace::files::save_stream Got full dir: {full_dir:?}");

    if let Some(parent) = full_dir.parent() {
        std::fs::create_dir_all(parent)?;
    }

    log::debug!(
        "liboxen::workspace::files::save_stream successfully created full dir: {full_dir:?}"
    );

    let full_dir_cpy = full_dir.clone();

    let mut file = tasks::spawn_blocking(move || {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(full_dir_cpy)
    })
    .await
    .map_err(|e| OxenError::basic_str(format!("spawn_blocking join error: {e}")))??;

    log::debug!("liboxen::workspace::files::save_stream is writing to file: {file:?}");

    tasks::spawn_blocking(move || file.write_all(&chunk).map(|_| file))
        .await
        .map_err(|e| OxenError::basic_str(format!("spawn_blocking join error: {e}")))??;

    Ok(full_dir)
}

/// Extracts the archive into the directory that holds it, leaving out the `__MACOSX` directories
/// where macOS keeps resource forks, then removes the archive whether or not extraction succeeded.
/// Blocks.
pub fn decompress_zip(zip_filepath: &PathBuf) -> Result<Vec<PathBuf>, OxenError> {
    let extracted = extract_zip(zip_filepath);
    log::debug!("files::decompress_zip removing zip file: {zip_filepath:?}");
    let removed = std::fs::remove_file(zip_filepath);
    let files = extracted?;
    removed?;
    Ok(files)
}

/// Whether the zip entry `name` is in a `__MACOSX` directory, which is never extracted.
fn is_macos_metadata(name: &Path) -> bool {
    name.iter().any(|part| part == "__MACOSX")
}

fn extract_zip(zip_filepath: &Path) -> Result<Vec<PathBuf>, OxenError> {
    // File unzipped into the same directory
    let mut files: Vec<PathBuf> = vec![];
    let file = File::open(zip_filepath)?;
    let mut archive = ZipArchive::new(file)
        .map_err(|e| OxenError::basic_str(format!("Failed to access zip file: {e}")))?;

    // Calculate total uncompressed size
    let mut total_size: u64 = 0;
    for i in 0..archive.len() {
        let zip_file = archive.by_index(i).map_err(|e| {
            OxenError::basic_str(format!("Failed to access zip file at index {i}: {e}"))
        })?;

        let name = zip_file.mangled_name().map_err(|e| {
            OxenError::basic_str(format!("Failed to read the name of zip entry {i}: {e}"))
        })?;
        // Refuse the whole archive before anything is written if any entry would be refused.
        util::fs::normalize_relative_path(&name)?;
        if is_macos_metadata(&name) {
            continue;
        }

        let uncompressed_size = zip_file.size();
        let compressed_size = zip_file.compressed_size();

        // Check individual file compression ratio
        if let Some(compression_ratio) = uncompressed_size.checked_div(compressed_size) {
            if compression_ratio > MAX_COMPRESSION_RATIO {
                return Err(OxenError::basic_str(format!(
                    "Suspicious zip compression ratio: {compression_ratio} detected"
                )));
            }
        } else if uncompressed_size > 0 {
            // If compressed size is 0 but uncompressed isn't, that's suspicious
            return Err(OxenError::basic_str(
                "Suspicious zip file: compressed size is 0 but uncompressed size is not",
            ));
        }
        // If both are 0, it's likely a directory entry, which is fine

        total_size += uncompressed_size;

        // Check total size limit
        if total_size > MAX_DECOMPRESSED_SIZE {
            return Err(OxenError::file_import_error(
                "Decompressed size exceeds size limit of 1GB",
            ));
        }
    }

    log::debug!("liboxen::files::decompress_zip zip filepath is {zip_filepath:?}");

    // Get the canonical (absolute) path of the parent directory
    let parent = match zip_filepath.parent() {
        Some(p) => crate::util::fs::canonicalize(p)?,
        None => std::env::current_dir()?,
    };

    // iterate thru zip archive and save the decompressed file
    let mut buffer = vec![0; BUFFER_SIZE_THRESHOLD];
    for i in 0..archive.len() {
        let mut zip_file = archive.by_index(i).map_err(|e| {
            OxenError::basic_str(format!("Failed to access zip file at index {i}: {e}"))
        })?;

        let mut zipfile_name = zip_file.mangled_name().map_err(|e| {
            OxenError::basic_str(format!("Failed to read the name of zip entry {i}: {e}"))
        })?;
        if is_macos_metadata(&zipfile_name) {
            continue;
        }

        // Sanitize filename
        if let Some(zipfile_name_str) = zipfile_name.to_str()
            && zipfile_name_str.chars().any(|c| c.is_whitespace())
        {
            let new_name = zipfile_name_str
                .chars()
                .map(|c| if c.is_whitespace() { '_' } else { c })
                .collect::<String>();
            zipfile_name = PathBuf::from(new_name);
        }

        // Validate path components to prevent directory traversal
        let safe_path = util::fs::normalize_relative_path(&zipfile_name)?;
        let outpath = parent.join(&safe_path);

        // Verify the final path is within the parent directory
        if !outpath.starts_with(&parent) {
            return Err(OxenError::basic_str(format!(
                "Attempted path traversal detected: {outpath:?}"
            )));
        }

        log::debug!("files::decompress_zip unzipping file to: {outpath:?}");

        if let Some(outdir) = outpath.parent() {
            util::fs::create_dir_all(outdir)?;
        }

        if zip_file.is_dir() {
            util::fs::create_dir_all(&outpath)?;
        } else {
            let mut outfile = File::create(&outpath)?;

            loop {
                let n = zip_file.read(&mut buffer)?;
                if n == 0 {
                    break;
                }
                outfile.write_all(&buffer[..n])?;
            }
        }

        files.push(outpath.clone());
    }

    Ok(files)
}

async fn add_many_locked(
    workspace: &Workspace,
    paths: Vec<PathBuf>,
    _guard: &WorkspaceGuard,
) -> Result<(), OxenError> {
    let mtime_tolerance = workspace.base_repo.mtime_tolerance().await;
    let ws = workspace.clone();
    let files =
        tasks::spawn_blocking(move || checked_statuses(&ws, &paths, mtime_tolerance)).await??;

    // A file the commit has at its path is stored only when the store has lost the commit's copy.
    let version_store = workspace.base_repo.version_store();
    let committed_hashes: Vec<String> = files
        .iter()
        .filter(|file| file.status == StagedEntryStatus::Unmodified)
        .map(|file| file.hash.to_string())
        .collect();
    let lost = version_store
        .find_missing_versions(&committed_hashes)
        .await?;
    let lost: HashSet<String> = lost.into_iter().collect();
    let to_store = files
        .iter()
        .filter(|file| {
            file.status != StagedEntryStatus::Unmodified || lost.contains(&file.hash.to_string())
        })
        .map(|file| (file.hash, file.data_path.clone()))
        .collect();
    store_all_versions_from_paths(&*version_store, to_store).await?;

    let workspace = workspace.clone();
    tasks::spawn_blocking(move || stage_files(&workspace, files)).await?
}

/// The status of the file at each of `paths` against `workspace`'s commit, leaving out a path with
/// no file at it. Fails before any is hashed when [`check_file_paths`] refuses one. Blocks while it
/// hashes them in parallel.
fn checked_statuses(
    workspace: &Workspace,
    paths: &[PathBuf],
    mtime_tolerance: Duration,
) -> Result<Vec<FileStatus>, OxenError> {
    let root = &workspace.workspace_repo.path;
    let mut relative_paths = vec![];
    // Grouped by directory, so each directory's committed files are read once
    let mut by_dir: HashMap<PathBuf, Vec<PathBuf>> = HashMap::new();
    for path in paths {
        let relative_path = path_relative_to_dir(path, root)?;
        let data_path = root.join(&relative_path);
        if !data_path.is_file() {
            tracing::debug!(
                oxen.file_path = %relative_path.display(),
                "Skipping a workspace add of a path that is not a file"
            );
            continue;
        }
        let dir = relative_path.parent().unwrap_or(Path::new(""));
        by_dir.entry(dir.to_path_buf()).or_default().push(data_path);
        relative_paths.push(relative_path);
    }
    if by_dir.is_empty() {
        return Ok(vec![]);
    }

    let (repo, commit) = (&workspace.base_repo, &workspace.commit);
    let dir_hashes = CommitMerkleTree::dir_hashes(repo, commit)?;
    for checked in check_file_paths(workspace, &relative_paths, &dir_hashes)? {
        checked?;
    }
    let statuses: Vec<Vec<FileStatus>> = by_dir
        .into_par_iter()
        .map(|(dir, files)| {
            let dir_node = get_dir_with_children(repo, commit, dir, Some(&dir_hashes))?;
            files
                .into_par_iter()
                .map(|data_path| {
                    let file_name = data_path.file_name().unwrap_or_default().to_string_lossy();
                    let file_node = get_file_node(&dir_node, &*file_name)?;
                    status_against_node(file_node, &data_path, mtime_tolerance)
                })
                .collect()
        })
        .collect::<Result<_, OxenError>>()?;
    Ok(statuses.into_iter().flatten().collect())
}

fn p_rm(workspace: &Workspace, path: &Path) -> Result<Vec<ErrorFileInfo>, OxenError> {
    log::debug!("p_rm: deleting file {path:?}");
    let base_repo = &workspace.base_repo;
    let workspace_repo = &workspace.workspace_repo;
    let commit = &workspace.commit;
    let relative_path = util::fs::path_relative_to_dir(path, &workspace_repo.path)?;

    let parent_path = path.parent().unwrap_or(Path::new(""));
    let maybe_dir_node =
        repositories::tree::get_dir_with_children(base_repo, commit, parent_path, None)?;

    let file_name = util::fs::path_relative_to_dir(path, parent_path)?;
    let seen_dirs = Arc::new(Mutex::new(HashSet::new()));
    let mut err_files: Vec<ErrorFileInfo> = vec![];
    if let Some(mut file_node) = get_file_node(&maybe_dir_node, &file_name)? {
        file_node.set_name(&path.to_string_lossy());
        err_files.extend(core::v_latest::rm::remove_file_with_db_manager(
            workspace_repo,
            &relative_path,
            &file_node,
            &seen_dirs,
        )?);
        unindex_if_staged_table(workspace, &relative_path)?;
    } else if has_dir_node(&maybe_dir_node, &file_name)? {
        if let Some(dir_node) = repositories::tree::get_dir_with_children_recursive(
            base_repo,
            commit,
            &relative_path,
            None,
        )? {
            core::v_latest::rm::remove_dir_with_db_manager(
                workspace_repo,
                &dir_node,
                &relative_path,
                &seen_dirs,
            )?;
            // remove_dir_with_db_manager stages every file under the dir for removal, so each of
            // them needs its index dropped too.
            let parent_path = relative_path.parent().unwrap_or(Path::new(""));
            let mut committed = HashSet::new();
            for (child_path, node) in dir_node.list_files_and_dirs()? {
                let child_path = parent_path.join(child_path);
                if let EMerkleTreeNode::File(_) = &node.node {
                    unindex_if_staged_table(workspace, &child_path)?;
                }
                committed.insert(child_path);
            }
            unstage_entries_under(workspace, &relative_path, &committed)?;
        };
    } else if !unstage_entries_under(workspace, &relative_path, &HashSet::new())? {
        err_files.push(ErrorFileInfo {
            hash: "".to_string(),
            path: Some(path.to_path_buf()),
            error: "Nothing is committed or staged at this path".to_string(),
        });
    }

    Ok(err_files)
}

/// Unstage every staged entry at or below `path` that is not in `committed`, then drop the
/// staged-only directory markers above `path` left with nothing under them. Returns whether
/// anything was staged at or below `path`.
fn unstage_entries_under(
    workspace: &Workspace,
    path: &Path,
    committed: &HashSet<PathBuf>,
) -> Result<bool, OxenError> {
    let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
    // One guard over the reads and the write: `begin_write` doesn't exclude other writers.
    let db = staged_db_manager.lock_for_write();
    let entries = staged_entries_under(path, &db)?;
    if entries.is_empty() {
        return Ok(false);
    }
    let mut batch = StagedWriteBatch::default();
    for (entry_path, entry) in entries {
        if committed.contains(&entry_path) {
            continue;
        }
        if entry.node.is_file() {
            unindex_if_staged_table(workspace, &entry_path)?;
        }
        batch.delete_entry(&entry_path);
    }
    prune_empty_staged_dirs(workspace, &db, &mut batch, path)?;
    batch.write(&db)?;
    Ok(true)
}

/// Add to `batch` deletions of the staged directory markers above `path` that name no committed
/// directory and will have no staged entries left under them once `batch` is written, so a commit
/// does not create them as empty directories.
fn prune_empty_staged_dirs(
    workspace: &Workspace,
    db: &RwLockWriteGuard<DB>,
    batch: &mut StagedWriteBatch,
    path: &Path,
) -> Result<(), OxenError> {
    for dir in path.ancestors().skip(1) {
        if dir == Path::new("")
            || repositories::tree::has_dir(&workspace.base_repo, &workspace.commit, dir)?
            || batch
                .entries_under(db, dir)?
                .iter()
                .any(|(entry_path, _)| entry_path != dir)
        {
            break;
        }
        batch.delete_entry(dir);
    }
    Ok(())
}

/// Drop the staged DuckDB table of the data frame at `path`, if it has one. A path staged for
/// removal or unstaged must not keep an editable index: a later row or column edit would re-stage
/// the file as `Modified`, which would undo the removal or bring back the discarded edits. A path
/// staged with new content must not keep one either, since a commit would write its rows over the
/// new content.
pub(crate) fn unindex_if_staged_table(workspace: &Workspace, path: &Path) -> Result<(), OxenError> {
    if repositories::workspaces::data_frames::has_staged_table(workspace, path)? {
        tracing::debug!(
            oxen.file_path = %path.display(),
            "Dropping the staged index of a data frame"
        );
        repositories::workspaces::data_frames::drop_staged_table(workspace, path)?;
    }
    Ok(())
}

/// The file at `path` in the commit the workspace is on now, given `committed`, the file there in
/// `workspace.commit`, which `workspace` may have loaded before commits that have landed since.
/// Call it under the staged db's lock before staging the committed file: a data frame's index
/// matches the files of the last commit that wrote it out, so an edit that stages an earlier
/// commit's file would count the index as another file's.
pub(super) fn current_committed_file(
    workspace: &Workspace,
    path: &Path,
    committed: Option<FileNode>,
) -> Result<Option<FileNode>, OxenError> {
    let commit_id = repositories::workspaces::read_config(&workspace.dir())?
        .ok_or_else(|| OxenError::WorkspaceNotFound(workspace.id.as_str().into()))?
        .workspace_commit_id;
    if commit_id == workspace.commit.id {
        return Ok(committed);
    }
    let commit = repositories::commits::get_by_id(&workspace.base_repo, &commit_id)?
        .ok_or_else(|| OxenError::commit_id_does_not_exist(&commit_id))?;
    repositories::tree::get_file_by_path(&workspace.base_repo, &commit, path)
}

fn p_modify_file(workspace: &Workspace, path: &Path) -> Result<(), OxenError> {
    let committed =
        repositories::tree::get_file_by_path(&workspace.base_repo, &workspace.commit, path)?;
    // Stamping each edit's time changes the staged node, so a commit that read it before this edit
    // leaves the path staged for the next commit.
    let edited_at = FileTime::now();

    let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
    staged_db_manager.edit_staged_node(path, |staged| {
        // A path staged as modified stays modified whatever the commit has.
        let committed = match &staged {
            Some(staged) if staged.status == StagedEntryStatus::Modified => None,
            _ => current_committed_file(workspace, path, committed)?,
        };
        let (mut file_node, status) = match (staged, committed) {
            // The edit applies to what the workspace stages, which may have replaced the committed
            // file (an upload or a copy) or edited its metadata, and keeps its content hash, which
            // the data frame's index was built from. `edit_staged_node` refuses a path staged for
            // removal. A path the commit has is staged as modified, and one only the workspace has,
            // such as a copy, stays staged as it was added.
            (Some(staged), committed) => {
                let status = match committed {
                    Some(_) => StagedEntryStatus::Modified,
                    None => staged.status,
                };
                (staged.node.file()?, status)
            }
            (None, Some(mut file_node)) => {
                file_node.set_name(&path.to_string_lossy());
                (file_node, StagedEntryStatus::Modified)
            }
            (None, None) => return Err(OxenError::basic_str("file not found in head commit")),
        };
        file_node.set_last_modified(edited_at.unix_seconds(), edited_at.nanoseconds());
        log::debug!("p_modify_file file_node: {file_node}");
        Ok(StagedMerkleTreeNode {
            status,
            node: MerkleTreeNode::from_file(file_node),
        })
    })?;
    Ok(())
}

fn has_dir_node(
    dir_node: &Option<MerkleTreeNode>,
    path: impl AsRef<Path>,
) -> Result<bool, OxenError> {
    if let Some(node) = dir_node {
        if let Some(node) = node.get_by_path(path)? {
            if let EMerkleTreeNode::Directory(_dir_node) = &node.node {
                Ok(true)
            } else {
                Ok(false)
            }
        } else {
            Ok(false)
        }
    } else {
        Ok(false)
    }
}

/// Move or rename a file or directory within a workspace.
/// Each moved file's old path is staged as "Removed" (or unstaged, if it exists only in the
/// workspace) and its new path as "Added", and a data frame's index moves with it. A directory
/// moves every live file under it. Refuses either path if it leaves the workspace or is empty, and a
/// destination the commit already has or the workspace stages.
pub async fn mv(workspace: &Workspace, path: &Path, new_path: &Path) -> Result<(), OxenError> {
    let path = util::fs::validate_and_normalize_path(path)?;
    let new_path = util::fs::validate_and_normalize_path(new_path)?;
    repo_locks::with_workspace_lock_blocking(workspace, move |workspace, _| {
        mv_sync(workspace, &path, &new_path)
    })
    .await
}

/// The sync core of [`mv`]: Merkle reads and staged-db writes, all under one blocking hop.
fn mv_sync(workspace: &Workspace, path: &Path, new_path: &Path) -> Result<(), OxenError> {
    if new_path.starts_with(path) {
        return Err(OxenError::MoveIntoItself(path.to_path_buf().into()));
    }

    let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
    // One guard from the first read to the batch write: `begin_write` doesn't exclude other
    // writers, so a stage landing in between would be overwritten or left behind by the move.
    let db = staged_db_manager.lock_for_write();
    refuse_destination_under_file(workspace, new_path, |p| read_from_db(&db, p))?;

    let staged_file = match read_from_db(&db, path)? {
        // Moving it would restore content the workspace already deleted, as edits to removed paths
        // also refuse. A committed directory the workspace removed or moved away is staged so too.
        Some(entry) if entry.status == StagedEntryStatus::Removed => {
            return Err(OxenError::PathStagedForRemoval(path.to_path_buf().into()));
        }
        Some(entry) if !entry.node.is_dir() => Some(entry.node.file()?),
        _ => None,
    };
    let source_in_base =
        repositories::tree::get_file_by_path(&workspace.base_repo, &workspace.commit, path)?;
    let source_exists_in_base = source_in_base.is_some();

    if let Some(file_node) = staged_file.or(source_in_base) {
        refuse_destination(workspace, new_path, |p| Ok(read_from_db(&db, p)?.is_some()))?;
        let mut batch = StagedWriteBatch::default();
        mv_file_node(
            &mut batch,
            path,
            new_path,
            &file_node,
            source_exists_in_base,
        );
        return write_moving_indexes(workspace, &db, batch, &[(path, new_path)]);
    }

    mv_dir(workspace, &db, path, new_path)
}

/// What a copy does when a file is already at its destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IfExists {
    /// Refuse the copy.
    Refuse,
    /// Replace the file, committed or staged.
    Replace,
}

/// What a copy did at its destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Copied {
    /// No file was there.
    Added,
    /// The copy replaced a file.
    Replaced,
}

/// Stage a copy of the workspace's file at `path` at `new_path`, taking what the workspace stages
/// for `path` when it stages a change, else the base commit's file. A tabular copy also takes the
/// data frame edits the workspace holds for `path`, and any other copy gets the file without them.
/// The copy shares the source's content, so nothing is uploaded. A copy with a different extension
/// gets the type and metadata an upload of the same bytes to `new_path` would. Refused for a source
/// staged for removal, a destination that is a directory or sits beneath a file, and a file at
/// `new_path` unless `if_exists` is [`IfExists::Replace`].
pub async fn copy(
    workspace: &Workspace,
    path: &Path,
    new_path: &Path,
    if_exists: IfExists,
) -> Result<Copied, OxenError> {
    let (path, new_path) = (path.to_path_buf(), new_path.to_path_buf());
    repo_locks::with_workspace_lock(workspace, move |workspace, _| async move {
        copy_locked(&workspace, &path, &new_path, if_exists).await
    })
    .await
}

async fn copy_locked(
    workspace: &Workspace,
    path: &Path,
    new_path: &Path,
    if_exists: IfExists,
) -> Result<Copied, OxenError> {
    let source = {
        let (workspace, path) = (workspace.clone(), path.to_path_buf());
        tasks::spawn_blocking(move || CopySource::find(&workspace, &path)).await??
    };
    // A data frame's staged edits live in its index, which the commit exports in place of the
    // staged file, so the copy takes the index along. An index of an unstaged file holds no edits.
    let (source, index_source) = match source {
        CopySource::Staged(file) => (file, Some(path.to_path_buf())),
        CopySource::Committed(file) => (file, None),
    };
    let copy = if util::fs::file_extension(path) != util::fs::file_extension(new_path) {
        let mut file = inspect_stored_version(
            workspace,
            new_path.to_path_buf(),
            *source.hash(),
            Some(source.num_bytes()),
            None,
        )
        .await?;
        file.mtime = util::fs::last_modified_time(
            source.last_modified_seconds(),
            source.last_modified_nanoseconds(),
        );
        version_file_node(&workspace.workspace_repo, file, None)?
    } else {
        source
    };
    let (workspace, path, new_path) = (
        workspace.clone(),
        path.to_path_buf(),
        new_path.to_path_buf(),
    );
    // Only a tabular copy is exported from an index.
    let index_source = index_source.filter(|_| *copy.data_type() == EntryDataType::Tabular);
    tasks::spawn_blocking(move || {
        // Prepared before the staged-db lock is taken, so copying a large index doesn't hold up
        // the workspace.
        let index = match index_source.as_deref() {
            Some(source) => IndexReplacement::prepare(&workspace, Some(source), &new_path)?,
            None => None,
        };
        stage_copy(&workspace, &path, &new_path, copy, if_exists, index)
    })
    .await?
}

/// The file a copy takes its content from.
enum CopySource {
    /// What the workspace stages at the path.
    Staged(FileNode),
    /// The base commit's file, which the workspace stages nothing over.
    Committed(FileNode),
}

impl CopySource {
    /// The file a copy of `path` in `workspace` takes, refusing one staged for removal.
    fn find(workspace: &Workspace, path: &Path) -> Result<Self, OxenError> {
        let staged = get_staged_db_manager(&workspace.workspace_repo)?.read_from_staged_db(path)?;
        match staged {
            Some(entry) if entry.status == StagedEntryStatus::Removed => {
                Err(OxenError::PathStagedForRemoval(path.to_path_buf().into()))
            }
            Some(entry) if !entry.node.is_dir() => Ok(Self::Staged(entry.node.file()?)),
            _ => match repositories::tree::get_node_by_path(
                &workspace.base_repo,
                &workspace.commit,
                path,
            )? {
                Some(MerkleTreeNode {
                    node: EMerkleTreeNode::File(file),
                    ..
                }) => Ok(Self::Committed(file)),
                Some(_) => Err(OxenError::NotAFile(path.to_path_buf().into())),
                None => Err(OxenError::path_does_not_exist(path)),
            },
        }
    }
}

/// Stage `file_node` at `new_path` as a copy of the file at `path`, refusing the copy under the same
/// staged-db guard as the write, and put `index` in place of `new_path`'s data frame index.
fn stage_copy(
    workspace: &Workspace,
    path: &Path,
    new_path: &Path,
    mut file_node: FileNode,
    if_exists: IfExists,
    index: Option<IndexReplacement>,
) -> Result<Copied, OxenError> {
    let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
    let db = staged_db_manager.lock_for_write();
    refuse_destination_under_file(workspace, new_path, |p| read_from_db(&db, p))?;
    let (copied, status) = match if_exists {
        IfExists::Refuse => {
            refuse_destination(workspace, new_path, |p| Ok(read_from_db(&db, p)?.is_some()))?;
            (Copied::Added, StagedEntryStatus::Added)
        }
        IfExists::Replace => {
            replace_destination(workspace, path, new_path, read_from_db(&db, new_path)?)?
        }
    };
    // A copy that brings no index checks for one at `new_path` here, since another copy can
    // install one there before this lock is taken, and installs under this lock too.
    let mut index = match index {
        None => IndexReplacement::prepare(workspace, None, new_path)?,
        some => some,
    };

    file_node.set_name(&new_path.to_string_lossy());
    let mut batch = StagedWriteBatch::default();
    batch.upsert_file_node(new_path, status, &file_node);
    batch.add_parent_directories(new_path);
    if let Some(index) = &mut index {
        index.install()?;
    }
    if let Err(err) = batch.write(&db) {
        if let Some(index) = &mut index {
            index.restore();
        }
        return Err(err);
    }
    // Released first, so deleting the replaced index doesn't hold up the workspace.
    drop(db);
    Ok(copied)
}

/// What copying `path` over `new_path` does there, and the copy's staged status, refusing a
/// directory at `new_path` and a copy onto its own source. `staged` is the workspace's entry at
/// `new_path`.
fn replace_destination(
    workspace: &Workspace,
    path: &Path,
    new_path: &Path,
    staged: Option<StagedMerkleTreeNode>,
) -> Result<(Copied, StagedEntryStatus), OxenError> {
    let committed =
        repositories::tree::get_node_by_path(&workspace.base_repo, &workspace.commit, new_path)?;
    if new_path == path || committed.as_ref().is_some_and(|node| node.is_dir()) {
        return Err(OxenError::DestinationExists(new_path.to_path_buf().into()));
    }
    let copied = match staged {
        Some(entry) if entry.status == StagedEntryStatus::Removed => Copied::Added,
        Some(entry) if entry.node.is_dir() => {
            return Err(OxenError::DestinationAlreadyStaged(
                new_path.to_path_buf().into(),
            ));
        }
        Some(_) => Copied::Replaced,
        None if committed.is_some() => Copied::Replaced,
        None => Copied::Added,
    };
    let status = if committed.is_some() {
        StagedEntryStatus::Modified
    } else {
        StagedEntryStatus::Added
    };
    Ok((copied, status))
}

/// Refuse a copy's or move's destination when the base commit already has it, or else when
/// `is_staged` says the workspace stages something there. The commit comes first because unstaging
/// can't free a committed path, so only a destination that is merely staged gets the answer to
/// unstage it.
fn refuse_destination(
    workspace: &Workspace,
    new_path: &Path,
    is_staged: impl FnOnce(&Path) -> Result<bool, OxenError>,
) -> Result<(), OxenError> {
    if repositories::tree::get_node_by_path(&workspace.base_repo, &workspace.commit, new_path)?
        .is_some()
    {
        return Err(OxenError::DestinationExists(new_path.to_path_buf().into()));
    }
    if is_staged(new_path)? {
        return Err(OxenError::DestinationAlreadyStaged(
            new_path.to_path_buf().into(),
        ));
    }
    Ok(())
}

/// Refuse a destination beneath a file: one the workspace stages, or one in the base commit that
/// the workspace stages nothing over. `staged` reads the workspace's staged entry at a path.
fn refuse_destination_under_file(
    workspace: &Workspace,
    new_path: &Path,
    staged: impl Fn(&Path) -> Result<Option<StagedMerkleTreeNode>, OxenError>,
) -> Result<(), OxenError> {
    for ancestor in new_path.ancestors().skip(1) {
        if ancestor.as_os_str().is_empty() {
            break;
        }
        let is_file = match staged(ancestor)? {
            Some(entry) => entry.status != StagedEntryStatus::Removed && !entry.node.is_dir(),
            None => repositories::tree::get_file_by_path(
                &workspace.base_repo,
                &workspace.commit,
                ancestor,
            )?
            .is_some(),
        };
        if is_file {
            return Err(OxenError::NotADirectory(ancestor.to_path_buf()));
        }
    }
    Ok(())
}

/// Stage the move of one file, given its resolved node (staged, or else committed). The caller
/// checks that nothing is staged at `new_path`.
fn mv_file_node(
    batch: &mut StagedWriteBatch,
    path: &Path,
    new_path: &Path,
    file_node: &FileNode,
    source_exists_in_base: bool,
) {
    let mut new_file_node = file_node.clone();
    new_file_node.set_name(new_path.to_str().unwrap());
    batch.upsert_file_node(new_path, StagedEntryStatus::Added, &new_file_node);

    if source_exists_in_base {
        let mut removed_file_node = file_node.clone();
        removed_file_node.set_name(path.to_str().unwrap());
        batch.upsert_file_node(path, StagedEntryStatus::Removed, &removed_file_node);
        batch.add_parent_directories(path);
    } else {
        batch.delete_entry(path);
    }

    batch.add_parent_directories(new_path);
}

/// Move every live file under the directory `path` (committed in the base commit, staged in the
/// workspace, or both) to the same relative location under `new_path`.
///
/// All or nothing: validation runs before any write, data frame indexes move next (and move back
/// if one fails), and every staged-db change lands in one atomic batch. `db` is held throughout,
/// so nothing called here may take the staged db lock again.
fn mv_dir(
    workspace: &Workspace,
    db: &RwLockWriteGuard<DB>,
    path: &Path,
    new_path: &Path,
) -> Result<(), OxenError> {
    let base_repo = &workspace.base_repo;
    let commit = &workspace.commit;

    let mut committed: HashMap<PathBuf, MerkleTreeNode> = HashMap::new();
    if let Some(dir_node) =
        repositories::tree::get_dir_with_children_recursive(base_repo, commit, path, None)?
    {
        let parent_path = path.parent().unwrap_or(Path::new(""));
        for (child_path, node) in dir_node.list_files_and_dirs()? {
            committed.insert(parent_path.join(child_path), node);
        }
    }
    let staged: HashMap<PathBuf, StagedMerkleTreeNode> =
        staged_entries_under(path, db)?.into_iter().collect();

    let mut files: Vec<(PathBuf, FileNode, bool)> = vec![];
    let mut live_dirs: HashSet<PathBuf> = HashSet::new();
    for (p, node) in &committed {
        if staged
            .get(p)
            .is_some_and(|entry| entry.status == StagedEntryStatus::Removed)
        {
            continue;
        }
        if node.is_dir() {
            live_dirs.insert(p.clone());
        } else if !staged.contains_key(p) {
            files.push((p.clone(), node.file()?, true));
        }
    }
    for (p, entry) in &staged {
        if entry.status == StagedEntryStatus::Removed {
            continue;
        }
        if entry.node.is_dir() {
            live_dirs.insert(p.clone());
        } else {
            let in_base = committed.get(p).is_some_and(|node| !node.is_dir());
            files.push((p.clone(), entry.node.file()?, in_base));
        }
    }
    if files.is_empty() && live_dirs.is_empty() {
        return Err(OxenError::path_does_not_exist(path));
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));

    refuse_destination(workspace, new_path, |p| {
        Ok(!staged_entries_under(p, db)?.is_empty())
    })?;

    // Collecting the components drops the trailing separator `join` appends for `path` itself,
    // whose remainder is empty: a staged `new_path/` is a second spelling of the directory.
    let relocate = |p: &Path| -> Result<PathBuf, OxenError> {
        Ok(new_path.join(p.strip_prefix(path)?).components().collect())
    };

    let moves = files
        .iter()
        .map(|(p, file_node, in_base)| Ok((p.as_path(), relocate(p)?, file_node, *in_base)))
        .collect::<Result<Vec<_>, OxenError>>()?;

    let mut batch = StagedWriteBatch::default();
    for (p, dest, file_node, in_base) in &moves {
        mv_file_node(&mut batch, p, dest, file_node, *in_base);
    }

    // Empty directories have no file to carry their parents across.
    for dir in &live_dirs {
        batch.add_directory(&relocate(dir)?);
    }
    batch.add_parent_directories(new_path);

    // The moves above stage `Added` markers over the source directories. A committed directory
    // is staged as removed (as `rm` of a directory does), and a staged-only one is unstaged, so
    // the source does not survive the commit as an empty directory.
    for (p, entry) in &staged {
        if entry.node.is_dir() && !committed.contains_key(p) {
            batch.delete_entry(p);
        }
    }
    for (p, node) in &committed {
        if let EMerkleTreeNode::Directory(dir_node) = &node.node {
            let mut dir_node = dir_node.clone();
            dir_node.set_name(p.to_string_lossy());
            batch.upsert_staged_node(
                p,
                StagedMerkleTreeNode {
                    status: StagedEntryStatus::Removed,
                    node: MerkleTreeNode {
                        hash: node.hash,
                        node: EMerkleTreeNode::Directory(dir_node),
                        parent_id: node.parent_id,
                        children: vec![],
                    },
                },
            );
        }
    }
    if committed.is_empty() {
        prune_empty_staged_dirs(workspace, db, &mut batch, path)?;
    } else {
        batch.add_parent_directories(path);
    }

    let index_moves: Vec<(&Path, &Path)> = moves
        .iter()
        .map(|(p, dest, _, _)| (*p, dest.as_path()))
        .collect();
    write_moving_indexes(workspace, db, batch, &index_moves)
}

/// Move the data frame index of each `(source, destination)` that has one, then write `batch`. A
/// data frame's staged edits live in its DuckDB index, keyed by path, so when either step fails the
/// indexes already moved go back and nothing is written.
fn write_moving_indexes(
    workspace: &Workspace,
    db: &RwLockWriteGuard<DB>,
    batch: StagedWriteBatch,
    moves: &[(&Path, &Path)],
) -> Result<(), OxenError> {
    let mut moved_indexes = vec![];
    for &(path, dest) in moves {
        match core::v_latest::workspaces::data_frames::move_index(workspace, path, dest) {
            Ok(true) => moved_indexes.push((path, dest)),
            Ok(false) => {}
            Err(err) => {
                restore_indexes(workspace, &moved_indexes);
                return Err(err);
            }
        }
    }
    if let Err(err) = batch.write(db) {
        restore_indexes(workspace, &moved_indexes);
        return Err(err);
    }
    Ok(())
}

/// Best effort: move each `(source, destination)` index back to its source, newest first.
fn restore_indexes(workspace: &Workspace, moved: &[(&Path, &Path)]) {
    for (path, dest) in moved.iter().rev() {
        if let Err(err) = core::v_latest::workspaces::data_frames::move_index(workspace, dest, path)
        {
            tracing::error!(
                oxen.file_path = %path.display(),
                oxen.new_file_path = %dest.display(),
                exception.message = %err,
                "Could not move a data frame index back after a failed move"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use reqwest::dns::Resolve;
    use std::path::Path;
    use std::sync::Arc;

    use super::{
        CommittedFiles, InspectedVersionFile, PublicAddrResolver, VersionFileToStage,
        add_version_files, is_private_ip,
    };
    use crate::core::staged::staged_db_manager::get_staged_db_manager;
    use crate::core::v_latest::workspaces::commit::commit;
    use crate::error::OxenError;
    use crate::model::workspace::Workspace;
    use crate::model::{MerkleHash, NewCommitBody, StagedEntryStatus};
    use crate::repositories;
    use crate::test;
    use crate::util;
    use crate::util::hasher::hash_buffer_128bit;

    #[test]
    fn test_is_private_ip() {
        for ip in [
            "169.254.169.254",
            "169.254.170.2",
            "169.254.170.23",
            "127.0.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.1.1",
            "100.64.0.1",
            "0.0.0.0",
            "0.1.2.3",
            "255.255.255.255",
            "240.0.0.1",
            "224.0.0.1",
            "239.255.255.250",
            "198.18.0.1",
            "192.0.0.1",
            "192.0.2.1",
            "::1",
            "::",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "fec0::1",
            "ff02::1",
            "::ffff:169.254.169.254",
            "::ffff:127.0.0.1",
            "::169.254.169.254",
            "64:ff9b::a9fe:a9fe",
            "64:ff9b::0a00:0001",
            "64:ff9b:1::808:808",
            "2002:a9fe:a9fe::1",
        ] {
            let parsed = ip.parse().expect("test addresses are valid");
            assert!(is_private_ip(&parsed), "{ip} should be private/reserved");
        }
        for ip in [
            "8.8.8.8",
            "1.1.1.1",
            "100.128.0.1",
            "2606:4700:4700::1111",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
            "2002:808:808::1",
        ] {
            let parsed = ip.parse().expect("test addresses are valid");
            assert!(!is_private_ip(&parsed), "{ip} should be public");
        }
    }

    #[tokio::test]
    async fn test_public_addr_resolver_admits_loopback_when_allowed() {
        let addrs: Vec<_> = PublicAddrResolver {
            allow_loopback: true,
        }
        .resolve("localhost".parse().expect("localhost is a valid name"))
        .await
        .expect("allow_loopback admits loopback addresses")
        .collect();
        assert!(!addrs.is_empty());
        assert!(addrs.iter().all(|addr| addr.ip().is_loopback()));
    }

    /// Writes `content` at `name` in `workspace` and stages it.
    async fn stage(workspace: &Workspace, name: &str, content: &str) -> Result<(), OxenError> {
        let path = workspace.workspace_repo.path.join(name);
        util::fs::write_to_path(&path, content)?;
        repositories::workspaces::files::add(workspace, &path).await?;
        Ok(())
    }

    /// The hash of `content`, as an upload computes it.
    fn content_hash(content: &str) -> MerkleHash {
        MerkleHash::new(hash_buffer_128bit(content.as_bytes()))
    }

    /// Prepares `content` as an upload to `name` against `committed`, storing it as an upload does.
    async fn prepare_upload(
        workspace: &Workspace,
        committed: &Arc<CommittedFiles>,
        name: &str,
        content: &'static str,
    ) -> Result<VersionFileToStage, OxenError> {
        let hash = content_hash(content);
        VersionFileToStage::prepare(committed, name.into(), hash, |dst_path| async move {
            let data = Bytes::from_static(content.as_bytes());
            workspace
                .base_repo
                .version_store()
                .store_version(&hash.to_string(), data.clone())
                .await?;
            InspectedVersionFile::from_bytes(dst_path, hash, data)
        })
        .await
    }

    /// An upload prepared against one commit stages against the commit its workspace is on once it
    /// has the lock, so a commit that changes its paths in between neither drops a file nor stages
    /// one as added where the commit has it.
    #[tokio::test]
    async fn test_upload_prepared_before_a_commit_stages_against_it() -> Result<(), OxenError> {
        test::run_one_commit_local_repo_test_async(|repo| async move {
            let head = repositories::commits::head_commit(&repo)?;
            let name = "upload-across-a-commit";
            let workspace = repositories::workspaces::create_with_name(
                &repo,
                &head,
                name,
                Some(name.to_string()),
                true,
            )
            .await?;
            let body = |message: &str| NewCommitBody {
                author: "author".to_string(),
                email: "email".to_string(),
                message: message.to_string(),
            };
            // What the upload sends to each path, which the files were prepared against.
            let (reverted, added, matched) = (
                ("reverted.txt", "committed before the upload"),
                ("added.txt", "uploaded where the commit adds a file"),
                ("matched.txt", "uploaded as the commit adds it"),
            );
            stage(&workspace, reverted.0, reverted.1).await?;
            commit(
                &workspace,
                &body("Commit the file the upload reverts to"),
                "main",
            )
            .await?;
            let workspace = repositories::workspaces::get(&repo, name)?
                .expect("a named workspace outlives its commit");

            let committed = CommittedFiles::load(&workspace).await?;
            let mut files = vec![];
            for (path, content) in [reverted, added, matched] {
                files.push(prepare_upload(&workspace, &committed, path, content).await?);
            }
            assert!(
                matches!(files[0], VersionFileToStage::AlreadyCommitted { .. }),
                "the upload of reverted.txt should be prepared as the commit's content, or this \
                 test no longer reaches the file a commit made stale"
            );

            let child = "added.txt/child";
            let blocked = prepare_upload(&workspace, &committed, child, "child").await?;
            stage(&workspace, reverted.0, "changed by the commit").await?;
            stage(&workspace, added.0, "added by the commit").await?;
            stage(&workspace, matched.0, matched.1).await?;
            let moved_to = commit(&workspace, &body("Change the uploaded paths"), "main").await?;

            // The upload still holds the workspace as it was when the files were prepared.
            let (paths, failed, refused) =
                add_version_files(&workspace, committed.clone(), vec![blocked], vec![]).await?;
            assert!(paths.is_empty());
            assert!(failed.is_empty(), "{failed:?}");
            assert_eq!(refused.len(), 1, "{refused:?}");
            assert_eq!(refused[0].path.as_deref(), Some(Path::new(child)));
            assert_eq!(
                refused[0].error,
                "added.txt would be both a file and a folder."
            );
            assert!(repositories::workspaces::status::status(&workspace)?.is_clean());

            let (paths, err_files, refused) =
                add_version_files(&workspace, committed, files, vec![]).await?;
            assert!(refused.is_empty(), "{refused:?}");
            assert!(
                err_files.is_empty(),
                "every file should stage: {err_files:?}"
            );
            assert_eq!(paths, [reverted.0, added.0, matched.0].map(Path::new));

            let workspace = repositories::workspaces::get(&repo, name)?
                .expect("a named workspace outlives its commit");
            assert_eq!(workspace.commit.id, moved_to.id);
            let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
            for (path, content) in [reverted, added] {
                let staged = staged_db_manager
                    .read_from_staged_db(Path::new(path))?
                    .unwrap_or_else(|| panic!("the upload of {path} should be staged"));
                assert_eq!(
                    staged.status,
                    StagedEntryStatus::Modified,
                    "{path} should stage as a change to the file the commit has there"
                );
                assert_eq!(*staged.node.file()?.hash(), content_hash(content));
            }
            assert!(
                staged_db_manager
                    .read_from_staged_db(Path::new(matched.0))?
                    .is_none(),
                "an upload of the content the commit has should stage nothing"
            );

            Ok(())
        })
        .await
    }
}
