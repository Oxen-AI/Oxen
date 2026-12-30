//! Errors for the oxen library
//!
//! Enumeration for all errors that can occur in the oxen library
//!

use aws_sdk_s3::error::BuildError;
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::SdkError;
use duckdb::arrow::error::ArrowError;
use http::Uri;
use polars::prelude::PolarsError;
use std::fmt::Write;
use std::io;
use std::num::ParseIntError;
use std::path::Path;
use std::path::PathBuf;
use tokio::task::JoinError;
use uuid::Uuid;

use crate::api::requests::RepoNew;
use crate::command::migrate::Direction;
use crate::config::repository_config::RepoConfigError;
use crate::core::db::data_frames::DataFrameError;
use crate::core::db::merkle_node::merkle_node_db::MerkleDbError;
use crate::lmdb::LmdbLayerError;
use crate::model::MerkleHash;
use crate::model::ParsedResource;
use crate::model::Schema;
use crate::model::Workspace;
use crate::model::merkle_tree::merkle_hash::HexHash;
use crate::model::merkle_tree::node_type::InvalidMerkleTreeNodeType;

pub mod path_buf_error;
pub mod string_error;
pub mod strum_ext;

pub use crate::error::path_buf_error::PathBufError;
pub use crate::error::string_error::StringError;

pub const AUTH_TOKEN_NOT_FOUND: &str = "oxen authentication token not found, obtain one from your administrator and configure with:\n\noxen config --auth <HOST> <TOKEN>\n";

#[derive(thiserror::Error, Debug)]
pub enum OxenError {
    //
    // Configuration
    //
    /// The user configuration file cannot be found at $HOME/.config/oxen/user_config.toml
    #[error(
        "oxen not configured, set email and name with:\n\noxen config --name YOUR_NAME --email YOUR_EMAIL\n"
    )]
    UserConfigNotFound,

    //
    // Repo
    //
    /// When an operation assumes a repository exists but it cannot be found.
    #[error("Repository '{0}' not found")]
    RepoNotFound(Box<RepoNew>),

    /// When a namespace or repository name is not a single ordinary path component, so it could
    /// name a location outside the directory repositories live in.
    #[error("Invalid repository identifier: {0}")]
    InvalidRepoIdentifier(StringError),

    /// When a local repository cannot be found at the given path.
    #[error("No oxen repository found at {0}")]
    LocalRepoNotFound(PathBufError),

    /// Error during repository creation: attempt to create a repository that already exists.
    #[error("Repository '{0}' already exists")]
    RepoAlreadyExists(Box<RepoNew>),

    /// Error during repository creation: a repository is already placed by the UUID.
    #[error("Repository UUID {0} is already in use")]
    RepoUuidTaken(Uuid),

    /// Error when creating a repository: repo names are restricted.
    #[error("Invalid repository name '{0}'. Must match [a-zA-Z0-9][a-zA-Z0-9_.-]+")]
    InvalidRepoName(StringError),

    /// Error when creating a repository: namespace names are restricted, and more tightly than
    /// repository names.
    #[error("Invalid namespace name '{0}'. Must match [a-zA-Z0-9][a-zA-Z0-9_-]{{1,49}}")]
    InvalidNamespaceName(StringError),

    #[error(
        "Invalid repository URL. Expecting 3 '/' parts to extract the namespace and repository name in the path of this URL: {0}"
    )]
    NoNamespaceRepoInUrl(Uri),

    #[error("Could not create or find repository [{repo_id}]: {err}\n{body}")]
    FailCreateOrFindRemoteRepo {
        repo_id: String,
        err: serde_json::Error,
        body: String,
    },

    /// An error stemming from an invalid [`RepositoryConfig`] value encountered during parsing or saving.
    #[error("{0}")]
    RepoConfig(#[from] RepoConfigError),

    #[error("Repository not found after attempted transfer")]
    FailedTransfer,

    //
    // Remotes
    //
    /// A remote repository with a given name was not located on the server. `unauthenticated_host`
    /// names the remote's host when no auth token is configured for it: a server may answer 404
    /// rather than 403 for a private repository the caller cannot read.
    #[error("Remote repository not found: {url}")]
    RemoteRepoNotFound {
        url: StringError,
        unauthenticated_host: Option<String>,
    },

    /// A merge cannot occur because there's a conflict with its upstream tracking branch.
    #[error("{0}")]
    UpstreamMergeConflict(StringError),

    /// A workspace commit was attempted while a staged data frame is in a stale
    /// format (indexed by an older version of oxen), or an edit was attempted on a data
    /// frame whose index holds another file's rows, such as one a rebase moved the
    /// workspace past. The caller must re-index or unstage it first, since retrying as-is
    /// cannot succeed.
    #[error("{0}")]
    WorkspaceStaleStagedIndex(StringError),

    /// A prior client-side merge was interrupted before HEAD advanced, and a new merge targets a
    /// different commit than the in-progress one.
    #[error("Merge in progress targeting commit {expected}, but new merge targets {found}.")]
    MergeInProgressMismatch { expected: String, found: String },

    /// A merge would replace a file with a directory, or a directory with a file, at these paths.
    #[error("One branch has a file and the other a directory at these paths, which `oxen merge` can't merge yet:\n\n  {}\n", .0.iter().map(|path| path.to_string_lossy()).collect::<Vec<_>>().join("\n  "))]
    MergeSwapsFileAndDirectory(Vec<PathBuf>),

    /// A commit was attempted to finish a merge that was started on a commit that is not HEAD now.
    #[error("The merge in progress was started on commit {0}, which is no longer checked out")]
    MergeStartedElsewhere(String),

    /// A merge was started while an earlier one that stopped on conflicts is not yet committed.
    #[error("An earlier merge stopped on conflicts and is not committed yet.")]
    MergeNotConcluded,

    /// A commit was attempted while a merge's conflicts at these paths are not resolved.
    #[error("These files still have merge conflicts:\n\n  {}\n", .0.iter().map(|path| path.to_string_lossy()).collect::<Vec<_>>().join("\n  "))]
    UnresolvedMergeConflicts(Vec<PathBuf>),

    /// `oxen merge --abort` was invoked with no merge to abort.
    #[error("No merge in progress to abort.")]
    NoMergeInProgress,

    /// A remote with the given name was not found.
    #[error(
        "No remote named '{0}' is set. You can set a remote by running:\n\noxen config --set-remote '{0}' <url>\n"
    )]
    RemoteNotSet(String),

    /// The repository at a remote's URL reports a different UUID than the one recorded for that
    /// remote, so the URL no longer points at the repository the remote was attached to.
    #[error("Remote '{name}' is attached to repository {recorded}, but {url} reports {reported}.")]
    RemotePointsAtDifferentRepo {
        name: String,
        url: String,
        recorded: Uuid,
        reported: Uuid,
    },

    //
    // Branches/Commits
    //
    /// A branch with a given name was not found in the repository.
    #[error("{0}")]
    BranchNotFound(StringError),

    /// A given revision (commit hash) was not found in the repository.
    #[error("Revision not found: {0}")]
    RevisionNotFound(StringError),

    /// Two revisions share no history, so there is no merge base to compare from.
    #[error("No merge base between {base} and {head}")]
    NoMergeBase { base: String, head: String },

    /// A `base...head` range was given where only `base..head` is supported.
    #[error("Three-dot syntax is not supported here, use {base}..{head}")]
    ThreeDotRangeUnsupported { base: String, head: String },

    /// The repository is empty: it has no commits.
    #[error("No commits found.")]
    NoCommitsFound,

    /// The repository's current branch (head) cannot be located.
    #[error("HEAD not found.")]
    HeadNotFound,

    //
    // Diff errors
    //
    /// The file type is unsupported for data frame operations.
    #[error("{0}")]
    InvalidFileType(StringError),

    /// A diff was requested for a path that neither revision contains. Names the path and both
    /// revisions, none of which the caller could previously tell from the error.
    #[error("{path} does not exist in {base} or in {head}")]
    DiffPathInNeitherRevision {
        path: PathBufError,
        base: String,
        head: String,
    },

    /// A version of a file is too large for a line diff. Names the file.
    #[error(
        "{0} is too large to compare line by line: a line diff takes versions of up to {max_mib} MiB and {max_lines} lines",
        max_mib = crate::constants::MAX_TEXT_DIFF_BYTES / (1024 * 1024),
        max_lines = crate::constants::MAX_TEXT_DIFF_LINES
    )]
    TextDiffTooLarge(PathBufError),

    /// The user supplied a CSV delimiter that was not exactly one byte.
    #[error("Delimiter must be a single character")]
    InvalidDelimiter,

    /// The user supplied an empty CSV quote character.
    #[error("If provided, the quote character must be non-empty")]
    InvalidQuoteChar,

    /// A data frame parameter could not be parsed, or names a range that cannot be read. Carries
    /// the parameter and the value the caller sent, which is what identifies the bad request.
    #[error("Invalid {param} parameter {value:?}: {reason}")]
    InvalidDataFrameParam {
        param: &'static str,
        value: String,
        reason: &'static str,
    },

    //
    // Workspaces
    //
    /// The workspace wasn't found (either locally or on a remote server).
    #[error("Workspace not found: {0}")]
    WorkspaceNotFound(StringError),

    /// No queryable workspace was found.
    #[error("No queryable workspace found")]
    QueryableWorkspaceNotFound,

    /// The workspace is behind the remote repository and cannot be automatically updated.
    #[error("Workspace is behind: {0}")]
    WorkspaceBehind(Box<Workspace>),

    /// A workspace with this name already exists.
    #[error("A workspace with the name '{0}' already exists")]
    WorkspaceAlreadyExists(String),

    /// The operation needs an editable workspace, and this one holds a read-only index of the
    /// commit it was created on.
    #[error("Workspace '{0}' is not editable")]
    WorkspaceNotEditable(String),

    /// An edit targeted a path the workspace has staged for removal. Removal is terminal until
    /// the path is unstaged, so the edit is refused rather than silently undoing the removal.
    #[error("Path is staged for removal: {0}")]
    PathStagedForRemoval(PathBufError),

    /// `oxen rm` targeted a committed path whose removal is already staged, which is untracked.
    #[error("Removal of {0} is already staged")]
    RemovalAlreadyStaged(PathBufError),

    /// `oxen rm` would delete a file whose working copy or staged content differs from HEAD.
    #[error("{0} has changes that `oxen rm` would delete")]
    RmWouldLoseChanges(PathBufError),

    /// `oxen rm --staged` would drop staged content found in neither the working copy nor HEAD.
    #[error("The content staged for {0} differs from both the file and HEAD")]
    RmWouldLoseStagedContent(PathBufError),

    /// The workspace's staged database is in an inconsistent state — the directory
    /// exists but the underlying store cannot be read. Distinct from the clean-empty
    /// case, which yields an empty `StagedData` rather than an error.
    #[error("Workspace '{workspace_id}' staged db is corrupted: {source}")]
    WorkspaceStagedDbCorrupted {
        workspace_id: String,
        source: Box<OxenError>,
    },

    /// A workspace commit's indexed tabular export, at this path in the repository, has no columns
    /// to record, either because no schema can be inferred from it or because the inferred one has
    /// no columns (e.g. every row was staged for removal).
    #[error(
        "Cannot commit data frame {0:?}: the exported file has no tabular columns (it may be empty after row deletions). Refusing to commit a tabular file without columns."
    )]
    TabularExportMissingMetadata(PathBuf),

    /// A committed file is typed as tabular but carries no metadata, so it has no schema to serve
    /// a data frame from. Distinct from [`OxenError::TabularExportMissingMetadata`], which refuses
    /// the commit that would create such a file.
    #[error("{0} has no tabular metadata, so it cannot be read as a data frame")]
    TabularFileMissingMetadata(PathBufError),

    /// Adding a file into a workspace
    #[error("{0}")]
    ImportFileError(StringError),

    /// An error encountered during SQL parsing.
    #[error("{0}")]
    SQLParseError(StringError),

    #[error("{0}")]
    WorkspaceNameIndex(#[from] crate::core::workspaces::workspace_name_index::WsError),

    #[error("Not a real directory: {0}")]
    NotADirectory(PathBuf),

    /// A single-file operation was given a path that resolves to a directory. Carries the path,
    /// which is what identifies the request that got it wrong.
    #[error("Not a single file: {0}")]
    NotAFile(PathBufError),

    /// A commit's tree names a path that would land outside the working tree or inside a `.oxen`
    /// directory, so it is not written there.
    #[error("Path cannot be written to the working tree: {0}")]
    InvalidTreePath(PathBufError),

    /// A path a request or an archive supplied names a location outside the repository's working
    /// tree, so nothing is written there.
    #[error("{path} is outside the working tree: {reason}")]
    PathOutsideWorkingTree {
        path: PathBufError,
        reason: &'static str,
    },

    /// A pushed commit archive holds an entry other than a file or directory in a commit's `dirs`
    /// or `dir_hashes` under `history/<commit_id>/`, so nothing is written for it.
    #[error(
        "Commit archive entry is not a file or directory in a commit's dirs or dir_hashes: {0}"
    )]
    InvalidCommitArchiveEntry(PathBufError),

    /// A path a request supplied normalizes to the repository root where a file path is expected.
    #[error("Expected a file path, but the path is empty")]
    EmptyPath,

    /// A requested image resize or video thumbnail width or height is zero or larger than the
    /// server produces. Carries the parameter and the value the caller sent.
    #[error(
        "The {param} {value} is out of range: a resized image is 1 to {max} pixels on each side",
        max = crate::constants::MAX_RESIZE_DIMENSION
    )]
    InvalidResizeDimension { param: &'static str, value: u32 },

    /// Decoding a JSON document into a data frame would fill more cells than the server allows.
    /// Carries how many it would fill and how many it may.
    #[error("The JSON would fill {cells} data frame cells, over the limit of {limit}")]
    JsonCellsOverLimit { cells: u64, limit: u64 },

    /// An Arrow IPC file points past its own bytes, declares a negative length, or declares more
    /// rows or uncompressed bytes than a data frame read allows. Carries what was wrong.
    #[error("The Arrow file cannot be read as a data frame: {0}")]
    MalformedArrowFile(StringError),

    /// A Parquet file does not end with a footer that decodes as the Parquet format's metadata, or
    /// its footer declares a field as another type than the format's or holds a list longer than
    /// its bytes or than a data frame read allows. Carries what was wrong.
    #[error("The Parquet file cannot be read as a data frame: {0}")]
    MalformedParquetFile(StringError),

    /// A move or rename targeted its own source path or a path inside it.
    #[error("Cannot move {0} into itself")]
    MoveIntoItself(PathBufError),

    /// A move or rename targeted a path that already has a staged entry.
    #[error("Destination already staged: {0}")]
    DestinationAlreadyStaged(PathBufError),

    /// A copy, move, or rename targeted a path its commit already holds, or a copy targeted its own
    /// source.
    #[error("Destination already exists: {0}")]
    DestinationExists(PathBufError),

    #[error("{0} would be both a file and a folder.")]
    FileFolderConflict(PathBufError),

    #[error("No paths to add!")]
    NoPathsToAdd,

    //
    // Resources (paths, uris, etc.)
    //
    /// A resource (entry, path, commit, etc.) was not found.
    #[error("Resource not found: {0}")]
    ResourceNotFound(StringError),

    /// The given path was not found, either in the repository or in the filesystem.
    #[error("Path does not exist: {0}")]
    PathDoesNotExist(PathBufError),

    /// A parsed resource was not found.
    #[error("Resource not found: {0}")]
    ParsedResourceNotFound(PathBufError),

    /// A path was requested in a revision whose tree does not contain it. Names the revision as
    /// well as the path, so a report separates a mistyped path from the wrong revision.
    #[error("{path} does not exist in {revision}")]
    PathNotFoundInRevision {
        path: PathBufError,
        revision: String,
    },

    //
    // Versioning
    //
    /// The repository must be migrated before it can be used.
    /// This is due to the repository being at an older version than the oxen server or client
    /// being used on it.
    #[error("{0}")]
    MigrationRequired(StringError),

    /// The oxen client or server must be updated before it can be used.
    #[error("{0}")]
    OxenUpdateRequired(StringError),

    /// The version is invalid or unsupported.
    #[error("Invalid version: {0}")]
    InvalidVersion(StringError),

    /// The repository was created by an Oxen version this CLI no longer supports.
    #[error("This repository was created by Oxen v{0}, which is no longer supported by this CLI.")]
    UnsupportedRepoVersion(StringError),

    /// The repository at this path stores its Merkle nodes on the filesystem backend, which this
    /// build no longer reads.
    #[error(
        "The repository at {0:?} stores its Merkle nodes on the filesystem backend, which this version of Oxen no longer reads."
    )]
    MerkleNodesOnFilesystem(PathBuf),

    #[error("Unknown migration: {0}")]
    UnknownMigration(String),

    #[error("Migration unimplemented for direction: {0}")]
    MigrationUnimplemented(Direction),

    //
    // Version Store
    /// An error uploading a file to the version store
    #[error("{0}")]
    Upload(StringError),

    /// An error deleting keys
    #[error("delete_objects: some keys failed to delete: {0:?}")]
    DeleteFailure(Vec<(String, String)>),

    /// The version store does not have the data file for the given hash that `oxen restore` is
    /// attempting to copy from.
    #[error("Cannot restore {target_path}: version-store data missing for hash {hash}")]
    VersionStoreDataMissing {
        hash: String,
        target_path: PathBufError,
    },

    /// A read of the version store found no file data for a file hash in the Merkle tree. On the
    /// client, this may mean the content may need to be restored from the server. On the server,
    /// this should never™ happen, but has happened in the past due to bugs (especially via
    /// interrupted pushes) and can be recovered from by re-pushing the content with
    /// "oxen push --missing-files" if the original content is still available.
    #[error("Version store has no data for hash {hash}")]
    VersionStoreBlobMissing { hash: String },

    /// A version store was given a string that is not a version file's hash, so it refused to
    /// turn it into a path. oxen-server maps this to HTTP 400.
    #[error("Not a version file hash: {0}")]
    InvalidVersionHash(StringError),

    /// A caller supplied a storage backend kind that isn't recognized.
    #[error("Unsupported storage kind: {0}")]
    UnsupportedStorageKind(String),

    /// An S3-backed repo's version files were reached without S3 opts (the `s3_bucket` is unset
    /// in the server's TOML, or the repo was opened without the server's opts). On the
    /// repo-create path a missing bucket normally surfaces as a 400 from
    /// `StoragePolicy::resolve()` before construction.
    #[error(
        "S3 storage requested but the server has no S3 opts configured \
         (see `s3_bucket` under [storage] in the server config)"
    )]
    S3BackendMissingServerOpts,

    /// An S3-backed repository is missing the UUID its S3 object prefix is built from.
    #[error(
        "S3-backed repository {0} is missing the repository UUID its S3 object prefix is built from"
    )]
    S3RepoWithoutIdentity(PathBufError),

    /// A storage move found the repository's storage changed after the move loaded it, as when
    /// another move switched it first, so it stopped without switching.
    #[error("The storage of repository {0} changed while its version files were moving")]
    StorageChangedDuringMove(PathBufError),

    /// A storage move was refused because another move of the same repository is still running.
    #[error("Repository {0} is already moving to other storage")]
    StorageMoveInProgress(PathBufError),

    /// `oxen restore` finished with one or more file-restore failures. Aggregated rather than
    /// fail-fast so the rest of the files can still be restored. The vector should be non-empty.
    #[error("{}", format_file_failures("restore", failures))]
    RestoreFailed {
        failures: Vec<(PathBufError, Box<OxenError>)>,
    },

    /// `oxen add` staged every file it could and left out each listed file, at its path relative
    /// to the repository, whose version file could not be stored. The vector is non-empty.
    #[error("{}", format_file_failures("add", failures))]
    AddFailed {
        failures: Vec<(PathBufError, Box<OxenError>)>,
    },

    // Entry
    /// A commit entry is not present in the repository.
    #[error("{0}")]
    CommitEntryNotFound(StringError),

    //
    // Merkle Tree Operations
    //
    /// A failure during serialization or deserialization of a merkle tree node: it has an unknown
    /// u8 marker for its node type.
    #[error("{0}")]
    MerkleTreeError(#[from] InvalidMerkleTreeNodeType),

    /// An error from the on-disk Merkle node database.
    #[error("{0}")]
    MerkleDbError(#[from] MerkleDbError),

    // Attempting to make a commit with no changes from its parent is an error.
    #[error("No changes to commit")]
    NoChanges,

    /// The repository already holds, or is writing, a commit with this id, so a second commit
    /// was refused rather than written under it. Its parents, message, author, email, and second
    /// decide the id, so a retry in a later second gets another one. oxen-server maps this to
    /// HTTP 429 with `Retry-After`.
    #[error("A commit with id {0} already exists or is being written")]
    CommitIdTaken(MerkleHash),

    #[error("No such commit, dir, or vnode Merkle tree node with hash (hex): {0}")]
    MerkleNodeNotFound(HexHash),

    /// An error from the reusable low-level LMDB layer (`crate::lmdb`). Kept as its own enum so
    /// the layer's `heed::Error` payloads stay out of this top-level type; see `LmdbLayerError`.
    #[error(transparent)]
    LmdbLayer(#[from] LmdbLayerError),

    //
    // Schema
    //
    /// The schema is invalid or unsupported for dataframe operations.
    #[error("Invalid schema: {0}")]
    InvalidSchema(Box<Schema>),

    /// The schemas of the data frames are incompatible.
    #[error("Incompatible schemas: {0}")]
    IncompatibleSchemas(Box<Schema>),

    /// An operation is not supported for the the dataframe.
    #[error("{0}")]
    UnsupportedOperation(StringError),

    /// The path exists but is not a tabular data frame, so it has no schema to operate on.
    #[error("Not a tabular data frame: {0}")]
    NotADataFrame(PathBufError),

    //
    // Metadata
    //
    /// Thumbnails can only be created when the ffmpeg feature is enabled.
    #[error(
        "Video thumbnail generation requires the 'ffmpeg' feature to be enabled. Build with --features liboxen/ffmpeg to enable this functionality."
    )]
    ThumbnailingNotEnabled,

    //
    //
    // Wrappers
    //
    //
    /// An error encountered during dataframe operations.
    #[error("{0}")]
    DataFrameError(#[from] crate::core::db::data_frames::DataFrameError),

    /// An error encountered dealing with AWS
    #[error("AWS error: {0}")]
    AwsError(Box<dyn std::error::Error + Send + Sync>),

    /// Wraps the error from std::path::strip_prefix.
    #[error("Error stripping prefix: {0}")]
    StripPrefixError(#[from] std::path::StripPrefixError),

    /// Wraps errors encountered from file reading & writing operations.
    #[error("{0}")]
    IO(#[from] io::Error),

    /// A `create`-shaped filesystem syscall failed at the given path (e.g. opening with
    /// `O_CREAT`, creating a directory tree). Carries the underlying [`io::Error`] so
    /// callers can match on `ErrorKind` (e.g. `AlreadyExists` for `O_EXCL` writers).
    #[error("Could not create file: {0:?}: {1}")]
    FileCreate(PathBuf, #[source] io::Error),

    /// A rename syscall failed when moving `src` to `dst`.
    #[error("Could not rename file from {src:?} to {dst:?}: {source}")]
    FileRename {
        src: PathBuf,
        dst: PathBuf,
        #[source]
        source: io::Error,
    },

    /// Content destined for `path` did not hash to the expected XXH3-128 digest. Returned by
    /// the verified atomic-write helpers in `util::fs` so callers can distinguish "wrong content
    /// arrived" from generic IO failures.
    #[error("Hash mismatch writing {path:?}: expected {expected}, got {actual}")]
    HashMismatch {
        path: PathBuf,
        expected: MerkleHash,
        actual: MerkleHash,
    },

    /// Failed to open the refs RocksDB database at the given path.
    #[error("Failed to open refs database {path:?}: {source}")]
    RefsDbOpenFailed {
        path: PathBuf,
        #[source]
        source: rocksdb::Error,
    },

    /// Tried to create or rename to a branch name that already exists.
    #[error("Branch already exists: {0}")]
    BranchAlreadyExists(String),

    /// Branch name violates the ref-format rules (see git-check-ref-format).
    #[error("'{0}' is not a valid branch name.")]
    InvalidBranchName(String),

    /// A write that moves a branch only from an `expected` head found it at `actual`. A branch
    /// that no longer exists is `BranchNotFound` instead. oxen-server maps this to HTTP 429 with
    /// `Retry-After`, except on `PUT branches/{name}`, which answers 409.
    #[error("Branch '{branch}' head mismatch: expected {expected}, found {actual}")]
    BranchHeadMismatch {
        branch: String,
        expected: String,
        actual: String,
    },

    /// A push refused because the remote branch is at `commit_id`, which the pushed commit does not
    /// descend from, whether the push saw it before uploading or another push moved the branch
    /// there while this one ran. Raised by the client only.
    #[error(
        "Branch '{branch}' on the remote is at commit {commit_id}, which this push does not include"
    )]
    RemoteBranchAhead { branch: String, commit_id: String },

    /// No version upload has this id on this server: it never began, it already finished or
    /// expired, or the server restarted since it began. oxen-server maps this to HTTP 404.
    #[error("Version upload {0} not found")]
    VersionUploadNotFound(StringError),

    /// A part of a version upload that can be stored once the upload catches up: it arrived too far
    /// ahead of the parts before it, an earlier copy of it is still being stored, or the upload is
    /// completing. oxen-server maps this to HTTP 429 with `Retry-After`.
    #[error("Part {part_number} of version upload {upload_id} cannot be stored yet: {reason}")]
    VersionUploadPartDeferred {
        upload_id: String,
        part_number: u64,
        reason: String,
    },

    /// A version upload refused a request it can never accept: a hash or size no upload can have, a
    /// part number out of range, a part of the wrong length, or bytes that do not hash to the file's
    /// hash. oxen-server maps this to HTTP 400.
    #[error("Version upload refused: {0}")]
    VersionUploadRefused(StringError),

    /// Gzipped data inflates past the `limit` bytes its reader allows, which keeps a gzip bomb from
    /// filling memory. oxen-server maps this to HTTP 413.
    #[error("Gzipped data inflates past the {limit} byte limit")]
    GzipTooLarge { limit: u64 },

    /// Encountered when authentication fails. Contains the authentication error message.
    #[error("Authentication failed: {0}")]
    Authentication(StringError),

    /// Wraps errors from the Arrow library, which are encountered in dataframe operations.
    #[error("{0}")]
    ArrowError(#[from] ArrowError),

    /// Wraps errors encountered when trying to serialize TOML data.
    #[error("Configuration error: {0}")]
    TomlSer(#[from] toml::ser::Error),

    /// Wraps errors encountered when deserializing invalid TOML data.
    #[error("Configuration error: {0}")]
    TomlDe(#[from] toml::de::Error),

    /// Wraps errors encountered when parsing malformed URIs.
    #[error("Invalid URI: {0}")]
    URI(#[from] http::uri::InvalidUri),

    /// Wraps errors encountered when parsing malformed URLs.
    #[error("Invalid URL: {0}")]
    URL(#[from] url::ParseError),

    /// Wraps JSON serialization and deserialization errors.
    #[error("JSON error: {0}")]
    JSON(#[from] serde_json::Error),

    /// Wraps any HTTP client errors we encounter.
    #[error("Network error: {0}")]
    HTTP(#[from] reqwest::Error),

    /// Wraps any error we encounter from handling non-UTF-8 strings.
    ///
    /// Most often occurs when interacting with filesystem paths as much
    /// of the oxen codebase relies on paths being valid UTF-8 strings.
    #[error("UTF-8 encoding error: {0}")]
    UTF8Error(#[from] std::str::Utf8Error),

    /// Wraps any error we encounter from converting a byte slice to a UTF-8 string.
    #[error("UTF-8 conversion error: {0}")]
    Utf8ConvError(#[from] std::string::FromUtf8Error),

    /// Wraps any error we encounter from interacting with RocksDB.
    #[error("Database error: {0}")]
    DB(#[from] rocksdb::Error),

    /// Wraps any error we encounter from interacting with DuckDB.
    #[error("Query error: {0}")]
    DUCKDB(#[from] duckdb::Error),

    /// Wraps any error we encounter from interacting with environment variables.
    #[error("Environment variable error: {0}")]
    ENV(#[from] std::env::VarError),

    /// Wraps any error that we get from using the image crate (image processing).
    #[error("Image processing error: {0}")]
    ImageError(#[from] image::ImageError),

    /// Wraps any error that we get from using jwalk (directory traversal).
    #[error("Directory traversal error: {0}")]
    JwalkError(#[from] jwalk::Error),

    /// Wraps any error that we get from parsing malformed glob patterns.
    #[error("Pattern error: {0}")]
    PatternError(#[from] glob::PatternError),

    /// Wraps any error that we encounter when walking paths emitted from a glob pattern.
    #[error("Glob error: {0}")]
    GlobError(#[from] glob::GlobError),

    /// Wraps any error that we get from using polars (dataframe operations).
    #[error("DataFrame error: {0}")]
    PolarsError(#[from] polars::prelude::PolarsError),

    /// Wraps any error that we get from parsing integers from strings.
    #[error("Invalid integer: {0}")]
    ParseIntError(#[from] ParseIntError),

    /// Wraps any error that we get from encoding message pack data.
    #[error("Encode error: {0}")]
    RmpEncodeError(#[from] rmp_serde::encode::Error),

    /// Wraps any error that we get from decoding message pack data.
    #[error("Decode error: {0}")]
    RmpDecodeError(#[from] rmp_serde::decode::Error),

    /// Wraps any error that we get from joining tasks.
    #[error("{context}{cause}")]
    JoinError {
        context: String,
        #[source]
        cause: JoinError,
    },

    /// A synchronization primitive (Mutex/RwLock) was found poisoned because a thread panicked
    /// while holding it. Indicates a bug; should not occur in normal operation.
    #[error("Lock poisoned: {0}")]
    LockPoisoned(StringError),

    /// The process-wide HTTP client cache's `RwLock` was found poisoned. Indicates a panic
    /// occurred while another thread held the write lock; should not occur in normal operation.
    #[error("Internal error: HTTP client cache lock poisoned")]
    ClientCachePoisoned,

    #[error(
        "Cannot push commit '{commit_id}' (\"{commit_message}\"): file data is not available locally.\nThis usually means the repository was cloned without full history.\n{help}"
    )]
    CannotPushShallowClone {
        commit_id: String,
        commit_message: String,
        help: String,
    },

    /// Bulk download (`/versions` QUERY endpoint) failed across all retry attempts. The
    /// `(hash, path)` pairs in the failing batch and the last underlying error are preserved
    /// so end users see which file paths failed and operators can map them back to specific
    /// content blobs.
    #[error(
        "Failed to download {num_files} files after {attempts} attempts: {last_error}\nFailing batch ({num_files} files):{}",
        format_download_entries(entries)
    )]
    DownloadBatchExhausted {
        num_files: usize,
        attempts: u64,
        entries: Vec<(String, PathBuf)>,
        last_error: String,
    },

    /// A download's server has no version file for each of `files`, as `(hash, path)` pairs.
    #[error(
        "The server has no version file for {} of the files asked for:{}",
        files.len(),
        format_missing_files(files)
    )]
    VersionFilesMissingOnServer { files: Vec<(String, PathBuf)> },

    /// The version store could not produce a stream for a specific content hash — usually
    /// because the file is missing on disk (or in object storage) despite the merkle tree
    /// referencing it. The hash is preserved so the failure can be tied to a specific blob
    /// during streaming downloads where HTTP 200 has already been sent.
    #[error("Failed to fetch version {file_hash} from version store: {source}")]
    VersionFetchFailed {
        file_hash: String,
        #[source]
        source: Box<OxenError>,
    },

    /// An HTTP response from oxen-server arrived with a non-success status and a body
    /// that parsed as a structured `OxenResponse`. The HTTP status, request URL, and
    /// human-readable message from the response body are all carried on the variant
    /// so callers can classify the failure (e.g. 4xx as fatal, 5xx as retryable).
    #[error("Err status [{status}] from url {url} [{message}]")]
    HttpStatusError {
        url: String,
        status: http::StatusCode,
        message: String,
    },

    /// An HTTP response arrived with a non-success status but its body wasn't a
    /// structured `OxenResponse` — typically because an intermediate proxy returned
    /// an HTML error page (e.g. a gateway-level 502). Carries the request URL and
    /// HTTP status so callers can classify the failure even though the body is opaque.
    #[error("Could not deserialize response from [{url}]\n{status}")]
    HttpDeserializeError {
        url: String,
        status: http::StatusCode,
    },

    /// A branch-ref advance was rejected because the new commit references merkle nodes or
    /// version blobs that aren't present on the server. Only counts are carried — the recovery
    /// path (`oxen push --missing-files`) re-derives which objects to re-push.
    #[error(
        "Commit references {missing_nodes} merkle node(s) and {missing_versions} version blob(s) the server is missing. Re-push the missing objects with `oxen push --missing-files`."
    )]
    ReachableObjectsMissing {
        missing_nodes: usize,
        missing_versions: usize,
    },
    /// A branch-ref advance was rejected because the new commit's directory-hash index
    /// (`.oxen/history/<id>/dir_hashes`) is absent, so the server can't resolve the commit's tree
    /// by path even when every referenced object is present. A full re-push repopulates it.
    #[error(
        "Commit {commit} is missing its directory index on the server, so its tree can't be served by path. Re-push the commit to repopulate the index."
    )]
    DirHashIndexMissing { commit: String },

    /// An `OxenResponse` arrived with `status == "warning"`: the request succeeded but
    /// the server attached an advisory message.
    #[error("Remote Warning: {0}")]
    RemoteWarning(StringError),

    /// An `OxenResponse` arrived with a `status` field that's neither "success",
    /// "warning", nor "error" — indicating a protocol mismatch between client and
    /// server, or a server-side bug.
    #[error("Unknown status [{0}]")]
    UnknownRemoteResponseStatus(StringError),

    #[error("{0}")]
    Strum(#[from] strum::ParseError),

    //
    // Fallback
    //
    // Legacy generic string error. Prefer InternalError for internal errors that no caller acts on,
    // or a structured variant when the error is inspected or can reach the public liboxen API.
    #[error("{0}")]
    Basic(StringError),

    // String fallback for internal errors that are never inspected and never reach the public
    // liboxen API.
    #[error("{0}")]
    InternalError(StringError),

    /// A whole-repo exclusive lock (migration / maintenance) is held, so a write was refused.
    /// oxen-server maps this to HTTP 429 with `Retry-After`; the client should retry shortly.
    #[error("{0}")]
    LockTimeout(StringError),
}

/// One line for each of a bulk download's files, each starting with a newline. Lists the file path
/// first (most useful to end users) and the content hash second (most useful to operators chasing
/// the failure server-side).
fn format_download_entries(entries: &[(String, PathBuf)]) -> String {
    let mut out = String::new();
    for (hash, path) in entries {
        let _ = write!(out, "\n  {} (hash: {hash})", path.display());
    }
    out
}

/// How many of [`OxenError::VersionFilesMissingOnServer`]'s files its message lists: 20.
const MISSING_FILES_LISTED: usize = 20;

/// The first [`MISSING_FILES_LISTED`] of `files`, one line each as [`format_download_entries`]
/// gives them, and how many more there are.
fn format_missing_files(files: &[(String, PathBuf)]) -> String {
    let listed = files.len().min(MISSING_FILES_LISTED);
    let mut out = format_download_entries(&files[..listed]);
    if files.len() > listed {
        let _ = write!(out, "\n  and {} more", files.len() - listed);
    }
    out
}

/// Whether an HTTP status code, if seen on a failed request, indicates the request
/// won't succeed on retry. 4xx is fatal *except* for 408 (Request Timeout) and 429
/// (Too Many Requests) — both are conventionally retryable per HTTP semantics.
fn is_fatal_http_status(status: http::StatusCode) -> bool {
    if status == http::StatusCode::REQUEST_TIMEOUT || status == http::StatusCode::TOO_MANY_REQUESTS
    {
        return false;
    }
    status.is_client_error()
}

/// Multi-line render for [`OxenError::RestoreFailed`] and [`OxenError::AddFailed`]. Each failed
/// file is listed with its underlying error so users see every problem at once.
fn format_file_failures(action: &str, failures: &[(PathBufError, Box<OxenError>)]) -> String {
    let mut out = format!("Failed to {action} {} file(s):", failures.len());
    for (path, err) in failures {
        // Indent each entry
        let rendered = err.to_string();
        let mut lines = rendered.lines();
        if let Some(first) = lines.next() {
            let _ = write!(out, "\n  {path}: {first}");
        } else {
            let _ = write!(out, "\n  {path}:");
        }
        // Indent each subsequent line of the error message even further
        for line in lines {
            let _ = write!(out, "\n    {line}");
        }
    }
    out
}

impl OxenError {
    //
    //
    // User-Facing
    //
    //

    /// Returns a user-facing hint for this error, or None if none applies.
    pub fn hint(&self) -> Option<String> {
        use OxenError::*;
        use std::io::ErrorKind::PermissionDenied;

        let hint = match self {
            LocalRepoNotFound(_) => "Run `oxen init` to create a new repository here.",
            Authentication(_) => {
                "Check your token with `oxen config --auth <HOST> <TOKEN>` and try again."
            }
            RemoteRepoNotFound {
                unauthenticated_host,
                ..
            } => {
                let check_url =
                    "Verify the remote URL is correct. Check your remotes with `oxen remote -v`.";
                return Some(match unauthenticated_host {
                    Some(host) => format!(
                        "{check_url} If the repository is private, set your auth token with `oxen config --auth {host} <TOKEN>` and try again."
                    ),
                    None => check_url.to_string(),
                });
            }
            RemotePointsAtDifferentRepo { name, .. } => {
                return Some(format!(
                    "Delete it with `oxen config --delete-remote {name}`, then set it again."
                ));
            }
            BranchNotFound(_) => "List available branches with `oxen branch --all`.",
            LockTimeout(_) => {
                "A maintenance operation holds the repository's exclusive lock. Wait a few seconds and retry."
            }
            CommitIdTaken(_) => {
                "Another commit with the same parent, message, author, and email was made in the same second. Retry the commit."
            }
            BranchHeadMismatch { .. } => {
                "Another write moved the branch first. Retry against its new head."
            }
            RemoteBranchAhead { .. } => {
                "Run `oxen pull` to bring in the remote's commits and push again, or replace them with `oxen push --force`."
            }
            RevisionNotFound(_) => {
                "Check available branches with `oxen branch --all` or commits with `oxen log`."
            }
            NoMergeBase { .. } => {
                "The two revisions have no common ancestor. Compare them directly with `..` instead of `...`."
            }
            HeadNotFound | NoCommitsFound => {
                "This repository has no commits yet. Add files and create your first commit."
            }
            PathDoesNotExist(_)
            | ResourceNotFound(_)
            | ParsedResourceNotFound(_)
            | CommitEntryNotFound(_) => "Check the path and current branch with `oxen status`.",
            InvalidTreePath(_) => {
                "The commit contains this path, so it cannot be checked out. Ask the repository's owner to rename or remove it."
            }
            NotADataFrame(_) => {
                "Schema operations need a tabular file (csv, tsv, jsonl, parquet, arrow)."
            }
            PathStagedForRemoval(_) => {
                "Unstage the removal with `oxen workspace rm --staged <path>`, then retry the edit."
            }
            FileFolderConflict(_) => "Choose another destination or commit the removal first.",
            RemovalAlreadyStaged(_) => {
                "The path is no longer tracked. Delete it with your shell, or track it again with `oxen restore --staged <path>`."
            }
            RmWouldLoseChanges(_) => {
                "Commit or restore the changes first, keep the file with `oxen rm --staged`, or delete it anyway with `oxen rm -f`."
            }
            RmWouldLoseStagedContent(_) => {
                "Stage the file as it is now with `oxen add <path>`, or drop the staged content anyway with `oxen rm --staged -f`."
            }
            MergeSwapsFileAndDirectory(_) => {
                "Rename the file or the directory on one of the branches, commit, and merge again."
            }
            UnresolvedMergeConflicts(_) => {
                "Resolve each file, then `oxen add` it. To keep a file deleted, `oxen add` its path."
            }
            MergeStartedElsewhere(_) => {
                "Check out the branch you were merging into, then commit. Or run `oxen merge --abort`."
            }
            MergeNotConcluded => {
                "Resolve the conflicts, `oxen add` the files, and `oxen commit`, or run `oxen merge --abort` to abandon that merge and every uncommitted change."
            }
            MergeInProgressMismatch { .. } => {
                "Run `oxen merge --abort` to abandon the in-progress merge, or retry the original target."
            }
            WorkspaceStaleStagedIndex(_) => {
                "Re-index the data frame (discarding its staged edits) or unstage it, then commit again."
            }
            VersionStoreDataMissing { .. } => {
                "Run `oxen fetch --missing-files` to re-fetch missing version-store data, then retry `oxen restore`."
            }
            VersionStoreBlobMissing { .. } => {
                "Run `oxen fetch --missing-files` to re-fetch missing version-store data."
            }
            RestoreFailed { failures } => {
                if failures.iter().any(|(_, err)| {
                    matches!(
                        err.as_ref(),
                        VersionStoreDataMissing { .. } | VersionStoreBlobMissing { .. }
                    )
                }) {
                    "Some files could not be restored because their version-store data is missing. Run `oxen fetch --missing-files` to re-fetch, then retry `oxen restore`."
                } else {
                    "Run with RUST_LOG=debug for per-file details, or check `oxen status`."
                }
            }
            AddFailed { .. } => {
                "The other files were staged. Fix the problem shown for each file listed, then add it again with `oxen add`."
            }
            HTTP(req_err) => {
                if req_err.is_connect() || req_err.is_timeout() {
                    "Check your internet connection and that the remote host is reachable."
                } else if req_err.is_status() {
                    {
                        let status = req_err.status()?;
                        return Some(format!("Server returned HTTP {status}."));
                    }
                } else {
                    "Check your internet connection and remote configuration with `oxen remote -v`."
                }
            }
            IO(io_err) if io_err.kind() == PermissionDenied => {
                "Check file permissions and try again."
            }
            DB(_) | ArrowError(_) | RmpDecodeError(_) => {
                "This is an internal error. Run with RUST_LOG=debug for more details."
            }
            WorkspaceStagedDbCorrupted { .. } => {
                "Recreate the workspace: `oxen workspace delete <id>` then re-create it."
            }
            DownloadBatchExhausted { .. }
            | VersionFilesMissingOnServer { .. }
            | ReachableObjectsMissing { .. } => {
                "If a content blob is missing on the server, run `oxen push --missing-files` from a clone with the full local history to repair it."
            }
            DirHashIndexMissing { .. } => {
                "Re-push the commit from a clone with the full local history to repopulate the server's directory index."
            }
            UnsupportedRepoVersion(_) => {
                "Use an older Oxen release to migrate this repository up to the current format, then retry with this CLI."
            }
            MerkleNodesOnFilesystem(_) => {
                "Run `oxen migrate up merkle_nodes_to_lmdb <path>` with Oxen 0.61.1 to move the repository onto LMDB, then retry with this version."
            }
            S3BackendMissingServerOpts => {
                "Set `[storage] s3_bucket = \"<your-bucket>\"` in the server's config TOML and restart oxen-server."
            }
            StorageChangedDuringMove(_) => {
                "Run the move again. It finishes the move, or does nothing if the repository is already on the requested storage."
            }
            StorageMoveInProgress(_) => {
                "Wait for the move already running to finish, then run this one again if it is still needed."
            }
            TabularExportMissingMetadata(_) => {
                "The data frame has no rows to commit. Add at least one row, or discard the workspace edits, then retry."
            }
            TabularFileMissingMetadata(_) => {
                "Commit a new version of this file with at least one row to make it readable as a data frame."
            }
            InvalidDataFrameParam { .. } => {
                "Check the parameter's format, for example `--slice 0..10`, `--take 1,2,3`, or `--item col:0`."
            }
            _ => return None,
        }
        .to_string();
        Some(hint)
    }

    //
    //
    // Property Identification
    //  Does this error belong to some semantic category?
    //
    //

    /// Is this error's source an authentication problem?
    pub fn is_auth_error(&self) -> bool {
        matches!(self, OxenError::Authentication(_))
    }

    /// Did an image operation fail because the format itself is unsupported? That is the caller's
    /// input rather than a server fault, unlike every other image failure. Lives here because
    /// `image::ImageError` is not in scope for callers that don't depend on the `image` crate.
    pub fn is_unsupported_image_format(&self) -> bool {
        matches!(
            self,
            OxenError::ImageError(image::ImageError::Unsupported(_))
        )
    }

    /// Did an image decode exceed the decoder's allocation ceiling? The image is larger than this
    /// server will decode, which the caller can act on, and retrying cannot change. Kept beside
    /// [`OxenError::is_unsupported_image_format`] for the same reason.
    pub fn is_image_too_large(&self) -> bool {
        matches!(self, OxenError::ImageError(image::ImageError::Limits(_)))
    }

    /// Did a polars operation fail on the server's own IO rather than on the caller's data? Every
    /// other polars failure describes something wrong with the data or the query. Lives here for
    /// the same reason as [`OxenError::is_unsupported_image_format`], and looks through
    /// `PolarsError::Context`, which wraps the real error behind one layer per pipeline stage.
    pub fn is_polars_io_error(&self) -> bool {
        let error = match self {
            OxenError::PolarsError(error) => error,
            OxenError::DataFrameError(DataFrameError::Polars(error)) => error,
            _ => return false,
        };
        matches!(innermost_polars_error(error), PolarsError::IO { .. })
    }

    /// Is this error considered as something not existing?
    pub fn is_not_found(&self) -> bool {
        matches!(
            self,
            OxenError::PathDoesNotExist(_)
                | OxenError::ResourceNotFound(_)
                | OxenError::RemoteRepoNotFound { .. }
                | OxenError::LocalRepoNotFound(_)
                | OxenError::ParsedResourceNotFound(_)
                | OxenError::WorkspaceNotFound(_)
                | OxenError::QueryableWorkspaceNotFound
                | OxenError::MerkleNodeNotFound(_)
                | OxenError::DiffPathInNeitherRevision { .. }
                | OxenError::PathNotFoundInRevision { .. }
                | OxenError::VersionUploadNotFound(_)
        )
    }

    /// Returns true for errors that won't change on retry: authentication failures, most 4xx HTTP
    /// responses, missing version files, resource-not-found variants, and unrecognized remote
    /// response shapes (which signal protocol mismatch or a server bug, neither of which retry
    /// resolves). Retry loops use this to bail out immediately rather than paying exponential
    /// backoff for a fixed outcome.
    ///
    /// Returns false for 5xx responses, connection errors, and the retryable 4xx
    /// cases (408 Request Timeout, 429 Too Many Requests), all of which can reflect
    /// transient conditions that resolve on retry.
    pub fn is_fatal_for_retry(&self) -> bool {
        if self.is_auth_error() || self.is_not_found() {
            return true;
        }
        match self {
            OxenError::HttpStatusError { status, .. }
            | OxenError::HttpDeserializeError { status, .. } => is_fatal_http_status(*status),
            OxenError::HTTP(req_err) => req_err.status().is_some_and(is_fatal_http_status),
            OxenError::TextDiffTooLarge(_) => true,
            OxenError::RemovalAlreadyStaged(_) => true,
            OxenError::WorkspaceNotEditable(_) => true,
            OxenError::DestinationExists(_) => true,
            OxenError::FileFolderConflict(_) => true,
            OxenError::MergeSwapsFileAndDirectory(_) => true,
            OxenError::MergeStartedElsewhere(_) => true,
            OxenError::MergeNotConcluded => true,
            OxenError::MergeInProgressMismatch { .. } => true,
            OxenError::NoMergeInProgress => true,
            OxenError::UnresolvedMergeConflicts(_) => true,
            OxenError::RmWouldLoseChanges(_) => true,
            OxenError::RmWouldLoseStagedContent(_) => true,
            OxenError::ReachableObjectsMissing { .. } => true,
            OxenError::VersionFilesMissingOnServer { .. } => true,
            OxenError::DirHashIndexMissing { .. } => true,
            OxenError::VersionStoreDataMissing { .. } => true,
            OxenError::VersionStoreBlobMissing { .. } => true,
            OxenError::InvalidVersionHash(_) => true,
            OxenError::RemotePointsAtDifferentRepo { .. } => true,
            OxenError::RemoteBranchAhead { .. } => true,
            OxenError::RepoUuidTaken(_) => true,
            OxenError::UnknownRemoteResponseStatus(_) => true,
            OxenError::MerkleNodesOnFilesystem(_) => true,
            OxenError::TabularFileMissingMetadata(_) => true,
            OxenError::InvalidDataFrameParam { .. } => true,
            OxenError::InvalidFileType(_)
            | OxenError::DataFrameError(DataFrameError::InvalidFileType { .. }) => true,
            OxenError::PathOutsideWorkingTree { .. } | OxenError::EmptyPath => true,
            OxenError::InvalidResizeDimension { .. } => true,
            OxenError::JsonCellsOverLimit { .. } => true,
            OxenError::MalformedArrowFile(_) | OxenError::MalformedParquetFile(_) => true,
            OxenError::InvalidTreePath(_) => true,
            OxenError::ThreeDotRangeUnsupported { .. } => true,
            OxenError::InvalidCommitArchiveEntry(_) => true,
            OxenError::InvalidRepoName(_) | OxenError::InvalidNamespaceName(_) => true,
            OxenError::VersionUploadRefused(_) => true,
            OxenError::GzipTooLarge { .. } => true,
            // A malformed file or an unsatisfiable query reads the same way every time. Only the
            // IO case can resolve on its own.
            OxenError::PolarsError(_) | OxenError::DataFrameError(DataFrameError::Polars(_)) => {
                !self.is_polars_io_error()
            }
            _ => false,
        }
    }

    //
    //
    // Constructors
    //
    //

    /// Make a new OxenError::Authentication error.
    pub fn authentication(s: impl AsRef<str>) -> Self {
        OxenError::Authentication(StringError::from(s.as_ref()))
    }

    /// Make a new OxenError::InvalidVersion error.
    pub fn invalid_version(s: impl AsRef<str>) -> Self {
        OxenError::InvalidVersion(StringError::from(s.as_ref()))
    }

    /// Makes an OxenError::Upload error.
    pub fn upload(s: &str) -> Self {
        OxenError::Upload(StringError::from(s))
    }

    /// Make a new OxenError::FileImportError error.
    pub fn file_import_error(s: impl AsRef<str>) -> Self {
        OxenError::ImportFileError(StringError::from(s.as_ref()))
    }

    /// Makes a new OxenError::ResourceNotFound error.
    pub fn resource_not_found(value: impl AsRef<str>) -> Self {
        OxenError::ResourceNotFound(StringError::from(value.as_ref()))
    }

    /// Make a new OxenError::PathDoesNotExist error.
    pub fn path_does_not_exist(path: impl AsRef<Path>) -> Self {
        OxenError::PathDoesNotExist(path.as_ref().into())
    }

    /// Make a new ParsedResourceNotFound error.
    pub fn parsed_resource_not_found(resource: ParsedResource) -> Self {
        OxenError::ParsedResourceNotFound(resource.resource.into())
    }

    /// Make a new OxenError::LocalRepoNotFound error.
    pub fn local_repo_not_found(dir: impl AsRef<Path>) -> OxenError {
        OxenError::LocalRepoNotFound(dir.as_ref().into())
    }

    /// Make a new OxenError::UserConfigNotFound error.
    pub fn email_and_name_not_set() -> OxenError {
        OxenError::UserConfigNotFound
    }

    /// Make a new OxenError::BranchNotFound error.
    pub fn remote_branch_not_found(name: impl AsRef<str>) -> OxenError {
        let err = format!("Remote branch '{}' not found", name.as_ref());
        OxenError::BranchNotFound(err.into())
    }

    /// Make a new OxenError::BranchNotFound error.
    pub fn local_branch_not_found(name: impl AsRef<str>) -> OxenError {
        let err = format!("Branch '{}' not found", name.as_ref());
        OxenError::BranchNotFound(err.into())
    }

    /// Make a new OxenError::ParsedResourceNotFound error.
    pub fn entry_does_not_exist(path: impl AsRef<Path>) -> OxenError {
        OxenError::ParsedResourceNotFound(path.as_ref().into())
    }

    /// Make a new OxenError::CommitEntryNotFound error.
    pub fn entry_does_not_exist_in_commit(
        path: impl AsRef<Path>,
        commit_id: impl AsRef<str>,
    ) -> OxenError {
        let err = format!(
            "Entry {:?} does not exist in commit {}",
            path.as_ref(),
            commit_id.as_ref()
        );
        OxenError::CommitEntryNotFound(err.into())
    }

    /// Make a new OxenError::InvalidFileType error.
    pub fn invalid_file_type(file_type: impl AsRef<str>) -> OxenError {
        let err = format!("Invalid file type: {:?}", file_type.as_ref());
        OxenError::InvalidFileType(StringError::from(err))
    }

    /// Make a new OxenError::IncompatibleSchemas error.
    pub fn incompatible_schemas(schema: Schema) -> OxenError {
        OxenError::IncompatibleSchemas(Box::new(schema))
    }

    /// Make a new OxenError::Basic error.
    pub fn basic_str(s: impl AsRef<str>) -> Self {
        OxenError::Basic(StringError::from(s.as_ref()))
    }

    /// Make a new OxenError::InternalError error.
    pub fn internal_error(s: impl AsRef<str>) -> Self {
        OxenError::InternalError(StringError::from(s.as_ref()))
    }

    //
    // OxenError::Basic constructors
    //
    //   TODO: these should all be replaced with specific variants.
    //
    //   CONTEXT:
    //         It is very useful to be able to have fully structured errors for every specific
    //         condition that can go wrong in oxen.
    //
    //         For readability & maintainability, it will be useful to break-out all of these error
    //         variants into their own specific sub-error enums. Areas of operation that have similar
    //         failure reasons (e.g. code working on the same data structure), are priority candidates
    //         for their own sub-error enums.
    //
    //         It will be useful then to define `From` the sub-error enums into an `OxenError`. This
    //         will allow using more specific per-oxen-module `Result<T, oxen sub-error>` functions
    //         in contexts that use an `OxenError`. It also allows for a helper type to be written
    //         that can preserve the original error type while still allowing conversion to `OxenError`.
    //

    pub fn home_dir_not_found() -> OxenError {
        OxenError::basic_str("Home directory not found")
    }

    pub fn cache_dir_not_found() -> OxenError {
        OxenError::basic_str("Cache directory not found")
    }

    pub fn must_be_on_valid_branch() -> OxenError {
        OxenError::basic_str(
            "Repository is in a detached HEAD state, checkout a valid branch to continue.\n\n  oxen checkout <branch>\n",
        )
    }

    pub fn no_schemas_staged() -> OxenError {
        OxenError::basic_str(
            "No schemas staged\n\nAuto detect schema on file with:\n\n  oxen add path/to/file.csv\n\nOr manually add a schema override with:\n\n  oxen schemas add path/to/file.csv 'name:str, age:i32'\n",
        )
    }

    pub fn no_schemas_committed() -> OxenError {
        OxenError::basic_str(
            "No schemas committed\n\nAuto detect schema on file with:\n\n  oxen add path/to/file.csv\n\nOr manually add a schema override with:\n\n  oxen schemas add path/to/file.csv 'name:str, age:i32'\n\nThen commit the schema with:\n\n  oxen commit -m 'Adding schema for path/to/file.csv'\n",
        )
    }

    pub fn schema_does_not_exist(path: impl AsRef<Path>) -> OxenError {
        OxenError::basic_str(format!("Schema does not exist {:?}", path.as_ref()))
    }

    pub fn commit_id_does_not_exist(commit_id: impl AsRef<str>) -> OxenError {
        OxenError::basic_str(format!("Could not find commit: {}", commit_id.as_ref()))
    }

    pub fn file_error(path: impl AsRef<Path>, error: std::io::Error) -> OxenError {
        OxenError::basic_str(format!(
            "File does not exist: {:?} error {:?}",
            path.as_ref(),
            error
        ))
    }

    pub fn file_create_error(path: impl AsRef<Path>, error: std::io::Error) -> OxenError {
        OxenError::FileCreate(path.as_ref().to_path_buf(), error)
    }

    pub fn file_open_error(path: impl AsRef<Path>, error: std::io::Error) -> OxenError {
        OxenError::basic_str(format!(
            "Could not open file: {:?} error {:?}",
            path.as_ref(),
            error
        ))
    }

    pub fn file_read_error(path: impl AsRef<Path>, error: std::io::Error) -> OxenError {
        OxenError::basic_str(format!(
            "Could not read file: {:?} error {:?}",
            path.as_ref(),
            error
        ))
    }

    pub fn file_metadata_error(path: impl AsRef<Path>, error: std::io::Error) -> OxenError {
        OxenError::basic_str(format!(
            "Could not get file metadata: {:?} error {:?}",
            path.as_ref(),
            error
        ))
    }

    pub fn file_copy_error(
        src: impl AsRef<Path>,
        dst: impl AsRef<Path>,
        err: impl std::fmt::Debug,
    ) -> OxenError {
        OxenError::basic_str(format!(
            "File copy error: {err:?}\nCould not copy from `{:?}` to `{:?}`",
            src.as_ref(),
            dst.as_ref()
        ))
    }

    pub fn file_rename_error(
        src: impl AsRef<Path>,
        dst: impl AsRef<Path>,
        source: std::io::Error,
    ) -> OxenError {
        OxenError::FileRename {
            src: src.as_ref().to_path_buf(),
            dst: dst.as_ref().to_path_buf(),
            source,
        }
    }

    pub fn cannot_overwrite_files(paths: &[PathBuf]) -> OxenError {
        let paths_str = paths
            .iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect::<Vec<String>>()
            .join("\n  ");

        OxenError::basic_str(format!(
            "\nError: your local changes to the following files would be overwritten. Please commit the following changes before continuing:\n\n  {paths_str}\n"
        ))
    }

    pub fn must_supply_valid_api_key() -> OxenError {
        OxenError::authentication(
            "Must supply a valid API key. Obtain one at https://oxen.ai or ask your system admin.",
        )
    }

    pub fn file_has_no_name(path: impl AsRef<Path>) -> OxenError {
        OxenError::basic_str(format!("File has no file_name: {:?}", path.as_ref()))
    }

    pub fn could_not_convert_path_to_str(path: impl AsRef<Path>) -> OxenError {
        OxenError::basic_str(format!("File has no name: {:?}", path.as_ref()))
    }

    pub fn local_revision_not_found(name: impl AsRef<str>) -> OxenError {
        OxenError::basic_str(format!(
            "Local branch or commit reference `{}` not found",
            name.as_ref()
        ))
    }

    pub fn could_not_find_merge_conflict(path: impl AsRef<Path>) -> OxenError {
        OxenError::basic_str(format!(
            "Could not find merge conflict for path: {:?}",
            path.as_ref()
        ))
    }

    pub fn could_not_decode_value_for_key_error(key: impl AsRef<str>) -> OxenError {
        OxenError::basic_str(format!(
            "Could not decode value for key: {:?}",
            key.as_ref()
        ))
    }

    pub fn invalid_set_remote_url(url: impl AsRef<str>) -> OxenError {
        OxenError::basic_str(format!(
            "\nRemote invalid, must be fully qualified URL, got: {:?}\n\n  oxen config --set-remote origin https://hub.oxen.ai/<namespace>/<reponame>\n",
            url.as_ref()
        ))
    }

    pub fn parse_error(value: impl AsRef<str>) -> OxenError {
        OxenError::basic_str(format!("Parse error: {:?}", value.as_ref()))
    }
}

impl From<JoinError> for OxenError {
    fn from(error: JoinError) -> Self {
        OxenError::JoinError {
            context: "".to_string(),
            cause: error,
        }
    }
}

/// The error at the center of any `PolarsError::Context` wrappers, which polars adds one per
/// pipeline stage. Returns the error itself when it carries no context.
fn innermost_polars_error(mut error: &PolarsError) -> &PolarsError {
    while let PolarsError::Context { error: inner, .. } = error {
        error = inner;
    }
    error
}

// Manual From impls for types that need transformation
impl From<String> for OxenError {
    fn from(error: String) -> Self {
        OxenError::Basic(StringError::from(error))
    }
}

/// AWS SDK Error
impl<E> From<SdkError<E, HttpResponse>> for OxenError
where
    E: std::error::Error + Send + Sync + 'static,
{
    fn from(e: SdkError<E, HttpResponse>) -> Self {
        OxenError::AwsError(Box::new(e))
    }
}

/// AWS Build Error
impl From<BuildError> for OxenError {
    fn from(e: BuildError) -> Self {
        OxenError::AwsError(Box::new(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    /// Wraps `error` the way polars does, one `Context` layer per pipeline stage.
    fn with_pipeline_context(error: PolarsError) -> PolarsError {
        ["'parquet scan'", "'slice'", "'sink'"]
            .into_iter()
            .fold(error, |error, stage| PolarsError::Context {
                error: Box::new(error),
                msg: stage.into(),
            })
    }

    /// Reading the stored file failed on the server's own IO, buried under the pipeline context.
    fn buried_polars_io_failure() -> OxenError {
        OxenError::PolarsError(with_pipeline_context(PolarsError::IO {
            error: Arc::new(io::Error::from(io::ErrorKind::PermissionDenied)),
            msg: None,
        }))
    }

    /// A malformed file the caller supplied, wrapped the same way. The wrapper is all this and
    /// [`buried_polars_io_failure`] have in common.
    fn buried_malformed_data_frame() -> OxenError {
        OxenError::DataFrameError(DataFrameError::Polars(with_pipeline_context(
            PolarsError::ComputeError(
                "parquet: File out of specification: The file must end with PAR1".into(),
            ),
        )))
    }

    #[test]
    fn polars_io_failure_is_seen_through_the_pipeline_context() {
        assert!(buried_polars_io_failure().is_polars_io_error());
        assert!(!buried_malformed_data_frame().is_polars_io_error());
    }

    #[test]
    fn only_a_polars_io_failure_is_worth_retrying() {
        // `is_fatal_for_retry` short-circuits on auth and not-found before reaching the polars
        // arm, and the arm inverts the IO question rather than answering it directly, so what a
        // caller gets depends on three functions agreeing.
        assert!(
            !buried_polars_io_failure().is_fatal_for_retry(),
            "an IO failure can resolve on its own, so a retry is worth paying for"
        );
        assert!(
            buried_malformed_data_frame().is_fatal_for_retry(),
            "a malformed file reads the same way every time, so backoff only delays the answer"
        );
    }

    #[test]
    fn download_batch_exhausted_display_lists_paths_hashes_and_last_error() {
        let err = OxenError::DownloadBatchExhausted {
            num_files: 7,
            attempts: 5,
            entries: vec![
                (
                    "b30cefc4eb9ad1c6f3f61047cec5c828".to_string(),
                    PathBuf::from("parquet/arize-ax-alex_sessions.parquet"),
                ),
                (
                    "d13964d33acc80244980c9e16fe5fc2b".to_string(),
                    PathBuf::from("parquet/phoenix-lambda2-dal_sessions.parquet"),
                ),
            ],
            last_error: "underlying io error: file not found".to_string(),
        };
        let msg = format!("{err}");
        assert!(msg.contains("7 files"), "missing num_files: {msg}");
        assert!(msg.contains("5 attempts"), "missing attempts: {msg}");
        assert!(
            msg.contains("parquet/arize-ax-alex_sessions.parquet"),
            "missing first path: {msg}"
        );
        assert!(
            msg.contains("parquet/phoenix-lambda2-dal_sessions.parquet"),
            "missing second path: {msg}"
        );
        assert!(
            msg.contains("b30cefc4eb9ad1c6f3f61047cec5c828"),
            "missing first hash: {msg}"
        );
        assert!(
            msg.contains("d13964d33acc80244980c9e16fe5fc2b"),
            "missing second hash: {msg}"
        );
        assert!(
            msg.contains("underlying io error"),
            "missing last_error: {msg}"
        );
    }

    #[test]
    fn download_batch_exhausted_hint_mentions_missing_files_recovery() {
        let err = OxenError::DownloadBatchExhausted {
            num_files: 1,
            attempts: 5,
            entries: vec![("abc".to_string(), PathBuf::from("foo.txt"))],
            last_error: "io error".to_string(),
        };
        let hint = err.hint().expect("expected a hint");
        assert!(
            hint.contains("--missing-files"),
            "hint should point at recovery flag: {hint}"
        );
    }

    #[test]
    fn version_fetch_failed_display_includes_hash_and_inner_cause() {
        let inner = OxenError::Basic(StringError::from("file not found"));
        let err = OxenError::VersionFetchFailed {
            file_hash: "b30cefc4eb9ad1c6f3f61047cec5c828".to_string(),
            source: Box::new(inner),
        };
        let msg = format!("{err}");
        assert!(
            msg.contains("b30cefc4eb9ad1c6f3f61047cec5c828"),
            "missing file_hash: {msg}"
        );
        // The inner cause must appear in Display itself — many callers (e.g. format_file_failures)
        // render errors via to_string() without walking the source chain, so omitting it here would
        // hide why the fetch failed.
        assert!(
            msg.contains("file not found"),
            "Display should include the wrapped cause: {msg}"
        );
        // Source chain remains walkable for callers that prefer structured access.
        let source = std::error::Error::source(&err).expect("expected a source error");
        assert!(
            source.to_string().contains("file not found"),
            "source chain missing inner message: {source}"
        );
    }

    #[test]
    fn http_status_error_display_includes_url_status_and_message() {
        let err = OxenError::HttpStatusError {
            url: "https://hub.example.com/api/repos/x/y/versions".to_string(),
            status: http::StatusCode::NOT_FOUND,
            message: "Resource not found".to_string(),
        };
        let msg = format!("{err}");
        assert!(msg.contains("404"), "missing status: {msg}");
        assert!(msg.contains("/versions"), "missing url: {msg}");
        assert!(msg.contains("Resource not found"), "missing message: {msg}");
    }

    #[test]
    fn http_deserialize_error_display_includes_url_and_status() {
        let err = OxenError::HttpDeserializeError {
            url: "https://hub.example.com/api/repos/x/y/versions".to_string(),
            status: http::StatusCode::BAD_GATEWAY,
        };
        let msg = format!("{err}");
        assert!(msg.contains("502"), "missing status: {msg}");
        assert!(msg.contains("/versions"), "missing url: {msg}");
    }

    #[test]
    fn is_fatal_for_retry_short_circuits_on_4xx_http_status_error() {
        let make = |status| OxenError::HttpStatusError {
            url: "u".to_string(),
            status,
            message: "nope".to_string(),
        };
        assert!(
            make(http::StatusCode::NOT_FOUND).is_fatal_for_retry(),
            "404 should be fatal"
        );
        // 408 (timeout) and 429 (rate limit) are 4xx but retryable per HTTP semantics —
        // a timed-out request can be re-sent and a rate-limited one should back off.
        assert!(
            !make(http::StatusCode::REQUEST_TIMEOUT).is_fatal_for_retry(),
            "408 should be retryable"
        );
        assert!(
            !make(http::StatusCode::TOO_MANY_REQUESTS).is_fatal_for_retry(),
            "429 should be retryable"
        );
    }

    #[test]
    fn is_fatal_for_retry_retries_on_5xx_http_status_error() {
        let err = OxenError::HttpStatusError {
            url: "u".to_string(),
            status: http::StatusCode::INTERNAL_SERVER_ERROR,
            message: "blip".to_string(),
        };
        assert!(!err.is_fatal_for_retry(), "5xx should be retryable");
    }

    #[test]
    fn is_fatal_for_retry_classifies_deserialize_error_by_status() {
        let make = |status| OxenError::HttpDeserializeError {
            url: "u".to_string(),
            status,
        };
        assert!(
            make(http::StatusCode::NOT_FOUND).is_fatal_for_retry(),
            "404 deserialize fail is fatal"
        );
        assert!(
            !make(http::StatusCode::BAD_GATEWAY).is_fatal_for_retry(),
            "5xx deserialize fail (HTML proxy page) is retryable"
        );
        // 408 and 429 stay retryable even when the body fails to parse.
        assert!(
            !make(http::StatusCode::REQUEST_TIMEOUT).is_fatal_for_retry(),
            "408 deserialize fail should be retryable"
        );
        assert!(
            !make(http::StatusCode::TOO_MANY_REQUESTS).is_fatal_for_retry(),
            "429 deserialize fail should be retryable"
        );
    }

    #[test]
    fn is_fatal_for_retry_short_circuits_on_missing_version_store_data() {
        // A hash the store has no data for reads the same on every attempt, so backing off
        // only delays the recovery guidance. Both spellings of the condition are fatal.
        assert!(
            OxenError::VersionStoreBlobMissing {
                hash: "abc".to_string(),
            }
            .is_fatal_for_retry()
        );
        assert!(
            OxenError::VersionStoreDataMissing {
                hash: "abc".to_string(),
                target_path: PathBuf::from("a.txt").into(),
            }
            .is_fatal_for_retry()
        );
    }

    #[test]
    fn is_fatal_for_retry_short_circuits_on_unknown_remote_response_status() {
        // Unrecognized status field indicates protocol mismatch or a server bug —
        // retrying won't change either.
        let err = OxenError::UnknownRemoteResponseStatus("not-a-real-status".into());
        assert!(err.is_fatal_for_retry());
    }

    #[test]
    fn is_fatal_for_retry_short_circuits_on_auth_and_not_found() {
        assert!(OxenError::authentication("nope").is_fatal_for_retry());
        assert!(OxenError::resource_not_found("path").is_fatal_for_retry());
    }

    #[test]
    fn is_fatal_for_retry_keeps_retrying_on_generic_basic_error() {
        // Untyped errors (e.g. a network timeout flattened to Basic) shouldn't poison
        // the retry loop — we only short-circuit when we have positive evidence the
        // request can't succeed.
        let err = OxenError::Basic(StringError::from("connection reset"));
        assert!(!err.is_fatal_for_retry());
    }
}
