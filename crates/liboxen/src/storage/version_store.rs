use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::future;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::io::AsyncRead;
use tokio_stream::Stream;
use url::Url;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::constants;
use crate::constants::MAX_CONCURRENT_VERSION_PROBES;
use crate::error::OxenError;
use crate::model::MerkleHash;
use crate::storage::{LocalVersionStore, S3Opts, S3VersionStore};
use crate::util;
use crate::util::concurrency;
use crate::view::versions::CleanCorruptedVersionsResult;

/// A boxed, `Send + Unpin` stream of byte chunks, each an `io::Result`.
///
/// The shared return type of the version store's streaming reads and the
/// client-side file streamer.
pub type BoxedByteStream = Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send + Unpin>;

/// A version file's bytes as a stream, with the file's size in bytes.
pub struct VersionStream {
    size: u64,
    bytes: BoxedByteStream,
}

impl VersionStream {
    pub(crate) fn new(size: u64, bytes: BoxedByteStream) -> Self {
        Self { size, bytes }
    }

    /// The version file's size in bytes, which is how many bytes the stream yields.
    pub fn size(&self) -> u64 {
        self.size
    }
}

impl Stream for VersionStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.bytes).poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.bytes.size_hint()
    }
}

/// A local filesystem path to a version file.
///
/// The path is guaranteed to be readable on the local filesystem, but callers MUST NOT assume it is
/// stable: non-local backends (e.g. S3) materialize the file into a temporary location that is
/// cleaned up when this value is dropped. Callers must treat the file as read-only.
///
/// - Implements `Deref<Target = Path>` so that `&LocalFilePath` can be passed directly to any
///   function that accepts `&Path`.
/// - Implements `AsRef<Path>` so that `LocalFilePath` can be passed directly to any function that
///   accepts `impl AsRef<Path>`.
///
/// TODO: See how many of our own functions can be updated to accept LocalFilePath directly. Perhaps we can remove the need for `AsRef<Path>`.
pub enum LocalFilePath {
    /// A stable path (e.g. from `LocalVersionStore`) that outlives this value. It points at the
    /// blob inside the content-addressed version store, so callers must treat it as read-only:
    /// mutating it corrupts the stored content for every reference to that hash.
    Stable(PathBuf),
    /// A temporary file that is deleted when this value is dropped, and that this value keeps no
    /// handle open on. Callers must treat it as read-only.
    Temp(tempfile::TempPath),
}

impl Deref for LocalFilePath {
    type Target = Path;

    fn deref(&self) -> &Path {
        match self {
            LocalFilePath::Stable(p) => p.as_path(),
            LocalFilePath::Temp(t) => t,
        }
    }
}

impl AsRef<Path> for LocalFilePath {
    fn as_ref(&self) -> &Path {
        self.deref()
    }
}

impl std::fmt::Debug for LocalFilePath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LocalFilePath::Stable(p) => write!(f, "Stable({p:?})"),
            LocalFilePath::Temp(t) => write!(f, "Temp({t:?})"),
        }
    }
}

impl std::fmt::Display for LocalFilePath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.deref().display())
    }
}

impl LocalFilePath {
    pub fn to_pathbuf(&self) -> PathBuf {
        self.deref().to_path_buf()
    }
}

/// Where a version file's data lives, in a form a cloud-aware reader can consume directly.
///
/// Unlike [`LocalFilePath`], this never materializes a remote version file to a temp file on
/// local disk. Callers that need bytes-on-disk should use `copy_version_to_path` instead.
/// Callers that already use a cloud-aware reader (Polars `scan_*` with `CloudOptions`, DuckDB
/// `read_parquet` via the `httpfs` extension, …) consume `S3` variants directly.
#[derive(Debug, Clone)]
pub enum VersionLocation {
    /// Local-backed store: the version file lives on disk at this path.
    Local(PathBuf),
    /// S3-backed store: enough config for a cloud-aware reader to fetch the version file
    /// directly without round-tripping through local disk.
    S3 {
        /// Fully-qualified S3 URL of the combined version file:
        /// `s3://{bucket}/{prefix}/{hash}/data`.
        url: String,
        region: String,
        /// `Some(host:port)` for non-AWS S3-compatible endpoints (s3s test fixture, MinIO,
        /// etc.). `None` selects the default AWS endpoint.
        endpoint_url: Option<String>,
    },
}

/// Storage backend kind. Serializes as `"local"` / `"s3"` on the wire and on disk.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum StorageKind {
    #[default]
    Local,
    S3,
}

impl std::fmt::Display for StorageKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageKind::Local => f.write_str("local"),
            StorageKind::S3 => f.write_str("s3"),
        }
    }
}

impl std::str::FromStr for StorageKind {
    type Err = OxenError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "local" => Ok(StorageKind::Local),
            "s3" => Ok(StorageKind::S3),
            other => Err(OxenError::UnsupportedStorageKind(other.to_string())),
        }
    }
}

/// Configuration for version storage backend.
///
/// Persisted in each repo's `config.toml` under `[storage]`. On-disk shape:
///
/// ```toml
/// [storage]
/// kind = "local"
/// versions_path = "/mnt/nfs/..."   # only when set
/// ```
///
/// A custom [`Deserialize`] impl also accepts the pre-rename layout
/// (`[storage.settings] path = "..."`) for backwards compatibility: the legacy
/// value is promoted into `versions_path` on load. Any path — new or legacy — is
/// re-emitted as `versions_path` in `[storage]`; `[storage.settings]` goes away on
/// the first save after upgrade.
#[derive(Serialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageConfig {
    pub kind: StorageKind,
    /// For the "local" backend, the directory where version files are stored. If `None`,
    /// defaults to `<repo>/.oxen/versions/files`. A `.oxen`-prefixed relative path is
    /// joined with the repo directory at runtime, so repos stay portable if moved.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub versions_path: Option<PathBuf>,
}

impl<'de> Deserialize<'de> for StorageConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct LegacySettings {
            #[serde(default)]
            path: Option<PathBuf>,
        }

        #[derive(Deserialize)]
        struct Raw {
            #[serde(default)]
            kind: StorageKind,
            #[serde(default)]
            versions_path: Option<PathBuf>,
            // Pre-rename location; consumed on load for backwards compatibility,
            // never re-emitted.
            #[serde(default)]
            settings: Option<LegacySettings>,
        }

        let raw = Raw::deserialize(deserializer)?;
        let versions_path = raw
            .versions_path
            .or_else(|| raw.settings.and_then(|s| s.path));
        Ok(StorageConfig {
            kind: raw.kind,
            versions_path,
        })
    }
}

/// A version file being stored part by part, from [`VersionStore::begin_version_upload`].
#[async_trait]
pub trait VersionUpload: Send + Sync {
    /// Store part `part_number`, counting from 1: the bytes at offset
    /// `(part_number - 1) * part_size`. Parts may be stored in any order and at the same time.
    async fn upload_part(&self, part_number: u64, data: Bytes) -> Result<(), OxenError>;

    /// Publish the file once every part is stored. `actual_hash` is the digest of all the parts'
    /// bytes in order. On any error this discards the upload, and on a mismatch with the upload's
    /// hash the error is [`OxenError::HashMismatch`].
    async fn complete(&self, actual_hash: MerkleHash) -> Result<(), OxenError>;

    /// Discard the upload and every part stored.
    async fn abort(&self) -> Result<(), OxenError>;
}

/// Reads `hash` as a version file's hash, which is what a backend turns into a path or key.
///
/// A backend keys a version file by the hash's canonical spelling, so a caller that spells one
/// differently, with leading zeros or in upper case, reaches the file it already stored.
pub(crate) fn parse_version_hash(hash: &str) -> Result<MerkleHash, OxenError> {
    hash.parse()
        .map_err(|_| OxenError::InvalidVersionHash(hash.into()))
}

/// Whether a store's listing may hand `entry` back, which it may not unless `entry` is a version
/// file's hash spelled the way the store writes it, so that a caller deleting or reading what a
/// listing gave it reaches the entry it was given. Warns about each entry it turns down.
pub(crate) fn is_listable_version_hash(entry: &str) -> bool {
    if parse_version_hash(entry).is_ok_and(|digest| digest.to_string() == entry) {
        return true;
    }
    tracing::warn!(
        oxen.version_store_entry = %entry,
        "Version store has an entry that is not a version file's hash"
    );
    false
}

/// Store every file in `files` as [`VersionStore::store_versions_from_paths`] does, failing with
/// the error of one file that could not be stored, when any could not, and logging the others.
pub(crate) async fn store_all_versions_from_paths<S: VersionStore + ?Sized>(
    store: &S,
    files: HashMap<MerkleHash, PathBuf>,
) -> Result<(), OxenError> {
    if files.is_empty() {
        return Ok(());
    }
    let mut failed = store.store_versions_from_paths(files).await?;
    let Some((_, err)) = failed.pop() else {
        return Ok(());
    };
    for (hash, other) in failed {
        tracing::warn!(
            oxen.file_hash = %hash,
            exception.message = %other,
            "Could not store a version file from its path"
        );
    }
    Err(err)
}

/// Trait defining operations for version file storage backends
///
/// Every method taking a `hash: &str` answers [`OxenError::InvalidVersionHash`] for a string
/// [`parse_version_hash`] refuses, rather than building a location from it.
#[async_trait]
pub trait VersionStore: Debug + Send + Sync + 'static {
    /// Initialize the storage backend
    async fn init(&self) -> Result<(), OxenError>;

    /// Store a version file from an async reader.
    ///
    /// The streamed bytes must hash to `hash`; on mismatch the call rejects and stores nothing.
    /// The local store writes from a blocking thread that waits on `reader`, so a reader that needs
    /// the blocking pool itself, such as a `tokio::fs::File`, needs two of its threads at once and
    /// stalls when only one is free. Store a local file with [`Self::store_version_from_path`].
    ///
    /// # Arguments
    /// * `hash` - The content hash that identifies this version
    /// * `reader` - An owned async reader
    /// * `size` - Total size in bytes, used to tune upload chunk sizes
    async fn store_version_from_reader(
        &self,
        hash: &str,
        reader: Box<dyn AsyncRead + Send + Unpin>,
        size: u64,
    ) -> Result<(), OxenError>;

    /// Store the file at `path` as the version file for `hash`, as
    /// [`Self::store_versions_from_paths`] stores each of its files.
    async fn store_version_from_path(
        &self,
        hash: MerkleHash,
        path: &Path,
    ) -> Result<(), OxenError> {
        store_all_versions_from_paths(self, HashMap::from([(hash, path.to_path_buf())])).await
    }

    /// Store `file`, whose `size` bytes hash to `hash`, as a version file, and return a local file
    /// holding those bytes. The local store moves `file` into place and returns the version file,
    /// and a remote store uploads it and returns `file` itself.
    ///
    /// **The returned file is read-only**, as with [`Self::materialize`].
    async fn store_version_from_temp_file(
        &self,
        hash: MerkleHash,
        file: tempfile::NamedTempFile,
        size: u64,
    ) -> Result<LocalFilePath, OxenError> {
        let reader = tokio::fs::File::from_std(file.reopen()?);
        self.store_version_from_reader(&hash.to_string(), Box::new(reader), size)
            .await?;
        Ok(LocalFilePath::Temp(file.into_temp_path()))
    }

    /// Store the file at each path in `files` as the version file for the hash it is keyed by,
    /// which its bytes must hash to. Returns each hash whose file could not be read or did not
    /// match, with its error, and an `Err` only when the version files read cannot be published. On
    /// macOS and Linux the local store makes each version file it stores durable before returning,
    /// and the path to each one it already had.
    ///
    /// The default implementation stores each file with `store_version_from_reader` in parallel,
    /// which suits only a store that reads on the calling task, as the S3 store does.
    async fn store_versions_from_paths(
        &self,
        files: HashMap<MerkleHash, PathBuf>,
    ) -> Result<Vec<(MerkleHash, OxenError)>, OxenError> {
        let concurrency = concurrency::num_threads_for_items(files.len());
        Ok(stream::iter(files)
            .map(|(hash, path)| async move {
                let stored = async {
                    let file = tokio::fs::File::open(&path).await?;
                    let size = file.metadata().await?.len();
                    let reader = tokio::io::BufReader::new(file);
                    self.store_version_from_reader(&hash.to_string(), Box::new(reader), size)
                        .await
                };
                stored.await.err().map(|err| (hash, err))
            })
            .buffer_unordered(concurrency)
            .filter_map(future::ready)
            .collect()
            .await)
    }

    /// Store a version file from bytes.
    ///
    /// The `data` must hash to `hash`; on mismatch the call rejects and stores nothing.
    ///
    /// # Arguments
    /// * `hash` - The content hash that identifies this version
    /// * `data` - The raw bytes to store
    async fn store_version(&self, hash: &str, data: Bytes) -> Result<(), OxenError>;

    /// Store a chunk of a version file.
    ///
    /// `data` is a byte range of a larger file, not content addressed by its own hash, so unlike
    /// the whole-file store methods this one cannot verify its bytes against `hash`.
    ///
    /// # Arguments
    /// * `hash` - The content hash that identifies this version
    /// * `offset` - The starting byte position of the chunk
    /// * `data` - The raw bytes to store
    async fn store_version_chunk(
        &self,
        hash: &str,
        offset: u64,
        data: Bytes,
    ) -> Result<(), OxenError>;

    /// Store a derived file (resized image, video thumbnail, etc.) corresponding to a file version.
    ///
    /// The derived bytes are generated artifacts keyed by `orig_hash` + `derived_filename`, not
    /// content addressed by their own hash, so unlike the whole-file store methods this one cannot
    /// verify its bytes.
    ///
    /// # Arguments
    /// * `orig_hash` - The content hash of the parent version
    /// * `derived_filename` - Filename for the derived artifact (e.g. "200x300.jpg")
    /// * `derived_data` - The raw bytes of the derived artifact to store
    async fn store_version_derived(
        &self,
        orig_hash: &str,
        derived_filename: &str,
        derived_data: Bytes,
    ) -> Result<(), OxenError>;

    /// List all chunks for a version file.
    ///
    /// Returns the byte offsets of each chunk within the original file, sorted in
    /// ascending order. Concatenating chunks in this order reconstructs the
    /// complete file.
    ///
    /// # Arguments
    /// * `hash` - The content hash that identifies this version
    async fn list_version_chunks(&self, hash: &str) -> Result<Vec<u64>, OxenError>;

    /// Combine all the chunks for a version file into a single file, then delete the chunks.
    ///
    /// The reassembled file must hash to `hash`; on mismatch the call rejects, commits no combined
    /// file, and leaves the chunks in place.
    ///
    /// # Arguments
    /// * `hash` - The content hash that identifies this version
    async fn combine_version_chunks(&self, hash: &str) -> Result<(), OxenError>;

    /// Start storing the version file `hash` of `size` bytes as parts of `part_size` bytes, the
    /// last part holding the remainder. Nothing is visible under `hash` until
    /// [`VersionUpload::complete`].
    async fn begin_version_upload(
        &self,
        hash: MerkleHash,
        size: u64,
        part_size: u64,
    ) -> Result<Box<dyn VersionUpload>, OxenError>;

    /// Get metadata of a version file
    ///
    /// # Arguments
    /// * `hash` - The content hash of the version to retrieve
    async fn get_version_size(&self, hash: &str) -> Result<u64, OxenError>;

    /// The stored size of every blob in `hashes`, each paired with its hash, in no particular
    /// order. A blob the store does not hold pairs with [`OxenError::VersionStoreBlobMissing`].
    ///
    /// The default implementation probes each hash with `get_version_size` in parallel, bounded by
    /// `MAX_CONCURRENT_VERSION_PROBES`.
    async fn get_version_sizes(
        &self,
        hashes: Vec<String>,
    ) -> Result<Vec<(String, Result<u64, OxenError>)>, OxenError> {
        Ok(stream::iter(hashes)
            .map(|hash| async move {
                let size = self.get_version_size(&hash).await;
                (hash, size)
            })
            .buffer_unordered(MAX_CONCURRENT_VERSION_PROBES)
            .collect()
            .await)
    }

    /// Retrieve a version file's contents as bytes (less efficient for large files)
    ///
    /// # Arguments
    /// * `hash` - The content hash of the version to retrieve
    async fn get_version(&self, hash: &str) -> Result<Vec<u8>, OxenError>;

    /// Get a version file as a stream of bytes, with its size
    ///
    /// # Arguments
    /// * `hash` - The content hash of the version to retrieve
    async fn get_version_stream(&self, hash: &str) -> Result<VersionStream, OxenError>;

    /// Bytes `first..=last` of a version file as a stream, which yields exactly those bytes or
    /// ends in an error. The caller keeps the range within the file, `first <= last < size`, and a
    /// range outside it is refused.
    async fn get_version_range_stream(
        &self,
        hash: MerkleHash,
        first: u64,
        last: u64,
    ) -> Result<BoxedByteStream, OxenError>;

    /// Get the size in bytes of a derived file (e.g., resized image, video thumbnail).
    ///
    /// Returns the content length of the derived artifact on disk.
    ///
    /// # Arguments
    /// * `orig_hash` - The content hash of the parent version
    /// * `derived_filename` - Filename for the derived artifact
    ///
    /// # Errors
    /// Returns `OxenError` if the derived file does not exist or cannot be read.
    async fn get_version_derived_size(
        &self,
        orig_hash: &str,
        derived_filename: &str,
    ) -> Result<u64, OxenError>;

    /// Get a stream of a derived file (resized, video thumbnail, etc.)
    ///
    /// # Arguments
    /// * `orig_hash` - The content hash of the parent version
    /// * `derived_filename` - Filename for the derived artifact
    async fn get_version_derived_stream(
        &self,
        orig_hash: &str,
        derived_filename: &str,
    ) -> Result<BoxedByteStream, OxenError>;

    /// Return a [`VersionLocation`] describing where the version file lives, in a form a
    /// cloud-aware reader can consume without materializing it to a temp file on local disk.
    ///
    /// Local-backed stores return [`VersionLocation::Local`] with the on-disk path; S3-backed
    /// stores return [`VersionLocation::S3`] carrying the s3:// URL plus the region and endpoint
    /// override the caller needs to configure Polars `CloudOptions` or DuckDB `httpfs`.
    ///
    /// Prefer this over [`Self::materialize`] whenever the consumer has a cloud-aware
    /// reader available (Polars `scan_*`, DuckDB `read_parquet`, …): on an S3-backed store
    /// `materialize` copies the entire version file to local disk, which is fine for small
    /// files but is needless IO at the multi-GB scale customers care about.
    ///
    /// Also reach for it instead of [`Self::materialize`] when the caller only ever runs against a
    /// local store (e.g. client/CLI paths, which hold no S3 backend): match
    /// [`VersionLocation::Local`] for the path and return an error for any other backend, so an
    /// unexpected non-local store fails loudly rather than triggering a silent download.
    ///
    /// # Arguments
    /// * `hash` - The content hash of the version file
    async fn version_location(&self, hash: &str) -> Result<VersionLocation, OxenError>;

    /// A URL that answers a plain HTTP GET, ranged or whole, with the version file's bytes for
    /// `valid_for`, or `None` for a store that has no such URL, such as one on local disk.
    ///
    /// The URL carries its own authorization, so anyone holding it can read the version file until
    /// it expires: keep it out of logs, errors, and responses.
    async fn read_url(
        &self,
        _hash: MerkleHash,
        _valid_for: Duration,
    ) -> Result<Option<Url>, OxenError> {
        Ok(None)
    }

    /// Copy a versioned file from the version store to a destination path on the local filesystem.
    /// Missing parent directories of `dest_path` are created, so callers do not need to create them
    /// beforehand. The publish is atomic, and the published file is stamped with `mtime` atomically
    /// with the bytes — a crash at any point leaves either the prior contents at `dest_path` (if
    /// any) or the new (correctly-stamped) contents, never a torn or wrong-mtime file.
    ///
    /// # Arguments
    /// * `hash` - The content hash of the version to retrieve
    /// * `dest_path` - Destination path to copy the file to
    /// * `mtime` - mtime to stamp on the published file
    async fn copy_version_to_path(
        &self,
        hash: &str,
        dest_path: &Path,
        mtime: SystemTime,
    ) -> Result<(), OxenError>;

    /// Materialize the version file for `hash` to a readable local path, placing any temporary
    /// copy under `dir`.
    ///
    /// **Use this only when you need direct read access to a version file's bytes through a
    /// filesystem path** — typically an external library that takes a path and only reads from it
    /// (e.g. DuckDB `read_*`, an ffmpeg invocation). For remote stores it forces a full local copy
    /// (network download plus a disk write on the data volume), so it is the most expensive way to
    /// reach the data. Under any other condition, find a cheaper path: read via
    /// [`Self::version_location`] with a cloud-aware reader (Polars `scan_*` with `CloudOptions`,
    /// DuckDB `httpfs`) or stream the bytes — and if an internal caller only takes a `&Path` just to
    /// read the file, prefer refactoring it to accept a `Read` handle (or `version_location`)
    /// rather than reaching for `materialize`. And for a caller that can never run against a remote
    /// store (client/CLI-only paths), prefer [`Self::version_location`] and the
    /// [`VersionLocation::Local`] path with an explicit error on any non-local store: `materialize`
    /// would otherwise silently download on a backend that is supposed to be unreachable there.
    ///
    /// Local-backed stores return the on-disk version path directly (zero copy); remote stores
    /// (e.g. S3) stream the object into a temp file under `dir`, carried alive by the returned
    /// [`LocalFilePath::Temp`] guard. `dir` must live on the data volume, not the OS temp dir, so
    /// large blobs cannot exhaust a small `/tmp`.
    ///
    /// **The returned file is read-only: callers MUST NOT alter it in any way.** For local stores
    /// the path points straight at the blob inside the content-addressed version store, so mutating
    /// it corrupts that blob for every reference to `hash` (its bytes would no longer match its
    /// content hash). Copy the file elsewhere first if you need a mutable version.
    ///
    /// # Arguments
    /// * `hash` - The content hash of the version file
    /// * `dir` - Directory on the data volume to hold any temporary copy
    async fn materialize(&self, hash: &str, dir: &Path) -> Result<LocalFilePath, OxenError> {
        match self.version_location(hash).await? {
            VersionLocation::Local(path) => Ok(LocalFilePath::Stable(path)),
            VersionLocation::S3 { .. } => {
                util::fs::create_dir_all(dir)?;
                let temp = tempfile::NamedTempFile::new_in(dir).map_err(|e| {
                    OxenError::basic_str(format!("Failed to create temp file: {e}"))
                })?;
                // Materialized temp file is read-only and short-lived (DuckDB ingest / ffmpeg
                // / similar). Mtime is irrelevant for read-only consumers, so stamp with `now`.
                self.copy_version_to_path(hash, temp.path(), SystemTime::now())
                    .await?;
                Ok(LocalFilePath::Temp(temp.into_temp_path()))
            }
        }
    }

    /// Check if a version exists
    ///
    /// # Arguments
    /// * `hash` - The content hash to check
    async fn version_exists(&self, hash: &str) -> Result<bool, OxenError>;

    /// Returns the subset of `hashes` whose blobs are absent from this store, each hash once however
    /// often `hashes` repeats it.
    ///
    /// The default implementation probes each hash with `version_exists` in parallel,
    /// bounded by `MAX_CONCURRENT_VERSION_PROBES`. Backends with cheaper batch-existence
    /// primitives (e.g. a future inventory-backed store) may override.
    ///
    /// # Arguments
    /// * `hashes` - The content hashes to check
    async fn find_missing_versions(&self, hashes: &[String]) -> Result<Vec<String>, OxenError> {
        if hashes.is_empty() {
            return Ok(Vec::new());
        }
        let hashes: HashSet<&String> = hashes.iter().collect();
        let max_concurrent = MAX_CONCURRENT_VERSION_PROBES.min(hashes.len());

        let mut probes = futures_util::stream::iter(hashes.into_iter().cloned())
            .map(|hash| async move {
                let exists = self.version_exists(&hash).await?;
                Ok::<_, OxenError>((hash, exists))
            })
            .buffer_unordered(max_concurrent);

        let mut missing = Vec::new();
        while let Some(result) = probes.next().await {
            let (hash, exists) = result?;
            if !exists {
                missing.push(hash);
            }
        }
        Ok(missing)
    }

    /// Delete a version
    ///
    /// # Arguments
    /// * `hash` - The content hash of the version to delete
    async fn delete_version(&self, hash: &str) -> Result<(), OxenError>;

    /// Delete the version file of every hash in `hashes`, with its chunks and derived versions,
    /// skipping any version file the store does not hold.
    ///
    /// The default implementation deletes each hash with `delete_version` in parallel, bounded by
    /// `MAX_CONCURRENT_VERSION_PROBES`.
    async fn delete_versions(&self, hashes: Vec<String>) -> Result<(), OxenError> {
        stream::iter(hashes)
            .map(|hash| async move { self.delete_version(&hash).await })
            .buffer_unordered(MAX_CONCURRENT_VERSION_PROBES)
            .try_collect()
            .await
    }

    /// Delete every version file this store holds, including chunks and derived versions.
    /// After this call the store is empty. Call when the repository itself is being deleted.
    async fn destroy(&self) -> Result<(), OxenError>;

    /// List all versions.
    ///
    /// Results are returned as hash strings, sorted in UTF-8 byte order (equivalent to
    /// lexicographic order for the hex-digit hashes we use). This keeps behavior
    /// deterministic across storage backends — the local filesystem returns entries in
    /// platform- and filesystem-dependent order, which implementations must sort.
    async fn list_versions(&self) -> Result<Vec<String>, OxenError>;

    /// Clean corrupted version files
    /// If `dry_run` is true, only scan and report without deleting
    async fn clean_corrupted_versions(
        &self,
        dry_run: bool,
    ) -> Result<CleanCorruptedVersionsResult, OxenError>;

    /// Which storage backend kind this is.
    fn storage_kind(&self) -> StorageKind;
}

/// Build a `VersionStore` for the given repo according to its persisted `StorageConfig`.
///
/// `server_s3_opts` is the server-wide S3 configuration (bucket name). Without it, an S3 repo's
/// store fails every operation with [`OxenError::S3BackendMissingServerOpts`], so the repo can
/// still be opened for its config and tree. The S3 prefix is `repo/<repo_uuid>`, built from the
/// repo's UUID in its identity and never written to per-repo config, so the server can rotate
/// buckets without rewriting every repo, and the prefix stays put when the repo's directory moves.
///
/// # Errors
/// [`OxenError::S3RepoWithoutIdentity`] when an S3-backed repo given `server_s3_opts` has no
/// `repo_uuid`.
pub fn create_version_store(
    repo_dir: &Path,
    config: &StorageConfig,
    repo_uuid: Option<Uuid>,
    server_s3_opts: Option<&S3Opts>,
) -> Result<Arc<dyn VersionStore>, OxenError> {
    match config.kind {
        StorageKind::Local => {
            let versions_dir = if let Some(path) = &config.versions_path {
                if path.starts_with(".oxen") {
                    // Relative path → join with repo dir so the repo stays portable.
                    repo_dir.join(path)
                } else {
                    path.clone()
                }
            } else {
                util::fs::oxen_hidden_dir(repo_dir)
                    .join(constants::VERSIONS_DIR)
                    .join(constants::FILES_DIR)
            };

            let store = LocalVersionStore::new(versions_dir);
            Ok(Arc::new(store))
        }
        StorageKind::S3 => {
            let Some(opts) = server_s3_opts else {
                return Ok(Arc::new(UnconfiguredS3VersionStore));
            };
            let repo_uuid =
                repo_uuid.ok_or_else(|| OxenError::S3RepoWithoutIdentity(repo_dir.into()))?;
            let prefix = format!("repo/{repo_uuid}");
            let store = S3VersionStore::new(opts.bucket.clone(), opts.region.clone(), prefix);
            Ok(Arc::new(store))
        }
    }
}

/// The version store of an S3 repo opened without the server's S3 opts. Every operation fails with
/// [`OxenError::S3BackendMissingServerOpts`].
#[derive(Debug)]
struct UnconfiguredS3VersionStore;

#[async_trait]
impl VersionStore for UnconfiguredS3VersionStore {
    async fn init(&self) -> Result<(), OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn store_version_from_reader(
        &self,
        _hash: &str,
        _reader: Box<dyn AsyncRead + Send + Unpin>,
        _size: u64,
    ) -> Result<(), OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn store_version(&self, _hash: &str, _data: Bytes) -> Result<(), OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn store_version_chunk(
        &self,
        _hash: &str,
        _offset: u64,
        _data: Bytes,
    ) -> Result<(), OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn store_version_derived(
        &self,
        _orig_hash: &str,
        _derived_filename: &str,
        _derived_data: Bytes,
    ) -> Result<(), OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn list_version_chunks(&self, _hash: &str) -> Result<Vec<u64>, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn combine_version_chunks(&self, _hash: &str) -> Result<(), OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn begin_version_upload(
        &self,
        _hash: MerkleHash,
        _size: u64,
        _part_size: u64,
    ) -> Result<Box<dyn VersionUpload>, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn get_version_size(&self, _hash: &str) -> Result<u64, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn get_version(&self, _hash: &str) -> Result<Vec<u8>, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn get_version_stream(&self, _hash: &str) -> Result<VersionStream, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn get_version_range_stream(
        &self,
        _hash: MerkleHash,
        _first: u64,
        _last: u64,
    ) -> Result<BoxedByteStream, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn get_version_derived_size(
        &self,
        _orig_hash: &str,
        _derived_filename: &str,
    ) -> Result<u64, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn get_version_derived_stream(
        &self,
        _orig_hash: &str,
        _derived_filename: &str,
    ) -> Result<BoxedByteStream, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn version_location(&self, _hash: &str) -> Result<VersionLocation, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn copy_version_to_path(
        &self,
        _hash: &str,
        _dest_path: &Path,
        _mtime: SystemTime,
    ) -> Result<(), OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn version_exists(&self, _hash: &str) -> Result<bool, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn find_missing_versions(&self, _hashes: &[String]) -> Result<Vec<String>, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn delete_version(&self, _hash: &str) -> Result<(), OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn destroy(&self) -> Result<(), OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn list_versions(&self) -> Result<Vec<String>, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    async fn clean_corrupted_versions(
        &self,
        _dry_run: bool,
    ) -> Result<CleanCorruptedVersionsResult, OxenError> {
        Err(OxenError::S3BackendMissingServerOpts)
    }

    fn storage_kind(&self) -> StorageKind {
        StorageKind::S3
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn s3_config() -> StorageConfig {
        StorageConfig {
            kind: StorageKind::S3,
            versions_path: None,
        }
    }

    #[tokio::test]
    async fn create_version_store_s3_without_server_opts_fails_its_operations() {
        let repo_dir = PathBuf::from("/srv/oxen/test-ns/test-repo");
        let store = create_version_store(&repo_dir, &s3_config(), None, None)
            .expect("an S3 store builds without server opts, and without an identity");
        assert_eq!(store.storage_kind(), StorageKind::S3);
        let result = store.version_exists("abc").await;
        assert!(
            matches!(result, Err(OxenError::S3BackendMissingServerOpts)),
            "expected S3BackendMissingServerOpts, got {result:?}",
        );
        let result = store.find_missing_versions(&[]).await;
        assert!(
            matches!(result, Err(OxenError::S3BackendMissingServerOpts)),
            "even a probe of no versions fails, got {result:?}",
        );
    }

    /// With server opts, the S3 branch returns an S3-kind store prefixed by the repo's UUID.
    #[test]
    fn create_version_store_s3_with_server_opts_builds_s3_store() {
        let repo_dir = PathBuf::from("/srv/oxen/repo/0c/0e/0c0e2a8e-93a4-4a9f-9f1e-2b9b3f0f9a11");
        let repo_uuid = Uuid::new_v4();
        let opts = S3Opts {
            bucket: "my-bucket".to_string(),
            region: "us-west-1".to_string(),
        };
        let store = create_version_store(&repo_dir, &s3_config(), Some(repo_uuid), Some(&opts))
            .expect("S3 store should construct when server opts are present");
        assert_eq!(store.storage_kind(), StorageKind::S3);
        assert!(
            format!("{store:?}").contains(&format!("prefix: \"repo/{repo_uuid}\"")),
            "the prefix comes from the repo's UUID, not its directory: {store:?}",
        );

        let result = create_version_store(&repo_dir, &s3_config(), None, Some(&opts));
        assert!(
            matches!(result, Err(OxenError::S3RepoWithoutIdentity(_))),
            "an S3 repo missing a UUID has no prefix to build, got {result:?}",
        );
    }
}

#[cfg(test)]
pub(crate) mod verify_suite {
    //! Backend-agnostic assertions that a `VersionStore` verifies its content-addressed writes.
    //! Each backend runs this against a live store so the invariant -- every content-addressed
    //! store method rejects bytes that don't hash to their key and commits no version object --
    //! holds for any current or future backend.
    use super::*;
    use crate::util::hasher;
    use std::io::Cursor;

    const DATA: &[u8] = b"the quick brown fox jumps over the lazy dog";
    /// A validly formatted 32-hex-digit hash that is not the hash of `DATA`.
    const WRONG_HASH: &str = "deadbeefdeadbeefdeadbeefdeadbeef";

    fn assert_mismatch(result: Result<(), OxenError>, method: &str) {
        match result {
            Ok(()) => panic!("{method} accepted content that does not hash to its key"),
            Err(e) => assert!(
                e.to_string().to_lowercase().contains("mismatch"),
                "{method} must reject with a hash mismatch, got: {e}"
            ),
        }
    }

    /// Assert every content-addressed store method rejects mismatched bytes and leaves no version
    /// object at the key. The exempt methods (`store_version_chunk`, `store_version_derived`) are
    /// not addressed by their own bytes and so are not exercised here.
    pub(crate) async fn assert_rejects_mismatched_content(store: &dyn VersionStore) {
        assert_ne!(
            hasher::hash_buffer(DATA),
            WRONG_HASH,
            "test fixture is broken: WRONG_HASH must not be the hash of DATA"
        );

        assert_mismatch(
            store
                .store_version(WRONG_HASH, Bytes::from_static(DATA))
                .await,
            "store_version",
        );
        assert!(
            !store.version_exists(WRONG_HASH).await.unwrap(),
            "store_version committed a version object on mismatch"
        );

        let reader = Box::new(Cursor::new(DATA.to_vec()));
        assert_mismatch(
            store
                .store_version_from_reader(WRONG_HASH, reader, DATA.len() as u64)
                .await,
            "store_version_from_reader",
        );
        assert!(
            !store.version_exists(WRONG_HASH).await.unwrap(),
            "store_version_from_reader committed a version object on mismatch"
        );

        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), DATA).unwrap();
        let right_hash = hasher::hash_buffer(DATA);
        let files = HashMap::from([
            (WRONG_HASH.parse().unwrap(), source.path().to_path_buf()),
            (right_hash.parse().unwrap(), source.path().to_path_buf()),
        ]);
        let failed = store.store_versions_from_paths(files).await.unwrap();
        assert_eq!(
            failed.len(),
            1,
            "only the mismatched file fails: {failed:?}"
        );
        let (failed_hash, err) = failed.into_iter().next().unwrap();
        assert_eq!(failed_hash.to_string(), WRONG_HASH);
        assert_mismatch(Err(err), "store_versions_from_paths");
        assert!(
            !store.version_exists(WRONG_HASH).await.unwrap(),
            "store_versions_from_paths committed a version object on mismatch"
        );
        assert!(
            store.version_exists(&right_hash).await.unwrap(),
            "store_versions_from_paths stores a file whose bytes match beside one that does not"
        );

        // Stage one chunk (exempt from verification), then combine under a key the reassembled
        // bytes don't hash to.
        store
            .store_version_chunk(WRONG_HASH, 0, Bytes::from_static(DATA))
            .await
            .unwrap();
        assert_mismatch(
            store.combine_version_chunks(WRONG_HASH).await,
            "combine_version_chunks",
        );
        assert!(
            !store.version_exists(WRONG_HASH).await.unwrap(),
            "combine_version_chunks committed a version object on mismatch"
        );
    }
}
