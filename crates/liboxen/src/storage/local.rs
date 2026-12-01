use std;
use std::collections::{HashMap, HashSet};
use std::fs::metadata as sync_metadata;
use std::io::{self, ErrorKind, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::constants::{VERSION_CHUNK_FILE_NAME, VERSION_CHUNKS_DIR, VERSION_FILE_NAME};
use crate::error::OxenError;
use crate::model::MerkleHash;
use crate::storage::version_store::{
    BoxedByteStream, LocalFilePath, VersionLocation, VersionStore, VersionStream, VersionUpload,
    is_listable_version_hash, parse_version_hash,
};
use crate::tasks;
use crate::util::fs::{AtomicFile, AtomicFileBatch, AtomicPartsFile};
use crate::util::{concurrency, hasher};
use crate::view::versions::CleanCorruptedVersionsResult;

use async_trait::async_trait;
use bytes::Bytes;
use log;
use parking_lot::Mutex;
use rayon::prelude::*;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use tokio::fs::{self, File};
use tokio::io::BufReader;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::Semaphore;
use tokio_util::io::ReaderStream;

/// Classifies a failed read of a version file. An absent file means the store holds no data for
/// `hash`. Every other cause names the blob and the kind of I/O failure, with the full path logged
/// rather than returned, so a failure identifies the blob behind it rather than surfacing as a
/// bare `NotFound`.
fn version_read_error(hash: &str, path: &Path, source: io::Error) -> OxenError {
    if source.kind() == ErrorKind::NotFound {
        return OxenError::VersionStoreBlobMissing {
            hash: hash.to_string(),
        };
    }
    log::error!("Failed to read version file {path:?} for hash {hash}: {source}");
    OxenError::InternalError(
        format!(
            "Failed to read version file for hash {hash}: {:?}",
            source.kind()
        )
        .into(),
    )
}

/// Local filesystem implementation of version storage
#[derive(Debug)]
pub struct LocalVersionStore {
    /// Root path where versions are stored
    root_path: PathBuf,
}

impl LocalVersionStore {
    /// Create a new LocalVersionStore
    ///
    /// # Arguments
    /// * `root_path` - Base directory for version storage
    pub fn new(root_path: impl AsRef<Path>) -> Self {
        Self {
            root_path: root_path.as_ref().to_path_buf(),
        }
    }

    /// Get the directory containing a version file
    fn version_dir(&self, digest: MerkleHash) -> PathBuf {
        self.root_path
            .join(digest.to_hex_hash().version_store_prefix())
    }

    /// Get the full path for a version file
    fn version_path(&self, digest: MerkleHash) -> PathBuf {
        self.version_dir(digest).join(VERSION_FILE_NAME)
    }

    /// Get the directory containing all the chunks for a version file
    fn version_chunks_dir(&self, digest: MerkleHash) -> PathBuf {
        self.version_dir(digest).join(VERSION_CHUNKS_DIR)
    }

    /// Get the directory containing a version file
    /// .oxen/versions/{hash}/chunks
    fn version_chunk_dir(&self, digest: MerkleHash, offset: u64) -> PathBuf {
        self.version_chunks_dir(digest).join(offset.to_string())
    }

    /// Get the directory containing a version file
    fn version_chunk_file(&self, digest: MerkleHash, offset: u64) -> PathBuf {
        self.version_chunk_dir(digest, offset)
            .join(VERSION_CHUNK_FILE_NAME)
    }
}

#[async_trait]
impl VersionStore for LocalVersionStore {
    async fn init(&self) -> Result<(), OxenError> {
        if !self.root_path.exists() {
            fs::create_dir_all(&self.root_path).await?;
        }
        Ok(())
    }

    async fn store_version_from_reader(
        &self,
        hash: &str,
        mut reader: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
        _size: u64,
    ) -> Result<(), OxenError> {
        let expected_hash = parse_version_hash(hash)?;
        let version_path = self.version_path(expected_hash);

        if !version_path.exists() {
            AtomicFile::new(&version_path)
                .with_hash(expected_hash)
                .stream_async(&mut *reader)
                .await?;
        }

        Ok(())
    }

    async fn store_versions_from_paths(
        &self,
        files: HashMap<MerkleHash, PathBuf>,
    ) -> Result<Vec<(MerkleHash, OxenError)>, OxenError> {
        let store = LocalVersionStore::new(&self.root_path);
        tasks::spawn_blocking(move || {
            let batch = AtomicFileBatch::default();
            let failed = files
                .into_par_iter()
                .filter_map(|(hash, path)| {
                    let target = store.version_path(hash);
                    if target.exists() {
                        return None;
                    }
                    let file = AtomicFile::new(&target).with_hash(hash);
                    batch.copy_from(file, &path).err().map(|err| (hash, err))
                })
                .collect();
            batch.publish()?;
            Ok(failed)
        })
        .await?
    }

    async fn store_version_from_temp_file(
        &self,
        hash: MerkleHash,
        file: tempfile::NamedTempFile,
        _size: u64,
    ) -> Result<LocalFilePath, OxenError> {
        let version_path = self.version_path(hash);
        let target = version_path.clone();
        tasks::spawn_blocking(move || {
            if target.exists() {
                return Ok(());
            }
            AtomicFile::new(&target).move_from(file, Some(hash))
        })
        .await??;
        Ok(LocalFilePath::Stable(version_path))
    }

    async fn store_version(&self, hash: &str, data: Bytes) -> Result<(), OxenError> {
        let expected_hash = parse_version_hash(hash)?;
        let version_path = self.version_path(expected_hash);

        if version_path.exists() {
            return Ok(());
        }

        tasks::spawn_blocking(move || {
            AtomicFile::new(&version_path)
                .with_hash(expected_hash)
                .write(&data)
        })
        .await??;

        Ok(())
    }

    async fn store_version_derived(
        &self,
        orig_hash: &str,
        derived_filename: &str,
        derived_data: Bytes,
    ) -> Result<(), OxenError> {
        let path = self
            .version_dir(parse_version_hash(orig_hash)?)
            .join(derived_filename);
        let path_for_log = path.clone();
        tasks::spawn_blocking(move || AtomicFile::new(&path).write(&derived_data)).await??;
        log::debug!("Saved derived version file {path_for_log:?}");
        Ok(())
    }

    async fn get_version_size(&self, hash: &str) -> Result<u64, OxenError> {
        let path = self.version_path(parse_version_hash(hash)?);
        let metadata = fs::metadata(&path)
            .await
            .map_err(|source| version_read_error(hash, &path, source))?;
        Ok(metadata.len())
    }

    async fn get_version_sizes(
        &self,
        hashes: Vec<String>,
    ) -> Result<Vec<(String, Result<u64, OxenError>)>, OxenError> {
        let store = LocalVersionStore::new(&self.root_path);
        let sizes = tasks::spawn_blocking(move || {
            hashes
                .into_par_iter()
                .map(|hash| {
                    let size = parse_version_hash(&hash).and_then(|digest| {
                        let path = store.version_path(digest);
                        sync_metadata(&path)
                            .map(|metadata| metadata.len())
                            .map_err(|source| version_read_error(&hash, &path, source))
                    });
                    (hash, size)
                })
                .collect()
        })
        .await?;
        Ok(sizes)
    }

    async fn get_version(&self, hash: &str) -> Result<Vec<u8>, OxenError> {
        let path = self.version_path(parse_version_hash(hash)?);
        let data = fs::read(&path)
            .await
            .map_err(|source| version_read_error(hash, &path, source))?;
        Ok(data)
    }

    async fn get_version_derived_size(
        &self,
        orig_hash: &str,
        derived_filename: &str,
    ) -> Result<u64, OxenError> {
        let path = self
            .version_dir(parse_version_hash(orig_hash)?)
            .join(derived_filename);
        let metadata = fs::metadata(&path)
            .await
            .map_err(|source| version_read_error(orig_hash, &path, source))?;
        Ok(metadata.len())
    }

    async fn get_version_stream(&self, hash: &str) -> Result<VersionStream, OxenError> {
        let path = self.version_path(parse_version_hash(hash)?);
        let file = File::open(&path)
            .await
            .map_err(|source| version_read_error(hash, &path, source))?;
        let size = file
            .metadata()
            .await
            .map_err(|source| version_read_error(hash, &path, source))?
            .len();
        let stream = ReaderStream::new(BufReader::new(file));

        Ok(VersionStream::new(size, Box::new(stream)))
    }

    async fn get_version_range_stream(
        &self,
        hash: MerkleHash,
        first: u64,
        last: u64,
    ) -> Result<BoxedByteStream, OxenError> {
        let path = self.version_path(hash);
        let hash = hash.to_string();
        let mut file = File::open(&path)
            .await
            .map_err(|source| version_read_error(&hash, &path, source))?;
        file.seek(SeekFrom::Start(first))
            .await
            .map_err(|source| version_read_error(&hash, &path, source))?;
        let part = BufReader::new(file).take(last - first + 1);
        Ok(Box::new(ReaderStream::new(part)))
    }

    async fn get_version_derived_stream(
        &self,
        orig_hash: &str,
        derived_filename: &str,
    ) -> Result<BoxedByteStream, OxenError> {
        let path = self
            .version_dir(parse_version_hash(orig_hash)?)
            .join(derived_filename);
        let file = File::open(&path)
            .await
            .map_err(|source| version_read_error(orig_hash, &path, source))?;
        let reader = BufReader::new(file);
        let stream = ReaderStream::new(reader);

        Ok(Box::new(stream))
    }

    async fn version_location(&self, hash: &str) -> Result<VersionLocation, OxenError> {
        Ok(VersionLocation::Local(
            self.version_path(parse_version_hash(hash)?),
        ))
    }

    // TODO: (CleanCut) Do we need to make sure the destination path is outside the version store?
    async fn copy_version_to_path(
        &self,
        hash: &str,
        dest_path: &Path,
        mtime: SystemTime,
    ) -> Result<(), OxenError> {
        let version_path = self.version_path(parse_version_hash(hash)?);
        log::debug!("copying version path: {version_path:?} to {dest_path:?}");
        // Distinguish "the version-store blob is missing" from generic copy errors so the
        // caller (oxen restore / merge / etc.) can surface a useful hint pointing the user
        // at `oxen fetch --missing-files`. Real IO errors from the existence check (e.g.
        // permission denied on `.oxen/versions/`) propagate as-is.
        match fs::try_exists(&version_path).await? {
            true => {}
            false => {
                return Err(OxenError::VersionStoreDataMissing {
                    hash: hash.to_string(),
                    target_path: dest_path.to_path_buf().into(),
                });
            }
        }
        let dest_path = dest_path.to_path_buf();
        tasks::spawn_blocking(move || {
            AtomicFile::new(&dest_path)
                .with_mtime(mtime)
                .copy_from(&version_path)
        })
        .await??;
        Ok(())
    }

    async fn version_exists(&self, hash: &str) -> Result<bool, OxenError> {
        Ok(self.version_path(parse_version_hash(hash)?).exists())
    }

    async fn find_missing_versions(&self, hashes: &[String]) -> Result<Vec<String>, OxenError> {
        let store = LocalVersionStore::new(&self.root_path);
        let hashes: HashSet<String> = hashes.iter().cloned().collect();
        tasks::spawn_blocking(move || {
            hashes
                .into_par_iter()
                .map(|hash| {
                    let digest = parse_version_hash(&hash)?;
                    Ok((!store.version_path(digest).exists()).then_some(hash))
                })
                .filter_map(|missing| missing.transpose())
                .collect::<Result<Vec<String>, OxenError>>()
        })
        .await?
    }

    async fn delete_version(&self, hash: &str) -> Result<(), OxenError> {
        self.delete_versions(vec![hash.to_string()]).await
    }

    async fn delete_versions(&self, hashes: Vec<String>) -> Result<(), OxenError> {
        let store = LocalVersionStore::new(&self.root_path);
        tasks::spawn_blocking(move || -> Result<(), OxenError> {
            for hash in hashes {
                let dir = store.version_dir(parse_version_hash(&hash)?);
                match std::fs::remove_dir_all(dir) {
                    Err(e) if e.kind() == ErrorKind::NotFound => {}
                    result => result?,
                }
            }
            Ok(())
        })
        .await?
    }

    async fn destroy(&self) -> Result<(), OxenError> {
        // The versions root may live outside the repo directory (custom `versions_path`), so it
        // must be removed explicitly rather than relying on the repo-directory removal.
        if self.root_path.exists() {
            fs::remove_dir_all(&self.root_path).await?;
        }
        Ok(())
    }

    async fn list_versions(&self) -> Result<Vec<String>, OxenError> {
        let root_path = self.root_path.clone();
        tasks::spawn_blocking(move || -> Result<_, OxenError> {
            let mut versions = Vec::new();

            // Walk through the two-level directory structure
            for top_entry in std::fs::read_dir(&root_path)? {
                let top_entry = top_entry?;
                if !top_entry.file_type()?.is_dir() {
                    continue;
                }

                let top_name = top_entry.file_name();
                for sub_entry in std::fs::read_dir(top_entry.path())? {
                    let sub_entry = sub_entry?;
                    if !sub_entry.file_type()?.is_dir() {
                        continue;
                    }

                    let sub_name = sub_entry.file_name();
                    let hash = format!(
                        "{}{}",
                        top_name.to_string_lossy(),
                        sub_name.to_string_lossy()
                    );
                    if !is_listable_version_hash(&hash) {
                        continue;
                    }
                    versions.push(hash);
                }
            }

            // `read_dir` order is platform/filesystem dependent, so sort for a deterministic
            // UTF-8 byte order result as documented on the trait.
            versions.sort_unstable();
            Ok(versions)
        })
        .await?
    }

    async fn store_version_chunk(
        &self,
        hash: &str,
        offset: u64,
        data: Bytes,
    ) -> Result<(), OxenError> {
        let chunk_path = self.version_chunk_file(parse_version_hash(hash)?, offset);

        if chunk_path.exists() {
            return Ok(());
        }

        tasks::spawn_blocking(move || AtomicFile::new(&chunk_path).write(&data)).await??;

        Ok(())
    }

    async fn get_version_chunk(
        &self,
        hash: &str,
        offset: u64,
        size: u64,
    ) -> Result<Vec<u8>, OxenError> {
        let version_file_path = self.version_path(parse_version_hash(hash)?);

        let mut file = File::open(&version_file_path)
            .await
            .map_err(|source| version_read_error(hash, &version_file_path, source))?;
        let metadata = file.metadata().await?;
        let file_len = metadata.len();

        if offset >= file_len || offset + size > file_len {
            return Err(OxenError::IO(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "beyond end of file",
            )));
        }

        let read_len = std::cmp::min(size, file_len - offset);
        if read_len > usize::MAX as u64 {
            return Err(OxenError::basic_str("requested chunk too large"));
        }

        use tokio::io::{AsyncSeekExt, SeekFrom};
        file.seek(SeekFrom::Start(offset)).await?;

        let mut buffer = vec![0u8; read_len as usize];
        file.read_exact(&mut buffer).await?;

        Ok(buffer)
    }

    async fn list_version_chunks(&self, hash: &str) -> Result<Vec<u64>, OxenError> {
        let chunk_dir = self.version_chunks_dir(parse_version_hash(hash)?);
        let mut chunks = Vec::new();

        let mut entries = fs::read_dir(&chunk_dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let file_type = entry.file_type().await?;
            if file_type.is_dir()
                && let Ok(chunk_offset) = entry.file_name().to_string_lossy().parse::<u64>()
            {
                chunks.push(chunk_offset);
            }
        }
        chunks.sort();
        Ok(chunks)
    }

    async fn combine_version_chunks(&self, hash: &str) -> Result<(), OxenError> {
        let expected_hash = parse_version_hash(hash)?;
        let version_path = self.version_path(expected_hash);
        let chunks_dir = self.version_chunks_dir(expected_hash);
        let chunk_offsets = self.list_version_chunks(hash).await?;
        log::debug!(
            "combine_version_chunks found {} chunks",
            chunk_offsets.len()
        );
        let chunk_paths: Vec<PathBuf> = chunk_offsets
            .iter()
            .map(|offset| {
                chunks_dir
                    .join(offset.to_string())
                    .join(VERSION_CHUNK_FILE_NAME)
            })
            .collect();

        // Run the full read-chunks + atomic-write + cleanup sequence in one `spawn_blocking`
        // closure: `stream_from_paths` concatenates the chunks in offset order.
        tasks::spawn_blocking(move || -> Result<(), OxenError> {
            AtomicFile::new(&version_path)
                .with_hash(expected_hash)
                .stream_from_paths(&chunk_paths)?;

            // The reassembled file is committed and every chunk handle closed before this point,
            // so removing the chunk directory is safe.
            if chunks_dir.exists() {
                std::fs::remove_dir_all(&chunks_dir)?;
            }
            Ok(())
        })
        .await??;

        Ok(())
    }

    async fn begin_version_upload(
        &self,
        hash: MerkleHash,
        size: u64,
        part_size: u64,
    ) -> Result<Box<dyn VersionUpload>, OxenError> {
        let version_path = self.version_path(hash);
        let target = version_path.clone();
        let file = tasks::spawn_blocking(move || {
            AtomicFile::new(&target)
                .with_hash(hash)
                .open_for_parts(size)
        })
        .await??;
        Ok(Box::new(LocalVersionUpload {
            version_path,
            part_size,
            file: Mutex::new(Some(Arc::new(file))),
        }))
    }

    // It's left here for a quick fix. TODO: Move the business logic to versions controller.
    async fn clean_corrupted_versions(
        &self,
        dry_run: bool,
    ) -> Result<CleanCorruptedVersionsResult, OxenError> {
        // Keep record of the stats
        #[derive(Default)]
        struct Stats {
            scanned_objects: AtomicUsize,
            corrupted_objects: AtomicUsize,
            io_errors: AtomicUsize,
            deleted_objects: AtomicUsize,
        }

        impl Stats {
            fn incr_scanned(&self) {
                self.scanned_objects.fetch_add(1, Ordering::Relaxed);
            }
            fn incr_corrupted(&self) {
                self.corrupted_objects.fetch_add(1, Ordering::Relaxed);
            }
            fn incr_io_error(&self) {
                self.io_errors.fetch_add(1, Ordering::Relaxed);
            }
            fn incr_deleted(&self) {
                self.deleted_objects.fetch_add(1, Ordering::Relaxed);
            }

            fn snapshot(&self) -> (usize, usize, usize, usize) {
                (
                    self.scanned_objects.load(Ordering::Relaxed),
                    self.corrupted_objects.load(Ordering::Relaxed),
                    self.io_errors.load(Ordering::Relaxed),
                    self.deleted_objects.load(Ordering::Relaxed),
                )
            }
        }

        let start = std::time::Instant::now();
        let stats = Arc::new(Stats::default());

        // Limit concurrency
        let concurrency = concurrency::default_num_threads();
        let semaphore = Arc::new(Semaphore::new(concurrency));

        // Read prefix dirs
        let mut prefix_rd = fs::read_dir(&self.root_path).await?;
        let mut prefix_paths: Vec<PathBuf> = Vec::new();
        while let Some(entry) = prefix_rd.next_entry().await? {
            match entry.file_type().await {
                Ok(ft) if ft.is_dir() => {
                    prefix_paths.push(entry.path());
                }
                _ => {
                    stats.incr_io_error();
                }
            }
        }

        // Spawn one task per prefix (concurrent)
        let mut handles = Vec::with_capacity(prefix_paths.len());

        for prefix_path in prefix_paths {
            let semaphore_cl = semaphore.clone();
            let stats_cl = stats.clone();
            let handle = tasks::spawn(async move {
                let mut suffix_rd = match fs::read_dir(&prefix_path).await {
                    Ok(rd) => rd,
                    Err(_) => {
                        stats_cl.incr_io_error();
                        return;
                    }
                };

                // Process suffix directories sequentially
                while let Ok(Some(entry)) = suffix_rd.next_entry().await {
                    // Only process directories
                    let file_type = match entry.file_type().await {
                        Ok(ft) => ft,
                        Err(_) => {
                            stats_cl.incr_io_error();
                            continue;
                        }
                    };
                    if !file_type.is_dir() {
                        continue;
                    }

                    let suffix_path = entry.path();

                    // hash = prefix+suffix
                    let prefix_name = match prefix_path.file_name().and_then(|s| s.to_str()) {
                        Some(p) => p.to_string(),
                        None => {
                            stats_cl.incr_io_error();
                            continue;
                        }
                    };
                    let suffix_name = match suffix_path.file_name().and_then(|s| s.to_str()) {
                        Some(s) => s.to_string(),
                        None => {
                            stats_cl.incr_io_error();
                            continue;
                        }
                    };
                    let expected_hash = format!("{prefix_name}{suffix_name}");

                    // Acquire concurrency permit for heavy operations (I/O, hashing)
                    let permit = semaphore_cl.clone().acquire_owned().await.unwrap();

                    {
                        // First read the data async
                        let data_path = suffix_path.join("data");
                        let data = match fs::read(&data_path).await {
                            Ok(b) => b,
                            Err(_) => {
                                // cannot read data - treat as corrupted
                                stats_cl.incr_io_error();

                                if !dry_run && fs::remove_dir_all(&suffix_path).await.is_ok() {
                                    stats_cl.incr_deleted();
                                }
                                drop(permit);
                                continue;
                            }
                        };

                        // increment scanned count
                        stats_cl.incr_scanned();

                        // Compute hash in blocking thread
                        let actual_hash =
                            match tasks::spawn_blocking(move || hasher::hash_buffer(&data)).await {
                                Ok(h) => h,
                                Err(_) => {
                                    log::debug!(
                                        "Failed to compute hash for version file {expected_hash}"
                                    );
                                    stats_cl.incr_io_error();

                                    if !dry_run && fs::remove_dir_all(&suffix_path).await.is_ok() {
                                        stats_cl.incr_deleted();
                                    }
                                    drop(permit);
                                    continue;
                                }
                            };

                        if actual_hash != expected_hash {
                            log::debug!("version file {actual_hash} is corrupted!");
                            stats_cl.incr_corrupted();
                            if !dry_run {
                                // mismatch - delete the corrupted version dir
                                match fs::remove_dir_all(&suffix_path).await {
                                    Ok(_) => {
                                        stats_cl.incr_deleted();
                                        log::debug!("Corrupted version file {actual_hash} deleted");
                                    }
                                    Err(_) => {
                                        stats_cl.incr_io_error();
                                        log::debug!(
                                            "Failed to delete corrupted version file {actual_hash}"
                                        );
                                    }
                                }
                            }
                        }

                        // release permit
                        drop(permit);
                    }
                }
            });

            handles.push(handle);
        }

        // Await all prefix tasks
        for h in handles {
            let _ = h.await;
        }

        // Gather stats and return result
        let (scanned, corrupted, io_errors, deleted) = stats.snapshot();
        let elapsed = std::time::Duration::from_millis(start.elapsed().as_millis() as u64);
        let result = CleanCorruptedVersionsResult {
            scanned: scanned as u64,
            corrupted: corrupted as u64,
            cleaned: deleted as u64,
            errors: io_errors as u64,
            elapsed,
        };

        Ok(result)
    }

    fn storage_kind(&self) -> crate::storage::StorageKind {
        crate::storage::StorageKind::Local
    }
}

/// A version file stored by writing each part at its offset in one scratch file, which completing
/// renames into place.
struct LocalVersionUpload {
    version_path: PathBuf,
    part_size: u64,
    /// `None` once the upload has completed or aborted.
    file: Mutex<Option<Arc<AtomicPartsFile>>>,
}

impl LocalVersionUpload {
    fn ended(&self) -> OxenError {
        OxenError::internal_error(format!(
            "The upload of {:?} has already completed or aborted",
            self.version_path
        ))
    }
}

#[async_trait]
impl VersionUpload for LocalVersionUpload {
    async fn upload_part(&self, part_number: u64, data: Bytes) -> Result<(), OxenError> {
        let file = self.file.lock().clone().ok_or_else(|| self.ended())?;
        let offset = (part_number - 1) * self.part_size;
        tasks::spawn_blocking(move || file.write_at(offset, &data)).await?
    }

    async fn complete(&self, actual_hash: MerkleHash) -> Result<(), OxenError> {
        let file = self.file.lock().take().ok_or_else(|| self.ended())?;
        let file = Arc::try_unwrap(file).map_err(|_| {
            OxenError::internal_error(format!(
                "The upload of {:?} completed while a part was still being written",
                self.version_path
            ))
        })?;
        tasks::spawn_blocking(move || file.commit(Some(actual_hash))).await?
    }

    async fn abort(&self) -> Result<(), OxenError> {
        let file = self.file.lock().take();
        tasks::spawn_blocking(move || drop(file)).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;
    use std::io::Cursor;
    use std::str::FromStr;
    use tempfile::TempDir;

    async fn setup() -> (TempDir, LocalVersionStore) {
        let temp_dir = TempDir::new().unwrap();
        let store = LocalVersionStore::new(temp_dir.path());
        store.init().await.unwrap();
        (temp_dir, store)
    }

    #[tokio::test]
    async fn test_init() {
        let (_temp_dir, store) = setup().await;
        assert!(store.root_path.exists());
        assert!(store.root_path.is_dir());
    }

    #[tokio::test]
    async fn test_store_and_get_version() {
        let (_temp_dir, store) = setup().await;
        let data = b"test data";
        let hash = hasher::hash_buffer(data);

        // Store the version
        store
            .store_version(&hash, Bytes::from_static(data))
            .await
            .unwrap();

        // Verify the file exists with correct structure
        let digest: MerkleHash = hash.parse().expect("a version file hash");
        let version_path = store.version_path(digest);
        assert!(version_path.exists());
        assert_eq!(version_path.parent().unwrap(), store.version_dir(digest));

        // Get and verify the data
        let retrieved = store.get_version(&hash).await.unwrap();
        assert_eq!(retrieved, data);

        let merkle_hash = MerkleHash::from_str(&hash).unwrap();
        for (first, last) in [(2, 6), (8, 8), (0, 8)] {
            let part: Vec<Bytes> = store
                .get_version_range_stream(merkle_hash, first, last)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert_eq!(
                part.concat(),
                data[first as usize..=last as usize],
                "bytes {first} to {last}"
            );
        }
    }

    #[tokio::test]
    async fn test_rejects_mismatched_content() {
        use crate::storage::version_store::verify_suite;
        let (_temp_dir, store) = setup().await;
        verify_suite::assert_rejects_mismatched_content(&store).await;
    }

    #[tokio::test]
    async fn test_version_location_returns_local_path() {
        let (_temp_dir, store) = setup().await;
        let hash = "abcdef1234567890";

        let location = store.version_location(hash).await.unwrap();
        match location {
            VersionLocation::Local(path) => {
                let digest: MerkleHash = hash.parse().expect("a version file hash");
                assert_eq!(path, store.version_path(digest));
            }
            other => panic!("expected Local variant, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_store_from_reader() {
        let (temp_dir, store) = setup().await;
        let data = b"test data from reader";
        let hash = hasher::hash_buffer(data);

        // Create a cursor with the test data
        let cursor = Cursor::new(data.to_vec());

        // Store using the reader
        store
            .store_version_from_reader(&hash, Box::new(cursor), data.len() as u64)
            .await
            .unwrap();

        // Verify the file exists
        let digest: MerkleHash = hash.parse().expect("a version file hash");
        let version_path = store.version_path(digest);
        assert!(version_path.exists());

        // Get and verify the data
        let retrieved = store.get_version(&hash).await.unwrap();
        assert_eq!(retrieved, data);

        let moved = b"test data from a temp file";
        let moved_hash: MerkleHash = hasher::hash_buffer(moved).parse().unwrap();
        let mut temp = tempfile::NamedTempFile::new_in(temp_dir.path()).unwrap();
        std::io::Write::write_all(&mut temp, moved).unwrap();
        let temp_path = temp.path().to_path_buf();
        let stored = store
            .store_version_from_temp_file(moved_hash, temp, moved.len() as u64)
            .await
            .unwrap();
        assert_eq!(
            &*stored,
            store.version_path(moved_hash).as_path(),
            "the local store hands back the version file to read"
        );
        assert!(
            !temp_path.exists(),
            "the temp file is moved into place, not copied"
        );
        assert_eq!(std::fs::read(&*stored).unwrap(), moved);
    }

    #[tokio::test]
    async fn test_version_exists() {
        let (_temp_dir, store) = setup().await;
        let data = b"test data";
        let hash = hasher::hash_buffer(data);

        // Check non-existent version
        assert!(!store.version_exists(&hash).await.unwrap());

        // Store and check again
        store
            .store_version(&hash, Bytes::from_static(data))
            .await
            .unwrap();
        assert!(store.version_exists(&hash).await.unwrap());
    }

    #[tokio::test]
    async fn test_find_missing_versions_returns_each_absent_hash_once() {
        let (_temp_dir, store) = setup().await;
        let present_data = b"x";
        let also_present_data = b"y";
        let present = hasher::hash_buffer(present_data);
        let also_present = hasher::hash_buffer(also_present_data);
        let absent = "cccc3333cccc3333";
        store
            .store_version(&present, Bytes::from_static(present_data))
            .await
            .unwrap();
        store
            .store_version(&also_present, Bytes::from_static(also_present_data))
            .await
            .unwrap();

        let missing = store
            .find_missing_versions(&[
                present.clone(),
                absent.to_string(),
                also_present.clone(),
                absent.to_string(),
                present.clone(),
            ])
            .await
            .unwrap();
        assert_eq!(missing, vec![absent.to_string()]);
    }

    #[tokio::test]
    async fn test_find_missing_versions_empty_input_returns_empty() {
        let (_temp_dir, store) = setup().await;
        let missing = store.find_missing_versions(&[]).await.unwrap();
        assert!(missing.is_empty());
    }

    #[tokio::test]
    async fn test_delete_version() {
        let (_temp_dir, store) = setup().await;
        let data = b"test data";
        let hash = hasher::hash_buffer(data);
        let digest: MerkleHash = hash.parse().expect("a version file hash");

        // Store and verify
        store
            .store_version(&hash, Bytes::from_static(data))
            .await
            .unwrap();
        assert!(store.version_exists(&hash).await.unwrap());

        // Delete and verify
        store.delete_version(&hash).await.unwrap();
        assert!(!store.version_exists(&hash).await.unwrap());
        assert!(!store.version_dir(digest).exists());

        // A hash the store does not have is not an error to delete, one at a time or in bulk.
        let absent = hasher::hash_buffer(b"delta");
        store.delete_version(&absent).await.unwrap();

        // The bulk delete removes every stored hash it gets and skips one the store lacks.
        let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
        let hashes: Vec<_> = payloads.into_iter().map(hasher::hash_buffer).collect();
        for (payload, hash) in payloads.iter().zip(&hashes) {
            store
                .store_version(hash, Bytes::from_static(payload))
                .await
                .unwrap();
        }
        let mut doomed = hashes[..2].to_vec();
        doomed.push(absent);
        store.delete_versions(doomed).await.unwrap();
        assert_eq!(
            store.list_versions().await.unwrap(),
            vec![hashes[2].clone()]
        );
    }

    #[tokio::test]
    async fn test_list_versions() {
        let (temp_dir, store) = setup().await;
        // Insert with three distinct payloads so we get three distinct content-addressed
        // hashes. `list_versions` is documented to return sorted results.
        let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
        let mut hashes: Vec<String> = payloads.iter().map(|d| hasher::hash_buffer(d)).collect();

        for (payload, hash) in payloads.iter().zip(&hashes) {
            store
                .store_version(hash, Bytes::from_static(payload))
                .await
                .unwrap();
        }

        // A pair left by a write that predates canonicalization, under a padded spelling of the
        // hash `ab`, stays out of the listing, since a caller would take it for the hash `ab` and
        // delete or read the directory that one resolves to.
        let padded = format!("{:032x}", 0xab_u128);
        std::fs::create_dir_all(temp_dir.path().join(&padded[..2]).join(&padded[2..])).unwrap();

        hashes.sort();
        let versions = store.list_versions().await.unwrap();
        assert_eq!(versions, hashes);
    }

    #[tokio::test]
    async fn test_get_nonexistent_version() {
        let (temp_dir, store) = setup().await;
        let absent = "deadbeefdeadbeefdeadbeefdeadbeef";
        let absent_hash = MerkleHash::from_str(absent).unwrap();
        let range = store
            .get_version_range_stream(absent_hash, 0, 0)
            .await
            .err();
        assert!(
            matches!(&range, Some(OxenError::VersionStoreBlobMissing { hash }) if hash == absent),
            "a ranged read of an absent version file: got {range:?}"
        );
        let derived = store
            .get_version_derived_size(absent, "300x400.jpg")
            .await
            .err();
        assert!(
            matches!(&derived, Some(OxenError::VersionStoreBlobMissing { hash }) if hash == absent),
            "the size of an absent derived file: got {derived:?}"
        );

        let hash = "abcdef0123456789abcdef0123456789";

        match store.get_version(hash).await {
            Ok(_) => panic!("Expected error when getting non-existent version"),
            Err(OxenError::VersionStoreBlobMissing { hash: missing }) => {
                assert_eq!(missing, hash);
            }
            Err(e) => {
                panic!("Unexpected error when getting non-existent version: {e:?}");
            }
        }

        for not_a_hash in ["nonexistent", "", "zz", "\u{20AC}0"] {
            assert!(
                matches!(
                    store.get_version(not_a_hash).await,
                    Err(OxenError::InvalidVersionHash(_))
                ),
                "a read is refused what is not a version file hash, got {not_a_hash:?} through"
            );
        }

        // A hash shorter than the directory prefix has no remainder to put below it.
        let short = store.version_dir(parse_version_hash("a").expect("a version file hash"));
        assert_eq!(short, temp_dir.path().join("a"));
    }

    #[test]
    fn test_read_failure_does_not_name_the_storage_path() {
        let hash = "abcdef";
        let path = Path::new("/oxen-storage-root/ab/cdef/data");

        // A synthesized cause keeps the classification independent of how each platform maps
        // filesystem errors.
        let err = version_read_error(hash, path, io::Error::from(ErrorKind::PermissionDenied));
        let message = err.to_string();

        assert!(!matches!(err, OxenError::VersionStoreBlobMissing { .. }));
        assert!(
            message.contains(hash),
            "message should name the blob: {message}"
        );
        assert!(
            !message.contains("oxen-storage-root"),
            "message should not name the storage path: {message}"
        );
    }

    #[tokio::test]
    async fn test_store_and_get_version_chunk() {
        let (_temp_dir, store) = setup().await;
        let data = b"test chunk data";
        let hash = hasher::hash_buffer(data);
        let offset = 0;
        let size = data.len() as u64;

        // Store the chunk
        store
            .store_version(&hash, Bytes::from_static(data))
            .await
            .unwrap();

        // Verify the file exists with correct structure
        let digest: MerkleHash = hash.parse().expect("a version file hash");
        let file_path = store.version_path(digest);
        assert!(file_path.exists());
        assert_eq!(file_path.parent().unwrap(), store.version_dir(digest));

        // Get and verify the data
        let retrieved = store.get_version_chunk(&hash, offset, size).await.unwrap();
        assert_eq!(retrieved, data);
    }

    #[tokio::test]
    async fn test_combine_version_chunks_reassembles_and_removes_chunks_dir() {
        let (_temp_dir, store) = setup().await;
        let data = b"chunk-zero-byteschunk-one-bytes";
        let hash = hasher::hash_buffer(data);

        // Split into two chunks stored at their byte offsets.
        let split = 16;
        store
            .store_version_chunk(&hash, 0, Bytes::copy_from_slice(&data[..split]))
            .await
            .unwrap();
        store
            .store_version_chunk(&hash, split as u64, Bytes::copy_from_slice(&data[split..]))
            .await
            .unwrap();

        let digest: MerkleHash = hash.parse().expect("a version file hash");
        let chunks_dir = store.version_chunks_dir(digest);
        assert!(chunks_dir.exists());

        store.combine_version_chunks(&hash).await.unwrap();

        // The reassembled version file matches the original bytes...
        let version_path = store.version_path(digest);
        assert!(version_path.exists());
        assert_eq!(store.get_version(&hash).await.unwrap(), data);

        // ...and the chunks directory is removed.
        assert!(!chunks_dir.exists());

        // An upload's parts land in any order and publish once the digest matches.
        let data = b"part-one|part-two|tail";
        let part_size = 9;
        let hash = hasher::hash_buffer(data);
        let digest: MerkleHash = hash.parse().expect("a version file hash parses");
        let upload_parts = |upload: Box<dyn VersionUpload>| async move {
            for n in [3, 1, 2] {
                let start = (n - 1) * part_size;
                let part = &data[start..data.len().min(start + part_size)];
                upload
                    .upload_part(n as u64, Bytes::copy_from_slice(part))
                    .await
                    .expect("upload part");
            }
            upload
        };
        let upload = store
            .begin_version_upload(digest, data.len() as u64, part_size as u64)
            .await
            .expect("begin upload");
        let upload = upload_parts(upload).await;
        upload.complete(digest).await.expect("complete upload");
        assert_eq!(store.get_version(&hash).await.expect("get version"), data);

        let wrong = hasher::hash_buffer(b"some other file");
        let upload = store
            .begin_version_upload(
                wrong.parse().expect("a version file hash parses"),
                data.len() as u64,
                part_size as u64,
            )
            .await
            .expect("begin upload");
        let upload = upload_parts(upload).await;
        let mismatch = upload.complete(digest).await;
        assert!(
            matches!(mismatch, Err(OxenError::HashMismatch { .. })),
            "a digest other than the upload's hash publishes nothing: {mismatch:?}"
        );
        assert!(!store.version_exists(&wrong).await.expect("version exists"));
        let after_complete = upload.upload_part(1, Bytes::from_static(b"x")).await;
        assert!(after_complete.is_err(), "the mismatched upload has ended");
    }

    #[tokio::test]
    async fn test_get_nonexistent_chunk() {
        let (_temp_dir, store) = setup().await;
        let hash = "abcdef1234567890";
        let offset = 0;
        let size = 100;

        match store.get_version_chunk(hash, offset, size).await {
            Ok(_) => panic!("Expected error when getting non-existent chunk"),
            Err(OxenError::VersionStoreBlobMissing { hash: missing }) => {
                assert_eq!(missing, hash);
            }
            Err(e) => {
                panic!("Unexpected error when getting non-existent chunk: {e:?}");
            }
        }
    }

    #[tokio::test]
    async fn test_store_and_get_version_derived() {
        let (_temp_dir, store) = setup().await;
        let orig_hash = "aaaaaaaaaaaaaaaa";
        let derived_filename = "100x200.jpg";
        let derived_data = b"fake resized image bytes for hash aaaaaaaaaaaaaaaa";

        // Store derived
        store
            .store_version_derived(
                orig_hash,
                derived_filename,
                Bytes::from_static(derived_data),
            )
            .await
            .unwrap();

        // Retrieve via stream and verify content
        use futures::StreamExt;
        let mut stream = store
            .get_version_derived_stream(orig_hash, derived_filename)
            .await
            .unwrap();
        let mut collected = Vec::new();
        while let Some(chunk) = stream.next().await {
            collected.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(collected, derived_data);
        assert_eq!(
            store
                .get_version_derived_size(orig_hash, derived_filename)
                .await
                .unwrap(),
            derived_data.len() as u64
        );
    }

    /// `copy_version_to_path` must land bytes + stamp the mtime atomically. This is the
    /// working-tree publish path that `restore_file` (oxen pull/checkout/restore) drives —
    /// losing the mtime here is what defeats the `oxen status` size+mtime fast path.
    #[tokio::test]
    async fn test_copy_version_to_path_with_mtime_stamps_atomically() {
        let (_temp_dir, store) = setup().await;
        let data = b"working-tree publish content";
        let hash = hasher::hash_buffer(data);
        store
            .store_version(&hash, Bytes::from_static(data))
            .await
            .unwrap();

        let dest_dir = TempDir::new().unwrap();
        let dest_path = dest_dir.path().join("subdir/output.bin");
        let mtime = SystemTime::UNIX_EPOCH + std::time::Duration::new(1_700_000_000, 123_456_789);

        store
            .copy_version_to_path(&hash, &dest_path, mtime)
            .await
            .unwrap();

        assert_eq!(std::fs::read(&dest_path).unwrap(), data);
        let actual = std::fs::metadata(&dest_path).unwrap().modified().unwrap();
        assert_eq!(actual, mtime);
    }

    /// Missing source hash surfaces as `VersionStoreDataMissing` and the call must not
    /// leave a scratch sibling or zero-byte file next to the destination.
    #[tokio::test]
    async fn test_copy_version_to_path_missing_version() {
        let (_temp_dir, store) = setup().await;
        let dest_dir = TempDir::new().unwrap();
        let dest_path = dest_dir.path().join("out.bin");
        let mtime = SystemTime::UNIX_EPOCH + std::time::Duration::new(1_700_000_000, 0);

        let result = store
            .copy_version_to_path("0000000000000000", &dest_path, mtime)
            .await;
        assert!(matches!(
            result,
            Err(OxenError::VersionStoreDataMissing { .. })
        ));
        assert!(!dest_path.exists());
        let names: Vec<_> = std::fs::read_dir(dest_dir.path())
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.file_name()))
            .collect();
        assert!(names.is_empty(), "leftover entries: {names:?}");
    }
}
