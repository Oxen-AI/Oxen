//! Atomic publish via the write-temp-then-rename pattern.
//!
//! [`AtomicFile`] is the public entry point — see its rustdoc for the contract. Module-private
//! [`AtomicTempFile`] is the underlying resource and is intentionally not re-exported: the
//! "you must call `commit` to publish, or the write is silently discarded" invariant only has
//! to be honored inside this module.

use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use rayon::prelude::*;
use std::collections::HashSet;
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use tokio::io::AsyncReadExt;
use xxhash_rust::xxh3::{Xxh3, xxh3_128};

use crate::constants;
use crate::error::OxenError;
use crate::model::MerkleHash;
use crate::tasks;
use crate::util::hasher::{HashingReader, HashingWriter};

/// Infix used in `AtomicTempFile` scratch file names: `<target_basename>.oxentmp.<random>`. Private
/// to keep all knowledge of the pattern in this module — when fsck (or any other sweeper) needs to
/// recognize these temp files, the right move is to add a helper here that does the matching,
/// rather than re-export this constant.
const ATOMIC_TEMP_INFIX: &str = ".oxentmp.";

/// A temp file opened in `target`'s parent directory, ready to be written into and then atomically
/// renamed over `target` via `commit`.
///
/// **Sync** per `docs/async_policy.md`. Async callers run this inside a `tasks::spawn_blocking`
/// closure (directly, or via the **Channel hand-off** pattern for streaming sources — see
/// [`AtomicFile::stream_async`]).
///
/// Private on purpose: the type carries a "you must call `commit` to publish, or the write is
/// silently discarded" invariant. External callers use [`AtomicFile`] and its terminal methods
/// ([`write`][AtomicFile::write] / [`stream`][AtomicFile::stream] /
/// [`stream_async`][AtomicFile::stream_async] / [`copy_from`][AtomicFile::copy_from] /
/// [`move_from`][AtomicFile::move_from]), which take care of the commit step.
///
/// The scratch filename is `<target_basename>.oxentmp.<random>` so the `.oxentmp.` infix is a
/// deterministic shape fsck can match on (via a future helper here) for orphans left behind by
/// hard-kills, even when atomic writes start landing under the working tree where third-party files
/// live.
///
/// Drop semantics: if the handle is dropped without `commit` (panic, error return),
/// `tempfile::NamedTempFile`'s Drop unlinks the scratch file. After a successful `commit`, the temp
/// path has been renamed away, so the handle is consumed and there is nothing to unlink.
struct AtomicTempFile {
    tmp: tempfile::NamedTempFile,
    target: PathBuf,
}

impl AtomicTempFile {
    /// Open a new temp file as a sibling of `target`. Creates `target`'s parent directory if
    /// needed. The temp lives in that parent so the eventual rename stays on one filesystem (POSIX
    /// `rename` is only atomic when src and dst share a filesystem). Scratch filename:
    /// `<target_basename>.oxentmp.<random>`. With `private_mode`, only its owner can read or write
    /// it, and otherwise it gets the mode `File::create` gives a new file.
    fn create(target: &Path, private_mode: bool) -> Result<Self, OxenError> {
        // Validate the target shape before any on-disk side effects, so a malformed input (e.g.
        // a trailing-slash path with no filename component) doesn't leave behind a freshly-created
        // parent directory.
        let target_name = target.file_name().ok_or_else(|| {
            OxenError::file_create_error(
                target,
                std::io::Error::other("target path has no filename component"),
            )
        })?;

        let temp_dir = create_parent_dir(target)?.unwrap_or_else(|| Path::new("."));

        // `tempfile::Builder` produces `<prefix><random><suffix>`, so emitting the `.oxentmp.`
        // infix as part of the prefix yields `<target>.oxentmp.<random>`. The random part is
        // short alphanumeric (~6 chars), unique per directory.
        let temp_prefix = format!("{}{}", target_name.to_string_lossy(), ATOMIC_TEMP_INFIX);
        let mut builder = tempfile::Builder::new();
        builder.prefix(&temp_prefix).suffix("");
        // tempfile creates its files readable by their owner alone. A published file takes
        // `File::create`'s 0666 instead, which the umask narrows the same way.
        #[cfg(unix)]
        if !private_mode {
            builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o666));
        }
        #[cfg(not(unix))]
        let _ = private_mode;
        let tmp = builder.tempfile_in(temp_dir).map_err(|err| {
            // `tempfile::Builder` generates the random suffix internally, so we don't
            // know the exact path it tried to create. Report the pattern instead, with
            // `<random>` standing in for the unknown alphanumeric tail — directionally
            // honest about what failed (the tempfile, not `temp_dir` itself).
            OxenError::file_create_error(temp_dir.join(format!("{temp_prefix}<random>")), err)
        })?;

        Ok(Self {
            tmp,
            target: target.to_path_buf(),
        })
    }

    /// Mutable reference to the underlying sync writer. Use with `write_all`, or pass to
    /// `std::io::copy(&mut reader, tmp.as_writer())` for streamed payloads. The reference derefs
    /// to `std::fs::File`, so `.sync_all()` and other `File` methods are also available when
    /// needed by the caller.
    fn as_writer(&mut self) -> &mut tempfile::NamedTempFile {
        &mut self.tmp
    }

    /// Record the mtime the published file should carry. Call this before [`commit`] so the
    /// stamp is part of the atomic publish — after `commit`, mtime stamping on the canonical
    /// path is no longer crash-safe. Leaves atime untouched (passing `None` for the atime
    /// argument) so `noatime`-mounted filesystems don't surface a spurious `EPERM`.
    fn set_mtime(&mut self, mtime: SystemTime) -> Result<(), OxenError> {
        let ft = filetime::FileTime::from_system_time(mtime);
        filetime::set_file_handle_times(self.tmp.as_file(), None, Some(ft))?;
        Ok(())
    }

    /// fsync the data, rename the temp file over `target`, then best-effort fsync the parent
    /// directory so the rename itself survives a crash. The parent fsync may fail on platforms
    /// that don't support fsync-on-directory (notably Windows), which is fine.
    fn commit(self) -> Result<(), OxenError> {
        self.tmp.as_file().sync_all()?;
        let target = self.target.clone();
        self.rename_into_place().map_err(|(temp_path, err)| {
            let _ = std::fs::remove_file(&temp_path);
            OxenError::file_rename_error(&temp_path, &target, err)
        })
    }

    /// Rename the temp file over `target`, then best-effort fsync the parent directory. A failed
    /// rename returns the temp file's path with the error, and leaves the file there for the
    /// caller to remove.
    fn rename_into_place(self) -> Result<(), (PathBuf, std::io::Error)> {
        let Self { tmp, target } = self;

        // Route around `tempfile::NamedTempFile::persist`, which calls `MoveFileExW` directly on
        // Windows and hits transient `ERROR_ACCESS_DENIED` / `ERROR_SHARING_VIOLATION` failures
        // when another process or thread momentarily holds the target (antivirus, search
        // indexers, concurrent writers racing for the same path). `keep()` consumes the handle
        // and disables `NamedTempFile`'s auto-deletion, handing back the path; we then call
        // `std::fs::rename`, which since Rust 1.85 (rust-lang/rust#131072) uses
        // `SetFileInformationByHandle(FileRenameInfoEx)` with POSIX semantics on Windows 10
        // 1607+ — atomic and immune to that contention. On Linux it's just `rename(2)`.
        let (_file, temp_path) = tmp
            .keep()
            .map_err(|err| (err.file.path().to_path_buf(), err.error))?;
        std::fs::rename(&temp_path, &target).map_err(|err| (temp_path, err))?;
        sync_parent_best_effort(&target);
        Ok(())
    }
}

/// Best-effort fsync of `target`'s parent directory, so a rename into it survives a crash. A
/// failure is only logged, since Windows cannot fsync a directory at all.
fn sync_parent_best_effort(target: &Path) {
    let parent = parent_or_cwd(target);
    if let Err(err) = sync_path(parent) {
        log::debug!("Atomic publish: parent fsync failed for {parent:?}: {err}");
    }
}

/// `path`'s parent directory, or `.` when it is a bare file name.
fn parent_or_cwd(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// Sync the file or directory at `path`, making its bytes or its entries durable.
pub(crate) fn sync_path(path: &Path) -> Result<(), OxenError> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|err| OxenError::file_error(path, err))
}

/// On macOS, make durable every write on `dir`'s volume that a file sync handed to the device before
/// this call, and every rename on it. Elsewhere it does nothing.
pub(crate) fn sync_filesystem(dir: &Path) -> Result<(), OxenError> {
    // `sync_all` is `F_FULLFSYNC` on macOS, and on APFS one, even on a directory, commits every
    // earlier rename on the volume and drains the drive's cache of every earlier `fsync(2)`.
    #[cfg(target_os = "macos")]
    sync_path(dir)?;
    #[cfg(not(target_os = "macos"))]
    let _ = dir;
    Ok(())
}

/// Create `target`'s parent directory if it has one, and return it.
fn create_parent_dir(target: &Path) -> Result<Option<&Path>, OxenError> {
    let parent = target.parent().filter(|p| !p.as_os_str().is_empty());
    if let Some(parent) = parent {
        std::fs::create_dir_all(parent).map_err(|err| OxenError::file_create_error(parent, err))?;
    }
    Ok(parent)
}

/// Atomic publish to a target path via the write-temp-then-rename pattern. A crash at any point
/// leaves either the prior contents at `target` (if any) or the new contents, never a torn file.
///
/// Build with [`new`][Self::new] and chain `with_*` options; finish with a terminal method —
/// [`write`][Self::write] for in-memory bytes, [`write_with`][Self::write_with] for an encoder that
/// owns its writer, [`stream`][Self::stream] for sync `Read`, [`stream_async`][Self::stream_async]
/// for `AsyncRead`, [`copy_from`][Self::copy_from] for a source file, or `move_from` for a temp
/// file already written and hashed.
///
/// - `with_hash(h)`: the terminal method hashes the published bytes and refuses to publish if the
///   XXH3-128 digest doesn't match — `target` is unchanged on mismatch and
///   [`OxenError::HashMismatch`] is returned. [`write`][Self::write] hashes the in-memory bytes
///   before any filesystem side effect; the streaming and copy variants hash in-passing and drop
///   the temp file on mismatch. `move_from` compares `h` with the hash its caller computed while
///   writing the file.
/// - `with_mtime(t)`: the terminal method stamps the published file with `t` atomically with the
///   bytes, so a crash leaves either the prior contents or the new (correctly-stamped) contents
///   at `target`, never a wrong-mtime file.
/// - `with_private_mode()`: on Unix, the published file can be read and written by its owner
///   alone (0600), for a file holding credentials. Without it, the file gets the mode
///   `File::create` gives a new one (0666 narrowed by the umask, so usually 0644). `move_from`
///   renames the file it is given with that file's own mode, and takes this mode only when it
///   copies the file across filesystems.
///
/// Sync on purpose where possible: per `docs/async_policy.md`, most leaf filesystem utilities use
/// `std::fs` and run inside a `tasks::spawn_blocking` provided by the calling operation.
/// [`stream_async`][Self::stream_async] is the only `async` terminal, and uses the Channel
/// hand-off pattern to bridge an async reader to a sync writer.
#[must_use = "AtomicFile does nothing until a terminal method (write/write_with/stream/stream_from_paths/stream_async/copy_from/move_from) is called"]
#[derive(Debug, Clone)]
pub struct AtomicFile {
    target: PathBuf,
    expected_hash: Option<MerkleHash>,
    mtime: Option<SystemTime>,
    private_mode: bool,
}

impl AtomicFile {
    /// Start building an atomic publish targeting `target`. No filesystem side effects yet — the
    /// temp file is materialized inside the terminal method.
    pub fn new(target: impl AsRef<Path>) -> Self {
        Self {
            target: target.as_ref().to_path_buf(),
            expected_hash: None,
            mtime: None,
            private_mode: false,
        }
    }

    /// Hash the published bytes and refuse to publish on mismatch.
    pub fn with_hash(mut self, expected_hash: MerkleHash) -> Self {
        self.expected_hash = Some(expected_hash);
        self
    }

    /// Stamp the published file with `mtime` atomically with the bytes.
    pub fn with_mtime(mut self, mtime: SystemTime) -> Self {
        self.mtime = Some(mtime);
        self
    }

    /// On Unix, publish a file only its owner can read or write (0600), for one holding
    /// credentials.
    pub fn with_private_mode(mut self) -> Self {
        self.private_mode = true;
        self
    }

    /// Publish in-memory `contents` to the target path. Use for small payloads (HEAD, TOML
    /// config, refs files). For streaming sources use [`stream`][Self::stream] /
    /// [`stream_async`][Self::stream_async]; for a file source use [`copy_from`][Self::copy_from].
    pub fn write(self, contents: &[u8]) -> Result<(), OxenError> {
        self.fill_from_bytes(contents)?.commit()
    }

    /// Write in-memory `contents` to a new temp file beside the target, hash-checked before any
    /// filesystem side effect and stamped as this publish's options ask, ready to rename into
    /// place.
    fn fill_from_bytes(&self, contents: &[u8]) -> Result<AtomicTempFile, OxenError> {
        if let Some(expected) = self.expected_hash {
            let actual = MerkleHash::new(xxh3_128(contents));
            if actual != expected {
                return Err(OxenError::HashMismatch {
                    path: self.target.clone(),
                    expected,
                    actual,
                });
            }
        }
        let mut tmp = AtomicTempFile::create(&self.target, self.private_mode)?;
        tmp.as_writer().write_all(contents)?;
        if let Some(mtime) = self.mtime {
            tmp.set_mtime(mtime)?;
        }
        Ok(tmp)
    }

    /// Hash-check when a digest was set, stamp the mtime, and rename the scratch over the target.
    /// `actual_hash` must be `Some` whenever [`with_hash`][Self::with_hash] was set.
    fn publish(
        self,
        mut tmp: AtomicTempFile,
        actual_hash: Option<MerkleHash>,
    ) -> Result<(), OxenError> {
        self.verify_and_stamp(&mut tmp, actual_hash)?;
        tmp.commit()
    }

    /// Hash-check when a digest was set, and stamp the mtime on the scratch. `actual_hash` must be
    /// `Some` whenever [`with_hash`][Self::with_hash] was set.
    fn verify_and_stamp(
        &self,
        tmp: &mut AtomicTempFile,
        actual_hash: Option<MerkleHash>,
    ) -> Result<(), OxenError> {
        match (self.expected_hash, actual_hash) {
            (Some(expected), Some(actual)) if actual != expected => {
                return Err(OxenError::HashMismatch {
                    path: self.target.clone(),
                    expected,
                    actual,
                });
            }
            (Some(_), None) => {
                return Err(OxenError::internal_error(format!(
                    "AtomicFile::publish: {:?} expected a verified digest but none was computed; \
                     refusing to publish unverified bytes",
                    self.target
                )));
            }
            _ => {}
        }
        if let Some(mtime) = self.mtime {
            tmp.set_mtime(mtime)?;
        }
        Ok(())
    }

    /// Publish whatever `fill` writes to the target path. The fit for encoders that take ownership
    /// of a `Write` — Polars' `ParquetWriter` / `CsvWriter` / `IpcWriter` / `JsonWriter`. `fill`
    /// must write the complete payload: a short write returning `Ok` publishes a truncated file.
    /// Pair with [`with_hash`][Self::with_hash] to turn that into a refused publish.
    pub fn write_with<F>(self, fill: F) -> Result<(), OxenError>
    where
        F: FnOnce(&mut dyn Write) -> Result<(), OxenError>,
    {
        let mut tmp = AtomicTempFile::create(&self.target, self.private_mode)?;
        let actual_hash = {
            let mut buf_writer =
                std::io::BufWriter::with_capacity(constants::STREAMING_BUF_SIZE, tmp.as_writer());
            let actual = if self.expected_hash.is_some() {
                let mut hashing = HashingWriter::new(&mut buf_writer);
                fill(&mut hashing)?;
                Some(MerkleHash::new(hashing.digest128()))
            } else {
                fill(&mut buf_writer)?;
                None
            };
            // `std::io::BufWriter::Drop` attempts to flush but silently swallows errors. Flush
            // explicitly so any IO error propagates before the hash check / mtime stamp / rename.
            buf_writer.flush()?;
            actual
        };
        self.publish(tmp, actual_hash)
    }

    /// Publish everything yielded by sync `reader` to the target path. Driven by `std::io` so
    /// it's callable from sync code paths that can't host a tokio runtime.
    pub fn stream<R>(self, reader: &mut R) -> Result<(), OxenError>
    where
        R: std::io::Read + ?Sized,
    {
        self.fill(reader, constants::STREAMING_BUF_SIZE)?.commit()
    }

    /// Write the contents of file `src` to a new temp file beside the target, as
    /// [`fill`][Self::fill] does.
    fn fill_from_file(&self, src: &Path) -> Result<AtomicTempFile, OxenError> {
        let mut src_file = File::open(src).map_err(|err| OxenError::file_error(src, err))?;
        let len = src_file
            .metadata()
            .map_err(|err| OxenError::file_error(src, err))?
            .len();
        // Copying through `HashingReader` into a `BufWriter` writes the writer's whole buffer
        // before the first read, so a buffer no larger than the file keeps each small file from
        // paying to zero 10 MiB, which in an add of many small files outweighs the copying itself.
        let buf_size = usize::try_from(len)
            .unwrap_or(usize::MAX)
            .min(constants::STREAMING_BUF_SIZE);
        self.fill(&mut src_file, buf_size)
    }

    /// Write everything `reader` yields to a new temp file beside the target, through a buffer of
    /// `buf_size` bytes, hash-checked and stamped as this publish's options ask, ready to rename
    /// into place.
    fn fill<R>(&self, reader: &mut R, buf_size: usize) -> Result<AtomicTempFile, OxenError>
    where
        R: std::io::Read + ?Sized,
    {
        let mut tmp = AtomicTempFile::create(&self.target, self.private_mode)?;
        let actual_hash = {
            let mut buf_writer = std::io::BufWriter::with_capacity(buf_size, tmp.as_writer());
            let actual = if self.expected_hash.is_some() {
                let mut hashing = HashingReader::new(reader);
                std::io::copy(&mut hashing, &mut buf_writer)?;
                Some(MerkleHash::new(hashing.digest128()))
            } else {
                std::io::copy(reader, &mut buf_writer)?;
                None
            };
            // `std::io::BufWriter::Drop` attempts to flush but silently swallows errors. Flush
            // explicitly so any IO error propagates before the hash check / mtime stamp / rename.
            buf_writer.flush()?;
            actual
        };
        self.verify_and_stamp(&mut tmp, actual_hash)?;
        Ok(tmp)
    }

    /// Publish the in-order concatenation of `paths` to the target path, opening one source file
    /// at a time. Bounds open file descriptors to O(1) regardless of how many paths there are —
    /// the fit for reassembling a file from many chunk files. On success the concatenated bytes
    /// are hash-verified — when a hash was set via [`with_hash`][Self::with_hash] — and atomically
    /// renamed into place; on any error the scratch file drops without touching the target.
    pub fn stream_from_paths(self, paths: &[PathBuf]) -> Result<(), OxenError> {
        let mut tmp = AtomicTempFile::create(&self.target, self.private_mode)?;
        // Reuse one large buffer across every chunk and write each block straight to the temp
        // file. At most one chunk descriptor and one buffer are live at a time, and both reads and
        // writes move in ~10 MB blocks rather than the 8 KB `std::io::copy` default.
        let mut hasher = self.expected_hash.map(|_| Xxh3::new());
        let mut buf = vec![0u8; constants::STREAMING_BUF_SIZE];
        {
            let writer = tmp.as_writer();
            for path in paths {
                let mut src = File::open(path)?;
                loop {
                    let n = src.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    if let Some(h) = hasher.as_mut() {
                        h.update(&buf[..n]);
                    }
                    writer.write_all(&buf[..n])?;
                }
            }
        }
        let hash_result = hasher.map(|h| MerkleHash::new(h.digest128()));
        self.publish(tmp, hash_result)
    }

    /// Publish everything yielded by async `reader` to the target path.
    ///
    /// Uses the **Channel hand-off** pattern from `docs/async_policy.md`: the async reader runs on
    /// the Tokio runtime, the sync writer runs on the blocking pool inside a `spawn_blocking`,
    /// and a bounded `tokio::sync::mpsc` channel bridges them. The bound (2 in-flight chunks ×
    /// 10 MB each) keeps memory bounded by exerting backpressure on the reader when the writer
    /// is slow.
    ///
    /// Used for files whose size is unknown ahead of time or known to be large (e.g.
    /// version-store blobs streamed from S3 or a push request body).
    ///
    /// The writer holds its blocking thread while it waits on `reader`, so a reader that needs a
    /// blocking thread of its own, such as a `tokio::fs::File`, stalls the stream until a second
    /// one is free, and forever on a runtime with only one. Publish a local file with
    /// [`Self::copy_from`] in a blocking task instead.
    pub async fn stream_async<R>(self, reader: &mut R) -> Result<(), OxenError>
    where
        R: tokio::io::AsyncRead + Unpin + ?Sized,
    {
        /// Internal protocol for the async-reader → sync-writer hand-off. The explicit `Eof`
        /// variant is what distinguishes "reader finished cleanly" from "reader's future was
        /// dropped mid-stream". Without it, a cancelled caller would close the channel and the
        /// writer would interpret that as a clean EOF and commit a truncated file.
        enum StreamMsg {
            Chunk(Bytes),
            Err(std::io::Error),
            Eof,
        }

        let Self {
            target,
            expected_hash,
            mtime,
            private_mode,
        } = self;
        let mut reader = tokio::io::BufReader::with_capacity(constants::STREAMING_BUF_SIZE, reader);
        let (tx, mut rx) = tokio::sync::mpsc::channel::<StreamMsg>(2);
        // Sync writer side: pull messages off the channel into an `AtomicTempFile`. Commit *only*
        // after seeing an explicit `StreamMsg::Eof`. Anything else — channel-closed before Eof,
        // or `StreamMsg::Err` — means the reader didn't finish cleanly (cancellation, panic, IO
        // failure), so we return an error and let `tmp` drop without committing so the partial
        // scratch is unlinked.
        //
        // When `expected_hash` is `Some`, every chunk also feeds an `Xxh3` hasher and the rename
        // is skipped if the final digest doesn't match. `tmp` drops in that case so `target` is
        // never overwritten — verify-before-publish, not publish-then-rollback.
        //
        // When `mtime` is `Some`, stamp the target file with the correct mtime after writing and
        // before committing.
        let writer = tasks::spawn_blocking(move || -> Result<(), OxenError> {
            let mut tmp = AtomicTempFile::create(&target, private_mode)?;
            let mut hasher = expected_hash.map(|_| Xxh3::new());
            let mut saw_eof = false;
            while let Some(msg) = rx.blocking_recv() {
                match msg {
                    StreamMsg::Chunk(chunk) => {
                        if let Some(h) = hasher.as_mut() {
                            h.update(&chunk);
                        }
                        tmp.as_writer().write_all(&chunk)?;
                    }
                    StreamMsg::Err(err) => return Err(err.into()),
                    StreamMsg::Eof => {
                        saw_eof = true;
                        break;
                    }
                }
            }
            if !saw_eof {
                return Err(std::io::Error::other(format!(
                    "AtomicFile::stream_async: stream to {target:?} ended before EOF; \
                     partial write discarded"
                ))
                .into());
            }
            if let (Some(expected), Some(hasher)) = (expected_hash, hasher) {
                let actual = MerkleHash::new(hasher.digest128());
                if actual != expected {
                    return Err(OxenError::HashMismatch {
                        path: target,
                        expected,
                        actual,
                    });
                }
            }
            if let Some(mtime) = mtime {
                tmp.set_mtime(mtime)?;
            }
            tmp.commit()
        });
        let mut buf = BytesMut::with_capacity(constants::STREAMING_BUF_SIZE);
        loop {
            if buf.capacity() == 0 {
                buf.reserve(constants::STREAMING_BUF_SIZE);
            }
            match reader.read_buf(&mut buf).await {
                Ok(0) => {
                    let _ = tx.send(StreamMsg::Eof).await;
                    break;
                }
                Ok(_) => {
                    let chunk = buf.split().freeze();
                    if tx.send(StreamMsg::Chunk(chunk)).await.is_err() {
                        // Writer dropped (errored or panicked). The error surfaces via the
                        // `writer.await` below; nothing useful to do here.
                        break;
                    }
                }
                Err(err) => {
                    let _ = tx.send(StreamMsg::Err(err)).await;
                    break;
                }
            }
        }
        drop(tx);
        writer.await?
    }

    /// Publish the contents of file `src` to the target path. `src` and the target must live on
    /// the same filesystem (POSIX `rename` is only atomic on one filesystem).
    ///
    /// Note: the `AtomicFile`'s target is the destination and `src` is the source — opposite of
    /// `std::fs::copy(src, dst)`'s positional ordering.
    pub fn copy_from(self, src: &Path) -> Result<(), OxenError> {
        self.fill_from_file(src)?.commit()
    }

    /// Publish `file`, whose bytes hash to `file_hash` when given, by renaming it over the target,
    /// which takes no copy when `file` is on the target's filesystem. On another filesystem, copy it
    /// instead. A [`with_hash`][Self::with_hash] digest is compared with `file_hash`, which the
    /// caller must have computed from the file's bytes.
    pub(crate) fn move_from(
        self,
        file: tempfile::NamedTempFile,
        file_hash: Option<MerkleHash>,
    ) -> Result<(), OxenError> {
        let mut tmp = AtomicTempFile {
            tmp: file,
            target: self.target.clone(),
        };
        self.verify_and_stamp(&mut tmp, file_hash)?;
        create_parent_dir(&self.target)?;
        tmp.tmp.as_file().sync_all()?;
        match tmp.rename_into_place() {
            Ok(()) => Ok(()),
            Err((temp_path, err)) if err.kind() == std::io::ErrorKind::CrossesDevices => {
                let copied = self.copy_from(&temp_path);
                let _ = std::fs::remove_file(&temp_path);
                copied
            }
            Err((temp_path, err)) => {
                let _ = std::fs::remove_file(&temp_path);
                Err(OxenError::file_rename_error(&temp_path, &self.target, err))
            }
        }
    }

    /// Open a scratch file of `len` bytes for writes at arbitrary offsets, published to the target
    /// by [`AtomicPartsFile::commit`]. Dropping it uncommitted discards everything written.
    pub(crate) fn open_for_parts(self, len: u64) -> Result<AtomicPartsFile, OxenError> {
        let tmp = AtomicTempFile::create(&self.target, self.private_mode)?;
        tmp.tmp.as_file().set_len(len)?;
        Ok(AtomicPartsFile { file: self, tmp })
    }
}

/// A scratch file filled by writes at offsets, from any number of threads at once, then published
/// to its [`AtomicFile`] target in one atomic rename.
pub(crate) struct AtomicPartsFile {
    file: AtomicFile,
    tmp: AtomicTempFile,
}

impl AtomicPartsFile {
    /// Write `data` at `offset`.
    pub(crate) fn write_at(&self, offset: u64, data: &[u8]) -> Result<(), OxenError> {
        super::write_at(self.tmp.tmp.path(), offset, data)
    }

    /// Publish the file. `actual_hash` is the digest of the bytes written, which must match the
    /// target's [`with_hash`][AtomicFile::with_hash] when one was set.
    pub(crate) fn commit(self, actual_hash: Option<MerkleHash>) -> Result<(), OxenError> {
        self.file.publish(self.tmp, actual_hash)
    }
}

/// Atomic publishes of many files under one directory, made durable together by
/// [`publish`][Self::publish]: on macOS with two filesystem-wide syncs rather than two per file,
/// and on Linux by syncing every file, and every directory from the batch's root down to each
/// file, in parallel, then each directory above the root on the same filesystem. The path to a
/// file already in place is made durable too when the batch is told of it, since an earlier batch
/// that failed or was interrupted can leave a file, or a directory above it, in place but not yet
/// synced. Every target must be on one filesystem.
/// Dropping the batch unpublished removes every temp file it wrote.
pub(crate) struct AtomicFileBatch {
    pending: Mutex<Vec<PendingRename>>,
    /// The directory every target is under.
    root: PathBuf,
    /// Each directory from `root` down to each target's own, synced on Linux once the renames
    /// finish.
    dirs_to_sync: Mutex<HashSet<PathBuf>>,
}

/// A temp file written for an [`AtomicFileBatch`], closed and waiting to be renamed over `target`.
struct PendingRename {
    temp: tempfile::TempPath,
    target: PathBuf,
}

impl AtomicFileBatch {
    /// A batch whose targets are all under directory `root`.
    pub(crate) fn new(root: &Path) -> Self {
        Self {
            pending: Mutex::default(),
            root: root.to_path_buf(),
            dirs_to_sync: Mutex::default(),
        }
    }

    /// Write the contents of file `src` to a temp file beside `file`'s target, honoring its
    /// [`with_hash`][AtomicFile::with_hash] and [`with_mtime`][AtomicFile::with_mtime], to publish
    /// with the rest of the batch. Safe to call from many threads at once.
    pub(crate) fn copy_from(&self, file: AtomicFile, src: &Path) -> Result<(), OxenError> {
        self.add(file.fill_from_file(src)?)
    }

    /// Write `contents` to a temp file beside `file`'s target, honoring its
    /// [`with_hash`][AtomicFile::with_hash] and [`with_mtime`][AtomicFile::with_mtime], to publish
    /// with the rest of the batch. Safe to call from many threads at once.
    pub(crate) fn write(&self, file: AtomicFile, contents: &[u8]) -> Result<(), OxenError> {
        self.add(file.fill_from_bytes(contents)?)
    }

    /// Have the publish make `target`, a file already in place, durable with the batch's own
    /// files. Safe to call from many threads at once.
    pub(crate) fn keep(&self, target: &Path) {
        self.record_path(target);
    }

    /// Keep `tmp` to rename over its target at [`publish`][Self::publish]. On macOS its bytes go
    /// toward the device now, with a plain `fsync(2)` that the publish's filesystem-wide syncs make
    /// durable. On Linux the publish syncs them, and elsewhere they are synced now.
    fn add(&self, tmp: AtomicTempFile) -> Result<(), OxenError> {
        #[cfg(target_os = "macos")]
        rustix::fs::fsync(tmp.tmp.as_file()).map_err(std::io::Error::from)?;
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        tmp.tmp.as_file().sync_all()?;
        let AtomicTempFile { tmp, target } = tmp;
        self.record_path(&target);
        self.pending.lock().push(PendingRename {
            temp: tmp.into_temp_path(),
            target,
        });
        Ok(())
    }

    /// Record each directory from the root down to `target`'s own for the publish to sync.
    fn record_path(&self, target: &Path) {
        self.dirs_to_sync.lock().extend(
            target
                .ancestors()
                .skip(1)
                .take_while(|dir| dir.starts_with(&self.root))
                .map(Path::to_path_buf),
        );
    }

    /// Rename every file written into place, in parallel, then make the batch's files, and those
    /// it was told of with [`keep`][Self::keep], durable on macOS and Linux. A failed rename or
    /// sync fails the publish: renames already underway finish, so which of the other files got
    /// published varies, and every temp file not renamed is removed.
    pub(crate) fn publish(self) -> Result<(), OxenError> {
        let pending = self.pending.into_inner();
        let dirs = self.dirs_to_sync.into_inner();
        if pending.is_empty() && dirs.is_empty() {
            return Ok(());
        }
        // So the temp files' bytes reach the device before any rename does
        if !pending.is_empty() {
            sync_filesystem(&self.root)?;
        }
        #[cfg(target_os = "linux")]
        pending.par_iter().try_for_each(PendingRename::sync)?;
        // Concurrent renames finish sooner than one at a time on APFS. A temp file whose rename
        // never starts is removed when rayon drops the rest of `pending`.
        pending
            .into_par_iter()
            .try_for_each(PendingRename::rename)?;
        sync_filesystem(&self.root)?;
        #[cfg(target_os = "linux")]
        {
            use std::io::ErrorKind;
            use std::os::unix::fs::MetadataExt;

            dirs.into_par_iter().try_for_each(|dir| sync_path(&dir))?;
            // So a crash can't lose the path to the root, which an earlier publish may have created
            // and left unsynced. A directory on another filesystem can't lose it, and one this
            // process can't read is one it didn't create.
            let root = super::canonicalize(&self.root)?;
            let device = root
                .metadata()
                .map_err(|err| OxenError::file_error(&root, err))?
                .dev();
            for dir in root.ancestors().skip(1) {
                let metadata = dir
                    .metadata()
                    .map_err(|err| OxenError::file_error(dir, err))?;
                if metadata.dev() != device {
                    break;
                }
                match File::open(dir) {
                    Ok(file) => file
                        .sync_all()
                        .map_err(|err| OxenError::file_error(dir, err))?,
                    Err(err) if err.kind() == ErrorKind::PermissionDenied => {}
                    Err(err) => return Err(OxenError::file_error(dir, err)),
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        drop(dirs);
        Ok(())
    }
}

impl PendingRename {
    /// Make the temp file's bytes durable.
    #[cfg(target_os = "linux")]
    fn sync(&self) -> Result<(), OxenError> {
        sync_path(&self.temp)
    }

    /// Rename the temp file over its target, removing the temp file when the rename fails.
    fn rename(self) -> Result<(), OxenError> {
        let Self { temp, target } = self;
        // `keep` then `std::fs::rename`, for the Windows reason `rename_into_place` gives
        let temp_path = temp
            .keep()
            .map_err(|err| OxenError::file_rename_error(&err.path, &target, err.error))?;
        if let Err(err) = std::fs::rename(&temp_path, &target) {
            let _ = std::fs::remove_file(&temp_path);
            return Err(OxenError::file_rename_error(&temp_path, &target, err));
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        sync_parent_best_effort(&target);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{ATOMIC_TEMP_INFIX, AtomicFile, AtomicFileBatch, AtomicTempFile};
    use crate::error::OxenError;
    use crate::model::MerkleHash;
    use crate::tasks;
    use crate::test;
    use std::collections::HashSet;
    use std::io::Write;
    use std::time::{Duration, SystemTime};
    use xxhash_rust::xxh3::xxh3_128;

    /// `AtomicFile::new()` (plus the builder chain) must not touch the filesystem — the temp
    /// file is materialized inside the terminal method. This guarantee is what makes the
    /// verify-before-publish semantic on `write` work: a hash mismatch can leave nothing on
    /// disk only because nothing was created yet. Lock the invariant down here so a future
    /// refactor that eagerly opens the temp in `new()` fails the test loudly.
    #[test]
    fn test_atomic_file_new_makes_no_filesystem_changes() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let target = dir.join("never_created");
            let mtime = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
            let bogus_hash = MerkleHash::new(0xdead_beef_dead_beef_dead_beef_dead_beefu128);

            // Build a fully-configured AtomicFile and drop it without calling a terminal.
            let _ = AtomicFile::new(&target)
                .with_hash(bogus_hash)
                .with_mtime(mtime);

            assert!(
                !target.exists(),
                "AtomicFile::new() must not create the target"
            );
            let names: Vec<_> = std::fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|e| e.file_name()))
                .collect();
            assert!(
                names.is_empty(),
                "AtomicFile::new() / with_* leaked something onto disk: {names:?}",
            );
            Ok(())
        })
    }

    #[tokio::test]
    async fn test_atomic_write_round_trip() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("file.txt");
            AtomicFile::new(&target).write(b"hello world")?;

            let contents = tokio::fs::read(&target).await?;
            assert_eq!(contents, b"hello world");

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                use std::path::Path;
                let mode = |path: &Path| -> Result<u32, OxenError> {
                    Ok(std::fs::metadata(path)?.permissions().mode() & 0o777)
                };
                let created = dir.join("created.txt");
                std::fs::File::create(&created)?;
                assert_eq!(
                    mode(&target)?,
                    mode(&created)?,
                    "a published file gets the mode File::create gives a new one"
                );
                let private = dir.join("private.txt");
                AtomicFile::new(&private)
                    .with_private_mode()
                    .write(b"secret")?;
                assert_eq!(
                    mode(&private)?,
                    0o600,
                    "a private file is its owner's alone"
                );
            }

            let mut temp = tempfile::NamedTempFile::new_in(&dir)?;
            temp.write_all(b"moved bytes")?;
            let temp_path = temp.path().to_path_buf();
            let moved = dir.join("moved").join("file.txt");
            AtomicFile::new(&moved)
                .move_from(temp, Some(MerkleHash::new(xxh3_128(b"moved bytes"))))?;
            assert_eq!(tokio::fs::read(&moved).await?, b"moved bytes");
            assert!(
                !tokio::fs::try_exists(&temp_path).await?,
                "move_from renames the file rather than copying it"
            );
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_atomic_write_overwrites_existing() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("file.txt");
            tokio::fs::write(&target, b"old contents").await?;

            AtomicFile::new(&target).write(b"new contents")?;

            let contents = tokio::fs::read(&target).await?;
            assert_eq!(contents, b"new contents");
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_atomic_write_creates_parent_dir() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("nested").join("deeper").join("file.txt");
            AtomicFile::new(&target).write(b"x")?;

            let contents = tokio::fs::read(&target).await?;
            assert_eq!(contents, b"x");
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_atomic_write_empty_contents() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("file.txt");
            AtomicFile::new(&target).write(b"")?;

            let contents = tokio::fs::read(&target).await?;
            assert!(contents.is_empty());
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_atomic_write_verified_commits_on_match() -> Result<(), OxenError> {
        use xxhash_rust::xxh3::xxh3_128;

        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("blob.bin");
            let payload = b"the quick brown fox jumps over the lazy dog";
            let expected = MerkleHash::new(xxh3_128(payload));

            AtomicFile::new(&target)
                .with_hash(expected)
                .write(payload)?;

            let written = tokio::fs::read(&target).await?;
            assert_eq!(written, payload);

            // No stray `.oxentmp.<uuid>` siblings.
            let mut entries = tokio::fs::read_dir(&dir).await?;
            let mut names = Vec::new();
            while let Some(entry) = entries.next_entry().await? {
                names.push(entry.file_name());
            }
            assert_eq!(names.len(), 1, "unexpected leftover files: {names:?}");
            Ok(())
        })
        .await
    }

    #[test]
    fn test_atomic_stream_from_paths_concatenates_and_verifies() -> Result<(), OxenError> {
        use xxhash_rust::xxh3::xxh3_128;

        test::run_empty_dir_test(|dir| {
            let chunks_dir = dir.join("chunks");
            std::fs::create_dir(&chunks_dir)?;
            let parts: [&[u8]; 3] = [b"hello ", b"brave ", b"world"];
            let mut paths = Vec::new();
            for (i, part) in parts.iter().enumerate() {
                let p = chunks_dir.join(format!("{i}"));
                std::fs::write(&p, part)?;
                paths.push(p);
            }
            let full: Vec<u8> = parts.concat();
            let expected = MerkleHash::new(xxh3_128(&full));

            let target = dir.join("blob.bin");
            AtomicFile::new(&target)
                .with_hash(expected)
                .stream_from_paths(&paths)?;

            let written = std::fs::read(&target)?;
            assert_eq!(written, full);

            // No stray `.oxentmp.<uuid>` next to the target (dir holds blob.bin + chunks/).
            let mut names = Vec::new();
            for entry in std::fs::read_dir(dir)? {
                names.push(entry?.file_name().to_string_lossy().to_string());
            }
            names.sort();
            assert_eq!(names, vec!["blob.bin".to_string(), "chunks".to_string()]);
            Ok(())
        })
    }

    #[test]
    fn test_atomic_stream_from_paths_aborts_on_mismatch() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let chunk = dir.join("chunk0");
            std::fs::write(&chunk, b"payload")?;
            let bogus = MerkleHash::new(0xdead_beef_dead_beef_dead_beef_dead_beefu128);

            let target = dir.join("blob.bin");
            let result = AtomicFile::new(&target)
                .with_hash(bogus)
                .stream_from_paths(&[chunk]);

            assert!(matches!(result, Err(OxenError::HashMismatch { .. })));
            assert!(!target.exists(), "target must not be published on mismatch");
            Ok(())
        })
    }

    #[tokio::test]
    async fn test_atomic_write_verified_aborts_on_mismatch() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("blob.bin");
            let payload = b"the quick brown fox jumps over the lazy dog";
            let bogus_expected = MerkleHash::new(0xdead_beef_dead_beef_dead_beef_dead_beefu128);

            let result = AtomicFile::new(&target)
                .with_hash(bogus_expected)
                .write(payload);

            match result {
                Err(OxenError::HashMismatch {
                    path,
                    expected,
                    actual,
                }) => {
                    assert_eq!(path, target);
                    assert_eq!(expected, bogus_expected);
                    assert_ne!(actual, bogus_expected);
                }
                other => panic!("expected HashMismatch, got {other:?}"),
            }

            // Mismatch must not touch the filesystem at all — no target file, no scratch siblings.
            assert!(!tokio::fs::try_exists(&target).await?);
            let mut entries = tokio::fs::read_dir(&dir).await?;
            assert!(
                entries.next_entry().await?.is_none(),
                "directory should be empty after mismatched verified write"
            );

            let mut temp = tempfile::NamedTempFile::new_in(&dir)?;
            temp.write_all(payload)?;
            let moved = AtomicFile::new(&target)
                .with_hash(bogus_expected)
                .move_from(temp, Some(MerkleHash::new(xxh3_128(payload))));
            assert!(matches!(moved, Err(OxenError::HashMismatch { .. })));
            let mut entries = tokio::fs::read_dir(&dir).await?;
            assert!(
                entries.next_entry().await?.is_none(),
                "a refused move_from leaves neither the target nor the temp file"
            );
            Ok(())
        })
        .await
    }

    /// A terminal that set `with_hash` but reports no computed digest fails instead of publishing.
    /// Verification was asked for, so skipping it silently would hand back unverified bytes.
    #[test]
    fn test_atomic_publish_rejects_a_missing_digest() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let target = dir.join("blob.bin");
            let expected = MerkleHash::new(0xdead_beef_dead_beef_dead_beef_dead_beefu128);

            let mut tmp = AtomicTempFile::create(&target, false)?;
            std::io::Write::write_all(tmp.as_writer(), b"unverified bytes")?;

            let result = AtomicFile::new(&target)
                .with_hash(expected)
                .publish(tmp, None);

            assert!(
                matches!(result, Err(OxenError::InternalError(_))),
                "expected an InternalError, got {result:?}"
            );
            assert!(
                !target.exists(),
                "nothing may be published without verification"
            );
            let leftover: Vec<_> = std::fs::read_dir(dir)?.filter_map(|e| e.ok()).collect();
            assert!(
                leftover.is_empty(),
                "scratch left behind: {} entries",
                leftover.len()
            );
            Ok(())
        })
    }

    #[test]
    fn test_atomic_write_with_round_trip() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let target = dir.join("blob.bin");
            let payload: Vec<u8> = (0..50_000u32).flat_map(u32::to_le_bytes).collect();

            AtomicFile::new(&target).write_with(|w| {
                w.write_all(&payload)?;
                Ok(())
            })?;

            assert_eq!(std::fs::read(&target)?, payload);
            let names: Vec<_> = std::fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|e| e.file_name()))
                .collect();
            assert_eq!(names.len(), 1, "unexpected leftover files: {names:?}");
            Ok(())
        })
    }

    /// Nothing is visible at the target until the closure returns and the publish commits. This is
    /// the guarantee that keeps a concurrent reader's mapping of the previous contents valid.
    #[test]
    fn test_atomic_write_with_hides_output_until_commit() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let target = dir.join("blob.bin");
            std::fs::write(&target, b"previous contents")?;

            AtomicFile::new(&target).write_with(|w| {
                w.write_all(b"new contents")?;
                assert_eq!(
                    std::fs::read(&target)?,
                    b"previous contents",
                    "target must still hold the prior contents mid-write"
                );
                let scratch: Vec<_> = std::fs::read_dir(dir)?
                    .filter_map(|e| e.ok().map(|e| e.file_name().to_string_lossy().to_string()))
                    .filter(|name| name.contains(ATOMIC_TEMP_INFIX))
                    .collect();
                assert_eq!(
                    scratch.len(),
                    1,
                    "expected one scratch sibling: {scratch:?}"
                );
                Ok(())
            })?;

            assert_eq!(std::fs::read(&target)?, b"new contents");
            Ok(())
        })
    }

    #[test]
    fn test_atomic_write_with_verified_commits_on_match() -> Result<(), OxenError> {
        use xxhash_rust::xxh3::xxh3_128;

        test::run_empty_dir_test(|dir| {
            let target = dir.join("blob.bin");
            let payload: Vec<u8> = (0..50_000u32).flat_map(u32::to_le_bytes).collect();
            let expected = MerkleHash::new(xxh3_128(&payload));

            AtomicFile::new(&target)
                .with_hash(expected)
                .write_with(|w| {
                    // Several writes, so the digest has to accumulate across calls.
                    for chunk in payload.chunks(9_973) {
                        w.write_all(chunk)?;
                    }
                    Ok(())
                })?;

            assert_eq!(std::fs::read(&target)?, payload);
            let names: Vec<_> = std::fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|e| e.file_name()))
                .collect();
            assert_eq!(names.len(), 1, "unexpected leftover files: {names:?}");
            Ok(())
        })
    }

    #[test]
    fn test_atomic_write_with_verified_aborts_on_mismatch() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let target = dir.join("blob.bin");
            let bogus_expected = MerkleHash::new(0xdead_beef_dead_beef_dead_beef_dead_beefu128);

            let result = AtomicFile::new(&target)
                .with_hash(bogus_expected)
                .write_with(|w| {
                    w.write_all(b"payload the caller mispredicted")?;
                    Ok(())
                });

            match result {
                Err(OxenError::HashMismatch {
                    path,
                    expected,
                    actual,
                }) => {
                    assert_eq!(path, target);
                    assert_eq!(expected, bogus_expected);
                    assert_ne!(actual, bogus_expected);
                }
                other => panic!("expected HashMismatch, got {other:?}"),
            }

            assert!(!target.exists(), "target must not be published on mismatch");
            let names: Vec<_> = std::fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|e| e.file_name()))
                .collect();
            assert!(names.is_empty(), "directory should be empty: {names:?}");
            Ok(())
        })
    }

    /// An encoder that fails partway leaves the target untouched and no scratch behind.
    #[test]
    fn test_atomic_write_with_cleans_up_on_closure_error() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let target = dir.join("blob.bin");

            let result = AtomicFile::new(&target).write_with(|w| {
                w.write_all(b"partial")?;
                Err(OxenError::internal_error("synthetic encoder failure"))
            });
            assert!(result.is_err(), "the closure's error should propagate");

            assert!(
                !target.exists(),
                "target must not appear when the closure fails"
            );
            let leftover: Vec<_> = std::fs::read_dir(dir)?.filter_map(|e| e.ok()).collect();
            assert!(
                leftover.is_empty(),
                "directory should be empty after a failed write, got {} entries",
                leftover.len()
            );
            Ok(())
        })
    }

    #[test]
    fn test_atomic_write_with_mtime_round_trip() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let target = dir.join("blob.bin");
            let mtime = fixed_mtime();

            AtomicFile::new(&target).with_mtime(mtime).write_with(|w| {
                w.write_all(b"stamped")?;
                Ok(())
            })?;

            assert_eq!(std::fs::read(&target)?, b"stamped");
            assert_eq!(std::fs::metadata(&target)?.modified()?, mtime);
            Ok(())
        })
    }

    #[tokio::test]
    async fn test_atomic_temp_file_name_pattern() -> Result<(), OxenError> {
        // Verify scratch files follow `<target_basename>.oxentmp.<random>` so fsck can match them
        // later. The `tests` module is a child of `atomic_file`, so it can construct
        // `AtomicTempFile` directly to observe the on-disk name.
        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("HEAD");
            let tmp = AtomicTempFile::create(&target, false)?;
            let temp_path = tmp.tmp.path().to_path_buf();
            let temp_name = temp_path
                .file_name()
                .expect("temp path has a filename")
                .to_string_lossy();

            assert!(
                temp_name.starts_with("HEAD"),
                "temp name {temp_name:?} should start with the target basename"
            );
            assert!(
                temp_name.contains(ATOMIC_TEMP_INFIX),
                "temp name {temp_name:?} should contain {:?}",
                ATOMIC_TEMP_INFIX
            );
            assert_eq!(temp_path.parent(), Some(dir.as_path()));

            drop(tmp); // NamedTempFile's Drop cleans up since we never committed.
            assert!(!tokio::fs::try_exists(temp_path).await?);
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_atomic_stream_streams() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            // Stream a payload through `AtomicFile::stream` from an in-memory `Cursor` —
            // this is the shape the version store will use for large blobs.
            let target = dir.join("blob.bin");
            let payload: Vec<u8> = (0..50_000u32).flat_map(u32::to_le_bytes).collect();
            let mut reader = std::io::Cursor::new(payload.clone());

            AtomicFile::new(&target).stream_async(&mut reader).await?;

            let written = tokio::fs::read(&target).await?;
            assert_eq!(written, payload);

            // Parent dir contains only the target — no stray temp files.
            let mut entries = tokio::fs::read_dir(&dir).await?;
            let mut names = Vec::new();
            while let Some(entry) = entries.next_entry().await? {
                names.push(entry.file_name());
            }
            assert_eq!(names.len(), 1, "unexpected leftover files: {names:?}");
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_atomic_stream_cleans_up_on_read_failure() -> Result<(), OxenError> {
        // A reader that succeeds for one read then errors. This exercises the error path through
        // `AtomicFile::stream`: the read failure is forwarded through the channel, the
        // writer's `?` propagates it, `tmp` drops without commit, and `NamedTempFile`'s Drop
        // unlinks the scratch. The user-visible invariant is "no orphans on failure" — which is
        // what we assert.
        use std::pin::Pin;
        use std::task::{Context, Poll};
        use tokio::io::{AsyncRead, ReadBuf};

        struct FailingReader {
            served_once: bool,
        }
        impl AsyncRead for FailingReader {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                if !self.served_once {
                    buf.put_slice(b"some-bytes");
                    self.served_once = true;
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Ready(Err(std::io::Error::other("simulated read failure")))
                }
            }
        }

        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("blob.bin");
            let mut reader = FailingReader { served_once: false };

            let result = AtomicFile::new(&target).stream_async(&mut reader).await;
            assert!(result.is_err(), "expected the streaming write to fail");

            // Nothing at the target; nothing left behind as scratch.
            assert!(!tokio::fs::try_exists(&target).await?);
            let mut entries = tokio::fs::read_dir(&dir).await?;
            assert!(
                entries.next_entry().await?.is_none(),
                "directory should be empty after failed write"
            );
            Ok(())
        })
        .await
    }

    #[test]
    fn test_atomic_stream_sync_streams() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            // Stream a payload through `AtomicFile::stream` via an in-memory Cursor. The 200 KB
            // size comfortably exceeds the default tar block boundary and rules out "small enough
            // to fit in one read" accidents in the helper.
            let target = dir.join("blob.bin");
            let payload: Vec<u8> = (0..50_000u32).flat_map(u32::to_le_bytes).collect();
            let mut reader = std::io::Cursor::new(payload.clone());

            AtomicFile::new(&target).stream(&mut reader)?;

            let written = std::fs::read(&target)?;
            assert_eq!(written, payload);

            // Parent dir contains only the target — no stray `.oxentmp.<uuid>` files.
            let names: Vec<_> = std::fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|e| e.file_name()))
                .collect();
            assert_eq!(names.len(), 1, "unexpected leftover files: {names:?}");
            assert_eq!(names[0], std::ffi::OsStr::new("blob.bin"));
            Ok(())
        })
    }

    #[test]
    fn test_atomic_stream_sync_cleans_up_on_read_failure() -> Result<(), OxenError> {
        // A reader that succeeds for one read then errors. Drives the helper down the
        // error path: `std::io::copy` returns Err, `commit` is never reached, and the
        // `AtomicTempFile`'s inner `NamedTempFile` Drop unlinks the scratch. The
        // user-visible invariant is "no orphans on failure" — which is what we assert.
        struct FailingReader {
            served_once: bool,
        }
        impl std::io::Read for FailingReader {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if !self.served_once {
                    let bytes = b"some-bytes";
                    let n = bytes.len().min(buf.len());
                    buf[..n].copy_from_slice(&bytes[..n]);
                    self.served_once = true;
                    Ok(n)
                } else {
                    Err(std::io::Error::other("simulated read failure"))
                }
            }
        }

        test::run_empty_dir_test(|dir| {
            let target = dir.join("blob.bin");
            let mut reader = FailingReader { served_once: false };

            let result = AtomicFile::new(&target).stream(&mut reader);
            assert!(result.is_err(), "expected the streaming write to fail");

            // Nothing at the target; nothing left behind as scratch (the `NamedTempFile`
            // inside `AtomicTempFile` must have unlinked the temp on drop).
            assert!(
                !target.exists(),
                "target should not exist after failed write"
            );
            let leftover: Vec<_> = std::fs::read_dir(dir)?.filter_map(|e| e.ok()).collect();
            assert!(
                leftover.is_empty(),
                "directory should be empty after failed write, got {} entries",
                leftover.len()
            );
            Ok(())
        })
    }

    #[tokio::test]
    async fn test_atomic_write_concurrent_writers() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("file.txt");

            // Spawn N genuinely-concurrent writes via spawn_blocking (so they run on real OS
            // threads, not serialized on a current-thread runtime). Every one must succeed; the
            // final file must equal exactly one of the writers' payloads; no temp files may be
            // left behind.
            let n: usize = 32;
            let mut handles = Vec::with_capacity(n);
            for i in 0..n {
                let target = target.clone();
                let payload = format!("writer-{i}").into_bytes();
                handles.push(tasks::spawn_blocking(move || {
                    AtomicFile::new(&target).write(&payload)
                }));
            }
            for h in handles {
                h.await
                    .expect("join should succeed")
                    .expect("AtomicFile::write should succeed");
            }

            let final_contents = tokio::fs::read(&target).await?;
            let final_str = std::str::from_utf8(&final_contents).expect("contents should be utf-8");
            assert!(
                final_str.starts_with("writer-"),
                "unexpected final contents: {final_str:?}",
            );

            // Parent dir should contain only `file.txt` — no stray `.tmp.<uuid>` leftovers.
            let mut entries = tokio::fs::read_dir(&dir).await?;
            let mut names = Vec::new();
            while let Some(entry) = entries.next_entry().await? {
                names.push(entry.file_name());
            }
            assert_eq!(names.len(), 1, "unexpected leftover files: {names:?}");
            assert_eq!(names[0], std::ffi::OsStr::new("file.txt"));
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_atomic_stream_async_verified_commits_on_match() -> Result<(), OxenError> {
        use xxhash_rust::xxh3::xxh3_128;

        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("blob.bin");
            let payload: Vec<u8> = (0..50_000u32).flat_map(u32::to_le_bytes).collect();
            let expected = MerkleHash::new(xxh3_128(&payload));
            let mut reader = std::io::Cursor::new(payload.clone());

            AtomicFile::new(&target)
                .with_hash(expected)
                .stream_async(&mut reader)
                .await?;

            let written = tokio::fs::read(&target).await?;
            assert_eq!(written, payload);

            // No stray `.oxentmp.<uuid>` siblings.
            let mut entries = tokio::fs::read_dir(&dir).await?;
            let mut names = Vec::new();
            while let Some(entry) = entries.next_entry().await? {
                names.push(entry.file_name());
            }
            assert_eq!(names.len(), 1, "unexpected leftover files: {names:?}");
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_atomic_stream_async_verified_aborts_on_mismatch() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("blob.bin");
            let payload: Vec<u8> = (0..50_000u32).flat_map(u32::to_le_bytes).collect();
            let mut reader = std::io::Cursor::new(payload);
            let bogus_expected = MerkleHash::new(0xdead_beef_dead_beef_dead_beef_dead_beefu128);

            let result = AtomicFile::new(&target)
                .with_hash(bogus_expected)
                .stream_async(&mut reader)
                .await;

            match result {
                Err(OxenError::HashMismatch {
                    path,
                    expected,
                    actual,
                }) => {
                    assert_eq!(path, target);
                    assert_eq!(expected, bogus_expected);
                    assert_ne!(actual, bogus_expected);
                }
                other => panic!("expected HashMismatch, got {other:?}"),
            }

            // Target must not exist (we never renamed) and no scratch siblings either.
            assert!(!tokio::fs::try_exists(&target).await?);
            let mut entries = tokio::fs::read_dir(&dir).await?;
            assert!(
                entries.next_entry().await?.is_none(),
                "directory should be empty after aborted verified write"
            );
            Ok(())
        })
        .await
    }

    #[test]
    fn test_atomic_stream_verified_commits_on_match() -> Result<(), OxenError> {
        use xxhash_rust::xxh3::xxh3_128;

        test::run_empty_dir_test(|dir| {
            let target = dir.join("blob.bin");
            let payload: Vec<u8> = (0..50_000u32).flat_map(u32::to_le_bytes).collect();
            let expected = MerkleHash::new(xxh3_128(&payload));
            let mut reader = std::io::Cursor::new(payload.clone());

            AtomicFile::new(&target)
                .with_hash(expected)
                .stream(&mut reader)?;

            let written = std::fs::read(&target)?;
            assert_eq!(written, payload);

            // No stray `.oxentmp.<uuid>` siblings.
            let names: Vec<_> = std::fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|e| e.file_name()))
                .collect();
            assert_eq!(names.len(), 1, "unexpected leftover files: {names:?}");
            Ok(())
        })
    }

    #[test]
    fn test_atomic_stream_verified_aborts_on_mismatch() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let target = dir.join("blob.bin");
            let payload: Vec<u8> = (0..50_000u32).flat_map(u32::to_le_bytes).collect();
            let mut reader = std::io::Cursor::new(payload);
            let bogus_expected = MerkleHash::new(0xdead_beef_dead_beef_dead_beef_dead_beefu128);

            let result = AtomicFile::new(&target)
                .with_hash(bogus_expected)
                .stream(&mut reader);

            match result {
                Err(OxenError::HashMismatch {
                    path,
                    expected,
                    actual,
                }) => {
                    assert_eq!(path, target);
                    assert_eq!(expected, bogus_expected);
                    assert_ne!(actual, bogus_expected);
                }
                other => panic!("expected HashMismatch, got {other:?}"),
            }

            // Target must not exist (we never renamed) and no scratch siblings either.
            assert!(!target.exists());
            let names: Vec<_> = std::fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|e| e.file_name()))
                .collect();
            assert!(names.is_empty(), "directory should be empty: {names:?}");
            Ok(())
        })
    }

    /// Sub-second mtime to exercise nanosecond stamping. `SystemTime` arithmetic is the
    /// same shape `restore_file` uses to assemble the merkle node's recorded mtime.
    fn fixed_mtime() -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789)
    }

    #[test]
    fn test_atomic_copy_with_mtime_round_trip() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let src = dir.join("src.bin");
            let dst = dir.join("dst.bin");
            let payload: Vec<u8> = (0..5_000u32).flat_map(u32::to_le_bytes).collect();
            std::fs::write(&src, &payload)?;

            let mtime = fixed_mtime();
            AtomicFile::new(&dst).with_mtime(mtime).copy_from(&src)?;

            // Bytes match...
            assert_eq!(std::fs::read(&dst)?, payload);
            // ... and mtime is stamped exactly (test platforms support nanosecond mtime).
            let actual = std::fs::metadata(&dst)?.modified()?;
            assert_eq!(actual, mtime);

            // No leftover scratch siblings of `dst`.
            let names: Vec<_> = std::fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|e| e.file_name()))
                .collect();
            assert_eq!(names.len(), 2, "expected only src+dst, got: {names:?}");
            Ok(())
        })
    }

    #[test]
    fn test_atomic_file_batch_publish() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let src_dir = dir.join("src");
            let out = dir.join("out");
            std::fs::create_dir_all(&src_dir)?;
            std::fs::create_dir_all(&out)?;
            let srcs: Vec<_> = (0..64)
                .map(|i| {
                    let src = src_dir.join(format!("{i}.bin"));
                    std::fs::write(&src, format!("payload {i}"))?;
                    Ok(src)
                })
                .collect::<Result<_, OxenError>>()?;
            let leftover_temps = || -> Result<Vec<_>, OxenError> {
                Ok(std::fs::read_dir(&out)?
                    .filter_map(|e| e.ok().map(|e| e.file_name()))
                    .filter(|n| n.to_string_lossy().contains(ATOMIC_TEMP_INFIX))
                    .collect())
            };

            let batch = AtomicFileBatch::new(&out);
            for (i, src) in srcs.iter().enumerate() {
                batch.copy_from(AtomicFile::new(out.join(format!("ok-{i}.bin"))), src)?;
            }
            let nested = out.join("new").join("deeper").join("nested.bin");
            batch.copy_from(AtomicFile::new(&nested), &srcs[0])?;
            let path_to_nested: HashSet<_> =
                [out.join("new").join("deeper"), out.join("new"), out.clone()].into();
            assert_eq!(
                *batch.dirs_to_sync.lock(),
                path_to_nested,
                "a publish syncs each directory from the root to each target's own"
            );
            batch.publish()?;
            assert_eq!(
                std::fs::read_to_string(&nested)?,
                "payload 0",
                "a target under directories the batch creates publishes"
            );
            for i in 0..srcs.len() {
                let published = std::fs::read_to_string(out.join(format!("ok-{i}.bin")))?;
                assert_eq!(
                    published,
                    format!("payload {i}"),
                    "every file in the batch publishes"
                );
            }
            assert!(
                leftover_temps()?.is_empty(),
                "a publish leaves no temp files"
            );

            // With no file to rename, a publish still syncs the path to a file already in place.
            let batch = AtomicFileBatch::new(&out);
            batch.keep(&nested);
            assert_eq!(
                *batch.dirs_to_sync.lock(),
                path_to_nested,
                "a file already in place gets its whole path synced"
            );
            batch.publish()?;
            let batch = AtomicFileBatch::new(&out);
            batch.keep(&out.join("missing").join("file.bin"));
            assert_eq!(
                batch.publish().is_err(),
                cfg!(target_os = "linux"),
                "a publish with no renames reports a directory it can't sync"
            );

            // A non-empty directory at one target makes its rename fail on every platform.
            let blocked = out.join("fail-0.bin");
            std::fs::create_dir_all(blocked.join("inner"))?;
            let batch = AtomicFileBatch::new(&out);
            for (i, src) in srcs.iter().enumerate() {
                batch.copy_from(AtomicFile::new(out.join(format!("fail-{i}.bin"))), src)?;
            }
            // A file whose bytes miss its hash is refused, and the rest of the batch goes on
            let mismatched = out.join("mismatched").join("file.bin");
            let wrong_hash = AtomicFile::new(&mismatched).with_hash(MerkleHash::new(0));
            assert!(
                batch.copy_from(wrong_hash, &srcs[0]).is_err(),
                "a file whose bytes miss its hash is refused"
            );
            assert!(
                batch.publish().is_err(),
                "a failed rename fails the publish"
            );
            assert!(
                blocked.join("inner").is_dir(),
                "the blocking directory is untouched"
            );
            for i in 1..srcs.len() {
                let target = out.join(format!("fail-{i}.bin"));
                if target.exists() {
                    let published = std::fs::read_to_string(&target)?;
                    assert_eq!(
                        published,
                        format!("payload {i}"),
                        "a published file is whole"
                    );
                }
            }
            let left = leftover_temps()?;
            assert!(
                left.is_empty(),
                "a failed publish removes every temp file: {left:?}"
            );
            Ok(())
        })
    }

    #[test]
    fn test_atomic_copy_with_mtime_overwrites_existing() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let src = dir.join("src.bin");
            let dst = dir.join("dst.bin");
            std::fs::write(&src, b"new content")?;
            std::fs::write(&dst, b"old content with different length")?;

            AtomicFile::new(&dst)
                .with_mtime(fixed_mtime())
                .copy_from(&src)?;

            assert_eq!(std::fs::read(&dst)?, b"new content");
            Ok(())
        })
    }

    #[test]
    fn test_atomic_copy_with_mtime_missing_source_leaves_no_scratch() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let src = dir.join("does-not-exist.bin");
            let dst = dir.join("dst.bin");

            let result = AtomicFile::new(&dst)
                .with_mtime(fixed_mtime())
                .copy_from(&src);
            assert!(result.is_err(), "expected error for missing source");

            // We open `src` first, so no temp file should ever appear next to `dst`.
            assert!(!dst.exists());
            let names: Vec<_> = std::fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|e| e.file_name()))
                .collect();
            assert!(names.is_empty(), "directory should be empty: {names:?}");
            Ok(())
        })
    }

    #[tokio::test]
    async fn test_atomic_stream_async_with_mtime_round_trip() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("blob.bin");
            let payload: Vec<u8> = (0..40_000u32).flat_map(u32::to_le_bytes).collect();
            let mut reader = std::io::Cursor::new(payload.clone());

            let mtime = fixed_mtime();
            AtomicFile::new(&target)
                .with_mtime(mtime)
                .stream_async(&mut reader)
                .await?;

            assert_eq!(tokio::fs::read(&target).await?, payload);
            let actual = tokio::fs::metadata(&target).await?.modified()?;
            assert_eq!(actual, mtime);
            Ok(())
        })
        .await
    }

    /// Earlier-than-expected EOF from the async reader path. With the channel hand-off
    /// protocol the writer should bail without committing; nothing lands at `target`.
    #[tokio::test]
    async fn test_atomic_stream_async_with_mtime_cleans_up_on_read_failure() -> Result<(), OxenError>
    {
        use tokio::io::AsyncRead;
        struct FailingReader {
            yielded: bool,
        }
        impl AsyncRead for FailingReader {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                if !self.yielded {
                    buf.put_slice(b"partial");
                    self.yielded = true;
                    std::task::Poll::Ready(Ok(()))
                } else {
                    std::task::Poll::Ready(Err(std::io::Error::other("synthetic read failure")))
                }
            }
        }

        test::run_empty_dir_test_async(|dir| async move {
            let target = dir.join("blob.bin");
            let mut reader = FailingReader { yielded: false };

            let result = AtomicFile::new(&target)
                .with_mtime(fixed_mtime())
                .stream_async(&mut reader)
                .await;
            assert!(result.is_err(), "expected reader failure to surface");
            assert!(
                !target.exists(),
                "target must not appear when stream aborts"
            );

            // Scratch sibling should be dropped (auto-cleanup) — no `.oxentmp.` leftovers.
            let stragglers: Vec<_> = std::fs::read_dir(&dir)?
                .filter_map(|e| e.ok().map(|e| e.file_name()))
                .collect();
            assert!(stragglers.is_empty(), "leftover scratch: {stragglers:?}");
            Ok(())
        })
        .await
    }
}
