use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::{BTreeSet, HashSet};
use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;
use std::str;
use std::sync::{Arc, LazyLock};
use std::thread::sleep;
use std::time::{Duration, Instant};

use indicatif::ProgressBar;
use parking_lot::{Mutex, RwLock, RwLockWriteGuard};
use rmp_serde::Serializer;
use rocksdb::{DB, DBPinnableSlice, Direction, IteratorMode, WriteBatch};
use serde::Serialize;

use crate::constants::STAGED_DIR;
use crate::core::db;
use crate::core::db::weak_cache::WeakDbCache;
use crate::error::OxenError;
use crate::model::LocalRepository;
use crate::model::StagedEntryStatus;
use crate::model::merkle_tree::node::{
    EMerkleTreeNode, FileNode, MerkleTreeNode, StagedMerkleTreeNode,
};
use crate::util;

// How many repositories keep their staged database open after their last caller drops it.
const WARM_STAGED_DBS: NonZeroUsize = NonZeroUsize::new(64).unwrap();

// Registry of open staged DB handles, keyed by `.oxen/staged` dir. An in-use handle is never
// evicted, so every caller for one directory shares the handle that compound read-modify-write
// sequences rely on. [`remove_from_cache_with_children`] drops entries whatever their state: a
// caller still holding one keeps RocksDB's per-directory `LOCK`, and the next opener collides with
// it for as long as that caller lives. [`close_staged_db`] waits for the handle to drain rather
// than orphaning it.
static STAGED_DBS: LazyLock<WeakDbCache<RwLock<DB>>> =
    LazyLock::new(|| WeakDbCache::new(WARM_STAGED_DBS));

/// Closes this repository's staged DB so its directory can be removed, blocking for up to `wait`
/// while other callers drop their handles. Callers that only want the entries gone want
/// [`StagedDBManager::clear`] or [`StagedDBManager::remove_unchanged`], which keep the shared
/// handle open.
///
/// Errors when a handle is still open once the wait runs out, keeping the registry entry so later
/// callers go on sharing that handle. Leave the directory in place until a later close succeeds.
pub(crate) fn close_staged_db(repository_path: &Path, wait: Duration) -> Result<(), OxenError> {
    let staged_dir = util::fs::oxen_hidden_dir(repository_path).join(STAGED_DIR);
    let deadline = Instant::now() + wait;
    loop {
        if STAGED_DBS.close(&staged_dir) {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(OxenError::internal_error(format!(
                "Staged db {} is still open elsewhere after waiting to close it",
                staged_dir.display()
            )));
        }
        sleep(db::OPEN_RETRY_INTERVAL.min(deadline - now));
    }
}

/// Drops the registry entries and warm handles under `repository_path`. A handle a caller still
/// holds stays open and closes on its last drop.
pub fn remove_from_cache_with_children(repository_path: impl AsRef<Path>) -> Result<(), OxenError> {
    STAGED_DBS.forget_prefix(repository_path.as_ref());
    Ok(())
}

/// The staged entries one read saw, as each key and a hash of the value stored under it.
pub(crate) struct StagedSnapshot(HashMap<String, u128>);

/// Staged entries grouped under their parent directory.
type StagedDirEntries = HashMap<PathBuf, Vec<StagedMerkleTreeNode>>;

#[derive(Clone)]
pub struct StagedDBManager {
    staged_db: Arc<RwLock<DB>>,
    repository: LocalRepository,
}

/// Returns a [`StagedDBManager`] to access RocksDB for the given repository.
///
/// Every concurrent caller for the same repo receives the same shared `Arc<RwLock<DB>>`
/// on the staged DB for as long as at least one `StagedDBManager` stays alive. You should
/// **drop the manager as soon as you are done with it** — the underlying RocksDB closes on
/// the last drop, so holding a manager keeps the DB open (and its per-directory `LOCK`
/// file held) longer than necessary.
///
/// **In async contexts**, ensure the manager is dropped before any `.await` points to avoid
/// holding the database handle across suspension points.
///
/// May briefly block on a concurrent close — see the module doc and [`open_staged_db`] for
/// the retry that covers it.
///
/// Easy ways to ensure the manager is dropped promptly:
///
/// **Call `drop()` explicitly** when you need the result in the same scope:
/// ```
/// use liboxen::core::staged::staged_db_manager::get_staged_db_manager;
/// use liboxen::{repositories, test};
///
/// test::run_empty_dir_test(|dir| {
///     let repo = repositories::init(dir)?;
///     let mgr = get_staged_db_manager(&repo)?;
///     let result = mgr.read_from_staged_db("hello.txt")?;
///     drop(mgr);
///     // ... continue working with result ...
///     assert!(result.is_none());
///     Ok(())
/// })?;
/// # Ok::<(), liboxen::error::OxenError>(())
/// ```
///
/// **Use a block scope** so the manager is dropped at the end of the block:
/// ```
/// use liboxen::core::staged::staged_db_manager::get_staged_db_manager;
/// use liboxen::{repositories, test};
///
/// test::run_empty_dir_test(|dir| {
///     let repo = repositories::init(dir)?;
///     let result = {
///         let mgr = get_staged_db_manager(&repo)?;
///         mgr.read_from_staged_db("hello.txt")?
///     }; // mgr is dropped here
///     // ... continue working with result ...
///     assert!(result.is_none());
///     Ok(())
/// })?;
/// # Ok::<(), liboxen::error::OxenError>(())
/// ```
pub fn get_staged_db_manager(repository: &LocalRepository) -> Result<StagedDBManager, OxenError> {
    let staged_db_dir = util::fs::oxen_hidden_dir(&repository.path).join(STAGED_DIR);
    let staged_db = open_staged_db(&staged_db_dir)?;
    Ok(StagedDBManager {
        staged_db,
        repository: repository.clone(),
    })
}

/// Return the shared staged-DB handle for `staged_db_dir`, opening it when no live handle exists.
/// A cache hit does no filesystem work.
fn open_staged_db(staged_db_dir: &Path) -> Result<Arc<RwLock<DB>>, OxenError> {
    STAGED_DBS.get_or_open(staged_db_dir, || {
        util::fs::create_dir_all(staged_db_dir)?;
        let opts = db::key_val::opts::default();
        db::open_with_lock_retry(|| DB::open(&opts, dunce::simplified(staged_db_dir)))
            .map(RwLock::new)
            .map_err(staged_db_open_failed)
    })
}

/// The repository's staged db through the shared handle, when one is open. Opens nothing, so a
/// caller that holds no lock keeping the repository in place can read through it.
pub(crate) fn live_staged_db_manager(repository: &LocalRepository) -> Option<StagedDBManager> {
    let staged_db_dir = util::fs::oxen_hidden_dir(&repository.path).join(STAGED_DIR);
    STAGED_DBS
        .live_handle(&staged_db_dir)
        .map(|staged_db| StagedDBManager {
            staged_db,
            repository: repository.clone(),
        })
}

/// The repository's staged db, or `None` when it has none. Unlike [`get_staged_db_manager`], it
/// never creates the db, so a read of a repository that has staged nothing leaves no db behind.
pub(crate) fn existing_staged_db_manager(
    repository: &LocalRepository,
) -> Result<Option<StagedDBManager>, OxenError> {
    if let Some(manager) = live_staged_db_manager(repository) {
        return Ok(Some(manager));
    }
    // RocksDB writes `CURRENT` once the db is created, so without it there is nothing to read.
    let staged_db_dir = util::fs::oxen_hidden_dir(&repository.path).join(STAGED_DIR);
    if !staged_db_dir.join("CURRENT").try_exists()? {
        return Ok(None);
    }
    get_staged_db_manager(repository).map(Some)
}

/// Deletes every key from `first` through `last` in one range deletion, which writes one record
/// where deleting each key would write one per entry.
fn delete_keys_through(staged_db: &DB, first: &[u8], last: &[u8]) -> Result<(), OxenError> {
    let mut batch = WriteBatch::default();
    batch.delete_range(first, last);
    batch.delete(last);
    staged_db.write(batch)?;
    Ok(())
}

fn staged_db_open_failed(source: rocksdb::Error) -> OxenError {
    log::error!("Failed to open staged db: {source}");
    OxenError::basic_str(format!("Failed to open staged db: {source}"))
}

/// Deletes the staged entry of each ancestor directory of `paths`, which are relative to the
/// repository, that has nothing staged under it.
pub(crate) fn delete_empty_staged_ancestors(
    staged_db: &DB,
    paths: &[PathBuf],
) -> Result<(), OxenError> {
    let dirs: BTreeSet<&Path> = paths
        .iter()
        .flat_map(|path| path.ancestors().skip(1))
        .collect();
    let mut unstaged_dirs = HashSet::new();
    let mut batch = WriteBatch::default();
    // Paths under a directory sort right after it, and visiting in reverse empties children first
    for dir in dirs.into_iter().rev() {
        let key = dir.to_string_lossy();
        let mut is_staged = false;
        let mut has_staged_child = false;
        // Every key under `dir` begins with its key, as do siblings such as `dir.csv`
        for entry in staged_db.iterator(IteratorMode::From(key.as_bytes(), Direction::Forward)) {
            let (entry_key, _) = entry?;
            if !entry_key.starts_with(key.as_bytes()) {
                break;
            }
            let path = Path::new(str::from_utf8(&entry_key)?);
            if path == dir {
                is_staged = true;
            } else if path.starts_with(dir) && !unstaged_dirs.contains(path) {
                has_staged_child = true;
                break;
            }
        }
        if is_staged && !has_staged_child {
            tracing::debug!(oxen.file_path = %dir.display(), "Unstaging an empty staged directory");
            batch.delete(key.as_bytes());
            unstaged_dirs.insert(dir);
        }
    }
    staged_db.write(batch)?;
    Ok(())
}

/// Normalizes a path to use forward slashes for use as a DB key.
/// This ensures cross-platform consistency since DB keys should be platform-agnostic.
fn normalize_key(path: impl AsRef<Path>) -> String {
    path.as_ref().to_string_lossy().replace('\\', "/")
}

fn serialize_staged_node(node: &StagedMerkleTreeNode) -> Result<Vec<u8>, OxenError> {
    let mut buf = Vec::new();
    node.serialize(&mut Serializer::new(&mut buf))
        .map_err(|e| OxenError::basic_str(e.to_string()))?;
    Ok(buf)
}

/// The entry staged at `path` under `normalize_key`'s form, the key `StagedDBManager` writes. An
/// entry the CLI's `oxen add` or `oxen rm` wrote is found only through [`get_staged_value`].
pub(crate) fn read_from_db(
    db: &DB,
    path: &Path,
) -> Result<Option<StagedMerkleTreeNode>, OxenError> {
    let key = normalize_key(path);
    let Some(data) = db.get(key.as_bytes())? else {
        return Ok(None);
    };
    decode_staged_node(&key, &data).map(Some)
}

fn decode_staged_node(key: &str, data: &[u8]) -> Result<StagedMerkleTreeNode, OxenError> {
    rmp_serde::from_slice(data).map_err(|e| {
        log::error!("Failed to deserialize data for key {key}: {e}");
        OxenError::basic_str(format!("Failed to deserialize staged data: {e}"))
    })
}

/// The staged entries at and under `path`, which is relative to the repository.
pub(crate) fn staged_entries_under(
    path: &Path,
    staged_db: &DB,
) -> Result<Vec<(PathBuf, StagedMerkleTreeNode)>, OxenError> {
    let key = path.to_string_lossy();
    let mut entries = Vec::new();
    // Every key under `path` begins with its key, as do siblings such as `path.csv`
    for entry in staged_db.iterator(IteratorMode::From(key.as_bytes(), Direction::Forward)) {
        let (entry_key, value) = entry?;
        if !entry_key.starts_with(key.as_bytes()) {
            break;
        }
        let entry_path = PathBuf::from(str::from_utf8(&entry_key)?);
        if entry_path.starts_with(path) {
            entries.push((entry_path, rmp_serde::from_slice(&value)?));
        }
    }
    Ok(entries)
}

/// Staged-db writes collected in memory and applied together by [`Self::write`], so a concurrent
/// reader sees all of them or none. A later write to a key replaces an earlier one. Keys and values
/// match the per-call methods of the same names on [`StagedDBManager`].
#[derive(Default)]
pub(crate) struct StagedWriteBatch {
    ops: BTreeMap<String, Option<StagedMerkleTreeNode>>,
}

impl StagedWriteBatch {
    pub(crate) fn upsert_file_node(
        &mut self,
        relative_path: impl AsRef<Path>,
        status: StagedEntryStatus,
        file_node: &FileNode,
    ) {
        self.upsert_staged_node(
            relative_path,
            StagedMerkleTreeNode {
                status,
                node: MerkleTreeNode::from_file(file_node.clone()),
            },
        );
    }

    pub(crate) fn upsert_staged_node(
        &mut self,
        path: impl AsRef<Path>,
        staged_node: StagedMerkleTreeNode,
    ) {
        self.ops.insert(normalize_key(path), Some(staged_node));
    }

    pub(crate) fn delete_entry(&mut self, path: impl AsRef<Path>) {
        self.ops.insert(normalize_key(path), None);
    }

    pub(crate) fn add_directory(&mut self, directory_path: &Path) {
        self.upsert_staged_node(
            directory_path,
            StagedMerkleTreeNode {
                status: StagedEntryStatus::Added,
                node: MerkleTreeNode::default_dir_from_path(directory_path),
            },
        );
    }

    pub(crate) fn add_parent_directories(&mut self, path: &Path) {
        for dir in path.ancestors().skip(1) {
            self.add_directory(dir);
        }
    }

    /// The staged entries at and under `path`, as they will read once this batch is written.
    pub(crate) fn entries_under(
        &self,
        db: &RwLockWriteGuard<DB>,
        path: &Path,
    ) -> Result<Vec<(PathBuf, StagedMerkleTreeNode)>, OxenError> {
        let mut entries: BTreeMap<PathBuf, StagedMerkleTreeNode> =
            staged_entries_under(path, db)?.into_iter().collect();
        for (key, value) in &self.ops {
            let entry_path = PathBuf::from(key);
            if !entry_path.starts_with(path) {
                continue;
            }
            match value {
                Some(entry) => {
                    entries.insert(entry_path, entry.clone());
                }
                None => {
                    entries.remove(&entry_path);
                }
            }
        }
        Ok(entries.into_iter().collect())
    }

    /// Apply every write in this batch atomically, under a guard from
    /// [`StagedDBManager::lock_for_write`].
    pub(crate) fn write(self, db: &RwLockWriteGuard<DB>) -> Result<(), OxenError> {
        let mut write_batch = WriteBatch::default();
        for (key, value) in self.ops {
            match value {
                Some(node) => write_batch.put(key.as_bytes(), serialize_staged_node(&node)?),
                None => write_batch.delete(key.as_bytes()),
            }
        }
        db.write(write_batch)?;
        Ok(())
    }
}

/// The value staged at `path`, or `None` when nothing is. The CLI's `oxen add` and `oxen rm` key
/// an entry by the platform's path string and `StagedDBManager` by `normalize_key`'s form, which
/// differ on Windows below the repository root, so an entry under either key is found.
pub(crate) fn get_staged_value<'a>(
    db: &'a DB,
    path: &Path,
) -> Result<Option<DBPinnableSlice<'a>>, OxenError> {
    let platform_key = path.to_string_lossy();
    if let Some(value) = db.get_pinned(platform_key.as_bytes())? {
        return Ok(Some(value));
    }
    // The two forms differ only where the platform's form has a backslash
    if !platform_key.contains('\\') {
        return Ok(None);
    }
    Ok(db.get_pinned(normalize_key(path).as_bytes())?)
}

impl StagedDBManager {
    /// Take the staged db's write lock, for a read-plan-write sequence that other writers must not
    /// interleave with. Read under it with [`staged_entries_under`] and [`read_from_db`], and write
    /// with [`StagedWriteBatch::write`]. Calling any method of this manager before the guard drops
    /// deadlocks.
    pub(crate) fn lock_for_write(&self) -> RwLockWriteGuard<'_, DB> {
        self.staged_db.write()
    }

    /// Upsert a file node to the staged db
    pub fn upsert_file_node(
        &self,
        relative_path: impl AsRef<Path>,
        status: StagedEntryStatus,
        file_node: &FileNode,
    ) -> Result<Option<StagedMerkleTreeNode>, OxenError> {
        let staged_file_node = StagedMerkleTreeNode {
            status,
            node: MerkleTreeNode::from_file(file_node.clone()),
        };
        // Get a write lock on the db
        let db_w = self.staged_db.write();
        self.upsert_staged_node(relative_path, &staged_file_node, Some(&db_w))?;

        Ok(Some(staged_file_node))
    }

    /// Upsert a staged node to the staged db
    pub fn upsert_staged_node(
        &self,
        path: impl AsRef<Path>,
        staged_node: &StagedMerkleTreeNode,
        db_w: Option<&parking_lot::RwLockWriteGuard<DB>>,
    ) -> Result<(), OxenError> {
        let key = normalize_key(&path);
        let mut buf = Vec::new();
        staged_node
            .serialize(&mut Serializer::new(&mut buf))
            .map_err(|e| OxenError::basic_str(e.to_string()))?;

        match db_w {
            Some(write_guard) => {
                write_guard.put(key.as_bytes(), buf)?;
            }
            None => {
                let db_w = self.staged_db.write();
                db_w.put(key.as_bytes(), buf)?;
            }
        }
        Ok(())
    }

    /// Atomically read, transform, and write the staged node at `path` under a
    /// single write lock, so a concurrent writer cannot slip in between the
    /// read and the write and have its update silently overwritten. The
    /// closure receives the current staged node, if any, and returns the node
    /// to store. Returns the stored node.
    ///
    /// This applies no staging policy. Callers acting on a user edit want
    /// [`Self::edit_staged_node`] instead.
    fn modify_staged_node<F>(
        &self,
        path: &Path,
        modify: F,
    ) -> Result<StagedMerkleTreeNode, OxenError>
    where
        F: FnOnce(Option<StagedMerkleTreeNode>) -> Result<StagedMerkleTreeNode, OxenError>,
    {
        let key = normalize_key(path);
        let db_w = self.staged_db.write();
        let current = db_w
            .get(key.as_bytes())?
            .map(|data| rmp_serde::from_slice(&data))
            .transpose()
            .map_err(|e| OxenError::basic_str(format!("Failed to deserialize staged data: {e}")))?;
        let updated = modify(current)?;
        let mut buf = Vec::new();
        updated
            .serialize(&mut Serializer::new(&mut buf))
            .map_err(|e| OxenError::basic_str(e.to_string()))?;
        db_w.put(key.as_bytes(), buf)?;
        Ok(updated)
    }

    /// Apply a user edit to the staged node at `path`, atomically as
    /// [`Self::modify_staged_node`] does, under two staging rules:
    ///
    /// - A path staged for removal is refused with [`OxenError::PathStagedForRemoval`]. Removal is
    ///   terminal until the path is unstaged, so an edit must not silently undo it.
    /// - The status already staged at `path` is preserved by the caller's closure; when nothing was
    ///   staged there yet, `Added` markers are staged for the parent directories. A path that was
    ///   already staged keeps whatever markers it has.
    pub fn edit_staged_node<F>(
        &self,
        path: &Path,
        modify: F,
    ) -> Result<StagedMerkleTreeNode, OxenError>
    where
        F: FnOnce(Option<StagedMerkleTreeNode>) -> Result<StagedMerkleTreeNode, OxenError>,
    {
        let mut was_staged = false;
        let updated = self.modify_staged_node(path, |staged| {
            if let Some(staged) = &staged
                && staged.status == StagedEntryStatus::Removed
            {
                return Err(OxenError::PathStagedForRemoval(path.into()));
            }
            was_staged = staged.is_some();
            modify(staged)
        })?;
        if !was_staged {
            self.add_parent_directories(path, &Arc::new(Mutex::new(HashSet::new())))?;
        }
        Ok(updated)
    }

    /// upsert multiple staged nodes to the staged db
    pub fn upsert_staged_nodes(
        &self,
        staged_nodes: &HashMap<PathBuf, StagedMerkleTreeNode>,
    ) -> Result<(), OxenError> {
        let db_w = self.staged_db.write();
        for (key, staged_node) in staged_nodes.iter() {
            self.upsert_staged_node(key, staged_node, Some(&db_w))?;
        }
        Ok(())
    }

    /// Delete an entry from the staged db
    /// If db_w is provided, use that write lock; otherwise acquire a new one
    pub fn delete_entry_with_lock(
        &self,
        path: impl AsRef<Path>,
        db_w: Option<&parking_lot::RwLockWriteGuard<DB>>,
    ) -> Result<(), OxenError> {
        let key = normalize_key(&path);

        match db_w {
            Some(write_guard) => {
                write_guard.delete(key.as_bytes())?;
            }
            None => {
                let db_w = self.staged_db.write();
                db_w.delete(key.as_bytes())?;
            }
        }
        Ok(())
    }

    /// Delete an entry from the staged db (convenience method)
    pub fn delete_entry(&self, path: impl AsRef<Path>) -> Result<(), OxenError> {
        self.delete_entry_with_lock(path, None)
    }

    /// Delete the entry staged at `path`, relative to the repository, and the entry of each
    /// ancestor directory that then has nothing staged under it.
    pub(crate) fn delete_entry_and_empty_ancestors(&self, path: &Path) -> Result<(), OxenError> {
        let db = self.staged_db.write();
        db.delete(normalize_key(path).as_bytes())?;
        delete_empty_staged_ancestors(&db, &[path.to_path_buf()])
    }

    /// Delete each entry in `snapshot` whose staged value is still the one the snapshot read,
    /// keeping any entry staged or restaged since then along with the directory entries above it.
    /// A concurrent reader sees either all of the deletions or none of them.
    pub(crate) fn remove_unchanged(&self, snapshot: &StagedSnapshot) -> Result<(), OxenError> {
        let db = self.staged_db.write();
        let mut unchanged = Vec::new();
        let mut all_unchanged = true;
        let mut kept_ancestors = HashSet::new();
        for item in db.iterator(IteratorMode::Start) {
            let (key, value) = item?;
            let key = str::from_utf8(&key).map_err(|e| OxenError::basic_str(e.to_string()))?;
            if snapshot.0.get(key) == Some(&util::hasher::hash_buffer_128bit(&value)) {
                unchanged.push(key.to_string());
            } else {
                all_unchanged = false;
                kept_ancestors.extend(Path::new(key).ancestors().skip(1).map(Path::to_path_buf));
            }
        }
        if all_unchanged {
            // The iterator yields keys in order, so these are the smallest and largest
            if let (Some(first), Some(last)) = (unchanged.first(), unchanged.last()) {
                delete_keys_through(&db, first.as_bytes(), last.as_bytes())?;
            }
            return Ok(());
        }
        let mut batch = WriteBatch::default();
        for key in unchanged {
            if !kept_ancestors.contains(Path::new(&key)) {
                batch.delete(key);
            }
        }
        db.write(batch)?;
        Ok(())
    }

    /// Delete every staged entry, keeping the db and the shared handle open.
    pub(crate) fn clear(&self) -> Result<(), OxenError> {
        let db = self.staged_db.write();
        let first = db.iterator(IteratorMode::Start).next().transpose()?;
        let last = db.iterator(IteratorMode::End).next().transpose()?;
        if let (Some((first, _)), Some((last, _))) = (first, last) {
            delete_keys_through(&db, &first, &last)?;
        }
        Ok(())
    }

    /// Write a directory node to the staged db
    pub fn add_directory(
        &self,
        directory_path: impl AsRef<Path>,
        seen_dirs: &Arc<Mutex<HashSet<PathBuf>>>,
    ) -> Result<(), OxenError> {
        let directory_path = directory_path.as_ref();
        let directory_path_str = directory_path.to_str().unwrap();
        let mut seen_dirs = seen_dirs.lock();
        if !seen_dirs.insert(directory_path.to_path_buf()) {
            return Ok(());
        }

        let dir_entry = StagedMerkleTreeNode {
            status: StagedEntryStatus::Added,
            node: MerkleTreeNode::default_dir_from_path(directory_path),
        };

        let mut buf = Vec::new();
        dir_entry
            .serialize(&mut Serializer::new(&mut buf))
            .map_err(|e| {
                OxenError::basic_str(format!("Failed to serialize directory entry: {e}"))
            })?;
        let db_w = self.staged_db.write();
        db_w.put(directory_path_str, &buf)?;

        Ok(())
    }

    /// Stage `Added` directory markers for every ancestor of `path` up to the
    /// repository root.
    pub fn add_parent_directories(
        &self,
        path: &Path,
        seen_dirs: &Arc<Mutex<HashSet<PathBuf>>>,
    ) -> Result<(), OxenError> {
        for dir in path.ancestors().skip(1) {
            self.add_directory(dir, seen_dirs)?;
        }
        Ok(())
    }

    /// True if the paths exists in the staged db. False means it does not exist.
    pub fn exists(&self, path: impl AsRef<Path>) -> Result<bool, OxenError> {
        let key = normalize_key(&path);
        Ok({
            let db_r = self.staged_db.read();
            // key_may_exist is a bloom filter that doesn't hit I/O
            // if it says it doesn't exist, it 100% does not exist
            if !db_r.key_may_exist(key.as_bytes()) {
                false
            } else {
                // otherwise, we have to confirm with actual read
                // we use get_pinned to avoid copying data -- we only want to know if it exists
                db_r.get_pinned(key.as_bytes())?.is_some()
            }
        })
    }

    /// Read a file node from the staged db
    pub fn read_from_staged_db(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<Option<StagedMerkleTreeNode>, OxenError> {
        read_from_db(&self.staged_db.read(), path.as_ref())
    }

    /// Every staged entry at or below `path`, with its path.
    pub(crate) fn read_entries_under(
        &self,
        path: &Path,
    ) -> Result<Vec<(PathBuf, StagedMerkleTreeNode)>, OxenError> {
        staged_entries_under(path, &self.staged_db.read())
    }

    /// The path of each file staged to be kept, leaving out an entry that does not decode, since
    /// older versions may have staged a corrupted one.
    pub(crate) fn read_kept_file_paths(&self) -> Result<Vec<PathBuf>, OxenError> {
        let mut paths = Vec::new();
        for entry in self.staged_db.read().iterator(IteratorMode::Start) {
            let (key, value) = entry?;
            let path = PathBuf::from(str::from_utf8(&key)?);
            match rmp_serde::from_slice::<StagedMerkleTreeNode>(&value) {
                Ok(staged) => {
                    if staged.status != StagedEntryStatus::Removed
                        && matches!(staged.node.node, EMerkleTreeNode::File(_))
                    {
                        paths.push(path);
                    }
                }
                Err(e) => tracing::warn!(
                    oxen.file_path = %path.display(),
                    exception.message = %e,
                    "Skipped a staged entry that could not be decoded"
                ),
            }
        }
        Ok(paths)
    }

    /// The entry staged at `path`, wherever the writer keyed it (see `get_staged_value`), where
    /// `read_from_staged_db` finds only the entries this manager wrote.
    pub(crate) fn read_staged_entry(
        &self,
        path: &Path,
    ) -> Result<Option<StagedMerkleTreeNode>, OxenError> {
        let db = self.staged_db.read();
        let Some(value) = get_staged_value(&db, path)? else {
            return Ok(None);
        };
        decode_staged_node(&path.to_string_lossy(), &value).map(Some)
    }

    /// Read all entries below a path from the staged db
    pub fn read_staged_entries_below_path(
        &self,
        start_path: impl AsRef<Path>,
        read_progress: &ProgressBar,
    ) -> Result<(HashMap<PathBuf, Vec<StagedMerkleTreeNode>>, usize), OxenError> {
        self.read_entries_below_path(start_path.as_ref(), read_progress, |_, _| {})
    }

    /// Read every staged entry, with the number of entries read and a [`StagedSnapshot`] taken in
    /// the same read. Passing the snapshot to [`Self::remove_unchanged`] once the entries are
    /// committed removes exactly what was read, including undecodable entries that could never be
    /// committed.
    pub(crate) fn read_staged_entries_for_commit(
        &self,
        read_progress: &ProgressBar,
    ) -> Result<(StagedDirEntries, usize, StagedSnapshot), OxenError> {
        let mut snapshot = HashMap::new();
        let (dir_entries, total_entries) =
            self.read_entries_below_path(Path::new(""), read_progress, |key, value| {
                snapshot.insert(key.to_string(), util::hasher::hash_buffer_128bit(value));
            })?;
        Ok((dir_entries, total_entries, StagedSnapshot(snapshot)))
    }

    /// Read all entries below a path, calling `on_read` with each one's key and stored value.
    fn read_entries_below_path(
        &self,
        start_path: &Path,
        read_progress: &ProgressBar,
        mut on_read: impl FnMut(&str, &[u8]),
    ) -> Result<(HashMap<PathBuf, Vec<StagedMerkleTreeNode>>, usize), OxenError> {
        let db = self.staged_db.read();
        let start_path = util::fs::path_relative_to_dir(start_path, &self.repository.path)?;
        let mut total_entries = 0;
        let iter = db.iterator(IteratorMode::Start);
        let mut dir_entries: HashMap<PathBuf, Vec<StagedMerkleTreeNode>> = HashMap::new();
        for item in iter {
            match item {
                // key = file path, value = EntryMetaData
                Ok((key, value)) => {
                    // log::debug!("Key is {key:?}, value is {value:?}");
                    let key =
                        str::from_utf8(&key).map_err(|e| OxenError::basic_str(e.to_string()))?;
                    let path = Path::new(key);
                    if !path.starts_with(&start_path) {
                        continue;
                    }
                    on_read(key, &value);

                    // Older versions may have a corrupted StagedMerkleTreeNode that was staged
                    // Ignore these when reading the staged db
                    let entry: Result<StagedMerkleTreeNode, rmp_serde::decode::Error> =
                        rmp_serde::from_slice(&value);
                    let Ok(entry) = entry else {
                        log::error!("read_staged_entries error decoding {key} path: {path:?}");
                        continue;
                    };
                    log::debug!("read_staged_entries key {key} entry: {entry} path: {path:?}");

                    if let EMerkleTreeNode::Directory(_) = &entry.node.node {
                        // add the dir as a key in dir_entries
                        log::debug!("read_staged_entries adding dir {path:?}");
                        dir_entries.entry(path.to_path_buf()).or_default();
                    }

                    // add the file or dir as an entry under its parent dir
                    if let Some(parent) = path.parent() {
                        log::debug!(
                            "read_staged_entries adding file {path:?} to parent {parent:?}"
                        );
                        dir_entries
                            .entry(parent.to_path_buf())
                            .or_default()
                            .push(entry);
                    }

                    total_entries += 1;
                    read_progress.set_message(format!("Found {total_entries} entries"));
                }
                Err(err) => {
                    log::error!("Could not get staged entry: {err}");
                }
            }
        }

        log::debug!(
            "read_staged_entries dir_entries.len(): {:?}",
            dir_entries.len()
        );
        if log::max_level() == log::Level::Debug {
            for (dir, entries) in dir_entries.iter() {
                log::debug!("commit dir_entries dir {dir:?}");
                for entry in entries.iter() {
                    log::debug!("\tcommit dir_entries entry {entry}");
                }
            }
        }

        Ok((dir_entries, total_entries))
    }

    /// Remove staged entries and parent dir from staged db
    /// Duplicate of rm::remove_staged_recursively, for workspaces use only
    pub fn remove_staged_recursively(
        &self,
        repo: &LocalRepository,
        paths: &HashSet<PathBuf>,
    ) -> Result<(), OxenError> {
        let db_w = self.staged_db.write();
        let iter = db_w.iterator(IteratorMode::Start);
        // Iterate over staged_db and check if the path starts with the given path
        for item in iter {
            match item {
                Ok((key, _)) => match str::from_utf8(&key) {
                    Ok(key) => {
                        log::debug!("considering key: {key:?}");
                        for path in paths {
                            let path = util::fs::path_relative_to_dir(path, &repo.path)?;
                            let db_path = PathBuf::from(key);
                            log::debug!("considering rm db_path: {db_path:?} for path: {path:?}");
                            if db_path.starts_with(&path) && path != Path::new("") {
                                let mut parent = db_path.parent().unwrap_or(Path::new(""));
                                self.delete_entry_with_lock(&db_path, Some(&db_w))?;
                                while parent != Path::new("") {
                                    log::debug!("maybe cleaning up empty dir: {parent:?}");
                                    self.cleanup_empty_dirs_with_lock(parent, &db_w)?;
                                    parent = parent.parent().unwrap_or(Path::new(""));
                                    if parent == Path::new("") {
                                        self.cleanup_empty_dirs_with_lock(parent, &db_w)?;
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        return Err(OxenError::basic_str(format!(
                            "Could not read utf8 val: {e}"
                        )));
                    }
                },
                _ => {
                    return Err(OxenError::basic_str(
                        "Could not read iterate over db values",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Removes an empty directory from the staged db
    fn cleanup_empty_dirs_with_lock(
        &self,
        path: &Path,
        db_w: &parking_lot::RwLockWriteGuard<DB>,
    ) -> Result<(), OxenError> {
        let iter = db_w.iterator(IteratorMode::Start);
        let mut total = 0;
        for item in iter {
            match item {
                Ok((key, _)) => match str::from_utf8(&key) {
                    Ok(key) => {
                        log::debug!("considering key: {key:?}");
                        let db_path = PathBuf::from(key);
                        if db_path.starts_with(path) && path != db_path {
                            total += 1;
                        }
                    }
                    Err(e) => {
                        return Err(OxenError::basic_str(format!(
                            "Could not read utf8 val: {e}"
                        )));
                    }
                },
                _ => {
                    return Err(OxenError::basic_str(
                        "Could not read iterate over db values",
                    ));
                }
            }
        }
        log::debug!("total sub paths for dir {path:?}: {total}");
        if total == 0 {
            log::debug!("removing empty dir: {path:?}");
            db_w.delete(normalize_key(path).as_bytes())?;
        }
        Ok(())
    }
}
