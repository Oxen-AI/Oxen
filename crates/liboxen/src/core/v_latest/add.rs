use filetime::FileTime;
use futures::stream::{self, StreamExt};
use par_stream::prelude::*;
use parking_lot::Mutex;
use rocksdb::{DB, Direction, IteratorMode, WriteBatch};
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::time::Duration;
use walkdir::WalkDir;

use indicatif::{ProgressBar, ProgressStyle};

use crate::constants::OXEN_HIDDEN_DIR;
use crate::core::oxenignore;
use crate::core::staged::staged_db_manager::{
    StagedDBManager, delete_empty_staged_ancestors, get_staged_db_manager, read_from_db,
};
use crate::error::{OxenError, PathBufError};
use crate::model::LocalRepository;
use crate::model::merkle_tree::node::file_node::FileNodeOpts;
use crate::model::metadata::generic_metadata::GenericMetadata;
use crate::model::workspace::Workspace;
use crate::model::{Commit, EntryDataType, MerkleHash, StagedEntryStatus};
use crate::opts::GlobOpts;
use crate::storage::version_store::VersionStore;
use crate::tasks;
use crate::{repositories, util};
use ignore::gitignore::Gitignore;
use pathdiff::diff_paths;
use std::ops::AddAssign;

use crate::core::merge::node_merge_conflict_writer::mark_conflicts_as_resolved_in_db;
use crate::core::v_latest::index::CommitMerkleTree;
use crate::core::v_latest::rm;
use crate::core::v_latest::workspaces::files::{
    CommittedFiles, InspectedVersionFile, VersionFileToStage, unindex_if_staged_table,
};
use crate::model::merkle_tree::node::{
    EMerkleTreeNode, FileNode, MerkleTreeNode, StagedMerkleTreeNode,
};
#[cfg(target_os = "linux")]
use crate::util::fs::sync_path;
use crate::util::fs::{self, NodeComparison, path_relative_to_dir, sync_filesystem};
use crate::util::hasher;

const FILE_BATCH_SIZE: usize = 64;

#[derive(Clone, Debug)]
pub struct FileStatus {
    pub data_path: PathBuf,
    pub status: StagedEntryStatus,
    pub hash: MerkleHash,

    pub num_bytes: u64,
    pub mtime: FileTime,
    pub previous_metadata: Option<GenericMetadata>,
    pub previous_file_node: Option<FileNode>,
}

/// What `process_add_file` found a file's staged entry should become.
enum AddOutcome {
    /// The file is staged.
    Staged(Box<StagedFile>),
    /// The file matches HEAD, and its staged entry, if any, stays as it is.
    Unchanged,
    /// The file, at this path relative to the repository, matches HEAD and its staged entry is
    /// deleted.
    Unstaged(PathBuf),
}

/// A file an add stages once its version file is stored.
struct StagedFile {
    /// The file's path relative to the repository.
    path: PathBuf,
    status: StagedEntryStatus,
    node: FileNode,
    /// The file to store the version file from.
    source: PathBuf,
    /// Whether staging the file resolves a merge conflict at its path.
    resolves_conflict: bool,
}

/// The staged-db changes an add collects while it processes its paths, written by [`Self::write`]
/// once every path is processed.
#[derive(Default)]
struct StagedChanges {
    files: Mutex<Vec<StagedFile>>,
    /// New directories, relative to the repository, staged even with nothing staged under them.
    dirs: Mutex<Vec<PathBuf>>,
    /// Paths, relative to the repository, whose staged entries are deleted.
    unstaged: Mutex<Vec<PathBuf>>,
}

impl StagedChanges {
    fn record(&self, outcome: AddOutcome) {
        match outcome {
            AddOutcome::Staged(file) => self.files.lock().push(*file),
            AddOutcome::Unchanged => {}
            AddOutcome::Unstaged(path) => self.unstaged.lock().push(path),
        }
    }

    fn record_new_dir(&self, path: PathBuf) {
        self.dirs.lock().push(path);
    }

    /// Store the version files of the files staged, then stage each file whose version file is
    /// stored, along with its parent directories, and unstage the paths recorded and then the
    /// deleted `removed` paths. On macOS and Linux a crash leaves either none of the staged files
    /// or every one with its version file, and every change is durable when this returns. Returns
    /// what was staged, or [`OxenError::AddFailed`] listing each file left unstaged because its
    /// version file could not be stored, once the rest are staged.
    async fn write(
        &self,
        repo: &LocalRepository,
        staged_db: &Arc<StagedDBManager>,
        version_store: &Arc<dyn VersionStore>,
        removed: HashSet<PathBuf>,
    ) -> Result<CumulativeStats, OxenError> {
        let files = mem::take(&mut *self.files.lock());
        let dirs = mem::take(&mut *self.dirs.lock());
        let unstaged = mem::take(&mut *self.unstaged.lock());
        if files.is_empty() && dirs.is_empty() && unstaged.is_empty() && removed.is_empty() {
            return Ok(CumulativeStats::default());
        }

        let mut versions = HashMap::with_capacity(files.len());
        let mut entries = Vec::with_capacity(files.len());
        for StagedFile {
            path,
            status,
            node,
            source,
            resolves_conflict,
        } in files
        {
            versions.insert(*node.hash(), source);
            entries.push((path, status, node, resolves_conflict));
        }
        // Each error goes to the first file with its hash, and `None` is left for the rest
        let mut failed: HashMap<MerkleHash, Option<OxenError>> = version_store
            .store_versions_from_paths(versions)
            .await?
            .into_iter()
            .map(|(hash, err)| (hash, Some(err)))
            .collect();

        let (repo, staged_db) = (repo.clone(), Arc::clone(staged_db));
        tasks::spawn_blocking(move || {
            let db = staged_db.lock_for_write();
            let mut batch = WriteBatch::default();
            let mut stats = CumulativeStats::default();
            let mut dirs: BTreeSet<PathBuf> = dirs.into_iter().collect();
            let mut resolved = Vec::new();
            let mut failures = Vec::new();
            for (path, status, node, resolves_conflict) in entries {
                if let Some(slot) = failed.get_mut(node.hash()) {
                    let err = slot.take().unwrap_or_else(|| {
                        OxenError::internal_error(
                            "its version file could not be stored, as listed for a file with the same contents",
                        )
                    });
                    failures.push((PathBufError::from(path), Box::new(err)));
                    continue;
                }
                stats.total_files += 1;
                stats.total_bytes += node.num_bytes();
                *stats
                    .data_type_counts
                    .entry(node.data_type().clone())
                    .or_insert(0) += 1;
                let entry = StagedMerkleTreeNode {
                    status,
                    node: MerkleTreeNode::from_file(node),
                };
                batch.put(
                    path.to_string_lossy().as_bytes(),
                    rmp_serde::to_vec(&entry)?,
                );
                dirs.extend(path.ancestors().skip(1).map(Path::to_path_buf));
                if resolves_conflict {
                    resolved.push(path);
                }
            }
            for dir in &dirs {
                let entry = StagedMerkleTreeNode {
                    status: StagedEntryStatus::Added,
                    node: MerkleTreeNode::default_dir_from_path(dir),
                };
                batch.put(dir.to_string_lossy().as_bytes(), rmp_serde::to_vec(&entry)?);
            }
            for path in &unstaged {
                batch.delete(path.to_string_lossy().as_bytes());
            }
            db.write(batch)?;
            if !unstaged.is_empty() {
                delete_empty_staged_ancestors(&db, &unstaged)?;
            }
            // TODO: Count these removals in the totals `oxen add` prints
            if !removed.is_empty() {
                log::trace!("removing paths: {removed:?}");
                rm::stage_removal_of_deleted_paths(&removed, &repo, &db)?;
            }
            db.flush_wal(true)?;
            let staged_dir = db.path().to_path_buf();
            // Hold the staged db's write lock, which keeps out other adds in this process, until
            // the resolutions are recorded, since a second add opening the conflict db at the same
            // time would fail. With no resolutions to record, release it now.
            let guard = (!resolved.is_empty()).then_some(db);
            // A first add creates the staged db's directory, whose entry RocksDB leaves unsynced
            #[cfg(target_os = "linux")]
            if let Some(oxen_dir) = staged_dir.parent() {
                sync_path(oxen_dir)?;
            }
            // After the staged entries are durable, so no crash leaves a resolution unstaged. On
            // macOS that takes a filesystem-wide sync, which only an add with resolutions needs.
            if !resolved.is_empty() {
                sync_filesystem(&staged_dir)?;
            }
            mark_conflicts_as_resolved_in_db(&repo, &resolved)?;
            drop(guard);
            // On macOS RocksDB's synced writes are a plain `fsync(2)`, which this makes durable
            sync_filesystem(&staged_dir)?;
            if failures.is_empty() {
                Ok(stats)
            } else {
                Err(OxenError::AddFailed { failures })
            }
        })
        .await?
    }
}

#[derive(Clone, Debug, Default)]
pub struct CumulativeStats {
    pub total_files: usize,
    pub total_bytes: u64,
    pub data_type_counts: HashMap<EntryDataType, usize>,
}

impl AddAssign<CumulativeStats> for CumulativeStats {
    fn add_assign(&mut self, other: CumulativeStats) {
        self.total_files += other.total_files;
        self.total_bytes += other.total_bytes;
        for (data_type, count) in other.data_type_counts {
            *self.data_type_counts.entry(data_type).or_insert(0) += count;
        }
    }
}

pub async fn add<T: AsRef<Path>>(
    repo: &LocalRepository,
    paths: impl IntoIterator<Item = T>,
) -> Result<(), OxenError> {
    // Collect paths that match the glob pattern either:
    // 1. In the repo working directory (untracked or modified files)
    // 2. In the commit entry db (removed files)

    // Check if the repo is in the working tree
    let mut repo_path = repo.path.clone();
    let mut repo_in_working_tree = repo_path.exists();

    let mut expanded_paths: HashSet<PathBuf> = HashSet::new();

    for path in paths {
        let path = path.as_ref();

        let glob_opts = GlobOpts {
            paths: vec![path.to_path_buf()],
            staged_db: false,
            merkle_tree: true,
            working_dir: true,
            walk_dirs: false,
        };

        let matching_paths = util::glob::parse_glob_paths(&glob_opts, Some(repo)).await?;

        expanded_paths.extend(matching_paths);

        // Adjust repo path if outside working tree
        if !repo_in_working_tree {
            // If outside the scope of the repo, only allow absolute paths

            if !util::fs::is_canonical(path)? {
                return Err(OxenError::basic_str(
                    "Err: Cannot use relative paths outside repo scope",
                ));
            }

            repo_path = util::fs::full_path_from_child_path(&repo_path, path)?;
            repo_in_working_tree = true;
        }
    }

    // Get the version store from the repository
    let version_store = repo.version_store();

    let staged_db = Arc::new(get_staged_db_manager(repo)?);

    let _stats = add_files(repo, &repo_path, &expanded_paths, staged_db, &version_store).await?;

    Ok(())
}

pub async fn add_files(
    repo: &LocalRepository,
    repo_path: &PathBuf,
    paths: &HashSet<PathBuf>, // We assume all paths provided are relative to the repo root
    staged_db: Arc<StagedDBManager>,
    version_store: &Arc<dyn VersionStore>,
) -> Result<CumulativeStats, OxenError> {
    log::debug!("add files got paths: {:?}", paths.len());
    let cwd = std::env::current_dir()?;

    // Start a timer
    let start = std::time::Instant::now();

    // Lookup the head commit
    let maybe_head_commit = repositories::commits::head_commit_maybe(repo)?;

    let excluded_hashes: HashSet<MerkleHash> = HashSet::new();
    let gitignore = oxenignore::create(repo);
    // Read once here rather than per file: the first read probes the filesystem.
    let mtime_tolerance = match maybe_head_commit {
        Some(_) => repo.mtime_tolerance().await,
        None => Duration::ZERO,
    };

    let changes = Arc::new(StagedChanges::default());
    let mut paths_to_remove = HashSet::new();
    for path in paths {
        let corrected_path = match (path.is_absolute(), repo_path.is_absolute()) {
            (true, true) | (true, false) => path.clone(),
            (false, true) => repo_path.join(path),
            (false, false) => match diff_paths(repo_path, &cwd) {
                Some(correct_path) => correct_path.join(path),
                None => {
                    let relative_path = util::fs::path_relative_to_dir(path, repo_path)?;
                    repo_path.join(&relative_path)
                }
            },
        };

        if corrected_path.is_dir() {
            process_add_dir(
                repo,
                repo_path,
                &maybe_head_commit,
                Arc::clone(&staged_db),
                path.clone(),
                excluded_hashes.clone(),
                &gitignore,
                Arc::clone(&changes),
            )
            .await?;

            // Collect removed paths in the dir
            // Correction for `oxen add .`
            let removed_paths = util::glob::collect_removed_paths(repo, &corrected_path)?;
            log::trace!(
                "from path: {:?} we determined we're removing ({}) paths: {:?}",
                corrected_path,
                removed_paths.len(),
                removed_paths
            );

            paths_to_remove.extend(removed_paths);
        } else if corrected_path.is_file() {
            if oxenignore::is_ignored(&corrected_path, &gitignore, corrected_path.is_dir()) {
                continue;
            }
            let outcome = add_file_inner(
                repo,
                repo_path,
                &maybe_head_commit,
                &corrected_path,
                &staged_db,
                mtime_tolerance,
            )
            .await?;
            changes.record(outcome);
        } else if corrected_path.is_symlink() {
            log::debug!("Skipping symlink: {corrected_path:?}");
            continue;
        } else {
            log::debug!("Found nonexistent path {path:?}. Staging for removal. Recursive flag set");
            paths_to_remove.insert(path.to_owned());
        }
    }

    let total = changes
        .write(repo, &staged_db, version_store, paths_to_remove)
        .await?;

    // Stop the timer, and round the duration to the nearest second
    let duration = Duration::from_millis(start.elapsed().as_millis() as u64);
    log::debug!("---END--- oxen add: {paths:?} duration: {duration:?}");

    println!(
        "🐂 oxen added {} files ({}) in {}",
        total.total_files,
        bytesize::ByteSize::b(total.total_bytes),
        humantime::format_duration(duration)
    );

    Ok(total)
}

// Skip all checks on the subdirs contained in excluded_hashes
pub async fn add_dir_except(
    repo: &LocalRepository,
    maybe_head_commit: &Option<Commit>,
    path: PathBuf,
    excluded_hashes: HashSet<MerkleHash>,
) -> Result<CumulativeStats, OxenError> {
    let staged_db = Arc::new(get_staged_db_manager(repo)?);

    // Get the version store from the repository
    let version_store = repo.version_store();
    let gitignore = None;

    let changes = Arc::new(StagedChanges::default());
    process_add_dir(
        repo,
        &repo.path,
        maybe_head_commit,
        Arc::clone(&staged_db),
        path,
        excluded_hashes,
        &gitignore,
        Arc::clone(&changes),
    )
    .await?;
    changes
        .write(repo, &staged_db, &version_store, HashSet::new())
        .await
}

/// Record in `changes` what adding each file under `path` changes in the staged db.
#[allow(clippy::too_many_arguments)]
async fn process_add_dir(
    repo: &LocalRepository,
    repo_path: &Path,
    maybe_head_commit: &Option<Commit>,
    staged_db: Arc<StagedDBManager>,
    path: PathBuf,
    excluded_hashes: HashSet<MerkleHash>,
    gitignore: &Option<Gitignore>,
    changes: Arc<StagedChanges>,
) -> Result<(), OxenError> {
    let start = std::time::Instant::now();

    let progress_1 = Arc::new(ProgressBar::new_spinner());
    progress_1.set_style(ProgressStyle::default_spinner());
    progress_1.enable_steady_tick(Duration::from_millis(100));

    use std::sync::atomic::{AtomicU64, Ordering};
    let byte_counter = Arc::new(AtomicU64::new(0));
    let added_file_counter = Arc::new(AtomicU64::new(0));
    let unchanged_file_counter = Arc::new(AtomicU64::new(0));

    // If any dirs are excluded, get the dir_hashes map from the head commit
    let dir_hashes = match maybe_head_commit.clone() {
        Some(head_commit) => Some(CommitMerkleTree::dir_hashes(repo, &head_commit)?),
        None => None,
    };
    let dir_hashes = Arc::new(dir_hashes);
    let excluded_hashes = Arc::new(excluded_hashes.clone());

    let conflicts: HashSet<PathBuf> = repositories::merge::list_conflicts(repo)?
        .into_iter()
        .map(|conflict| conflict.merge_entry.path)
        .collect();

    // Read once here rather than per file: the first read probes the filesystem.
    let mtime_tolerance = match maybe_head_commit {
        Some(_) => repo.mtime_tolerance().await,
        None => Duration::ZERO,
    };

    let gitignore = Arc::new(gitignore.clone());
    progress_1.set_message("🐂 add: finding directories");
    let dirs = dirs_to_add(path, Arc::clone(&gitignore)).await?;

    // Create Arc for the async closure
    let maybe_head_commit = Arc::new(maybe_head_commit.clone());
    let repo = Arc::new(repo.clone());
    let repo_path = Arc::new(repo_path.to_path_buf());
    let conflicts = Arc::new(conflicts);
    let start = Arc::new(start);

    let progress_1_clone = Arc::clone(&progress_1);

    // parallel processing
    stream::iter(dirs)
        .par_for_each(None, move |dir| {
            // Clone values into the async closure
            let maybe_head_commit = Arc::clone(&maybe_head_commit);

            let dir_hashes = Arc::clone(&dir_hashes);
            let excluded_hashes = Arc::clone(&excluded_hashes);

            let repo = Arc::clone(&repo);
            let repo_path = Arc::clone(&repo_path);
            let staged_db = Arc::clone(&staged_db);
            let byte_counter_clone = Arc::clone(&byte_counter);
            let added_file_counter_clone = Arc::clone(&added_file_counter);
            let unchanged_file_counter_clone = Arc::clone(&unchanged_file_counter);
            let changes = Arc::clone(&changes);

            let conflicts = Arc::clone(&conflicts);
            let progress_1 = Arc::clone(&progress_1);
            let start = Arc::clone(&start);
            let gitignore = Arc::clone(&gitignore);

            async move {
                let process_directory = move || async move {
                    let dir_path = util::fs::path_relative_to_dir(&dir, &*Arc::clone(&repo_path))?;
                    // Check if the dir is excluded
                    if let Some(dir_hashes_ref) = dir_hashes.as_ref()
                        && let Some(dir_hash) = dir_hashes_ref.get(&dir_path)
                        && excluded_hashes.contains(dir_hash)
                    {
                        return Ok::<(), OxenError>(());
                    }

                    let dir_node =
                        maybe_load_directory(&repo, &maybe_head_commit, &dir_path, &dir_hashes)?;

                    let dir_node = Arc::new(dir_node);

                    // Determine the status of the directory compared to HEAD
                    let dir_status = get_dir_status_compared_to_head(
                        &repo,
                        &dir_path,
                        &maybe_head_commit,
                        &dir_hashes,
                    )?;
                    // Only explicitly add the directory to staged_db if it's a new directory.
                    // If it existed in HEAD, it will be implicitly handled if its children change.
                    if dir_status == StagedEntryStatus::Added {
                        changes.record_new_dir(dir_path);
                    }

                    let entries: Vec<_> = std::fs::read_dir(&dir)?.collect::<Result<_, _>>()?;

                    // Convert the file entries to a stream and batch them
                    let file_stream = stream::iter(entries).chunks(FILE_BATCH_SIZE);

                    file_stream
                        .par_for_each(num_cpus::get() * 2, move |batch| {
                            let repo_path = Arc::clone(&repo_path);
                            let staged_db = Arc::clone(&staged_db);
                            let byte_counter_clone = Arc::clone(&byte_counter_clone);
                            let added_file_counter_clone = Arc::clone(&added_file_counter_clone);
                            let unchanged_file_counter_clone =
                                Arc::clone(&unchanged_file_counter_clone);
                            let changes = Arc::clone(&changes);

                            let conflicts = Arc::clone(&conflicts);
                            let progress_1 = Arc::clone(&progress_1);
                            let start = Arc::clone(&start);
                            let gitignore = Arc::clone(&gitignore);

                            let dir_node = Arc::clone(&dir_node);

                            async move {
                                for dir_entry in batch {
                                    let repo_path = Arc::clone(&repo_path);
                                    let staged_db = Arc::clone(&staged_db);
                                    let byte_counter_clone = Arc::clone(&byte_counter_clone);
                                    let added_file_counter_clone =
                                        Arc::clone(&added_file_counter_clone);
                                    let unchanged_file_counter_clone =
                                        Arc::clone(&unchanged_file_counter_clone);
                                    let changes = Arc::clone(&changes);

                                    let conflicts = Arc::clone(&conflicts);
                                    let progress_1 = Arc::clone(&progress_1);
                                    let start = Arc::clone(&start);
                                    let gitignore = Arc::clone(&gitignore);

                                    let dir_node = Arc::clone(&dir_node);
                                    let process_file = move || async move {
                                        log::debug!("Dir Entry is: {dir_entry:?}");
                                        let path = dir_entry.path();

                                        let total_bytes =
                                            byte_counter_clone.load(Ordering::Relaxed);
                                        let duration = start.elapsed().as_secs_f32();
                                        let mbps = (total_bytes as f32 / duration) / 1_000_000.0;

                                        progress_1.set_message(format!(
                                            "🐂 add {} files, {} unchanged ({}) {:.2} MB/s",
                                            added_file_counter_clone.load(Ordering::Relaxed),
                                            unchanged_file_counter_clone.load(Ordering::Relaxed),
                                            bytesize::ByteSize::b(total_bytes),
                                            mbps
                                        ));

                                        if path.is_dir()
                                            || oxenignore::is_ignored(
                                                &path,
                                                &gitignore,
                                                path.is_dir(),
                                            )
                                        {
                                            return Ok::<(), OxenError>(());
                                        }

                                        let file_name =
                                            path.file_name().unwrap_or_default().to_string_lossy();
                                        let file_node = get_file_node(&dir_node, &*file_name)?;

                                        let added = tasks::spawn_blocking(move || {
                                            let file_status = status_against_node(
                                                file_node,
                                                &path,
                                                mtime_tolerance,
                                            )?;
                                            process_add_file(
                                                &repo_path,
                                                &file_status,
                                                &staged_db,
                                                &path,
                                                &conflicts,
                                            )
                                        })
                                        .await?;
                                        match added {
                                            Ok(outcome) => {
                                                if let AddOutcome::Staged(file) = &outcome {
                                                    byte_counter_clone.fetch_add(
                                                        file.node.num_bytes(),
                                                        Ordering::Relaxed,
                                                    );
                                                    added_file_counter_clone
                                                        .fetch_add(1, Ordering::Relaxed);
                                                } else {
                                                    unchanged_file_counter_clone
                                                        .fetch_add(1, Ordering::Relaxed);
                                                }
                                                changes.record(outcome);
                                            }
                                            Err(e) => {
                                                log::error!("Error adding file: {e:?}");
                                            }
                                        }

                                        Ok::<(), OxenError>(())
                                    };

                                    // Capture errors in process_file
                                    if let Err(e) = process_file().await {
                                        log::error!("Error processing file: {e}");
                                    }
                                }
                            }
                        })
                        .await;

                    Ok::<(), OxenError>(())
                };

                // Capture errors in process_directory
                if let Err(e) = process_directory().await {
                    log::error!("Error processing directory: {e}");
                }
            }
        })
        .await;

    progress_1_clone.finish_and_clear();
    Ok(())
}

/// Every directory an add looks in under `path`, itself included: all but `.oxen` and those
/// `gitignore` excludes. The walk finishes before any directory is processed, so it never holds a
/// blocking thread that processing the files it found needs.
async fn dirs_to_add(
    path: PathBuf,
    gitignore: Arc<Option<Gitignore>>,
) -> Result<Vec<PathBuf>, OxenError> {
    Ok(tasks::spawn_blocking(move || {
        WalkDir::new(path)
            .into_iter()
            .filter_entry(|e| {
                e.file_type().is_dir()
                    && e.file_name() != OXEN_HIDDEN_DIR
                    && !oxenignore::is_ignored(e.path(), &gitignore, true)
            })
            .filter_map(Result::ok)
            .map(|entry| entry.into_path())
            .collect()
    })
    .await?)
}

fn get_dir_status_compared_to_head(
    repo: &LocalRepository,
    dir_path: &Path, // relative to repo root
    maybe_head_commit: &Option<Commit>,
    dir_hashes: &Option<HashMap<PathBuf, MerkleHash>>,
) -> Result<StagedEntryStatus, OxenError> {
    if let (Some(dir_hashes), Some(head_commit)) = (dir_hashes, maybe_head_commit) {
        // Check if the directory exists in the head commit's tree
        match repositories::tree::get_dir_without_children(
            repo,
            head_commit,
            dir_path,
            Some(dir_hashes),
        )? {
            Some(_) => {
                // Directory exists in HEAD.
                Ok(StagedEntryStatus::Unmodified)
            }
            None => {
                // Directory does not exist in HEAD, so it's "Added".
                Ok(StagedEntryStatus::Added)
            }
        }
    } else {
        // No head commit, so everything is "Added".
        Ok(StagedEntryStatus::Added)
    }
}

fn maybe_load_directory(
    repo: &LocalRepository,
    maybe_head_commit: &Option<Commit>,
    path: &Path,
    dir_hashes: &Option<HashMap<PathBuf, MerkleHash>>,
) -> Result<Option<MerkleTreeNode>, OxenError> {
    if let (Some(head_commit), Some(dir_hashes)) = (maybe_head_commit, dir_hashes) {
        let dir_node =
            repositories::tree::get_dir_with_children(repo, head_commit, path, Some(dir_hashes))?;
        Ok(dir_node)
    } else {
        Ok(None)
    }
}

pub fn get_file_node(
    dir_node: &Option<MerkleTreeNode>,
    path: impl AsRef<Path>,
) -> Result<Option<FileNode>, OxenError> {
    let Some(node) = dir_node else {
        return Ok(None);
    };

    let Some(node) = node.get_by_path(path)? else {
        return Ok(None);
    };

    let EMerkleTreeNode::File(file_node) = &node.node else {
        return Ok(None);
    };

    Ok(Some(file_node.clone()))
}

async fn add_file_inner(
    repo: &LocalRepository,
    repo_path: &PathBuf,
    maybe_head_commit: &Option<Commit>,
    path: &Path,
    staged_db: &Arc<StagedDBManager>,
    mtime_tolerance: Duration,
) -> Result<AddOutcome, OxenError> {
    let maybe_dir_node = if let Some(head_commit) = maybe_head_commit {
        let path = util::fs::path_relative_to_dir(path, repo_path)?;
        let parent_path = path.parent().unwrap_or(Path::new(""));
        repositories::tree::get_dir_with_children(repo, head_commit, parent_path, None)?
    } else {
        None
    };

    let file_name = path.file_name().unwrap_or_default().to_string_lossy();
    let file_node = get_file_node(&maybe_dir_node, &*file_name)?;

    let conflicts: HashSet<PathBuf> = repositories::merge::list_conflicts(repo)?
        .into_iter()
        .map(|conflict| conflict.merge_entry.path)
        .collect();

    let (repo_path, staged_db, path) =
        (repo_path.clone(), Arc::clone(staged_db), path.to_path_buf());
    tasks::spawn_blocking(move || {
        let file_status = status_against_node(file_node, &path, mtime_tolerance)?;
        process_add_file(&repo_path, &file_status, &staged_db, &path, &conflicts)
    })
    .await?
}

/// The status of the file at `data_path` against `file_node`, the file the head commit has at its
/// path, with `mtime_tolerance` from [`LocalRepository::mtime_tolerance`]. A file whose size and
/// mtime match the node's is not read, and no file is hashed more than once. Blocks.
pub(super) fn status_against_node(
    file_node: Option<FileNode>,
    data_path: &Path,
    mtime_tolerance: Duration,
) -> Result<FileStatus, OxenError> {
    let metadata = fs::metadata(data_path)?;
    let mtime = FileTime::from_last_modification_time(&metadata);
    // The file's content hash, read from disk unless the comparison already computed it.
    let content_hash = |known: Option<u128>| -> Result<MerkleHash, OxenError> {
        let hash = match known {
            Some(hash) => hash,
            None => hasher::get_hash_given_metadata(data_path, &metadata)?,
        };
        Ok(MerkleHash::new(hash))
    };
    let (status, hash, num_bytes) = match &file_node {
        None => (
            StagedEntryStatus::Added,
            content_hash(None)?,
            metadata.len(),
        ),
        Some(file_node) => {
            let node_mtime = fs::last_modified_time(
                file_node.last_modified_seconds(),
                file_node.last_modified_nanoseconds(),
            );
            let mtime_matched = fs::mtimes_match(mtime, node_mtime, mtime_tolerance);
            match fs::compare_to_node(data_path, file_node, &metadata, mtime_matched)? {
                NodeComparison::Unmodified => (
                    StagedEntryStatus::Unmodified,
                    *file_node.hash(),
                    file_node.num_bytes(),
                ),
                NodeComparison::Modified { hash } => (
                    StagedEntryStatus::Modified,
                    content_hash(hash)?,
                    metadata.len(),
                ),
            }
        }
    };

    Ok(FileStatus {
        data_path: data_path.to_path_buf(),
        status,
        hash,
        num_bytes,
        mtime,
        previous_metadata: file_node.as_ref().and_then(|node| node.metadata()),
        previous_file_node: file_node,
    })
}

/// What adding the file at `path` changes in the staged db, and whether it resolves a merge
/// conflict. Writes nothing.
fn process_add_file(
    repo_path: &Path,         // Path to the repository
    file_status: &FileStatus, // All the metadata including if the file is added, modified, or deleted
    staged_db: &StagedDBManager,
    path: &Path, // Path to the file in the repository, or path defined by the user
    merge_conflicts: &HashSet<PathBuf>,
) -> Result<AddOutcome, OxenError> {
    log::debug!("process_add_file {path:?}");
    let relative_path = util::fs::path_relative_to_dir(path, repo_path)?;
    let full_path = repo_path.join(&relative_path);

    if !full_path.is_file() {
        // If path is not canonical, we cannot recover the absolute repo path
        log::debug!("file is not a file - skipping add on {full_path:?}");
        return Ok(AddOutcome::Unchanged);
    }

    let mut status = file_status.status.clone();
    let hash = file_status.hash;
    let num_bytes = file_status.num_bytes;
    let mtime = file_status.mtime;
    let maybe_file_node = file_status.previous_file_node.clone();

    log::debug!(
        "status {status:?} hash {hash:?} num_bytes {num_bytes:?} mtime {mtime:?} file_node {maybe_file_node:?}"
    );

    let resolves_conflict = maybe_file_node.is_some() && merge_conflicts.contains(&relative_path);
    if resolves_conflict {
        log::debug!("merge conflict resolved: {relative_path:?}");
        status = StagedEntryStatus::Modified; // Mark as modified if there's a conflict
    }

    // A file that matches HEAD drops a staged removal or a staged edit it has since reverted, and
    // keeps an entry staging its current content, such as one carrying a schema change
    if status == StagedEntryStatus::Unmodified {
        let Some(staged) = staged_db.read_staged_entry(&relative_path)? else {
            log::debug!("file has not changed - skipping add");
            return Ok(AddOutcome::Unchanged);
        };
        if keeps_staged_entry(&staged, &hash)? {
            log::debug!("file matches HEAD - keeping its staged entry");
            return Ok(AddOutcome::Unchanged);
        }
        log::debug!("file matches HEAD - unstaging {relative_path:?}");
        return Ok(AddOutcome::Unstaged(relative_path));
    }

    let (mime_type, data_type, metadata) =
        inspect_file_for_staging(&full_path, path, file_status.previous_metadata.as_ref())?;

    let file_extension = relative_path
        .extension()
        .unwrap_or_default()
        .to_string_lossy();
    let relative_path_str = relative_path.to_str().unwrap_or_default();
    let (hash, metadata_hash, combined_hash) = if let Some(metadata) = &metadata {
        let metadata_hash = util::hasher::get_metadata_hash(&Some(metadata.clone()))?;
        let metadata_hash = MerkleHash::new(metadata_hash);
        let combined_hash =
            util::hasher::get_combined_hash(Some(metadata_hash.to_u128()), hash.to_u128())?;
        let combined_hash = MerkleHash::new(combined_hash);
        (hash, Some(metadata_hash), combined_hash)
    } else {
        (hash, None, hash)
    };
    let file_node = FileNode::new(FileNodeOpts {
        name: relative_path_str.to_string(),
        hash,
        combined_hash,
        metadata_hash,
        num_bytes,
        last_modified_seconds: mtime.unix_seconds(),
        last_modified_nanoseconds: mtime.nanoseconds(),
        data_type,
        metadata,
        mime_type: mime_type.clone(),
        extension: file_extension.to_string(),
    })?;

    log::debug!("staging {relative_path:?} [{status:?}]");
    Ok(AddOutcome::Staged(Box::new(StagedFile {
        path: relative_path,
        status,
        node: file_node,
        source: full_path,
        resolves_conflict,
    })))
}

/// Stage the file at `path`, whose status against the workspace's commit is `file_status`, in
/// `workspace`'s staged db, keeping metadata edits staged on it and marking a merge conflict at its
/// path resolved. A file matching the commit is not staged, and drops a staged removal or a staged
/// edit of that path. Blocks.
/// TODO: Migrate all staged db actions to use the manager
pub(super) fn process_add_file_with_staged_db_manager(
    workspace: &Workspace,
    mut file_status: FileStatus, // All the metadata including if the file is added, modified, or deleted
    path: &Path,                 // Path to the file in the repository, or path defined by the user
    dirs: &HashMap<PathBuf, MerkleHash>,
) -> Result<(), OxenError> {
    log::debug!("process_add_file {path:?}");
    let repo = &workspace.workspace_repo;
    let relative_path = path_relative_to_dir(path, &repo.path)?;
    let full_path = repo.path.join(&relative_path);
    if !full_path.is_file() {
        // If it's not a file - no need to add it
        // We handle directories by traversing the parents of files below
        log::debug!("file is not a file - skipping add on {full_path:?}");
        return Ok(());
    }

    let merge_conflicts: HashSet<PathBuf> = repositories::merge::list_conflicts(repo)?
        .into_iter()
        .map(|conflict| conflict.merge_entry.path)
        .collect();
    let seen_dirs = &Arc::new(Mutex::new(HashSet::new()));
    let staged_db_manager = &get_staged_db_manager(repo)?;
    let db = staged_db_manager.lock_for_write();
    let base = &workspace.base_repo;
    let check_path = util::fs::validate_and_normalize_path(util::fs::to_unix_str(&relative_path))?;
    check_file_path(base, &db, &check_path, dirs, &mut HashMap::new())?;
    drop(db);
    if let Some(metadata) = staged_file_metadata(staged_db_manager, &relative_path)? {
        file_status.previous_metadata = Some(metadata);
    }

    let mut status = file_status.status.clone();
    let hash = file_status.hash;
    let num_bytes = file_status.num_bytes;
    let mtime = file_status.mtime;
    let maybe_file_node = file_status.previous_file_node.clone();

    log::debug!(
        "status {status:?} hash {hash:?} num_bytes {num_bytes:?} mtime {mtime:?} file_node {maybe_file_node:?}"
    );

    if maybe_file_node.is_some() && merge_conflicts.contains(&relative_path) {
        log::debug!("merge conflict resolved: {relative_path:?}");
        status = StagedEntryStatus::Modified; // Mark as modified if there's a conflict
        repositories::merge::mark_conflict_as_resolved(repo, &relative_path)?;
    }

    // A file that matches HEAD is not staged, and drops a staged removal or a staged edit of it
    if status == StagedEntryStatus::Unmodified {
        return unstage_reverted(
            workspace,
            staged_db_manager,
            &relative_path,
            hash,
            seen_dirs,
        );
    }

    let (mime_type, data_type, metadata) =
        inspect_file_for_staging(&full_path, path, file_status.previous_metadata.as_ref())?;

    let file_extension = relative_path
        .extension()
        .unwrap_or_default()
        .to_string_lossy();
    let relative_path_str = relative_path.to_str().unwrap_or_default();
    let (hash, metadata_hash, combined_hash) = if let Some(metadata) = &metadata {
        let metadata_hash = util::hasher::get_metadata_hash(&Some(metadata.clone()))?;
        let metadata_hash = MerkleHash::new(metadata_hash);
        let combined_hash =
            util::hasher::get_combined_hash(Some(metadata_hash.to_u128()), hash.to_u128())?;
        let combined_hash = MerkleHash::new(combined_hash);
        (hash, Some(metadata_hash), combined_hash)
    } else {
        (hash, None, hash)
    };
    let file_node = FileNode::new(FileNodeOpts {
        name: relative_path_str.to_string(),
        hash,
        combined_hash,
        metadata_hash,
        num_bytes,
        last_modified_seconds: mtime.unix_seconds(),
        last_modified_nanoseconds: mtime.nanoseconds(),
        data_type,
        metadata,
        mime_type: mime_type.clone(),
        extension: file_extension.to_string(),
    })?;

    // The file replaces what a data frame's index holds, as in `stage_version_file`.
    unindex_if_staged_table(workspace, &relative_path)?;
    add_file_node_and_parent_dir(
        &file_node,
        status,
        relative_path_str,
        staged_db_manager,
        seen_dirs,
    )
}

/// Refuse a file at `new_path` when the workspace's commit or staged changes hold a folder there
/// or a file at any parent. A path staged for removal still counts as what it was, since the
/// staged db holds one entry per path. `is_file` remembers each parent's answer across a batch.
/// Call under the workspace lock, with `new_path` normalized and its backslashes turned to slashes,
/// since that is how the staged db keys it and so where the commit will put the file.
fn check_file_path<'a>(
    repo: &LocalRepository,
    db: &DB,
    new_path: &'a Path,
    dirs: &HashMap<PathBuf, MerkleHash>,
    is_file: &mut HashMap<&'a Path, bool>,
) -> Result<(), OxenError> {
    let prefix = format!("{}/", fs::to_unix_str(new_path));
    if dirs.contains_key(new_path)
        || read_from_db(db, new_path)?.is_some_and(|entry| entry.node.is_dir())
        || db
            .iterator(IteratorMode::From(prefix.as_bytes(), Direction::Forward))
            .next()
            .transpose()?
            .is_some_and(|(key, _)| key.starts_with(prefix.as_bytes()))
    {
        return Err(OxenError::FileFolderConflict(new_path.into()));
    }
    for ancestor in new_path.ancestors().skip(1) {
        if ancestor.as_os_str().is_empty() {
            break;
        }
        let blocked = match is_file.entry(ancestor) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => *entry.insert(
                read_from_db(db, ancestor)?.is_some_and(|entry| !entry.node.is_dir())
                    || (!dirs.contains_key(ancestor)
                        && CommitMerkleTree::read_file(repo, dirs, ancestor)?.is_some()),
            ),
        };
        if blocked {
            return Err(OxenError::FileFolderConflict(ancestor.into()));
        }
    }
    Ok(())
}

/// Return only the conflicting files if any conflict or `check_only` is set.
/// Otherwise stage each file and return its destination path, hash, and result.
/// Fails as a whole when the workspace's staged db can't be opened or the staging panics, either of
/// which may leave earlier files staged.
pub(super) async fn stage_version_files(
    workspace: &Workspace,
    committed: Arc<CommittedFiles>,
    files: Vec<VersionFileToStage>,
    check_only: bool,
) -> Result<Vec<(PathBuf, MerkleHash, Result<(), OxenError>)>, OxenError> {
    if files.is_empty() {
        return Ok(vec![]);
    }
    let workspace = workspace.clone();
    tasks::spawn_blocking(move || {
        let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
        {
            let db = staged_db_manager.lock_for_write();
            let repo = &workspace.base_repo;
            let mut refused = vec![];
            let mut paths = vec![];
            for file in &files {
                let path = path_relative_to_dir(file.dst_path(), &repo.path)?;
                // A name whose backslashes hide a `..` would commit with it in its path.
                match fs::validate_and_normalize_path(fs::to_unix_str(path)) {
                    Ok(path) => paths.push((file, path)),
                    Err(err) => {
                        refused.push((file.dst_path().to_path_buf(), file.hash(), Err(err)))
                    }
                }
            }
            let mut is_file = paths
                .iter()
                .map(|(_, path)| (path.as_path(), true))
                .collect();
            for (file, path) in &paths {
                let result = check_file_path(repo, &db, path, &committed.dir_hashes, &mut is_file);
                if result.is_err() {
                    refused.push((file.dst_path().to_path_buf(), file.hash(), result));
                }
            }
            if check_only || !refused.is_empty() {
                return Ok(refused);
            }
        }
        let seen_dirs = Arc::new(Mutex::new(HashSet::new()));
        Ok(files
            .into_iter()
            .map(|file| {
                let (dst_path, hash) = (file.dst_path().to_path_buf(), file.hash());
                let staged = stage_version_file(&workspace, &staged_db_manager, file, &seen_dirs);
                (dst_path, hash, staged)
            })
            .collect())
    })
    .await?
}

/// Stage `file` in `staged_db_manager`, `workspace`'s staged db. A file whose content the
/// workspace's commit already has at its path is not staged, and drops a staged removal or a
/// staged edit of that path. Blocks.
pub(super) fn stage_version_file(
    workspace: &Workspace,
    staged_db_manager: &StagedDBManager,
    file: VersionFileToStage,
    seen_dirs: &Arc<Mutex<HashSet<PathBuf>>>,
) -> Result<(), OxenError> {
    let relative_path = path_relative_to_dir(file.dst_path(), &workspace.base_repo.path)?;
    let (file, status, previous_metadata) = match file {
        VersionFileToStage::AlreadyCommitted { hash, .. } => {
            return unstage_reverted(
                workspace,
                staged_db_manager,
                &relative_path,
                hash,
                seen_dirs,
            );
        }
        VersionFileToStage::Changed {
            file,
            committed: Some(file_node),
        } => (file, StagedEntryStatus::Modified, file_node.metadata()),
        VersionFileToStage::Changed {
            file,
            committed: None,
        } => (file, StagedEntryStatus::Added, None),
    };
    let previous_metadata =
        staged_file_metadata(staged_db_manager, &relative_path)?.or(previous_metadata);
    let file_node = version_file_node(&workspace.workspace_repo, file, previous_metadata.as_ref())?;
    // The upload replaces what a data frame's index holds, even when it holds the bytes of a file
    // the index matched before, such as the one before a commit (a revert), so the index goes and a
    // client builds it again from the upload. It goes only once nothing but the staged write is
    // left to fail, so a failed upload keeps the edits staged on the index.
    unindex_if_staged_table(workspace, &relative_path)?;
    add_file_node_and_parent_dir(
        &file_node,
        status,
        &relative_path,
        staged_db_manager,
        seen_dirs,
    )
}

/// Unstage the entry staged at `relative_path` in a workspace, along with a data frame's staged
/// edits, for a file whose content `hash` matches HEAD, unless the entry stages that content.
fn unstage_reverted(
    workspace: &Workspace,
    staged_db_manager: &StagedDBManager,
    relative_path: &Path,
    hash: MerkleHash,
    seen_dirs: &Arc<Mutex<HashSet<PathBuf>>>,
) -> Result<(), OxenError> {
    if let Some(staged) = staged_db_manager.read_from_staged_db(relative_path)?
        && !keeps_staged_entry(&staged, &hash)?
    {
        tracing::debug!(
            oxen.file_path = %relative_path.display(),
            "Unstaging a workspace file added with its committed content"
        );
        unindex_if_staged_table(workspace, relative_path)?;
        staged_db_manager.delete_entry_and_empty_ancestors(relative_path)?;
        // The deletion may remove these directories' entries, so a later file under them in the
        // batch stages them again.
        let mut seen_dirs = seen_dirs.lock();
        for dir in relative_path.ancestors().skip(1) {
            seen_dirs.remove(dir);
        }
    }
    Ok(())
}

/// Whether `staged`, the entry staged for a file whose content `hash` matches HEAD, stays staged.
/// An entry staging that content, such as one carrying a schema change, stays, and a staged removal
/// or a staged edit since reverted does not.
fn keeps_staged_entry(staged: &StagedMerkleTreeNode, hash: &MerkleHash) -> Result<bool, OxenError> {
    Ok(staged.status != StagedEntryStatus::Removed && staged.node.file()?.hash() == hash)
}

/// Stage file node and parent dirs with staged db manager
pub fn add_file_node_and_parent_dir(
    file_node: &FileNode,
    status: StagedEntryStatus,
    relative_path: impl AsRef<Path>,
    staged_db_manager: &StagedDBManager,
    seen_dirs: &Arc<Mutex<HashSet<PathBuf>>>,
) -> Result<(), OxenError> {
    staged_db_manager.upsert_file_node(&relative_path, status, file_node)?;
    staged_db_manager.add_parent_directories(relative_path.as_ref(), seen_dirs)?;
    Ok(())
}

/// Metadata from the node staged at `path`, if any. Workspace metadata edits
/// live only on the staged node; paths that re-stage a file must graft from it
/// rather than the committed node or the edits are lost.
pub fn staged_file_metadata(
    staged_db_manager: &StagedDBManager,
    path: &Path,
) -> Result<Option<GenericMetadata>, OxenError> {
    let Some(staged) = staged_db_manager.read_from_staged_db(path)? else {
        return Ok(None);
    };
    let EMerkleTreeNode::File(mut file_node) = staged.node.node else {
        return Ok(None);
    };
    Ok(file_node.get_mut_metadata().take())
}

/// The file node to stage for `file`, keeping the column metadata `previous_metadata` records for a
/// tabular file.
pub(super) fn version_file_node(
    repo: &LocalRepository,
    file: InspectedVersionFile,
    previous_metadata: Option<&GenericMetadata>,
) -> Result<FileNode, OxenError> {
    let relative_path = path_relative_to_dir(&file.dst_path, &repo.path)?;
    let file_extension = relative_path
        .extension()
        .unwrap_or_default()
        .to_string_lossy();
    let relative_path_str = relative_path.to_str().unwrap_or_default();
    let (mime_type, data_type, metadata) = contents_to_stage(
        file.mime_type,
        file.data_type,
        file.metadata,
        previous_metadata,
    );

    let hash = file.hash;
    let (metadata_hash, combined_hash) = if let Some(metadata) = &metadata {
        let metadata_hash = util::hasher::get_metadata_hash(&Some(metadata.clone()))?;
        let metadata_hash = MerkleHash::new(metadata_hash);
        let combined_hash =
            util::hasher::get_combined_hash(Some(metadata_hash.to_u128()), hash.to_u128())?;
        (Some(metadata_hash), MerkleHash::new(combined_hash))
    } else {
        (None, hash)
    };
    FileNode::new(FileNodeOpts {
        name: relative_path_str.to_string(),
        hash,
        combined_hash,
        metadata_hash,
        num_bytes: file.num_bytes,
        last_modified_seconds: file.mtime.unix_seconds(),
        last_modified_nanoseconds: file.mtime.nanoseconds(),
        data_type,
        metadata,
        mime_type,
        extension: file_extension.to_string(),
    })
}

/// Reads the MIME type, data type, and metadata to stage for the file at `data_path`, whose name is
/// `file_path`, keeping the column metadata `previous_metadata` records for a tabular file.
fn inspect_file_for_staging(
    data_path: &Path,
    file_path: &Path,
    previous_metadata: Option<&GenericMetadata>,
) -> Result<(String, EntryDataType, Option<GenericMetadata>), OxenError> {
    let (mime_type, data_type, metadata) =
        repositories::metadata::inspect_file(data_path, file_path)?;
    Ok(contents_to_stage(
        mime_type,
        data_type,
        metadata,
        previous_metadata,
    ))
}

/// The MIME type, data type, and metadata to stage for a file whose contents give `mime_type`,
/// `data_type`, and `metadata`, keeping the column metadata `previous_metadata` records for a
/// tabular file.
fn contents_to_stage(
    mime_type: String,
    mut data_type: EntryDataType,
    metadata: Option<GenericMetadata>,
    previous_metadata: Option<&GenericMetadata>,
) -> (String, EntryDataType, Option<GenericMetadata>) {
    let metadata = match previous_metadata {
        Some(previous_oxen_metadata) => {
            maybe_construct_generic_metadata_for_tabular(metadata, previous_oxen_metadata)
        }
        None => metadata,
    };

    // If the metadata is None, but the data type is tabular, we need to set the data type to binary
    // because this means we failed to parse the metadata from the file
    if metadata.is_none() && data_type == EntryDataType::Tabular {
        data_type = EntryDataType::Binary;
    }
    (mime_type, data_type, metadata)
}

fn maybe_construct_generic_metadata_for_tabular(
    df_metadata: Option<GenericMetadata>,
    previous_oxen_metadata: &GenericMetadata,
) -> Option<GenericMetadata> {
    log::debug!("maybe_construct_generic_metadata_for_tabular {df_metadata:?}");
    log::debug!("previous_oxen_metadata {previous_oxen_metadata:?}");

    match (df_metadata, previous_oxen_metadata) {
        (
            Some(GenericMetadata::MetadataTabular(mut df_metadata)),
            GenericMetadata::MetadataTabular(previous_oxen_metadata),
        ) => {
            // Combine the two by using previous_oxen_metadata as the source of truth for metadata,
            // but keeping df_metadata's fields
            df_metadata
                .tabular
                .schema
                .update_metadata_from_schema(&previous_oxen_metadata.tabular.schema);
            Some(GenericMetadata::MetadataTabular(df_metadata))
        }
        (df_metadata, _) => df_metadata,
    }
}

pub fn has_different_modification_time(node: &FileNode, time: &FileTime) -> bool {
    node.last_modified_nanoseconds() != time.nanoseconds()
        || node.last_modified_seconds() != time.unix_seconds()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test;
    use tokio::time::timeout;

    #[test]
    fn test_add_many_dirs_on_one_blocking_thread() -> Result<(), OxenError> {
        // Enough that a walk which waits for its reader while keeping the pool's one thread hangs
        let num_dirs = 1000;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?;
        let added = runtime.block_on(async {
            timeout(
                Duration::from_secs(30),
                test::run_empty_local_repo_test_async(|repo| async move {
                    let root = repo.path.join("many");
                    for i in 0..num_dirs {
                        let file = root.join(i.to_string()).join("file.txt");
                        util::fs::write_to_path(file, i.to_string())?;
                    }
                    add(&repo, vec![root]).await?;
                    let status = repositories::status(&repo).await?;
                    assert_eq!(status.staged_files.len(), num_dirs);
                    Ok(())
                }),
            )
            .await
        });
        // A hung add leaves tasks waiting on the pool's one thread, which would block the drop
        runtime.shutdown_background();
        added.expect("the add should finish with one blocking thread")
    }

    #[tokio::test]
    async fn test_add_respects_oxenignore() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let ignored_file = "ignored.txt";
            let normal_file = "normal.txt";

            let ignored_path = repo.path.join(ignored_file);
            let normal_path = repo.path.join(normal_file);

            test::write_txt_file_to_path(&ignored_path, "This should be ignored")?;
            test::write_txt_file_to_path(&normal_path, "This should be added")?;

            // Create .oxenignore file with the ignored file pattern
            let oxenignore_path = repo.path.join(".oxenignore");
            test::write_txt_file_to_path(&oxenignore_path, ignored_file)?;

            add(&repo, vec![Path::new(&repo.path)]).await?;

            let status = repositories::status(&repo).await?;

            // The normal file should be staged
            assert!(
                status
                    .staged_files
                    .iter()
                    .any(|path| path.0.ends_with(normal_file))
            );

            // The ignored file should not be staged
            assert!(
                !status
                    .staged_files
                    .iter()
                    .any(|path| path.0.ends_with(ignored_file))
            );

            // The oxenignore file itself should be staged
            assert!(
                status
                    .staged_files
                    .iter()
                    .any(|path| path.0.ends_with(".oxenignore"))
            );

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_add_dot_on_committed_repo() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let dir1 = repo.path.join("dir1");
            let dir2 = repo.path.join("dir2");
            std::fs::create_dir_all(&dir1)?;
            std::fs::create_dir_all(&dir2)?;

            let file1_1 = dir1.join("file1_1.txt");
            let file1_2 = dir1.join("file1_2.txt");
            let file2_1 = dir2.join("file2_1.txt");
            let file_root = repo.path.join("file_root.txt");

            test::write_txt_file_to_path(&file1_1, "dir1/file1_1")?;
            test::write_txt_file_to_path(&file1_2, "dir1/file1_2")?;
            test::write_txt_file_to_path(&file2_1, "dir2/file2_1")?;
            test::write_txt_file_to_path(&file_root, "file_root")?;

            add(&repo, vec![&repo.path]).await?;

            repositories::commits::commit(&repo, "Initial commit with multiple files and dirs")?;

            add(&repo, vec![&repo.path]).await?;

            let status = repositories::status(&repo).await;
            assert!(status.is_ok());
            let status = status.unwrap();

            assert!(status.staged_files.is_empty(), "No files should be staged");
            assert!(
                status.staged_dirs.is_empty(),
                "No directories should be staged"
            );
            assert!(
                status.untracked_files.is_empty(),
                "No files should be untracked"
            );
            assert!(
                status.untracked_dirs.is_empty(),
                "No directories should be untracked"
            );
            assert!(
                status.modified_files.is_empty(),
                "No files should be modified"
            );
            assert!(
                status.removed_files.is_empty(),
                "No files should be removed"
            );

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_add_respects_dir_ignore_patterns() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let dir_to_ignore = "ignored_dir";
            let normal_dir = "normal_dir";

            let ignored_dir_path = repo.path.join(dir_to_ignore);
            let normal_dir_path = repo.path.join(normal_dir);

            std::fs::create_dir(&ignored_dir_path)?;
            std::fs::create_dir(&normal_dir_path)?;

            // Add files to both directories
            test::write_txt_file_to_path(
                ignored_dir_path.join("file1.txt"),
                "This should be ignored",
            )?;
            test::write_txt_file_to_path(
                ignored_dir_path.join("file2.txt"),
                "This should also be ignored",
            )?;
            test::write_txt_file_to_path(
                normal_dir_path.join("file1.txt"),
                "This should be added",
            )?;
            test::write_txt_file_to_path(
                normal_dir_path.join("file2.txt"),
                "This should also be added",
            )?;

            let oxenignore_path = repo.path.join(".oxenignore");
            test::write_txt_file_to_path(&oxenignore_path, format!("{dir_to_ignore}/"))?;

            add(&repo, vec![Path::new(&repo.path)]).await?;

            let status = repositories::status(&repo).await?;

            // Files in normal_dir should be staged
            assert!(
                status
                    .staged_files
                    .iter()
                    .any(|path| path.0.ends_with(format!("{normal_dir}/file1.txt")))
            );
            assert!(
                status
                    .staged_files
                    .iter()
                    .any(|path| path.0.ends_with(format!("{normal_dir}/file2.txt")))
            );

            // Files in ignored_dir should not be staged
            assert!(
                !status
                    .staged_files
                    .iter()
                    .any(|path| path.0.ends_with(format!("{dir_to_ignore}/file1.txt")))
            );
            assert!(
                !status
                    .staged_files
                    .iter()
                    .any(|path| path.0.ends_with(format!("{dir_to_ignore}/file2.txt")))
            );

            // The oxenignore file itself should be staged
            assert!(
                status
                    .staged_files
                    .iter()
                    .any(|path| path.0.ends_with(".oxenignore"))
            );

            Ok(())
        })
        .await
    }
}
