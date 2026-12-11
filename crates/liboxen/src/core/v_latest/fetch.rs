use futures::future;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::task::JoinHandle;

use crate::api::client::versions::{self, BatchDestination};
use crate::constants::{OXEN_HIDDEN_DIR, stream_segment_size};
use crate::core::refs::with_ref_manager;
use crate::core::v_latest::commits;
use crate::error::OxenError;
use crate::model::merkle_tree::node::{EMerkleTreeNode, MerkleTreeNode};
use crate::model::{Branch, Commit, CommitEntry, MerkleHash};
use crate::model::{LocalRepository, RemoteBranch, RemoteRepository};
use crate::repositories;
use crate::storage::VersionStore;
use crate::tasks;
use crate::util::concurrency;
use crate::{api, util};

use crate::core::progress::pull_progress::PullProgress;
use crate::opts::fetch_opts::FetchOpts;

#[tracing::instrument(
    skip_all,
    fields(oxen.repository_path = %repo.path.display(), oxen.branch_name = %fetch_opts.branch)
)]
pub async fn fetch_remote_branch(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    fetch_opts: &FetchOpts,
) -> Result<Branch, OxenError> {
    log::debug!("fetching remote branch with opts {fetch_opts:?}");

    // Start the timer
    let start = std::time::Instant::now();

    // Keep track of how many bytes we have downloaded
    let pull_progress = Arc::new(PullProgress::new());
    pull_progress.set_message(format!("Fetching remote branch {}", fetch_opts.branch));

    // Find the head commit on the remote branch
    let Some(remote_branch) =
        api::client::branches::get_by_name(remote_repo, &fetch_opts.branch).await?
    else {
        return Err(OxenError::remote_branch_not_found(&fetch_opts.branch));
    };

    // We may not have a head commit if the repo is empty (initial clone)
    if let Some(head_commit) = repositories::commits::head_commit_maybe(repo)? {
        log::debug!("Head commit: {head_commit}");
        log::debug!("Remote branch commit: {}", remote_branch.commit_id);
        if head_commit.id == remote_branch.commit_id {
            if !fetch_opts.missing_files && !fetch_opts.all {
                // Already up to date, nothing to do
                println!("Repository is up to date.");
                with_ref_manager(repo, |manager| {
                    manager.set_branch_commit_id(&remote_branch.name, &remote_branch.commit_id)
                })?;
                return Ok(remote_branch);
            }

            if fetch_opts.all {
                fetch_full_tree_and_hashes(repo, remote_repo, &remote_branch, &pull_progress)
                    .await?;
            }
            // missing_files: skip tree sync (trees are already local), fall through to entry scan
        } else if fetch_opts.all {
            fetch_full_tree_and_hashes(repo, remote_repo, &remote_branch, &pull_progress).await?;
        } else {
            let base = fetch_base(repo, remote_repo, &fetch_opts.branch, head_commit).await?;
            // Download the nodes from the commits between the base and the remote head
            sync_from_head(
                repo,
                remote_repo,
                fetch_opts,
                &remote_branch,
                base.as_ref(),
                &pull_progress,
            )
            .await?;
        }
    } else {
        // If there is no head commit, we are fetching all commits from the remote branch commit
        log::debug!(
            "Fetching all commits from remote branch {}",
            remote_branch.commit_id
        );
        if fetch_opts.all {
            fetch_full_tree_and_hashes(repo, remote_repo, &remote_branch, &pull_progress).await?;
        } else {
            sync_tree_from_commit(
                repo,
                remote_repo,
                &remote_branch.commit_id,
                fetch_opts,
                &pull_progress,
            )
            .await?;
        }
    }

    // Early exit for remote repo
    if repo.is_remote_mode() {
        // Write the new branch commit id to the local repo
        if fetch_opts.should_update_branch_head {
            repositories::branches::update(repo, &fetch_opts.branch, &remote_branch.commit_id)?;
        }
        return Ok(remote_branch);
    }

    // Scan for missing commits. `collect_missing_entries` walks the target commit's
    // merkle tree but prunes any subtree whose root-hash matches one we already have
    // from HEAD's tree (its `shared_hashes` set is seeded from HEAD), so it only
    // descends into the parts of the tree that actually changed between HEAD and the
    // target. `get_missing_entries_for_pull` then stats each remaining entry's blob
    // and only re-downloads the ones that aren't already in the local version store.
    // Cost is proportional to the HEAD-target diff, not repo size.
    let commits: HashSet<Commit> = if fetch_opts.all {
        repositories::commits::list_from(repo, &remote_branch.commit_id)?
            .into_iter()
            .collect()
    } else {
        let hash = remote_branch.commit_id.parse()?;
        let commit_node = repositories::tree::get_node_by_id(repo, &hash)?
            .ok_or_else(|| OxenError::basic_str("Commit node not found"))?;
        HashSet::from([commit_node.commit()?.to_commit()])
    };

    log::debug!("Fetch got {} commits", commits.len());

    let mut total_bytes = 0;
    let missing_entries = collect_missing_entries(
        repo,
        &commits,
        &fetch_opts.subtree_paths,
        &fetch_opts.depth,
        fetch_opts.missing_files,
        &mut total_bytes,
    )?;
    log::debug!(
        "Fetch got {} potentially missing entries",
        missing_entries.len()
    );
    let missing_entries: Vec<CommitEntry> = missing_entries.into_iter().collect();
    pull_progress.finish();
    let pull_progress = Arc::new(PullProgress::new_with_totals(
        missing_entries.len() as u64,
        total_bytes,
    ));
    let missing =
        pull_entries_to_versions_dir(repo, remote_repo, &missing_entries, &pull_progress).await?;
    fail_on_missing_version_files(missing)?;

    // If we fetched the data, we're no longer shallow
    repo.write_is_shallow(false)?;

    // Write the new branch commit id to the local repo
    if fetch_opts.should_update_branch_head {
        repositories::branches::update(repo, &fetch_opts.branch, &remote_branch.commit_id)?;
    }

    pull_progress.finish();
    let duration = std::time::Duration::from_millis(start.elapsed().as_millis() as u64);

    println!(
        "🐂 oxen downloaded {} ({} files) in {}",
        bytesize::ByteSize::b(pull_progress.get_num_bytes()),
        pull_progress.get_num_files(),
        humantime::format_duration(duration)
    );

    Ok(remote_branch)
}

/// The commit to download branch `branch_name`'s new commits from, or `None` when the server has
/// neither HEAD nor the local branch's commit. The server sends the commits the remote branch has
/// that the base can't reach, so the base that reaches more of them downloads less, and with no
/// base it sends the remote branch's whole history.
///
/// HEAD, when the local branch's commit is in HEAD's history, since HEAD then reaches everything
/// that commit does. Otherwise the local branch's own commit: a branch that went its own way from
/// HEAD shares more of its history with the remote branch. Either one gives way to the other when
/// the server doesn't have it, as for a HEAD not yet pushed.
pub(crate) async fn fetch_base(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    branch_name: &str,
    head_commit: Commit,
) -> Result<Option<Commit>, OxenError> {
    let branch_commit = match repositories::branches::get_commit_id(repo, branch_name)? {
        Some(id) if id != head_commit.id => repositories::commits::get_by_id(repo, &id)?,
        _ => None,
    };
    let candidates = match branch_commit {
        None => vec![head_commit],
        Some(branch_commit) => {
            let (repo, head, branch_id) =
                (repo.clone(), head_commit.clone(), branch_commit.id.clone());
            // Walks HEAD's history, so it runs off the async workers.
            let covered =
                tasks::spawn_blocking(move || commits::is_ancestor(&repo, &branch_id, &head))
                    .await??;
            if covered {
                vec![head_commit, branch_commit]
            } else {
                vec![branch_commit, head_commit]
            }
        }
    };
    for candidate in candidates {
        if api::client::tree::has_node(remote_repo, candidate.id.parse()?).await? {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

#[tracing::instrument(
    skip_all,
    fields(
        oxen.repository_path = %repo.path.display(),
        oxen.branch_name = %branch.name,
        oxen.base_commit_id = ?base.map(|commit| &commit.id),
    )
)]
async fn sync_from_head(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    fetch_opts: &FetchOpts,
    branch: &Branch,
    base: Option<&Commit>,
    pull_progress: &Arc<PullProgress>,
) -> Result<(), OxenError> {
    let repo_hidden_dir = util::fs::oxen_hidden_dir(&repo.path);
    log::debug!("sync_from_head branch: {branch}");

    if let Some(base) = base {
        log::debug!("sync_from_head base: {base}");
        pull_progress.set_message(format!(
            "Downloading commits from {} to {}",
            base.id, branch.commit_id
        ));
        api::client::tree::download_trees_between(
            repo,
            remote_repo,
            &base.id,
            &branch.commit_id,
            fetch_opts,
        )
        .await?;
        api::client::commits::download_base_head_dir_hashes(
            remote_repo,
            &base.id,
            &branch.commit_id,
            &repo_hidden_dir,
        )
        .await?;
    } else {
        // The server has no commit to start from, so it sends the remote branch's whole history.
        // TODO: This logic doesn't seem correct. Revisit this.
        sync_tree_from_commit(
            repo,
            remote_repo,
            &branch.commit_id,
            fetch_opts,
            pull_progress,
        )
        .await?;
    }
    Ok(())
}

// Sync all the commits from the commit (and their parents)
#[tracing::instrument(skip_all, fields(oxen.repository_path = %repo.path.display()))]
async fn sync_tree_from_commit(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    commit_id: impl AsRef<str>,
    fetch_opts: &FetchOpts,
    pull_progress: &Arc<PullProgress>,
) -> Result<(), OxenError> {
    let repo_hidden_dir = util::fs::oxen_hidden_dir(&repo.path);

    pull_progress.set_message(format!("Downloading commits from {}", commit_id.as_ref()));
    api::client::tree::download_trees_from(repo, remote_repo, &commit_id.as_ref(), fetch_opts)
        .await?;
    api::client::commits::download_dir_hashes_from_commit(
        remote_repo,
        commit_id.as_ref(),
        &repo_hidden_dir,
    )
    .await?;
    Ok(())
}

fn collect_missing_entries(
    repo: &LocalRepository,
    commits: &HashSet<Commit>,
    subtree_paths: &Option<Vec<PathBuf>>,
    depth: &Option<i32>,
    skip_shared_hashes: bool,
    total_bytes: &mut u64,
) -> Result<HashSet<CommitEntry>, OxenError> {
    let mut missing_entries = HashSet::new();

    // When skip_shared_hashes is true (e.g. --missing-files), start with an empty set
    // so all entries in the commit tree are considered candidates for download.
    let mut shared_hashes = if skip_shared_hashes {
        HashSet::new()
    } else if let Some(head_commit) = repositories::commits::head_commit_maybe(repo)? {
        let mut starting_node_hashes = HashSet::new();
        repositories::tree::populate_starting_hashes(
            repo,
            &head_commit,
            &None,
            &None,
            &mut starting_node_hashes,
        )?;
        starting_node_hashes
    } else {
        HashSet::new()
    };

    let mut file_hashes_seen = HashSet::new();

    for commit in commits {
        if let Some(subtree_paths) = subtree_paths {
            log::debug!(
                "collect_missing_entries for {subtree_paths:?} subtree paths and depth {depth:?}"
            );
            for subtree_path in subtree_paths {
                let mut unique_hashes = HashSet::new();
                let Some(tree) = repositories::tree::get_subtree_by_depth_with_unique_children(
                    repo,
                    commit,
                    subtree_path,
                    Some(&shared_hashes),
                    Some(&mut unique_hashes),
                    None,
                    depth.unwrap_or(-1),
                )?
                else {
                    log::warn!("get_subtree_by_depth returned None for path: {subtree_path:?}");
                    continue;
                };

                shared_hashes.extend(unique_hashes);

                collect_missing_entries_for_subtree(
                    &tree,
                    subtree_path,
                    &mut missing_entries,
                    &mut file_hashes_seen,
                    total_bytes,
                )?;
            }
        } else {
            let mut unique_hashes = HashSet::new();
            let Some(tree) = repositories::tree::get_subtree_by_depth_with_unique_children(
                repo,
                commit,
                PathBuf::from("."),
                Some(&shared_hashes),
                Some(&mut unique_hashes),
                None,
                depth.unwrap_or(-1),
            )?
            else {
                log::warn!("get_subtree_by_depth returned None for commit: {commit:?}");
                continue;
            };

            shared_hashes.extend(unique_hashes);

            collect_missing_entries_for_subtree(
                &tree,
                Path::new(""),
                &mut missing_entries,
                &mut file_hashes_seen,
                total_bytes,
            )?;
        }
    }
    Ok(missing_entries)
}

fn collect_missing_entries_for_subtree(
    node: &MerkleTreeNode,
    current_path: &Path,
    missing_entries: &mut HashSet<CommitEntry>,
    file_hashes_seen: &mut HashSet<MerkleHash>,
    total_bytes: &mut u64,
) -> Result<(), OxenError> {
    use crate::model::MerkleTreeNodeType;

    match node.node.node_type() {
        MerkleTreeNodeType::File | MerkleTreeNodeType::FileChunk => {
            let file_hash = *node.node.hash();
            if file_hashes_seen.insert(file_hash) {
                let mut commit_entry = CommitEntry::from_node(&node.node);
                commit_entry.path = current_path.join(&commit_entry.path);
                *total_bytes += commit_entry.num_bytes;
                missing_entries.insert(commit_entry);
            }
        }
        MerkleTreeNodeType::Dir => {
            let dir_path = if let EMerkleTreeNode::Directory(dir_node) = &node.node {
                let name = dir_node.name();
                if name.is_empty() {
                    current_path.to_path_buf()
                } else {
                    current_path.join(name)
                }
            } else {
                current_path.to_path_buf()
            };
            for child in &node.children {
                collect_missing_entries_for_subtree(
                    child,
                    &dir_path,
                    missing_entries,
                    file_hashes_seen,
                    total_bytes,
                )?;
            }
        }
        // Commits and VNodes don't change the path
        MerkleTreeNodeType::Commit | MerkleTreeNodeType::VNode => {
            for child in &node.children {
                collect_missing_entries_for_subtree(
                    child,
                    current_path,
                    missing_entries,
                    file_hashes_seen,
                    total_bytes,
                )?;
            }
        }
    }
    Ok(())
}

pub async fn fetch_tree_and_hashes_for_commit_id(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    commit_id: &str,
) -> Result<(), OxenError> {
    let repo_hidden_dir = repo.path.join(OXEN_HIDDEN_DIR);
    api::client::commits::download_dir_hashes_db_to_path(remote_repo, commit_id, &repo_hidden_dir)
        .await?;

    let hash = commit_id.parse()?;
    api::client::tree::download_tree_from(repo, remote_repo, &hash).await?;

    api::client::commits::download_dir_hashes_from_commit(remote_repo, commit_id, &repo_hidden_dir)
        .await?;

    Ok(())
}

#[tracing::instrument(
    skip_all,
    fields(oxen.repository_path = %repo.path.display(), oxen.branch_name = %remote_branch.name)
)]
pub async fn fetch_full_tree_and_hashes(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    remote_branch: &Branch,
    pull_progress: &Arc<PullProgress>,
) -> Result<(), OxenError> {
    // Download the latest merkle tree
    // Must do this before downloading the commit node
    // because the commit node references the merkle tree
    let repo_hidden_dir = repo.path.join(OXEN_HIDDEN_DIR);
    api::client::commits::download_dir_hashes_db_to_path(
        remote_repo,
        &remote_branch.commit_id,
        &repo_hidden_dir,
    )
    .await?;

    pull_progress.set_message(format!(
        "Downloading all commits from {}",
        remote_branch.commit_id
    ));
    // Download the latest merkle tree
    // let hash = MerkleHash::from_str(&remote_branch.commit_id)?;
    api::client::tree::download_tree(repo, remote_repo).await?;
    // let commit_node = CommitMerkleTree::read_node(repo, &hash, true)?.unwrap();

    // Download the commit history
    // Check what our HEAD commit is locally
    if let Some(head_commit) = repositories::commits::head_commit_maybe(repo)? {
        // Remote is not guaranteed to have our head commit
        // If it doesn't, we will download all commit dir hashes from the remote branch commit
        if api::client::tree::has_node(remote_repo, head_commit.id.parse()?).await? {
            // Download the dir_hashes between the head commit and the remote branch commit
            let base_commit_id = head_commit.id;
            let head_commit_id = &remote_branch.commit_id;

            api::client::commits::download_base_head_dir_hashes(
                remote_repo,
                &base_commit_id,
                head_commit_id,
                &repo_hidden_dir,
            )
            .await?;
        } else {
            // Download the dir hashes from the remote branch commit
            api::client::commits::download_dir_hashes_from_commit(
                remote_repo,
                &remote_branch.commit_id,
                &repo_hidden_dir,
            )
            .await?;
        }
    } else {
        // Download the dir hashes from the remote branch commit
        api::client::commits::download_dir_hashes_from_commit(
            remote_repo,
            &remote_branch.commit_id,
            &repo_hidden_dir,
        )
        .await?;
    };
    Ok(())
}

/// Fetch missing entries for a commit
/// If there is no remote, or we can't find the remote, this will *not* error
pub async fn maybe_fetch_missing_entries(
    repo: &LocalRepository,
    commit: &Commit,
) -> Result<(), OxenError> {
    // If we don't have a remote, there are no missing entries, so return
    let rb = RemoteBranch::default();
    let remote = repo.get_remote(&rb.remote);
    let Some(remote) = remote else {
        log::debug!("No remote, no missing entries to fetch");
        return Ok(());
    };

    let Some(commit_merkle_tree) = repositories::tree::get_root_with_children(repo, commit)? else {
        log::warn!("get_root_with_children returned None for commit: {commit:?}");
        return Ok(());
    };

    let remote_repo = match api::client::repositories::get_by_remote(&remote).await {
        Ok(repo) => repo,
        Err(OxenError::RemoteRepoNotFound { .. }) => {
            log::debug!("No remote repo found, skipping fetch");
            return Ok(());
        }
        Err(err) => {
            log::warn!("Error getting remote repo: {err}");
            return Ok(());
        }
    };

    // TODO: what should we print here? If there is nothing to pull, we
    // shouldn't show the PullProgress
    log::debug!("Fetching missing entries for commit {commit}");

    // Keep track of how many bytes we have downloaded
    let pull_progress = Arc::new(PullProgress::new());

    // Recursively download the entries
    let directory = PathBuf::from("");
    let missing = r_download_entries(
        repo,
        &remote_repo,
        &commit_merkle_tree,
        &directory,
        &pull_progress,
    )
    .await?;

    fail_on_missing_version_files(missing)
}

/// Download the files under `node` that `repo` lacks, and return those the server has no version
/// file for.
async fn r_download_entries(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    node: &MerkleTreeNode,
    directory: &Path,
    pull_progress: &Arc<PullProgress>,
) -> Result<Vec<(String, PathBuf)>, OxenError> {
    let mut missing = Vec::new();
    log::debug!(
        "fetch r_download_entries ({}) {:?} {:?}",
        node.children.len(),
        node.hash,
        node.node
    );
    for child in &node.children {
        let mut new_directory = directory.to_path_buf();
        if let EMerkleTreeNode::Directory(dir_node) = &child.node {
            new_directory.push(dir_node.name());
        }

        if child.has_children() {
            missing.extend(
                Box::pin(r_download_entries(
                    repo,
                    remote_repo,
                    child,
                    &new_directory,
                    pull_progress,
                ))
                .await?,
            );
        }
    }

    if let EMerkleTreeNode::VNode(_) = &node.node {
        // Figure out which entries need to be downloaded
        let mut missing_entries: Vec<CommitEntry> = vec![];
        let missing_hashes = repositories::tree::list_missing_file_hashes(repo, &node.hash).await?;

        for child in &node.children {
            if let EMerkleTreeNode::File(file_node) = &child.node {
                if !missing_hashes.contains(&child.hash) {
                    continue;
                }

                missing_entries.push(CommitEntry {
                    commit_id: file_node.last_commit_id().to_string(),
                    path: directory.join(file_node.name()),
                    hash: child.hash.to_string(),
                    num_bytes: file_node.num_bytes(),
                    last_modified_seconds: file_node.last_modified_seconds(),
                    last_modified_nanoseconds: file_node.last_modified_nanoseconds(),
                });
            }
        }

        missing.extend(
            pull_entries_to_versions_dir(repo, remote_repo, &missing_entries, pull_progress)
                .await?,
        );
    }

    Ok(missing)
}

/// Pull `entries` from the remote repository into the version store, and return the `(hash, path)`
/// pairs of those the server has no version file for.
#[tracing::instrument(
    skip_all,
    fields(oxen.repository_path = %repo.path.display(), oxen.entry_count = entries.len())
)]
pub async fn pull_entries_to_versions_dir(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    entries: &[CommitEntry],
    progress_bar: &Arc<PullProgress>,
) -> Result<Vec<(String, PathBuf)>, OxenError> {
    log::debug!("entries.len() {}", entries.len());
    if entries.is_empty() {
        return Ok(Vec::new());
    }

    let version_store = repo.version_store();
    let missing_entries = get_missing_entries_for_pull(&version_store, entries).await?;
    log::debug!("Pulling {} missing entries", missing_entries.len());

    if missing_entries.is_empty() {
        return Ok(Vec::new());
    }

    // Some files may be much larger than others....so we can't just download them within a single body
    // Hence we chunk and send the big ones, and bundle and download the small ones

    let segment_size = stream_segment_size();

    // For files at-or-below the streamed-transfer segment size, group them, zip them up, and
    // transfer them as one batch.
    let smaller_entries: Vec<CommitEntry> = missing_entries
        .iter()
        .filter(|e| e.num_bytes <= segment_size)
        .map(|e| e.to_owned())
        .collect();

    // For files above the streamed-transfer segment size, split them into segments and download
    // them in parallel.
    let larger_entries: Vec<CommitEntry> = missing_entries
        .iter()
        .filter(|e| e.num_bytes > segment_size)
        .map(|e| e.to_owned())
        .collect();

    let large_entries_sync = pull_large_entries(repo, remote_repo, larger_entries, progress_bar);

    let small_entries_sync = pull_small_entries(repo, remote_repo, smaller_entries, progress_bar);

    let missing = match tokio::join!(large_entries_sync, small_entries_sync) {
        (Ok(()), Ok(missing)) => {
            log::debug!("Successfully synced entries!");
            missing
        }
        (Err(err), Ok(_)) | (Ok(()), Err(err)) => return Err(err),
        (Err(large_err), Err(small_err)) => {
            log::error!("Large entries sync also failed: {large_err}");
            return Err(small_err);
        }
    };

    Ok(missing)
}

async fn pull_large_entries(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    entries: Vec<CommitEntry>,
    progress_bar: &Arc<PullProgress>,
) -> Result<(), OxenError> {
    if entries.is_empty() {
        return Ok(());
    }
    // Pull the large entries in parallel
    type PieceOfWork = (LocalRepository, RemoteRepository, CommitEntry);
    type TaskQueue = deadqueue::limited::Queue<PieceOfWork>;

    log::debug!("Chunking and sending {} larger files", entries.len());
    let entries: Vec<PieceOfWork> = entries
        .iter()
        .map(|e| (repo.to_owned(), remote_repo.to_owned(), e.to_owned()))
        .collect();

    let queue = Arc::new(TaskQueue::new(entries.len()));
    for entry in entries.iter() {
        queue.try_push(entry.to_owned()).unwrap();
    }

    let worker_count = concurrency::num_threads_for_items(entries.len());
    log::debug!(
        "worker_count {} entries len {}",
        worker_count,
        entries.len()
    );
    let mut handles = vec![];

    for worker in 0..worker_count {
        let queue = queue.clone();
        let progress_bar = Arc::clone(progress_bar);
        let handle: tokio::task::JoinHandle<Result<(), OxenError>> = tasks::spawn(async move {
            loop {
                let Some((repo, remote_repo, commit_entry)) = queue.try_pop() else {
                    // reached end of queue
                    break;
                };
                log::debug!("worker[{worker}] processing task...");

                // Chunk and individual files
                let remote_path = &commit_entry.path;

                // Download to the tmp path, then copy over to the entries dir
                api::client::entries::pull_large_entry(
                    &repo,
                    &remote_repo,
                    remote_path,
                    &commit_entry,
                )
                .await?;

                log::debug!("Pulled large entry {remote_path:?} to versions dir");
                progress_bar.add_bytes(commit_entry.num_bytes);
                progress_bar.add_files(1);
            }
            Ok(())
        });
        handles.push(handle);
    }
    let join_results = future::join_all(handles).await;
    for res in join_results {
        match res {
            Err(e) => return Err(OxenError::basic_str(format!("worker task panicked: {e}"))),
            Ok(Err(e)) => return Err(e),
            Ok(Ok(())) => {}
        }
    }

    log::debug!("All large file tasks done. :-)");

    Ok(())
}

async fn pull_small_entries(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    entries: Vec<CommitEntry>,
    progress_bar: &Arc<PullProgress>,
) -> Result<Vec<(String, PathBuf)>, OxenError> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }

    let total_size = repositories::entries::compute_entries_size(&entries)?;

    // Never zero: `chunk_size` below divides by `num_chunks`.
    let num_chunks = total_size.div_ceil(stream_segment_size()).max(1) as usize;

    let mut chunk_size = entries.len().div_ceil(num_chunks);
    if num_chunks > entries.len() {
        chunk_size = entries.len();
    }

    log::debug!(
        "pull_small_entries got {} missing content IDs",
        entries.len()
    );

    // Split into chunks, zip up, and post to server. We carry `(hash, path)` pairs through
    // the queue (rather than just hashes) so the bulk-download client can put the file paths
    // into its retry-exhausted error message — paths are far more recognizable to end users
    // than content hashes.
    type PieceOfWork = (RemoteRepository, Vec<(String, PathBuf)>, LocalRepository);
    type TaskQueue = deadqueue::limited::Queue<PieceOfWork>;

    log::debug!(
        "pull_small_entries creating {num_chunks} chunks from {total_size} bytes with size {chunk_size}"
    );

    let chunks: Vec<PieceOfWork> = entries
        .chunks(chunk_size)
        .map(|chunk| {
            let entries = chunk
                .iter()
                .map(|commit_entry| (commit_entry.hash.clone(), commit_entry.path.clone()))
                .collect();
            (remote_repo.to_owned(), entries, repo.to_owned())
        })
        .collect();

    let worker_count = concurrency::num_threads_for_items(entries.len());
    let queue = Arc::new(TaskQueue::new(chunks.len()));
    for chunk in chunks {
        queue.try_push(chunk).unwrap();
    }
    let mut handles = vec![];

    for worker in 0..worker_count {
        let queue = queue.clone();
        let progress_bar = Arc::clone(progress_bar);
        handles.push(tasks::spawn(async move {
            let mut missing = Vec::new();
            while let Some((remote_repo, chunk, local_repo)) = queue.try_pop() {
                log::debug!("worker[{worker}] processing task...");
                let destination = BatchDestination::VersionStore(local_repo.version_store());
                missing.extend(
                    download_batch_or_missing(&remote_repo, &chunk, &destination, &progress_bar)
                        .await?,
                );
            }
            Ok(missing)
        }));
    }
    let missing = join_batch_workers(handles).await?;

    log::debug!("All tasks done. :-)");

    Ok(missing)
}

/// Download `entries` into the working directory `dst`, and return the `(hash, path)` pairs of
/// those the server has no version file for.
pub async fn download_entries_to_working_dir(
    remote_repo: &RemoteRepository,
    entries: &[CommitEntry],
    dst: &Path,
    progress_bar: &Arc<PullProgress>,
) -> Result<Vec<(String, PathBuf)>, OxenError> {
    log::debug!(
        "download_entries_to_working_dir entries.len() {}",
        entries.len()
    );

    if entries.is_empty() {
        return Ok(Vec::new());
    }

    for entry in entries {
        util::fs::working_tree_path(dst, &entry.path)?;
    }

    let missing_entries = get_missing_entries_for_download(entries, dst);
    log::debug!("Pulling {} missing entries", missing_entries.len());

    if missing_entries.is_empty() {
        return Ok(Vec::new());
    }

    // Some files may be much larger than others....so we can't just download them within a single body
    // Hence we chunk and send the big ones, and bundle and download the small ones

    let segment_size = stream_segment_size();

    // For files at-or-below the streamed-transfer segment size, group them, zip them up, and
    // transfer them as one batch.
    let smaller_entries: Vec<CommitEntry> = missing_entries
        .iter()
        .filter(|e| e.num_bytes <= segment_size)
        .map(|e| e.to_owned())
        .collect();

    // For files above the streamed-transfer segment size, split them into segments and download
    // them in parallel.
    let larger_entries: Vec<CommitEntry> = missing_entries
        .iter()
        .filter(|e| e.num_bytes > segment_size)
        .map(|e| e.to_owned())
        .collect();

    let large_entries_sync =
        download_large_entries(remote_repo, larger_entries, &dst, progress_bar);
    log::info!("Downloaded large entries");
    let small_entries_sync =
        download_small_entries(remote_repo, smaller_entries, &dst, progress_bar);
    log::info!("Downloaded small entries");

    let missing = match tokio::join!(large_entries_sync, small_entries_sync) {
        (Ok(()), Ok(missing)) => {
            log::debug!("Successfully synced entries!");
            missing
        }
        (Err(err), Ok(_)) | (Ok(()), Err(err)) => return Err(err),
        (Err(large_err), Err(small_err)) => {
            log::error!("Large entries sync also failed: {large_err}");
            return Err(small_err);
        }
    };
    log::info!("Finished download_entries_to_working_dir");
    Ok(missing)
}

async fn download_large_entries(
    remote_repo: &RemoteRepository,
    entries: Vec<CommitEntry>,
    dst: impl AsRef<Path>,
    progress_bar: &Arc<PullProgress>,
) -> Result<(), OxenError> {
    if entries.is_empty() {
        return Ok(());
    }
    // Pull the large entries in parallel
    type PieceOfWork = (RemoteRepository, CommitEntry, PathBuf, PathBuf);
    type TaskQueue = deadqueue::limited::Queue<PieceOfWork>;

    log::debug!("Chunking and sending {} larger files", entries.len());
    let large_entry_paths = working_dir_paths_from_large_entries(&entries, dst.as_ref());
    let entries: Vec<PieceOfWork> = entries
        .iter()
        .zip(large_entry_paths.iter())
        .map(|(e, path)| {
            (
                remote_repo.to_owned(),
                e.to_owned(),
                dst.as_ref().to_owned(),
                path.to_owned(),
            )
        })
        .collect();

    let queue = Arc::new(TaskQueue::new(entries.len()));
    for entry in entries.iter() {
        queue.try_push(entry.to_owned()).unwrap();
    }

    let worker_count = concurrency::num_threads_for_items(entries.len());
    log::debug!(
        "worker_count {} entries len {}",
        worker_count,
        entries.len()
    );
    let mut handles = vec![];
    let tmp_dir = util::fs::oxen_hidden_dir(dst).join("tmp").join("pulled");
    log::debug!("Backing up pulls to tmp dir: {:?}", tmp_dir);
    for worker in 0..worker_count {
        let queue = queue.clone();
        let progress_bar = Arc::clone(progress_bar);
        let handle: tokio::task::JoinHandle<Result<(), OxenError>> = tasks::spawn(async move {
            while let Some((remote_repo, commit_entry, _dst, download_path)) = queue.try_pop() {
                log::debug!("worker[{worker}] processing task...");

                // Chunk and individual files
                let remote_path = &commit_entry.path;

                // Download to the tmp path, then copy over to the entries dir
                let expected_hash: crate::model::MerkleHash = commit_entry.hash.parse()?;
                api::client::entries::download_large_entry(
                    &remote_repo,
                    remote_path,
                    &download_path,
                    &commit_entry.commit_id,
                    commit_entry.num_bytes,
                    expected_hash,
                )
                .await?;

                progress_bar.add_bytes(commit_entry.num_bytes);
                progress_bar.add_files(1);
            }
            Ok(())
        });
        handles.push(handle);
    }
    let join_results = future::join_all(handles).await;
    for res in join_results {
        match res {
            Err(e) => return Err(OxenError::basic_str(format!("worker task panicked: {e}"))),
            Ok(Err(e)) => return Err(e),
            Ok(Ok(())) => {}
        }
    }

    log::debug!("All large file tasks done. :-)");

    Ok(())
}

async fn download_small_entries(
    remote_repo: &RemoteRepository,
    entries: Vec<CommitEntry>,
    dst: impl AsRef<Path>,
    progress_bar: &Arc<PullProgress>,
) -> Result<Vec<(String, PathBuf)>, OxenError> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }

    let total_size = repositories::entries::compute_entries_size(&entries)?;

    // Never zero: `chunk_size` below divides by `num_chunks`.
    let num_chunks = total_size.div_ceil(stream_segment_size()).max(1) as usize;

    let mut chunk_size = entries.len().div_ceil(num_chunks);
    if num_chunks > entries.len() {
        chunk_size = entries.len();
    }

    log::debug!(
        "download_small_entries got {} missing entries",
        entries.len()
    );

    // Split into chunks, zip up, and post to server
    type PieceOfWork = (RemoteRepository, Vec<(String, PathBuf)>, PathBuf);
    type TaskQueue = deadqueue::limited::Queue<PieceOfWork>;

    let chunks: Vec<PieceOfWork> = entries
        .chunks(chunk_size)
        .map(|chunk| {
            let mut content_ids: Vec<(String, PathBuf)> = vec![];
            for e in chunk {
                content_ids.push((e.hash.clone(), e.path.clone()));
            }
            (remote_repo.to_owned(), content_ids, dst.as_ref().to_owned())
        })
        .collect();

    let worker_count = concurrency::num_threads_for_items(entries.len());
    let queue = Arc::new(TaskQueue::new(chunks.len()));
    for chunk in chunks {
        queue.try_push(chunk).unwrap();
    }
    let mut handles = vec![];

    for worker in 0..worker_count {
        let queue = queue.clone();
        let progress_bar = Arc::clone(progress_bar);
        handles.push(tasks::spawn(async move {
            let mut missing = Vec::new();
            while let Some((remote_repo, chunk, path)) = queue.try_pop() {
                log::debug!("worker[{worker}] processing task...");
                let destination = BatchDestination::Directory(&path);
                missing.extend(
                    download_batch_or_missing(&remote_repo, &chunk, &destination, &progress_bar)
                        .await?,
                );
            }
            Ok(missing)
        }));
    }
    let missing = join_batch_workers(handles).await?;
    log::debug!("All tasks done. :-)");

    Ok(missing)
}

/// Download one batch into `destination`, adding what it stored to `progress_bar`, and return the
/// files the server has no version file for, so a worker can go on to its next batch.
async fn download_batch_or_missing(
    remote_repo: &RemoteRepository,
    batch: &[(String, PathBuf)],
    destination: &BatchDestination<'_>,
    progress_bar: &PullProgress,
) -> Result<Vec<(String, PathBuf)>, OxenError> {
    let downloaded = versions::download_batch(remote_repo, batch, destination).await?;
    progress_bar.add_bytes(downloaded.size);
    progress_bar.add_files((batch.len() - downloaded.missing.len()) as u64);
    Ok(downloaded.missing)
}

/// A batch download worker, which ends with the `(hash, path)` pairs of the files it found the
/// server has no version file for.
type BatchWorker = JoinHandle<Result<Vec<(String, PathBuf)>, OxenError>>;

/// Wait for every batch download worker, and fail with the first worker's error, or else return
/// every file the workers found the server has no version file for.
async fn join_batch_workers(
    workers: Vec<BatchWorker>,
) -> Result<Vec<(String, PathBuf)>, OxenError> {
    let mut missing = Vec::new();
    for joined in future::join_all(workers).await {
        match joined {
            Err(e) => return Err(OxenError::basic_str(format!("worker task panicked: {e}"))),
            Ok(Err(e)) => return Err(e),
            Ok(Ok(files)) => missing.extend(files),
        }
    }
    Ok(missing)
}

/// Fail with every file in `missing`, the `(hash, path)` pairs of files the server has no version
/// file for, if there are any.
pub(crate) fn fail_on_missing_version_files(
    missing: Vec<(String, PathBuf)>,
) -> Result<(), OxenError> {
    if missing.is_empty() {
        Ok(())
    } else {
        Err(OxenError::VersionFilesMissingOnServer { files: missing })
    }
}

fn get_missing_entries_for_download(entries: &[CommitEntry], dst: &Path) -> Vec<CommitEntry> {
    let mut missing_entries: Vec<CommitEntry> = vec![];
    for commit_entry in entries {
        let working_path = dst.join(&commit_entry.path);
        if !working_path.exists() {
            missing_entries.push(commit_entry.to_owned())
        }
    }
    missing_entries
}

async fn get_missing_entries_for_pull(
    version_store: &Arc<dyn VersionStore>,
    entries: &[CommitEntry],
) -> Result<Vec<CommitEntry>, OxenError> {
    let mut missing_entries: Vec<CommitEntry> = vec![];
    // TODO: parallelize for S3
    for commit_entry in entries {
        if !version_store.version_exists(&commit_entry.hash).await? {
            missing_entries.push(commit_entry.to_owned())
        }
    }

    Ok(missing_entries)
}

fn working_dir_paths_from_large_entries(entries: &[CommitEntry], dst: &Path) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = vec![];
    for commit_entry in entries.iter() {
        let working_path = dst.join(&commit_entry.path);
        paths.push(working_path);
    }
    paths
}

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::path::PathBuf;

    use super::join_batch_workers;
    use crate::tasks;

    #[tokio::test]
    async fn test_join_batch_workers_lists_every_workers_missing_files() {
        let first = vec![("aa".to_string(), PathBuf::from("a.txt"))];
        let second = vec![("bb".to_string(), PathBuf::from("b.txt"))];
        let workers = vec![
            tasks::spawn(ready(Ok(first.clone()))),
            tasks::spawn(ready(Ok(Vec::new()))),
            tasks::spawn(ready(Ok(second.clone()))),
        ];
        let missing = join_batch_workers(workers).await.expect("no worker failed");
        assert_eq!(
            missing,
            [first, second].concat(),
            "the workers' missing files are returned together"
        );
    }
}
