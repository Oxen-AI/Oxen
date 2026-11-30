use futures::prelude::*;
use reqwest::StatusCode;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Mutex;

use crate::constants::DEFAULT_REMOTE_NAME;
use crate::constants::stream_segment_size;
use crate::core::progress::observer::{ProgressObserver, ProgressReporter};
use crate::core::progress::push_progress::PushProgress;
use crate::core::progress::sync_progress::SyncProgressUpdate;
use crate::error::OxenError;
use crate::model::merkle_tree::node::MerkleTreeNode;
use crate::model::{
    Branch, Commit, CommitEntry, LocalRepository, MerkleHash, MerkleTreeNodeType, RemoteRepository,
};
use crate::tasks;

use crate::opts::PushOpts;
use crate::storage::VersionLocation;
use crate::util::concurrency;
use crate::{api, repositories};

pub async fn push(repo: &LocalRepository) -> Result<Branch, OxenError> {
    let Some(current_branch) = repositories::branches::current_branch(repo)? else {
        log::debug!("Push, no current branch found");
        return Err(OxenError::must_be_on_valid_branch());
    };
    let opts = PushOpts {
        remote: DEFAULT_REMOTE_NAME.to_string(),
        branch: current_branch.name,
        ..Default::default()
    };
    push_remote_branch(repo, &opts, None).await
}

/// Push `opts.branch` to the remote `opts.remote`, telling `progress` how many files and bytes it
/// has uploaded as it uploads them, as [`ProgressObserver`] and [`SyncProgressUpdate`] lay out.
///
/// The push returns only after the observer has returned from the last update, whether or not the
/// push succeeded. A push dropped partway keeps calling it until the uploads it started have
/// stopped. A push with nothing to upload, or with `missing_files` or `revalidate` set, never calls
/// it.
pub async fn push_remote_branch(
    repo: &LocalRepository,
    opts: &PushOpts,
    progress: Option<ProgressObserver<SyncProgressUpdate>>,
) -> Result<Branch, OxenError> {
    ProgressObserver::observe_while(progress, |reporter| push_branch(repo, opts, reporter)).await
}

async fn push_branch(
    repo: &LocalRepository,
    opts: &PushOpts,
    reporter: ProgressReporter<SyncProgressUpdate>,
) -> Result<Branch, OxenError> {
    // start a timer
    let start = std::time::Instant::now();

    let local_branch = repositories::branches::get_by_name(repo, &opts.branch)?;

    println!(
        "🐂 oxen push {} {} -> {}",
        opts.remote, local_branch.name, local_branch.commit_id
    );

    let remote = repo
        .get_remote(&opts.remote)
        .ok_or_else(|| OxenError::RemoteNotSet(opts.remote.to_string()))?;

    let remote_repo = api::client::repositories::get_by_remote(&remote).await?;

    push_local_branch_to_remote_repo(repo, &remote_repo, &local_branch, opts, reporter).await?;
    let duration = std::time::Duration::from_millis(start.elapsed().as_millis() as u64);
    println!(
        "🐂 push complete 🎉 took {}",
        humantime::format_duration(duration)
    );
    Ok(local_branch)
}

async fn push_local_branch_to_remote_repo(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    local_branch: &Branch,
    opts: &PushOpts,
    reporter: ProgressReporter<SyncProgressUpdate>,
) -> Result<(), OxenError> {
    // Get the commit from the branch
    let Some(commit) = repositories::commits::get_by_id(repo, &local_branch.commit_id)? else {
        return Err(OxenError::RevisionNotFound(
            local_branch.commit_id.clone().into(),
        ));
    };

    // Notify the server that we are starting a push
    api::client::repositories::pre_push(remote_repo, local_branch, &commit.id).await?;

    // Check if the remote branch exists, and either push to it or create a new one
    match api::client::branches::get_by_name(remote_repo, &local_branch.name).await? {
        Some(remote_branch) => {
            push_to_existing_branch(repo, &commit, remote_repo, &remote_branch, opts, reporter)
                .await?
        }
        None => {
            push_to_new_branch(repo, remote_repo, local_branch, &commit, opts, reporter).await?
        }
    }

    // Notify the server that we are done pushing
    api::client::repositories::post_push(remote_repo, local_branch, &commit.id).await?;

    Ok(())
}

async fn push_to_new_branch(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    branch: &Branch,
    commit: &Commit,
    opts: &PushOpts,
    reporter: ProgressReporter<SyncProgressUpdate>,
) -> Result<(), OxenError> {
    // We need to find all the commits that need to be pushed
    let history = repositories::commits::list_from(repo, &commit.id)?;

    // Find the latest remote commit to use as a base for filtering out existing nodes
    let latest_remote_commit = find_latest_remote_commit(repo, remote_repo).await?;

    // Push the commits
    push_commits(
        repo,
        remote_repo,
        latest_remote_commit,
        commit,
        history,
        opts,
        reporter,
    )
    .await?;

    // Create the remote branch from the commit
    api::client::branches::create_from_commit(remote_repo, &branch.name, commit).await?;

    Ok(())
}

pub(crate) async fn push_to_existing_branch(
    repo: &LocalRepository,
    commit: &Commit,
    remote_repo: &RemoteRepository,
    remote_branch: &Branch,
    opts: &PushOpts,
    reporter: ProgressReporter<SyncProgressUpdate>,
) -> Result<(), OxenError> {
    // Check if the latest commit on the remote is the same as the local branch
    if remote_branch.commit_id == commit.id && !opts.missing_files && !opts.revalidate {
        println!("Everything is up to date");
        return Ok(());
    }

    match repositories::commits::list_from(repo, &commit.id) {
        Ok(commits) => {
            let is_ahead = commits.iter().any(|c| c.id == remote_branch.commit_id);

            if is_ahead {
                // Fast-forward: push only the new commits
                let latest_remote_commit =
                    repositories::commits::get_by_id(repo, &remote_branch.commit_id)?.ok_or_else(
                        || OxenError::RevisionNotFound(remote_branch.commit_id.clone().into()),
                    )?;

                let mut commits =
                    repositories::commits::list_between(repo, &latest_remote_commit, commit)?;
                commits.reverse();

                push_commits(
                    repo,
                    remote_repo,
                    Some(latest_remote_commit),
                    commit,
                    commits,
                    opts,
                    reporter,
                )
                .await?;
                // The server refuses with a 409 if another push moved the branch since it was read
                // above, which would otherwise drop that push's commits from the branch.
                let updated = api::client::branches::update(
                    remote_repo,
                    &remote_branch.name,
                    commit,
                    Some(&remote_branch.commit_id),
                )
                .await;
                if let Err(OxenError::HttpStatusError {
                    status: StatusCode::CONFLICT,
                    ..
                }) = &updated
                    && let Ok(Some(moved)) =
                        api::client::branches::get_by_name(remote_repo, &remote_branch.name).await
                    && moved.commit_id != remote_branch.commit_id
                {
                    return Err(OxenError::RemoteBranchAhead {
                        branch: moved.name,
                        commit_id: moved.commit_id,
                    });
                }
                updated?;
            } else if opts.force {
                // Force push: push the full history and update the branch pointer
                log::info!(
                    "Force pushing branch '{}' to {}",
                    remote_branch.name,
                    commit.id
                );
                // The remote's own head for this branch, rather than its default branch, so both
                // the upload filter and the repair are scoped to what this branch adds. The
                // default branch still stands in where this clone has never fetched that head,
                // which keeps the upload filter a base rather than none.
                let latest_remote_commit =
                    match repositories::commits::get_by_id(repo, &remote_branch.commit_id)? {
                        Some(remote_head) => Some(remote_head),
                        None => find_latest_remote_commit(repo, remote_repo).await?,
                    };
                let history = commits;

                push_commits(
                    repo,
                    remote_repo,
                    latest_remote_commit,
                    commit,
                    history,
                    opts,
                    reporter,
                )
                .await?;
                api::client::branches::update(remote_repo, &remote_branch.name, commit, None)
                    .await?;
            } else {
                return Err(OxenError::RemoteBranchAhead {
                    branch: remote_branch.name.clone(),
                    commit_id: remote_branch.commit_id.clone(),
                });
            }
        }
        Err(err) => {
            return Err(err);
        }
    };

    Ok(())
}

// Clean up any corrupted version files on the remote, then re-push whatever it's still missing.
async fn revalidate_and_push_missing_files(
    repo: &LocalRepository,
    opts: &PushOpts,
    remote_repo: &RemoteRepository,
    latest_remote_commit: &Option<Commit>,
    head_commit: &Commit,
) -> Result<(), OxenError> {
    println!("🐂 revalidating the remote repo...");
    let response = api::client::versions::clean(remote_repo).await?;
    let clean_result = response.result;
    println!(
        "🔍 scanned {} files, found {} corrupted files, cleaned {} of them. Scanning took {}",
        clean_result.scanned,
        clean_result.corrupted,
        clean_result.cleaned,
        humantime::format_duration(clean_result.elapsed)
    );
    if clean_result.corrupted > clean_result.cleaned || clean_result.errors > 0 {
        println!(
            "🚧 This fix is not complete. Some files may still be corrupted. Please try running this command again."
        );
    }

    // Re-push regardless of the corrupted count: `clean` only turns corrupt-but-present blobs into
    // absent ones, and a blob that was absent to begin with needs the same re-push.
    println!("🐂 checking for missing files...");
    push_missing_files(repo, opts, remote_repo, latest_remote_commit, head_commit).await
}

/// Repairs what the remote is missing for `head_commit`, the commit this push is advancing to.
async fn push_missing_files(
    repo: &LocalRepository,
    opts: &PushOpts,
    remote_repo: &RemoteRepository,
    latest_remote_commit: &Option<Commit>,
    head_commit: &Commit,
) -> Result<(), OxenError> {
    if let Some(commit_id) = &opts.missing_files_commit_id {
        let commit = repositories::commits::get_by_id(repo, commit_id)?
            .ok_or_else(|| OxenError::commit_id_does_not_exist(commit_id))?;
        list_and_push_missing_files(repo, remote_repo, None, &commit).await?;
    } else if latest_remote_commit
        .as_ref()
        .is_some_and(|rc| head_commit.id == rc.id)
    {
        //both remote and local are at same commit

        let history = repositories::commits::list_from(repo, &head_commit.id)?;

        for commit in history {
            // check missing files for each commit
            list_and_push_missing_files(repo, remote_repo, None, &commit).await?;
        }
    } else {
        list_and_push_missing_files(repo, remote_repo, latest_remote_commit.clone(), head_commit)
            .await?;
    }
    Ok(())
}

async fn list_and_push_missing_files(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    base_commit: Option<Commit>,
    head_commit: &Commit,
) -> Result<(), OxenError> {
    let missing_files =
        api::client::commits::list_missing_files(remote_repo, base_commit, &head_commit.id).await?;

    if missing_files.is_empty() {
        return Ok(());
    }

    // Fail fast if any file the push will upload is absent from this clone — before uploading any.
    let hashes: Vec<String> = missing_files.iter().map(|e| e.hash.clone()).collect();
    let locally_absent = repo.version_store().find_missing_versions(&hashes).await?;
    if !locally_absent.is_empty() {
        let listed = locally_absent
            .iter()
            .take(10)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        let extra = locally_absent.len().saturating_sub(10);
        let listed = if extra > 0 {
            format!("{listed}, and {extra} more")
        } else {
            listed
        };
        return Err(OxenError::CannotPushShallowClone {
            commit_id: head_commit.id.clone(),
            commit_message: head_commit.message.clone(),
            help: format!(
                "{} of the files to upload are absent from this clone ({listed}). Re-run this command from a clone that has the full history.",
                locally_absent.len()
            ),
        });
    }

    let total_bytes = missing_files.iter().map(|e| e.num_bytes).sum();

    let progress = Arc::new(PushProgress::new_with_totals(
        missing_files.len() as u64,
        total_bytes,
    ));

    push_entries(repo, remote_repo, &missing_files, head_commit, &progress).await?;
    Ok(())
}

async fn get_commit_missing_hashes(
    repo: &LocalRepository,
    latest_remote_commit: Option<Commit>,
    commits: &[Commit],
) -> Result<HashMap<MerkleHash, PushCommitInfo>, OxenError> {
    let mut base_hashes = HashSet::new();
    // Walk the full local tree (root, unlimited depth) so the upload set covers every new object
    // the commit references, including files committed outside a fetch-time subtree filter or
    // below its depth. Subtrees that aren't present locally load empty and are skipped; objects
    // already on the remote are pruned by `base_hashes`. Scoping the upload to `subtree_paths` /
    // `depth` would silently drop those files and leave the advanced ref pointing at content the
    // remote lacks.
    let paths = &vec![PathBuf::new()];
    let upload_walk_depth = -1;

    if let Some(ref commit) = latest_remote_commit {
        for path in paths {
            let mut starting_node_hashes = HashSet::new();
            let Some(root) = repositories::tree::get_subtree_by_depth_with_unique_children(
                repo,
                commit,
                path,
                None,
                Some(&mut starting_node_hashes),
                None,
                upload_walk_depth,
            )?
            else {
                log::warn!("Could not get remote tree for path {path:?}");
                continue;
            };

            // Collect directory/vnode hashes
            base_hashes.extend(starting_node_hashes);

            //TODO: collect file hashes during tree loading
            root.walk_tree(|node: &MerkleTreeNode| {
                let t = node.node.node_type();
                if t == MerkleTreeNodeType::File || t == MerkleTreeNodeType::FileChunk {
                    base_hashes.insert(*node.node.hash());
                }
            });
        }
    }

    log::debug!("starting hashes: {:?}", base_hashes.len());

    let mut result = HashMap::new();

    for commit in commits.iter().rev() {
        let mut unique_hashes = HashSet::new();
        let mut file_hashes_seen = HashSet::new();

        let mut files: Vec<CommitEntry> = Vec::new();
        let mut dir_nodes: HashSet<MerkleHash> = HashSet::new();

        for path in paths {
            log::debug!("push_commits adding candidate nodes for commit: {commit}");
            let Some(root) = repositories::tree::get_subtree_by_depth_with_unique_children(
                repo,
                commit,
                path,
                Some(&base_hashes),
                Some(&mut unique_hashes),
                None,
                upload_walk_depth,
            )?
            else {
                log::error!("push_commits commit node not found for commit: {commit}");
                continue;
            };

            //TODO: Ideally we should be handling it in the tree loading code
            // but it's easier to do it here for now.
            root.walk_tree(|node: &MerkleTreeNode| {
                let t = node.node.node_type();

                if t == MerkleTreeNodeType::File || t == MerkleTreeNodeType::FileChunk {
                    let file_hash = *node.node.hash();
                    // Only add files we haven't seen before (not in base_hashes or already collected)
                    if !base_hashes.contains(&file_hash) && file_hashes_seen.insert(file_hash) {
                        files.push(CommitEntry::from_node(&node.node));
                    }
                } else if !node.node.is_leaf() {
                    let hash = node.node.hash();
                    dir_nodes.insert(*hash);
                }
            });
        }

        // After processing all paths for this commit, update base_hashes
        base_hashes.extend(unique_hashes);
        base_hashes.extend(file_hashes_seen);

        // Add the ancestor dirs of each subtree path to dir_nodes
        repositories::tree::get_ancestor_nodes(repo, commit, paths, &mut dir_nodes)?;

        dir_nodes.insert(commit.hash()?);

        log::debug!("push_commits dir nodes: {dir_nodes:?}");
        let total_bytes = files.iter().map(|e| e.num_bytes).sum();

        let push_commit_info = PushCommitInfo {
            unique_dir_nodes: dir_nodes,
            unique_file_hashes: files,
            total_bytes,
        };
        result.insert(commit.hash()?, push_commit_info);
    }

    Ok(result)
}

#[derive(Debug, Clone)]
struct PushCommitInfo {
    unique_dir_nodes: HashSet<MerkleHash>,
    unique_file_hashes: Vec<CommitEntry>,
    total_bytes: u64,
}

async fn push_commits(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    latest_remote_commit: Option<Commit>,
    head_commit: &Commit,
    commits: Vec<Commit>,
    opts: &PushOpts,
    reporter: ProgressReporter<SyncProgressUpdate>,
) -> Result<(), OxenError> {
    if opts.revalidate {
        return revalidate_and_push_missing_files(
            repo,
            opts,
            remote_repo,
            &latest_remote_commit,
            head_commit,
        )
        .await;
    }
    if opts.missing_files {
        return push_missing_files(repo, opts, remote_repo, &latest_remote_commit, head_commit)
            .await;
    }

    // We need to find all the commits that need to be pushed

    let commit_info = get_commit_missing_hashes(repo, latest_remote_commit, &commits).await?;
    log::debug!("got commit info {}", commit_info.len());

    let missing_commits = api::client::commits::list_missing_hashes(remote_repo, commits).await?;
    log::debug!("got missing commits {}", missing_commits.len());

    // Create the dir hashes for the missing commits
    let commits_with_info = missing_commits
        .into_iter()
        .map(|commit| {
            let commit_hash = commit.hash()?;
            let info = commit_info.get(&commit_hash).cloned().ok_or_else(|| {
                OxenError::basic_str(format!("Commit info not found for commit {commit_hash}"))
            })?;
            Ok((commit, info))
        })
        .collect::<Result<Vec<(Commit, PushCommitInfo)>, OxenError>>()?;
    // The remote has every commit, as it does for a new branch at a commit already pushed, so
    // there is nothing to upload and no progress to report
    if commits_with_info.is_empty() {
        return Ok(());
    }

    // Spot-check that file data exists locally before pushing. A shallow clone
    // has merkle tree metadata for all commits but only the version store files
    // for the commits that were fetched. Checking one file per commit is enough:
    // fetch operates at the commit level, so either all or none of a commit's
    // unique files will be present.
    let version_store = repo.version_store();
    for (commit, info) in &commits_with_info {
        if let Some(commit_entry) = info.unique_file_hashes.first()
            && !version_store.version_exists(&commit_entry.hash).await?
        {
            return Err(OxenError::CannotPushShallowClone {
                commit_id: commit.id.clone(),
                commit_message: commit.message.clone(),
                help: "Run `oxen pull --all` to fetch all data, then try again.".to_string(),
            });
        }
    }

    let total_bytes = commits_with_info
        .iter()
        .map(|(_, info)| info.total_bytes)
        .sum();
    let num_files: usize = commits_with_info
        .iter()
        .map(|(_, info)| info.unique_file_hashes.len())
        .sum();
    log::debug!("got commits with info {commits_with_info:?}");
    let num_commits = commits_with_info.len();
    log::debug!("got commit info {num_commits}");
    let errors = Arc::new(Mutex::new(Vec::new()));

    let progress = Arc::new(
        PushProgress::new_with_totals(num_files as u64, total_bytes).reporting_to(reporter),
    );

    stream::iter(commits_with_info)
        .for_each_concurrent(
            concurrency::num_threads_for_items(num_commits),
            |(commit, commit_info)| {
                let id = commit.id.clone();
                log::debug!("Pushing commit {commit:?}");
                let progress = progress.clone();
                let errors = errors.clone();
                async move {
                    let result = async {
                        let commit_hash = commit.hash()?;
                        log::debug!("Pushing commit {commit_hash}");

                        log::debug!("missing files {}", commit_info.unique_file_hashes.len());

                        push_entries(
                            repo,
                            remote_repo,
                            &commit_info.unique_file_hashes,
                            &commit,
                            &progress,
                        )
                        .await?;
                        log::debug!("pushed entries missing files");
                        let mut nodes = commit_info.unique_dir_nodes;
                        nodes.insert(commit_hash);

                        api::client::tree::create_nodes(repo, remote_repo, nodes, &progress)
                            .await?;
                        log::debug!("created nodes");

                        api::client::commits::post_commits_dir_hashes_to_server(
                            repo,
                            remote_repo,
                            &vec![commit],
                        )
                        .await?;
                        Ok::<(), OxenError>(())
                    }
                    .await;

                    if let Err(err) = result {
                        let err_str = format!("Error pushing commit {id:?}: {err}");
                        errors.lock().await.push(OxenError::basic_str(err_str));
                    }
                }
            },
        )
        .await;

    let errors = errors.lock().await;
    if !errors.is_empty() {
        let error_messages: Vec<String> = errors.iter().map(|e| e.to_string()).collect();
        return Err(OxenError::basic_str(format!(
            "Failed to push {} commit(s):\n{}",
            errors.len(),
            error_messages.join("\n")
        )));
    }

    Ok(())
}

pub async fn push_entries(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    entries: &[CommitEntry],
    commit: &Commit,
    progress: &Arc<PushProgress>,
) -> Result<(), OxenError> {
    log::debug!(
        "PUSH ENTRIES {} -> {} -> '{}'",
        entries.len(),
        commit.id,
        commit.message
    );

    // Some files may be much larger than others....so we can't just zip them up and send them
    // since bodies will be too big. Hence we chunk and send the big ones, and bundle and send the small ones

    let segment_size = stream_segment_size();

    // For files at-or-below the streamed-transfer segment size, group them, zip them up, and
    // transfer them as one batch.
    let smaller_entries: Vec<CommitEntry> = entries
        .iter()
        .filter(|e| e.num_bytes <= segment_size)
        .map(|e| e.to_owned())
        .collect();

    // For files above the streamed-transfer segment size, split them into segments and send
    // them in parallel.
    let larger_entries: Vec<CommitEntry> = entries
        .iter()
        .filter(|e| e.num_bytes > segment_size)
        .map(|e| e.to_owned())
        .collect();

    let large_entries_sync =
        chunk_and_send_large_entries(local_repo, remote_repo, larger_entries, progress);
    let small_entries_sync = bundle_and_send_small_entries(
        local_repo,
        remote_repo,
        smaller_entries,
        commit,
        segment_size,
        progress,
    );

    match tokio::join!(large_entries_sync, small_entries_sync) {
        (Ok(_), Ok(_)) => {
            log::debug!("Moving on to post-push validation");
            Ok(())
        }
        (Err(err), Ok(_)) => {
            let err = format!("Error syncing large entries: {err}");
            Err(OxenError::basic_str(err))
        }
        (Ok(_), Err(err)) => {
            let err = format!("Error syncing small entries: {err}");
            Err(OxenError::basic_str(err))
        }
        _ => Err(OxenError::basic_str("Unknown error syncing entries")),
    }
}

async fn chunk_and_send_large_entries(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    entries: Vec<CommitEntry>,
    progress: &Arc<PushProgress>,
) -> Result<(), OxenError> {
    if entries.is_empty() {
        return Ok(());
    }

    type PieceOfWork = (CommitEntry, RemoteRepository);
    type TaskQueue = deadqueue::limited::Queue<PieceOfWork>;

    log::debug!("Chunking and sending {} larger files", entries.len());
    let entries: Vec<PieceOfWork> = entries
        .iter()
        .map(|e| (e.to_owned(), remote_repo.to_owned()))
        .collect();

    let queue = Arc::new(TaskQueue::new(entries.len()));
    for entry in entries.iter() {
        queue.try_push(entry.to_owned()).unwrap();
    }
    let version_store = local_repo.version_store();

    let worker_count = concurrency::num_threads_for_items(entries.len());
    log::debug!(
        "worker_count {} entries len {}",
        worker_count,
        entries.len()
    );
    let should_stop = Arc::new(AtomicBool::new(false));
    let first_error = Arc::new(Mutex::new(None::<String>));
    let mut handles = vec![];

    for worker in 0..worker_count {
        let queue = queue.clone();
        let bar = Arc::clone(progress);
        let should_stop = should_stop.clone();
        let first_error = first_error.clone();
        let version_store = Arc::clone(&version_store);

        let handle = tasks::spawn(async move {
            loop {
                if should_stop.load(Ordering::Relaxed) {
                    break;
                }

                let Some((commit_entry, remote_repo)) = queue.try_pop() else {
                    // reached end of queue
                    break;
                };

                // Client push runs against the local repo store; a non-local store is unreachable
                // here (the CLI has no S3 backend), so resolve the on-disk path and surface a
                // non-local store as an error rather than fetching it.
                let version_path = version_store
                    .version_location(&commit_entry.hash)
                    .await
                    .and_then(|location| match location {
                        VersionLocation::Local(path) => Ok(path),
                        _ => Err(OxenError::internal_error(format!(
                            "client push requires a local version store for {}",
                            commit_entry.hash
                        ))),
                    });
                let version_path = match version_path {
                    Ok(path) => path,
                    Err(e) => {
                        log::error!("Failed to resolve local version path: {e}");
                        should_stop.store(true, Ordering::Relaxed);
                        *first_error.lock().await = Some(e.to_string());
                        break;
                    }
                };

                let uploaded = async {
                    api::client::versions::parallel_large_file_upload(
                        &remote_repo,
                        &version_path,
                        commit_entry.hash.parse()?,
                        None,
                        Some(&bar),
                    )
                    .await
                };
                match uploaded.await {
                    Ok(_) => {
                        log::debug!(
                            "worker[{}] successfully uploaded {:?}",
                            worker,
                            commit_entry.path
                        );
                    }
                    Err(err) => {
                        log::error!(
                            "worker[{}] failed to upload {:?}: {}",
                            worker,
                            commit_entry.path,
                            err
                        );
                        should_stop.store(true, Ordering::Relaxed);
                        *first_error.lock().await = Some(err.to_string());
                        break;
                    }
                }
            }
        });
        handles.push(handle);
    }

    let join_results = futures::future::join_all(handles).await;
    for res in join_results {
        if let Err(e) = res {
            return Err(OxenError::basic_str(format!("worker task panicked: {e}")));
        }
    }

    if let Some(err) = first_error.lock().await.clone() {
        return Err(OxenError::basic_str(err));
    }

    log::debug!("All large file tasks done. :-)");

    Ok(())
}

/// Sends entries in tarballs of size ~chunk size
async fn bundle_and_send_small_entries(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    entries: Vec<CommitEntry>,
    commit: &Commit,
    avg_chunk_size: u64,
    progress: &Arc<PushProgress>,
) -> Result<(), OxenError> {
    if entries.is_empty() {
        return Ok(());
    }

    // Compute size for this subset of entries
    let total_size = repositories::entries::compute_entries_size(&entries)?;
    let num_chunks = ((total_size / avg_chunk_size) + 1) as usize;

    let mut chunk_size = entries.len() / num_chunks;
    if num_chunks > entries.len() {
        chunk_size = entries.len();
    }

    // Create a client for uploading chunks
    let client = Arc::new(api::client::new_for_remote_repo(remote_repo)?);

    // Split into chunks, zip up, and post to server
    type PieceOfWork = (
        Vec<CommitEntry>,
        LocalRepository,
        Commit,
        RemoteRepository,
        Arc<reqwest::Client>,
    );
    type TaskQueue = deadqueue::limited::Queue<PieceOfWork>;
    type FinishedTaskQueue = deadqueue::limited::Queue<bool>;

    log::debug!("Creating {num_chunks} chunks from {total_size} bytes with size {chunk_size}");
    let chunks: Vec<PieceOfWork> = entries
        .chunks(chunk_size)
        .map(|c| {
            (
                c.to_owned(),
                local_repo.to_owned(),
                commit.to_owned(),
                remote_repo.to_owned(),
                client.clone(),
            )
        })
        .collect();

    let worker_count = concurrency::num_threads_for_items(chunks.len());
    let queue = Arc::new(TaskQueue::new(chunks.len()));
    let finished_queue = Arc::new(FinishedTaskQueue::new(chunks.len()));
    for chunk in chunks {
        queue.try_push(chunk).unwrap();
        finished_queue.try_push(false).unwrap();
    }

    // Error handling similar to `chunk_and_send_large_entries`
    use std::sync::atomic::{AtomicBool, Ordering};
    let should_stop = Arc::new(AtomicBool::new(false));
    let first_error = Arc::new(Mutex::new(None::<String>));
    let mut handles = vec![];

    for worker in 0..worker_count {
        let queue = queue.clone();
        let finished_queue = finished_queue.clone();
        let bar = Arc::clone(progress);
        let should_stop = should_stop.clone();
        let first_error = first_error.clone();
        let handle = tasks::spawn(async move {
            loop {
                log::debug!("worker[{worker}] processing task");
                if should_stop.load(Ordering::Relaxed) {
                    break;
                }

                let Some((chunk, repo, _commit, remote_repo, client)) = queue.try_pop() else {
                    // reached end of queue
                    break;
                };

                let chunk_size = match repositories::entries::compute_entries_size(&chunk) {
                    Ok(size) => size,
                    Err(e) => {
                        log::error!("Failed to compute entries size: {e}");
                        should_stop.store(true, Ordering::Relaxed);
                        *first_error.lock().await = Some(e.to_string());
                        finished_queue.pop().await;
                        break;
                    }
                };

                match api::client::versions::multipart_batch_upload_with_retry(
                    &repo,
                    &remote_repo,
                    &chunk,
                    &client,
                )
                .await
                {
                    Ok(_) => {
                        bar.add_bytes(chunk_size);
                        bar.add_files(chunk.len() as u64);
                        finished_queue.pop().await;
                    }
                    Err(e) => {
                        should_stop.store(true, Ordering::Relaxed);
                        *first_error.lock().await = Some(e.to_string());
                        finished_queue.pop().await;
                        break;
                    }
                }
            }
        });
        handles.push(handle);
    }

    let join_results = futures::future::join_all(handles).await;
    for res in join_results {
        if let Err(e) = res {
            return Err(OxenError::basic_str(format!("worker task panicked: {e}")));
        }
    }

    if let Some(err) = first_error.lock().await.clone() {
        return Err(OxenError::basic_str(err));
    }

    Ok(())
}

async fn find_latest_remote_commit(
    repo: &LocalRepository,
    remote_repo: &RemoteRepository,
) -> Result<Option<Commit>, OxenError> {
    // TODO: Revisit this and compute the latest commit from the LCA of the local and remote branches
    // Try to get remote branches
    let remote_branches = api::client::branches::list(remote_repo).await?;

    if remote_branches.is_empty() {
        // No remote branches exist - this is a new repo
        return Ok(None);
    }

    // First, try to find the default branch (main)
    let default_branch = remote_branches
        .iter()
        .find(|b| b.name == crate::constants::DEFAULT_BRANCH_NAME)
        .or_else(|| remote_branches.first());

    if let Some(remote_branch) = default_branch {
        // Get the commit from the remote branch
        if let Some(remote_commit) =
            repositories::commits::get_by_id(repo, &remote_branch.commit_id)?
        {
            // We have the remote commit locally, so use it
            Ok(Some(remote_commit))
        } else {
            // We don't have the remote commit locally - this shouldn't happen in normal flow
            // but can happen if we haven't fetched the remote branch
            Ok(None)
        }
    } else {
        // No branches found
        Ok(None)
    }
}
