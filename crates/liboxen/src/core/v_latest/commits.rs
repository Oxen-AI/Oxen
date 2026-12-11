use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::str;
use std::sync::{Arc, LazyLock};

use glob::Pattern;
use rocksdb::DB;
use time::OffsetDateTime;

use crate::config::UserConfig;
use crate::constants::COMMIT_COUNT_DIR;
use crate::core::db;
use crate::core::db::key_val::{opts, str_val_db};
use crate::core::db::merkle_node::MerkleNodeDB;
use crate::core::db::weak_cache::WeakDbCache;
use crate::core::refs::with_ref_manager;
use crate::core::v_latest::index::CommitMerkleTree;
use crate::error::OxenError;
use crate::model::merkle_tree::node::dir_node::DirNodeOpts;
use crate::model::merkle_tree::node::{DirNode, EMerkleTreeNode};
use crate::model::{Commit, LocalRepository, MerkleHash, NewCommit, NewCommitBody, User};
use crate::opts::PaginateOpts;
use crate::repositories::commits::commit_writer;
use crate::tasks;
use crate::view::{PathHistoryPage, StatusMessage};
use crate::{repositories, util};

/// Configuration for commit traversal operations
struct CommitTraversalConfig<'a> {
    /// Repository to traverse
    repo: &'a LocalRepository,
    /// Starting commit for traversal
    head_commit: Commit,
    /// Optional base commit to stop at (exclusive)
    stop_at_base: Option<&'a Commit>,
    /// Set of visited commit IDs to avoid cycles
    visited: &'a mut HashSet<String>,
    /// Number of commits to skip (for pagination)
    skip: usize,
    /// Maximum number of commits to collect (for pagination)
    limit: usize,
    /// Optional cache database for count lookups
    cache_db: Option<&'a DB>,
    /// Known total count for early exit optimization
    known_total_count: Option<usize>,
}

pub fn commit(repo: &LocalRepository, message: impl AsRef<str>) -> Result<Commit, OxenError> {
    commit_writer::commit(repo, message)
}

pub fn commit_with_user(
    repo: &LocalRepository,
    message: impl AsRef<str>,
    user: &User,
) -> Result<Commit, OxenError> {
    commit_writer::commit_with_cfg(
        repo,
        message,
        &UserConfig {
            name: user.name.clone(),
            email: user.email.clone(),
            editor: None,
        },
        &commit_writer::default_commit_progress_bar(),
    )
}

pub async fn commit_allow_empty(
    repo: &LocalRepository,
    message: impl AsRef<str>,
) -> Result<Commit, OxenError> {
    let message = message.as_ref();

    // Check if there are staged changes
    let status = crate::core::v_latest::status::status(repo).await?;
    let has_changes = !status.staged_files.is_empty() || !status.staged_dirs.is_empty();

    if has_changes {
        // If there are changes, commit normally
        commit_writer::commit(repo, message)
    } else {
        // No changes, create an empty commit
        let branch = repositories::branches::current_branch(repo)?
            .ok_or_else(|| OxenError::basic_str("No current branch found"))?;
        let body = NewCommitBody::from_config(&UserConfig::get()?, message);
        let result = create_empty_commit(repo, &branch.name, body)?;

        println!("🐂 commit {result} (empty)");

        Ok(result)
    }
}

pub fn get_commit_or_head<S: AsRef<str> + Clone>(
    repo: &LocalRepository,
    commit_id_or_branch_name: Option<S>,
) -> Result<Commit, OxenError> {
    match commit_id_or_branch_name {
        Some(ref_name) => {
            log::debug!("get_commit_or_head: ref_name: {:?}", ref_name.as_ref());
            get_commit_by_ref(repo, ref_name)
        }
        None => {
            log::debug!("get_commit_or_head: calling head_commit");
            head_commit(repo)
        }
    }
}

fn get_commit_by_ref<S: AsRef<str> + Clone>(
    repo: &LocalRepository,
    ref_name: S,
) -> Result<Commit, OxenError> {
    get_by_id(repo, ref_name.clone())?
        .or_else(|| get_commit_by_branch(repo, ref_name.as_ref()))
        .ok_or_else(|| OxenError::basic_str("Commit not found"))
}

fn get_commit_by_branch(repo: &LocalRepository, branch_name: &str) -> Option<Commit> {
    repositories::branches::get_by_name(repo, branch_name)
        .ok()
        .and_then(|branch| get_by_id(repo, &branch.commit_id).ok().flatten())
}

pub fn latest_commit(repo: &LocalRepository) -> Result<Commit, OxenError> {
    let branches = with_ref_manager(repo, |manager| manager.list_branches())?;
    let mut latest_commit: Option<Commit> = None;
    for branch in branches {
        let commit = get_by_id(repo, &branch.commit_id)?;
        if let Some(commit) = commit
            && (latest_commit.is_none()
                || commit.timestamp < latest_commit.as_ref().unwrap().timestamp)
        {
            latest_commit = Some(commit);
        }
    }
    latest_commit.ok_or(OxenError::NoCommitsFound)
}

fn head_commit_id(repo: &LocalRepository) -> Result<MerkleHash, OxenError> {
    let commit_id = with_ref_manager(repo, |manager| manager.head_commit_id())?;
    match commit_id {
        Some(commit_id) => Ok(commit_id.parse()?),
        None => Err(OxenError::HeadNotFound),
    }
}

pub fn head_commit_maybe(repo: &LocalRepository) -> Result<Option<Commit>, OxenError> {
    let commit_id = with_ref_manager(repo, |manager| manager.head_commit_id())?;
    match commit_id {
        Some(commit_id) => {
            let commit_id = commit_id.parse()?;
            get_by_hash(repo, &commit_id)
        }
        None => Ok(None),
    }
}

pub fn head_commit(repo: &LocalRepository) -> Result<Commit, OxenError> {
    let head_commit_id = head_commit_id(repo)?;
    log::debug!("head_commit: head_commit_id: {head_commit_id:?}");

    let node = repositories::tree::get_node_by_id(repo, &head_commit_id)?.ok_or_else(|| {
        OxenError::basic_str(format!(
            "Merkle tree node not found for head commit: '{head_commit_id}'"
        ))
    })?;
    let commit = node.commit()?;
    Ok(commit.to_commit())
}

/// Get the root commit of the repository or None
pub fn root_commit_maybe(repo: &LocalRepository) -> Result<Option<Commit>, OxenError> {
    // Try to get a branch ref and follow it to the root
    // We only need to look at one ref as all branches will have the same root
    let branches = with_ref_manager(repo, |manager| manager.list_branches())?;

    if let Some(branch) = branches.first()
        && let Some(commit) = get_by_id(repo, &branch.commit_id)?
    {
        let mut seen = HashSet::new();
        let root_commit = root_commit_recursive(repo, commit.id.parse()?, &mut seen)?;
        return Ok(Some(root_commit));
    }
    log::debug!("root_commit_maybe: no root commit found");
    Ok(None)
}

fn root_commit_recursive(
    repo: &LocalRepository,
    commit_id: MerkleHash,
    seen: &mut HashSet<String>,
) -> Result<Commit, OxenError> {
    let mut current_id = commit_id;

    loop {
        // Check if we've already seen this commit
        if !seen.insert(current_id.to_string()) {
            return Err(OxenError::basic_str("Cycle detected in commit history"));
        }

        if let Some(commit) = get_by_hash(repo, &current_id)? {
            if commit.parent_ids.is_empty() {
                return Ok(commit);
            }

            // Only need to check the first parent, as all paths lead to the root
            if let Some(parent_id) = commit.parent_ids.first() {
                current_id = parent_id.parse()?;
                continue;
            }
        }

        return Err(OxenError::basic_str("No root commit found"));
    }
}

pub fn get_by_id(
    repo: &LocalRepository,
    commit_id_str: impl AsRef<str>,
) -> Result<Option<Commit>, OxenError> {
    let commit_id_str = commit_id_str.as_ref();
    let Ok(commit_id) = commit_id_str.parse() else {
        // log::debug!(
        //     "get_by_id could not create commit_id from [{}]",
        //     commit_id_str
        // );
        return Ok(None);
    };
    get_by_hash(repo, &commit_id)
}

pub fn get_by_hash(repo: &LocalRepository, hash: &MerkleHash) -> Result<Option<Commit>, OxenError> {
    let Some(node) = repositories::tree::get_node_by_id(repo, hash)? else {
        return Ok(None);
    };
    let commit = node.commit()?;
    Ok(Some(commit.to_commit()))
}

/// [`repositories::commits::create_empty_commit`], without taking the branch's lock.
pub(crate) fn create_empty_commit(
    repo: &LocalRepository,
    branch_name: &str,
    body: NewCommitBody,
) -> Result<Commit, OxenError> {
    let branch = repositories::branches::get_by_name(repo, branch_name)?;
    let parent: MerkleHash = branch.commit_id.parse()?;
    let NewCommitBody {
        message,
        author,
        email,
    } = body;
    let new_commit = NewCommit {
        parent_ids: vec![parent.to_string()],
        message,
        author,
        email,
        timestamp: OffsetDateTime::now_utc(),
    };
    let commit = commit_writer::write_commit_with_tree_of(repo, new_commit, parent)?;

    // Move the branch only from the head the commit was built on, so a write that moved it since
    // fails this commit rather than being discarded.
    with_ref_manager(repo, |manager| {
        manager.compare_and_swap_branch_commit_id(branch_name, &branch.commit_id, &commit.id)
    })?;

    Ok(commit)
}

/// Create an initial empty commit for an empty repository.
/// This creates the first commit with an empty tree and sets up the branch.
/// Returns an error if the repository already has commits.
pub fn create_initial_commit(
    repo: &LocalRepository,
    branch_name: impl AsRef<str>,
    user: &User,
    message: impl AsRef<str>,
) -> Result<Commit, OxenError> {
    let branch_name = branch_name.as_ref();
    let message = message.as_ref();

    // Ensure the repository is actually empty
    if head_commit_maybe(repo)?.is_some() {
        return Err(OxenError::basic_str(
            "Cannot create initial commit: repository already has commits",
        ));
    }

    let timestamp = OffsetDateTime::now_utc();

    // Create commit data with no parents
    let new_commit = NewCommit {
        parent_ids: vec![],
        message: message.to_string(),
        author: user.name.clone(),
        email: user.email.clone(),
        timestamp,
    };

    let claimed = commit_writer::ClaimedCommitNode::claim(repo, new_commit)?;
    let commit_node = claimed.node();
    let commit_id = *commit_node.hash();

    // Create an empty root directory node
    let empty_dir_hash = MerkleHash::new(0); // Empty hash for empty directory
    let dir_node = DirNode::new(DirNodeOpts {
        name: String::new(), // Root directory has empty name
        hash: empty_dir_hash,
        num_entries: 0,
        num_bytes: 0,
        last_commit_id: commit_id,
        last_modified_seconds: timestamp.unix_timestamp(),
        last_modified_nanoseconds: timestamp.nanosecond(),
        data_type_counts: HashMap::new(),
        data_type_sizes: HashMap::new(),
    })?;

    // Initialize the dir_hash_db with the root directory hash. It goes before the commit node, so
    // a failure here leaves no commit node behind to block a retry.
    let commit_id_string = commit_id.to_string();
    let dir_hash_db_path =
        CommitMerkleTree::dir_hash_db_path_from_commit_id(repo, &commit_id_string);
    let dir_hash_db: DB = DB::open(&opts::default(), dunce::simplified(&dir_hash_db_path))?;
    str_val_db::put(&dir_hash_db, "", &dir_node.hash().to_string())?;

    // Open the commit database and add the root directory
    let mut commit_db = MerkleNodeDB::open_read_write(repo.merkle_node_store(), commit_node, None)?;
    commit_db.add_child(&dir_node)?;
    commit_db.close()?;

    // Create the branch pointing to this commit
    with_ref_manager(repo, |manager| {
        manager.create_branch(branch_name, commit_id.to_string())
    })?;

    // Set HEAD to the new branch
    with_ref_manager(repo, |manager| {
        manager.set_head(branch_name)?;
        Ok(())
    })?;

    Ok(commit_node.to_commit())
}

/// List commits on the current branch from HEAD
pub fn list(repo: &LocalRepository) -> Result<Vec<Commit>, OxenError> {
    match head_commit_maybe(repo)? {
        Some(commit) => list_from_commit(repo, &commit),
        None => Ok(vec![]),
    }
}

/// List `commit` and every commit it reaches, newest first. Unlike [`list_from`], this resolves no
/// branch name, so a branch named like the commit's id cannot select another history.
pub fn list_from_commit(repo: &LocalRepository, commit: &Commit) -> Result<Vec<Commit>, OxenError> {
    let (commits, _) = list_recursive_paginated(repo, commit.clone(), 0, usize::MAX, None, None)?;
    Ok(commits)
}

fn list_forward_paginated(
    repo: &LocalRepository,
    head_commit: Commit,
    skip: usize,
    limit: usize,
) -> Result<Vec<Commit>, OxenError> {
    let mut results = Vec::new();
    let mut current = Some(head_commit);
    let mut count = 0;
    let end_idx = skip + limit;

    while let Some(commit) = current {
        if count >= skip && count < end_idx {
            results.push(commit.clone());
        }
        count += 1;

        if count >= end_idx {
            break;
        }

        current = if let Some(parent_id) = commit.parent_ids.first() {
            let parent_id: MerkleHash = parent_id.parse()?;
            get_by_hash(repo, &parent_id)?
        } else {
            None
        };
    }

    Ok(results)
}

pub fn list_recursive_paginated(
    repo: &LocalRepository,
    head_commit: Commit,
    skip: usize,
    limit: usize,
    stop_at_base: Option<&Commit>,
    known_total_count: Option<usize>,
) -> Result<(Vec<Commit>, usize), OxenError> {
    let mut results = vec![];
    let mut visited = HashSet::new();

    let config = CommitTraversalConfig {
        repo,
        head_commit,
        stop_at_base,
        visited: &mut visited,
        skip,
        limit,
        cache_db: None,
        known_total_count,
    };

    let total_count = traverse_commits(config, Some(&mut results))?;
    Ok((results, total_count))
}

/// Mark all ancestors of `commit` as visited and return the number of
/// newly-visited ancestors.  The commit itself is assumed to already be in the
/// visited set (the caller inserts it), so we start from its parents.
fn mark_ancestors_visited(
    repo: &LocalRepository,
    commit: &Commit,
    visited: &mut HashSet<String>,
) -> Result<usize, OxenError> {
    let mut newly_visited: usize = 0;
    let mut stack: Vec<Commit> = Vec::new();

    // Seed the stack with the commit's parents (not the commit itself,
    // which is already in `visited`).
    for parent_id in &commit.parent_ids {
        let parent_id: MerkleHash = parent_id.parse()?;
        if let Some(parent) = get_by_hash(repo, &parent_id)?
            && !visited.contains(&parent.id)
        {
            stack.push(parent);
        }
    }

    while let Some(current) = stack.pop() {
        if visited.contains(&current.id) {
            continue;
        }
        visited.insert(current.id.clone());
        newly_visited += 1;

        for parent_id in current.parent_ids.clone() {
            let parent_id: MerkleHash = parent_id.parse()?;
            if let Some(parent) = get_by_hash(repo, &parent_id)?
                && !visited.contains(&parent.id)
            {
                stack.push(parent);
            }
        }
    }

    Ok(newly_visited)
}

/// Wrapper to order commits by timestamp descending in a BinaryHeap (max-heap).
/// Ties are broken by commit id for deterministic ordering.
struct TimestampedCommit(Commit);

impl PartialEq for TimestampedCommit {
    fn eq(&self, other: &Self) -> bool {
        self.0.timestamp == other.0.timestamp && self.0.id == other.0.id
    }
}

impl Eq for TimestampedCommit {}

impl PartialOrd for TimestampedCommit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TimestampedCommit {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .timestamp
            .cmp(&other.0.timestamp)
            .then_with(|| self.0.id.cmp(&other.0.id))
    }
}

fn traverse_commits(
    config: CommitTraversalConfig,
    mut results: Option<&mut Vec<Commit>>,
) -> Result<usize, OxenError> {
    let mut count = 0;
    let mut heap = BinaryHeap::new();
    heap.push(TimestampedCommit(config.head_commit));
    let end_idx = config.skip + config.limit;
    let can_early_exit = config.known_total_count.is_some();
    let collect_results = results.is_some();

    while let Some(TimestampedCommit(commit)) = heap.pop() {
        if config.visited.contains(&commit.id) {
            continue;
        }

        config.visited.insert(commit.id.clone());

        // Check for base case
        if let Some(base) = config.stop_at_base
            && commit.id == base.id
        {
            if count >= config.skip
                && count < end_idx
                && let Some(ref mut res) = results
            {
                res.push(commit);
            }
            count += 1;
            continue;
        }

        // Check cache — use 1 (this commit) + newly-visited ancestors so that
        // shared ancestors between merge parents are not double-counted.
        if let Some(db) = config.cache_db
            && let Some(_cached_count) = get_cached_count(db, &commit.id)?
        {
            let newly_visited = mark_ancestors_visited(config.repo, &commit, config.visited)?;
            log::debug!(
                "Cache hit for commit {}: cached={}, newly_visited={}",
                &commit.id[..8],
                _cached_count,
                newly_visited
            );
            count += 1 + newly_visited;
            continue;
        }

        // Process commit (globally newest-first via max-heap)
        if count >= config.skip
            && count < end_idx
            && let Some(ref mut res) = results
        {
            res.push(commit.clone());
        }
        count += 1;

        if can_early_exit && collect_results && count >= end_idx {
            log::debug!(
                "Early exit: collected {} commits (skip={}, limit={})",
                results.as_ref().map(|r| r.len()).unwrap_or(0),
                config.skip,
                config.limit
            );
            break;
        }

        // Add parents to the heap
        for parent_id in commit.parent_ids.clone() {
            let parent_id = parent_id.parse()?;
            if let Some(c) = get_by_hash(config.repo, &parent_id)?
                && !config.visited.contains(&c.id)
            {
                heap.push(TimestampedCommit(c));
            }
        }
    }

    Ok(config.known_total_count.unwrap_or(count))
}

/// List commits for the repository in no particular order
pub fn list_all(repo: &LocalRepository) -> Result<HashSet<Commit>, OxenError> {
    let branches = with_ref_manager(repo, |manager| manager.list_branches())?;
    let mut commits = HashSet::new();
    for branch in branches {
        let commit = get_by_id(repo, &branch.commit_id)?;
        if let Some(commit) = commit {
            list_all_recursive(repo, commit, &mut commits)?;
        }
    }
    Ok(commits)
}

fn list_all_recursive(
    repo: &LocalRepository,
    commit: Commit,
    commits: &mut HashSet<Commit>,
) -> Result<(), OxenError> {
    // Create a temporary Vec to collect results, then add to HashSet
    let mut visited_ids = HashSet::new();
    let mut results = Vec::new();

    let config = CommitTraversalConfig {
        repo,
        head_commit: commit,
        stop_at_base: None,
        visited: &mut visited_ids,
        skip: 0,
        limit: usize::MAX,
        cache_db: None,
        known_total_count: None,
    };

    traverse_commits(config, Some(&mut results))?;
    commits.extend(results);
    Ok(())
}

/// Get commit history given a revision (branch name or commit id)
pub fn list_from(
    repo: &LocalRepository,
    revision: impl AsRef<str>,
) -> Result<Vec<Commit>, OxenError> {
    let (commits, _, _) = list_from_paginated_impl(repo, revision, 0, usize::MAX)?;
    Ok(commits)
}

pub fn list_from_paginated_impl(
    repo: &LocalRepository,
    revision: impl AsRef<str>,
    skip: usize,
    limit: usize,
) -> Result<(Vec<Commit>, usize, bool), OxenError> {
    let _perf = crate::perf_guard!("core::commits::list_from_paginated_impl");

    let revision = revision.as_ref();
    if revision.contains("..") {
        let _perf_between = crate::perf_guard!("core::commits::list_between_range");
        let split: Vec<&str> = revision.split("..").collect();
        let base = split[0];
        let head = split[1];
        let base_commit = repositories::commits::get_by_id(repo, base)?
            .ok_or_else(|| OxenError::RevisionNotFound(base.into()))?;
        let head_commit = repositories::commits::get_by_id(repo, head)?
            .ok_or_else(|| OxenError::RevisionNotFound(head.into()))?;

        let (commits, total_count) =
            list_recursive_paginated(repo, head_commit, skip, limit, Some(&base_commit), None)?;
        return Ok((commits, total_count, false));
    }

    let _perf_get = crate::perf_guard!("core::commits::get_revision");
    let commit = repositories::revisions::get(repo, revision)?;
    drop(_perf_get);

    if let Some(commit) = commit {
        let _perf_count = crate::perf_guard!("core::commits::get_cached_count");
        let (total_count, cached) = count_from(repo, &commit.id)?;
        drop(_perf_count);

        log::info!(
            "list_from_paginated_impl: total_count={total_count}, cached={cached}, skip={skip}, limit={limit}"
        );

        if skip + limit <= 10 {
            let _perf_fast = crate::perf_guard!("core::commits::list_forward_paginated");
            let commits = list_forward_paginated(repo, commit, skip, limit)?;
            drop(_perf_fast);
            return Ok((commits, total_count, cached));
        }

        let _perf_recursive = crate::perf_guard!("core::commits::list_recursive_paginated");
        let (commits, _) =
            list_recursive_paginated(repo, commit, skip, limit, None, Some(total_count))?;
        drop(_perf_recursive);

        return Ok((commits, total_count, cached));
    }

    Ok((vec![], 0, false))
}

/// Get commit history given a revision (branch name or commit id)
pub fn list_from_with_depth(
    repo: &LocalRepository,
    revision: impl AsRef<str>,
) -> Result<HashMap<Commit, usize>, OxenError> {
    let mut results = HashMap::new();
    let commit = repositories::revisions::get(repo, revision)?;
    if let Some(commit) = commit {
        list_recursive_with_depth(repo, commit, &mut results, 0)?;
    }
    Ok(results)
}

fn list_recursive_with_depth(
    repo: &LocalRepository,
    commit: Commit,
    results: &mut HashMap<Commit, usize>,
    depth: usize,
) -> Result<(), OxenError> {
    let mut stack = vec![(commit, depth)];

    while let Some((current_commit, current_depth)) = stack.pop() {
        // Check if we've already visited this commit at a shallower or equal depth
        if let Some(&existing_depth) = results.get(&current_commit)
            && existing_depth <= current_depth
        {
            // We've already processed this commit, skip it
            continue;
        }

        // Insert or update with the current (shallower) depth
        results.insert(current_commit.clone(), current_depth);

        for parent_id in current_commit.parent_ids {
            let parent_id = parent_id.parse()?;
            if let Some(parent_commit) = get_by_hash(repo, &parent_id)? {
                stack.push((parent_commit, current_depth + 1));
            }
        }
    }
    Ok(())
}

// How many repositories keep their commit count cache open after their last caller drops it.
const WARM_COMMIT_COUNT_DBS: NonZeroUsize = NonZeroUsize::new(64).unwrap();

// Registry of open commit count DB handles, keyed by DB path. Concurrent callers share one handle,
// which RocksDB requires, since it takes an exclusive lock per path.
static COMMIT_COUNT_DBS: LazyLock<WeakDbCache<DB>> =
    LazyLock::new(|| WeakDbCache::new(WARM_COMMIT_COUNT_DBS));

/// Drops the commit count cache handles under `repository_path`, warm ones included. A handle a
/// caller still holds stays open and closes on its last drop.
///
/// Call this after moving or removing the directory as well as before, since a handle opened while
/// the move or removal ran keeps the old files open.
pub fn remove_commit_count_db_from_cache_with_children(repository_path: &Path) {
    COMMIT_COUNT_DBS.forget_prefix(repository_path);
}

/// Return the shared commit-count cache DB for `repo`, opening it when no live handle exists. A
/// cache hit does no filesystem work.
fn open_commit_count_db(repo: &LocalRepository) -> Result<Arc<DB>, OxenError> {
    let db_path = util::fs::oxen_hidden_dir(&repo.path).join(COMMIT_COUNT_DIR);
    COMMIT_COUNT_DBS.get_or_open(&db_path, || {
        util::fs::create_dir_all(&db_path)?;
        db::open_with_lock_retry(|| DB::open(&opts::default(), dunce::simplified(&db_path)))
            .map_err(OxenError::from)
    })
}

fn get_cached_count(db: &DB, commit_id: &str) -> Result<Option<usize>, OxenError> {
    str_val_db::get(db, commit_id)
}

fn cache_count(db: &DB, commit_id: &str, count: usize) -> Result<(), OxenError> {
    str_val_db::put(db, commit_id, &count)
}

pub fn count_from(
    repo: &LocalRepository,
    revision: impl AsRef<str>,
) -> Result<(usize, bool), OxenError> {
    let revision = revision.as_ref();

    let commit = repositories::revisions::get(repo, revision)?
        .ok_or_else(|| OxenError::RevisionNotFound(revision.into()))?;

    let db = open_commit_count_db(repo)?;

    if let Some(cached_count) = get_cached_count(&db, &commit.id)? {
        return Ok((cached_count, true));
    }

    let config = CommitTraversalConfig {
        repo,
        head_commit: commit.clone(),
        stop_at_base: None,
        visited: &mut HashSet::new(),
        skip: 0,
        limit: usize::MAX,
        cache_db: Some(&db),
        known_total_count: None,
    };
    let count = traverse_commits(config, None)?;

    cache_count(&db, &commit.id, count)?;

    Ok((count, false))
}

/// List the history between two commits.
///
/// Walks from `head` and stops at `base`, so a `base` that is not an ancestor of `head` is never
/// reached and the walk runs to the root. Use [`list_between_exclusive`] where the caller cannot
/// show that `base` is an ancestor.
pub fn list_between(
    repo: &LocalRepository,
    base: &Commit,
    head: &Commit,
) -> Result<Vec<Commit>, OxenError> {
    log::debug!("list_between()\nbase: {base}\nhead: {head}");
    let (results, _) =
        list_recursive_paginated(repo, head.clone(), 0, usize::MAX, Some(base), None)?;
    Ok(results)
}

/// The commits reachable from exactly one of `base` and `head`, as `(base_only, head_only)`.
/// Git's `log base...head` shows this set, marking which side each commit came from.
pub async fn list_symmetric_difference(
    repo: &LocalRepository,
    base: &Commit,
    head: &Commit,
) -> Result<(Vec<Commit>, Vec<Commit>), OxenError> {
    let (head_only, base_only) = tokio::try_join!(
        list_between_exclusive(repo, base, head),
        list_between_exclusive(repo, head, base),
    )?;
    Ok((base_only, head_only))
}

/// List commits reachable from `head` but not from `base` (equivalent to git's
/// `base..head`), ordered newest-first by commit timestamp.
///
/// [`list_between`] stops only when it reaches the single `base` commit, so a
/// merge commit in `head`'s history drags in every ancestor along its other
/// parent, including commits that already live on `base`. This computes the exact
/// set `reachable(head) \ reachable(base)` in two graph passes, so membership
/// depends only on reachability, never on commit timestamps (which can be skewed
/// or tied across machines):
///
///   1. Walk all of `reachable(base)` into `on_base`.
///   2. Walk `head`'s ancestry, emitting every commit not in `on_base` and
///      pruning at the first `on_base` commit reached, since all of its ancestors
///      are on base too.
///
/// The second walk pops by timestamp only to order the output newest first; a
/// commit still always precedes its parents because a parent is pushed to the
/// heap only after its child has been popped.
pub async fn list_between_exclusive(
    repo: &LocalRepository,
    base: &Commit,
    head: &Commit,
) -> Result<Vec<Commit>, OxenError> {
    // Sync core: the walk is sync RocksDB reads over the commit graph, one blocking unit.
    let repo = repo.clone();
    let base = base.clone();
    let head = head.clone();
    tasks::spawn_blocking(move || list_head_only(&repo, &base, &head)).await?
}

/// The commits reachable from `head` but not from `base`, newest first. This is
/// [`list_between_exclusive`] for a caller that is already inside a blocking closure.
pub(crate) fn list_head_only(
    repo: &LocalRepository,
    base: &Commit,
    head: &Commit,
) -> Result<Vec<Commit>, OxenError> {
    // When every path back from head runs through base (head ahead of base on one line, as on
    // every pull), stopping at base already gives the exact set, without walking base's history.
    let (head_only, avoids_base) = walk_back_from(repo, head, &HashSet::from([base.id.clone()]))?;
    if !avoids_base {
        return Ok(head_only);
    }

    // Otherwise mark everything reachable from base. Purely graph-based, so the
    // outcome can't hinge on the order commits happen to sort in.
    let mut on_base = HashSet::from([base.id.clone()]);
    let mut stack = vec![base.clone()];
    while let Some(commit) = stack.pop() {
        for parent_id in &commit.parent_ids {
            if on_base.contains(parent_id) {
                continue;
            }
            let Some(parent) = get_by_hash(repo, &parent_id.parse()?)? else {
                continue;
            };
            on_base.insert(parent.id.clone());
            stack.push(parent);
        }
    }

    Ok(walk_back_from(repo, head, &on_base)?.0)
}

/// Whether the commit `ancestor_id` is `descendant` or in its history. The walk stops as soon as
/// it reaches `ancestor_id`.
pub(crate) fn is_ancestor(
    repo: &LocalRepository,
    ancestor_id: &str,
    descendant: &Commit,
) -> Result<bool, OxenError> {
    let mut seen = HashSet::from([descendant.id.clone()]);
    let mut stack = vec![descendant.clone()];
    while let Some(commit) = stack.pop() {
        if commit.id == ancestor_id {
            return Ok(true);
        }
        for parent_id in &commit.parent_ids {
            if seen.insert(parent_id.clone())
                && let Some(parent) = get_by_hash(repo, &parent_id.parse()?)?
            {
                stack.push(parent);
            }
        }
    }
    Ok(false)
}

/// The commits reachable from `head` without passing through a commit in `stop`, newest first,
/// and whether that walk reached a commit with no parents or with a parent missing from the
/// store, which is where a path that avoids every commit in `stop` ends.
fn walk_back_from(
    repo: &LocalRepository,
    head: &Commit,
    stop: &HashSet<String>,
) -> Result<(Vec<Commit>, bool), OxenError> {
    let mut heap = BinaryHeap::new();
    let mut seen = HashSet::new();
    let mut results = vec![];
    let mut reached_end = false;

    if !stop.contains(&head.id) {
        seen.insert(head.id.clone());
        heap.push(TimestampedCommit(head.clone()));
    }

    while let Some(TimestampedCommit(commit)) = heap.pop() {
        reached_end |= commit.parent_ids.is_empty();
        for parent_id in &commit.parent_ids {
            // A stop parent (and everything above it) is left out.
            if stop.contains(parent_id) || seen.contains(parent_id) {
                continue;
            }
            let Some(parent) = get_by_hash(repo, &parent_id.parse()?)? else {
                reached_end = true;
                continue;
            };
            seen.insert(parent.id.clone());
            heap.push(TimestampedCommit(parent));
        }
        results.push(commit);
    }

    Ok((results, reached_end))
}

/// The commits a client that holds `base` and its history downloads to reach `head`: `base`
/// first, then every commit reachable from `head` but not from `base`, oldest first, ending with
/// `head`. `head` is listed even when `base` already reaches it, so a client that holds only part
/// of that history still receives the commit it asked for.
pub fn list_for_download(
    repo: &LocalRepository,
    base: &Commit,
    head: &Commit,
) -> Result<Vec<Commit>, OxenError> {
    let mut commits = vec![base.clone()];
    if head.id == base.id {
        return Ok(commits);
    }
    let head_only = list_head_only(repo, base, head)?;
    if head_only.is_empty() {
        commits.push(head.clone());
    } else {
        commits.extend(head_only.into_iter().rev());
    }
    Ok(commits)
}

/// Retrieve entries with filepaths matching a provided glob pattern
pub fn search_entries(
    repo: &LocalRepository,
    commit: &Commit,
    pattern: impl AsRef<str>,
) -> Result<HashSet<PathBuf>, OxenError> {
    let pattern = pattern.as_ref();
    let pattern = Pattern::new(pattern)?;

    let mut results = HashSet::new();
    let tree = repositories::tree::get_root_with_children(repo, commit)?
        .ok_or_else(|| OxenError::basic_str("Root not found"))?;
    let (files, _) = repositories::tree::list_files_and_dirs(&tree)?;
    for file in files {
        let path = file.dir.join(file.file_node.name());
        if pattern.matches_path(&path) {
            results.insert(path);
        }
    }
    Ok(results)
}

fn push_unvisited_parents(
    repo: &LocalRepository,
    commit: &Commit,
    visited: &HashSet<String>,
    heap: &mut BinaryHeap<TimestampedCommit>,
) -> Result<(), OxenError> {
    for parent_id in &commit.parent_ids {
        if let Some(parent) = repositories::revisions::get(repo, parent_id.clone())?
            && !visited.contains(&parent.id)
        {
            heap.push(TimestampedCommit(parent));
        }
    }
    Ok(())
}

/// Get one page of the commits in `commit`'s history that changed `path` (a file or directory),
/// newest first. The walk stops one commit past the page, so the page reports whether a later one
/// exists rather than counting the whole history.
pub fn list_by_path_from_paginated(
    repo: &LocalRepository,
    commit: &Commit,
    path: &Path,
    pagination: PaginateOpts,
) -> Result<PathHistoryPage, OxenError> {
    let _perf = crate::perf_guard!("core::commits::list_by_path_from_paginated");

    let node = repositories::tree::get_node_by_path(repo, commit, path)?.ok_or_else(|| {
        OxenError::PathNotFoundInRevision {
            path: path.to_path_buf().into(),
            revision: commit.id.clone(),
        }
    })?;
    // A path resolves through `dir_hashes` to a directory or through `read_file` to a file, so any
    // other kind here means the tree disagrees with itself rather than that the caller named
    // something absent.
    if !matches!(
        node.node,
        EMerkleTreeNode::File(_) | EMerkleTreeNode::Directory(_)
    ) {
        return Err(OxenError::InternalError(
            format!(
                "Path {path:?} in commit {} resolved to a {:?} node, expected a file or directory",
                commit.id,
                node.node.node_type()
            )
            .into(),
        ));
    }

    let skip = pagination
        .page_num
        .saturating_sub(1)
        .saturating_mul(pagination.page_size);
    let end = skip.saturating_add(pagination.page_size);
    let mut commits = Vec::new();
    let mut changed_count = 0;
    let mut has_more = false;
    let mut visited = HashSet::new();
    let mut heap = BinaryHeap::from([TimestampedCommit(commit.clone())]);

    while let Some(TimestampedCommit(current_commit)) = heap.pop() {
        if !visited.insert(current_commit.id.clone()) {
            continue;
        }

        let Some(node) = repositories::tree::get_node_by_path(repo, &current_commit, path)? else {
            continue;
        };

        let current_node_hash = node.hash;
        let last_commit_id = node.latest_commit_id()?;

        // Check if current_commit modified the file by comparing the node hash
        // with each parent's.
        let file_modified = current_commit.parent_ids.iter().try_fold(
            // No parents means the file was added in this commit.
            current_commit.parent_ids.is_empty(),
            |modified, parent_id| -> Result<bool, OxenError> {
                if modified {
                    return Ok(true);
                }
                let parent_hash = match repositories::revisions::get(repo, parent_id.clone())? {
                    Some(pc) => {
                        repositories::tree::get_node_by_path(repo, &pc, path)?.map(|n| n.hash)
                    }
                    None => None,
                };
                Ok(parent_hash != Some(current_node_hash))
            },
        )?;

        if file_modified {
            if changed_count == end {
                has_more = true;
                break;
            }
            push_unvisited_parents(repo, &current_commit, &visited, &mut heap)?;
            if changed_count >= skip {
                commits.push(current_commit);
            }
            changed_count += 1;
        } else {
            // File not modified here. Use last_commit_id to jump ahead to the
            // next commit that did, skipping intermediate unmodified commits.
            match repositories::revisions::get(repo, last_commit_id.to_string())? {
                Some(jump_commit) if !visited.contains(&jump_commit.id) => {
                    heap.push(TimestampedCommit(jump_commit));
                }
                _ => push_unvisited_parents(repo, &current_commit, &visited, &mut heap)?,
            }
        }
    }

    Ok(PathHistoryPage {
        status: StatusMessage::resource_found(),
        commits,
        page_number: pagination.page_num,
        page_size: pagination.page_size,
        has_more,
    })
}

#[cfg(test)]
mod tests {
    use std::thread::sleep;

    use super::*;
    use crate::repositories;
    use crate::repositories::verify::misaddressed_commit;
    use crate::test;

    // Writes a commit with an explicit parent and timestamp. The normal commit
    // path stamps `now()`, so this is the only way to reproduce cross-machine
    // clock skew: a parent whose timestamp is newer than its own child's.
    fn commit_at(
        repo: &LocalRepository,
        parent: &Commit,
        message: &str,
        timestamp: OffsetDateTime,
    ) -> Result<Commit, OxenError> {
        let new_commit = NewCommit {
            parent_ids: vec![parent.id.clone()],
            message: message.to_string(),
            author: "Ox".to_string(),
            email: "ox@oxen.ai".to_string(),
            timestamp,
        };
        commit_writer::write_commit_with_tree_of(repo, new_commit, parent.id.parse()?)
    }

    // Regression for the base..head skew bug: a shared ancestor must be excluded
    // even when it sorts ahead of the base tip by timestamp. `base` here is older
    // than its own parent `shared`, which only happens with clock skew across
    // machines, exactly the case an order-dependent walk gets wrong.
    #[tokio::test]
    async fn test_list_between_exclusive_skewed_timestamps() -> Result<(), OxenError> {
        test::run_one_commit_local_repo_test_async(|repo| async move {
            let shared = head_commit(&repo)?;
            let head = commit_at(
                &repo,
                &shared,
                "head",
                shared.timestamp + time::Duration::seconds(100),
            )?;
            let base = commit_at(
                &repo,
                &shared,
                "base",
                shared.timestamp - time::Duration::seconds(100),
            )?;

            let range = list_between_exclusive(&repo, &base, &head).await?;
            let ids: HashSet<String> = range.iter().map(|c| c.id.clone()).collect();
            assert_eq!(ids, HashSet::from([head.id.clone()]), "got {range:?}");
            assert!(
                !ids.contains(&shared.id),
                "shared ancestor must be excluded"
            );

            for commit in [&shared, &head, &base] {
                let stored = get_by_id(&repo, &commit.id)?.expect("the commit should be stored");
                assert!(
                    misaddressed_commit(&stored)?.is_none(),
                    "commit {} should be stored under the hash of what it stores",
                    commit.id
                );
            }
            let again = commit_at(
                &repo,
                &shared,
                "head",
                shared.timestamp + time::Duration::seconds(100),
            );
            assert!(
                matches!(again, Err(OxenError::CommitIdTaken(_))),
                "a second commit with head's id should be refused rather than overwrite it, got \
                 {again:?}"
            );
            let orphan = NewCommit {
                parent_ids: vec![MerkleHash::new(1).to_string()],
                message: "orphan".to_string(),
                author: "Ox".to_string(),
                email: "ox@oxen.ai".to_string(),
                timestamp: shared.timestamp,
            };
            let zero_padded = NewCommit {
                parent_ids: vec![format!("0{}", shared.id)],
                ..orphan.clone()
            };
            let orphan = commit_writer::ClaimedCommitNode::claim(&repo, orphan).err();
            assert!(
                matches!(orphan, Some(OxenError::RevisionNotFound(_))),
                "a commit whose parent the repository lacks should be refused, got {orphan:?}"
            );
            let zero_padded = commit_writer::ClaimedCommitNode::claim(&repo, zero_padded).err();
            assert!(
                matches!(zero_padded, Some(OxenError::InternalError(_))),
                "a parent id spelled other than as its commit's id should be refused, since the \
                 id would hash that spelling, got {zero_padded:?}"
            );

            // A dir hash copy that fails leaves no commit node behind, so a retry of the same
            // commit in the same second is not refused as a taken id.
            let blocked = NewCommit {
                parent_ids: vec![shared.id.clone()],
                message: "blocked dir hash copy".to_string(),
                author: "Ox".to_string(),
                email: "ox@oxen.ai".to_string(),
                timestamp: shared.timestamp,
            };
            let blocked_id = commit_writer::compute_commit_id(&blocked)?;
            let blocker =
                CommitMerkleTree::dir_hash_db_path_from_commit_id(&repo, &blocked_id.to_string());
            util::fs::create_dir_all(blocker.parent().expect("the dir hash path has a parent"))?;
            std::fs::write(&blocker, "a file where the dir hash copy goes")?;
            let tree_of: MerkleHash = shared.id.parse()?;
            assert!(
                commit_writer::write_commit_with_tree_of(&repo, blocked.clone(), tree_of).is_err(),
                "the dir hash copy should fail onto a file"
            );
            assert!(
                !repo.merkle_node_store().exists(&blocked_id)?,
                "a failed dir hash copy should leave no commit node behind"
            );
            std::fs::remove_file(&blocker)?;
            let retried = commit_writer::write_commit_with_tree_of(&repo, blocked, tree_of)?;
            assert_eq!(
                retried.id,
                blocked_id.to_string(),
                "the retry should store the commit under the id the failed attempt computed"
            );
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_pagination_takes_both_paths() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let mut commit_ids = Vec::new();
            for i in 0..15 {
                let file_path = repo.path.join(format!("file_{i}.txt"));
                test::write_txt_file_to_path(&file_path, format!("Content {i}"))?;
                repositories::add(&repo, &file_path).await?;
                let commit = repositories::commit(&repo, &format!("Commit {i}"))?;
                commit_ids.push(commit.id);
            }

            // Commits are ordered newest-first (C14, C13, C12, ...). skip + limit <= 10 takes the
            // forward path: skip C14, return [C13, C12].
            let (forward, _total, _cached) = list_from_paginated_impl(&repo, "main", 1, 2)?;
            let ids: Vec<&str> = forward.iter().map(|c| c.id.as_str()).collect();
            assert_eq!(ids, [&commit_ids[13], &commit_ids[12]], "forward path");

            // skip + limit > 10 takes the slow path: skip C14 down to C6, return [C5, C4].
            let (slow, _total, _cached) = list_from_paginated_impl(&repo, "main", 9, 2)?;
            let ids: Vec<&str> = slow.iter().map(|c| c.id.as_str()).collect();
            assert_eq!(ids, [&commit_ids[5], &commit_ids[4]], "slow path");

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_open_commit_count_db_shares_one_handle() -> Result<(), OxenError> {
        // RocksDB holds an exclusive lock per DB path, so a second open taken while the first is
        // still live fails outright. Overlapping callers have to be handed the same handle.
        test::run_one_commit_local_repo_test_async(|repo| async move {
            let first = open_commit_count_db(&repo)?;
            let second = open_commit_count_db(&repo)?;

            assert!(
                Arc::ptr_eq(&first, &second),
                "overlapping callers should share one commit_count handle"
            );

            let handle = Arc::downgrade(&first);
            drop(first);
            drop(second);
            assert!(
                handle.upgrade().is_some(),
                "the handle stays open after its last caller drops it"
            );
            remove_commit_count_db_from_cache_with_children(&repo.path);
            assert!(
                handle.upgrade().is_none(),
                "evicting the repository closes its warm handle"
            );

            Ok(())
        })
        .await
    }

    /// A LOCK collision is waited out rather than surfaced: the open retries while another
    /// handle holds the path LOCK, and goes through once that handle is released.
    #[tokio::test]
    async fn test_open_commit_count_db_retries_lock_collision() -> Result<(), OxenError> {
        test::run_one_commit_local_repo_test_async(|repo| async move {
            let db_path = util::fs::oxen_hidden_dir(&repo.path).join(COMMIT_COUNT_DIR);
            util::fs::create_dir_all(&db_path)?;

            // Held outside COMMIT_COUNT_DBS so the cache cannot hand this handle back and every
            // open below has to survive a real LOCK collision.
            let blocker: DB = DB::open(&opts::default(), dunce::simplified(&db_path))?;
            let collision = DB::open(&opts::default(), dunce::simplified(&db_path))
                .expect_err("a second open of a locked path must fail");
            assert!(
                db::is_lock_collision(&collision),
                "expected a LOCK collision, got: {collision}"
            );

            // The LOCK is never released here, so the open exhausts its retries. Spending the
            // whole retry window proves it waited instead of surfacing the first collision.
            let start = std::time::Instant::now();
            let err = open_commit_count_db(&repo).expect_err("open under a held LOCK must fail");
            let elapsed = start.elapsed();
            assert!(
                elapsed >= db::OPEN_RETRY_INTERVAL * (db::OPEN_RETRIES - 1),
                "open gave up after {elapsed:?}, before exhausting its retries"
            );
            let msg = err.to_string();
            assert!(
                msg.contains("LOCK") || msg.contains("lock file"),
                "expected a LOCK error, got: {msg}"
            );

            // Releasing the LOCK part way through the retry window lets the open through.
            let releaser = std::thread::spawn(move || {
                sleep(db::OPEN_RETRY_INTERVAL * 10);
                drop(blocker);
            });
            open_commit_count_db(&repo)?;
            releaser.join().expect("join releaser");

            Ok(())
        })
        .await
    }
}
