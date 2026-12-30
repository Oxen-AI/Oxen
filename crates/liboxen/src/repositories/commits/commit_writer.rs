use std::cmp::Reverse;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;

use indicatif::{ProgressBar, ProgressStyle};
use parking_lot::Mutex;
use rocksdb::DB;
use std::path::PathBuf;
use std::str;
use std::sync::LazyLock;
use std::time::Duration;
use std::time::Instant;
use time::OffsetDateTime;

use crate::config::UserConfig;
use crate::constants::DEFAULT_BRANCH_NAME;
use crate::constants::HEAD_FILE;
use crate::constants::MERGE_HEAD_FILE;
use crate::constants::ORIG_HEAD_FILE;
use crate::core::db;
use crate::core::db::key_val::str_val_db;
use crate::core::db::merkle_node::{MerkleNodeDB, NodeBatch};
use crate::core::refs::with_ref_manager;
use crate::core::staged::get_staged_db_manager;
use crate::core::v_latest::index::CommitMerkleTree;
use crate::error::OxenError;
use crate::model::MerkleHash;
use crate::model::MerkleTreeNodeType;
use crate::model::NewCommit;
use crate::model::NewCommitBody;
use crate::model::merkle_tree::node::EMerkleTreeNode;
use crate::model::merkle_tree::node::StagedMerkleTreeNode;
use crate::model::merkle_tree::node::VNode;
use crate::model::merkle_tree::node::commit_node::CommitNodeOpts;
use crate::model::merkle_tree::node::dir_node::DirNodeOpts;
use crate::model::merkle_tree::node::vnode::VNodeOpts;
use crate::model::{Commit, LocalRepository, StagedEntryStatus};
use crate::repositories::tree::list_nodes_from_paths;

use crate::util::hasher;
use crate::util::progress_bar::FinishOnDropProgressBar;
use crate::{repositories, util};

use crate::model::merkle_tree::node::MerkleTreeNode;
use crate::model::merkle_tree::node::{CommitNode, DirNode};

/// Persist one path→hash entry into a commit's dir_hash_db.
///
/// Keys are canonicalized to forward slashes so a directory is looked up by the same path on
/// every platform, keeping a Windows client (which writes `\` separators into `PathBuf`) and
/// a Linux server agreeing on directory keys. A trailing separator is dropped, so `dir/` and
/// `dir` are one key rather than two entries a later commit can disagree on.
fn put_dir_hash(dir_hash_db: &DB, path: &Path, hash: &MerkleHash) -> Result<(), OxenError> {
    match path.to_str() {
        Some(path_str) => str_val_db::put(
            dir_hash_db,
            util::fs::to_unix_str(path_str).trim_end_matches('/'),
            &hash.to_string(),
        )?,
        None => log::error!("Failed to convert path to string: {path:?}"),
    }
    Ok(())
}

fn put_dir_hashes(
    dir_hash_db: &DB,
    dir_hashes: &HashMap<PathBuf, MerkleHash>,
) -> Result<(), OxenError> {
    for (path, hash) in dir_hashes {
        put_dir_hash(dir_hash_db, path, hash)?;
    }
    Ok(())
}

/// The commit ids this process is writing, each with the path of the repository it is writing in.
static COMMIT_IDS_IN_FLIGHT: LazyLock<Mutex<HashSet<(PathBuf, MerkleHash)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// One commit's hold on its id while the commit is written, released on drop.
struct CommitIdClaim {
    repo_path: PathBuf,
    commit_id: MerkleHash,
}

impl CommitIdClaim {
    /// Claims `commit_id` in `repo`, or returns [`OxenError::CommitIdTaken`] when another commit in
    /// this process is writing it or the repository already holds it. Keep the claim until the
    /// commit node is written.
    fn new(repo: &LocalRepository, commit_id: MerkleHash) -> Result<Self, OxenError> {
        if !COMMIT_IDS_IN_FLIGHT
            .lock()
            .insert((repo.path.clone(), commit_id))
        {
            return Err(OxenError::CommitIdTaken(commit_id));
        }
        // Built only once the insert succeeds, since dropping it removes the entry.
        let claim = Self {
            repo_path: repo.path.clone(),
            commit_id,
        };
        if repo.merkle_node_store().exists(&commit_id)? {
            return Err(OxenError::CommitIdTaken(commit_id));
        }
        Ok(claim)
    }
}

impl Drop for CommitIdClaim {
    fn drop(&mut self) {
        COMMIT_IDS_IN_FLIGHT
            .lock()
            .remove(&(self.repo_path.clone(), self.commit_id));
    }
}

/// A commit node whose id [`compute_commit_id`] recomputes from the fields it stores, with a claim
/// on that id that lasts until it is dropped.
pub(crate) struct ClaimedCommitNode {
    node: CommitNode,
    _claim: CommitIdClaim,
}

impl ClaimedCommitNode {
    /// The commit node `new_commit` describes, with its id claimed in `repo`. Returns
    /// [`OxenError::CommitIdTaken`] when another commit holds the id, and
    /// [`OxenError::RevisionNotFound`] when `repo` lacks one of its parents, and an error when a
    /// parent id is not written the way a commit id displays. Keep the result until the node is
    /// written.
    pub(crate) fn claim(repo: &LocalRepository, new_commit: NewCommit) -> Result<Self, OxenError> {
        let hash = compute_commit_id(&new_commit)?;
        let mut parent_ids = Vec::with_capacity(new_commit.parent_ids.len());
        for id in &new_commit.parent_ids {
            let parent: MerkleHash = id.parse()?;
            // The id hashes each parent id as written while the node stores the parsed hash, so
            // any other spelling would store the commit under an id its fields do not produce.
            if parent.to_string() != *id {
                return Err(OxenError::internal_error(format!(
                    "Parent commit id '{id}' is not written as '{parent}'"
                )));
            }
            if !repo.merkle_node_store().exists(&parent)? {
                return Err(OxenError::RevisionNotFound(id.as_str().into()));
            }
            parent_ids.push(parent);
        }
        let claim = CommitIdClaim::new(repo, hash)?;
        let node = CommitNode::new(CommitNodeOpts {
            hash,
            parent_ids,
            email: new_commit.email,
            author: new_commit.author,
            message: new_commit.message,
            timestamp: new_commit.timestamp,
        })?;
        Ok(Self {
            node,
            _claim: claim,
        })
    }

    pub(crate) fn node(&self) -> &CommitNode {
        &self.node
    }
}

/// Writes the commit `new_commit` describes with the tree of the commit `tree_of`, and returns it.
/// Moves no ref.
pub(crate) fn write_commit_with_tree_of(
    repo: &LocalRepository,
    new_commit: NewCommit,
    tree_of: MerkleHash,
) -> Result<Commit, OxenError> {
    let tree_commit = CommitMerkleTree::read_depth(repo, &tree_of, 0)?
        .ok_or_else(|| OxenError::RevisionNotFound(tree_of.to_string().into()))?;
    let root_dir = repositories::tree::get_root_dir(&tree_commit)?.dir()?;
    let claimed = ClaimedCommitNode::claim(repo, new_commit)?;
    let node = claimed.node();
    // Copy `tree_of`'s path -> dir hash mapping so path-based tree lookups work for the new commit.
    // It goes first, so a failed copy leaves no commit node behind to block a retry.
    repositories::tree::cp_dir_hashes_to(repo, tree_of, *node.hash())?;
    let mut commit_db =
        MerkleNodeDB::open_read_write(repo.merkle_node_store(), node, Some(tree_of))?;
    // The tree is content-addressed, so the new commit's tree equals `tree_of`'s tree without any
    // tree rebuild or copy.
    commit_db.add_child(&root_dir)?;
    commit_db.close()?;
    Ok(node.to_commit())
}

#[derive(Clone)]
pub struct EntryVNode {
    pub id: MerkleHash,
    pub entries: Vec<StagedMerkleTreeNode>,
    pub removed_entries: Vec<StagedMerkleTreeNode>,
    /// The parent commit has a vnode with this id in the same directory, and every entry carries
    /// over from it unchanged, so the stored vnode already holds exactly these entries.
    unchanged: bool,
}

impl std::fmt::Debug for EntryVNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "EntryVNode {{ id: {:?}, entries: {} }}",
            self.id,
            self.entries
                .iter()
                .map(|e| e.node.to_string())
                .collect::<Vec<String>>()
                .join(", ")
        )
    }
}

impl EntryVNode {
    pub fn new(id: MerkleHash) -> Self {
        EntryVNode {
            id,
            entries: vec![],
            removed_entries: vec![],
            unchanged: false,
        }
    }
}

pub fn commit(repo: &LocalRepository, message: impl AsRef<str>) -> Result<Commit, OxenError> {
    let cfg = UserConfig::get()?;
    commit_with_cfg(repo, message, &cfg, &default_commit_progress_bar())
}

/// A default style spinner with a 100ms tick rate. Callers must set the message.
/// NOTE: ProgressBar uses interior mutibility.
pub(crate) fn default_commit_progress_bar() -> FinishOnDropProgressBar {
    let commit_progress_bar = ProgressBar::new_spinner();
    commit_progress_bar.set_style(ProgressStyle::default_spinner());
    commit_progress_bar.enable_steady_tick(Duration::from_millis(100));
    FinishOnDropProgressBar(commit_progress_bar)
}

pub(crate) fn commit_with_cfg(
    repo: &LocalRepository,
    message: impl AsRef<str>,
    cfg: &UserConfig,
    commit_progress_bar: &ProgressBar,
) -> Result<Commit, OxenError> {
    // time the commit
    let start_time = Instant::now();
    let message = message.as_ref();

    // Read all the staged entries
    let (dir_entries, total_changes, staged_snapshot) =
        get_staged_db_manager(repo)?.read_staged_entries_for_commit(commit_progress_bar)?;
    commit_progress_bar.set_message(format!("Committing {total_changes} changes"));

    log::debug!("got dir entries: {:?}", dir_entries.len());

    if dir_entries.is_empty() {
        return Err(OxenError::NoChanges);
    }

    // let mut dir_tree = entries_to_dir_tree(&dir_entries)?;
    // dir_tree.print();

    // println!("🫧======================🫧");

    let new_commit = NewCommitBody {
        message: message.to_string(),
        author: cfg.name.clone(),
        email: cfg.email.clone(),
    };
    let branch = repositories::branches::current_branch(repo)?;
    let maybe_branch_name = branch.map(|b| b.name);
    let commit = commit_dir_entries_new(repo, dir_entries, &new_commit)?;

    // Unstage what the commit took, keeping anything staged or restaged since it was read
    get_staged_db_manager(repo)?.remove_unchanged(&staged_snapshot)?;

    // Write HEAD file and update branch
    let head_path = util::fs::oxen_hidden_dir(&repo.path).join(HEAD_FILE);
    log::debug!("Looking for HEAD file at {head_path:?}");

    let commit_id = commit.id.to_owned();
    let branch_name = maybe_branch_name.unwrap_or(DEFAULT_BRANCH_NAME.to_string());
    let head_path_exists = head_path.exists();

    with_ref_manager(repo, |manager| {
        if !head_path_exists {
            log::debug!("HEAD file does not exist, creating new branch");
            manager.set_head(&branch_name)?;
            manager.set_branch_commit_id(&branch_name, &commit_id)?;
        }
        manager.set_head_commit_id(&commit_id)
    })?;

    // Print that we finished
    println!(
        "🐂 commit {} in {}",
        commit,
        humantime::format_duration(Duration::from_millis(
            start_time.elapsed().as_millis() as u64
        ))
    );

    Ok(commit)
}

/// Commit `dir_entries` on top of `base`'s tree as a merge of `merge` into `base`, whose parents
/// are `base` then `merge`
pub(crate) fn commit_dir_entries_with_parents(
    repo: &LocalRepository,
    base: &Commit,
    merge: &Commit,
    dir_entries: HashMap<PathBuf, Vec<StagedMerkleTreeNode>>,
    new_commit: &NewCommitBody,
) -> Result<Commit, OxenError> {
    let parent_commits = vec![base.id.clone(), merge.id.clone()];
    let message = &new_commit.message;

    let dir_entries = with_parent_dirs(dir_entries);
    let directories = dir_entries
        .keys()
        .map(|path| path.to_path_buf())
        .collect::<Vec<_>>();

    log::debug!("collecting existing nodes for directories: {directories:?}");

    let existing_nodes = list_nodes_from_paths(repo, base, &directories)?;

    log::debug!(
        "existing nodes (count: {}) {:?}",
        existing_nodes.len(),
        existing_nodes.keys()
    );

    // Sort children and split into VNodes
    let vnode_entries = split_into_vnodes(repo, &dir_entries, &existing_nodes, new_commit)?;

    let timestamp = OffsetDateTime::now_utc();

    let new_commit = create_commit_data(repo, message, timestamp, parent_commits, new_commit)?;
    let claimed = ClaimedCommitNode::claim(repo, new_commit)?;
    let node = claimed.node();
    let commit_id = *node.hash();

    let opts = db::key_val::opts::default();
    let commit_id_string = format!("{commit_id}").to_string();
    let dir_hash_db_path =
        CommitMerkleTree::dir_hash_db_path_from_commit_id(repo, &commit_id_string);
    let dir_hash_db: DB = DB::open(&opts, dunce::simplified(&dir_hash_db_path))?;

    let dir_hashes = CommitMerkleTree::dir_hashes(repo, base)?;
    let commit_db =
        MerkleNodeDB::open_read_write(repo.merkle_node_store(), node, Some(base.hash()?))?;
    write_commit_entries(
        repo,
        commit_id,
        commit_db,
        &dir_hash_db,
        &dir_hashes,
        &vnode_entries,
    )?;

    Ok(node.to_commit())
}

pub fn commit_dir_entries_new(
    repo: &LocalRepository,
    dir_entries: HashMap<PathBuf, Vec<StagedMerkleTreeNode>>,
    new_commit: &NewCommitBody,
) -> Result<Commit, OxenError> {
    let message = &new_commit.message;
    // if the HEAD commit exists, we have parents
    // otherwise this is the first commit
    let maybe_head_commit = repositories::commits::head_commit_maybe(repo)?;

    let mut parent_ids = vec![];
    if let Some(parent) = &maybe_head_commit {
        parent_ids.push(parent.hash()?);
    }

    let dir_entries = with_parent_dirs(dir_entries);
    let directories = dir_entries
        .keys()
        .map(|path| path.to_path_buf())
        .collect::<Vec<_>>();
    log::debug!("new commit directories: {directories:?}");

    let mut existing_nodes: HashMap<PathBuf, MerkleTreeNode> = HashMap::new();
    if let Some(commit) = &maybe_head_commit {
        existing_nodes = list_nodes_from_paths(repo, commit, &directories)?;
    }

    // Sort children and split into VNodes
    let vnode_entries = split_into_vnodes(repo, &dir_entries, &existing_nodes, new_commit)?;

    let timestamp = OffsetDateTime::now_utc();
    let new_commit = create_commit_data(
        repo,
        message,
        timestamp,
        parent_ids.iter().map(|id| id.to_string()).collect(),
        new_commit,
    )?;

    let claimed = ClaimedCommitNode::claim(repo, new_commit)?;
    let node = claimed.node();
    let commit_id = *node.hash();

    let opts = db::key_val::opts::default();
    let commit_id_string = format!("{commit_id}").to_string();
    let dir_hash_db_path =
        CommitMerkleTree::dir_hash_db_path_from_commit_id(repo, &commit_id_string);
    let dir_hash_db: DB = DB::open(&opts, dunce::simplified(&dir_hash_db_path))?;

    let (dir_hashes, parent_id) = match &maybe_head_commit {
        Some(commit) => (
            CommitMerkleTree::dir_hashes(repo, commit)?,
            Some(commit.hash()?),
        ),
        None => (HashMap::new(), None),
    };

    let commit_db = MerkleNodeDB::open_read_write(repo.merkle_node_store(), node, parent_id)?;

    write_commit_entries(
        repo,
        commit_id,
        commit_db,
        &dir_hash_db,
        &dir_hashes,
        &vnode_entries,
    )?;

    // Remove all the directories that are staged for removal
    cache_invalidate_dir_hash_db(&dir_hash_db, dir_entries.values())?;

    Ok(node.to_commit())
}

/// Adds an entry for every directory above a staged path that `dir_entries` lacks, so each staged
/// entry is reachable from the root whether or not its directories were staged with it.
fn with_parent_dirs(
    mut dir_entries: HashMap<PathBuf, Vec<StagedMerkleTreeNode>>,
) -> HashMap<PathBuf, Vec<StagedMerkleTreeNode>> {
    let mut staged_dirs: HashSet<PathBuf> = dir_entries
        .values()
        .flatten()
        .filter(|entry| matches!(entry.node.node, EMerkleTreeNode::Directory(_)))
        .filter_map(|entry| entry.node.maybe_path().ok())
        .collect();
    let dirs: Vec<PathBuf> = dir_entries.keys().cloned().collect();
    for dir in dirs {
        for (child, parent) in dir.ancestors().zip(dir.ancestors().skip(1)) {
            if staged_dirs.insert(child.to_path_buf()) {
                dir_entries
                    .entry(parent.to_path_buf())
                    .or_default()
                    .push(StagedMerkleTreeNode {
                        status: StagedEntryStatus::Added,
                        node: MerkleTreeNode::default_dir_from_path(child),
                    });
            }
        }
    }
    dir_entries
}

/// Write a commit of `dir_entries` on top of `parent`, the head the caller read the branch at.
pub(crate) fn commit_dir_entries(
    repo: &LocalRepository,
    dir_entries: HashMap<PathBuf, Vec<StagedMerkleTreeNode>>,
    new_commit: &NewCommitBody,
    parent: &Commit,
) -> Result<Commit, OxenError> {
    log::debug!("commit_dir_entries got {} entries", dir_entries.len());
    if log::max_level() == log::Level::Debug {
        for (path, entries) in &dir_entries {
            log::debug!(
                "commit_dir_entries entry {:?} with {} nodes",
                path,
                entries.len()
            );
        }
    }

    if dir_entries.is_empty() {
        return Err(OxenError::NoChanges);
    }

    let message = &new_commit.message;
    let parent_hash = parent.hash()?;

    let dir_entries = with_parent_dirs(dir_entries);
    let directories = dir_entries
        .keys()
        .map(|path| path.to_path_buf())
        .collect::<Vec<_>>();
    log::debug!("commit_dir_entries directories: {directories:?}");

    let existing_nodes = list_nodes_from_paths(repo, parent, &directories)?;

    // Sort children and split into VNodes
    let vnode_entries = split_into_vnodes(repo, &dir_entries, &existing_nodes, new_commit)?;

    let timestamp = commit_timestamp(&repo.path);
    let new_commit = NewCommit {
        parent_ids: vec![parent_hash.to_string()],
        message: message.to_string(),
        author: new_commit.author.clone(),
        email: new_commit.email.clone(),
        timestamp,
    };
    let claimed = ClaimedCommitNode::claim(repo, new_commit)?;
    let node = claimed.node();
    let commit_id = *node.hash();

    let opts = db::key_val::opts::default();
    let commit_id_string = format!("{commit_id}").to_string();
    let dir_hash_db_path =
        CommitMerkleTree::dir_hash_db_path_from_commit_id(repo, &commit_id_string);
    let dir_hash_db: DB = DB::open(&opts, dunce::simplified(&dir_hash_db_path))?;

    let dir_hashes = CommitMerkleTree::dir_hashes(repo, parent)?;

    let commit_db = MerkleNodeDB::open_read_write(repo.merkle_node_store(), node, None)?;
    write_commit_entries(
        repo,
        commit_id,
        commit_db,
        &dir_hash_db,
        &dir_hashes,
        &vnode_entries,
    )?;

    // Remove all the directories that are staged for removal
    cache_invalidate_dir_hash_db(&dir_hash_db, dir_entries.values())?;

    Ok(node.to_commit())
}

fn node_data_to_staged_node(
    base_dir: impl AsRef<Path>,
    node: &MerkleTreeNode,
) -> Result<Option<StagedMerkleTreeNode>, OxenError> {
    let base_dir = base_dir.as_ref();
    match node.node.node_type() {
        MerkleTreeNodeType::Dir => {
            let mut dir_node = node.dir()?;
            let path = base_dir.join(dir_node.name());
            dir_node.set_name(path.to_str().unwrap());
            Ok(Some(StagedMerkleTreeNode {
                status: StagedEntryStatus::Unmodified,
                node: MerkleTreeNode::from_dir(dir_node),
            }))
        }
        MerkleTreeNodeType::File => {
            let mut file_node = node.file()?;
            let path = base_dir.join(file_node.name());
            file_node.set_name(path.to_str().unwrap());
            Ok(Some(StagedMerkleTreeNode {
                status: StagedEntryStatus::Unmodified,
                node: MerkleTreeNode::from_file(file_node),
            }))
        }
        _ => Ok(None),
    }
}

fn get_node_dir_children(
    base_dir: impl AsRef<Path>,
    node: &MerkleTreeNode,
) -> Result<HashSet<StagedMerkleTreeNode>, OxenError> {
    let dir_children = repositories::tree::list_files_and_folders(node)?;
    let children = dir_children
        .into_iter()
        .flat_map(|child| node_data_to_staged_node(&base_dir, &child))
        .flatten()
        .collect();

    Ok(children)
}

/// Splits each staged directory's children into vnodes with their ids, and maps each directory to
/// its removed children.
#[allow(clippy::type_complexity)]
fn split_into_vnodes(
    repo: &LocalRepository,
    entries: &HashMap<PathBuf, Vec<StagedMerkleTreeNode>>,
    existing_nodes: &HashMap<PathBuf, MerkleTreeNode>,
    new_commit: &NewCommitBody,
) -> Result<HashMap<PathBuf, (Vec<EntryVNode>, Vec<StagedMerkleTreeNode>)>, OxenError> {
    let mut results: HashMap<PathBuf, (Vec<EntryVNode>, Vec<StagedMerkleTreeNode>)> =
        HashMap::new();

    if log::max_level() == log::Level::Debug {
        log::debug!("split_into_vnodes new_commit: {:?}", new_commit.message);
        log::debug!("split_into_vnodes entries keys: {:?}", entries.keys());
        log::debug!(
            "split_into_vnodes existing_nodes keys: {:?}",
            existing_nodes.keys()
        );
    }

    // Deepest directories first, so a directory's id is known before its parent's vnodes hash it
    let mut directories: Vec<_> = entries.iter().collect();
    directories.sort_by_key(|(directory, _)| Reverse(directory.components().count()));
    let mut dir_ids = HashMap::new();

    // Create the VNode buckets per directory
    for (directory, new_children) in directories {
        let mut children = HashSet::new();
        let mut removed_children = HashSet::new();

        // Lookup children in the existing merkle tree
        if let Some(existing_node) = existing_nodes.get(directory) {
            log::debug!("got existing node for {directory:?}");
            children = get_node_dir_children(directory, existing_node)?;
            log::debug!(
                "got {} existing children for dir {:?}",
                children.len(),
                directory
            );
        } else {
            log::debug!("no existing node for {directory:?}");
        };

        log::debug!("new_children {}", new_children.len());

        // Update the children with the new entries from status
        for child in new_children.iter() {
            log::debug!(
                "new_child {:?} {:?}",
                child.node.node.node_type(),
                child.node.maybe_path()
            );

            // Overwrite the existing child
            // if add or modify, replace the child
            // if remove, remove the child
            if let Ok(child_path) = child.node.maybe_path()
                && child_path != Path::new("")
            {
                // Defensive normalization: staged entries should already carry full
                // repo-relative paths (set during rm staging), but if a leaf-only
                // name slips through, reconstruct the full path so that HashSet
                // lookups (which compare via maybe_path) match existing children
                // from `node_data_to_staged_node`.
                let needs_prefix =
                    !directory.as_os_str().is_empty() && !child_path.starts_with(directory);
                let child = if needs_prefix {
                    let full_path = directory.join(&child_path);
                    let mut prefixed = child.clone();
                    match &mut prefixed.node.node {
                        EMerkleTreeNode::Directory(dn) => {
                            dn.set_name(full_path.to_str().unwrap());
                        }
                        EMerkleTreeNode::File(fn_) => {
                            fn_.set_name(full_path.to_str().unwrap());
                        }
                        _ => {}
                    }
                    prefixed
                } else {
                    child.clone()
                };

                match child.status {
                    StagedEntryStatus::Removed => {
                        log::debug!(
                            "removing child {:?} {:?} (was {:?})",
                            child.node.node.node_type(),
                            child.node.maybe_path().unwrap(),
                            child_path
                        );
                        children.remove(&child);
                        removed_children.insert(child);
                    }
                    _ => {
                        log::debug!(
                            "replacing child {:?} {:?} (was {:?})",
                            child.node.node.node_type(),
                            child.node.maybe_path().unwrap(),
                            child_path
                        );
                        log::debug!("replaced child {}", child.node);
                        children.replace(child);
                    }
                }
            }
        }

        // Log the children
        if log::max_level() == log::Level::Debug {
            for child in children.iter() {
                log::debug!(
                    "child populated {:?} {:?} status {:?}",
                    child.node.node.node_type(),
                    child.node.maybe_path().unwrap(),
                    child.status
                );
            }
        }

        // Compute number of vnodes based on the repo's vnode size and number of children
        let total_children = children.len();
        let vnode_size = repo.vnode_size();
        let num_vnodes = (total_children as f32 / vnode_size as f32).ceil() as u128;
        // Antoher way to do it would be log2(N / 10000) if we wanted it to scale more logarithmically
        // let num_vnodes = (total_children as f32 / 10000_f32).log2();
        // let num_vnodes = 2u128.pow(num_vnodes.ceil() as u32);
        log::debug!(
            "{num_vnodes} VNodes for {total_children} children in {directory:?} with vnode size {vnode_size}"
        );
        let mut vnode_children: Vec<EntryVNode> =
            vec![EntryVNode::new(MerkleHash::new(0)); num_vnodes as usize];
        let parent_vnode_ids: HashSet<MerkleHash> = existing_nodes
            .get(directory)
            .map(|node| {
                node.children
                    .iter()
                    .filter(|child| matches!(child.node, EMerkleTreeNode::VNode(_)))
                    .map(|child| child.hash)
                    .collect()
            })
            .unwrap_or_default();

        // Split entries into vnodes
        for child in children.into_iter() {
            // let bucket = child.node.hash.to_u128() % num_vnodes;
            let bucket = hasher::hash_buffer_128bit(
                child
                    .node
                    .maybe_path()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .as_bytes(),
            ) % num_vnodes;
            vnode_children[bucket as usize].entries.push(child.clone());
        }

        // Sort the entries in the vnode by path to make searching for entries faster
        for vnode in vnode_children.iter_mut() {
            vnode.entries.sort_by(|a, b| {
                a.node
                    .maybe_path()
                    .unwrap()
                    .cmp(&b.node.maybe_path().unwrap())
            });
            vnode.id = vnode_id(directory, &vnode.entries, &dir_ids)?;
            // Entries the commit leaves alone were read from the parent's vnodes, so a parent vnode
            // with this id holds exactly them. A staged subdirectory still has to be written.
            let mut unchanged = parent_vnode_ids.contains(&vnode.id);
            for entry in &vnode.entries {
                if !unchanged {
                    break;
                }
                unchanged = entry.status == StagedEntryStatus::Unmodified
                    && !(entry.node.is_dir() && entries.contains_key(&entry.node.maybe_path()?));
            }
            vnode.unchanged = unchanged;
        }
        dir_ids.insert(directory.to_owned(), dir_id(directory, &vnode_children));

        let removed_children = removed_children.iter().cloned().collect();
        results.insert(directory.to_owned(), (vnode_children, removed_children));
    }

    log::debug!(
        "split_into_vnodes results: {:?} for commit {}",
        results.len(),
        new_commit.message
    );
    if log::max_level() == log::Level::Debug {
        for (dir, (vnodes, _)) in results.iter_mut() {
            log::debug!("dir {:?} has {} vnodes", dir, vnodes.len());
            for vnode in vnodes.iter_mut() {
                log::debug!("  vnode {} has {} entries", vnode.id, vnode.entries.len());
                for entry in vnode.entries.iter() {
                    log::debug!(
                        "    entry {:?} [{}] `{:?}` with status {:?}",
                        entry.node.node.node_type(),
                        entry.node.node.hash(),
                        entry.node.maybe_path(),
                        entry.status
                    );
                }
            }
        }
    }

    Ok(results)
}

/// Leads every vnode id's hash input, which then never matches an input the earlier rule hashed
/// (those start with `vnode`).
const VNODE_ID_TAG: &[u8] = b"oxen vnode id v2";
/// Leads every directory id's hash input, which then never matches an input the earlier rule hashed
/// (those start with `dir`).
const DIR_ID_TAG: &[u8] = b"oxen dir id v2";

/// A vnode's id, a hash of its directory's path and each entry's type, name, and contents: a file's
/// combined hash and modification time, or a directory's id, taken from `dir_ids` when the
/// directory is staged.
fn vnode_id(
    directory: &Path,
    entries: &[StagedMerkleTreeNode],
    dir_ids: &HashMap<PathBuf, MerkleHash>,
) -> Result<MerkleHash, OxenError> {
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    hasher.update(VNODE_ID_TAG);
    update_with_len(&mut hasher, util::fs::to_unix_str(directory).as_bytes());
    hasher.update(&(entries.len() as u64).to_le_bytes());
    for entry in entries {
        let path = entry.node.maybe_path()?;
        hasher.update(&[entry.node.node.node_type().to_u8()]);
        update_with_len(
            &mut hasher,
            path.file_name().unwrap_or_default().as_encoded_bytes(),
        );
        match &entry.node.node {
            EMerkleTreeNode::File(file_node) => {
                hasher.update(&file_node.combined_hash().to_le_bytes());
                hasher.update(&file_node.last_modified_seconds().to_le_bytes());
                hasher.update(&file_node.last_modified_nanoseconds().to_le_bytes());
            }
            EMerkleTreeNode::Directory(_) => {
                let id = dir_ids.get(&path).copied().unwrap_or(entry.node.hash);
                hasher.update(&id.to_le_bytes());
            }
            node => {
                return Err(OxenError::internal_error(format!(
                    "A vnode cannot hold a {:?} node",
                    node.node_type()
                )));
            }
        }
    }
    Ok(MerkleHash::new(hasher.digest128()))
}

/// A directory's id, a hash of its path and its vnodes' ids in bucket order.
fn dir_id(directory: &Path, vnodes: &[EntryVNode]) -> MerkleHash {
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    hasher.update(DIR_ID_TAG);
    update_with_len(&mut hasher, util::fs::to_unix_str(directory).as_bytes());
    hasher.update(&(vnodes.len() as u64).to_le_bytes());
    for vnode in vnodes {
        hasher.update(&vnode.id.to_le_bytes());
    }
    MerkleHash::new(hasher.digest128())
}

/// Feeds `bytes` to `hasher` after their length, so no two sequences of fields hash the same bytes.
fn update_with_len(hasher: &mut xxhash_rust::xxh3::Xxh3, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

pub fn compute_commit_id(new_commit: &NewCommit) -> Result<MerkleHash, OxenError> {
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    hasher.update(b"commit");
    hasher.update(format!("{:?}", new_commit.parent_ids).as_bytes());
    hasher.update(new_commit.message.as_bytes());
    hasher.update(new_commit.author.as_bytes());
    hasher.update(new_commit.email.as_bytes());
    hasher.update(&new_commit.timestamp.unix_timestamp().to_le_bytes());
    Ok(MerkleHash::new(hasher.digest128()))
}

fn write_commit_entries(
    repo: &LocalRepository,
    commit_id: MerkleHash,
    mut commit_db: MerkleNodeDB,
    dir_hash_db: &DB,
    dir_hashes: &HashMap<PathBuf, MerkleHash>,
    entries: &HashMap<PathBuf, (Vec<EntryVNode>, Vec<StagedMerkleTreeNode>)>,
) -> Result<(), OxenError> {
    // Start from the parent's directory hashes, which already hold every directory this commit
    // carries over unchanged
    put_dir_hashes(dir_hash_db, dir_hashes)?;

    // Write the root dir, then recurse into the vnodes and subdirectories
    let mut total_written = 0;
    let root_path = PathBuf::from("");
    let dir_node = compute_dir_node(repo, commit_id, entries, dir_hashes, &root_path)?;
    commit_db.add_child(&dir_node)?;
    total_written += 1;

    put_dir_hash(dir_hash_db, &root_path, dir_node.hash())?;
    let dir_db =
        MerkleNodeDB::open_read_write(repo.merkle_node_store(), &dir_node, Some(commit_id))?;
    // Every node is added after its children, so a batch written alone leaves no node listing a
    // child that is missing from the store.
    let mut batch = NodeBatch::new(repo.merkle_node_store());
    r_create_dir_node(
        repo,
        commit_id,
        dir_db,
        &mut batch,
        dir_hash_db,
        dir_hashes,
        entries,
        root_path,
        &mut total_written,
    )?;
    batch.push(commit_db)?;
    batch.finish()?;

    // The dir_hash_db was pre-populated from the previous commit, so
    // removed directories still have stale entries that must be deleted;
    // otherwise tree lookups will find the old subtree.
    cache_invalidate_dir_hash_db(dir_hash_db, entries.iter().map(|(_, (_, removed))| removed))
}

/// Perform cache-invalidation: remove dir_hash entries for directories that were removed.
/// The `entries` are staged files. This removes every directory that is staged for removal
/// from the supplied `dir_hash_db`.
fn cache_invalidate_dir_hash_db<'a>(
    dir_hash_db: &DB,
    entries: impl Iterator<Item = &'a Vec<StagedMerkleTreeNode>>,
) -> Result<(), OxenError> {
    for removed_children in entries {
        for child in removed_children {
            if child.status == StagedEntryStatus::Removed
                && let EMerkleTreeNode::Directory(dir_node) = &child.node.node
            {
                let child_path = PathBuf::from(dir_node.name());
                // `child_path` already contains the full relative path
                // (e.g., "annotations/train"), so use it directly as the key
                let path_str = util::fs::to_unix_str(&child_path);
                // Spelled as `put_dir_hash` writes keys, without a trailing separator.
                let path_str = path_str.trim_end_matches('/');
                log::debug!("deleting removed dir hash: {path_str}");
                str_val_db::delete(dir_hash_db, path_str)?;
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn r_create_dir_node(
    repo: &LocalRepository,
    commit_id: MerkleHash,
    mut dir_db: MerkleNodeDB,
    batch: &mut NodeBatch,
    dir_hash_db: &DB,
    dir_hashes: &HashMap<PathBuf, MerkleHash>,
    entries: &HashMap<PathBuf, (Vec<EntryVNode>, Vec<StagedMerkleTreeNode>)>,
    path: impl AsRef<Path>,
    total_written: &mut u64,
) -> Result<(), OxenError> {
    let path = path.as_ref().to_path_buf();

    let keys = entries.keys();
    log::debug!("r_create_dir_node path {path:?} keys: {keys:?}");

    let Some((vnodes, _)) = entries.get(&path) else {
        return Err(OxenError::internal_error(format!(
            "No staged entries for directory {path:?}"
        )));
    };

    log::debug!("Processing dir {:?} with {} vnodes", path, vnodes.len());
    for vnode in vnodes.iter() {
        let opts = VNodeOpts {
            hash: vnode.id,
            num_entries: vnode.entries.len() as u64,
        };
        let vnode_obj = VNode::new(opts)?;
        dir_db.add_child(&vnode_obj)?;
        *total_written += 1;

        // log::debug!(
        //     "Processing vnode {} with {} entries",
        //     vnode.id,
        //     vnode.entries.len()
        // );

        if vnode.unchanged {
            continue;
        }

        let mut vnode_db = MerkleNodeDB::open_read_write(
            repo.merkle_node_store(),
            &vnode_obj,
            Some(dir_db.node_id),
        )?;
        for entry in vnode.entries.iter() {
            // log::debug!("Processing entry {} in vnode {}", entry.node, vnode.id);
            match &entry.node.node {
                EMerkleTreeNode::Directory(node) => {
                    // If the dir has updates, we need a new dir db
                    let dir_path = entry.node.maybe_path()?;
                    // log::debug!("Processing dir node {:?}", dir_path);
                    let dir_node = if entries.contains_key(&dir_path) {
                        let dir_node =
                            compute_dir_node(repo, commit_id, entries, dir_hashes, &dir_path)?;

                        // if let Some(vnode_db) = &mut maybe_vnode_db {
                        vnode_db.add_child(&dir_node)?;
                        *total_written += 1;
                        // }

                        // if the vnode is new, we need a new dir db
                        // let mut child_db = if maybe_vnode_db.is_some() {
                        let child_db = MerkleNodeDB::open_read_write(
                            repo.merkle_node_store(),
                            &dir_node,
                            Some(vnode.id),
                        )?;

                        r_create_dir_node(
                            repo,
                            commit_id,
                            child_db,
                            batch,
                            dir_hash_db,
                            dir_hashes,
                            entries,
                            &dir_path,
                            total_written,
                        )?;
                        dir_node
                    } else {
                        // log::debug!("r_create_dir_node skipping {:?}", dir_path);
                        // Look up the old dir node and reference it
                        let Some(old_dir_node) =
                            CommitMerkleTree::read_node(repo, node.hash(), false)?
                        else {
                            // log::debug!(
                            //     "r_create_dir_node could not read old dir node {:?}",
                            //     node.hash
                            // );
                            continue;
                        };
                        let dir_node = old_dir_node.dir()?;

                        // if let Some(vnode_db) = &mut maybe_vnode_db {
                        vnode_db.add_child(&dir_node)?;
                        *total_written += 1;
                        // }
                        // The parent's directory hashes already hold one carried over unchanged.
                        if entry.status == StagedEntryStatus::Unmodified {
                            continue;
                        }
                        dir_node
                    };

                    put_dir_hash(dir_hash_db, &dir_path, dir_node.hash())?;
                }
                EMerkleTreeNode::File(file_node) => {
                    let mut file_node = file_node.clone();
                    let file_path = PathBuf::from(&file_node.name());
                    let file_name = file_path.file_name().unwrap().to_str().unwrap();

                    // log::debug!(
                    //     "Processing file {:?} in vnode {} in commit {}",
                    //     path,
                    //     vnode.id,
                    //     commit_id
                    // );

                    // Just single file chunk for now
                    let chunks = vec![file_node.hash().to_u128()];
                    file_node.set_chunk_hashes(chunks);
                    let last_commit_id = if entry.status == StagedEntryStatus::Unmodified {
                        *file_node.last_commit_id()
                    } else {
                        commit_id
                    };
                    file_node.set_last_commit_id(&last_commit_id);
                    file_node.set_name(file_name);

                    vnode_db.add_child(&file_node)?;
                    *total_written += 1;
                    // }
                }
                _ => {
                    return Err(OxenError::basic_str(format!(
                        "r_create_dir_node found unexpected node type: {:?}",
                        entry.node
                    )));
                }
            }
        }
        batch.push(vnode_db)?;
    }
    batch.push(dir_db)?;

    log::debug!("Finished processing dir {path:?} total written {total_written} entries");

    Ok(())
}

fn get_children(
    entries: &HashMap<PathBuf, (Vec<EntryVNode>, Vec<StagedMerkleTreeNode>)>,
    dir_path: impl AsRef<Path>,
) -> Result<Vec<PathBuf>, OxenError> {
    let dir_path = dir_path.as_ref().to_path_buf();
    let mut children = vec![];

    for path in entries.keys() {
        if path.starts_with(&dir_path) {
            children.push(path.clone());
        }
    }

    Ok(children)
}

fn compute_dir_node(
    repo: &LocalRepository,
    commit_id: MerkleHash,
    entries: &HashMap<PathBuf, (Vec<EntryVNode>, Vec<StagedMerkleTreeNode>)>,
    dir_hashes: &HashMap<PathBuf, MerkleHash>,
    path: impl AsRef<Path>,
) -> Result<DirNode, OxenError> {
    let path = path.as_ref().to_path_buf();
    let Some((vnodes, _)) = entries.get(&path) else {
        return Err(OxenError::internal_error(format!(
            "No staged entries for directory {path:?}"
        )));
    };
    let hash = dir_id(&path, vnodes);

    let mut num_bytes = 0;
    // Counted from the entries this directory actually ends up holding, rather than carried
    // forward from the previous commit and adjusted. The vnodes below already hold the complete
    // post-commit child set, with removals applied.
    let mut num_entries = 0;
    let mut data_type_counts: HashMap<String, u64> = HashMap::new();
    let mut data_type_sizes: HashMap<String, u64> = HashMap::new();

    let children = get_children(entries, &path)?;
    log::debug!(
        "Aggregating dir {path:?} for [{commit_id}] with {children:?} children num_bytes {num_bytes:?} data_type_counts {data_type_counts:?}"
    );
    let head_commit_maybe = repositories::commits::head_commit_maybe(repo)?;
    if let Some(ref head_commit) = head_commit_maybe
        && let Ok(Some(old_dir_node)) =
            repositories::tree::get_dir_without_children(repo, head_commit, &path, Some(dir_hashes))
    {
        let old_dir_node = old_dir_node.dir().unwrap();
        num_bytes = old_dir_node.num_bytes();
        data_type_counts = old_dir_node.data_type_counts().clone();
        data_type_sizes = old_dir_node.data_type_sizes().clone();
    }

    for child in children.iter() {
        let Some((vnodes, removed_entries)) = entries.get(child) else {
            let err_msg = format!("compute_dir_node No entries found for directory {path:?}");
            return Err(OxenError::basic_str(err_msg));
        };
        for vnode in vnodes.iter() {
            for entry in vnode.entries.iter() {
                if path == *child {
                    num_entries += 1;
                }
                match &entry.node.node {
                    EMerkleTreeNode::Directory(_) => {}
                    EMerkleTreeNode::File(file_node) => {
                        match entry.status {
                            StagedEntryStatus::Added => {
                                num_bytes += file_node.num_bytes();
                                *data_type_counts
                                    .entry(file_node.data_type().to_string())
                                    .or_insert(0) += 1;
                                *data_type_sizes
                                    .entry(file_node.data_type().to_string())
                                    .or_insert(0) += file_node.num_bytes();
                            }
                            StagedEntryStatus::Modified => {
                                // The old size is already included in
                                // num_bytes/data_type_sizes from the parent commit.
                                // Look up the old file to compute the delta.
                                if let Some(head) = &head_commit_maybe
                                    && let Some(old_file) = repositories::tree::get_file_by_path(
                                        repo,
                                        head,
                                        path.join(file_node.name()),
                                    )?
                                {
                                    let delta =
                                        file_node.num_bytes() as i64 - old_file.num_bytes() as i64;
                                    num_bytes = (num_bytes as i64 + delta) as u64;
                                    let size_entry = data_type_sizes
                                        .entry(file_node.data_type().to_string())
                                        .or_insert(0);
                                    *size_entry = (*size_entry as i64 + delta) as u64;
                                }
                            }
                            _ => {
                                // Do nothing
                            }
                        }
                    }
                    _ => {
                        return Err(OxenError::basic_str(format!(
                            "compute_dir_node found unexpected node type: {:?}",
                            entry.node
                        )));
                    }
                }
            }
        }
        // Adjust dir node metadata for removed entries
        for entry in removed_entries.iter() {
            match &entry.node.node {
                EMerkleTreeNode::Directory(_) => {
                    // Removed entries are already absent from the vnodes num_entries counts
                }
                EMerkleTreeNode::File(file_node) => {
                    if entry.status == StagedEntryStatus::Removed {
                        num_bytes = num_bytes.saturating_sub(file_node.num_bytes());
                        if let Some(count) =
                            data_type_counts.get_mut(&file_node.data_type().to_string())
                        {
                            *count = count.saturating_sub(1);
                        }
                        if let Some(size) =
                            data_type_sizes.get_mut(&file_node.data_type().to_string())
                        {
                            *size = size.saturating_sub(file_node.num_bytes());
                        }
                    }
                }
                _ => {
                    return Err(OxenError::basic_str(format!(
                        "compute_dir_node found unexpected node type: {:?}",
                        entry.node
                    )));
                }
            }
        }
    }

    let file_name = path.file_name().unwrap_or_default().to_str().unwrap();
    log::debug!(
        "Aggregated dir {path:?} [{hash}] num_bytes {num_bytes:?} num_entries {num_entries:?} data_type_counts {data_type_counts:?}"
    );

    let node = DirNode::new(DirNodeOpts {
        name: file_name.to_owned(),
        hash,
        num_bytes,
        num_entries,
        last_commit_id: commit_id,
        last_modified_seconds: 0,
        last_modified_nanoseconds: 0,
        data_type_counts,
        data_type_sizes,
    })?;
    Ok(node)
}

fn create_merge_commit(
    repo: &LocalRepository,
    message: &str,
    timestamp: OffsetDateTime,
    new_commit: &NewCommitBody,
) -> Result<NewCommit, OxenError> {
    let hidden_dir = util::fs::oxen_hidden_dir(&repo.path);
    let merge_head_path = hidden_dir.join(MERGE_HEAD_FILE);
    let orig_head_path = hidden_dir.join(ORIG_HEAD_FILE);

    // Read parent commit ids
    let merge_commit_id = util::fs::read_from_path(&merge_head_path)?;
    let head_commit_id = util::fs::read_from_path(&orig_head_path)?;

    // Cleanup
    util::fs::remove_file(merge_head_path)?;
    util::fs::remove_file(orig_head_path)?;

    Ok(NewCommit {
        // The base first, then the merged commit, as git orders a merge's parents
        parent_ids: vec![head_commit_id, merge_commit_id],
        message: String::from(message),
        author: new_commit.author.clone(),
        email: new_commit.email.clone(),
        timestamp,
    })
}

fn is_merge_commit(repo: &LocalRepository) -> bool {
    let hidden_dir = util::fs::oxen_hidden_dir(&repo.path);
    let merge_head_path = hidden_dir.join(MERGE_HEAD_FILE);
    merge_head_path.exists()
}

fn create_commit_data(
    repo: &LocalRepository,
    message: &str,
    timestamp: OffsetDateTime,
    parent_commits: Vec<String>,
    new_commit: &NewCommitBody,
) -> Result<NewCommit, OxenError> {
    if is_merge_commit(repo) {
        create_merge_commit(repo, message, timestamp, new_commit)
    } else {
        Ok(NewCommit {
            parent_ids: parent_commits,
            message: message.to_string(),
            author: new_commit.author.clone(),
            email: new_commit.email.clone(),
            timestamp,
        })
    }
}

// Timestamps tests pin for the commits `commit_dir_entries` makes in a repository, keyed by
// repository path so a pin only affects the test that set it.
#[cfg(test)]
static PINNED_COMMIT_TIMESTAMPS: LazyLock<Mutex<HashMap<PathBuf, OffsetDateTime>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Makes every commit `commit_dir_entries` makes in the repository at `repo_path` carry
/// `timestamp`.
#[cfg(test)]
pub(crate) fn pin_commit_timestamp(repo_path: &Path, timestamp: OffsetDateTime) {
    PINNED_COMMIT_TIMESTAMPS
        .lock()
        .insert(repo_path.to_path_buf(), timestamp);
}

/// Lets commits in the repository at `repo_path` carry the current time again.
#[cfg(test)]
pub(crate) fn unpin_commit_timestamp(repo_path: &Path) {
    PINNED_COMMIT_TIMESTAMPS.lock().remove(repo_path);
}

/// The time a commit `commit_dir_entries` makes in the repository at `repo_path` records.
#[cfg(not(test))]
fn commit_timestamp(_repo_path: &Path) -> OffsetDateTime {
    OffsetDateTime::now_utc()
}

/// The time a commit `commit_dir_entries` makes in the repository at `repo_path` records: the time
/// a test pinned for that repository, or now.
#[cfg(test)]
fn commit_timestamp(repo_path: &Path) -> OffsetDateTime {
    PINNED_COMMIT_TIMESTAMPS
        .lock()
        .get(repo_path)
        .copied()
        .unwrap_or_else(OffsetDateTime::now_utc)
}

#[cfg(test)]
mod tests {
    use crate::test;
    use std::collections::HashSet;
    use std::path::Path;

    use crate::core::v_latest::index::CommitMerkleTree;
    use crate::error::OxenError;
    use crate::model::MerkleHash;
    use crate::model::merkle_tree::node::MerkleTreeNode;
    use crate::opts::RmOpts;
    use crate::repositories;

    use crate::util;
    use test::add_n_files_m_dirs;

    #[tokio::test]
    async fn test_first_second_and_third_commits() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            // Instantiate the correct version of the repo
            let repo = repositories::init::init(dir)?;

            // Write data to the repo
            add_n_files_m_dirs(&repo, 10, 3).await?;
            let status = repositories::status(&repo).await?;
            status.print();

            // Commit the data
            let first_commit = super::commit(&repo, "First commit")?;

            // Read the merkle tree
            let first_tree = CommitMerkleTree::from_commit(&repo, &first_commit)?;
            first_tree.print();

            /*
            [Commit] 861d5cd233eff0940060bd76ce24f10a
              [Dir] ""
                [VNode]
                  [File] README.md
                  [File] files.csv
                  [Dir] files
                    [VNode]
                      [Dir] dir_0
                        [VNode]
                          [File] file0.txt
                          [File] file3.txt
                          [File] file6.txt
                          [File] file9.txt
                      [Dir] dir_1
                        [VNode]
                          [File] file1.txt
                          [File] file4.txt
                          [File] file7.txt
                      [Dir] dir_2
                        [VNode]
                          [File] file2.txt
                          [File] file5.txt
                          [File] file8.txt
            */

            // Make sure we have 5 vnodes
            assert_eq!(first_tree.total_vnodes(), 5);

            // Make sure the root is a commit node
            let root = &first_tree.root;
            assert!(root.commit().is_ok());

            // Make sure the root commit has 1 child, the root dir node
            let root_commit_children = &root.children;
            assert_eq!(root_commit_children.len(), 1);

            let dir_node_data = root_commit_children.iter().next().unwrap();
            let dir_node = dir_node_data.dir();
            assert!(dir_node.is_ok());
            assert_eq!(dir_node.unwrap().name(), "");

            // Make sure dir node has one child, the VNode
            let vnode_data = dir_node_data.children.first().unwrap();
            assert!(vnode_data.vnode().is_ok());

            // Make sure the vnode has 3 children, the 2 files and the dir
            assert_eq!(vnode_data.children.len(), 3);

            assert!(first_tree.has_path(Path::new("files.csv"))?);
            assert!(first_tree.has_path(Path::new("README.md"))?);
            assert!(first_tree.has_path(Path::new("files/dir_0/file0.txt"))?);

            // Ten files + README.md + files.csv
            let first_root_file_count = first_tree
                .get_by_path(Path::new(""))?
                .unwrap()
                .dir()?
                .num_files();
            assert_eq!(first_root_file_count, 12);

            // Count the number of files in the files/dir_1 dir
            let original_dir_1_node = first_tree.get_by_path(Path::new("files/dir_1"))?;
            let original_dir_1_node = original_dir_1_node.unwrap().dir()?;
            let original_dir_1_file_count = original_dir_1_node.num_files();

            // Add a new file to files/dir_1/
            let new_file = repo.path.join("files/dir_1/new_file.txt");
            util::fs::write_to_path(&new_file, "New file")?;
            repositories::add(&repo, &new_file).await?;

            // Commit the data
            let second_commit = super::commit(&repo, "Second commit")?;

            // Make sure commit hashes are different
            assert!(first_commit.id != second_commit.id);

            // Make sure the head commit is updated
            let head_commit = repositories::commits::head_commit(&repo)?;
            assert_eq!(head_commit.id, second_commit.id);

            // Read the merkle tree
            let second_tree = CommitMerkleTree::from_commit(&repo, &second_commit)?;
            second_tree.print();

            assert_eq!(second_tree.total_vnodes(), 5);

            assert!(!first_tree.has_path(Path::new("files/dir_1/new_file.txt"))?);
            assert!(second_tree.has_path(Path::new("files/dir_1/new_file.txt"))?);

            // Make sure the last commit id is updated on new_file.txt
            let updated_node = second_tree.get_by_path(Path::new("files/dir_1/new_file.txt"))?;
            assert!(updated_node.is_some());
            let updated_file_node = updated_node.unwrap().file()?;
            let updated_commit_id = updated_file_node.last_commit_id().to_string();
            assert_eq!(updated_commit_id, second_commit.id);

            // Make sure that last commit id is not updated on other files in the dir
            let other_file_node = second_tree.get_by_path(Path::new("files/dir_1/file7.txt"))?;
            assert!(other_file_node.is_some());
            let other_file_node = other_file_node.unwrap().file()?;
            let other_commit_id = other_file_node.last_commit_id().to_string();
            assert_eq!(other_commit_id, first_commit.id);

            // Make sure last commit is updated on the dir
            let dir_node = second_tree.get_by_path(Path::new("files/dir_1"))?;
            assert!(dir_node.is_some());
            let dir_node = dir_node.unwrap().dir()?;
            let dir_commit_id = dir_node.last_commit_id().to_string();
            assert_eq!(dir_commit_id, second_commit.id);

            // Make sure the hashes of the directories are valid
            // We should update the hashes of dir_1 and all it's parents, but none of the siblings
            let first_tree_dir_1 = first_tree.get_by_path(Path::new("files/dir_1"))?;
            let second_tree_dir_1 = second_tree.get_by_path(Path::new("files/dir_1"))?;
            assert!(first_tree_dir_1.is_some());
            assert!(second_tree_dir_1.is_some());
            assert!(first_tree_dir_1.unwrap().hash != second_tree_dir_1.unwrap().hash);

            // Make sure there is one vnode in each dir
            let first_tree_vnodes = first_tree.get_vnodes_for_dir(Path::new("files/dir_1"))?;
            let second_tree_vnodes = second_tree.get_vnodes_for_dir(Path::new("files/dir_1"))?;
            assert_eq!(first_tree_vnodes.len(), 1);
            assert_eq!(second_tree_vnodes.len(), 1);

            // And that the vnode hashes are different
            assert!(first_tree_vnodes[0].hash != second_tree_vnodes[0].hash);

            // Siblings should be the same
            let first_tree_dir_0 = first_tree.get_by_path(Path::new("files/dir_0"))?;
            let second_tree_dir_0 = second_tree.get_by_path(Path::new("files/dir_0"))?;
            assert!(first_tree_dir_0.is_some());
            assert!(second_tree_dir_0.is_some());
            assert_eq!(
                first_tree_dir_0.unwrap().hash,
                second_tree_dir_0.unwrap().hash
            );

            // Parent should be updated
            let first_tree_files = first_tree.get_by_path(Path::new("files"))?;
            let second_tree_files = second_tree.get_by_path(Path::new("files"))?;
            assert!(first_tree_files.is_some());
            assert!(second_tree_files.is_some());
            assert!(first_tree_files.unwrap().hash != second_tree_files.unwrap().hash);

            // Root should be updated
            let first_tree_root = first_tree.get_by_path(Path::new(""))?;
            let second_tree_root = second_tree.get_by_path(Path::new(""))?;
            assert!(first_tree_root.is_some());
            assert!(second_tree_root.is_some());
            assert!(first_tree_root.unwrap().hash != second_tree_root.unwrap().hash);

            // Read the first tree again, and make sure the file count of the files/dir_1 is the same as the first time we read it
            let first_tree_again = CommitMerkleTree::from_commit(&repo, &first_commit)?;
            first_tree_again.print();
            let dir_1_node_again = first_tree_again.get_by_path(Path::new("files/dir_1"))?;
            let dir_1_node_again = dir_1_node_again.unwrap().dir()?;
            let dir_1_file_count_again = dir_1_node_again.num_files();
            assert_eq!(original_dir_1_file_count, dir_1_file_count_again);

            let second_root_file_count = second_tree
                .get_by_path(Path::new(""))?
                .unwrap()
                .dir()?
                .num_files();
            let original_readme_hash = second_tree
                .get_by_path(Path::new("README.md"))?
                .unwrap()
                .hash;

            // Update README.md
            let new_file = repo.path.join("README.md");
            util::fs::write_to_path(&new_file, "Update README.md in third commit")?;
            repositories::add(&repo, &new_file).await?;

            // Commit the data
            let third_commit = super::commit(&repo, "Third commit")?;

            // Read the merkle tree
            let third_tree = CommitMerkleTree::from_commit(&repo, &third_commit)?;
            third_tree.print();

            // Make sure the head commit is updated
            let head_commit = repositories::commits::head_commit(&repo)?;
            assert_eq!(head_commit.id, third_commit.id);
            assert!(third_commit.id != second_commit.id);
            assert!(third_commit.id != first_commit.id);

            // Make sure the README.md hash is different
            let updated_readme_hash = third_tree
                .get_by_path(Path::new("README.md"))?
                .unwrap()
                .hash;
            assert!(original_readme_hash != updated_readme_hash);

            let third_root_file_count = third_tree
                .get_by_path(Path::new(""))?
                .unwrap()
                .dir()?
                .num_files();
            assert_eq!(
                third_root_file_count, second_root_file_count,
                "modifying a file keeps the root dir's file count"
            );

            // List the dir hashes
            let dir_hashes = CommitMerkleTree::dir_hashes(&repo, &third_commit)?;

            for (path, hash) in dir_hashes {
                println!("dir_hash: {path:?} {hash}");
                let node = third_tree.get_by_path(&path)?.unwrap();
                assert_eq!(node.hash, hash);
            }

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_commit_single_file_deep_in_dir() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            // Instantiate the correct version of the repo
            let repo = repositories::init::init(dir)?;

            // Add a new file to files/dir_0/, so the top level holds only a dir
            let new_file = repo.path.join("files/dir_0/new_file.txt");
            util::fs::create_dir_all(new_file.parent().unwrap())?;
            util::fs::write_to_path(&new_file, "New file")?;
            repositories::add(&repo, &new_file).await?;

            let status = repositories::status(&repo).await?;
            status.print();

            // Commit the data
            let commit = super::commit(&repo, "First commit")?;

            // Read the merkle tree
            let tree = CommitMerkleTree::from_commit(&repo, &commit)?;
            tree.print();

            assert!(tree.has_path(Path::new("files/dir_0/new_file.txt"))?);

            // Add a second top-level dir by adding the whole repo
            let new_file = repo.path.join("all_files/dir_0/new_file.txt");
            util::fs::create_dir_all(new_file.parent().unwrap())?;
            util::fs::write_to_path(&new_file, "New file")?;
            repositories::add(&repo, &repo.path).await?;
            let commit = super::commit(&repo, "Second commit")?;

            let tree = CommitMerkleTree::from_commit(&repo, &commit)?;
            tree.print();

            assert!(tree.has_path(Path::new("all_files/dir_0/new_file.txt"))?);
            assert!(tree.has_path(Path::new("files/dir_0/new_file.txt"))?);

            let id = MerkleHash::new(1);
            let held = super::CommitIdClaim::new(&repo, id)?;
            assert!(
                matches!(
                    super::CommitIdClaim::new(&repo, id),
                    Err(OxenError::CommitIdTaken(_))
                ),
                "an id another commit is writing is taken"
            );
            drop(held);
            drop(super::CommitIdClaim::new(&repo, id).expect("a dropped claim frees its id"));

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_commit_configurable_vnode_size() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            // Instantiate the correct version of the repo
            let mut repo = repositories::init::init(dir)?;
            // Set the vnode size to 5
            repo.set_vnode_size(5);

            // Write data to the repo, 23 files in 2 dirs
            add_n_files_m_dirs(&repo, 23, 2).await?;
            let status = repositories::status(&repo).await?;
            status.print();

            // Commit the data
            let first_commit = super::commit(&repo, "First commit")?;

            // Read the merkle tree
            let first_tree = CommitMerkleTree::from_commit(&repo, &first_commit)?;
            first_tree.print();

            // Make sure we have the correct number of vnodes
            let root_node = first_tree.get_by_path(Path::new(""))?.unwrap();
            // The root dir should have one vnode because there are only 3 files/dirs (README.md, files.csv, files)
            assert_eq!(root_node.num_vnodes(), 1);

            // Both dir_0 and dir_1 should have 3 vnodes each (vnode size is 5 and there will be 12 and 13 files respectively)
            // 12 / 5 = 2.4 -> 3 vnodes
            // 13 / 5 = 2.6 -> 3 vnodes
            let dir_0_node = first_tree.get_by_path(Path::new("files/dir_0"))?.unwrap();
            assert_eq!(dir_0_node.num_vnodes(), 3);
            let dir_1_node = first_tree.get_by_path(Path::new("files/dir_1"))?.unwrap();
            assert_eq!(dir_1_node.num_vnodes(), 3);

            // Add a new files
            for i in 0..10 {
                let dir_num = i % 2;
                let new_file = repo
                    .path
                    .join("files")
                    .join(format!("dir_{dir_num}"))
                    .join(format!("new_file_{i}.txt"));
                util::fs::write_to_path(&new_file, format!("New fileeeee {i}"))?;
                repositories::add(&repo, &new_file).await?;
            }

            // Commit the data
            let second_commit = super::commit(&repo, "Second commit")?;

            // Make sure commit hashes are different
            assert!(first_commit.id != second_commit.id);

            // Make sure the head commit is updated
            let head_commit = repositories::commits::head_commit(&repo)?;
            assert_eq!(head_commit.id, second_commit.id);

            // Read the second merkle tree
            let second_tree = CommitMerkleTree::from_commit(&repo, &second_commit)?;
            second_tree.print();

            // Make sure we can read the new files
            for i in 0..10 {
                let dir_num = i % 2;
                let file_path = Path::new("files")
                    .join(format!("dir_{dir_num}"))
                    .join(format!("new_file_{i}.txt"));

                let file_node = second_tree.get_by_path(&file_path)?;
                assert!(file_node.is_some());

                let file_node =
                    repositories::tree::get_node_by_path(&repo, &second_commit, &file_path)?;
                assert!(file_node.is_some());
            }

            // Edit one file in dir_0, leaving its other vnodes and all of dir_1 unchanged
            let edited_file = Path::new("files").join("dir_0").join("file0.txt");
            util::fs::write_to_path(repo.path.join(&edited_file), "Edited file 0")?;
            repositories::add(&repo, repo.path.join(&edited_file)).await?;
            let third_commit = super::commit(&repo, "Third commit")?;
            let third_tree = CommitMerkleTree::from_commit(&repo, &third_commit)?;

            // A record's parent id is the directory version that last wrote it, so this counts a
            // directory's vnodes carried over from `before` and those `after` wrote
            let kept_and_rewritten = |before: &MerkleTreeNode, after: &MerkleTreeNode| {
                let mut counts = (0, 0);
                for vnode in &after.children {
                    let parent_id = MerkleTreeNode::from_hash(&repo, &vnode.hash)?.parent_id;
                    if parent_id == Some(before.hash) {
                        counts.0 += 1;
                    } else if parent_id == Some(after.hash) {
                        counts.1 += 1;
                    }
                }
                Ok::<_, OxenError>(counts)
            };
            let second_dir_0 = second_tree.get_by_path(Path::new("files/dir_0"))?.unwrap();
            let third_dir_0 = third_tree.get_by_path(Path::new("files/dir_0"))?.unwrap();
            // 12 + 5 = 17 files, 17 / 5 = 3.4 -> 4 vnodes
            assert_eq!(third_dir_0.num_vnodes(), 4);
            assert_eq!(
                kept_and_rewritten(&second_dir_0, &third_dir_0)?,
                (3, 1),
                "the commit writes only the vnode holding the edited file"
            );
            let edited = third_tree.get_by_path(&edited_file)?.unwrap().file()?;
            assert_eq!(*edited.last_commit_id(), third_commit.hash()?);

            let untouched_file = Path::new("files").join("dir_1").join("file1.txt");
            let second_dir_hashes = CommitMerkleTree::dir_hashes(&repo, &second_commit)?;
            let third_dir_hashes = CommitMerkleTree::dir_hashes(&repo, &third_commit)?;
            let dir_1_hash = third_dir_hashes.get(Path::new("files/dir_1"));
            assert!(dir_1_hash.is_some());
            assert_eq!(
                dir_1_hash,
                second_dir_hashes.get(Path::new("files/dir_1")),
                "an unchanged directory keeps its hash in the next commit's directory hashes"
            );
            let read_untouched = |commit| -> Result<_, OxenError> {
                Ok(
                    repositories::tree::get_file_by_path(&repo, commit, &untouched_file)?
                        .map(|file| (*file.hash(), *file.last_commit_id())),
                )
            };
            let untouched = read_untouched(&third_commit)?;
            assert!(untouched.is_some());
            assert_eq!(
                untouched,
                read_untouched(&second_commit)?,
                "a file in an unchanged directory reads the same in the next commit"
            );

            // Split `files` into vnodes that hold subdirectories, then edit a file in dir_0 again
            for i in 0..6 {
                let new_file = repo
                    .path
                    .join("files")
                    .join(format!("extra_{i}"))
                    .join("f.txt");
                util::fs::write_to_path(&new_file, format!("Extra file {i}"))?;
                repositories::add(&repo, &new_file).await?;
            }
            let fourth_commit = super::commit(&repo, "Fourth commit")?;
            util::fs::write_to_path(repo.path.join(&edited_file), "Edited file 0 again")?;
            repositories::add(&repo, repo.path.join(&edited_file)).await?;
            let fifth_commit = super::commit(&repo, "Fifth commit")?;

            let fourth_tree = CommitMerkleTree::from_commit(&repo, &fourth_commit)?;
            let fifth_tree = CommitMerkleTree::from_commit(&repo, &fifth_commit)?;
            let fourth_files = fourth_tree.get_by_path(Path::new("files"))?.unwrap();
            let fifth_files = fifth_tree.get_by_path(Path::new("files"))?.unwrap();
            // 8 subdirectories / 5 = 1.6 -> 2 vnodes
            assert_eq!(fifth_files.num_vnodes(), 2);
            assert_eq!(
                kept_and_rewritten(&fourth_files, &fifth_files)?,
                (1, 1),
                "the commit leaves the vnode of unchanged subdirectories in place"
            );
            let fourth_dir_hashes = CommitMerkleTree::dir_hashes(&repo, &fourth_commit)?;
            let fifth_dir_hashes = CommitMerkleTree::dir_hashes(&repo, &fifth_commit)?;
            for i in 0..6 {
                let dir = Path::new("files").join(format!("extra_{i}"));
                let hash = fifth_dir_hashes.get(&dir);
                assert!(hash.is_some());
                assert_eq!(hash, fourth_dir_hashes.get(&dir));
                let file =
                    repositories::tree::get_file_by_path(&repo, &fifth_commit, dir.join("f.txt"))?;
                assert_eq!(*file.unwrap().last_commit_id(), fourth_commit.hash()?);
            }

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_commit_20_files_6_vnode_size() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            // Instantiate the correct version of the repo
            let mut repo = repositories::init::init(dir)?;
            // Set the vnode size to 6
            repo.set_vnode_size(6);

            // Write data to the repo, 20 files in 1 dir
            add_n_files_m_dirs(&repo, 20, 1).await?;
            let status = repositories::status(&repo).await?;
            status.print();

            // Commit the data
            let first_commit = super::commit(&repo, "First commit")?;

            // Read the merkle tree
            let first_tree = CommitMerkleTree::from_commit(&repo, &first_commit)?;
            first_tree.print();

            // Make sure we have the correct number of vnodes
            let root_node = first_tree.get_by_path(Path::new(""))?.unwrap();
            // The root dir should have one vnode because there are only 3 files/dirs (README.md, files.csv, files)
            assert_eq!(root_node.num_vnodes(), 1);

            // There should only be 3 vnodes in the dir
            // 20 / 6 = 3.333 -> 4 vnodes
            let dir_0_node = first_tree.get_by_path(Path::new("files/dir_0"))?.unwrap();
            assert_eq!(dir_0_node.num_vnodes(), 4);

            // Add a news file
            let new_file = repo.path.join("files/dir_0/new_file.txt");
            util::fs::write_to_path(&new_file, "New file")?;
            repositories::add(&repo, &new_file).await?;

            // Commit the data
            let second_commit = super::commit(&repo, "Second commit")?;

            // Make sure commit hashes are different
            assert!(first_commit.id != second_commit.id);

            // Make sure the head commit is updated
            let head_commit = repositories::commits::head_commit(&repo)?;
            assert_eq!(head_commit.id, second_commit.id);

            // Read the second merkle tree
            let second_tree = CommitMerkleTree::from_commit(&repo, &second_commit)?;
            second_tree.print();

            let second_dir_0_node = second_tree.get_by_path(Path::new("files/dir_0"))?.unwrap();
            assert_eq!(second_dir_0_node.num_vnodes(), 4);

            // Make sure 3 of the vnodes have the same hash as the first vnode
            let first_children_hashes: HashSet<MerkleHash> =
                dir_0_node.children.iter().map(|vnode| vnode.hash).collect();
            let second_children_hashes: HashSet<MerkleHash> = second_dir_0_node
                .children
                .iter()
                .map(|vnode| vnode.hash)
                .collect();
            let intersection: HashSet<&MerkleHash> = second_children_hashes
                .intersection(&first_children_hashes)
                .collect();
            assert_eq!(intersection.len(), 3);

            Ok(())
        })
        .await
    }

    /*
    This tests a bug we found where removing a directory breaks the tree by
    updating the root dir hash of the _initial_ commit to the root dir hash from
    the commit where the directory was removed.
     */
    #[tokio::test]
    async fn test_rm_dir_doesnt_break_tree() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(async |repo| {
            let readme = repo.path.join("README.md");
            util::fs::write_to_path(&readme, "readme")?;
            test::populate_dir_with_txt_files(repo.path.join("train"), "train", 2)?;
            test::populate_dir_with_txt_files(repo.path.join("test"), "test", 2)?;

            // create initial commit
            repositories::add(&repo, &readme).await?;
            let first_commit = super::commit(&repo, "Initial commit")?;

            let first_tree = CommitMerkleTree::from_commit(&repo, &first_commit)?;
            let first_root_dir_node = first_tree.get_by_path(Path::new(""))?.unwrap();

            // add the data
            repositories::add(&repo, repo.path.join("train")).await?;
            repositories::add(&repo, repo.path.join("test")).await?;
            let second_commit = super::commit(&repo, "Adding the data")?;

            let second_tree = CommitMerkleTree::from_commit(&repo, &second_commit)?;
            let second_root_dir_node = second_tree.get_by_path(Path::new(""))?.unwrap();
            assert_ne!(first_root_dir_node.hash, second_root_dir_node.hash);

            // remove a directory
            let rm_opts = RmOpts::from_path_recursive(Path::new("train"));
            repositories::rm(&repo, &rm_opts).await?;
            let third_commit = super::commit(&repo, "Removing train dir")?;

            let third_tree = CommitMerkleTree::from_commit(&repo, &third_commit)?;
            let third_root_dir_node = third_tree.get_by_path(Path::new(""))?.unwrap();
            assert_ne!(first_root_dir_node.hash, third_root_dir_node.hash);

            // now read the first commit again and make sure the root dir hash is the same
            let first_tree_2 = CommitMerkleTree::from_commit(&repo, &first_commit)?;
            let first_root_dir_node_2 = first_tree_2.get_by_path(Path::new(""))?.unwrap();
            assert_eq!(first_root_dir_node.hash, first_root_dir_node_2.hash);
            assert_ne!(first_root_dir_node_2.hash, third_root_dir_node.hash);

            Ok(())
        })
        .await
    }
}
