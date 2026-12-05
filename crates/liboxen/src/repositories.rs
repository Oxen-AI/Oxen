//! Repositories
//!
//! This module is all the domain logic for repositories, and it's sub-modules.
//!

use crate::api::requests::RepoNew;
use crate::config::RepositoryConfig;
use crate::constants;
use crate::core;
use crate::core::db::merkle_node::MerkleNodeBackend;
use crate::core::refs::with_ref_manager;
use crate::core::repo_locks;
use crate::core::v_latest::commits::remove_commit_count_db_from_cache_with_children;
use crate::core::workspaces::workspace_name_index;
use crate::error::OxenError;
use crate::model::Commit;
use crate::model::LocalRepository;
use crate::model::RepoIdentity;
use crate::model::file::FileNew;
use crate::model::merkle_tree;
use crate::storage::S3Opts;
use crate::sync_dir::{create_placed_repo_dir, is_server_owned, placed_repo_dir, repo_dirs};
use crate::tasks;
use crate::util;
use crate::util::fs::AtomicFile;
use crate::view::repository::RepositoryListView;
use regex::Regex;
use std::ffi::OsStr;
use std::path::{Component, Path, PathBuf};
use std::sync::LazyLock;
use uuid::Uuid;

pub mod add;
pub mod branches;
pub mod checkout;
pub mod clean;
pub mod clone;
pub mod commits;
pub mod data_frames;
pub mod diffs;
pub mod download;
pub mod entries;
pub mod fetch;
pub mod fsck;
pub mod init;
pub mod load;
pub mod lost_versions;
pub mod merge;
pub mod metadata;
pub mod name_table;
pub mod placement;
pub mod prune;
pub mod pull;
pub mod push;
pub mod remote_mode;
pub mod restore;
pub mod revisions;
pub mod rm;
pub mod save;
pub mod size;
pub mod stats;
pub mod status;
pub mod storage;
pub mod tree;
pub mod verify;
pub mod versions;
pub mod workspaces;

pub use add::{add, add_all};
pub use checkout::checkout;
pub use clone::{clone, clone_url, deep_clone_url};
pub use commits::commit;
pub use download::download;
pub use fetch::{fetch_all, fetch_branch};
pub use init::init;
pub use load::load;
pub use pull::{pull, pull_all, pull_remote_branch};
pub use push::push;
pub use restore::restore;
pub use rm::rm;
pub use save::save;
pub use status::status;
pub use status::status_from_dir;

/// The directory holding the repositories in `namespace`, under `sync_dir`.
///
/// `namespace` must be a single ordinary path component, so the result always stays inside
/// `sync_dir`.
pub fn namespace_dir(sync_dir: &Path, namespace: &str) -> Result<PathBuf, OxenError> {
    Ok(sync_dir.join(plain_segment(namespace)?))
}

/// The directory holding repository `namespace`/`repo_name`, under `sync_dir`.
///
/// `namespace` and `repo_name` must each be a single ordinary path component, so the result always
/// stays inside `sync_dir`. Build every server-side repository path through this rather than
/// joining the parts directly, so an identifier that arrived over the network cannot name a
/// location outside `sync_dir`.
fn repo_dir(sync_dir: &Path, namespace: &str, repo_name: &str) -> Result<PathBuf, OxenError> {
    Ok(namespace_dir(sync_dir, namespace)?.join(plain_segment(repo_name)?))
}

/// Rejects anything that is not exactly one ordinary path component: `.`, `..`, a separator, an
/// absolute path, a Windows prefix, or an empty string.
fn plain_segment(segment: &str) -> Result<&OsStr, OxenError> {
    let mut components = Path::new(segment).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(part)), None) => Ok(part),
        _ => Err(OxenError::InvalidRepoIdentifier(segment.into())),
    }
}

/// The directory of the repository `namespace`/`repo_name` addresses under `sync_dir`, whichever
/// layout it is in. Tried in order: the repository the name table records under that name, then the
/// one whose UUID is `repo_name`, both where a repository placed by UUID lives, then
/// `{namespace}/{repo_name}`.
///
/// `None` when none of them exists. `namespace` and `repo_name` must each be a single ordinary path
/// component, so the result always stays inside `sync_dir`.
pub fn resolve_repo_dir(
    sync_dir: &Path,
    namespace: &str,
    repo_name: &str,
) -> Result<Option<PathBuf>, OxenError> {
    // Refuses an identifier that is not a single path component before the name table opens.
    repo_dir(sync_dir, namespace, repo_name)?;
    let recorded = name_table::NameTable::new(sync_dir)
        .get(namespace, repo_name)?
        .map(|repo_uuid| placed_repo_dir(sync_dir, repo_uuid))
        .filter(|dir| dir.exists());
    match recorded {
        Some(dir) => Ok(Some(dir)),
        None => resolve_unrecorded(sync_dir, namespace, repo_name),
    }
}

/// The directory of the repository `namespace`/`repo_name` addresses without the server's name
/// table, as [`resolve_repo_dir`] tries it after the table: the one whose UUID is `repo_name`, where
/// a repository placed by UUID lives, then `{namespace}/{repo_name}`. `None` when neither exists.
fn resolve_unrecorded(
    sync_dir: &Path,
    namespace: &str,
    repo_name: &str,
) -> Result<Option<PathBuf>, OxenError> {
    let legacy_dir = repo_dir(sync_dir, namespace, repo_name)?;
    Ok(Uuid::try_parse(repo_name)
        .ok()
        .map(|repo_uuid| placed_repo_dir(sync_dir, repo_uuid))
        .into_iter()
        .chain([legacy_dir])
        .find(|dir| dir.exists()))
}

pub fn get_by_namespace_and_name(
    sync_dir: &Path,
    namespace: impl AsRef<str>,
    name: impl AsRef<str>,
    server_s3_opts: Option<&S3Opts>,
) -> Result<Option<LocalRepository>, OxenError> {
    let namespace = namespace.as_ref();
    let name = name.as_ref();
    let Some(repo_dir) = resolve_repo_dir(sync_dir, namespace, name)? else {
        log::debug!("No repository at {namespace}/{name}");
        return Ok(None);
    };

    LocalRepository::from_dir_with_server_opts(&repo_dir, server_s3_opts)
        .inspect_err(|err| match err {
            // An unsupported on-disk format is a permanent property of the repo, not a server
            // defect. See docs/deprecations.md.
            OxenError::UnsupportedRepoVersion(version) => {
                log::warn!("Unsupported repo on-disk version {version} at {repo_dir:?}")
            }
            OxenError::MerkleNodesOnFilesystem(_) => {
                log::warn!("Repo at {repo_dir:?} is still on the filesystem merkle node backend")
            }
            _ => tracing::error!(oxen.repository_path = %repo_dir.display(), exception.message = ?err, "Error getting repo from dir"),
        })
        .map(Some)
}

/// Look up a repo by `<namespace>/<name>` under `sync_dir`, off the async worker.
pub async fn get_by_namespace_and_name_async(
    sync_dir: &Path,
    namespace: &str,
    name: &str,
    server_s3_opts: Option<&S3Opts>,
) -> Result<Option<LocalRepository>, OxenError> {
    let sync_dir = sync_dir.to_path_buf();
    let namespace = namespace.to_string();
    let name = name.to_string();
    let server_s3_opts = server_s3_opts.cloned();
    tasks::spawn_blocking(move || {
        get_by_namespace_and_name(&sync_dir, &namespace, &name, server_s3_opts.as_ref())
    })
    .await?
}

pub async fn is_empty(repo: &LocalRepository) -> Result<bool, OxenError> {
    let repo = repo.clone();
    tasks::spawn_blocking(move || with_ref_manager(&repo, |manager| manager.is_empty())).await?
}

pub fn list_namespaces(sync_dir: &Path) -> Result<Vec<String>, OxenError> {
    log::debug!("repositories::entries::list_namespaces repositories for sync dir: {sync_dir:?}");
    let mut namespaces: Vec<String> = vec![];
    for path in std::fs::read_dir(sync_dir)? {
        let path = path.unwrap().path();
        if is_namespace_dir(&path)? {
            let name = path.file_name().unwrap().to_str().unwrap();
            namespaces.push(String::from(name));
        }
    }

    Ok(namespaces)
}

fn is_namespace_dir(path: &Path) -> Result<bool, OxenError> {
    if let Some(name) = path.to_str() {
        // Make sure it is a directory, that doesn't start with .oxen and has repositories in it
        return Ok(path.is_dir()
            && !name.starts_with(constants::OXEN_HIDDEN_DIR)
            && list_repos_in_namespace(path)?.next().is_some());
    }
    Ok(false)
}

/// The repositories in `namespace` under `sync_dir`, each under the namespace and name it is listed
/// by: those in the namespace's directory under that directory's names, then those placed by UUID
/// that the name table records under `namespace`, under the names they record. A namespace named
/// in any case like a directory the server keeps for its own state has no directory to list.
///
/// `namespace` must be a single ordinary path component.
pub fn namespace_listing(
    sync_dir: &Path,
    namespace: &str,
) -> Result<Vec<RepositoryListView>, OxenError> {
    let namespace_path = namespace_dir(sync_dir, namespace)?;
    let legacy = (!is_server_owned(namespace))
        .then(|| list_repos_in_namespace(&namespace_path))
        .transpose()?
        .into_iter()
        .flatten()
        .map(|repo| RepositoryListView {
            namespace: namespace.to_string(),
            name: repo.dirname(),
            min_version: None,
        });
    let placed = list_placed_repos_in_namespace(sync_dir, namespace)?
        .into_iter()
        .filter_map(|repo| match repo.identity? {
            RepoIdentity {
                namespace: Some(namespace),
                name: Some(name),
                ..
            } => Some(RepositoryListView {
                namespace,
                name,
                min_version: None,
            }),
            _ => None,
        });
    Ok(legacy.chain(placed).collect())
}

/// The repositories placed by UUID that the name table records under `namespace`, in name order.
/// One whose directory exists but does not open is left out, with a warning.
pub(crate) fn list_placed_repos_in_namespace(
    sync_dir: &Path,
    namespace: &str,
) -> Result<Vec<LocalRepository>, OxenError> {
    Ok(name_table::NameTable::new(sync_dir)
        .uuids_in_namespace(namespace)?
        .into_iter()
        .map(|repo_uuid| placed_repo_dir(sync_dir, repo_uuid))
        // A UUID with no directory placed by it is a repository still in its legacy directory.
        .filter(|repo_dir| repo_dir.is_dir())
        .filter_map(|repo_dir| match LocalRepository::from_dir(&repo_dir) {
            Ok(repo) => Some(repo),
            Err(cause) => {
                tracing::warn!(
                    oxen.repository_path = %repo_dir.display(),
                    exception.message = ?cause,
                    "Leaving out a repository placed by UUID that did not open"
                );
                None
            }
        })
        .collect())
}

/// Lazily-load each repository in a namespace's directory, in path order. A path with no directory
/// holds no repositories.
///
/// Skips repository directories that fail to load via [`LocalRepository::from_dir`].
///
/// # Errors
/// When the directory or one of its entries cannot be read.
pub fn list_repos_in_namespace(
    namespace_path: &Path,
) -> Result<impl Iterator<Item = LocalRepository> + use<>, OxenError> {
    log::debug!(
        "repositories::entries::list_repos_in_namespace repositories for dir: {namespace_path:?}"
    );
    let dirs = if namespace_path.is_dir() {
        repo_dirs(namespace_path).map_err(|err| {
            OxenError::internal_error(format!("Cannot read {namespace_path:?}: {err}"))
        })?
    } else {
        vec![]
    };
    Ok(dirs
        .into_iter()
        .filter_map(|repo_dir| LocalRepository::from_dir(&repo_dir).ok()))
}

/// Record what this repository and its namespace are called, filling only hints the repository
/// does not already hold.
///
/// Writes nothing when neither argument supplies a hint, when both are already recorded, or when
/// the repository carries no identity. An existing hint is left as it is: [`transfer_namespace`]
/// updates the namespace and [`rename`] the name. The identity to fill is read from the
/// repository's config, so `repo` may have been opened before it was recorded.
///
/// # Errors
/// [`OxenError::LockTimeout`] when a maintenance operation holds the repository.
/// [`OxenError::RepoAlreadyExists`] when filling a hint would complete a name another repository
/// already holds, or whose address already leads to another repository.
pub fn record_name_hints(
    sync_dir: &Path,
    repo: &LocalRepository,
    namespace: Option<&str>,
    name: Option<&str>,
) -> Result<(), OxenError> {
    if namespace.is_none() && name.is_none() {
        return Ok(());
    }

    // Held across the read and the write, so no maintenance operation can run its exclusive
    // section between them. Multiple config writers can still run concurrently.
    let _write = repo_locks::begin_write(repo)?;
    let path = util::fs::config_filepath(&repo.path);
    let mut config = RepositoryConfig::from_file(&path)?;
    let Some(identity) = config.identity.as_mut() else {
        return Ok(());
    };
    let mut changed = false;
    for (hint, value) in [
        (&mut identity.namespace, namespace),
        (&mut identity.name, name),
    ] {
        if let (None, Some(value)) = (&hint, value) {
            *hint = Some(value.to_string());
            changed = true;
        }
    }
    if !changed {
        return Ok(());
    }

    let Some((namespace, name, repo_uuid)) = identity.held_name() else {
        config.save(&path)?;
        return Ok(());
    };

    // Filling the second half gives the repository a name it can be looked up by, so the entry is
    // claimed ahead of the config write and given back where that write does not land.
    refuse_address_held_elsewhere(sync_dir, &namespace, &name, repo_uuid)?;
    let table = name_table::NameTable::new(sync_dir);
    table.claim(&namespace, &name, repo_uuid)?;
    if let Err(err) = config.save(&path) {
        if let Err(undo) = table.release(&namespace, &name, repo_uuid) {
            log::error!(
                "Failed to give back {namespace}/{name} after its hint write failed: {undo}"
            );
        }
        return Err(err.into());
    }
    Ok(())
}

/// Record `to_name` as what `repo` is called, in its config and in the server's name table.
///
/// The directory stays where it is, so this suits only a server whose repository directories do
/// not carry names. Writes nothing when the repository carries no identity. The identity is read
/// from the repository's config, so `repo` may have been opened before it was recorded.
///
/// # Errors
/// [`OxenError::InvalidRepoName`] when `to_name` is not a valid repository name.
/// [`OxenError::LockTimeout`] when a maintenance operation holds the repository.
/// [`OxenError::RepoAlreadyExists`] when another repository in the same namespace holds `to_name`,
/// or the address it makes already leads to another repository.
pub fn rename(sync_dir: &Path, repo: &LocalRepository, to_name: &str) -> Result<(), OxenError> {
    if !is_valid_repo_name(to_name) {
        return Err(OxenError::InvalidRepoName(to_name.into()));
    }

    // Held across the read and the write, as in `record_name_hints`.
    let _write = repo_locks::begin_write(repo)?;
    let path = util::fs::config_filepath(&repo.path);
    let mut config = RepositoryConfig::from_file(&path)?;
    let Some(identity) = config.identity.as_mut() else {
        return Ok(());
    };
    let from_name = identity.name.replace(to_name.to_string());
    let repo_uuid = identity.repo_uuid;
    let Some(namespace) = identity.namespace.clone() else {
        // Half a name holds no entry, so there is nothing in the table to change.
        config.save(&path)?;
        return Ok(());
    };
    refuse_address_held_elsewhere(sync_dir, &namespace, to_name, repo_uuid)?;

    // Recorded ahead of the config write and put back where that write does not land.
    let table = name_table::NameTable::new(sync_dir);
    match &from_name {
        Some(from_name) => table.rename(&namespace, from_name, to_name, repo_uuid)?,
        None => {
            table.claim(&namespace, to_name, repo_uuid)?;
        }
    }
    if let Err(err) = config.save(&path) {
        let undo = match &from_name {
            Some(from_name) => table.rename(&namespace, to_name, from_name, repo_uuid),
            None => table.release(&namespace, to_name, repo_uuid),
        };
        if let Err(undo) = undo {
            log::error!("Failed to put back {namespace}/{to_name} after its rename failed: {undo}");
        }
        return Err(err.into());
    }
    Ok(())
}

/// Move a repository into `to_namespace`, recording `namespace_hint` as what that namespace is
/// called, or clearing the recorded name when it is `None` so no repository is left describing the
/// namespace it came from.
///
/// `to_namespace` addresses the directory while `namespace_hint` is a display name, so where a
/// control plane owns namespaces the first is a UUID and the second is not. They are separate
/// parameters because they may legitimately differ, and coincide only where the server owns its
/// own namespaces. A repository carrying no identity keeps none. A repository placed by UUID stays
/// in its directory, so only its name-table entry and recorded namespace change.
pub fn transfer_namespace(
    sync_dir: &Path,
    repo_name: &str,
    from_namespace: &str,
    to_namespace: &str,
    namespace_hint: Option<&str>,
    server_s3_opts: Option<&S3Opts>,
) -> Result<LocalRepository, OxenError> {
    log::debug!("transfer_namespace from: {from_namespace} to: {to_namespace}");
    if is_server_owned(to_namespace) {
        return Err(OxenError::InvalidNamespaceName(to_namespace.into()));
    }

    let legacy_dir = repo_dir(sync_dir, from_namespace, repo_name)?;
    let to_namespace_dir = namespace_dir(sync_dir, to_namespace)?;
    let to_dir = repo_dir(sync_dir, to_namespace, repo_name)?;
    let Some(from_dir) = resolve_repo_dir(sync_dir, from_namespace, repo_name)? else {
        log::debug!("Error while transferring repo: repo does not exist: {legacy_dir:?}");
        return Err(OxenError::RepoNotFound(Box::new(
            RepoNew::from_namespace_name(from_namespace, repo_name, None),
        )));
    };
    let placed_by_uuid = from_dir != legacy_dir;
    // A repository in the legacy layout moves to the directory its new address names, so that
    // address must not already lead to another repository, which would hide it from then on.
    if !placed_by_uuid
        && let Some(occupant) = resolve_repo_dir(sync_dir, to_namespace, repo_name)?
        && occupant != from_dir
    {
        return Err(OxenError::RepoAlreadyExists(Box::new(
            RepoNew::from_namespace_name(to_namespace, repo_name, None),
        )));
    }

    // A repo carrying no identity keeps none.
    let mut config = RepositoryConfig::from_file(util::fs::config_filepath(&from_dir))?;
    // Read before the change below. A move rewrites the namespace half of a recorded name, so a
    // repo recording a name of its own is the one with a name-table entry to move.
    let recorded = config.identity.as_ref().and_then(|identity| {
        let name = identity.name.clone()?;
        Some((identity.namespace.clone(), name, identity.repo_uuid))
    });
    if let Some(identity) = config.identity.as_mut() {
        identity.namespace = namespace_hint.map(str::to_string);
    }

    // Moved ahead of everything the transfer writes, so a name the destination already holds, or
    // whose address already leads to another repository, refuses it with no directory created and
    // no config rewritten.
    if let Some((from, name, repo_uuid)) = &recorded {
        if let Some(to) = namespace_hint {
            refuse_address_held_elsewhere(sync_dir, to, name, *repo_uuid)?;
        }
        move_recorded_name(sync_dir, from.as_deref(), namespace_hint, name, *repo_uuid)?;
    }
    let give_back_the_name = || {
        if let Some((from, name, repo_uuid)) = &recorded
            && let Err(undo) =
                move_recorded_name(sync_dir, namespace_hint, from.as_deref(), name, *repo_uuid)
        {
            log::error!("Failed to move the name table entry for {name} back: {undo}");
        }
    };

    if placed_by_uuid {
        if let Err(err) = config.save(util::fs::config_filepath(&from_dir)) {
            give_back_the_name();
            return Err(err.into());
        }
        return LocalRepository::new_with_server_opts(&from_dir, config, server_s3_opts);
    }

    // ensure DB instance is closed before we move the repo
    core::staged::remove_from_cache_with_children(&from_dir)?;
    core::refs::remove_from_cache(&from_dir)?;
    workspace_name_index::remove_from_cache_with_children(&from_dir);
    remove_commit_count_db_from_cache_with_children(&from_dir);

    // The rename creates `to_dir`, so a transfer that fails leaves nothing at the destination for
    // the server to take for a repository.
    if let Err(err) = util::fs::create_dir_all(&to_namespace_dir) {
        give_back_the_name();
        return Err(err);
    }

    // Written once nothing but the rename can fail, so the rename is the only step whose failure
    // leaves the repo describing a namespace it is not in, with the entry naming the same one.
    if let Err(err) = config.save(util::fs::config_filepath(&from_dir)) {
        give_back_the_name();
        return Err(err.into());
    }
    let moved = util::fs::rename(&from_dir, &to_dir);
    // Again after the move, so no name index handle opened during it answers for `from_dir` and no
    // commit count handle keeps the old files open.
    workspace_name_index::remove_from_cache_with_children(&from_dir);
    remove_commit_count_db_from_cache_with_children(&from_dir);
    moved?;

    let updated_repo =
        get_by_namespace_and_name(sync_dir, to_namespace, repo_name, server_s3_opts)?;
    match updated_repo {
        Some(new_repo) => Ok(new_repo),
        None => Err(OxenError::FailedTransfer),
    }
}

/// Refuses `namespace`/`name` as the name of the repository `repo_uuid` where the server already
/// finds a different repository at that address without its name table ([`resolve_unrecorded`]),
/// spelled as given or lowercased as the name table folds it. The name table refuses a name it
/// records for another repository on its own, so with both a name never takes an address from the
/// repository it leads to.
///
/// # Errors
/// [`OxenError::RepoAlreadyExists`] when the address leads to another repository.
fn refuse_address_held_elsewhere(
    sync_dir: &Path,
    namespace: &str,
    name: &str,
    repo_uuid: Uuid,
) -> Result<(), OxenError> {
    let (folded_namespace, folded_name) =
        (namespace.to_ascii_lowercase(), name.to_ascii_lowercase());
    for (namespace, name) in [(namespace, name), (&folded_namespace, &folded_name)] {
        let Some(occupant) = resolve_unrecorded(sync_dir, namespace, name)? else {
            continue;
        };
        // A directory whose config does not read counts as another repository's, so the check
        // fails closed.
        let holder = RepositoryConfig::from_file(util::fs::config_filepath(&occupant))
            .ok()
            .and_then(|config| config.identity)
            .map(|identity| identity.repo_uuid);
        if holder != Some(repo_uuid) {
            return Err(OxenError::RepoAlreadyExists(Box::new(
                RepoNew::from_namespace_name(namespace, name, None),
            )));
        }
    }
    Ok(())
}

/// Record `name` as sitting in `to` rather than `from` in the server's name table. Swapping `from`
/// and `to` undoes the move. Writes nothing where a repository other than `repo_uuid` holds the
/// name.
///
/// # Errors
/// [`OxenError::RepoAlreadyExists`] when a repository in `to` already holds `name`.
fn move_recorded_name(
    sync_dir: &Path,
    from: Option<&str>,
    to: Option<&str>,
    name: &str,
    repo_uuid: Uuid,
) -> Result<(), OxenError> {
    let table = name_table::NameTable::new(sync_dir);
    match (from, to) {
        (Some(from), Some(to)) => table.move_to_namespace(from, name, to, repo_uuid),
        (Some(from), None) => table.release(from, name, repo_uuid),
        (None, Some(to)) => table.claim(to, name, repo_uuid).map(|_| ()),
        (None, None) => Ok(()),
    }
}

static VALID_REPO_NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[[:alnum:]][[:alnum:]_.\-]+$").unwrap());

// A namespace is addressed by whatever control plane owns namespaces above the server, so it holds
// to the narrower rule those names have to satisfy as well.
static VALID_NAMESPACE_NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[[:alnum:]][[:alnum:]_\-]{1,49}$").unwrap());

/// Whether `name` is valid in the repository position: an alphanumeric first character, then one or
/// more alphanumerics, `_`, `.`, or `-`, so at least two characters in all.
pub fn is_valid_repo_name(name: &str) -> bool {
    VALID_REPO_NAME_RE.is_match(name)
}

/// Whether `name` is valid in the namespace position, which is stricter than the repository
/// position: an alphanumeric first character, then one to forty-nine alphanumerics, `_`, or `-`, so
/// no `.` and at most fifty characters in all.
pub fn is_valid_namespace_name(name: &str) -> bool {
    VALID_NAMESPACE_NAME_RE.is_match(name)
}

/// Create a repository under `root_dir`, recording `identity` as who it is and placed by the UUID
/// it records. A create that fails gives back the name it claimed and removes the directory it
/// made, with the version files stored for it.
///
/// # Errors
/// [`OxenError::InvalidNamespaceName`] when the namespace is not a valid namespace name, or names a
/// directory the server keeps for its own state.
/// [`OxenError::RepoAlreadyExists`] when `{namespace}/{name}`, or the name `identity` records,
/// already leads to another repository, or when another repository holds that name.
/// [`OxenError::RepoUuidTaken`] when a repository is already placed by the UUID `identity` records.
/// [`OxenError::PathOutsideWorkingTree`] or [`OxenError::EmptyPath`] when a seed file's path does
/// not name a file inside the repository.
/// [`OxenError::InternalError`] when there is no `identity`.
pub async fn create(
    root_dir: &Path,
    new_repo: RepoNew,
    identity: Option<RepoIdentity>,
    server_s3_opts: Option<&S3Opts>,
) -> Result<LocalRepository, OxenError> {
    if !is_valid_repo_name(&new_repo.name) {
        return Err(OxenError::InvalidRepoName(new_repo.name.into()));
    }
    if !is_valid_namespace_name(&new_repo.namespace) || is_server_owned(&new_repo.namespace) {
        return Err(OxenError::InvalidNamespaceName(new_repo.namespace.into()));
    }
    let Some(identity) = identity else {
        return Err(OxenError::internal_error(format!(
            "{}/{} has no identity to create it with",
            new_repo.namespace, new_repo.name
        )));
    };

    // The address and the name it records are checked ahead of the claim, so a create turned away
    // records no name. The claim is made before the repository is created, so of two creates of
    // one name exactly one proceeds. Only a name this call records is given back when the creation
    // fails: one the repository already held is its own either way.
    let held = identity.held_name();
    let sync_dir = root_dir.to_path_buf();
    let (namespace, name) = (new_repo.namespace.clone(), new_repo.name.clone());
    let repo_uuid = identity.repo_uuid;
    let give_back = edit_name_table(root_dir, move |table| {
        refuse_address_held_elsewhere(&sync_dir, &namespace, &name, repo_uuid)?;
        let Some((namespace, name, repo_uuid)) = held else {
            return Ok(None);
        };
        refuse_address_held_elsewhere(&sync_dir, &namespace, &name, repo_uuid)?;
        let claimed = table.claim(&namespace, &name, repo_uuid)?;
        Ok(claimed.then_some((namespace, name, repo_uuid)))
    })
    .await?;

    let created = create_unclaimed(root_dir, new_repo, identity, server_s3_opts).await;
    if created.is_err()
        && let Some((namespace, name, repo_uuid)) = give_back
    {
        let given_back = format!("{namespace}/{name}");
        if let Err(err) = edit_name_table(root_dir, move |table| {
            table.release(&namespace, &name, repo_uuid)
        })
        .await
        {
            log::error!("Failed to give back {given_back} after its create failed: {err}");
        }
    }
    created
}

/// Run `edit` against the server's name table under `sync_dir`, off the async worker.
///
/// The table is opened and `edit`'s transaction commits inside one blocking task.
async fn edit_name_table<R, F>(sync_dir: &Path, edit: F) -> Result<R, OxenError>
where
    F: FnOnce(&name_table::NameTable) -> Result<R, OxenError> + Send + 'static,
    R: Send + 'static,
{
    let table = name_table::NameTable::new(sync_dir);
    tasks::spawn_blocking(move || edit(&table)).await?
}

/// Create the repository under `sync_dir`, recording `identity` as who it is and placed by the UUID
/// it records, leaving the server's name table alone. A create that fails after making the
/// repository's directory removes it, and the version files stored for it.
///
/// `new_repo`'s namespace and name are the caller's to validate.
///
/// # Errors
/// [`OxenError::RepoUuidTaken`] when a repository is already placed by that UUID.
async fn create_unclaimed(
    sync_dir: &Path,
    mut new_repo: RepoNew,
    identity: RepoIdentity,
    server_s3_opts: Option<&S3Opts>,
) -> Result<LocalRepository, OxenError> {
    let files = new_repo.files.take().unwrap_or_default();
    let sync_dir = sync_dir.to_path_buf();
    let server_s3_opts = server_s3_opts.cloned();
    let (repo_dir, saved) = tasks::spawn_blocking(move || {
        let repo_dir = create_placed_repo_dir(&sync_dir, identity.repo_uuid)?;
        log::debug!("repositories::create repo dir: {repo_dir:?}");
        let saved = save_new_repo(&repo_dir, &new_repo, identity, server_s3_opts.as_ref());
        Ok::<_, OxenError>((repo_dir, saved))
    })
    .await??;
    let local_repo = match saved {
        Ok(local_repo) => local_repo,
        Err(err) => {
            remove_failed_create_dir(&repo_dir).await;
            return Err(err);
        }
    };
    if let Err(err) = set_up_new_repo(&local_repo, files).await {
        if let Err(cause) = local_repo.version_store().destroy().await {
            tracing::error!(
                oxen.repository_path = %repo_dir.display(),
                oxen.repository_id = local_repo.repo_uuid().map(tracing::field::display),
                exception.message = ?cause,
                "Could not remove the version files of a failed create"
            );
        }
        drop(local_repo);
        remove_failed_create_dir(&repo_dir).await;
        return Err(err);
    }
    Ok(local_repo)
}

/// Remove the directory a failed create made, logging a removal that fails.
async fn remove_failed_create_dir(repo_dir: &Path) {
    if let Err(cause) = delete_dir(repo_dir).await {
        tracing::error!(
            oxen.repository_path = %repo_dir.display(),
            exception.message = ?cause,
            "Could not remove the directory of a failed create"
        );
    }
}

/// Write the config of the new repository at `repo_dir`, which must exist, recording `identity` as
/// who it is.
fn save_new_repo(
    repo_dir: &Path,
    new_repo: &RepoNew,
    identity: RepoIdentity,
    server_s3_opts: Option<&S3Opts>,
) -> Result<LocalRepository, OxenError> {
    // Create oxen hidden dir
    let hidden_dir = util::fs::oxen_hidden_dir(repo_dir);
    log::debug!("repositories::create hidden dir: {hidden_dir:?}");
    util::fs::create_dir_all(&hidden_dir)?;

    // Create config file
    let config = crate::config::RepositoryConfig {
        storage: new_repo
            .storage_kind
            .map(|kind| crate::storage::StorageConfig {
                kind,
                versions_path: None,
            }),
        merkle_node_backend: Some(MerkleNodeBackend::Lmdb),
        identity: Some(identity),
        ..Default::default()
    };
    let local_repo = LocalRepository::new_with_server_opts(repo_dir, config, server_s3_opts)?;
    local_repo.save()?;
    Ok(local_repo)
}

/// Initialize the version store and `HEAD` of the new repository `local_repo`, then add and commit
/// `files`. An empty list commits nothing.
async fn set_up_new_repo(
    local_repo: &LocalRepository,
    mut files: Vec<FileNew>,
) -> Result<(), OxenError> {
    // Resolve each seed file's path inside the new repository before writing any, so a path that
    // would land outside it fails the create with nothing written.
    for file in &mut files {
        file.path = util::fs::validate_and_normalize_path(&file.path)?;
    }

    // Initialize version store
    let version_store = local_repo.version_store();
    version_store.init().await?;

    let user = files.first().map(|file| file.user.clone());
    log::debug!("repositories::create files: {:?}", files.len());
    let repo = local_repo.clone();
    let paths = tasks::spawn_blocking(move || {
        // Create history dir
        let history_dir = util::fs::oxen_hidden_dir(&repo.path).join(constants::HISTORY_DIR);
        util::fs::create_dir_all(history_dir)?;

        // Create HEAD file and point it to DEFAULT_BRANCH_NAME
        with_ref_manager(&repo, |manager| {
            manager.set_head(constants::DEFAULT_BRANCH_NAME)?;
            Ok(())
        })?;

        // Every publish fsyncs, so the whole materialization runs in this one offload.
        files
            .into_iter()
            .map(|file| {
                let path = repo.path.join(file.path);
                AtomicFile::new(&path).write(&file.contents.into_bytes())?;
                Ok(path)
            })
            .collect::<Result<Vec<PathBuf>, OxenError>>()
    })
    .await??;

    let Some(user) = user else {
        return Ok(());
    };
    for path in &paths {
        add(local_repo, path).await?;
    }

    let repo = local_repo.clone();
    tasks::spawn_blocking(move || {
        let commit = core::v_latest::commits::commit_with_user(&repo, "Initial commit", &user)?;
        branches::create(&repo, constants::DEFAULT_BRANCH_NAME, &commit.id)?;
        Ok::<(), OxenError>(())
    })
    .await??;
    Ok(())
}

/// Give back the name the repository at `repo_dir` records, so another repository may take it.
///
/// Writes nothing where the config cannot be read, or records no name of its own, since a
/// repository the server can read no name for holds no entry that can be shown to be its.
pub async fn release_recorded_name(sync_dir: &Path, repo_dir: &Path) -> Result<(), OxenError> {
    let sync_dir = sync_dir.to_path_buf();
    let repo_dir = repo_dir.to_path_buf();
    tasks::spawn_blocking(move || {
        let Some((namespace, name, repo_uuid)) = held_name_in_config(&repo_dir) else {
            return Ok(());
        };
        name_table::NameTable::new(&sync_dir).release(&namespace, &name, repo_uuid)
    })
    .await?
}

/// The name recorded in the config at `repo_dir`, with the UUID holding it.
///
/// `None` where the config cannot be read, or records no name of its own.
fn held_name_in_config(repo_dir: &Path) -> Option<(String, String, Uuid)> {
    let config = RepositoryConfig::from_file(util::fs::config_filepath(repo_dir))
        .inspect_err(|err| log::warn!("Cannot read the name recorded at {repo_dir:?}: {err}"))
        .ok()?;
    config.identity.as_ref().and_then(RepoIdentity::held_name)
}

/// Removes a repository: its version blobs, then its directory.
///
/// Consumes `repo` so the Merkle node store it owns closes before the directory is removed. A
/// directory removed around an open LMDB env keeps the mapped `data.mdb` and `lock.mdb`, which
/// fails the removal on Windows and on NFS.
pub async fn delete(repo: LocalRepository) -> Result<(), OxenError> {
    if !repo.path.exists() {
        let err = format!("Repository does not exist {:?}", repo.path);
        return Err(OxenError::basic_str(err));
    }

    // Remove the stored version files first: for non-local backends (and local stores with a
    // custom versions_path) they live outside the repo directory.
    repo.version_store().destroy().await?;

    let path = repo.path.clone();
    drop(repo);
    delete_dir(&path).await
}

/// Removes a repository's directory.
///
/// Version blobs held outside the directory survive, so prefer [`delete`] whenever the repository
/// can be opened.
pub async fn delete_dir(path: &Path) -> Result<(), OxenError> {
    let path = path.to_path_buf();
    tasks::spawn_blocking(move || -> Result<(), OxenError> {
        // Close DB instances before trying to delete the directory
        core::staged::remove_from_cache_with_children(&path)?;
        core::refs::ref_manager::remove_from_cache(&path)?;
        workspace_name_index::remove_from_cache_with_children(&path);
        remove_commit_count_db_from_cache_with_children(&path);

        // Drop cached DuckDB connections too. On NFS, unlinking a still-open file leaves a hidden
        // .nfsXXXX entry that fails the rmdir with ENOTEMPTY.
        core::db::data_frames::df_db::remove_df_db_from_cache_with_children(&path)?;

        log::debug!("Deleting repo directory: {path:?}");
        let removed = util::fs::remove_dir_all(&path);
        // Again after the removal, so no name index or commit count handle opened during it
        // survives.
        workspace_name_index::remove_from_cache_with_children(&path);
        remove_commit_count_db_from_cache_with_children(&path);
        removed
    })
    .await??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::api::requests::RepoNew;
    use crate::config::RepositoryConfig;
    use crate::config::UserConfig;
    use crate::constants;
    use crate::constants::OXEN_HIDDEN_DIR;
    use crate::core::repo_locks;
    use crate::core::workspaces::workspace_name_index;
    use crate::error::OxenError;
    use crate::migrations;
    use crate::model::file::{FileContents, FileNew};
    use crate::model::{Commit, LocalRepository, RepoIdentity};
    use crate::namespaces;
    use crate::repositories;
    use crate::repositories::name_table::NameTable;
    use crate::sync_dir::{self, NAME_TABLE_DIR, namespace_called_repo, placed_repo_dir};
    use crate::test;
    use crate::util;
    use std::path::{Path, PathBuf};
    use tempfile::TempDir;
    use time::OffsetDateTime;
    use uuid::Uuid;

    /// The identity a server that owns its namespaces would record for a new repo.
    fn server_identity(namespace: &str, name: &str) -> Option<RepoIdentity> {
        Some(RepoIdentity::minted(namespace, name))
    }

    #[tokio::test]
    async fn test_delete_removes_custom_versions_path_outside_repo() -> Result<(), OxenError> {
        use crate::config::RepositoryConfig;
        use crate::storage::{StorageConfig, StorageKind};
        use bytes::Bytes;

        test::run_empty_dir_test_async(|dir| async move {
            // A local store whose versions root lives OUTSIDE the repo directory: deleting
            // the repo directory alone would leak it.
            let repo_path = dir.join("repo");
            let custom_root = dir.join("custom-versions");
            util::fs::create_dir_all(util::fs::oxen_hidden_dir(&repo_path))?;

            let repo = LocalRepository::new(
                &repo_path,
                RepositoryConfig {
                    storage: Some(StorageConfig {
                        kind: StorageKind::Local,
                        versions_path: Some(custom_root.clone()),
                    }),
                    ..Default::default()
                },
            )?;
            repo.save()?;

            let data = b"leak check";
            let hash = util::hasher::hash_buffer(data);

            let store = repo.version_store();
            store.init().await?;
            store.store_version(&hash, Bytes::from_static(data)).await?;
            assert!(store.version_exists(&hash).await?);
            assert!(custom_root.exists());

            let index = workspace_name_index::get_index(&repo)?;
            index.put("a-workspace", "a-workspace-id")?;
            drop(index);

            repositories::delete(repo).await?;

            assert!(
                !custom_root.exists(),
                "custom versions root must be removed"
            );
            assert!(!repo_path.exists(), "repo directory must be removed");

            util::fs::create_dir_all(util::fs::oxen_hidden_dir(&repo_path))?;
            let recreated = LocalRepository::new(&repo_path, RepositoryConfig::default())?;
            assert_eq!(
                workspace_name_index::get_index(&recreated)?.get_id_by_name("a-workspace")?,
                None,
                "a repository created at a deleted one's path starts with an empty name index"
            );
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_create_records_identity_under_oxen_server() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let repo_new = RepoNew::from_namespace_name("ox", "cats", None);
            let repo =
                repositories::create(&sync_dir, repo_new, server_identity("ox", "cats"), None)
                    .await?;

            let identity = repo.identity.clone().expect("create records identity");
            assert_eq!(identity.name.as_deref(), Some("cats"));
            assert_eq!(
                NameTable::new(&sync_dir).get("ox", "cats")?,
                Some(identity.repo_uuid),
                "creating a repository claims the name it records"
            );

            let placed_dir = placed_repo_dir(&sync_dir, identity.repo_uuid);
            assert_eq!(repo.path, placed_dir, "a repository with a UUID is placed by it");
            assert!(
                !sync_dir.join("ox").exists(),
                "nothing is made at the namespace's directory"
            );
            assert_eq!(
                namespace_called_repo(&sync_dir),
                None,
                "the directory of repositories placed by UUID carries its marker"
            );

            // The config on disk is the authoritative record, so it has to hold the same thing.
            drop(repo);
            let reloaded = LocalRepository::from_dir(&placed_dir)?;
            assert_eq!(reloaded.identity.as_ref(), Some(&identity));

            let same_uuid = Some(RepoIdentity {
                name: Some("dogs".to_string()),
                ..identity.clone()
            });
            let repo_new = RepoNew::from_namespace_name("ox", "dogs", None);
            let taken = repositories::create(&sync_dir, repo_new, same_uuid, None).await;
            assert!(
                matches!(taken, Err(OxenError::RepoUuidTaken(repo_uuid)) if repo_uuid == identity.repo_uuid),
                "a UUID another repository is placed by is refused, got: {taken:?}"
            );
            assert_eq!(
                NameTable::new(&sync_dir).get("ox", "dogs")?,
                None,
                "the refused create gives its name back"
            );
            assert_eq!(
                LocalRepository::from_dir(&placed_dir)?.identity.as_ref(),
                Some(&identity),
                "the refused create leaves the repository placed by that UUID alone"
            );

            // Addresses that already lead to a repository without the name table: one spelling a
            // placed repository's UUID, and one naming a legacy directory in another case.
            let legacy = test::create_legacy_repo(&sync_dir, "ox", "dogs")?;
            let held = [
                ("ox", identity.repo_uuid.to_string(), placed_dir.clone()),
                ("OX", "Dogs".to_string(), legacy.path),
            ];
            for (namespace, name, leads_to) in held {
                // The address as the repository it leads to spells it, since only a filesystem that
                // ignores case finds a legacy directory under another spelling.
                let (address_namespace, address_name) =
                    (namespace.to_ascii_lowercase(), name.to_ascii_lowercase());
                let repo_new = RepoNew::from_namespace_name(namespace, &name, None);
                let taken = repositories::create(
                    &sync_dir,
                    repo_new,
                    server_identity(namespace, &name),
                    None,
                )
                .await;
                assert!(
                    matches!(taken, Err(OxenError::RepoAlreadyExists(_))),
                    "{namespace}/{name} already leads to a repository, got: {taken:?}"
                );
                assert_eq!(
                    NameTable::new(&sync_dir).get(namespace, &name)?,
                    None,
                    "the refused create of {namespace}/{name} records no name"
                );
                assert_eq!(
                    repositories::get_by_namespace_and_name(
                        &sync_dir,
                        &address_namespace,
                        &address_name,
                        None
                    )?
                    .map(|repo| repo.path),
                    Some(leads_to),
                    "{address_namespace}/{address_name} still leads where it did"
                );
            }

            // Under an auth provider the address is the new repository's own UUID, and the names it
            // records are what it would take.
            let repo_uuid = Uuid::new_v4();
            let repo_new = RepoNew::from_namespace_name("bessie", repo_uuid.to_string(), None);
            let hints = Some(RepoIdentity {
                repo_uuid,
                namespace: Some("bessie".to_string()),
                name: Some(identity.repo_uuid.to_string()),
            });
            let taken = repositories::create(&sync_dir, repo_new, hints, None).await;
            assert!(
                matches!(taken, Err(OxenError::RepoAlreadyExists(_))),
                "names spelling another repository's address are refused, got: {taken:?}"
            );
            assert_eq!(
                repositories::get_by_namespace_and_name(
                    &sync_dir,
                    "bessie",
                    identity.repo_uuid.to_string(),
                    None
                )?
                .map(|repo| repo.path),
                Some(placed_dir),
                "the address still leads to the repository placed by that UUID"
            );
            assert!(
                !placed_repo_dir(&sync_dir, repo_uuid).exists(),
                "the refused create makes no directory"
            );

            Ok(())
        })
        .await
    }

    /// A migration records identity while its caller holds the repository it opened beforehand, so
    /// the hints follow the config rather than that snapshot.
    #[tokio::test]
    async fn test_record_name_hints_fills_hints_recorded_after_the_repo_was_opened()
    -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let repo = test::create_legacy_repo(&sync_dir, "ox", "cats")?;
            let path = util::fs::config_filepath(&repo.path);

            let mut config = RepositoryConfig::from_file(&path)?;
            config.identity = Some(RepoIdentity::hintless(Uuid::new_v4()));
            config.save(&path)?;

            repositories::record_name_hints(&sync_dir, &repo, Some("bessie"), Some("kittens"))?;

            let identity = RepositoryConfig::from_file(&path)?
                .identity
                .expect("identity is intact");
            assert_eq!(identity.namespace.as_deref(), Some("bessie"));
            assert_eq!(identity.name.as_deref(), Some("kittens"));

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_record_name_hints_fills_hints_a_repo_does_not_hold() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let repo_new = RepoNew::from_namespace_name("ox", "cats", None);
            let repo_uuid = Uuid::new_v4();
            let repo = repositories::create(
                &sync_dir,
                repo_new,
                Some(RepoIdentity::hintless(repo_uuid)),
                None,
            )
            .await?;
            let path = util::fs::config_filepath(&repo.path);

            repositories::record_name_hints(&sync_dir, &repo, Some("bessie"), None)?;
            assert!(
                !sync_dir.join(NAME_TABLE_DIR).exists(),
                "half a name is no name, so nothing is claimed and no table is opened"
            );

            repositories::record_name_hints(&sync_dir, &repo, Some("bessie"), Some("kittens"))?;

            let identity = RepositoryConfig::from_file(&path)?
                .identity
                .expect("identity is intact");
            assert_eq!(identity.namespace.as_deref(), Some("bessie"));
            assert_eq!(identity.name.as_deref(), Some("kittens"));
            let table = NameTable::new(&sync_dir);
            assert_eq!(
                table.get("bessie", "kittens")?,
                Some(repo_uuid),
                "completing a name records the repository under it"
            );

            // A legacy directory already leads to another repository at bessie/cats, in any case.
            let legacy = test::create_legacy_repo(&sync_dir, "bessie", "cats")?;
            let err = repositories::rename(&sync_dir, &repo, "Cats")
                .expect_err("a name another repository's directory leads to cannot be taken");
            assert!(
                matches!(err, OxenError::RepoAlreadyExists(_)),
                "expected a name conflict, got {err:?}"
            );
            assert_eq!(
                (
                    table.get("bessie", "kittens")?,
                    table.get("bessie", "cats")?
                ),
                (Some(repo_uuid), None),
                "a refused rename leaves the name table as it was"
            );
            assert_eq!(
                repositories::get_by_namespace_and_name(&sync_dir, "bessie", "cats", None)?
                    .map(|repo| repo.path),
                Some(legacy.path),
                "bessie/cats still leads to the legacy repository"
            );

            // Back to holding no name, with the next one it would be given already taken, so two
            // repositories cannot come to record one name.
            let mut config = RepositoryConfig::from_file(&path)?;
            config.identity = Some(RepoIdentity::hintless(repo_uuid));
            config.save(&path)?;
            let err =
                repositories::record_name_hints(&sync_dir, &repo, Some("bessie"), Some("cats"))
                    .expect_err("a name another repository's directory leads to cannot be taken");
            assert!(
                matches!(err, OxenError::RepoAlreadyExists(_)),
                "expected a name conflict, got {err:?}"
            );
            assert_eq!(
                table.get("bessie", "cats")?,
                None,
                "a refused hint records no name"
            );
            table.claim("bessie", "mittens", Uuid::new_v4())?;

            let err =
                repositories::record_name_hints(&sync_dir, &repo, Some("bessie"), Some("mittens"))
                    .expect_err("a name another repository holds cannot be recorded");
            assert!(
                matches!(err, OxenError::RepoAlreadyExists(_)),
                "expected a name conflict, got {err:?}"
            );
            let identity = RepositoryConfig::from_file(&path)?
                .identity
                .expect("identity is intact");
            assert_eq!(
                (identity.namespace, identity.name),
                (None, None),
                "a refused claim leaves the repository recording no name"
            );

            Ok(())
        })
        .await
    }

    /// A hint already recorded is what the repository is called; a later request restating it
    /// differently must not rename anything.
    #[tokio::test]
    async fn test_record_name_hints_leaves_hints_already_recorded() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let repo_new = RepoNew::from_namespace_name("ox", "cats", None);
            let repo =
                repositories::create(&sync_dir, repo_new, server_identity("ox", "cats"), None)
                    .await?;
            let path = util::fs::config_filepath(&repo.path);
            let before = std::fs::metadata(&path)?.modified()?;

            repositories::record_name_hints(&sync_dir, &repo, Some("bessie"), Some("kittens"))?;

            let identity = RepositoryConfig::from_file(&path)?
                .identity
                .expect("identity is intact");
            assert_eq!(identity.namespace.as_deref(), Some("ox"));
            assert_eq!(identity.name.as_deref(), Some("cats"));
            assert_eq!(
                std::fs::metadata(&path)?.modified()?,
                before,
                "recording nothing new must not touch the config"
            );

            Ok(())
        })
        .await
    }

    /// Identity stays all-or-nothing: a repo carrying none does not acquire a bare name.
    #[tokio::test]
    async fn test_record_name_hints_leaves_a_repo_without_identity_alone() -> Result<(), OxenError>
    {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let repo = test::create_legacy_repo(&sync_dir, "ox", "cats")?;

            repositories::record_name_hints(&sync_dir, &repo, Some("bessie"), Some("kittens"))?;

            let config = RepositoryConfig::from_file(util::fs::config_filepath(&repo.path))?;
            assert_eq!(config.identity, None);

            Ok(())
        })
        .await
    }

    /// A maintenance operation runs with the repository to itself, so the hint write refuses its
    /// turn rather than rewriting the config underneath it.
    #[tokio::test]
    async fn test_record_name_hints_refuses_while_a_maintenance_operation_holds_the_repo()
    -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let repo_new = RepoNew::from_namespace_name("ox", "cats", None);
            let repo = repositories::create(
                &sync_dir,
                repo_new,
                Some(RepoIdentity::hintless(Uuid::new_v4())),
                None,
            )
            .await?;

            repo_locks::with_repo_exclusive(&repo, async {
                assert!(matches!(
                    repositories::record_name_hints(&sync_dir, &repo, None, Some("kittens")),
                    Err(OxenError::LockTimeout(_))
                ));
                Ok::<(), OxenError>(())
            })
            .await?;

            let identity = RepositoryConfig::from_file(util::fs::config_filepath(&repo.path))?
                .identity
                .expect("identity is intact");
            assert_eq!(identity.name, None, "the hint is untouched");

            Ok(())
        })
        .await
    }

    /// Create `ox/cats` with `identity`, then move it to `bessie`.
    async fn transferred(
        sync_dir: &Path,
        identity: RepoIdentity,
        namespace_hint: Option<&str>,
    ) -> Result<LocalRepository, OxenError> {
        let repo_new = RepoNew::from_namespace_name("ox", "cats", None);
        drop(repositories::create(sync_dir, repo_new, Some(identity), None).await?);
        repositories::transfer_namespace(sync_dir, "cats", "ox", "bessie", namespace_hint, None)
    }

    #[tokio::test]
    async fn test_transfer_namespace_moves_the_namespace_hint() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let identity = RepoIdentity::minted("ox", "cats");
            let repo_uuid = identity.repo_uuid;

            let moved = transferred(&sync_dir, identity, Some("bessie")).await?;

            assert_eq!(
                moved.path,
                placed_repo_dir(&sync_dir, repo_uuid),
                "a repository placed by UUID stays in its directory"
            );
            let moved_identity = moved.identity.as_ref().expect("identity survives the move");
            assert_eq!(moved_identity.namespace.as_deref(), Some("bessie"));
            assert_eq!(
                moved.repo_uuid(),
                Some(repo_uuid),
                "a namespace move must not change the repo's identity"
            );
            let table = NameTable::new(&sync_dir);
            assert_eq!(
                (table.get("ox", "cats")?, table.get("bessie", "cats")?),
                (None, Some(repo_uuid)),
                "the entry moves to the namespace the repo now records"
            );

            Ok(())
        })
        .await
    }

    /// A repo created before the server recorded identity must come out of a move still carrying
    /// none, rather than gaining a name hint with no UUID beside it.
    #[tokio::test]
    async fn test_transfer_namespace_leaves_a_repo_without_identity_alone() -> Result<(), OxenError>
    {
        test::run_empty_dir_test_async(|sync_dir| async move {
            drop(test::create_legacy_repo(&sync_dir, "ox", "cats")?);
            let moved = repositories::transfer_namespace(
                &sync_dir,
                "cats",
                "ox",
                "bessie",
                Some("bessie"),
                None,
            )?;
            assert_eq!(moved.identity, None);
            Ok(())
        })
        .await
    }

    /// The hint is written only once nothing else can fail, so a transfer that cannot even start
    /// leaves the repo describing the namespace it is still in, and its name-table entry where it
    /// was. A transfer whose move fails leaves no destination directory behind to refuse a retry.
    #[tokio::test]
    async fn test_transfer_namespace_leaves_the_hint_alone_when_the_move_cannot_start()
    -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let identity = RepoIdentity::minted("ox", "cats");
            let repo = test::create_legacy_repo_with_identity(&sync_dir, "ox", "cats", identity)?;
            let repo_uuid = repo.repo_uuid().expect("a server identity carries a UUID");
            let repo_path = repo.path.clone();
            drop(repo);

            let refused =
                repositories::transfer_namespace(&sync_dir, "cats", "ox", "Repo", None, None);
            assert!(
                matches!(refused, Err(OxenError::InvalidNamespaceName(_))),
                "a server-owned namespace is refused in any case, got: {refused:?}"
            );

            // A file where the destination namespace directory belongs, so the transfer fails
            // creating it, after the point the hint used to be written.
            util::fs::write_to_path(sync_dir.join("bessie"), "not a directory")?;

            let result = repositories::transfer_namespace(
                &sync_dir,
                "cats",
                "ox",
                "bessie",
                Some("bessie"),
                None,
            );
            assert!(result.is_err(), "the transfer must fail");

            let identity = RepositoryConfig::from_file(util::fs::config_filepath(&repo_path))?
                .identity
                .expect("identity is intact");
            assert_eq!(
                identity.namespace.as_deref(),
                Some("ox"),
                "a transfer that never moved anything must not have rewritten the hint"
            );
            let table = NameTable::new(&sync_dir);
            assert_eq!(
                (table.get("ox", "cats")?, table.get("bessie", "cats")?),
                (Some(repo_uuid), None),
                "a transfer that never moved anything must not have moved the entry either"
            );

            // Two transfers refused before anything moves: one whose recorded name would cover a
            // directory another repository's address leads to, and one whose destination address
            // the name table already gives a repository placed by UUID.
            util::fs::write_to_path(sync_dir.join("zoo").join("cats").join(".oxen"), "taken")?;
            let repo_new = RepoNew::from_namespace_name("eel", "cats", None);
            let placed =
                repositories::create(&sync_dir, repo_new, server_identity("eel", "cats"), None)
                    .await?;
            for (to, hint) in [("ant", "zoo"), ("eel", "yak")] {
                let refused =
                    repositories::transfer_namespace(&sync_dir, "cats", "ox", to, Some(hint), None);
                assert!(
                    matches!(refused, Err(OxenError::RepoAlreadyExists(_))),
                    "a transfer to {to} recording {hint} is refused, got: {refused:?}"
                );
                let identity = RepositoryConfig::from_file(util::fs::config_filepath(&repo_path))?
                    .identity
                    .expect("identity is intact");
                assert_eq!(
                    (identity.namespace.as_deref(), table.get("ox", "cats")?),
                    (Some("ox"), Some(repo_uuid)),
                    "a refused transfer to {to} leaves the hint and the entry where they were"
                );
                assert!(
                    repo_path.exists(),
                    "a refused transfer to {to} leaves the directory where it was"
                );
            }
            assert_eq!(
                repositories::get_by_namespace_and_name(&sync_dir, "eel", "cats", None)?
                    .map(|repo| repo.path),
                Some(placed.path),
                "eel/cats still leads to the repository placed by UUID"
            );

            // With `owl` a link to a directory inside the repository, the move would put the
            // repository inside itself, which fails whatever the process's privileges, after the
            // transfer has created the namespace directory and rewritten the config.
            #[cfg(unix)]
            {
                use std::fs::remove_file;
                use std::os::unix::fs::symlink;

                let owl = sync_dir.join("owl");
                util::fs::create_dir_all(repo_path.join("inside"))?;
                // Relative to the link's own directory, so it resolves wherever the test runs.
                symlink("ox/cats/inside", &owl)?;
                let to_owl = || {
                    repositories::transfer_namespace(
                        &sync_dir,
                        "cats",
                        "ox",
                        "owl",
                        Some("owl"),
                        None,
                    )
                };
                let result = to_owl();
                assert!(result.is_err(), "the move must fail, got: {result:?}");
                let identity = RepositoryConfig::from_file(util::fs::config_filepath(&repo_path))?
                    .identity
                    .expect("identity is intact");
                assert_eq!(
                    identity.namespace.as_deref(),
                    Some("owl"),
                    "the transfer failed at the move, after rewriting the config"
                );
                assert!(
                    !owl.join("cats").exists(),
                    "a failed transfer leaves no directory at the destination"
                );

                remove_file(&owl)?;
                let moved = to_owl()?;
                assert_eq!(moved.path, sync_dir.join("owl").join("cats"));
                assert!(
                    !repo_path.exists(),
                    "the retried transfer moved the repository"
                );
            }

            Ok(())
        })
        .await
    }

    /// Under an auth provider the destination is a UUID, so recording it would put a UUID in a
    /// field that means a human-readable name.
    #[tokio::test]
    async fn test_transfer_namespace_clears_the_hint_when_the_destination_is_not_a_name()
    -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let moved = transferred(&sync_dir, RepoIdentity::minted("ox", "cats"), None).await?;

            let identity = moved.identity.as_ref().expect("identity survives the move");
            assert_eq!(identity.namespace, None);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_local_repository_api_create_empty_with_commit() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let namespace: &str = "test-namespace";
            let name: &str = "test-repo-name";
            let initial_commit_id = format!("{}", uuid::Uuid::new_v4());
            let timestamp = OffsetDateTime::now_utc();
            let root_commit = Commit {
                id: initial_commit_id,
                parent_ids: vec![],
                message: String::from(constants::INITIAL_COMMIT_MSG),
                author: String::from("Ox"),
                email: String::from("ox@oxen.ai"),
                timestamp,
            };
            let repo_new = RepoNew::from_root_commit(namespace, name, root_commit);
            let identity = server_identity(namespace, name);
            let repo_path = placed_repo_dir(
                &sync_dir,
                identity.as_ref().expect("a server identity").repo_uuid,
            );
            let _repo = repositories::create(&sync_dir, repo_new, identity, None).await?;
            assert!(repo_path.exists());

            // Test that we can successful load a repository from that dir
            let _repo = LocalRepository::from_dir(&repo_path)?;

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_local_repository_api_create_with_an_empty_files_list() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let namespace: &str = "test-namespace";
            let name: &str = "test-repo-name";

            // A client can send `"files": []`, which must behave like sending no files at all.
            let repo_new =
                RepoNew::from_files(namespace, name, constants::DEFAULT_HOST, vec![], None);
            let repo =
                repositories::create(&sync_dir, repo_new, server_identity(namespace, name), None)
                    .await?;

            assert!(repo.path.exists());
            assert!(
                repositories::commits::list(&repo)?.is_empty(),
                "an empty files list should not produce a commit"
            );

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_local_repository_api_create_empty_with_files() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let namespace: &str = "test-namespace";
            let name: &str = "test-repo-name";

            let user = UserConfig::get()?.to_user();
            let file = |path: PathBuf| FileNew {
                path,
                contents: FileContents::Text(String::from("Hello world!")),
                user: user.clone(),
            };
            let identity = server_identity(namespace, name);
            let repo_path = placed_repo_dir(
                &sync_dir,
                identity.as_ref().expect("a server identity").repo_uuid,
            );

            // A disposable directory outside the sync dir that a seed path must never reach.
            let outside = TempDir::new()?;
            let canary = outside.path().join("canary.txt");

            // The second file's path runs through the first, so writing it fails after the
            // repository's directory, version store, and HEAD are made.
            let repo_new = RepoNew::from_files(
                namespace,
                name,
                constants::DEFAULT_HOST,
                vec![file("README".into()), file("README/inner".into())],
                None,
            );
            let result = repositories::create(&sync_dir, repo_new, identity.clone(), None).await;
            assert!(
                matches!(&result, Err(OxenError::FileCreate(path, _)) if *path == repo_path.join("README")),
                "the create fails writing its files, inside the directory it made: {result:?}"
            );
            assert!(
                !repo_path.exists(),
                "a failed create removes the directory it made"
            );
            assert_eq!(
                NameTable::new(&sync_dir).get(namespace, name)?,
                None,
                "a failed create gives its name back"
            );

            // A seed path that resolves outside the new repository (absolute, or climbing out
            // with `..`) is refused before any write, leaving neither the repository nor a file
            // outside it, and freeing the name for the next attempt.
            for path in [canary.clone(), PathBuf::from("../../../../../canary.txt")] {
                let repo_new = RepoNew::from_files(
                    namespace,
                    name,
                    constants::DEFAULT_HOST,
                    vec![file(path.clone())],
                    None,
                );
                let result =
                    repositories::create(&sync_dir, repo_new, identity.clone(), None).await;
                assert!(
                    matches!(result, Err(OxenError::PathOutsideWorkingTree { .. })),
                    "a seed path outside the repository is refused: {path:?} -> {result:?}"
                );
                assert!(
                    !repo_path.exists(),
                    "a refused create leaves no repository directory: {path:?}"
                );
                assert_eq!(
                    NameTable::new(&sync_dir).get(namespace, name)?,
                    None,
                    "a refused create gives its name back: {path:?}"
                );
            }
            assert!(
                !canary.exists(),
                "no seed file is written outside the repository"
            );

            // The same name and UUID again, all of which the failed creates have freed.
            let repo_new = RepoNew::from_files(
                namespace,
                name,
                constants::DEFAULT_HOST,
                vec![file("README".into())],
                None,
            );
            let _repo = repositories::create(&sync_dir, repo_new, identity, None).await?;
            assert!(repo_path.exists());

            // Test that we can successful load a repository from that dir
            let _repo = LocalRepository::from_dir(&repo_path)?;

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_local_repository_api_create_empty_no_commit() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let namespace: &str = "test-namespace";
            let name: &str = "test-repo-name";
            let repo_new = RepoNew::from_namespace_name(namespace, name, None);
            let identity = server_identity(namespace, name);
            let repo_path = placed_repo_dir(
                &sync_dir,
                identity.as_ref().expect("a server identity").repo_uuid,
            );
            let _repo = repositories::create(&sync_dir, repo_new, identity, None).await?;
            assert!(repo_path.exists());

            // Test that we can successful load a repository from that dir
            let _repo = LocalRepository::from_dir(&repo_path)?;

            Ok(())
        })
        .await
    }

    #[test]
    fn test_is_valid_repo_name_accepts_valid_names() {
        // Basic alphanumeric
        assert!(repositories::is_valid_repo_name("my-repo"));
        assert!(repositories::is_valid_repo_name("my_repo"));
        assert!(repositories::is_valid_repo_name("my.repo"));
        assert!(repositories::is_valid_repo_name("MyRepo123"));
        assert!(repositories::is_valid_repo_name("a1"));
        assert!(repositories::is_valid_repo_name("Cat-Dog-Classifier"));
        assert!(repositories::is_valid_repo_name("v2.0.1"));
        assert!(repositories::is_valid_repo_name("test_repo.v2"));
    }

    #[test]
    fn test_is_valid_repo_name_rejects_invalid_names() {
        // Spaces
        assert!(!repositories::is_valid_repo_name("repo with spaces"));
        // Starts with non-alphanumeric
        assert!(!repositories::is_valid_repo_name("-repo"));
        assert!(!repositories::is_valid_repo_name(".repo"));
        assert!(!repositories::is_valid_repo_name("_repo"));
        // Too short (must be at least 2 chars)
        assert!(!repositories::is_valid_repo_name("a"));
        assert!(!repositories::is_valid_repo_name(""));
        // Contains special characters
        assert!(!repositories::is_valid_repo_name("repo/name"));
        assert!(!repositories::is_valid_repo_name("repo@name"));
        assert!(!repositories::is_valid_repo_name("repo name"));
        assert!(!repositories::is_valid_repo_name("repo!name"));
    }

    #[test]
    fn test_is_valid_namespace_name_accepts_valid_names() {
        assert!(repositories::is_valid_namespace_name("ox"));
        assert!(repositories::is_valid_namespace_name("my-org"));
        assert!(repositories::is_valid_namespace_name("my_org"));
        assert!(repositories::is_valid_namespace_name("MyOrg123"));
        // A control plane addresses a namespace by UUID.
        assert!(repositories::is_valid_namespace_name(
            &Uuid::new_v4().to_string()
        ));
        assert!(repositories::is_valid_namespace_name(&"a".repeat(50)));
    }

    #[test]
    fn test_is_valid_namespace_name_rejects_invalid_names() {
        // Valid in the repository position, so the two rules cannot be one.
        assert!(!repositories::is_valid_namespace_name("my.org"));
        assert!(!repositories::is_valid_namespace_name("v2.0.1"));
        assert!(!repositories::is_valid_namespace_name(&"a".repeat(51)));
        assert!(!repositories::is_valid_namespace_name("a"));
        assert!(!repositories::is_valid_namespace_name(""));
        assert!(!repositories::is_valid_namespace_name("-org"));
        assert!(!repositories::is_valid_namespace_name("org name"));
        assert!(!repositories::is_valid_namespace_name("org/name"));
    }

    #[tokio::test]
    async fn test_local_repository_api_create_rejects_invalid_name() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let namespace = "test-namespace";
            let name = "repo with spaces";
            let repo_new = RepoNew::from_namespace_name(namespace, name, None);
            let result = repositories::create(&sync_dir, repo_new, None, None).await;

            assert!(result.is_err(), "Expected error but got: {result:?}");
            match result.unwrap_err() {
                OxenError::InvalidRepoName(invalid_name) => {
                    assert_eq!(invalid_name.to_string(), name);
                }
                other => panic!("Expected InvalidRepoName error, got: {other:?}"),
            }

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_local_repository_api_create_rejects_invalid_namespace() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            // A server-owned name is refused in any case, since `Repo` is `repo` on a filesystem
            // that ignores case.
            for namespace in ["-invalid-namespace", "repo", "Repo", "name_table"] {
                let repo_new = RepoNew::from_namespace_name(namespace, "valid-repo", None);
                let result = repositories::create(&sync_dir, repo_new, None, None).await;

                match result {
                    Err(OxenError::InvalidNamespaceName(invalid_name)) => {
                        assert_eq!(invalid_name.to_string(), namespace);
                    }
                    other => {
                        panic!("Expected InvalidNamespaceName for {namespace}, got: {other:?}")
                    }
                }
            }
            assert!(
                std::fs::read_dir(&sync_dir)?.next().is_none(),
                "a refused create makes nothing in the sync dir"
            );

            let repo_new = RepoNew::from_namespace_name("ox", "valid-repo", None);
            let result = repositories::create(&sync_dir, repo_new, None, None).await;
            assert!(
                matches!(result, Err(OxenError::InternalError(_))),
                "a create with no identity is refused, got {result:?}",
            );
            assert!(
                std::fs::read_dir(&sync_dir)?.next().is_none(),
                "a create refused for having no identity leaves nothing on disk"
            );

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_local_repository_api_list_namespaces_one() -> Result<(), OxenError> {
        test::run_empty_dir_test(|sync_dir| {
            let namespace: &str = "test-namespace";
            let name: &str = "cool-repo";

            let namespace_dir = sync_dir.join(namespace);
            util::fs::create_dir_all(&namespace_dir)?;
            let repo_dir = namespace_dir.join(name);
            repositories::init(&repo_dir)?;

            // The server's own state sits beside the namespaces, so neither listing may report it
            // as one.
            util::fs::create_dir_all(sync_dir.join(NAME_TABLE_DIR))?;

            let namespaces = repositories::list_namespaces(sync_dir)?;
            assert_eq!(namespaces.len(), 1);
            assert_eq!(namespaces[0], namespace);
            assert_eq!(namespaces::list(sync_dir)?, vec![namespace]);
            assert!(
                namespaces::get(sync_dir, NAME_TABLE_DIR, None)?.is_none(),
                "the server's own directory is not a namespace to look up either"
            );
            assert!(
                namespaces::get(sync_dir, &NAME_TABLE_DIR.to_uppercase(), None)?.is_none(),
                "nor is it under a name differing only in case"
            );

            // Literal names, since they are the on-disk layout.
            assert_eq!(
                namespace_called_repo(sync_dir),
                None,
                "no `repo` directory is no namespace"
            );
            let repos_dir = sync_dir.join("repo");
            util::fs::create_dir_all(&repos_dir)?;
            assert_eq!(
                namespace_called_repo(sync_dir),
                None,
                "an empty `repo` directory holds no namespace's repositories"
            );
            util::fs::create_dir_all(repos_dir.join("cats"))?;
            assert_eq!(
                namespace_called_repo(sync_dir),
                Some(repos_dir.clone()),
                "a `repo` directory without the marker is a namespace, which startup refuses"
            );
            util::fs::write_to_path(repos_dir.join("placement-v2"), "")?;
            assert_eq!(
                namespace_called_repo(sync_dir),
                None,
                "the marker makes the `repo` directory the repos dir"
            );

            Ok(())
        })
    }

    #[tokio::test]
    async fn test_local_repository_api_list_multiple_namespaces() -> Result<(), OxenError> {
        test::run_empty_dir_test(|sync_dir| {
            let namespace_1 = "my-namespace-1";
            let namespace_1_dir = sync_dir.join(namespace_1);

            let namespace_2 = "my-namespace-2";
            let namespace_2_dir = sync_dir.join(namespace_2);

            // We will not create any repos in the last namespace, to test that it gets filtered out
            let namespace_3 = "my-namespace-3";
            let _ = sync_dir.join(namespace_3);

            let _ = repositories::init(namespace_1_dir.join("testing1"))?;
            let _ = repositories::init(namespace_1_dir.join("testing2"))?;
            let _ = repositories::init(namespace_2_dir.join("testing3"))?;

            let repos = repositories::list_namespaces(sync_dir)?;
            assert_eq!(repos.len(), 2);

            Ok(())
        })
    }

    #[tokio::test]
    async fn test_local_repository_api_list_multiple_within_namespace() -> Result<(), OxenError> {
        test::run_empty_dir_test(|sync_dir| {
            let namespace = "my-namespace";
            let namespace_dir = sync_dir.join(namespace);

            let _ = repositories::init(namespace_dir.join("testing1"))?;
            let _ = repositories::init(namespace_dir.join("testing2"))?;
            let _ = repositories::init(namespace_dir.join("testing3"))?;

            let repos = repositories::list_repos_in_namespace(&namespace_dir)?;
            assert_eq!(repos.count(), 3);

            Ok(())
        })
    }

    #[test]
    fn test_repo_dir_rejects_identifiers_that_escape_the_sync_dir() {
        let sync_dir = Path::new("/data");

        for bad in ["..", ".", "", "/", "a/b", "../..", "/etc", "./x"] {
            assert!(
                matches!(
                    repositories::repo_dir(sync_dir, bad, "repo"),
                    Err(OxenError::InvalidRepoIdentifier(_))
                ),
                "namespace {bad:?} should be rejected"
            );
            assert!(
                matches!(
                    repositories::repo_dir(sync_dir, "namespace", bad),
                    Err(OxenError::InvalidRepoIdentifier(_))
                ),
                "name {bad:?} should be rejected"
            );
        }
    }

    #[test]
    fn test_repo_dir_accepts_ordinary_identifiers() -> Result<(), OxenError> {
        let sync_dir = Path::new("/data");

        assert_eq!(
            repositories::repo_dir(sync_dir, "my-namespace", "my-repo")?,
            Path::new("/data/my-namespace/my-repo")
        );
        // A dot inside a segment is ordinary; only a segment that *is* `.` or `..` is not.
        assert_eq!(
            repositories::repo_dir(sync_dir, "ns.1", "repo..name")?,
            Path::new("/data/ns.1/repo..name")
        );
        assert_eq!(
            repositories::namespace_dir(sync_dir, "my-namespace")?,
            Path::new("/data/my-namespace")
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_local_repository_api_get_by_name() -> Result<(), OxenError> {
        test::run_empty_dir_test(|sync_dir| {
            let namespace = "my-namespace";
            let name = "my-repo";
            let repo_dir = sync_dir.join(namespace).join(name);
            util::fs::create_dir_all(&repo_dir)?;

            let _ = repositories::init(&repo_dir)?;
            let table = NameTable::new(sync_dir);
            table.claim(namespace, name, Uuid::new_v4())?;
            let repo =
                repositories::get_by_namespace_and_name(sync_dir, namespace, name, None)?.unwrap();
            assert_eq!(
                repo.path, repo_dir,
                "a name whose UUID is placed nowhere resolves to the directory it names"
            );

            // Literal segments, since they are the on-disk layout.
            let repo_uuid = Uuid::from_u128(0x0a1b_2c3d_4e5f_4a6b_8c7d_9e0f_1a2b_3c4d);
            let in_name_position = repo_uuid.to_string();
            let placed_dir = sync_dir
                .join("repo")
                .join("0a")
                .join("1b")
                .join(&in_name_position);
            repositories::init(&placed_dir)?;
            let config_path = util::fs::config_filepath(&placed_dir);
            let mut config = RepositoryConfig::from_file(&config_path)?;
            config.identity = Some(RepoIdentity {
                repo_uuid,
                namespace: Some("ox".to_string()),
                name: Some("cats".to_string()),
            });
            config.save(&config_path)?;
            table.claim("ox", "cats", repo_uuid)?;
            for (namespace, name) in [
                ("ox", "cats"),
                ("OX", "Cats"),
                ("any-namespace", in_name_position.as_str()),
            ] {
                let repo =
                    repositories::get_by_namespace_and_name(sync_dir, namespace, name, None)?;
                assert_eq!(
                    repo.map(|repo| repo.path),
                    Some(placed_dir.clone()),
                    "{namespace}/{name} resolves to the repository placed by UUID"
                );
            }
            assert!(
                repositories::get_by_namespace_and_name(sync_dir, "ox", "dogs", None)?.is_none(),
                "a name nothing records or holds resolves to no repository"
            );

            let anonymous_uuid = Uuid::from_u128(0xff00_2c3d_4e5f_4a6b_8c7d_9e0f_1a2b_3c4d);
            let anonymous = anonymous_uuid.to_string();
            let anonymous_dir = sync_dir.join("repo").join("ff").join("00").join(&anonymous);
            repositories::init(&anonymous_dir)?;
            assert_eq!(
                sync_dir::placed_repo_dirs(sync_dir)?,
                vec![placed_dir.clone(), anonymous_dir],
                "the placed walk finds every repository placed by UUID, in path order"
            );

            util::fs::write_to_path(sync_dir.join(constants::LAST_MIGRATION_FILE), "20250101")?;
            util::fs::write_to_path(
                repo_dir
                    .join(OXEN_HIDDEN_DIR)
                    .join(constants::LAST_MIGRATION_FILE),
                "20260601",
            )?;
            let listed = |migration_tstamp: &str, names_in_positions| {
                Ok::<_, OxenError>(
                    migrations::list_unmigrated(
                        sync_dir,
                        migration_tstamp.to_string(),
                        names_in_positions,
                    )?
                    .into_iter()
                    .map(|repo| (repo.namespace, repo.name))
                    .collect::<Vec<_>>(),
                )
            };
            let names = |pairs: &[(&str, &str)]| {
                pairs
                    .iter()
                    .map(|(namespace, name)| (namespace.to_string(), name.to_string()))
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                listed("20260101", true)?,
                names(&[("ox", "cats"), (&anonymous, &anonymous)]),
                "a repository migrated since is left out, and a placed one is listed by its \
                 recorded names, or by its UUID where it records none"
            );
            assert_eq!(
                listed("20270101", false)?,
                names(&[
                    (namespace, name),
                    ("ox", &in_name_position),
                    (&anonymous, &anonymous)
                ]),
                "where positions carry UUIDs, a placed repository is listed by its UUID"
            );

            let in_namespace = |namespace: &str| {
                Ok::<_, OxenError>(
                    repositories::namespace_listing(sync_dir, namespace)?
                        .into_iter()
                        .map(|repo| (repo.namespace, repo.name))
                        .collect::<Vec<_>>(),
                )
            };
            assert_eq!(
                in_namespace("OX")?,
                names(&[("ox", "cats")]),
                "a namespace lists its placed repositories under the names they record"
            );
            assert_eq!(
                in_namespace(namespace)?,
                names(&[(namespace, name)]),
                "a repository in its namespace's directory is listed once, whatever the table holds"
            );
            for owned in ["repo", "Repo"] {
                assert!(
                    in_namespace(owned)?.is_empty(),
                    "the directory of repositories placed by UUID is no namespace's, as {owned}"
                );
            }
            util::fs::create_dir_all(sync_dir.join("Cow"))?;
            table.claim("cow", "calf", Uuid::new_v4())?;
            table.claim("OX", "Dogs", Uuid::new_v4())?;
            assert_eq!(
                namespaces::list(sync_dir)?,
                vec!["Cow".to_string(), namespace.to_string(), "ox".to_string()],
                "the namespaces the table records are listed once beside the directories, under \
                 the directory's spelling where one matches ignoring case"
            );
            Ok(())
        })
    }

    #[tokio::test]
    async fn test_local_repository_transfer_namespace() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|sync_dir| async move {
            let old_namespace: &str = "test-namespace-old";
            let new_namespace: &str = "test-namespace-new";

            let old_namespace_dir = sync_dir.join(old_namespace);
            let new_namespace_dir = sync_dir.join(new_namespace);

            let name = "moving-repo";

            // Create new namespace
            util::fs::create_dir_all(&new_namespace_dir)?;
            let _repo = test::create_legacy_repo(&sync_dir, old_namespace, name)?;

            let old_namespace_repos = repositories::list_repos_in_namespace(&old_namespace_dir)?;
            let new_namespace_repos = repositories::list_repos_in_namespace(&new_namespace_dir)?;

            assert_eq!(old_namespace_repos.count(), 1);
            assert_eq!(new_namespace_repos.count(), 0);

            // Drop the repo to release its LMDB env before the transfer: on Windows
            // `transfer_namespace` renames via copy-then-remove-source, and a mapped env file
            // can't be removed while this repo holds it open.
            drop(_repo);

            // Transfer to new namespace
            let updated_repo = repositories::transfer_namespace(
                &sync_dir,
                name,
                old_namespace,
                new_namespace,
                Some(new_namespace),
                None,
            )?;

            // Log out updated_repo
            log::debug!("updated_repo: {updated_repo:?}");

            let new_repo_path = sync_dir.join(new_namespace).join(name);
            assert_eq!(updated_repo.path, new_repo_path);

            // Check that the old namespace is empty
            let old_namespace_repos = repositories::list_repos_in_namespace(&old_namespace_dir)?;
            let new_namespace_repos = repositories::list_repos_in_namespace(&new_namespace_dir)?;

            assert_eq!(old_namespace_repos.count(), 0);
            assert_eq!(new_namespace_repos.count(), 1);

            Ok(())
        })
        .await
    }
}
