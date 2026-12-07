//! # Branches
//!
//! Interact with Oxen branches.
//!

use std::path::{Path, PathBuf};

use crate::core::db::dir_hashes::dir_hashes_db::dir_hash_db_path;
use crate::core::refs::with_ref_manager;
use crate::core::repo_locks;
use crate::core::v_latest::branches::OnConflict;
use crate::error::OxenError;
use crate::model::metadata::generic_metadata::GenericMetadata;
use crate::model::{Branch, Commit, CommitEntry, EntryDataType, LocalRepository};
use crate::repositories;
use crate::tasks;
use crate::view::entries::{CommitEntryVersion, PaginatedEntryVersions, ResourceVersion};
use crate::{core, util};

/// List all the local branches within a repo.
///
/// To learn only how many branches there are, call [`count`] instead, which does not build a
/// [`Branch`] for each one.
pub async fn list(repo: &LocalRepository) -> Result<Vec<Branch>, OxenError> {
    let repo = repo.clone();
    tasks::spawn_blocking(move || with_ref_manager(&repo, |manager| manager.list_branches()))
        .await?
}

/// Number of local branches in a repo, without materializing them.
pub async fn count(repo: &LocalRepository) -> Result<usize, OxenError> {
    let repo = repo.clone();
    tasks::spawn_blocking(move || with_ref_manager(&repo, |manager| manager.count_branches()))
        .await?
}

/// List all the local branches within a repo along with their head commits
pub fn list_with_commits(repo: &LocalRepository) -> Result<Vec<(Branch, Commit)>, OxenError> {
    with_ref_manager(repo, |manager| manager.list_branches_with_commits())
}

/// Get a branch by name, returning an error if it doesn't exist
pub fn get_by_name(repo: &LocalRepository, name: &str) -> Result<Branch, OxenError> {
    with_ref_manager(repo, |manager| manager.get_branch_by_name(name))?
        .ok_or_else(|| OxenError::local_branch_not_found(name))
}

/// [`get_by_name`], off the async worker.
pub async fn get_by_name_async(repo: &LocalRepository, name: &str) -> Result<Branch, OxenError> {
    let repo = repo.clone();
    let name = name.to_string();
    tasks::spawn_blocking(move || get_by_name(&repo, &name)).await?
}

/// Get commit id from a branch by name
pub fn get_commit_id(repo: &LocalRepository, name: &str) -> Result<Option<String>, OxenError> {
    with_ref_manager(repo, |manager| manager.get_commit_id_for_branch(name))
}

/// Check if a branch exists.
/// Returns Ok(false) if the branch doesn't exist.
/// Returns Err() if there was some other problem accessing the local repository.
pub fn exists(repo: &LocalRepository, name: &str) -> Result<bool, OxenError> {
    match get_by_name(repo, name) {
        Ok(_) => Ok(true),
        Err(OxenError::BranchNotFound(_)) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Get the current branch
pub fn current_branch(repo: &LocalRepository) -> Result<Option<Branch>, OxenError> {
    with_ref_manager(repo, |manager| manager.get_current_branch())
}

/// # Create a new branch from the head commit
/// This creates a new pointer to the current commit with a name,
/// it does not switch you to this branch, you still must call `checkout_branch`
pub fn create_from_head(
    repo: &LocalRepository,
    name: impl AsRef<str>,
) -> Result<Branch, OxenError> {
    let name = name.as_ref();
    let head_commit = repositories::commits::head_commit(repo)?;
    with_ref_manager(repo, |manager| manager.create_branch(name, &head_commit.id))
}

/// # Create a local branch from a specific commit id
pub fn create(
    repo: &LocalRepository,
    name: impl AsRef<str>,
    commit_id: impl AsRef<str>,
) -> Result<Branch, OxenError> {
    let name = name.as_ref();
    let commit_id = commit_id.as_ref();

    if repositories::commits::commit_id_exists(repo, commit_id)? {
        with_ref_manager(repo, |manager| manager.create_branch(name, commit_id))
    } else {
        Err(OxenError::commit_id_does_not_exist(commit_id))
    }
}

/// [`create`], off the async worker.
pub async fn create_async(
    repo: &LocalRepository,
    name: &str,
    commit_id: &str,
) -> Result<Branch, OxenError> {
    let repo = repo.clone();
    let name = name.to_string();
    let commit_id = commit_id.to_string();
    tasks::spawn_blocking(move || create(&repo, &name, &commit_id)).await?
}

/// # Create a branch and check it out in one go
/// This creates a branch with name,
/// then switches HEAD to point to the branch
pub fn create_checkout(repo: &LocalRepository, name: impl AsRef<str>) -> Result<Branch, OxenError> {
    let name = name.as_ref();
    let name = util::fs::linux_path_str(name);
    println!("Create and checkout branch: {name}");
    let head_commit = repositories::commits::head_commit(repo)?;

    with_ref_manager(repo, |manager| {
        let branch = manager.create_branch(&name, &head_commit.id)?;
        manager.set_head(&name)?;
        Ok(branch)
    })
}

/// Update the branch name to point to a commit id, creating the branch if it doesn't exist.
/// Validates that the commit exists before updating.
pub fn update(
    repo: &LocalRepository,
    name: impl AsRef<str>,
    commit_id: impl AsRef<str>,
) -> Result<Branch, OxenError> {
    let name = name.as_ref();
    let commit_id = commit_id.as_ref();

    if !repositories::commits::commit_id_exists(repo, commit_id)? {
        return Err(OxenError::RevisionNotFound(commit_id.into()));
    }

    with_ref_manager(repo, |manager| {
        if let Some(mut branch) = manager.get_branch_by_name(name)? {
            // Set the branch to point to the commit
            manager.set_branch_commit_id(name, commit_id)?;
            branch.commit_id = commit_id.to_string();
            Ok(branch)
        } else {
            manager.create_branch(name, commit_id)
        }
    })
}

/// [`update`], off the async worker, moving the branch under `name`'s branch lock. A `commit_id`
/// missing from the repository is refused with [`OxenError::RevisionNotFound`] in every case.
/// With `expected_commit_id` set, the branch moves only if its head is still that commit, and
/// otherwise stays where it is and the call returns [`OxenError::BranchHeadMismatch`], or
/// [`OxenError::BranchNotFound`] when the branch does not exist.
pub async fn update_async(
    repo: &LocalRepository,
    name: &str,
    commit_id: &str,
    expected_commit_id: Option<&str>,
) -> Result<Branch, OxenError> {
    // Moving a branch onto the head it is expected at only checks that the commit exists and the
    // branch is still at it, which needs neither the lock nor a write.
    if let Some(expected) = expected_commit_id
        && expected == commit_id
    {
        let (repo, name, expected) = (repo.clone(), name.to_string(), expected.to_string());
        return tasks::spawn_blocking(move || {
            if !repositories::commits::commit_id_exists(&repo, &expected)? {
                return Err(OxenError::RevisionNotFound(expected.into()));
            }
            with_ref_manager(&repo, |manager| {
                manager.check_branch_commit_id(&name, &expected)
            })?;
            Ok(Branch {
                name,
                commit_id: expected,
            })
        })
        .await?;
    }
    let commit_id = commit_id.to_string();
    let expected_commit_id = expected_commit_id.map(str::to_string);
    repo_locks::with_branch_lock(repo, name, move |repo, name| {
        let Some(expected) = expected_commit_id else {
            return update(repo, name, &commit_id);
        };
        if !repositories::commits::commit_id_exists(repo, &commit_id)? {
            return Err(OxenError::RevisionNotFound(commit_id.as_str().into()));
        }
        with_ref_manager(repo, |manager| {
            manager.compare_and_swap_branch_commit_id(name, &expected, &commit_id)
        })?;
        Ok(Branch {
            name: name.to_string(),
            commit_id,
        })
    })
    .await
}

/// [`verify_advance_to`]'s check of `head` against the objects it adds relative to `base`.
async fn verify_reachable_objects(
    repo: &LocalRepository,
    base: Option<&Commit>,
    head: &Commit,
) -> Result<(), OxenError> {
    let missing = repositories::tree::find_missing_added_objects(repo, base, head).await?;
    if !missing.is_empty() {
        return Err(OxenError::ReachableObjectsMissing {
            missing_nodes: missing.nodes.len(),
            missing_versions: missing.versions.len(),
        });
    }

    // Path-based serving also needs the commit's dir-hashes index — require it even when every
    // referenced object is present.
    if !dir_hash_db_path(repo, head).exists() {
        return Err(OxenError::DirHashIndexMissing {
            commit: head.id.clone(),
        });
    }

    Ok(())
}

/// Reject advancing a ref to `commit_id` unless the server can fully serve it: every merkle node
/// and version blob it adds over `base_branch`'s head is present (else `ReachableObjectsMissing`),
/// every path it adds is one a working tree can hold (else `InvalidTreePath`), and its
/// directory-hash index, needed to resolve the tree by path, exists (else `DirHashIndexMissing`).
/// A commit that doesn't exist yet is left for the ref-advance op to reject, and a missing base
/// branch checks the whole tree.
///
/// Server ref-advance paths that move onto a client-supplied commit call this first, so a ref can
/// never point at a commit the server can't serve. Local/CLI branch ops skip it, since a local
/// clone is the source of truth.
pub async fn verify_advance_to(
    repo: &LocalRepository,
    commit_id: &str,
    base_branch: &str,
) -> Result<(), OxenError> {
    let lookup_repo = repo.clone();
    let commit_id = commit_id.to_string();
    let base_branch = base_branch.to_string();
    let commits = tasks::spawn_blocking(move || -> Result<_, OxenError> {
        let Some(head_commit) = repositories::commits::get_by_id(&lookup_repo, &commit_id)? else {
            return Ok(None);
        };
        // Only an absent base branch falls back to a whole-tree check; real lookup errors surface.
        let base_commit = match get_by_name(&lookup_repo, &base_branch) {
            Ok(branch) => repositories::commits::get_by_id(&lookup_repo, &branch.commit_id)?,
            Err(OxenError::BranchNotFound(_)) => None,
            Err(e) => return Err(e),
        };
        Ok(Some((head_commit, base_commit)))
    })
    .await??;
    let Some((head_commit, base_commit)) = commits else {
        return Ok(());
    };
    verify_reachable_objects(repo, base_commit.as_ref(), &head_commit).await
}

/// Delete a local branch
pub fn delete(repo: &LocalRepository, name: impl AsRef<str>) -> Result<Branch, OxenError> {
    let name = name.as_ref();
    // Make sure they don't delete the current checked out branch
    if let Ok(Some(branch)) = current_branch(repo)
        && branch.name == name
    {
        let err = format!("Err: Cannot delete current checked out branch '{name}'");
        return Err(OxenError::basic_str(err));
    }

    if branch_has_been_merged(repo, name)? {
        with_ref_manager(repo, |manager| manager.delete_branch(name))
    } else {
        let err = format!(
            "Err: The branch '{name}' is not fully merged.\nIf you are sure you want to delete it, run 'oxen branch -D {name}'."
        );
        Err(OxenError::basic_str(err))
    }
}

/// # Force delete a local branch
/// Caution! Will delete a local branch without checking if it has been merged or pushed.
pub fn force_delete(repo: &LocalRepository, name: impl AsRef<str>) -> Result<Branch, OxenError> {
    let name = name.as_ref();
    if let Ok(Some(branch)) = current_branch(repo)
        && branch.name == name
    {
        let err = format!("Err: Cannot delete current checked out branch '{name}'");
        return Err(OxenError::basic_str(err));
    }

    with_ref_manager(repo, |manager| manager.delete_branch(name))
}

/// [`force_delete`], off the async worker.
pub async fn force_delete_async(repo: &LocalRepository, name: &str) -> Result<Branch, OxenError> {
    let repo = repo.clone();
    let name = name.to_string();
    tasks::spawn_blocking(move || force_delete(&repo, &name)).await?
}

/// Check if a branch is checked out
pub fn is_checked_out(repo: &LocalRepository, name: &str) -> bool {
    if let Ok(Some(current_branch)) = with_ref_manager(repo, |manager| manager.get_current_branch())
    {
        // If we are already on the branch, do nothing
        if current_branch.name == name {
            return true;
        }
    }
    false
}

/// Checkout a branch
pub async fn checkout_branch_from_commit(
    repo: &LocalRepository,
    name: impl AsRef<str>,
    from_commit: &Option<Commit>,
) -> Result<(), OxenError> {
    let name = name.as_ref();
    log::debug!("checkout_branch {name}");
    core::v_latest::branches::checkout(repo, name, from_commit).await
}

/// Checkout a subtree from a commit
pub async fn checkout_subtrees_to_commit(
    repo: &LocalRepository,
    to_commit: &Commit,
    subtree_paths: &[PathBuf],
    depth: i32,
) -> Result<(), OxenError> {
    core::v_latest::branches::checkout_subtrees(repo, to_commit, subtree_paths, depth).await
}

/// Checkout a commit. `on_conflict` decides whether to abort or overwrite when the working tree
/// has diverged from both the source and target commits (see [`OnConflict`]).
pub async fn checkout_commit_from_commit(
    repo: &LocalRepository,
    commit: &Commit,
    from_commit: &Option<Commit>,
    on_conflict: OnConflict,
) -> Result<(), OxenError> {
    core::v_latest::branches::checkout_commit(repo, commit, from_commit, on_conflict).await
}

pub fn set_head(repo: &LocalRepository, value: impl AsRef<str>) -> Result<(), OxenError> {
    let value = value.as_ref();
    log::debug!("set_head {value}");
    with_ref_manager(repo, |manager| {
        manager.set_head(value)?;
        Ok(())
    })
}

fn branch_has_been_merged(repo: &LocalRepository, name: &str) -> Result<bool, OxenError> {
    with_ref_manager(repo, |manager| {
        if let Some(branch_commit_id) = manager.get_commit_id_for_branch(name)? {
            if let Some(commit_id) = manager.head_commit_id()? {
                let history = repositories::commits::list_from(repo, &commit_id)?;
                for commit in history.iter() {
                    if commit.id == branch_commit_id {
                        return Ok(true);
                    }
                }
                // We didn't find commit
                Ok(false)
            } else {
                // Cannot check if it has been merged if we are in a detached HEAD state
                Ok(false)
            }
        } else {
            let err = format!("Err: The branch '{name}' does not exist.");
            Err(OxenError::basic_str(err))
        }
    })
}

pub fn rename_current_branch(repo: &LocalRepository, new_name: &str) -> Result<(), OxenError> {
    if let Ok(Some(branch)) = current_branch(repo) {
        with_ref_manager(repo, |manager| {
            manager.rename_branch(&branch.name, new_name)?;
            manager.set_head(new_name)?;
            Ok(())
        })
    } else {
        log::error!("rename_current_branch No current branch found");
        Err(OxenError::must_be_on_valid_branch())
    }
}

// Traces through a branch's history to list all unique versions of a file, and returns the branch
fn list_entry_versions_on_branch(
    local_repo: &LocalRepository,
    branch_name: &str,
    path: &Path,
) -> Result<(Branch, Vec<(Commit, CommitEntry)>), OxenError> {
    let branch = repositories::branches::get_by_name(local_repo, branch_name)?;
    log::debug!(
        "get branch commits for branch {:?} -> {}",
        branch.name,
        branch.commit_id
    );
    let versions = core::v_latest::branches::list_entry_versions_for_commit(
        local_repo,
        &branch.commit_id,
        path,
    )?;
    Ok((branch, versions))
}

/// The sync core of [`list_entry_versions_page_async`].
fn list_entry_versions_page(
    repo: &LocalRepository,
    branch_name: &str,
    path: &Path,
    page: usize,
    page_size: usize,
) -> Result<(Branch, PaginatedEntryVersions), OxenError> {
    let (branch, commits_with_versions) = list_entry_versions_on_branch(repo, branch_name, path)?;
    let (page_versions, pagination) = util::paginate(commits_with_versions, page, page_size);

    let mut versions = Vec::with_capacity(page_versions.len());
    for (commit, _entry) in page_versions {
        // The schema hash of a data frame's version, from the type its commit recorded.
        // Use the original path, not the entry path, to get the full path
        let node = repositories::tree::get_file_by_path(repo, &commit, path)?;
        let schema_hash = match node
            .as_ref()
            .map(|node| (node.data_type(), node.metadata()))
        {
            Some((_, Some(GenericMetadata::MetadataTabular(metadata)))) => {
                Some(metadata.tabular.schema.hash)
            }
            Some((EntryDataType::Tabular, _)) => {
                tracing::error!(
                    oxen.file_path = %path.display(),
                    oxen.commit_id = %commit.id,
                    "A committed data frame version has no tabular metadata"
                );
                None
            }
            _ => None,
        };

        versions.push(CommitEntryVersion {
            resource: ResourceVersion {
                version: commit.id.clone(),
                path: path.to_string_lossy().into(),
            },
            commit,
            schema_hash,
        });
    }
    Ok((
        branch,
        PaginatedEntryVersions {
            versions,
            pagination,
        },
    ))
}

/// One page of the distinct versions of the file or directory at `path` on `branch_name`, newest
/// first, off the async worker: each with the commit that first had it, and its schema hash where
/// it is a data frame. Returns the branch too, and `BranchNotFound` when there is no such branch.
pub async fn list_entry_versions_page_async(
    repo: &LocalRepository,
    branch_name: &str,
    path: &Path,
    page: usize,
    page_size: usize,
) -> Result<(Branch, PaginatedEntryVersions), OxenError> {
    let repo = repo.clone();
    let branch_name = branch_name.to_string();
    let path = path.to_path_buf();
    tasks::spawn_blocking(move || {
        list_entry_versions_page(&repo, &branch_name, &path, page, page_size)
    })
    .await?
}

pub use crate::core::v_latest::branches::set_working_repo_to_commit;

#[cfg(test)]
mod tests {
    use reqwest::StatusCode;
    use std::path::Path;

    use crate::constants::DEFAULT_BRANCH_NAME;
    use crate::core::refs::with_ref_manager;
    use crate::error::OxenError;
    use crate::{repositories, test, util};

    #[tokio::test]
    async fn test_list_branch_versions_main() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Make a dir
            let dir_path = Path::new("test_dir");
            let dir_repo_path = repo.path.join(dir_path);
            util::fs::create_dir_all(dir_repo_path)?;

            // File in the dir
            let file_path = dir_path.join(Path::new("test_file.txt"));
            let file_repo_path = repo.path.join(&file_path);
            util::fs::write_to_path(&file_repo_path, "test")?;

            // Add the dir
            repositories::add(&repo, &repo.path).await?;
            let commit_1 = repositories::commit(&repo, "adding test dir")?;

            // New file in root
            let file_path_2 = Path::new("test_file_2.txt");
            let file_repo_path_2 = repo.path.join(file_path_2);
            util::fs::write_to_path(&file_repo_path_2, "test")?;

            // Add the file
            repositories::add(&repo, &file_repo_path_2).await?;
            let commit_2 = repositories::commit(&repo, "adding test file")?;

            // Now modify both files, add a third
            let file_path_3 = Path::new("test_file_3.txt");
            let file_repo_path_3 = repo.path.join(file_path_3);

            util::fs::write_to_path(file_repo_path_3, "test 3")?;
            util::fs::write_to_path(&file_repo_path_2, "something different now")?;
            util::fs::write_to_path(&file_repo_path, "something different now")?;

            // Add-commit all
            repositories::add(&repo, &repo.path).await?;

            let commit_3 = repositories::commit(&repo, "adding test file 2")?;

            let _branch = repositories::branches::get_by_name(&repo, DEFAULT_BRANCH_NAME)?;

            let file_versions =
                repositories::branches::list_entry_versions_on_branch(&repo, "main", &file_path)?.1;

            let file_2_versions =
                repositories::branches::list_entry_versions_on_branch(&repo, "main", file_path_2)?
                    .1;

            let file_3_versions =
                repositories::branches::list_entry_versions_on_branch(&repo, "main", file_path_3)?
                    .1;

            assert_eq!(file_versions.len(), 2);
            assert_eq!(file_versions[0].0.id, commit_3.id);
            assert_eq!(file_versions[1].0.id, commit_1.id);

            println!("commit_1: {commit_1}");
            println!("commit_2: {commit_2}");
            println!("commit_3: {commit_3}");
            for v in &file_2_versions {
                println!("file_2_versions: {:?} -> {:?}", v.0, v.1);
            }

            assert_eq!(file_2_versions.len(), 2);
            assert_eq!(file_2_versions[0].0.id, commit_3.id);
            assert_eq!(file_2_versions[1].0.id, commit_2.id);

            assert_eq!(file_3_versions.len(), 1);
            assert_eq!(file_3_versions[0].0.id, commit_3.id);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_list_branch_versions_branch_off_main() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let dir_path = Path::new("test_dir");
            util::fs::create_dir_all(repo.path.join(dir_path))?;

            let file_path = dir_path.join(Path::new("test_file.txt"));
            let file_repo_path = repo.path.join(&file_path);

            // STARTING ON MAIN

            // Write initial file
            util::fs::write_to_path(&file_repo_path, "test")?;
            repositories::add(&repo, &repo.path).await?;
            let commit_1 = repositories::commit(&repo, "adding test file")?;

            // Change it
            util::fs::write_to_path(&file_repo_path, "something different now")?;
            repositories::add(&repo, &repo.path).await?;
            let commit_2 = repositories::commit(&repo, "adding test file 2")?;

            // Add an irrelevant file - aka this isn't changing for commit 3
            let file_path_2 = Path::new("test_file_2.txt");
            let file_repo_path_2 = repo.path.join(file_path_2);
            util::fs::write_to_path(file_repo_path_2, "test")?;
            repositories::add(&repo, &repo.path).await?;
            let _commit_3 = repositories::commit(&repo, "adding test file 3")?;

            // Branch off of main
            repositories::branches::create_checkout(&repo, "test_branch")?;

            // Change the file again
            util::fs::write_to_path(&file_repo_path, "something different now again")?;
            repositories::add(&repo, &repo.path).await?;
            let commit_4 = repositories::commit(&repo, "adding test file 4")?;

            // One more time on branch
            util::fs::write_to_path(&file_repo_path, "something different now again again")?;
            repositories::add(&repo, &repo.path).await?;
            let commit_5 = repositories::commit(&repo, "adding test file 5")?;

            // Back to main - hacky to avoid async checkout
            with_ref_manager(&repo, |manager| {
                manager.set_head(DEFAULT_BRANCH_NAME)?;
                Ok(())
            })?;

            // Another commit
            util::fs::write_to_path(&file_repo_path, "something different now again again again")?;
            repositories::add(&repo, &repo.path).await?;
            let commit_6 = repositories::commit(&repo, "adding test file 6")?;

            let _main = repositories::branches::get_by_name(&repo, DEFAULT_BRANCH_NAME)?;
            let _branch = repositories::branches::get_by_name(&repo, "test_branch")?;
            let main_versions =
                repositories::branches::list_entry_versions_on_branch(&repo, "main", &file_path)?.1;

            let branch_versions = repositories::branches::list_entry_versions_on_branch(
                &repo,
                "test_branch",
                &file_path.to_path_buf(),
            )?
            .1;

            for v in &main_versions {
                println!("main: {:?} -> {:?}", v.0, v.1);
            }

            for v in &branch_versions {
                println!("branch: {:?} -> {:?}", v.0, v.1);
            }

            // Main should have commits 6, 2, and 1.
            assert_eq!(main_versions.len(), 3);
            assert_eq!(main_versions[0].0.id, commit_6.id);
            assert_eq!(main_versions[1].0.id, commit_2.id);
            assert_eq!(main_versions[2].0.id, commit_1.id);

            // Branch should have commits 5, 4, 2, and 1.
            assert_eq!(branch_versions.len(), 4);
            assert_eq!(branch_versions[0].0.id, commit_5.id);
            assert_eq!(branch_versions[1].0.id, commit_4.id);
            assert_eq!(branch_versions[2].0.id, commit_2.id);
            assert_eq!(branch_versions[3].0.id, commit_1.id);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_force_update_and_delete_branch() -> Result<(), OxenError> {
        test::run_one_commit_local_repo_test_async(|repo| async move {
            let commit_1 = repositories::commits::head_commit(&repo)?;

            let result =
                repositories::branches::update(&repo, "test-branch", "nonexistent_commit_id");
            assert!(
                matches!(result, Err(OxenError::RevisionNotFound(_))),
                "a branch cannot move to a missing commit"
            );

            // A branch already at a missing commit is refused even when the update would not
            // move it.
            let missing = "0123456789abcdef0123456789abcdef";
            with_ref_manager(&repo, |manager| manager.create_branch("dangling", missing))?;
            let result =
                repositories::branches::update_async(&repo, "dangling", missing, Some(missing))
                    .await;
            assert!(
                matches!(result, Err(OxenError::RevisionNotFound(ref id)) if id.to_string() == missing),
                "a no-op update must still refuse a missing commit"
            );

            // An update that expects a head finds a branch that does not exist missing, rather
            // than moved, whether or not it would move the branch, and does not create it.
            for expected in [commit_1.id.as_str(), missing] {
                let result = repositories::branches::update_async(
                    &repo,
                    "never-created",
                    &commit_1.id,
                    Some(expected),
                )
                .await;
                assert!(
                    matches!(result, Err(OxenError::BranchNotFound(_))),
                    "an update expecting {expected} of a missing branch should find it missing, \
                     got {result:?}"
                );
            }
            assert!(
                !repositories::branches::exists(&repo, "never-created")?,
                "an update expecting a head must not create the branch"
            );

            // Force update a branch that doesn't exist yet
            let branch = repositories::branches::update(&repo, "new-branch", &commit_1.id)?;
            assert_eq!(branch.commit_id, commit_1.id);
            assert_eq!(branch.name, "new-branch");

            // Get the original branch count
            let og_branch_count = repositories::branches::count(&repo).await?;
            let og_branch = repositories::branches::current_branch(&repo)?.unwrap();

            let branch_name = "my-branch";
            repositories::branches::create_checkout(&repo, branch_name)?;

            // Must checkout main again before deleting
            repositories::checkout(&repo, og_branch.name).await?;

            // Now we can delete
            repositories::branches::delete(&repo, branch_name)?;

            // Should be same num as og_branch_count
            assert_eq!(repositories::branches::count(&repo).await?, og_branch_count);

            let file_path = repo.path.join("file.txt");
            util::fs::write_to_path(&file_path, "second")?;
            repositories::add(&repo, &file_path).await?;
            repositories::commit(&repo, "second commit")?;

            // Create a branch at current HEAD (the second commit)
            repositories::branches::create_checkout(&repo, "test-branch")?;

            // Force update it back to commit_1
            repositories::branches::update(&repo, "test-branch", &commit_1.id)?;

            // Verify the branch now points to commit_1
            let fetched = repositories::branches::get_by_name(&repo, "test-branch")?;
            assert_eq!(fetched.commit_id, commit_1.id);

            Ok(())
        })
        .await
    }

    /// Open the server-side repository for a pushed remote so a test can mutate its on-disk
    /// version store. `bin/test` starts oxen-server against `$SYNC_DIR`, inherited by the
    /// test process; repos live under `<SYNC_DIR>/<namespace>/<name>`.
    fn server_repo(name: &str) -> Result<crate::model::LocalRepository, OxenError> {
        let sync_dir = std::path::PathBuf::from(
            std::env::var("SYNC_DIR")
                .map_err(|_| OxenError::basic_str("SYNC_DIR not set; run tests via bin/test"))?,
        );
        repositories::get_by_namespace_and_name(
            &sync_dir,
            crate::constants::DEFAULT_NAMESPACE,
            name,
            None,
        )?
        .ok_or_else(|| OxenError::basic_str(format!("server repo not found for {name}")))
    }

    // Both server ref-advance paths, branch update and new-branch create, must refuse to point a ref
    // at a commit whose newly-added blob is missing.
    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_ref_advance_gates_reject_incomplete_commit() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async {
            let mut repo = repo;

            // commit1 is complete; commit2 adds b.txt.
            let a_path = repo.path.join("a.txt");
            test::write_txt_file_to_path(&a_path, "alpha")?;
            repositories::add(&repo, &a_path).await?;
            let commit1 = repositories::commit(&repo, "add a.txt")?;

            // Create the remote repo and point the local one at it
            let remote_repo = test::connect_remote_repo(&mut repo).await?;
            repositories::push(&repo).await?;

            let b_path = repo.path.join("b.txt");
            test::write_txt_file_to_path(&b_path, "beta")?;
            repositories::add(&repo, &b_path).await?;
            let commit2 = repositories::commit(&repo, "add b.txt")?;
            repositories::push(&repo).await?;

            // The server loses b.txt's blob — referenced only by commit2.
            let b_hash = repositories::tree::get_node_by_path(&repo, &commit2, "b.txt")?
                .expect("b.txt in commit2")
                .file()?
                .hash()
                .to_string();
            let server = server_repo(&repo.dirname())?;
            server.version_store().delete_version(&b_hash).await?;

            // Resetting back to the complete commit1 is allowed (it adds nothing missing).
            crate::api::client::branches::update(&remote_repo, DEFAULT_BRANCH_NAME, &commit1, None)
                .await?;
            let head = crate::api::client::branches::get_by_name(&remote_repo, DEFAULT_BRANCH_NAME)
                .await?
                .expect("main exists");
            assert_eq!(head.commit_id, commit1.id);

            // update gate: re-advancing main to commit2 must be rejected.
            let update_result = crate::api::client::branches::update(
                &remote_repo,
                DEFAULT_BRANCH_NAME,
                &commit2,
                None,
            )
            .await;
            assert!(
                update_result.is_err(),
                "update onto a commit with a missing added blob must be rejected"
            );
            let head = crate::api::client::branches::get_by_name(&remote_repo, DEFAULT_BRANCH_NAME)
                .await?
                .expect("main exists");
            assert_eq!(
                head.commit_id, commit1.id,
                "update must not advance main onto an incomplete commit"
            );

            // create gate: creating a new branch at commit2 (main is at the complete commit1) must
            // be rejected, and the branch must not be created.
            let create_result = crate::api::client::branches::create_from_commit(
                &remote_repo,
                "at-commit2",
                &commit2,
            )
            .await;
            assert!(
                create_result.is_err(),
                "creating a branch at a commit with a missing added blob must be rejected"
            );
            assert!(
                crate::api::client::branches::get_by_name(&remote_repo, "at-commit2")
                    .await?
                    .is_none(),
                "a rejected create must not leave the branch behind"
            );

            crate::api::client::repositories::delete(&remote_repo).await?;
            Ok(())
        })
        .await
    }

    // The gate also refuses a commit whose objects are all present but whose dir-hashes index is
    // missing — the tree can't be served by path without it. The check lives in the shared
    // `verify_advance_to`, so exercising the update gate covers both ref-advance paths. The test
    // also moves a branch named `release/merge`, which a PUT reaches like any other branch.
    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_ref_advance_gate_requires_dir_hashes() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async {
            let mut repo = repo;

            let a_path = repo.path.join("a.txt");
            test::write_txt_file_to_path(&a_path, "alpha")?;
            repositories::add(&repo, &a_path).await?;
            let commit1 = repositories::commit(&repo, "add a.txt")?;

            // Create the remote repo and point the local one at it
            let remote_repo = test::connect_remote_repo(&mut repo).await?;
            repositories::push(&repo).await?;

            // commit2 is pushed complete: every node and blob it adds is on the server.
            let b_path = repo.path.join("b.txt");
            test::write_txt_file_to_path(&b_path, "beta")?;
            repositories::add(&repo, &b_path).await?;
            let commit2 = repositories::commit(&repo, "add b.txt")?;
            repositories::push(&repo).await?;

            // A PUT to a branch whose name ends in `/merge` moves that branch like any other.
            let merge_named = "release/merge";
            crate::api::client::branches::create_from_commit(&remote_repo, merge_named, &commit1)
                .await?;
            crate::api::client::branches::update(
                &remote_repo,
                merge_named,
                &commit2,
                Some(&commit1.id),
            )
            .await?;
            let moved = crate::api::client::branches::get_by_name(&remote_repo, merge_named)
                .await?
                .expect("release/merge exists");
            assert_eq!(
                moved.commit_id, commit2.id,
                "an update of release/merge moves that branch"
            );

            // Reset main to commit1 from the head it is at, then remove commit2's dir-hashes index
            // on the server.
            crate::api::client::branches::update(
                &remote_repo,
                DEFAULT_BRANCH_NAME,
                &commit1,
                Some(&commit2.id),
            )
            .await?;

            // An update from a head main has moved past is refused with a 409, and main stays.
            let stale = crate::api::client::branches::update(
                &remote_repo,
                DEFAULT_BRANCH_NAME,
                &commit2,
                Some(&commit2.id),
            )
            .await;
            assert!(
                matches!(
                    stale,
                    Err(OxenError::HttpStatusError {
                        status: StatusCode::CONFLICT,
                        ..
                    })
                ),
                "an update from a head main is no longer at is a conflict, got {stale:?}"
            );
            let head = crate::api::client::branches::get_by_name(&remote_repo, DEFAULT_BRANCH_NAME)
                .await?
                .expect("main exists");
            assert_eq!(
                head.commit_id, commit1.id,
                "a refused update must not move main"
            );

            let server = server_repo(&repo.dirname())?;
            let dir_hashes =
                crate::core::db::dir_hashes::dir_hashes_db::dir_hash_db_path(&server, &commit2);
            util::fs::remove_dir_all(&dir_hashes)?;

            // Re-advancing main to commit2 must be rejected even though its objects are all
            // present, and main must stay at commit1.
            let result = crate::api::client::branches::update(
                &remote_repo,
                DEFAULT_BRANCH_NAME,
                &commit2,
                None,
            )
            .await;
            assert!(
                result.is_err(),
                "advance onto a commit missing its dir-hashes index must be rejected"
            );
            let head = crate::api::client::branches::get_by_name(&remote_repo, DEFAULT_BRANCH_NAME)
                .await?
                .expect("main exists");
            assert_eq!(
                head.commit_id, commit1.id,
                "a rejected advance must not move main"
            );

            crate::api::client::repositories::delete(&remote_repo).await?;
            Ok(())
        })
        .await
    }

    // Creating a branch *from another branch* is a ref advance too: it must refuse when the source
    // branch's head commit is missing an added blob, just like commit-based creation.
    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_ref_advance_gate_rejects_create_from_incomplete_branch() -> Result<(), OxenError>
    {
        test::run_empty_local_repo_test_async(|repo| async {
            let mut repo = repo;

            let a_path = repo.path.join("a.txt");
            test::write_txt_file_to_path(&a_path, "alpha")?;
            repositories::add(&repo, &a_path).await?;
            let commit1 = repositories::commit(&repo, "add a.txt")?;

            // Create the remote repo and point the local one at it
            let remote_repo = test::connect_remote_repo(&mut repo).await?;
            repositories::push(&repo).await?;

            let b_path = repo.path.join("b.txt");
            test::write_txt_file_to_path(&b_path, "beta")?;
            repositories::add(&repo, &b_path).await?;
            let commit2 = repositories::commit(&repo, "add b.txt")?;
            repositories::push(&repo).await?;

            // "src" points at the complete commit2; then main resets to commit1 so the gate below
            // diffs commit2 against commit1 and actually inspects b.txt.
            crate::api::client::branches::create_from_branch(&remote_repo, "src", DEFAULT_BRANCH_NAME)
                .await?;
            crate::api::client::branches::update(&remote_repo, DEFAULT_BRANCH_NAME, &commit1, None)
                .await?;

            // The server loses b.txt's blob — referenced only by commit2 (src's head).
            let b_hash = repositories::tree::get_node_by_path(&repo, &commit2, "b.txt")?
                .expect("b.txt in commit2")
                .file()?
                .hash()
                .to_string();
            let server = server_repo(&repo.dirname())?;
            server.version_store().delete_version(&b_hash).await?;

            // Creating a branch from "src" (head = the now-incomplete commit2) must be rejected, and
            // the new branch must not be created.
            let result =
                crate::api::client::branches::create_from_branch(&remote_repo, "derived", "src")
                    .await;
            assert!(
                result.is_err(),
                "create-from-branch off a source whose head is missing an added blob must be rejected"
            );
            assert!(
                crate::api::client::branches::get_by_name(&remote_repo, "derived")
                    .await?
                    .is_none(),
                "a rejected create-from-branch must not leave the branch behind"
            );

            crate::api::client::repositories::delete(&remote_repo).await?;
            Ok(())
        })
        .await
    }

    /// `count` is the cheap path for "how many branches"; it must agree with `list().len()` at
    /// every size, including the empty-repo case where there are no refs to iterate.
    #[tokio::test]
    async fn test_count_matches_list_len() -> Result<(), OxenError> {
        test::run_one_commit_local_repo_test_async(|repo| async move {
            // One commit means one branch exists to be counted.
            assert_eq!(
                repositories::branches::count(&repo).await?,
                repositories::branches::list(&repo).await?.len()
            );

            for name in ["alpha", "beta", "gamma"] {
                repositories::branches::create_from_head(&repo, name)?;
                assert_eq!(
                    repositories::branches::count(&repo).await?,
                    repositories::branches::list(&repo).await?.len(),
                    "count diverged from list after creating {name}"
                );
            }

            assert_eq!(repositories::branches::count(&repo).await?, 4);
            Ok(())
        })
        .await
    }
}
