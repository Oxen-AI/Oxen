//! # oxen add
//!
//! Stage data for commit
//!

use crate::core;
use crate::error::OxenError;
use crate::model::LocalRepository;
use std::path::Path;

/// # Stage files into repository
///
/// ```
/// # #[tokio::main]
/// # async fn main() -> Result<(), liboxen::error::OxenError> {
/// use liboxen::repositories;
/// use liboxen::{test, util};
///
/// test::run_empty_dir_test_async(|dir| async move {
///     // Initialize the repository
///     let repo = repositories::init(&dir)?;
///
///     // Write file to disk
///     let hello_file = dir.join("hello.txt");
///     util::fs::write_to_path(&hello_file, "Hello World")?;
///
///     // Stage the file
///     repositories::add(&repo, &hello_file).await?;
///     Ok(())
/// })
/// .await?;
/// # Ok(())
/// # }
/// ```
pub async fn add(repo: &LocalRepository, path: impl AsRef<Path>) -> Result<(), OxenError> {
    add_all(repo, vec![path]).await
}

pub async fn add_all<T: AsRef<Path>>(
    repo: &LocalRepository,
    paths: impl IntoIterator<Item = T>,
) -> Result<(), OxenError> {
    core::v_latest::add::add(repo, paths).await
}

#[cfg(test)]
mod tests {
    use filetime::FileTime;
    use futures::StreamExt;

    use crate::model::LocalRepository;
    use crate::model::StagedData;
    use crate::model::StagedEntryStatus;
    use crate::test;

    use std::collections::HashSet;
    use std::path::Path;
    use std::path::PathBuf;

    use crate::constants;
    use crate::error::OxenError;
    use crate::opts::clone_opts::CloneOpts;
    use crate::repositories;

    use crate::util;

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_clone_root_subtree_depth_1_add_file() -> Result<(), OxenError> {
        test::run_readme_remote_repo_test(|_local_repo, remote_repo| async move {
            let cloned_remote = remote_repo.clone();
            test::run_empty_dir_test_async(|dir| async move {
                let mut opts = CloneOpts::new(&remote_repo.remote.url, dir.join("new_repo"));
                opts.fetch_opts.subtree_paths = Some(vec![PathBuf::from("")]);
                opts.fetch_opts.depth = Some(1);
                let local_repo = repositories::clone::clone(&opts).await?;

                // Add a new file
                let hello_file = local_repo.path.join("clone_depth_1_add.txt");
                util::fs::write_to_path(
                    &hello_file,
                    "Oxen.ai is the best data version control system.",
                )?;
                repositories::add(&local_repo, &hello_file).await?;

                // Get the status and make sure the file is staged
                let status = repositories::status(&local_repo).await?;
                assert_eq!(status.staged_files.len(), 1);
                assert!(
                    status
                        .staged_files
                        .contains_key(&PathBuf::from("clone_depth_1_add.txt"))
                );

                Ok(())
            })
            .await?;
            Ok(cloned_remote)
        })
        .await
    }

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_clone_annotations_test_subtree_add_file() -> Result<(), OxenError> {
        test::run_select_data_sync_remote("annotations", |_local_repo, remote_repo| async move {
            let cloned_remote = remote_repo.clone();
            test::run_empty_dir_test_async(|dir| async move {
                let mut opts = CloneOpts::new(&remote_repo.remote.url, dir.join("new_repo"));
                opts.fetch_opts.subtree_paths =
                    Some(vec![PathBuf::from("annotations").join("test")]);
                let local_repo = repositories::clone::clone(&opts).await?;

                let annotations_test_dir = local_repo.path.join("annotations").join("test");

                // Add a new file
                let readme_file = annotations_test_dir.join("README.md");
                util::fs::write_to_path(
                    &readme_file,
                    r"
Q: What is the best data version control system?
A: Oxen.ai
",
                )?;
                repositories::add(&local_repo, &readme_file).await?;

                // Get the status and make sure the file is staged
                let status = repositories::status(&local_repo).await?;
                assert_eq!(status.staged_files.len(), 1);
                assert!(
                    status
                        .staged_files
                        .contains_key(&PathBuf::from("annotations").join("test").join("README.md"))
                );

                // Make sure no files are marked as removed, because they are just not downloaded in the subtree
                assert_eq!(status.removed_files.len(), 0);

                Ok(())
            })
            .await?;
            Ok(cloned_remote)
        })
        .await
    }

    #[tokio::test]
    async fn test_command_add_file() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Write to file
            let hello_file = repo.path.join("hello.txt");
            util::fs::write_to_path(&hello_file, "Hello World")?;

            // Track the file
            repositories::add(&repo, &hello_file).await?;
            // Get status and make sure it is removed from the untracked, and added to the tracked
            let repo_status = repositories::status(&repo).await?;
            // We stage the parent dir, so should have 1 staged_dir
            assert_eq!(repo_status.staged_dirs.len(), 1);
            assert_eq!(repo_status.staged_files.len(), 1);
            assert_eq!(repo_status.untracked_files.len(), 0);
            assert_eq!(repo_status.untracked_dirs.len(), 0);

            // A file whose version file cannot be stored fails the add, which still stages the
            // rest. A regular file where its version directory goes blocks the store.
            let blocked_file = repo.path.join("blocked.txt");
            util::fs::write_to_path(&blocked_file, "blocked")?;
            let staged_file = repo.path.join("staged.txt");
            util::fs::write_to_path(&staged_file, "staged")?;
            let blocked_hash = util::hasher::hash_file_contents(&blocked_file)?;
            let staged_hash = util::hasher::hash_file_contents(&staged_file)?;
            assert_ne!(
                blocked_hash[..2],
                staged_hash[..2],
                "the two files' version files share no top directory"
            );
            let versions_dir = util::fs::oxen_hidden_dir(&repo.path)
                .join(constants::VERSIONS_DIR)
                .join(constants::FILES_DIR);
            util::fs::write_to_path(versions_dir.join(&blocked_hash[..2]), "not a directory")?;

            let result = repositories::add_all(&repo, [&blocked_file, &staged_file]).await;
            let Err(OxenError::AddFailed { failures }) = result else {
                panic!("expected AddFailed, got {result:?}");
            };
            let failed_paths: Vec<_> = failures.iter().map(|(path, _)| path.to_string()).collect();
            assert_eq!(failed_paths, ["blocked.txt"]);
            let repo_status = repositories::status(&repo).await?;
            let staged: HashSet<_> = repo_status.staged_files.keys().cloned().collect();
            assert_eq!(
                staged,
                HashSet::from([PathBuf::from("hello.txt"), PathBuf::from("staged.txt")]),
                "the file whose version file was stored is staged beside the earlier one"
            );

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_command_add_modified_file_in_subdirectory() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let one_shot_path = repo.path.join("annotations/train/one_shot.csv");
            util::fs::write_to_path(&one_shot_path, "file,label\ntrain/dog_1.jpg,1")?;
            repositories::add(&repo, &repo.path).await?;
            repositories::commit(&repo, "Adding one shot")?;

            // Modify and add the file deep in a sub dir
            let file_contents = "file,label\ntrain/cat_1.jpg,0";
            test::modify_txt_file(one_shot_path, file_contents)?;
            let status = repositories::status(&repo).await?;
            println!("status: {status:?}");
            status.print();
            assert_eq!(status.modified_files.len(), 1);
            // Add the top level directory, and make sure the modified file gets added
            let annotation_dir_path = repo.path.join("annotations");
            repositories::add(&repo, annotation_dir_path).await?;
            let status = repositories::status(&repo).await?;
            status.print();
            assert_eq!(status.staged_files.len(), 1);
            repositories::commit(&repo, "Changing one shot")?;
            let status = repositories::status(&repo).await?;
            assert!(status.is_clean());

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_command_add_removed_file() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let file_to_remove = repo.path.join("labels.txt");
            util::fs::write_to_path(&file_to_remove, "cat\ndog\n")?;

            // Commit the file
            repositories::add(&repo, &file_to_remove).await?;
            repositories::commit(&repo, "Adding labels file")?;

            // Delete the file
            util::fs::remove_file(&file_to_remove)?;

            // We should recognize it as missing now
            let status = repositories::status(&repo).await?;
            assert_eq!(status.removed_files.len(), 1);

            Ok(())
        })
        .await
    }

    // At some point we were adding rocksdb inside the working dir...def should not do that
    #[tokio::test]
    async fn test_command_add_dot_should_not_add_new_files() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            test::populate_dir_with_txt_files(&repo.path, "file", 3)?;
            let num_files = util::fs::count_files_in_dir(&repo.path);

            repositories::add(&repo, &repo.path).await?;

            // Add shouldn't add any new files in the working dir
            let num_files_after_add = util::fs::count_files_in_dir(&repo.path);

            assert_eq!(num_files, num_files_after_add);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_command_add_dot_can_add_removed_files() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Track a new file
            let hello_file = repo.path.join("hello.txt");
            util::fs::write_to_path(&hello_file, "Hello World")?;

            repositories::add(&repo, &hello_file).await?;
            repositories::commit(&repo, "Adding a file")?;

            // Remove the file and add with dot
            util::fs::remove_file(&hello_file)?;
            repositories::add(&repo, &repo.path).await?;

            // The new file should be staged as removed
            let status = repositories::status(&repo).await?;
            status.print();
            assert_eq!(status.staged_files.len(), 1);
            assert!(!hello_file.exists());

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_command_add_dot_only_adds_changed_files() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Track 3 new files
            let hello_file = repo.path.join("hello.txt");
            util::fs::write_to_path(&hello_file, "Hello")?;

            let world_file = repo.path.join("world.txt");
            util::fs::write_to_path(&world_file, "World")?;

            let third_file = repo.path.join("third.txt");
            util::fs::write_to_path(&third_file, "!")?;

            // Add all files with dot
            repositories::add(&repo, &repo.path).await?;

            // All files should be staged
            let status = repositories::status(&repo).await?;
            assert_eq!(status.staged_files.len(), 3);

            repositories::commit(&repo, "Adding 3 files")?;

            // Alter 2 files
            util::fs::remove_file(&hello_file)?;
            test::modify_txt_file(&world_file, "MODIFIED")?;

            // Add all files again
            repositories::add(&repo, &repo.path).await?;

            // The modified and removed files should be staged
            let status = repositories::status(&repo).await?;
            assert_eq!(status.staged_files.len(), 2);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_can_add_merge_conflict() -> Result<(), OxenError> {
        test::run_select_data_repo_test_no_commits_async("labels", |repo| async move {
            let labels_path = repo.path.join("labels.txt");
            repositories::add(&repo, &labels_path).await?;
            repositories::commit(&repo, "adding initial labels file")?;

            let og_branch = repositories::branches::current_branch(&repo)?.unwrap();

            // Add a "none" category on a branch
            let branch_name = "change-labels";
            repositories::branches::create_checkout(&repo, branch_name)?;

            test::modify_txt_file(&labels_path, "cat\ndog\nnone")?;
            repositories::add(&repo, &labels_path).await?;
            repositories::commit(&repo, "adding none category")?;

            // Add a "person" category on a the main branch
            repositories::checkout(&repo, og_branch.name).await?;

            test::modify_txt_file(&labels_path, "cat\ndog\nperson")?;
            repositories::add(&repo, &labels_path).await?;
            repositories::commit(&repo, "adding person category")?;

            // Try to merge in the changes
            repositories::merge::merge(&repo, branch_name).await?;

            let status = repositories::status(&repo).await?;
            assert_eq!(status.merge_conflicts.len(), 1);

            // Assume that we fixed the conflict and added the file
            let path = status.merge_conflicts[0].base_entry.path.clone();
            let fullpath = repo.path.join(path);
            repositories::add(&repo, fullpath).await?;

            // Adding should add to added files
            let status = repositories::status(&repo).await?;

            assert_eq!(status.staged_files.len(), 1);

            // Adding should get rid of the merge conflict
            assert_eq!(status.merge_conflicts.len(), 0);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_command_add_stage_with_wildcard() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let one_shot_path = repo.path.join("annotations/train/one_shot.csv");
            util::fs::write_to_path(&one_shot_path, "file,label\ntrain/dog_1.jpg,1")?;
            repositories::add(&repo, &repo.path).await?;
            repositories::commit(&repo, "Adding one shot")?;

            // Modify and add the file deep in a sub dir
            let file_contents = "file,label\ntrain/cat_1.jpg,0";
            test::modify_txt_file(one_shot_path, file_contents)?;
            let status = repositories::status(&repo).await?;
            assert_eq!(status.modified_files.len(), 1);
            // Add the top level directory, and make sure the modified file gets added
            let annotation_dir_path = repo.path.join("annotations/*");
            repositories::add(&repo, annotation_dir_path).await?;
            let status = repositories::status(&repo).await?;
            status.print();
            assert_eq!(status.staged_files.len(), 1);
            repositories::commit(&repo, "Changing one shot")?;
            let status = repositories::status(&repo).await?;
            assert!(status.is_clean());

            Ok(())
        })
        .await
    }

    /// Write the `nlp/classification/annotations/{train,test}.tsv` tree into the repo.
    fn write_nlp_dir(repo: &LocalRepository) -> Result<(), OxenError> {
        let annotations_dir = repo.path.join("nlp/classification/annotations");
        util::fs::write_to_path(
            annotations_dir.join("train.tsv"),
            "text\tlabel\nI love it\t1\n",
        )?;
        util::fs::write_to_path(
            annotations_dir.join("test.tsv"),
            "text\tlabel\nI hate it\t0\n",
        )?;
        Ok(())
    }

    #[tokio::test]
    async fn test_wildcard_add_remove_nested_nlp_dir() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            write_nlp_dir(&repo)?;

            let dir = Path::new("nlp");
            let repo_dir = repo.path.join(dir);
            repositories::add(&repo, repo_dir).await?;

            let status = repositories::status(&repo).await?;
            status.print();

            // Should add all the sub dirs
            // nlp/classification/annotations/
            assert_eq!(status.staged_dirs.len(), 1);
            // Should add sub files
            // nlp/classification/annotations/train.tsv
            // nlp/classification/annotations/test.tsv
            assert_eq!(status.staged_files.len(), 2);

            repositories::commit(&repo, "Adding nlp dir")?;

            // Remove the nlp dir
            let dir = Path::new("nlp");
            let repo_nlp_dir = repo.path.join(dir);
            std::fs::remove_dir_all(repo_nlp_dir)?;

            let status = repositories::status(&repo).await?;
            status.print();

            // status.removed_files currently is files and dirs,
            // we roll up the dirs into the parent dir, so len should be 1
            // TODO: https://app.asana.com/0/1204211285259102/1208493904390183/f
            assert_eq!(status.removed_files.len(), 1);
            assert_eq!(status.staged_files.len(), 0);

            // Add the removed nlp dir with a wildcard
            repositories::add(&repo, "nlp/*").await?;

            let status = repositories::status(&repo).await?;
            assert_eq!(status.staged_dirs.len(), 1);
            assert_eq!(status.staged_files.len(), 2);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_wildcard_add_nested_nlp_dir() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            write_nlp_dir(&repo)?;

            let dir = Path::new("nlp/*");
            let repo_dir = repo.path.join(dir);
            repositories::add(&repo, repo_dir).await?;

            let status = repositories::status(&repo).await?;
            status.print();

            // Should add all the sub dirs
            // nlp/classification/annotations/
            assert_eq!(status.staged_dirs.len(), 1);

            // Should add sub files
            // nlp/classification/annotations/train.tsv
            // nlp/classification/annotations/test.tsv
            assert_eq!(status.staged_files.len(), 2);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_add_empty_dir() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Make an empty dir
            let empty_dir = repo.path.join("empty_dir");
            util::fs::create_dir_all(&empty_dir)?;

            let status = repositories::status(&repo).await?;
            status.print();

            // Should find the untracked dir
            assert!(
                status
                    .untracked_dirs
                    .iter()
                    .any(|(path, _)| *path == Path::new("empty_dir"))
            );

            // Add the empty dir
            repositories::add(&repo, &empty_dir).await?;

            let status = repositories::status(&repo).await?;
            status.print();

            // Should find the untracked dir
            assert_eq!(
                status
                    .staged_dirs
                    .paths
                    .get(&PathBuf::from("empty_dir"))
                    .unwrap()
                    .len(),
                1
            );

            assert!(!status.is_clean());

            // Empty dir should not be untracked
            assert_eq!(status.untracked_dirs.len(), 0);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_add_all_files_in_sub_dir() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Write two files to a sub directory
            let repo_path = &repo.path;
            let training_data_dir = PathBuf::from("training_data");
            let sub_dir = repo_path.join(&training_data_dir);
            util::fs::create_dir_all(&sub_dir)?;

            let sub_file_1 = test::add_txt_file_to_dir(&sub_dir, "Hello 1")?;
            let sub_file_2 = test::add_txt_file_to_dir(&sub_dir, "Hello 2")?;
            let sub_file_3 = test::add_txt_file_to_dir(&sub_dir, "Hello 3")?;

            let status = repositories::status(&repo).await?;
            let dirs = status.untracked_dirs;

            // There is one directory
            assert_eq!(dirs.len(), 1);

            // Then we add all three
            repositories::add(&repo, &sub_file_1).await?;
            repositories::add(&repo, &sub_file_2).await?;
            repositories::add(&repo, &sub_file_3).await?;

            // There now there are no untracked directories
            let status = repositories::status(&repo).await?;
            println!("status after add: {status:?}");
            status.print();
            let dirs = status.untracked_dirs;
            assert_eq!(dirs.len(), 0);

            // And there is one tracked directory
            let staged_dirs = status.staged_dirs;

            assert_eq!(staged_dirs.len(), 1);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_stager_add_dir_recursive() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Add a directory which has the structure
            // annotations/
            //   README.md
            //   train/
            //     bounding_box.csv
            //   test/
            //     annotations.csv
            let annotations_dir = repo.path.join("annotations");
            util::fs::write_to_path(annotations_dir.join("README.md"), "# Annotations\n")?;
            util::fs::write_to_path(
                annotations_dir.join("train").join("bounding_box.csv"),
                "file,label\ntrain/dog_1.jpg,dog\n",
            )?;
            util::fs::write_to_path(
                annotations_dir.join("test").join("annotations.csv"),
                "file,label\ntest/1.jpg,dog\n",
            )?;

            repositories::add(&repo, &annotations_dir).await?;

            // List dirs
            let status = repositories::status(&repo).await?;
            status.print();
            let dirs = status.staged_dirs;

            // There are 3 staged directories
            assert_eq!(dirs.len(), 3);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_cannot_add_if_not_modified() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Make sure we have a valid file
            let repo_path = &repo.path;
            let hello_file = test::add_txt_file_to_dir(repo_path, "Hello World")?;

            // Add it
            repositories::add(&repo, &hello_file).await?;

            // Commit it
            repositories::commit(&repo, "Add Hello World")?;

            // try to add it again
            repositories::add(&repo, &hello_file).await?;

            // make sure we don't have it added again, because the hash hadn't changed since last commit
            let status = repositories::status(&repo).await?;
            assert_eq!(status.staged_files.len(), 0);

            // A later mtime with the same contents is still unchanged once the file is hashed,
            // through the directory walk this time.
            let committed_mtime =
                FileTime::from_last_modification_time(&util::fs::metadata(&hello_file)?);
            let later_mtime = FileTime::from_unix_time(
                committed_mtime.unix_seconds() + 60,
                committed_mtime.nanoseconds(),
            );
            filetime::set_file_mtime(&hello_file, later_mtime)?;
            repositories::add(&repo, repo_path).await?;
            let status = repositories::status(&repo).await?;
            assert_eq!(
                status.staged_files.len(),
                0,
                "a touched file with its committed contents is not staged"
            );

            // New contents of the same size, with a new mtime, are staged as modified.
            let hello_file = test::modify_txt_file(&hello_file, "Hello Earth")?;
            filetime::set_file_mtime(&hello_file, later_mtime)?;
            repositories::add(&repo, &hello_file).await?;
            let status = repositories::status(&repo).await?;
            let relative_path = util::fs::path_relative_to_dir(&hello_file, repo_path)?;
            assert_eq!(
                status
                    .staged_files
                    .get(&relative_path)
                    .map(|entry| &entry.status),
                Some(&StagedEntryStatus::Modified),
                "a same-size edit is staged"
            );

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_command_add_after_modified_file_in_subdirectory() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Track & commit all the data
            let one_shot_path = repo.path.join("annotations/train/one_shot.csv");
            let committed_contents = "file,label\ntrain/dog_1.jpg,1\n";
            util::fs::write_to_path(&one_shot_path, committed_contents)?;
            repositories::add(&repo, &repo.path).await?;
            repositories::commit(&repo, "Adding one shot")?;

            let branch_name = "feature/modify-data";
            repositories::branches::create_checkout(&repo, branch_name)?;

            let file_contents = "file,label\ntrain/cat_1.jpg,0\n";
            let one_shot_path = test::modify_txt_file(one_shot_path, file_contents)?;
            let status = repositories::status(&repo).await?;
            status.print();
            assert_eq!(status.modified_files.len(), 1);
            assert!(
                status
                    .modified_files
                    .contains(&PathBuf::from("annotations/train/one_shot.csv"))
            );

            repositories::add(&repo, &one_shot_path).await?;
            let status = repositories::status(&repo).await?;
            status.print();
            assert_eq!(status.staged_files.len(), 1);
            assert_eq!(status.modified_files.len(), 0);
            assert!(
                status
                    .staged_files
                    .contains_key(&PathBuf::from("annotations/train/one_shot.csv"))
            );

            // Reverting the edit and adding the file again undoes the staged modification.
            let one_shot_path = test::modify_txt_file(one_shot_path, committed_contents)?;
            repositories::add(&repo, &one_shot_path).await?;
            let status = repositories::status(&repo).await?;
            assert!(
                status.is_clean(),
                "adding a reverted file leaves nothing staged"
            );

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_add_wildcard_prefix_match() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let train_dir = repo.path.join("train");
            for i in 1..=3 {
                util::fs::write_to_path(
                    train_dir.join(format!("cat_{i}.jpg")),
                    format!("cat {i}"),
                )?;
            }
            for i in 1..=4 {
                util::fs::write_to_path(
                    train_dir.join(format!("dog_{i}.jpg")),
                    format!("dog {i}"),
                )?;
            }

            // Add only the cats
            repositories::add(&repo, "train/cat_*.jpg").await?;
            let status = repositories::status(&repo).await?;

            assert_eq!(status.staged_files.len(), 3);

            // Add the dogs
            repositories::add(&repo, "train/dog_*.jpg").await?;
            let status = repositories::status(&repo).await?;

            // Should stage all 7 files now
            assert_eq!(status.staged_files.len(), 7);

            Ok(())
        })
        .await
    }

    /// Given the relative path (possibly nested) to a file and contents it should have,
    /// this function creates the file and stages it to the repository using `oxen add`.
    async fn create_and_stage(repo: &LocalRepository, file_relative: &Path, content: &str) {
        let file_full = repo.path.join(file_relative);
        let dir = file_full.parent().expect("parent dir should exist");
        tokio::fs::create_dir_all(dir)
            .await
            .unwrap_or_else(|_| panic!("could not create directory: {}", dir.display()));
        tokio::fs::write(&file_full, content)
            .await
            .unwrap_or_else(|_| panic!("could not write file: {}", file_full.display()));
        repositories::add(repo, file_relative)
            .await
            .unwrap_or_else(|_| panic!("could not oxen add file: {}", file_full.display()));
    }

    /// Given a relative path to a file or directory in the repository,
    /// this function removes it from the filesystem and stages the removal using `oxen add`.
    async fn remove_and_stage(repo: &LocalRepository, relative: &Path) {
        let full = repo.path.join(relative);
        if full.is_file() {
            tokio::fs::remove_file(&full)
                .await
                .unwrap_or_else(|_| panic!("could not remove file: {}", full.display()));
        } else if full.is_dir() {
            tokio::fs::remove_dir_all(&full)
                .await
                .unwrap_or_else(|_| panic!("could not remove directory: {}", full.display()));
        } else {
            panic!("path is neither a file nor a directory: {}", full.display())
        }
        repositories::add(repo, relative)
            .await
            .unwrap_or_else(|_| panic!("could not oxen add: {}", relative.display()));
    }

    /// Commit a staged file (either added, removed, or modified) to the repository.
    /// Use the message_prefix as 'added', 'removed', or 'modified'.
    fn commit_staged(repo: &LocalRepository, message_prefix: &str, file_relative: &Path) {
        repositories::commit(
            repo,
            &format!("{message_prefix} {}", file_relative.display()),
        )
        .expect("could not oxen commit");
    }

    /// Asserts that there are the expected number of staged files for addition, removal, and modification.
    fn expect_staged(
        status: &StagedData,
        n_expect_add: usize,
        n_expect_rm: usize,
        n_expect_mod: usize,
    ) {
        let n_expected = n_expect_add + n_expect_mod + n_expect_rm;
        assert!(
            status.staged_files.len() == n_expected,
            "Expecting there to be {n_expected} file(s), but found ({}): {:?}",
            status.staged_files.len(),
            status.staged_files
        );

        let n_rm = status.paths_with_status(StagedEntryStatus::Removed).count();
        assert_eq!(
            n_rm, n_expect_rm,
            "Expecting {n_expect_rm} staged file(s) for removal but found ({n_rm}): {:?}",
            status.staged_files
        );

        let n_add = status.paths_with_status(StagedEntryStatus::Added).count();
        assert_eq!(
            n_add, n_expect_add,
            "Expecting {n_expect_add} staged file(s) for addition but found ({n_add}): {:?}",
            status.staged_files
        );

        let n_mod = status
            .paths_with_status(StagedEntryStatus::Modified)
            .count();
        assert_eq!(
            n_mod, n_expect_mod,
            "Expecting {n_expect_mod} staged file(s) for modification but found ({n_mod}): {:?}",
            status.staged_files
        );
    }

    use async_walkdir::WalkDir;
    /// Checks that only the expected relative paths exist from the given root.
    /// Ignores any relative paths that start with one of the [ignore_prefixes].
    async fn expect_filesystem(root: &Path, expected_relative: &[&Path], ignore_prefixes: &[&str]) {
        let root = util::fs::canonicalize(root).expect("could not canonicalize root");

        let all_from_root: HashSet<PathBuf> = {
            let mut all_from_root = HashSet::new();
            let mut entries = WalkDir::new(&root);
            loop {
                match entries.next().await {
                    Some(Ok(entry)) => {
                        let path = util::fs::canonicalize(entry.path())
                            .expect("could not canonicalize entry");
                        if let Some(relative) = ensure_relative(&root, &path) {
                            if relative.as_os_str().is_empty() {
                                continue;
                            }
                            let ok_to_add = ignore_prefixes
                                .iter()
                                .find(|prefix| relative.starts_with(prefix))
                                .is_none();

                            if ok_to_add {
                                all_from_root.insert(relative.to_path_buf());
                            }
                        }
                    }
                    Some(Err(e)) => panic!("{e:?}"),
                    None => break,
                };
            }
            all_from_root
        };

        let expected_not_present = expected_relative
            .iter()
            .filter(|p| !root.join(p).exists())
            .collect::<Vec<_>>();

        assert!(
            expected_not_present.is_empty(),
            "Missing {} expected files/paths: {:?}\nActually have ({}): {:?}",
            expected_not_present.len(),
            expected_not_present,
            all_from_root.len(),
            all_from_root,
        );

        assert_eq!(
            expected_relative.len(),
            all_from_root.len(),
            "Expected only {} files but found {}:\nexpected: {:?}\nactual: {:?}",
            expected_relative.len(),
            all_from_root.len(),
            expected_relative,
            all_from_root,
        );
    }

    /// Returns `path` if it's already realtive. Otherwise it strips `root` from it
    /// and returns that. If `path` is not relative to root, then `None` is returned.
    fn ensure_relative<'a>(root: &Path, path: &'a Path) -> Option<&'a Path> {
        if path.is_relative() {
            Some(path)
        } else {
            path.strip_prefix(root).ok()
        }
    }

    fn check_tree_doesnt_contain_file(repo: &LocalRepository, file: &Path) {
        let head = repositories::commits::head_commit(repo).expect("failed to get head commit");

        let fi = repositories::tree::get_file_by_path(
            repo,
            &head,
            ensure_relative(&repo.path, file).unwrap_or_else(|| {
                panic!(
                    "non-repo ({}) relative path: {}",
                    repo.path.display(),
                    file.display()
                )
            }),
        )
        .unwrap_or_else(|_| panic!("failed to get file {}", file.display()));

        assert!(
            fi.is_none(),
            "expecting nothing in {head} for {} but found: {fi:?}",
            file.display()
        )
    }

    fn check_tree_doesnt_contain_dir(repo: &LocalRepository, dir: &Path) {
        let head = repositories::commits::head_commit(repo).expect("failed to get head commit");

        let dir_1 = repositories::tree::get_dir_without_children(
            repo,
            &head,
            ensure_relative(&repo.path, dir).unwrap_or_else(|| {
                panic!(
                    "non-repo ({}) relative path: {}",
                    repo.path.display(),
                    dir.display()
                )
            }),
            None,
        )
        .unwrap_or_else(|_| panic!("failed to get dir {} w/o children", dir.display()));

        assert!(
            dir_1.is_none(),
            "expecting nothing in {head} for {} but found: {dir_1:?}",
            dir.display()
        )
    }

    /// Test removal of a single file at the root.
    #[tokio::test]
    async fn test_remove_file() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let file = Path::new("file.txt");

            create_and_stage(&repo, file, "hello").await;
            let status = repositories::status(&repo)
                .await
                .expect("oxen status failed");
            expect_staged(&status, 1, 0, 0);
            commit_staged(&repo, "added", file);

            expect_filesystem(&repo.path, &[file], &[".oxen"]).await;

            remove_and_stage(&repo, file).await;
            let status = repositories::status(&repo)
                .await
                .expect("oxen status failed");
            expect_staged(&status, 0, 1, 0);
            commit_staged(&repo, "removed", file);

            let status = repositories::status(&repo)
                .await
                .expect("oxen status failed");
            expect_staged(&status, 0, 0, 0);
            assert!(status.staged_dirs.is_empty());
            expect_filesystem(&repo.path, &[], &[".oxen"]).await;

            check_tree_doesnt_contain_file(&repo, file);

            Ok(())
        })
        .await
    }

    /// Test removal of a single directory at the root containing a single file.
    #[tokio::test]
    async fn test_remove_dir_depth_1() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let dir = repo.path.join("1");
            let file = dir.join("file.txt");

            create_and_stage(&repo, &file, "hello world!").await;
            let status = repositories::status(&repo)
                .await
                .expect("oxen status failed");
            expect_staged(&status, 1, 0, 0);
            commit_staged(&repo, "added", &file);

            expect_filesystem(&repo.path, &[&dir, &file], &[".oxen"]).await;

            remove_and_stage(&repo, &dir).await;
            let status = repositories::status(&repo)
                .await
                .expect("oxen status failed");
            expect_staged(&status, 0, 1, 0);
            commit_staged(&repo, "removed dir + contents", &dir);

            let status = repositories::status(&repo)
                .await
                .expect("oxen status failed");
            expect_staged(&status, 0, 0, 0);
            assert!(status.staged_dirs.is_empty());
            expect_filesystem(&repo.path, &[], &[".oxen"]).await;

            // verify the merkle tree no longer contains dir "1/"
            check_tree_doesnt_contain_dir(&repo, &dir);

            Ok(())
        })
        .await
    }

    /// Tests removal of nested directories and their contents.
    #[tokio::test]
    async fn test_remove_dir_depth_3() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let dir_1 = repo.path.join("1");
            let dir_2 = dir_1.join("2");
            let dir_3 = dir_2.join("3");
            let file = dir_3.join("file.txt");

            create_and_stage(&repo, &file, "hello world!").await;
            let status = repositories::status(&repo)
                .await
                .expect("oxen status failed");
            expect_staged(&status, 1, 0, 0);
            commit_staged(&repo, "added", &file);

            expect_filesystem(&repo.path, &[&dir_1, &dir_2, &dir_3, &file], &[".oxen"]).await;

            remove_and_stage(&repo, &dir_1).await;
            let status = repositories::status(&repo)
                .await
                .expect("oxen status failed");
            expect_staged(&status, 0, 1, 0);
            commit_staged(&repo, "removed dir + contents", &dir_1);

            let status = repositories::status(&repo)
                .await
                .expect("oxen status failed");
            expect_staged(&status, 0, 0, 0);
            assert!(status.staged_dirs.is_empty());
            expect_filesystem(&repo.path, &[], &[".oxen"]).await;

            // verify the merkle tree no longer contains file "1/2/3/file.txt"
            check_tree_doesnt_contain_file(&repo, &file);

            // verify the merkle tree no longer contains dir "1/2/3/"
            check_tree_doesnt_contain_dir(&repo, &dir_3);

            // verify the merkle tree no longer contains dir "1/2"
            check_tree_doesnt_contain_dir(&repo, &dir_2);

            // verify the merkle tree no longer contains dir "1/"
            check_tree_doesnt_contain_dir(&repo, &dir_1);

            Ok(())
        })
        .await
    }
}
