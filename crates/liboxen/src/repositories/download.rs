//! # oxen download
//!
//! Download a file from the remote repository
//!

use std::path::Path;

use crate::api;
use crate::core;
use crate::error::OxenError;
use crate::model::MetadataEntry;
use crate::model::RemoteRepository;
use crate::repositories::LocalRepository;

pub async fn download(
    repo: &RemoteRepository,
    remote_path: impl AsRef<Path>,
    local_path: impl AsRef<Path>,
    revision: impl AsRef<str>,
) -> Result<(), OxenError> {
    // Ping server telling it we are about to download
    api::client::repositories::pre_download(repo).await?;
    api::client::entries::download_entry(
        repo,
        remote_path.as_ref(),
        local_path.as_ref(),
        revision.as_ref(),
    )
    .await?;
    // Ping server telling it we finished downloading
    api::client::repositories::post_download(repo).await?;
    Ok(())
}

pub async fn download_dir(
    remote_repo: &RemoteRepository,
    entry: &MetadataEntry,
    remote_path: impl AsRef<Path>,
    local_path: impl AsRef<Path>,
) -> Result<(), OxenError> {
    core::v_latest::download::download_dir(remote_repo, entry, remote_path, local_path).await?;

    Ok(())
}

pub async fn download_dir_to_repo(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    entry: &MetadataEntry,
    remote_path: impl AsRef<Path>,
    local_path: impl AsRef<Path>,
) -> Result<(), OxenError> {
    core::v_latest::download::download_dir_entries(
        local_repo,
        remote_repo,
        entry,
        remote_path,
        local_path,
    )
    .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    use crate::constants::DEFAULT_BRANCH_NAME;

    use crate::api::client::entries::{ChunkStore, download_large_file};
    use crate::model::MerkleHash;
    use crate::repositories;
    use crate::test;
    use crate::util;

    use crate::constants;

    use mockito::Matcher;

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_remote_download_directory() -> Result<(), OxenError> {
        test::run_empty_configured_remote_repo_test(|repo, remote_repo| async move {
            // write text files to dir
            let dir = repo.path.join("train");
            util::fs::create_dir_all(&dir)?;
            let num_files = 33;
            for i in 0..num_files {
                let path = dir.join(format!("file_{i}.txt"));
                util::fs::write_to_path(&path, format!("lol hi {i}"))?;
            }
            // Two more files copy two of those, so each pair of paths shares one version file
            util::fs::copy(dir.join("file_0.txt"), dir.join("copy_0.txt"))?;
            util::fs::copy(dir.join("file_1.txt"), dir.join("copy_1.txt"))?;

            // Create a file several streamed-transfer segments long so the download path
            // exercises the parallel-segment branch.
            let large_file_dir = PathBuf::from("large_file");
            util::fs::create_dir_all(repo.path.join(&large_file_dir))?;
            let large_file_size = 4 * constants::stream_segment_size() + 1024 * 1024;
            let large_file_data = vec![0u8; large_file_size as usize];
            std::fs::write(
                repo.path.join(&large_file_dir).join("large_file.bin"),
                large_file_data,
            )?;

            // Two more directories, each a group of files of its own, for a download that finds a
            // file missing from each
            for dir in ["a", "b"] {
                test::populate_dir_with_txt_files(repo.path.join("data").join(dir), dir, 3)?;
            }
            // And beside one of them, a file that downloads in chunks
            let chunked_file = "data/a/chunked.bin";
            let chunked_file_size = constants::stream_segment_size() as usize + 1;
            std::fs::write(repo.path.join(chunked_file), vec![1u8; chunked_file_size])?;

            repositories::add(&repo, &repo.path).await?;
            let commit = repositories::commit(&repo, "adding text files and large file")?;

            // Push it real good
            repositories::push(&repo).await?;
            let branch = repositories::branches::current_branch(&repo)?.unwrap();

            // Download the directory
            let output_dir = repo.path.join("output");
            download(&remote_repo, Path::new("train"), &output_dir, &branch.name).await?;

            // Check that the files are there
            for i in 0..num_files {
                let path = output_dir.join("train").join(format!("file_{i}.txt"));
                assert!(path.exists(), "{path:?} was downloaded");
            }
            assert_eq!(
                util::fs::rcount_files_in_dir(&output_dir.join("train")),
                util::fs::rcount_files_in_dir(&dir),
                "the download writes every path, including the two that share a version file"
            );

            download(&remote_repo, &large_file_dir, &output_dir, &branch.name).await?;

            // Check that the large file exists and has the correct size
            let downloaded_large_file = output_dir.join("large_file").join("large_file.bin");
            let metadata = util::fs::metadata(&downloaded_large_file)?;
            assert_eq!(metadata.len(), large_file_size);

            // Download the directory to a relative path
            let output_dir = Path::new("output");
            repositories::download(&remote_repo, Path::new("train"), output_dir, &branch.name)
                .await?;
            for i in 0..num_files {
                let path = output_dir.join("train").join(format!("file_{i}.txt"));
                assert!(path.exists(), "{path:?} was downloaded");
            }
            util::fs::remove_dir_all(output_dir)?;

            // A download goes on past a file the server lacks, through every group of files, and
            // then fails listing each one it found missing
            let server = test::server_repo(&remote_repo)?;
            let mut deleted = Vec::new();
            for path in ["data/a/a_1.txt", chunked_file, "data/b/b_2.txt"] {
                let hash = repositories::tree::get_node_by_path(&repo, &commit, path)?
                    .expect("the file is in the commit")
                    .file()?
                    .hash()
                    .to_string();
                server.version_store().delete_version(&hash).await?;
                deleted.push((hash, PathBuf::from(path)));
            }
            let output_dir = repo.path.join("output");
            let err = download(&remote_repo, Path::new("data"), &output_dir, &branch.name)
                .await
                .expect_err("a download with files missing on the server fails");
            let OxenError::VersionFilesMissingOnServer { mut files } = err else {
                panic!("the download fails with the files the server lacks: {err:?}");
            };
            files.sort();
            deleted.sort();
            assert_eq!(
                files, deleted,
                "the error lists the missing files of each directory, the chunked one included"
            );
            for (dir, present) in [("a", [0, 2]), ("b", [0, 1])] {
                for i in present {
                    let path = output_dir
                        .join("data")
                        .join(dir)
                        .join(format!("{dir}_{i}.txt"));
                    assert_eq!(
                        util::fs::read_from_path(&path)?,
                        format!("{dir} {i}"),
                        "every file the server has is downloaded, in both directories"
                    );
                }
            }

            // So does a clone, which stores the files in its version store
            let err = repositories::clone_url(&remote_repo.remote.url, repo.path.join("clone"))
                .await
                .expect_err("a clone with files missing on the server fails");
            let OxenError::VersionFilesMissingOnServer { mut files } = err else {
                panic!("the clone fails with the files the server lacks: {err:?}");
            };
            files.sort();
            assert_eq!(files, deleted, "a clone's error lists the same files");

            // And a download of either kind of file alone
            for (hash, path) in deleted
                .into_iter()
                .filter(|(_, path)| path.starts_with("data/a"))
            {
                let err = download(&remote_repo, &path, &repo.path.join("alone"), &branch.name)
                    .await
                    .expect_err("a download of a file missing on the server fails");
                let OxenError::VersionFilesMissingOnServer { files } = err else {
                    panic!("the download fails with the file the server lacks: {err:?}");
                };
                assert_eq!(files, [(hash, path)], "the error lists the file asked for");
            }

            // A file whose second chunk the server refuses fails with the server's answer, and
            // leaves no chunk behind
            let mut server = mockito::Server::new_async().await;
            let mut mocked = remote_repo.clone();
            mocked.remote.url = format!("{}/ox/chunks", server.url());
            let chunk_size = constants::stream_segment_size();
            let mut answers = Vec::new();
            for (offset, status, body) in [
                (0, 200, "the first chunk"),
                (
                    chunk_size,
                    400,
                    r#"{"status":"error","status_message":"bad_request","status_description":"no such chunk"}"#,
                ),
            ] {
                let answer = server
                    .mock("GET", "/api/repos/ox/chunks/chunk/main/big.bin")
                    .match_query(Matcher::UrlEncoded(
                        "chunk_start".to_string(),
                        offset.to_string(),
                    ))
                    .with_status(status)
                    .with_body(body)
                    .create_async()
                    .await;
                answers.push(answer);
            }
            let chunks_dir = repo.path.join("chunks");
            let path = repo.path.join("big.bin");
            let err = download_large_file(
                &mocked,
                Path::new("big.bin"),
                "main",
                chunk_size + 1,
                MerkleHash::new(0),
                ChunkStore::Directory {
                    chunks_dir: chunks_dir.clone(),
                    path: path.clone(),
                },
            )
            .await
            .expect_err("a download with a chunk refused fails");
            for answer in answers {
                answer.assert_async().await;
            }
            assert!(
                matches!(
                    &err,
                    OxenError::HttpStatusError { message, .. } if message == "no such chunk"
                ),
                "the error carries the server's answer: {err:?}"
            );
            assert!(!chunks_dir.exists(), "the first chunk is removed");
            assert!(!path.exists(), "no partial file is left");

            Ok(remote_repo)
        })
        .await
    }

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_download_one_file() -> Result<(), OxenError> {
        test::run_empty_remote_repo_test(|mut local_repo, remote_repo| async move {
            let cloned_remote = remote_repo.clone();
            let file_path = "hello.txt";
            let local_path = &local_repo.path.join(file_path);
            let file_contents = "Hello World";
            util::fs::write_to_path(local_path, file_contents)?;

            repositories::add(&local_repo, local_path).await?;
            repositories::commit(&local_repo, "Added hello.txt")?;

            test::attach_remote_repo(&mut local_repo, &remote_repo)?;
            repositories::push(&local_repo).await?;

            test::run_empty_dir_test_async(|repo_dir| async move {
                let local_path = repo_dir.join("new_name.txt");
                let revision = DEFAULT_BRANCH_NAME;

                download(&remote_repo, file_path, &local_path, revision).await?;

                assert!(local_path.exists());
                assert_eq!(util::fs::read_from_path(&local_path)?, file_contents);

                Ok(())
            })
            .await?;

            Ok(cloned_remote)
        })
        .await?;

        Ok(())
    }
}
