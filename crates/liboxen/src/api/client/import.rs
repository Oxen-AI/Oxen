use crate::api;
use crate::api::client;
use crate::error::OxenError;
use crate::model::{NewCommitBody, RemoteRepository};
use crate::view::CommitResponse;

use std::path::Path;

/// Upload a ZIP file that gets extracted into the workspace directory
pub async fn upload_zip(
    remote_repo: &RemoteRepository,
    branch_name: impl AsRef<str>,
    directory: impl AsRef<str>,
    zip_path: impl AsRef<Path>,
    name: impl AsRef<str>,
    email: impl AsRef<str>,
    commit_message: Option<impl AsRef<str>>,
) -> Result<crate::model::Commit, OxenError> {
    let branch_name = branch_name.as_ref();
    let directory = directory.as_ref();
    let zip_path = zip_path.as_ref();
    let name = name.as_ref();
    let email = email.as_ref();

    // Read the ZIP file
    let zip_data = std::fs::read(zip_path)?;
    let file_name = zip_path
        .file_name()
        .ok_or_else(|| OxenError::basic_str("Invalid ZIP file path"))?
        .to_string_lossy();

    // Create the URL for workspace ZIP upload endpoint
    let uri = format!("/import/upload/{branch_name}/{directory}");
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    // Create multipart form
    let file_part = reqwest::multipart::Part::bytes(zip_data).file_name(file_name.to_string());
    let mut form = reqwest::multipart::Form::new()
        .part("file", file_part)
        .text("name", name.to_string())
        .text("email", email.to_string())
        .text("resource_path", directory.to_string());

    if let Some(msg) = commit_message {
        form = form.text("commit_message", msg.as_ref().to_string());
    }

    // Send the request
    let client = client::new_for_url(&url)?;
    let response = client.post(&url).multipart(form).send().await?;
    let body = client::parse_json_body(&url, response).await?;

    // Parse the response
    let response: crate::view::CommitResponse = serde_json::from_str(&body)
        .map_err(|e| OxenError::basic_str(format!("Failed to parse response: {e}")))?;

    Ok(response.commit)
}

/// Import a file from a URL into a repository branch
pub async fn import_url(
    remote_repo: &RemoteRepository,
    branch_name: impl AsRef<str>,
    directory: impl AsRef<str>,
    download_url: impl AsRef<str>,
    commit: &NewCommitBody,
) -> Result<crate::model::Commit, OxenError> {
    let branch_name = branch_name.as_ref();
    let directory = directory.as_ref();

    let uri = format!("/import/{branch_name}/{directory}");
    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    let body = serde_json::json!({
        "download_url": download_url.as_ref(),
        "name": commit.author,
        "email": commit.email,
        "message": commit.message,
    });

    let client = client::new_for_url(&url)?;
    let response = client
        .post(&url)
        .header("Content-Type", "application/json")
        .json(&body)
        .send()
        .await?;
    let body = client::parse_json_body(&url, response).await?;
    let response: CommitResponse = serde_json::from_str(&body)
        .map_err(|e| OxenError::basic_str(format!("Failed to parse response: {e}\n\n{body}")))?;

    Ok(response.commit)
}

#[cfg(test)]
mod tests {
    use crate::test;
    use std::path::Path;

    use crate::constants::DEFAULT_BRANCH_NAME;
    use crate::error::OxenError;
    use crate::model::NewCommitBody;

    use super::{import_url, upload_zip};
    use crate::api;
    use crate::api::client::branches;

    use std::io::Write;

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_upload_zip_file_empty_repo() -> Result<(), OxenError> {
        test::run_empty_remote_repo_test(|_local_repo, remote_repo| async move {
            let branch_name = "upload-zip-test";

            // Create a test ZIP file
            let temp_dir = tempfile::tempdir()?;
            let zip_path = temp_dir.path().join("test.zip");

            {
                let zip_file = std::fs::File::create(&zip_path)?;
                let mut zip = zip::ZipWriter::new(&zip_file);

                let options: zip::write::FileOptions<()> = zip::write::FileOptions::default();
                zip.start_file("image1.png", options).unwrap();
                zip.write_all(b"fake png data 1")?;
                zip.start_file("image2.png", options).unwrap();
                zip.write_all(b"fake png data 2")?;
                zip.start_file("__MACOSX/image1.png", options).unwrap();
                zip.write_all(b"resource fork")?;
                zip.finish().unwrap();
            }

            let oxen_entry_zip_path = temp_dir.path().join("oxen_entry.zip");
            {
                let zip_file = std::fs::File::create(&oxen_entry_zip_path)?;
                let mut zip = zip::ZipWriter::new(&zip_file);

                let options: zip::write::FileOptions<()> = zip::write::FileOptions::default();
                zip.start_file("image1.png", options).unwrap();
                zip.write_all(b"fake png data 1")?;
                zip.start_file(".OXEN/config.toml", options).unwrap();
                zip.write_all(b"not a config")?;
                zip.finish().unwrap();
            }
            let refused = api::client::import::upload_zip(
                &remote_repo,
                branch_name,
                "",
                &oxen_entry_zip_path,
                "Test User",
                "test@oxen.ai",
                Some("Upload a ZIP with a .oxen entry"),
            )
            .await;
            let err = refused.expect_err("an archive with an entry inside .oxen is refused");
            assert!(err.to_string().contains(".oxen directory"), "{err}");

            // Two first uploads to the empty repository at once both land on the branch
            let more_zip_path = temp_dir.path().join("more.zip");
            {
                let zip_file = std::fs::File::create(&more_zip_path)?;
                let mut zip = zip::ZipWriter::new(&zip_file);

                let options: zip::write::FileOptions<()> = zip::write::FileOptions::default();
                zip.start_file("image3.png", options).unwrap();
                zip.write_all(b"fake png data 3")?;
                zip.start_file("__MACOSX/image1.png", options).unwrap();
                zip.write_all(b"resource fork")?;
                zip.finish().unwrap();
            }
            let (result, more) = tokio::join!(
                api::client::import::upload_zip(
                    &remote_repo,
                    branch_name,
                    "images",
                    &zip_path,
                    "Test User",
                    "test@oxen.ai",
                    Some("Upload test ZIP in empty repo"),
                ),
                api::client::import::upload_zip(
                    &remote_repo,
                    branch_name,
                    "images",
                    &more_zip_path,
                    "Test User",
                    "test@oxen.ai",
                    Some("Upload a second ZIP at once"),
                ),
            );

            assert!(result.is_ok(), "{result:?}");
            let commit = result.unwrap();
            assert!(commit.message.contains("Upload test ZIP in empty repo"));
            assert!(more?.message.contains("Upload a second ZIP at once"));

            for (path, contents) in [
                ("images/image1.png", b"fake png data 1"),
                ("images/image2.png", b"fake png data 2"),
                ("images/image3.png", b"fake png data 3"),
            ] {
                let bytes = test::file_bytes(&remote_repo, branch_name, Path::new(path)).await?;
                assert_eq!(bytes, contents, "{path}");
            }
            let path = Path::new("images/__MACOSX/image1.png");
            let entry = api::client::entries::get_entry(&remote_repo, path, branch_name).await?;
            assert!(entry.is_none(), "{path:?} should not be committed");

            Ok(remote_repo)
        })
        .await
    }

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_import_url_and_upload_zip() -> Result<(), OxenError> {
        test::run_remote_repo_test_bounding_box_csv_pushed(|_local_repo, remote_repo| async move {
            // Serve stable, identical bytes from a local mock server so both imports below hash to
            // the same version, exercising re-import dedup. The oxen-server process performs the
            // fetch, so it must run in test mode to permit the loopback target. The mock and server
            // stay in scope for the whole closure so every GET is served.
            let mut server = mockito::Server::new_async().await;
            let _mock = server
                .mock("GET", "/images/bloxy_white_background.png")
                .with_status(200)
                .with_header("content-type", "image/png")
                .with_body("fake png bytes for re-import dedup testing")
                .create_async()
                .await;
            let download_url = format!("{}/images/bloxy_white_background.png", server.url());
            let download_url = download_url.as_str();

            let commit_body = NewCommitBody {
                message: "First import".to_string(),
                author: "Test User".to_string(),
                email: "test@oxen.ai".to_string(),
            };

            // First import
            let first_commit = import_url(
                &remote_repo,
                DEFAULT_BRANCH_NAME,
                "imported",
                download_url,
                &commit_body,
            )
            .await?;
            assert!(!first_commit.id.is_empty());

            // Second import of the same file should fail (no changes to commit)
            let result = import_url(
                &remote_repo,
                DEFAULT_BRANCH_NAME,
                "imported",
                download_url,
                &NewCommitBody {
                    message: "Second import".to_string(),
                    ..commit_body.clone()
                },
            )
            .await;
            assert!(
                result.is_err(),
                "Expected import to fail with no changes: {result:?}"
            );

            let branch_name = "upload-zip-test";
            branches::create_from_branch(&remote_repo, branch_name, DEFAULT_BRANCH_NAME).await?;

            // Create a test ZIP file
            let temp_dir = tempfile::tempdir()?;
            let zip_path = temp_dir.path().join("test.zip");
            let zip_file = std::fs::File::create(&zip_path)?;
            let mut zip = zip::ZipWriter::new(&zip_file);

            let options: zip::write::FileOptions<()> = zip::write::FileOptions::default();
            zip.start_file("image1.png", options).unwrap();
            zip.write_all(b"fake png data 1")?;
            zip.start_file("image2.png", options).unwrap();
            zip.write_all(b"fake png data 2")?;
            zip.add_directory("nested", options).unwrap();
            zip.start_file("nested/same as image1.png", options)
                .unwrap();
            zip.write_all(b"fake png data 1")?;
            zip.start_file("__MACOSX/image1.png", options).unwrap();
            zip.write_all(b"resource fork")?;
            zip.finish().unwrap();
            drop(zip_file);

            // Upload the ZIP
            let result = upload_zip(
                &remote_repo,
                branch_name,
                "images",
                &zip_path,
                "Test User",
                "test@oxen.ai",
                Some("Upload test ZIP"),
            )
            .await;

            assert!(result.is_ok());
            let commit = result.unwrap();
            assert!(commit.message.contains("Upload test ZIP"));

            // Only the archive's own __MACOSX entries are left out, not a directory it goes into
            upload_zip(
                &remote_repo,
                branch_name,
                "__MACOSX",
                &zip_path,
                "Test User",
                "test@oxen.ai",
                Some("Upload into __MACOSX"),
            )
            .await?;

            // A zip imported by URL is unzipped too
            let _zip_mock = server
                .mock("GET", "/archives/test.zip")
                .with_status(200)
                .with_header("content-type", "application/zip")
                .with_body(std::fs::read(&zip_path)?)
                .create_async()
                .await;
            import_url(
                &remote_repo,
                branch_name,
                "from-url",
                format!("{}/archives/test.zip", server.url()),
                &commit_body,
            )
            .await?;

            for (path, contents) in [
                ("images/image1.png", b"fake png data 1"),
                ("images/image2.png", b"fake png data 2"),
                ("images/nested/same_as_image1.png", b"fake png data 1"),
                ("__MACOSX/image1.png", b"fake png data 1"),
                ("from-url/image2.png", b"fake png data 2"),
                ("from-url/nested/same_as_image1.png", b"fake png data 1"),
            ] {
                let bytes = test::file_bytes(&remote_repo, branch_name, Path::new(path)).await?;
                assert_eq!(bytes, contents, "{path}");
            }
            for path in [
                "images/__MACOSX/image1.png",
                "from-url/__MACOSX/image1.png",
                "images/test.zip",
            ] {
                let entry =
                    api::client::entries::get_entry(&remote_repo, path, branch_name).await?;
                assert!(entry.is_none(), "{path} should not be committed");
            }

            Ok(remote_repo)
        })
        .await
    }
}
