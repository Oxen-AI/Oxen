use actix_multipart::Multipart;
use actix_web::{HttpRequest, HttpResponse, web};
use futures_util::TryStreamExt as _;
use serde::Deserialize;
use serde_json::Value;
use std::path::{Path, PathBuf};
use utoipa::ToSchema;

use crate::errors::OxenHttpError;
use crate::helpers::{create_user_from_options, get_repo_async};
use crate::params::{app_data, parse_resource_async, path_param, resource_param};
use crate::tasks;

use liboxen::core::repo_locks;
use liboxen::core::v_latest::workspaces::files::decompress_zip;
use liboxen::error::OxenError;
use liboxen::model::NewCommitBody;
use liboxen::model::file::TempFilePathNew;
use liboxen::repositories;
use liboxen::repositories::add::add_all;
use liboxen::repositories::branches;
use liboxen::repositories::commits::{commit_with_user, head_commit_maybe_async};
use liboxen::repositories::tree::get_node_by_path_async;
use liboxen::util;
use liboxen::view::{CommitResponse, StatusMessage};

#[derive(ToSchema, Deserialize)]
#[schema(
    title = "ZipUploadBody",
    description = "Body for uploading a zip archive via multipart/form-data",
    example = json!({
        "file": "<binary zip data>",
        "commit_message": "Importing full archive of grazing data",
        "name": "ox",
        "email": "ox@oxen.ai"
    })
)]
pub struct ZipUploadBody {
    #[schema(value_type = String, format = Binary)]
    pub file: Vec<u8>,
    #[schema(example = "Importing dataset archive")]
    pub commit_message: Option<String>,
    #[schema(example = "ox")]
    pub name: Option<String>,
    #[schema(example = "ox@oxen.ai")]
    pub email: Option<String>,
}

#[derive(ToSchema, Deserialize)]
#[schema(
    title = "ImportFileBody",
    description = "Body for importing a file from a URL",
    example = json!({
        "download_url": "https://example.com/datasets/data.csv",
        "auth": "Bearer <token>",
        "filename": "data.csv",
        "name": "ox",
        "email": "ox@oxen.ai",
        "message": "Import dataset"
    })
)]
pub struct ImportFileBody {
    #[schema(example = "https://example.com/datasets/data.csv")]
    pub download_url: String,
    #[schema(example = "Bearer <token>")]
    pub auth: Option<String>,
    #[schema(example = "data.csv")]
    pub filename: Option<String>,
    #[schema(example = "ox")]
    pub name: Option<String>,
    #[schema(example = "ox@oxen.ai")]
    pub email: Option<String>,
    #[schema(example = "Import dataset")]
    pub message: Option<String>,
}

/// Import file from URL
#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/import/{resource}",
    tag = "Import",
    description = "Import a file from a remote URL and commit it to the repository.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "Common-Crawl"),
        ("resource" = String, Path, description = "Destination path (including branch)", example = "main/data"),
    ),
    request_body(
        content = ImportFileBody,
        description = "Import configuration",
        example = json!({
            "download_url": "https://example.com/datasets/data.csv",
            "auth": "Bearer <token>",
            "name": "ox",
            "email": "ox@oxen.ai"
        })
    ),
    responses(
        (status = 200, description = "File imported and committed", body = CommitResponse),
        (status = 400, description = "Bad Request / Invalid URL")
    )
)]
pub async fn import(
    req: HttpRequest,
    body: web::Json<Value>,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    // In test mode the import SSRF guard allows loopback download targets; false otherwise.
    let allow_loopback = app_data.test_mode;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;
    let resource = parse_resource_async(&req, &repo).await?;

    // Resource must specify branch for committing the workspace
    let branch = resource
        .branch
        .clone()
        .ok_or_else(|| OxenError::local_branch_not_found(resource.version.to_string_lossy()))?;
    let commit = resource.commit.ok_or(OxenHttpError::NotFound)?;
    let directory = resource.path.clone();
    log::debug!("workspace::files::import_file Got directory: {directory:?}");

    // commit info from JSON body
    let name = body
        .get("name")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let email = body
        .get("email")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let message = body
        .get("message")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let user = create_user_from_options(name, email)?;

    log::debug!(
        "file::import commit info author:{}, email:{}, message:{message:?}",
        user.name,
        user.email
    );

    // Make sure the resource path is not already a file
    if let Some(node) = get_node_by_path_async(&repo, &commit, &resource.path).await?
        && node.is_file()
    {
        return Err(OxenHttpError::BasicError(
            format!(
                "Target path must be a directory: {}",
                resource.path.display()
            )
            .into(),
        ));
    }

    // Create temporary workspace
    let workspace = repositories::workspaces::create_temporary(&repo, &commit).await?;

    log::debug!("workspace::files::import_file workspace created!");

    // extract auth token from req body
    let auth = body
        .get("auth")
        .and_then(|v| v.as_str())
        .unwrap_or_default();

    let download_url = body
        .get("download_url")
        .and_then(|v| v.as_str())
        .unwrap_or_default();

    // Validate URL scheme
    let url_parsed = url::Url::parse(download_url)
        .map_err(|_| OxenHttpError::BadRequest("Invalid URL".into()))?;
    let scheme = url_parsed.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(OxenHttpError::BadRequest(
            "Only http and https URLs are allowed".into(),
        ));
    }

    // Extract optional caller-specified filename from request body
    let filename = body
        .get("filename")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    // download and save the file into the workspace
    repositories::workspaces::files::import(
        download_url,
        auth,
        directory,
        filename,
        &workspace,
        allow_loopback,
    )
    .await?;

    // Commit workspace
    let commit_body = NewCommitBody {
        author: user.name,
        email: user.email,
        message: message
            .unwrap_or_else(|| format!("Import files to {}", resource.path.to_string_lossy())),
    };

    let commit = repositories::workspaces::commit(&workspace, &commit_body, branch.name).await?;
    log::debug!("workspace::commit ✅ success! commit {commit:?}");

    Ok(HttpResponse::Ok().json(CommitResponse {
        status: StatusMessage::resource_created(),
        commit,
    }))
}

/// Upload zip archive
#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/import/upload/{resource}",
    tag = "Import",
    description = "Upload and decompress a zip archive into the repository and commit the contents.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "Wiki-Text"),
        ("resource" = String, Path, description = "Destination path (including branch)", example = "main/archive"),
    ),
    request_body(
        content_type = "multipart/form-data",
        content = ZipUploadBody
    ),
    responses(
        (status = 200, description = "Zip archive decompressed and committed", body = CommitResponse),
        (status = 400, description = "Bad Request")
    )
)]
pub async fn upload_zip(
    req: HttpRequest,
    payload: Multipart,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    log::debug!("file::upload_zip path {:?}", req.path());

    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;

    // If there's no head commit, handle initial upload. Uploads that find the repository empty
    // take turns, so the ones after the first find its commit and take the path below.
    if head_commit_maybe_async(&repo).await?.is_none() {
        let _first_commit = repo_locks::lock_first_commit(&repo).await;
        if head_commit_maybe_async(&repo).await?.is_none() {
            return handle_initial_upload_zip_empty_repo(req, payload, &repo).await;
        }
    }

    let resource = parse_resource_async(&req, &repo).await?;

    let branch = resource
        .branch
        .clone()
        .ok_or_else(|| OxenError::local_branch_not_found(resource.version.to_string_lossy()))?;
    let directory = resource.path.clone();
    let commit = resource.commit.ok_or(OxenHttpError::NotFound)?;

    let workspace = repositories::workspaces::create_temporary(&repo, &commit).await?;
    let workspace_path = workspace.dir();
    let (commit_message, name, email, temp_files) =
        parse_multipart_fields_for_upload_zip(payload, &workspace_path, &directory).await?;

    let user = create_user_from_options(name.clone(), email.clone())?;

    // Make sure the resource path is not already a file
    if let Some(node) = get_node_by_path_async(&repo, &commit, &resource.path).await?
        && node.is_file()
    {
        return Err(OxenHttpError::BasicError(
            format!(
                "Target path must be a directory: {}",
                resource.path.display()
            )
            .into(),
        ));
    }

    let commit_message = commit_message.unwrap_or("Upload zip file".to_string());

    let commit = repositories::workspaces::files::upload_zip(
        &commit_message,
        &user,
        temp_files,
        &workspace,
        &branch,
    )
    .await?;
    Ok(HttpResponse::Ok().json(CommitResponse {
        status: StatusMessage::resource_created(),
        commit,
    }))
}

async fn handle_initial_upload_zip_empty_repo(
    req: HttpRequest,
    payload: Multipart,
    repo: &liboxen::model::LocalRepository,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let resource = resource_param(&req)?;

    // Parse the resource for the path and branch name
    let mut resource = resource.components();
    let branch_name = resource
        .next()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .unwrap_or("main".to_string());
    let path_string = resource.collect::<PathBuf>().to_string_lossy().to_string();
    let path = PathBuf::from(path_string);

    // Unzip the files into the root dir
    let root_dir = repo.path.clone();

    // Parse the payload for the files and commit info
    let (message, name, email, temp_files) =
        parse_multipart_fields_for_upload_zip(payload, &root_dir, &path).await?;

    let user = match create_user_from_options(name, email) {
        Ok(user) => user,
        Err(err) => {
            // The zips sit in the repository's directory, and only unzipping one removes it.
            let zips: Vec<_> = temp_files.into_iter().map(|f| f.temp_file_path).collect();
            let removed =
                tasks::spawn_blocking(move || zips.iter().try_for_each(util::fs::remove_file))
                    .await
                    .map_err(OxenError::from)
                    .and_then(|removed| removed);
            if let Err(remove_err) = removed {
                tracing::warn!(
                    exception.message = ?remove_err,
                    "Could not remove a zip upload refused for its author"
                );
            }
            return Err(err);
        }
    };
    let commit_message = message.unwrap_or("Upload zip file".to_string());

    // Unzip the files and add
    let unzipped = tasks::spawn_blocking(move || {
        temp_files
            .iter()
            .map(|temp_file| decompress_zip(&temp_file.temp_file_path))
            .collect::<Result<Vec<_>, OxenError>>()
    })
    .await
    .map_err(OxenError::from)??;
    for files in &unzipped {
        add_all(repo, files).await?;
    }

    // Commit the files and create the branch
    let commit = {
        let repo = repo.clone();
        tasks::spawn_blocking(move || -> Result<_, OxenError> {
            let commit = commit_with_user(&repo, &commit_message, &user)?;
            branches::create(&repo, &branch_name, &commit.id)?;
            Ok(commit)
        })
        .await
        .map_err(OxenError::from)??
    };

    Ok(HttpResponse::Ok().json(CommitResponse {
        status: StatusMessage::resource_created(),
        commit,
    }))
}

async fn parse_multipart_fields_for_upload_zip(
    mut payload: Multipart,
    data_path: &Path,
    directory: &Path,
) -> actix_web::Result<
    (
        Option<String>,
        Option<String>,
        Option<String>,
        Vec<TempFilePathNew>,
    ),
    OxenHttpError,
> {
    let mut commit_message: Option<String> = None;
    let mut temp_files: Vec<TempFilePathNew> = vec![];
    let mut fields_data: Vec<(String, PathBuf)> = Vec::new();
    let mut name: Option<String> = None;
    let mut email: Option<String> = None;

    while let Some(mut field) = payload
        .try_next()
        .await
        .map_err(OxenHttpError::MultipartError)?
    {
        let disposition = field.content_disposition().ok_or(OxenHttpError::NotFound)?;
        let field_name = disposition
            .get_name()
            .ok_or(OxenHttpError::NotFound)?
            .to_string();

        match field_name.as_str() {
            "name" | "email" => {
                let mut bytes = Vec::new();
                while let Some(chunk) = field
                    .try_next()
                    .await
                    .map_err(OxenHttpError::MultipartError)?
                {
                    bytes.extend_from_slice(&chunk);
                }
                let value = String::from_utf8(bytes)
                    .map_err(|e| OxenHttpError::BadRequest(e.to_string().into()))?;

                if field_name == "name" {
                    name = Some(value);
                } else {
                    email = Some(value);
                }
            }
            "commit_message" => {
                let mut bytes = Vec::new();
                while let Some(chunk) = field
                    .try_next()
                    .await
                    .map_err(OxenHttpError::MultipartError)?
                {
                    bytes.extend_from_slice(&chunk);
                }
                let value = String::from_utf8(bytes)
                    .map_err(|e| OxenHttpError::BadRequest(e.to_string().into()))?;
                commit_message = Some(value);
            }
            "files[]" | "file" => {
                let filename = disposition.get_filename().map_or_else(
                    || uuid::Uuid::new_v4().to_string(),
                    sanitize_filename::sanitize,
                );

                let full_path = data_path.join(directory).join(&filename);

                // Create parent directories if they don't exist
                if let Some(parent) = full_path.parent() {
                    tokio::fs::create_dir_all(parent).await.map_err(|e| {
                        OxenHttpError::BadRequest(
                            format!("Failed to create directories: {e}").into(),
                        )
                    })?;
                }

                // Create the file in the workspace directory
                let mut file = tokio::fs::File::create(&full_path).await.map_err(|e| {
                    OxenHttpError::BadRequest(format!("Failed to create file: {e}").into())
                })?;

                while let Some(chunk) = field
                    .try_next()
                    .await
                    .map_err(OxenHttpError::MultipartError)?
                {
                    tokio::io::AsyncWriteExt::write_all(&mut file, &chunk)
                        .await
                        .map_err(|e| {
                            OxenHttpError::BadRequest(
                                format!("Failed to write to file: {e}").into(),
                            )
                        })?;
                }

                // Flush to ensure data is written
                tokio::io::AsyncWriteExt::flush(&mut file)
                    .await
                    .map_err(|e| {
                        OxenHttpError::BadRequest(format!("Failed to flush file: {e}").into())
                    })?;

                fields_data.push((filename, full_path));
            }
            _ => {}
        }
    }

    for (_filename, temp_path) in fields_data {
        temp_files.push(TempFilePathNew {
            path: directory.to_path_buf(),
            temp_file_path: temp_path,
        });
    }

    Ok((commit_message, name, email, temp_files))
}

#[cfg(test)]
mod tests {
    use crate::test;

    use crate::app_data::OxenAppData;
    use crate::controllers;

    use liboxen::view::CommitResponse;
    use liboxen::{repositories, util};

    use liboxen::error::OxenError;

    use actix_multipart_test::MultiPartFormDataBuilder;
    use actix_web::http::StatusCode;
    use actix_web::test::TestRequest;
    use actix_web::{App, web};
    use std::path::PathBuf;

    #[actix_web::test]
    async fn test_controllers_file_import_tabular_file() -> Result<(), OxenError> {
        // We get duckdb errors on windows, so skip this test because it has a tabular file
        if std::env::consts::OS == "windows" {
            return Ok(());
        }

        liboxen::test::init_test_env();
        let sync_dir = test::get_sync_dir()?;
        let namespace = "Testing-Namespace";
        let repo_name = "Testing-Name";
        let author = "test_user";
        let email = "ox@oxen.ai";
        let repo = test::create_local_repo(&sync_dir, namespace, repo_name)?;
        util::fs::create_dir_all(repo.path.join("data"))?;
        let hello_file = repo.path.join("data/hello.txt");
        util::fs::write_to_path(&hello_file, "Hello")?;
        repositories::add(&repo, &hello_file).await?;
        let _commit = repositories::commit(&repo, "First commit")?;

        // Serve a small tabular file from a local mock server. The URL's basename
        // (cats_vs_dogs.tsv) becomes the committed filename.
        let mut server = mockito::Server::new_async().await;
        let tsv_body = "file\tlabel\ncat.1.jpg\tcat\ndog.1.jpg\tdog\n";
        let _mock = server
            .mock("GET", "/tables/cats_vs_dogs.tsv")
            .with_status(200)
            .with_header("content-type", "text/tab-separated-values")
            .with_body(tsv_body)
            .create_async()
            .await;
        let download_url = format!("{}/tables/cats_vs_dogs.tsv", server.url());

        let uri = format!("/oxen/{namespace}/{repo_name}/file/import/main/data");

        // import a file from the local mock server for testing
        let body = serde_json::json!({
            "download_url": download_url,
            "name": author,
            "email": email,
        });

        let req = actix_web::test::TestRequest::post()
            .uri(&uri)
            .app_data(OxenAppData {
                test_mode: true,
                ..OxenAppData::new(sync_dir.to_path_buf())
            })
            .param("namespace", namespace)
            .param("repo_name", repo_name)
            .set_json(&body)
            .to_request();

        let app = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData {
                    test_mode: true,
                    ..OxenAppData::new(sync_dir.clone())
                })
                .route(
                    "/oxen/{namespace}/{repo_name}/file/import/{resource:.*}",
                    web::post().to(controllers::import::import),
                ),
        )
        .await;

        let resp = actix_web::test::call_service(&app, req).await;
        let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        let body = std::str::from_utf8(&bytes).unwrap();
        let resp: CommitResponse = serde_json::from_str(body)?;
        assert_eq!(resp.status.status, "success");

        let entry =
            repositories::entries::get_file(&repo, &resp.commit, "data/cats_vs_dogs.tsv")?.unwrap();
        let version_store = repo.version_store();
        assert!(
            version_store
                .version_exists(&entry.hash().to_string())
                .await?
        );

        // cleanup
        test::cleanup_repo_and_sync_dir(repo, &sync_dir)?;

        Ok(())
    }

    #[actix_web::test]
    async fn test_controllers_file_import_text_file() -> Result<(), OxenError> {
        liboxen::test::init_test_env();
        let sync_dir = test::get_sync_dir()?;
        let namespace = "Testing-Namespace";
        let repo_name = "Testing-Name";
        let author = "test_user";
        let email = "ox@oxen.ai";
        let repo = test::create_local_repo(&sync_dir, namespace, repo_name)?;
        let app = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData {
                    test_mode: true,
                    ..OxenAppData::new(sync_dir.clone())
                })
                .route(
                    "/oxen/{namespace}/{repo_name}/file/import/{resource:.*}",
                    web::post().to(controllers::import::import),
                )
                .route(
                    "/oxen/{namespace}/{repo_name}/import/upload/{resource:.*}",
                    web::post().to(controllers::import::upload_zip),
                ),
        )
        .await;

        // The repository has no commits yet, so this takes the zip upload's first-commit path.
        let mut form = MultiPartFormDataBuilder::new();
        form.with_text("commit_message", "upload");
        let (header, payload) = form.build();
        let req = TestRequest::post()
            .uri(&format!(
                "/oxen/{namespace}/{repo_name}/import/upload/main/../data"
            ))
            .insert_header(header)
            .set_payload(payload)
            .to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        assert!(
            std::str::from_utf8(&bytes)
                .unwrap()
                .contains("Invalid resource"),
            "the zip upload refuses a `..` in its destination before reading the archive"
        );

        // A zip with no author email is refused, and leaves nothing in the repository's directory.
        let zip = sync_dir.join("upload.zip");
        util::fs::write_to_path(&zip, "not unzipped")?;
        let mut form = MultiPartFormDataBuilder::new();
        form.with_file(zip, "file", "application/zip", "upload.zip");
        form.with_text("name", "Bessie");
        form.with_text("email", "");
        let (header, payload) = form.build();
        let req = TestRequest::post()
            .uri(&format!(
                "/oxen/{namespace}/{repo_name}/import/upload/main/data"
            ))
            .insert_header(header)
            .set_payload(payload)
            .to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert!(
            !repo.path.join("data/upload.zip").exists(),
            "a zip refused for its author is removed from the repository's directory"
        );

        util::fs::create_dir_all(repo.path.join("data"))?;
        let hello_file = repo.path.join("data/hello.txt");
        util::fs::write_to_path(&hello_file, "Hello")?;
        repositories::add(&repo, &hello_file).await?;
        let _commit = repositories::commit(&repo, "First commit")?;

        // Serve a small text file from a local mock server. The URL's basename (chat.py)
        // becomes the committed filename.
        let mut server = mockito::Server::new_async().await;
        let py_body = "import oxen\n\nprint(\"hello from a test notebook\")\n";
        let _mock = server
            .mock("GET", "/notebooks/chat.py")
            .with_status(200)
            .with_header("content-type", "text/x-python")
            .with_body(py_body)
            .create_async()
            .await;
        let download_url = format!("{}/notebooks/chat.py", server.url());

        let uri = format!("/oxen/{namespace}/{repo_name}/file/import/main/notebooks");

        // import a file from the local mock server for testing
        let body = serde_json::json!({
            "download_url": download_url,
            "name": author,
            "email": email,
        });

        let req = actix_web::test::TestRequest::post()
            .uri(&uri)
            .app_data(OxenAppData {
                test_mode: true,
                ..OxenAppData::new(sync_dir.to_path_buf())
            })
            .param("namespace", namespace)
            .param("repo_name", repo_name)
            .set_json(&body)
            .to_request();

        let resp = actix_web::test::call_service(&app, req).await;
        let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        let body = std::str::from_utf8(&bytes).unwrap();
        let resp: CommitResponse = serde_json::from_str(body)?;
        assert_eq!(resp.status.status, "success");

        let req = TestRequest::post()
            .uri(&format!(
                "/oxen/{namespace}/{repo_name}/file/import/main/../notebooks"
            ))
            .set_json(serde_json::json!({}))
            .to_request();
        let refused = actix_web::test::call_service(&app, req).await;
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
        let bytes = actix_http::body::to_bytes(refused.into_body())
            .await
            .unwrap();
        assert!(
            std::str::from_utf8(&bytes)
                .unwrap()
                .contains("Invalid resource"),
            "the URL import refuses a `..` in its destination"
        );

        let entry = repositories::entries::get_file(
            &repo,
            &resp.commit,
            PathBuf::from("notebooks/chat.py"),
        )?
        .unwrap();
        let version_store = repo.version_store();
        assert!(
            version_store
                .version_exists(&entry.hash().to_string())
                .await?
        );

        // cleanup
        test::cleanup_repo_and_sync_dir(repo, &sync_dir)?;

        Ok(())
    }
}
