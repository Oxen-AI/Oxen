use crate::errors::OxenHttpError;
use crate::helpers::{
    DerivedFileQuery, create_user_from_options, derived_file_response, get_repo, get_repo_async,
    stored_file_response,
};
use crate::params::{
    app_data, parse_resource, parse_resource_async, path_param, query_param, request_relative_path,
};
use crate::tasks;

use actix_multipart::form::text::Text;
use actix_multipart::form::{FieldReader, Limits, MultipartForm};
use actix_multipart::{Field, MultipartError};
use actix_web::{HttpRequest, HttpResponse, web};
use bytes::Bytes;
use futures_util::TryStreamExt as _;
use futures_util::future::LocalBoxFuture;
use liboxen::core::repo_locks;
use liboxen::error::OxenError;
use liboxen::model::Commit;
use liboxen::model::commit::NewCommitBody;
use liboxen::model::file::{FileContents, FileNew, TempFileNew};
use liboxen::repositories::commits;
use liboxen::repositories::{self, branches};
use liboxen::util;
use liboxen::util::fs::AtomicFile;
use liboxen::view::{CommitResponse, StatusMessage};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::slice;
use utoipa::ToSchema;

#[derive(MultipartForm, ToSchema)]
#[schema(
    title = "FileUploadBody",
    description = "Multipart form for uploading files. Use `file` for a single full-path upload, or `files[]` for uploading one or more files into a directory.",
    example = json!({
        "files[]": ["<binary data>"],
        "message": "Adding a picture of a cow",
        "name": "bessie",
        "email": "bessie@oxen.ai"
    })
)]
pub struct FileUploadBody {
    #[schema(value_type = Option<String>, example = "bessie")]
    name: Option<Text<String>>,
    #[schema(value_type = Option<String>, example = "bessie@oxen.ai")]
    email: Option<Text<String>>,
    #[schema(value_type = Option<String>, example = "Adding a new image to the training set")]
    message: Option<Text<String>>,
    /// Deprecated: use `files[]` instead.
    #[schema(value_type = Option<String>, format = Binary, deprecated)]
    file: Option<MultipartTempFileNew>,
    #[multipart(rename = "files[]")]
    #[schema(value_type = Vec<String>, format = Binary)]
    files: Vec<MultipartTempFileNew>,
}

impl FileUploadBody {
    pub fn name(&self) -> Option<String> {
        self.name.as_ref().map(|s| s.to_string())
    }
    pub fn email(&self) -> Option<String> {
        self.email.as_ref().map(|s| s.to_string())
    }
    pub fn message(&self) -> Option<String> {
        self.message.as_ref().map(|s| s.to_string())
    }
    pub fn file(&self) -> Option<&TempFileNew> {
        self.file.as_ref().map(|f| &f.0)
    }
    pub fn files(&self) -> Vec<&TempFileNew> {
        self.files.iter().map(|f| &f.0).collect()
    }
}

/// Newtype wrapper around `TempFileNew` that implements actix-multipart's `FieldReader` trait,
/// so it can be used directly in a `#[derive(MultipartForm)]` struct.
#[derive(Debug)]
pub struct MultipartTempFileNew(TempFileNew);

impl<'t> FieldReader<'t> for MultipartTempFileNew {
    type Future = LocalBoxFuture<'t, Result<Self, MultipartError>>;

    fn read_field(_req: &'t HttpRequest, mut field: Field, limits: &'t mut Limits) -> Self::Future {
        Box::pin(async move {
            let filename = field
                .content_disposition()
                .and_then(|cd| cd.get_filename().map(sanitize_filename::sanitize))
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

            let mut contents = Vec::new();
            while let Some(chunk) = field.try_next().await? {
                limits.try_consume_limits(chunk.len(), true)?;
                contents.extend_from_slice(&chunk);
            }

            Ok(MultipartTempFileNew(TempFileNew {
                path: PathBuf::from(filename),
                contents: FileContents::Binary(contents),
            }))
        })
    }
}

/// Download File
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/file/{resource}",
    tag = "Files",
    description = "Download a file from the repository. Supports image resizing and video thumbnail generation via query parameters. A HEAD gets the same headers with no body, and never makes a resized image or a thumbnail: one not made yet gets no Content-Length.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "Voice-Data"),
        ("resource" = String, Path, description = "Path to the file (including branch/commit info)", example = "main/audio/moo.wav"),
        ("width" = Option<u32>, Query, description = "Width for image resize or video thumbnail, from 1 to 2048 pixels. An image is never scaled past its own size", example = 320),
        ("height" = Option<u32>, Query, description = "Height for image resize or video thumbnail, from 1 to 2048 pixels. An image is never scaled past its own size", example = 240),
        ("timestamp" = Option<f64>, Query, description = "Not yet used: a thumbnail is always taken from the video's first frame", example = 1.0),
        ("thumbnail" = Option<bool>, Query, description = "Set to true to generate a video thumbnail instead of returning the full video", example = true)
    ),
    responses(
        (status = 200, description = "File content stream. Content-Type is the file's MIME type, the MIME type of the format the path's extension names for an image resize, or image/jpeg for a video thumbnail", content_type = "application/octet-stream", body = Vec<u8>,
            headers(
                ("oxen-revision-id" = String, description = "The ID of the last commit that changed the file"),
                ("ETag" = String, description = "The stored file's content hash, quoted. Absent on a resized image or a video thumbnail"),
                ("Accept-Ranges" = String, description = "`bytes` for the stored file. Absent on a resized image or a video thumbnail")
            )
        ),
        (status = 206, description = "The one byte range the Range header asked for, from the stored file. A Range with several ranges, or one that does not parse, gets the whole file with a 200. An If-Range that does not name the file's ETag also gets a 200", body = Vec<u8>,
            headers(
                ("Content-Range" = String, description = "The part sent and the file's size, as in `bytes 0-1023/4096`"),
                ("ETag" = String, description = "The stored file's content hash, quoted"),
                ("oxen-revision-id" = String, description = "The ID of the last commit that changed the file")
            )
        ),
        (status = 304, description = "If-None-Match names the stored file's ETag, so the client's copy is current. No body",
            headers(
                ("ETag" = String, description = "The stored file's content hash, quoted")
            )
        ),
        (status = 416, description = "The Range header asks for bytes past the end of the file",
            headers(
                ("Content-Range" = String, description = "The file's size, as in `bytes */4096`")
            )
        ),
        (status = 400, description = "Width or height out of range"),
        (status = 404, description = "File not found, or staged for removal in the workspace"),
        (status = 410, description = "The server has lost the file's contents"),
        (status = 415, description = "The file's image format is not supported for resizing")
    )
)]
pub async fn get(
    req: HttpRequest,
    query: web::Query<DerivedFileQuery>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    // This GET writes a resized/thumbnail derived blob on a cache miss (tech-debt ENG-1373); guard
    // the whole handler so a stop-the-world op (migration/prune/fsck) blocks it.
    let _write = repo_locks::begin_write(&repo)?;
    let version_store = repo.version_store();
    let resource = parse_resource_async(&req, &repo).await?;
    let entry = match &resource.workspace {
        Some(workspace) => {
            repositories::workspaces::files::get_file(workspace, &resource.path).await?
        }
        None => {
            let commit = resource
                .commit
                .as_ref()
                .ok_or_else(|| OxenError::parsed_resource_not_found(resource.clone()))?;
            repositories::tree::get_file_by_path_async(&repo, commit, &resource.path).await?
        }
    }
    .ok_or_else(|| OxenError::path_does_not_exist(&resource.path))?;

    let tmp_dir = util::fs::oxen_hidden_dir(&repo.path).join("tmp");
    if let Some(response) = derived_file_response(
        &req,
        &version_store,
        &entry,
        &resource.path,
        &query,
        &tmp_dir,
    )
    .await?
    {
        return Ok(response);
    }

    stored_file_response(&req, version_store.as_ref(), &entry).await
}

/// Upload files
#[utoipa::path(
    put,
    path = "/api/repos/{namespace}/{repo_name}/file/{resource}",
    tag = "Files",
    description = "Upload files via multipart form and commit them. Use `files[]` for directory uploads, or `file` for a single full-path upload. For backward compatibility, `file` also uploads into the target directory when `{resource}` already resolves to a directory.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("resource" = String, Path, description = "Path of the directory to add files in (including branch)", example = "main/train/images"),
    ),
    request_body(
        content_type = "multipart/form-data",
        content = FileUploadBody
    ),
    responses(
        (status = 200, description = "Files committed successfully", body = CommitResponse),
        (status = 400, description = "Bad Request"),
        (status = 404, description = "Branch or path not found")
    )
)]
pub async fn put(
    req: HttpRequest,
    MultipartForm(form): MultipartForm<FileUploadBody>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    log::debug!("file::put path {:?}", req.path());
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo(app_data, &namespace, &repo_name)?;
    let _write = repo_locks::begin_write(&repo)?;

    // Uploads that find the repository with no commit take turns making its first commit, and
    // each after the first finds that commit and takes the path below.
    if let Some(_first_commit) = repo_locks::lock_if_no_commit(&repo).await? {
        return handle_initial_put_empty_repo(&req, form, &repo).await;
    }

    let user = create_user_from_options(form.name(), form.email())?;
    let message = form.message();
    let file_parts = form.file();
    let files_array_parts = form.files();

    let resource = parse_resource(&req, &repo)?;

    // Resource must specify branch because we need to commit the workspace back to a branch
    let branch = resource
        .branch
        .clone()
        .ok_or_else(|| OxenError::local_branch_not_found(resource.version.to_string_lossy()))?;
    let commit = resource.commit.ok_or(OxenHttpError::NotFound)?;
    let node = repositories::tree::get_node_by_path(&repo, &commit, &resource.path)?;
    let upload_mode = resolve_upload_mode(
        file_parts,
        &files_array_parts,
        node.as_ref().is_some_and(|n| n.is_dir()),
    )?;
    ensure_no_file_ancestors_in_tree(&repo, &commit, &resource.path, &resource.path)?;
    match upload_mode {
        MultipartUploadMode::SingleFile => {
            if resource.path.as_os_str().is_empty() {
                return Err(OxenHttpError::BadRequest(
                    "Invalid target path: expected a full file path for `file` uploads".into(),
                ));
            }
        }
        MultipartUploadMode::DirectoryFromFile | MultipartUploadMode::DirectoryFromFilesArray => {
            if node.as_ref().is_some_and(|n| n.is_file()) {
                return Err(OxenHttpError::BadRequest(
                    format!(
                        "Target path must be a directory: {}",
                        resource.path.display()
                    )
                    .into(),
                ));
            }
        }
    }

    let files = build_files_from_upload_parts(
        &resource.path,
        upload_mode,
        file_parts,
        &files_array_parts,
        &user,
    )?;
    let workspace = repositories::workspaces::create_temporary(&repo, &commit).await?;

    for file in &files {
        ensure_no_file_ancestors_in_tree(&repo, &commit, &file.path, &resource.path)?;
    }

    process_and_add_files(&repo, Some(&workspace), files).await?;

    // Commit workspace
    let commit_body = NewCommitBody {
        author: user.name,
        email: user.email,
        message: message
            .unwrap_or_else(|| format!("Auto-commit files to {}", resource.path.to_string_lossy())),
    };

    let commit = repositories::workspaces::commit(&workspace, &commit_body, branch.name).await?;

    log::debug!("file::put workspace commit ✅ success! commit {commit:?}");

    Ok(HttpResponse::Ok().json(CommitResponse {
        status: StatusMessage::resource_created(),
        commit,
    }))
}

/// Delete file
#[utoipa::path(
    delete,
    path = "/api/repos/{namespace}/{repo_name}/file/{resource}",
    description = "Remove a file from the repository. Stage the file as removed to a workspace and commit the removal. Can remove files or directories.",
    tag = "Files",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("resource" = String, Path, description = "Path to the file to be deleted (including branch)", example = "main/train/images/n01440764_10026.JPEG"),
    ),
    request_body(
        content_type = "multipart/form-data",
        content = FileUploadBody,
    ),
    responses(
        (status = 200, description = "File removed successfully", body = CommitResponse),
        (status = 404, description = "Branch or path not found")
    )
)]
// TODO: `content` above should be a different type that doesn't include `files` and `file` fields
pub async fn delete(
    req: HttpRequest,
    MultipartForm(form): MultipartForm<FileUploadBody>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    log::debug!("file::delete path {:?}", req.path());
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo(app_data, &namespace, &repo_name)?;
    let _write = repo_locks::begin_write(&repo)?;

    // Parse the resource (branch/commit/path)
    let resource = parse_resource(&req, &repo)?;

    // Resource must specify branch because we need to commit the workspace back to a branch
    let branch = resource
        .branch
        .clone()
        .ok_or_else(|| OxenError::local_branch_not_found(resource.version.to_string_lossy()))?;
    let commit = resource.commit.clone().ok_or(OxenHttpError::NotFound)?;
    let path = resource.path;

    let user = create_user_from_options(form.name(), form.email())?;
    let message = form.message();

    log::debug!("file::delete creating workspace for commit: {commit}");
    let workspace = repositories::workspaces::create_temporary(&repo, &commit).await?;

    // Stage the path as removed
    log::debug!("file::delete staging path {path:?}");
    repositories::workspaces::files::rm(&workspace, slice::from_ref(&path)).await?;

    // Commit workspace
    let commit_body = NewCommitBody {
        author: user.name,
        email: user.email,
        message: message
            .clone()
            .unwrap_or(format!("Remove {}", path.to_string_lossy())),
    };

    let commit = repositories::workspaces::commit(&workspace, &commit_body, branch.name).await?;

    log::debug!("file::delete workspace commit ✅ success! commit {commit:?}");

    Ok(HttpResponse::Ok().json(CommitResponse {
        status: StatusMessage::resource_deleted(),
        commit,
    }))
}

#[derive(ToSchema, Deserialize)]
#[schema(
    title = "FileMoveBody",
    description = "Body for moving/renaming a file",
    example = json!({
        "new_path": "new/path/to/file.txt",
        "message": "Renamed file to new location",
        "name": "bessie",
        "email": "bessie@oxen.ai"
    })
)]
pub struct FileMoveBody {
    #[schema(example = "new/path/to/file.txt")]
    pub new_path: String,
    #[schema(example = "Moved file to new location")]
    pub message: Option<String>,
    #[schema(example = "bessie")]
    pub name: Option<String>,
    #[schema(example = "bessie@oxen.ai")]
    pub email: Option<String>,
}

/// Move/Rename file
#[utoipa::path(
    patch,
    path = "/api/repos/{namespace}/{repo_name}/file/{resource}",
    tag = "Files",
    description = "Move or rename a file within the repository and commit the change.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("resource" = String, Path, description = "Path to the source file (including branch)", example = "main/train/images/old_name.jpg"),
    ),
    request_body(
        content_type = "application/json",
        content = FileMoveBody
    ),
    responses(
        (status = 200, description = "File moved/renamed successfully", body = CommitResponse),
        (status = 400, description = "Bad Request"),
        (status = 404, description = "Branch or file not found"),
        (status = 409, description = "new_path already exists, or a file is at a parent of new_path")
    )
)]
pub async fn mv(req: HttpRequest, body: String) -> actix_web::Result<HttpResponse, OxenHttpError> {
    log::debug!("file::mv path {:?}", req.path());
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let body: FileMoveBody = serde_json::from_str(&body)?;
    let new_path = request_relative_path(Path::new(&body.new_path), false, "new_path")?;
    let user = create_user_from_options(body.name, body.email)?;
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;

    // Parse the resource (branch/commit/path)
    let resource = parse_resource_async(&req, &repo).await?;

    // Resource must specify branch because we need to commit the workspace back to a branch
    let branch = resource
        .branch
        .clone()
        .ok_or_else(|| OxenError::local_branch_not_found(resource.version.to_string_lossy()))?;
    let commit = resource.commit.clone().ok_or(OxenHttpError::NotFound)?;
    let source_path = resource.path;

    // Verify the source file exists, off the worker, since the lookup walks the Merkle tree.
    if repositories::tree::get_file_by_path_async(&repo, &commit, &source_path)
        .await?
        .is_none()
    {
        return Err(OxenHttpError::NotFound);
    }

    log::debug!("file::mv creating workspace for commit: {commit}");
    let workspace = repositories::workspaces::create_temporary(&repo, &commit).await?;

    // Stage the move
    log::debug!("file::mv moving {source_path:?} to {new_path:?}");
    repositories::workspaces::files::mv(&workspace, &source_path, &new_path).await?;

    // Commit workspace
    let commit_body = NewCommitBody {
        author: user.name,
        email: user.email,
        message: body.message.clone().unwrap_or_else(|| {
            format!(
                "Move {} to {}",
                source_path.to_string_lossy(),
                new_path.to_string_lossy()
            )
        }),
    };

    let commit = repositories::workspaces::commit(&workspace, &commit_body, branch.name).await?;

    log::debug!("file::mv workspace commit ✅ success! commit {commit:?}");

    Ok(HttpResponse::Ok().json(CommitResponse {
        status: StatusMessage::resource_updated(),
        commit,
    }))
}

// Helper: when the repository has no commits yet, accept the upload as the first commit
async fn handle_initial_put_empty_repo(
    req: &HttpRequest,
    form: FileUploadBody,
    repo: &liboxen::model::LocalRepository,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let resource: PathBuf = PathBuf::from(query_param(req, "resource"));

    let mut resource = resource.components();
    let branch_name = resource
        .next()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .unwrap_or("main".to_string());
    let path_string = resource.collect::<PathBuf>().to_string_lossy().to_string();
    let path = PathBuf::from(path_string);

    let name = form.name();
    let email = form.email();
    let message = form.message();
    let file_parts = form.file();
    let files_array_parts = form.files();

    let upload_mode = resolve_upload_mode(file_parts, &files_array_parts, false)?;

    let user = create_user_from_options(name, email)?;
    let files =
        build_files_from_upload_parts(&path, upload_mode, file_parts, &files_array_parts, &user)?;

    // If the user supplied files, add and commit them
    let mut commit: Option<Commit> = None;

    let has_files = !files.is_empty();
    process_and_add_files(repo, None, files).await?;

    if has_files {
        let commit_message = message.unwrap_or_else(|| "Initial commit".to_string());
        commit = Some(commits::commit_with_user(repo, &commit_message, &user)?);
        branches::create(repo, &branch_name, &commit.as_ref().unwrap().id)?;
    }

    Ok(HttpResponse::Ok().json(CommitResponse {
        status: StatusMessage::resource_created(),
        commit: commit.unwrap(),
    }))
}

// Helper function for processing files and adding to repo/workspace
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum MultipartUploadMode {
    SingleFile,
    DirectoryFromFile,
    DirectoryFromFilesArray,
}

fn resolve_upload_mode(
    file_parts: Option<&TempFileNew>,
    files_array_parts: &[&TempFileNew],
    target_is_existing_directory: bool,
) -> Result<MultipartUploadMode, OxenHttpError> {
    if file_parts.is_some() && !files_array_parts.is_empty() {
        return Err(OxenHttpError::BadRequest(
            "Ambiguous multipart payload: use either `file` or `files[]`, not both".into(),
        ));
    }
    if file_parts.is_some() {
        if target_is_existing_directory {
            return Ok(MultipartUploadMode::DirectoryFromFile);
        }
        return Ok(MultipartUploadMode::SingleFile);
    }
    if !files_array_parts.is_empty() {
        return Ok(MultipartUploadMode::DirectoryFromFilesArray);
    }

    Err(OxenHttpError::BadRequest(
        "Missing file data: expected `file` or `files[]` multipart parts".into(),
    ))
}

fn build_files_from_upload_parts(
    target_path: &Path,
    upload_mode: MultipartUploadMode,
    file_parts: Option<&TempFileNew>,
    files_array_parts: &[&TempFileNew],
    user: &liboxen::model::User,
) -> Result<Vec<FileNew>, OxenHttpError> {
    match upload_mode {
        MultipartUploadMode::SingleFile => {
            if target_path.as_os_str().is_empty() {
                return Err(OxenHttpError::BadRequest(
                    "Invalid target path: expected a full file path for `file` uploads".into(),
                ));
            }

            let temp_file = take_single_file_part(file_parts)?;
            Ok(vec![FileNew {
                path: request_relative_path(target_path, false, "target path")?,
                contents: temp_file.contents.clone(),
                user: user.clone(),
            }])
        }
        MultipartUploadMode::DirectoryFromFile => {
            let temp_file = take_single_file_part(file_parts)?;
            let normalized_target_dir =
                request_relative_path(target_path, true, "target directory")?;
            let normalized_file_path =
                request_relative_path(&temp_file.path, false, "uploaded file")?;
            Ok(vec![FileNew {
                path: normalized_target_dir.join(normalized_file_path),
                contents: temp_file.contents.clone(),
                user: user.clone(),
            }])
        }
        MultipartUploadMode::DirectoryFromFilesArray => {
            let normalized_target_dir =
                request_relative_path(target_path, true, "target directory")?;
            files_array_parts
                .iter()
                .map(|temp_file| {
                    let normalized_file_path =
                        request_relative_path(&temp_file.path, false, "uploaded file")?;
                    Ok(FileNew {
                        path: normalized_target_dir.join(normalized_file_path),
                        contents: temp_file.contents.clone(),
                        user: user.clone(),
                    })
                })
                .collect()
        }
    }
}

fn take_single_file_part(file_part: Option<&TempFileNew>) -> Result<&TempFileNew, OxenHttpError> {
    file_part.ok_or_else(|| {
        OxenHttpError::BadRequest("Missing file data: expected one `file` part".into())
    })
}

fn ensure_no_file_ancestors_in_tree(
    repo: &liboxen::model::LocalRepository,
    commit: &Commit,
    path_to_check: &Path,
    display_path: &Path,
) -> Result<(), OxenHttpError> {
    let mut ancestor = PathBuf::new();
    let components: Vec<_> = path_to_check.components().collect();

    for component in components.iter().take(components.len().saturating_sub(1)) {
        ancestor.push(component.as_os_str());
        if repositories::tree::get_node_by_path(repo, commit, &ancestor)?
            .as_ref()
            .is_some_and(|node| node.is_file())
        {
            return Err(OxenHttpError::BadRequest(
                format!(
                    "Target path must be a directory: {}",
                    display_path.display()
                )
                .into(),
            ));
        }
    }

    Ok(())
}

async fn process_and_add_files(
    repo: &liboxen::model::LocalRepository,
    workspace: Option<&liboxen::repositories::workspaces::TemporaryWorkspace>,
    files: Vec<FileNew>,
) -> Result<(), OxenError> {
    if files.is_empty() {
        return Ok(());
    }
    log::debug!("repositories::create files: {:?}", files.len());
    let root = match workspace {
        Some(ws) => ws.dir(),
        None => repo.path.clone(),
    };
    let payloads: Vec<(PathBuf, Bytes)> = files
        .into_iter()
        .map(|file| (root.join(file.path), file.contents.into_bytes()))
        .collect();
    let paths: Vec<PathBuf> = payloads.iter().map(|(path, _)| path.clone()).collect();

    // Every publish fsyncs, so the whole materialization runs in one offload.
    tasks::spawn_blocking(move || {
        for (path, bytes) in &payloads {
            AtomicFile::new(path).write(bytes)?;
        }
        Ok::<(), OxenError>(())
    })
    .await??;

    for filepath in &paths {
        if let Some(ws) = workspace {
            repositories::workspaces::files::add(ws, filepath).await?;
        } else {
            repositories::add(repo, filepath).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        MultipartUploadMode, build_files_from_upload_parts, ensure_no_file_ancestors_in_tree,
    };
    use crate::errors::OxenHttpError;
    use crate::test;
    use liboxen::model::User;
    use liboxen::model::file::{FileContents, TempFileNew};
    use std::path::{Path, PathBuf};

    use actix_multipart_test::MultiPartFormDataBuilder;
    use actix_web::http::header::{self, HeaderMap, HeaderName};
    use actix_web::http::{Method, StatusCode};
    use actix_web::{App, body, web};
    use liboxen::view::{CommitResponse, StatusMessageDescription};

    use liboxen::constants::STAGED_DIR;
    use liboxen::error::OxenError;
    use liboxen::repositories;
    use liboxen::util;

    use crate::app_data::OxenAppData;
    use crate::controllers;
    use crate::services;

    /// Send `method` to `uri` with `headers` through the routes `services::file` registers, and
    /// return the status, headers and the whole body the handler produced.
    async fn call_file_route(
        sync_dir: &Path,
        method: Method,
        uri: &str,
        headers: &[(HeaderName, &str)],
    ) -> (StatusCode, HeaderMap, web::Bytes) {
        let app = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.to_path_buf()))
                .service(web::scope("/oxen/{namespace}/{repo_name}").service(services::file())),
        )
        .await;
        let mut req = actix_web::test::TestRequest::default()
            .method(method)
            .uri(uri);
        for (name, value) in headers {
            req = req.insert_header((name.clone(), *value));
        }
        let req = req.to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        let status = resp.status();
        let headers = resp.headers().clone();
        let body = actix_http::body::to_bytes(resp.into_body())
            .await
            .expect("the handler's response body should collect");
        (status, headers, body)
    }

    /// Build a multipart PUT of `upload` to `uri`, sending it under each of `fields`.
    fn put_request(
        sync_dir: &Path,
        uri: &str,
        upload: &Path,
        fields: &[&str],
        content_type: &str,
        filename: &str,
        message: Option<&str>,
    ) -> actix_http::Request {
        let mut multipart_form_data_builder = MultiPartFormDataBuilder::new();
        for &field in fields {
            multipart_form_data_builder.with_file(
                PathBuf::from(upload),
                field,
                content_type,
                filename,
            );
        }
        multipart_form_data_builder.with_text("name", "some_name");
        multipart_form_data_builder.with_text("email", "some_email");
        if let Some(message) = message {
            multipart_form_data_builder.with_text("message", message);
        }
        let (header, body) = multipart_form_data_builder.build();
        actix_web::test::TestRequest::put()
            .uri(uri)
            .app_data(OxenAppData::new(sync_dir.to_path_buf()))
            .insert_header(header)
            .set_payload(body)
            .to_request()
    }

    #[actix_web::test]
    async fn test_controllers_file_get_and_put() -> Result<(), OxenError> {
        liboxen::test::init_test_env();
        let sync_dir = test::get_sync_dir()?;
        let namespace = "Testing-Namespace";
        let repo_name = "Testing-Name";
        let repo = test::create_local_repo(&sync_dir, namespace, repo_name)?;

        util::fs::create_dir_all(repo.path.join("data"))?;
        let hello_file = repo.path.join("data/hello.txt");
        util::fs::write_to_path(&hello_file, "Hello")?;
        let existing_file = repo.path.join("data/existing.txt");
        util::fs::write_to_path(&existing_file, "existing")?;
        let readme_file = repo.path.join("README.md");
        util::fs::write_to_path(&readme_file, "Initial commit")?;
        let notes_file = repo.path.join("notes/hero.md");
        util::fs::create_dir_all(notes_file.parent().unwrap())?;
        util::fs::write_to_path(&notes_file, "# Existing Hero")?;
        // 1x1 images to resize: a PNG, a JPEG, and a JPEG whose name says PNG.
        let pixel_file = repo.path.join("data/pixel.png");
        image::RgbaImage::new(1, 1).save(&pixel_file)?;
        let jpeg_file = repo.path.join("data/pixel.jpg");
        image::RgbImage::new(1, 1).save(&jpeg_file)?;
        let misnamed_file = repo.path.join("data/jpeg-named.png");
        image::RgbImage::new(1, 1).save_with_format(&misnamed_file, image::ImageFormat::Jpeg)?;
        for path in [
            &hello_file,
            &existing_file,
            &readme_file,
            &notes_file,
            &pixel_file,
            &jpeg_file,
            &misnamed_file,
        ] {
            repositories::add(&repo, path).await?;
        }
        let commit = repositories::commit(&repo, "First commit")?;

        let app = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .service(web::scope("/oxen/{namespace}/{repo_name}").service(services::file())),
        )
        .await;
        let file_uri = |path: &str| format!("/oxen/{namespace}/{repo_name}/file/main/{path}");
        let get = |path: &str| {
            actix_web::test::TestRequest::get()
                .uri(&file_uri(path))
                .app_data(OxenAppData::new(sync_dir.to_path_buf()))
                .to_request()
        };

        let resp = actix_web::test::call_service(&app, get("data/hello.txt")).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            "Hello".len().to_string().as_str()
        );
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
                .unwrap(),
            header::CONTENT_LENGTH.as_str()
        );
        // Drain the body to close the streamed file handle before cleanup; on NFS an
        // unlinked-but-still-open file lingers as .nfsXXXX and the rmdir fails with ENOTEMPTY.
        actix_http::body::to_bytes(resp.into_body()).await.unwrap();

        // A path no commit contains is an ordinary 404 and must not be confused with the server
        // having lost data.
        let resp = actix_web::test::call_service(&app, get("never/committed.txt")).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::NOT_FOUND);

        // HEAD answers with GET's status and headers for a file, a missing path and a directory,
        // and never streams the blob: its body is empty where GET's carries the file.
        let revision_header = HeaderName::from_static("oxen-revision-id");
        for (path, expected) in [
            ("data/hello.txt", StatusCode::OK),
            ("data/missing.txt", StatusCode::NOT_FOUND),
            ("data", StatusCode::NOT_FOUND),
        ] {
            let uri = file_uri(path);
            let (get_status, get_headers, get_body) =
                call_file_route(&sync_dir, Method::GET, &uri, &[]).await;
            let (head_status, head_headers, head_body) =
                call_file_route(&sync_dir, Method::HEAD, &uri, &[]).await;

            assert_eq!(get_status, expected, "GET {path}");
            assert_eq!(head_status, get_status, "HEAD {path}");
            for name in [
                header::CONTENT_TYPE,
                header::CONTENT_LENGTH,
                header::ACCESS_CONTROL_EXPOSE_HEADERS,
                header::ETAG,
                header::ACCEPT_RANGES,
                revision_header.clone(),
            ] {
                assert_eq!(
                    head_headers.get(&name),
                    get_headers.get(&name),
                    "{name} {path}"
                );
            }
            if expected == StatusCode::OK {
                assert_eq!(
                    get_headers
                        .get(header::CONTENT_LENGTH)
                        .expect("GET of a file should send its content length"),
                    "5"
                );
                assert!(get_headers.contains_key(&revision_header));
                assert_eq!(get_body, "Hello");
                assert!(head_body.is_empty(), "HEAD streamed {head_body:?}");
            }
        }

        // A revision that names no branch or commit is not found either.
        let uri =
            format!("/oxen/{namespace}/{repo_name}/file/nonexistent_commit_id/data/hello.txt");
        for method in [Method::GET, Method::HEAD] {
            let (status, _, _) = call_file_route(&sync_dir, method.clone(), &uri, &[]).await;
            assert_eq!(
                status,
                StatusCode::NOT_FOUND,
                "{method} at an unknown revision"
            );
        }

        // A file's strong ETag is its content hash, and a single byte range gets 206 with just
        // that part, as an inclusive, open-ended, or suffix range. Several ranges, a range on a
        // HEAD, or an If-Range naming another version get the whole file.
        let uri = file_uri("data/hello.txt");
        let etag = format!("\"{}\"", util::hasher::hash_buffer(b"Hello"));
        let (_, headers, _) = call_file_route(&sync_dir, Method::GET, &uri, &[]).await;
        assert_eq!(headers.get(header::ETAG).unwrap(), etag.as_str());
        assert_eq!(headers.get(header::ACCEPT_RANGES).unwrap(), "bytes");
        let exposed: Vec<_> = headers
            .get_all(header::ACCESS_CONTROL_EXPOSE_HEADERS)
            .map(|value| value.to_str().unwrap())
            .collect();
        for name in [
            &header::CONTENT_RANGE,
            &header::ACCEPT_RANGES,
            &header::ETAG,
        ] {
            assert!(exposed.contains(&name.as_str()), "{name} in {exposed:?}");
        }
        for (sent, content_range, part) in [
            (vec![(header::RANGE, "bytes=1-3")], "bytes 1-3/5", "ell"),
            (vec![(header::RANGE, "bytes=2-")], "bytes 2-4/5", "llo"),
            (vec![(header::RANGE, "bytes=-2")], "bytes 3-4/5", "lo"),
            (vec![(header::RANGE, "bytes=3-99")], "bytes 3-4/5", "lo"),
            (
                vec![
                    (header::RANGE, "bytes=1-3"),
                    (header::IF_RANGE, etag.as_str()),
                ],
                "bytes 1-3/5",
                "ell",
            ),
        ] {
            let (status, headers, body) =
                call_file_route(&sync_dir, Method::GET, &uri, &sent).await;
            assert_eq!(status, StatusCode::PARTIAL_CONTENT, "{sent:?}");
            assert_eq!(
                headers.get(header::CONTENT_RANGE).unwrap(),
                content_range,
                "{sent:?}"
            );
            assert_eq!(
                headers.get(header::CONTENT_LENGTH).unwrap(),
                part.len().to_string().as_str()
            );
            assert_eq!(
                headers.get(header::ETAG).unwrap(),
                etag.as_str(),
                "{sent:?}"
            );
            assert_eq!(body, part, "{sent:?}");
        }
        for (method, sent) in [
            (Method::GET, vec![(header::RANGE, "bytes=0-0,2-2")]),
            (Method::GET, vec![(header::RANGE, "bytes=3-1")]),
            (
                Method::GET,
                vec![
                    (header::RANGE, "bytes=1-3"),
                    (header::IF_RANGE, "\"another\""),
                ],
            ),
            (
                Method::GET,
                vec![
                    (header::RANGE, "bytes=1-3"),
                    (header::IF_RANGE, "Wed, 21 Oct 2015 07:28:00 GMT"),
                ],
            ),
            (Method::HEAD, vec![(header::RANGE, "bytes=1-3")]),
            (Method::GET, vec![(header::IF_NONE_MATCH, "\"another\"")]),
        ] {
            let (status, headers, body) =
                call_file_route(&sync_dir, method.clone(), &uri, &sent).await;
            assert_eq!(status, StatusCode::OK, "{method} {sent:?}");
            assert_eq!(
                headers.get(header::CONTENT_LENGTH).unwrap(),
                "5",
                "{method} {sent:?}"
            );
            assert!(
                !headers.contains_key(header::CONTENT_RANGE),
                "{method} {sent:?}"
            );
            let whole = if method == Method::HEAD { "" } else { "Hello" };
            assert_eq!(body, whole, "{method} {sent:?}");
        }
        let (status, headers, body) =
            call_file_route(&sync_dir, Method::GET, &uri, &[(header::RANGE, "bytes=5-")]).await;
        assert_eq!(
            status,
            StatusCode::RANGE_NOT_SATISFIABLE,
            "a range past the end"
        );
        assert_eq!(headers.get(header::CONTENT_RANGE).unwrap(), "bytes */5");
        assert!(body.is_empty(), "a 416 carries no part: {body:?}");

        // The client's large-file download reads a file in chunks through `/chunk`, which answers
        // with exactly the chunk asked for and refuses one running past the end of the file.
        let chunk_app = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .service(web::scope("/oxen/{namespace}/{repo_name}").service(services::chunk())),
        )
        .await;
        for (start, size, expected) in [
            (1, 3, Some("ell")),
            (0, 5, Some("Hello")),
            (2, 0, Some("")),
            (3, 3, None),
            (5, 1, None),
            (9, 0, None),
        ] {
            let req = actix_web::test::TestRequest::get()
                .uri(&format!(
                    "/oxen/{namespace}/{repo_name}/chunk/main/data/hello.txt\
                     ?chunk_start={start}&chunk_size={size}"
                ))
                .to_request();
            let resp = actix_web::test::call_service(&chunk_app, req).await;
            let status = resp.status();
            let length = resp.headers().get(header::CONTENT_LENGTH).cloned();
            let body = actix_http::body::to_bytes(resp.into_body())
                .await
                .expect("the chunk's body should collect");
            match expected {
                Some(chunk) => {
                    assert_eq!(status, StatusCode::OK, "chunk {start}+{size}");
                    assert_eq!(body, chunk, "chunk {start}+{size}");
                    if size > 0 {
                        assert_eq!(length.unwrap(), size.to_string().as_str());
                    }
                }
                None => assert_eq!(status, StatusCode::BAD_REQUEST, "chunk {start}+{size}"),
            }
        }

        // A copy that is still current revalidates with a 304 and no body, on GET and HEAD, and
        // whatever Range the request also sends. A weak tag for the same content matches too.
        let weak = format!("W/{etag}");
        for method in [Method::GET, Method::HEAD] {
            for sent in [
                vec![(header::IF_NONE_MATCH, etag.as_str())],
                vec![
                    (header::IF_NONE_MATCH, weak.as_str()),
                    (header::RANGE, "bytes=1-3"),
                ],
                vec![(header::IF_NONE_MATCH, "*")],
            ] {
                let (status, headers, body) =
                    call_file_route(&sync_dir, method.clone(), &uri, &sent).await;
                assert_eq!(status, StatusCode::NOT_MODIFIED, "{method} {sent:?}");
                assert_eq!(
                    headers.get(header::ETAG).unwrap(),
                    etag.as_str(),
                    "{method} {sent:?}"
                );
                assert!(body.is_empty(), "{method} {sent:?} sent {body:?}");
            }
        }

        // Through a workspace, a file edited there is served as staged, not as committed.
        let workspace = repositories::workspaces::create(&repo, &commit, "edit-hello", true)?;
        let edited_file = workspace.workspace_repo.path.join("data/hello.txt");
        util::fs::write_to_path(&edited_file, "Hello again")?;
        repositories::workspaces::files::add(&workspace, &edited_file).await?;
        repositories::workspaces::files::rm(&workspace, &[PathBuf::from("data/existing.txt")])
            .await?;
        let added_file = workspace.workspace_repo.path.join("fresh/added.txt");
        util::fs::write_to_path(&added_file, "Added")?;
        repositories::workspaces::files::add(&workspace, &added_file).await?;
        // The workspace's repositories hold LMDB envs open, which the cleanup at the end refuses.
        drop(workspace);
        let workspace_uri =
            |path: &str| format!("/oxen/{namespace}/{repo_name}/file/edit-hello/{path}");
        let uri = workspace_uri("data/hello.txt");
        let (get_status, _, get_body) = call_file_route(&sync_dir, Method::GET, &uri, &[]).await;
        let (head_status, head_headers, head_body) =
            call_file_route(&sync_dir, Method::HEAD, &uri, &[]).await;
        assert_eq!((get_status, head_status), (StatusCode::OK, StatusCode::OK));
        assert_eq!(get_body, "Hello again");
        assert_eq!(
            head_headers
                .get(header::CONTENT_LENGTH)
                .expect("HEAD of a staged file should send its content length"),
            "11"
        );
        assert!(head_body.is_empty(), "HEAD streamed {head_body:?}");
        // A file the workspace leaves alone comes from its commit, a directory it stages is not a
        // file, and a path it stages for removal, or that neither has, is not found.
        for (path, expected_status, expected_body) in [
            ("README.md", StatusCode::OK, Some("Initial commit")),
            ("data/existing.txt", StatusCode::NOT_FOUND, None),
            ("fresh", StatusCode::BAD_REQUEST, None),
            ("data/missing.txt", StatusCode::NOT_FOUND, None),
        ] {
            let (status, _, body) =
                call_file_route(&sync_dir, Method::GET, &workspace_uri(path), &[]).await;
            assert_eq!(status, expected_status, "GET {path} through the workspace");
            if let Some(expected_body) = expected_body {
                assert_eq!(body, expected_body, "GET {path} through the workspace");
            }
        }
        // After an edit and then a move, the old path is gone and the new one serves the edit.
        let workspace = repositories::workspaces::get(&repo, "edit-hello")?
            .expect("the workspace made above should still exist");
        repositories::workspaces::files::mv(
            &workspace,
            Path::new("data/hello.txt"),
            Path::new("data/moved.txt"),
        )
        .await?;
        // As above, the workspace's LMDB envs would block the cleanup.
        drop(workspace);
        let (status, _, _) = call_file_route(
            &sync_dir,
            Method::GET,
            &workspace_uri("data/hello.txt"),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "the edited file moved away");
        let (status, _, body) = call_file_route(
            &sync_dir,
            Method::GET,
            &workspace_uri("data/moved.txt"),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "the edited file at its new path");
        assert_eq!(body, "Hello again", "the edited file at its new path");

        // A workspace that has staged nothing serves its commit's files without creating a staged
        // db to read.
        let untouched = repositories::workspaces::create(&repo, &commit, "untouched", true)?;
        let staged_db_dir =
            util::fs::oxen_hidden_dir(&untouched.workspace_repo.path).join(STAGED_DIR);
        // As above, the workspace's LMDB envs would block the cleanup.
        drop(untouched);
        assert!(
            !staged_db_dir.exists(),
            "creating a workspace made {staged_db_dir:?}"
        );
        let uri = format!("/oxen/{namespace}/{repo_name}/file/untouched/README.md");
        let (status, _, body) = call_file_route(&sync_dir, Method::GET, &uri, &[]).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "GET through a workspace that staged nothing"
        );
        assert_eq!(
            body, "Initial commit",
            "GET through a workspace that staged nothing"
        );
        assert!(!staged_db_dir.exists(), "the GET created {staged_db_dir:?}");

        // A width or height asks for the image resized, in the format its extension names. The
        // Content-Type describes the resized body, both when the resize is made and when it is
        // read back from the cache, even where the source's content is in another format. A HEAD
        // answers with GET's headers and never makes the copy: before the copy is made it sends
        // no Content-Length and leaves the cache empty, and once the copy is cached it sends the
        // copy's length.
        let version_store = repo.version_store();
        for (path, content_type, derived) in [
            ("data/pixel.png", "image/png", "1x1.png"),
            ("data/pixel.jpg", "image/jpeg", "1x1.jpg"),
            ("data/jpeg-named.png", "image/png", "1x1.png"),
        ] {
            let uri = file_uri(&format!("{path}?width=1&height=1"));
            let hash = repositories::tree::get_file_by_path(&repo, &commit, path)?
                .expect("the image should be in the commit")
                .hash()
                .to_string();
            let (status, headers, body) = call_file_route(&sync_dir, Method::HEAD, &uri, &[]).await;
            assert_eq!(status, StatusCode::OK, "HEAD {path} before a resize");
            assert_eq!(
                headers.get(header::CONTENT_TYPE).map(|v| v.as_bytes()),
                Some(content_type.as_bytes()),
                "HEAD {path} before a resize"
            );
            assert!(
                !headers.contains_key(header::CONTENT_LENGTH),
                "HEAD {path} before a resize has no length to send"
            );
            assert!(!headers.contains_key(header::ETAG), "HEAD {path}");
            assert!(body.is_empty(), "HEAD {path} sent {body:?}");
            let cached = version_store.get_version_derived_size(&hash, derived).await;
            assert!(
                matches!(cached, Err(OxenError::VersionStoreBlobMissing { .. })),
                "HEAD {path} made the resized copy: {cached:?}"
            );

            let mut cached_length = 0;
            for attempt in ["made", "cached"] {
                let (status, headers, body) = call_file_route(
                    &sync_dir,
                    Method::GET,
                    &uri,
                    &[(header::RANGE, "bytes=0-0")],
                )
                .await;
                cached_length = body.len();
                // A resized image is not the stored file's bytes, so it ignores Range and sends
                // neither the stored file's ETag nor Accept-Ranges.
                assert_eq!(status, StatusCode::OK, "{path} {attempt}");
                assert!(!headers.contains_key(header::ETAG), "{path} {attempt}");
                assert!(
                    !headers.contains_key(header::ACCEPT_RANGES),
                    "{path} {attempt}"
                );
                assert_eq!(
                    headers
                        .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
                        .map(|v| v.as_bytes()),
                    Some(header::CONTENT_LENGTH.as_str().as_bytes()),
                    "{path} {attempt}"
                );
                let body_format = image::guess_format(&body)
                    .expect("a resized image should be in a known format");
                assert_eq!(
                    headers
                        .get(header::CONTENT_TYPE)
                        .expect("a resized image should send its content type"),
                    body_format.to_mime_type(),
                    "{path} {attempt}"
                );
                assert_eq!(body_format.to_mime_type(), content_type, "{path} {attempt}");
                assert_eq!(
                    headers
                        .get(header::CONTENT_LENGTH)
                        .expect("a resized image should send its length"),
                    body.len().to_string().as_str(),
                    "{path} {attempt}"
                );
            }

            let cached = version_store.get_version_derived_size(&hash, derived).await;
            assert!(
                cached.is_ok(),
                "GET {path} cached the resized copy as {derived}: {cached:?}"
            );
            let (status, headers, body) = call_file_route(&sync_dir, Method::HEAD, &uri, &[]).await;
            assert_eq!(status, StatusCode::OK, "HEAD {path} once cached");
            assert_eq!(
                headers.get(header::CONTENT_TYPE).map(|v| v.as_bytes()),
                Some(content_type.as_bytes()),
                "HEAD {path} once cached"
            );
            assert_eq!(
                headers
                    .get(header::CONTENT_LENGTH)
                    .expect("HEAD of a cached resize should send its length"),
                cached_length.to_string().as_str(),
                "HEAD {path} once cached"
            );
            assert!(body.is_empty(), "HEAD {path} sent {body:?}");
        }

        // A size up to 2048 is accepted, and one of zero or over 2048 is refused, on HEAD too.
        for (query, status) in [
            ("height=2048", StatusCode::OK),
            ("width=0", StatusCode::BAD_REQUEST),
            ("height=2049", StatusCode::BAD_REQUEST),
        ] {
            let uri = file_uri(&format!("data/pixel.png?{query}"));
            for method in [Method::HEAD, Method::GET] {
                let (resp_status, _, _) =
                    call_file_route(&sync_dir, method.clone(), &uri, &[]).await;
                assert_eq!(resp_status, status, "{method} {query}");
            }
        }

        let err = ensure_no_file_ancestors_in_tree(
            &repo,
            &commit,
            Path::new("notes/hero.md/image.png"),
            Path::new("notes/hero.md/image.png"),
        )
        .unwrap_err();
        assert!(matches!(err, OxenHttpError::BadRequest(_)));

        let image_file = repo.path.join("image.png");
        util::fs::write_to_path(&image_file, "image-bytes")?;
        let req = put_request(
            &sync_dir,
            &file_uri("notes/hero.md/image.png"),
            &image_file,
            &["file"],
            "image/png",
            "image.png",
            Some("add image"),
        );
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            actix_web::http::StatusCode::BAD_REQUEST,
            "an upload beneath an existing file is refused"
        );

        let hero_file = repo.path.join("hero.md");
        util::fs::write_to_path(&hero_file, "# Hero Content")?;
        let req = put_request(
            &sync_dir,
            &file_uri("pages/home/hero.md"),
            &hero_file,
            &["file", "files[]"],
            "text/markdown",
            "hero.md",
            Some("add hero"),
        );
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            actix_web::http::StatusCode::BAD_REQUEST,
            "a payload with both `file` and `files[]` is ambiguous"
        );

        let req = put_request(
            &sync_dir,
            &file_uri("pages/home/hero.md"),
            &hero_file,
            &["file"],
            "text/markdown",
            "hero.md",
            Some("add hero"),
        );
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let put_body = body::to_bytes(resp.into_body()).await.unwrap();
        let put_resp: CommitResponse = serde_json::from_slice(&put_body)?;
        assert!(!put_resp.commit.id.is_empty());
        let resp = actix_web::test::call_service(&app, get("pages/home/hero.md")).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let body = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        assert_eq!(std::str::from_utf8(&body).unwrap(), "# Hero Content");

        let req = put_request(
            &sync_dir,
            &file_uri("pages/about"),
            &hero_file,
            &["files[]"],
            "text/markdown",
            "hero.md",
            Some("add hero"),
        );
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let resp = actix_web::test::call_service(&app, get("pages/about/hero.md")).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let body = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        assert_eq!(std::str::from_utf8(&body).unwrap(), "# Hero Content");

        let hi_file = repo.path.join("hi.txt");
        util::fs::write_to_path(&hi_file, "Hello from file field")?;
        let req = put_request(
            &sync_dir,
            &file_uri("data"),
            &hi_file,
            &["file"],
            "text/plain",
            "hi.txt",
            Some("add hello"),
        );
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            actix_web::http::StatusCode::OK,
            "a `file` field sent to an existing directory lands inside it"
        );
        let resp = actix_web::test::call_service(&app, get("data/hi.txt")).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let body = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        assert_eq!(std::str::from_utf8(&body).unwrap(), "Hello from file field");

        util::fs::write_to_path(&hello_file, "Updated Content!")?;
        let req = put_request(
            &sync_dir,
            &file_uri("data"),
            &hello_file,
            &["files[]"],
            "text/plain",
            "hello.txt",
            Some("some_message"),
        );
        let resp = actix_web::test::call_service(&app, req).await;
        let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        let resp: CommitResponse = serde_json::from_slice(&bytes)?;
        assert_eq!(resp.status.status, "success");
        let entry =
            repositories::entries::get_file(&repo, &resp.commit, PathBuf::from("data/hello.txt"))?
                .unwrap();
        let hash = entry.hash().to_string();
        let uploaded_content = repo.version_store().get_version(&hash).await?;
        assert_eq!(
            String::from_utf8(uploaded_content).unwrap(),
            "Updated Content!"
        );

        // A file over actix-multipart's default 2 MiB memory limit commits.
        let big: Vec<u8> = (0..3 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        let big_file = repo.path.join("big.bin");
        util::fs::write(&big_file, &big)?;
        let put_big = || {
            put_request(
                &sync_dir,
                &file_uri("data"),
                &big_file,
                &["files[]"],
                "application/octet-stream",
                "big.bin",
                Some("add big"),
            )
        };
        let resp = actix_web::test::call_service(&app, put_big()).await;
        assert_eq!(resp.status(), StatusCode::OK, "a 3 MiB upload commits");
        let resp = actix_web::test::call_service(&app, get("data/big.bin")).await;
        let body = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        assert_eq!(body, big, "the 3 MiB upload is stored as sent");

        let limited_app = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .app_data(services::file::upload_limits(1024 * 1024))
                .route(
                    "/oxen/{namespace}/{repo_name}/file/{resource:.*}",
                    web::put().to(controllers::file::put),
                ),
        )
        .await;
        let resp = actix_web::test::call_service(&limited_app, put_big()).await;
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let body: StatusMessageDescription =
            serde_json::from_slice(&actix_http::body::to_bytes(resp.into_body()).await.unwrap())?;
        assert!(
            body.status_description.contains("at most 1 MiB"),
            "the refusal gives the limit: {body:?}"
        );

        // A client with only a name configured sends the email field empty, as the `oxen` CLI does.
        // The commit is refused with a message that says how to fix it, and the branch stays put.
        let head = repositories::branches::get_by_name(&repo, "main")?.commit_id;
        for (name, email) in [("James", ""), ("", "james@example.com"), ("   ", "  ")] {
            let mut form = MultiPartFormDataBuilder::new();
            form.with_file(hello_file.clone(), "file", "text/plain", "sheet.md");
            form.with_text("name", name);
            form.with_text("email", email);
            let (header, payload) = form.build();
            let req = actix_web::test::TestRequest::put()
                .uri(&file_uri("shots/sheet.md"))
                .insert_header(header)
                .set_payload(payload)
                .to_request();
            let resp = actix_web::test::call_service(&app, req).await;
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "name {name:?} email {email:?}"
            );
            let body: serde_json::Value = actix_web::test::read_body_json(resp).await;
            assert_eq!(
                body["error"]["detail"],
                crate::helpers::MISSING_COMMIT_AUTHOR
            );
        }
        assert_eq!(
            repositories::branches::get_by_name(&repo, "main")?.commit_id,
            head,
            "no upload refused for its author moves the branch"
        );

        // A blob the tree still references is server-side data loss, not an absent resource, so
        // GET and HEAD both answer 410 and report the hash instead of a bare NotFound, with nothing
        // left in a cache to outlive a repair. This drops the blob, so it runs last.
        repo.version_store().delete_version(&hash).await?;
        // A copy the client revalidates gets the same 410, never a 304 that hides the loss.
        let uri = file_uri("data/hello.txt");
        let revalidate = [(header::IF_NONE_MATCH, "*")];
        for (method, sent) in [
            (Method::GET, &[][..]),
            (Method::HEAD, &[][..]),
            (Method::GET, &revalidate[..]),
        ] {
            let (status, headers, body) =
                call_file_route(&sync_dir, method.clone(), &uri, sent).await;
            assert_eq!(status, StatusCode::GONE, "{method} after blob loss");
            assert_eq!(
                headers.get(header::CACHE_CONTROL).map(|v| v.as_bytes()),
                Some(&b"no-store"[..]),
                "{method}"
            );
            let body: serde_json::Value =
                serde_json::from_slice(&body).expect("an error response should carry a JSON body");
            assert_eq!(body["error"]["type"], "version_blob_missing");
            assert_eq!(body["error"]["hash"], hash);
        }
        // A HEAD for a resize not cached yet reports a lost source as the GET that would make it
        // does, rather than a 200 for a copy that can no longer be made.
        let pixel = repositories::tree::get_file_by_path(&repo, &commit, "data/pixel.png")?
            .expect("the image should be in the commit")
            .hash()
            .to_string();
        repo.version_store().delete_version(&pixel).await?;
        let uri = file_uri("data/pixel.png?width=2");
        let (status, _, body) = call_file_route(&sync_dir, Method::HEAD, &uri, &[]).await;
        assert_eq!(status, StatusCode::GONE, "HEAD after source loss");
        let body: serde_json::Value =
            serde_json::from_slice(&body).expect("an error response should carry a JSON body");
        assert_eq!(body["error"]["hash"], pixel);

        test::cleanup_repo_and_sync_dir(repo, &sync_dir)?;
        Ok(())
    }

    #[actix_web::test]
    async fn test_controllers_file_put_to_an_empty_repo() -> Result<(), OxenError> {
        liboxen::test::init_test_env();
        let sync_dir = test::get_sync_dir()?;
        let namespace = "Testing-Namespace";
        let repo_name = "Testing-Empty-Repo-Put";
        let repo = test::create_local_repo(&sync_dir, namespace, repo_name)?;

        let app = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .route(
                    "/oxen/{namespace}/{repo_name}/file/{resource:.*}",
                    web::put().to(controllers::file::put),
                ),
        )
        .await;

        let upload_file = repo.path.join("payload.txt");
        util::fs::write_to_path(&upload_file, "payload")?;

        // repo.path is <sync_dir>/<namespace>/<repo_name>, so this resolves into sync_dir.
        let uri = format!("/oxen/{namespace}/{repo_name}/file/branch/../../escaped.txt");
        let req = put_request(
            &sync_dir,
            &uri,
            &upload_file,
            &["file"],
            "text/plain",
            "payload.txt",
            None,
        );
        let put_resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(put_resp.status(), actix_web::http::StatusCode::BAD_REQUEST);
        assert!(!sync_dir.join("escaped.txt").exists());

        let config_path = repo.path.join(".oxen").join("config.toml");
        let config_before = std::fs::read(&config_path)?;
        let mut multipart_form_data_builder = MultiPartFormDataBuilder::new();
        multipart_form_data_builder.with_file(
            repo.path.join("payload.txt"),
            "file",
            "text/plain",
            "payload.txt",
        );
        let (header, body) = multipart_form_data_builder.build();
        let put_req = actix_web::test::TestRequest::put()
            .uri(&format!(
                "/oxen/{namespace}/{repo_name}/file/main/.OXEN/config.toml"
            ))
            .insert_header(header)
            .set_payload(body)
            .to_request();
        let put_resp = actix_web::test::call_service(&app, put_req).await;
        assert_eq!(put_resp.status(), actix_web::http::StatusCode::BAD_REQUEST);
        assert_eq!(
            std::fs::read(&config_path)?,
            config_before,
            "a target inside .oxen leaves the repository's metadata alone"
        );

        // Two first uploads to an empty repo at once both land on the branch, each with the commit
        // message it was sent with.
        let branch_name = "first-upload-branch";
        let uploads = [
            ("hero.md", "# Hero Content", "first upload message"),
            ("notes.md", "# Notes", "second upload message"),
        ];
        let requests = uploads.map(|(name, contents, message)| {
            let upload_file = repo.path.join(name);
            util::fs::write_to_path(&upload_file, contents)?;
            Ok::<_, OxenError>(put_request(
                &sync_dir,
                &format!("/oxen/{namespace}/{repo_name}/file/{branch_name}/{name}"),
                &upload_file,
                &["file"],
                "text/markdown",
                name,
                Some(message),
            ))
        });
        let [hero_req, notes_req] = requests;
        let responses = tokio::join!(
            actix_web::test::call_service(&app, hero_req?),
            actix_web::test::call_service(&app, notes_req?),
        );
        for ((name, _, message), put_resp) in uploads.iter().zip([responses.0, responses.1]) {
            assert_eq!(
                put_resp.status(),
                actix_web::http::StatusCode::OK,
                "the upload of {name} succeeds"
            );
            let put_body = body::to_bytes(put_resp.into_body()).await.unwrap();
            let put_resp: CommitResponse = serde_json::from_slice(&put_body)?;
            assert_eq!(put_resp.commit.message, *message);
        }
        let branch = repositories::branches::get_by_name(&repo, branch_name)?;
        let commit = repositories::commits::get_by_id(&repo, &branch.commit_id)?
            .expect("the branch points at a commit");
        for (name, _, _) in uploads {
            assert!(
                repositories::entries::get_file(&repo, &commit, name)?.is_some(),
                "the branch has {name}"
            );
        }
        assert!(
            repositories::status(&repo).await?.staged_files.is_empty(),
            "nothing either upload staged is left staged"
        );

        test::cleanup_repo_and_sync_dir(repo, &sync_dir)?;
        Ok(())
    }

    fn single_file_upload_parts() -> (TempFileNew, User) {
        (
            TempFileNew {
                path: PathBuf::from("hello.txt"),
                contents: FileContents::Text("Hello".to_string()),
            },
            User {
                name: "Test User".to_string(),
                email: "test@oxen.ai".to_string(),
            },
        )
    }

    #[test]
    fn test_build_files_single_file_rejects_parent_dir_target() {
        let (temp_file, user) = single_file_upload_parts();
        let err = build_files_from_upload_parts(
            Path::new("../../outside.txt"),
            MultipartUploadMode::SingleFile,
            Some(&temp_file),
            &[],
            &user,
        )
        .unwrap_err();

        assert!(matches!(err, OxenHttpError::BadRequest(_)));
    }

    #[test]
    fn test_build_files_single_file_rejects_absolute_target() {
        let (temp_file, user) = single_file_upload_parts();
        let err = build_files_from_upload_parts(
            Path::new("/tmp/outside.txt"),
            MultipartUploadMode::SingleFile,
            Some(&temp_file),
            &[],
            &user,
        )
        .unwrap_err();

        assert!(matches!(err, OxenHttpError::BadRequest(_)));
    }

    #[test]
    fn test_build_files_single_file_collapses_current_dir_target() {
        let (temp_file, user) = single_file_upload_parts();
        let files = build_files_from_upload_parts(
            Path::new("./pages/./home.txt"),
            MultipartUploadMode::SingleFile,
            Some(&temp_file),
            &[],
            &user,
        )
        .unwrap();

        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path, PathBuf::from("pages/home.txt"));
    }
}
