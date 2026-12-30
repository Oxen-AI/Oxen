use crate::errors::OxenHttpError;
use crate::helpers::{
    DerivedFileQuery, derived_file_response, get_repo_async, receive_part_bytes,
    stored_file_response,
};
use crate::params::{app_data, path_param, request_relative_path};
use crate::tasks;

use liboxen::core::repo_locks;
use liboxen::core::v_latest::workspaces::files::{
    CommittedFiles, InspectedVersionFile, VersionFileToStage, add_version_files,
};
use liboxen::error::OxenError;
use liboxen::model::{MerkleHash, Workspace};
use liboxen::repositories;
use liboxen::repositories::workspaces::files::{Copied, IfExists};
use liboxen::storage::VersionStore;
use liboxen::util;
use liboxen::util::hasher::hash_buffer_128bit;
use liboxen::view::workspaces::{CopyRequest, RenameRequest};
use liboxen::view::{
    ErrorFileInfo, FilePathsResponse, FilesNotStagedResponse, StatusMessage,
    StatusMessageDescription,
};

use actix_multipart::Multipart;
use actix_web::web::Bytes;
use actix_web::{HttpRequest, HttpResponse, web};
use futures_util::TryStreamExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::task::{JoinError, JoinSet};
use utoipa;

#[derive(utoipa::ToSchema)]
pub struct FileUpload {
    #[schema(value_type = String, format = Binary)]
    pub file: Vec<u8>,
}

/// Get file from workspace
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/files/{path}",
    description = "Get a file from a workspace. A HEAD gets the same headers with no body, and never makes a resized image or a thumbnail: one not made yet gets no Content-Length.",
    tag = "Workspace Files",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "The UUID of the workspace", example = "580c0587-c157-417b-9118-8686d63d2745"),
        ("path" = String, Path, description = "The path to the file in the workspace", example = "images/train/dog_1.jpg"),
        ("width" = Option<u32>, Query, description = "Width for image resize or video thumbnail, from 1 to 2048 pixels. An image is never scaled past its own size", example = 320),
        ("height" = Option<u32>, Query, description = "Height for image resize or video thumbnail, from 1 to 2048 pixels. An image is never scaled past its own size", example = 240),
        ("timestamp" = Option<f64>, Query, description = "Not yet used: a thumbnail is always taken from the video's first frame", example = 1.0),
        ("thumbnail" = Option<bool>, Query, description = "Set to true to generate a video thumbnail instead of returning the full video", example = true)
    ),
    responses(
        (status = 200, description = "File content returned as a stream. Content-Type varies: matches the file's MIME type for regular files, the format the path's extension names for image resizes, or 'image/jpeg' for video thumbnails",
            body = Vec<u8>,
            headers(
                ("oxen-revision-id" = String, description = "The commit ID of the file version"),
                ("ETag" = String, description = "The stored file's content hash, quoted. Absent on a resized image or a video thumbnail"),
                ("Accept-Ranges" = String, description = "`bytes` for the stored file. Absent on a resized image or a video thumbnail")
            )
        ),
        (status = 206, description = "The one byte range the Range header asked for, from the stored file. A Range with several ranges, or one that does not parse, gets the whole file with a 200. An If-Range that does not name the file's ETag also gets a 200", body = Vec<u8>,
            headers(
                ("Content-Range" = String, description = "The part sent and the file's size, as in `bytes 0-1023/4096`"),
                ("ETag" = String, description = "The stored file's content hash, quoted"),
                ("oxen-revision-id" = String, description = "The commit ID of the file version")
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
        (status = 404, description = "Workspace or file not found, or the file is staged for removal"),
        (status = 410, description = "The server has lost the file's contents"),
        (status = 400, description = "Invalid parameters"),
        (status = 415, description = "The file's image format is not supported for resizing")
    )
)]
pub async fn get(
    req: HttpRequest,
    query: web::Query<DerivedFileQuery>,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?;
    let repo_name = path_param(&req, "repo_name")?;
    let repo = get_repo_async(app_data, namespace, repo_name).await?;
    // This GET writes a resized/thumbnail derived blob on a cache miss (tech-debt ENG-1373); guard
    // the whole handler so a stop-the-world op (migration/prune/fsck) blocks it.
    let _write = repo_locks::begin_write(&repo)?;
    let version_store = repo.version_store();
    let workspace_id = path_param(&req, "workspace_id")?;
    let Some(workspace) = repositories::workspaces::get_async(&repo, workspace_id).await? else {
        return Err(OxenHttpError::NotFound);
    };

    let path_str = path_param(&req, "path")?;
    log::debug!("got workspace file path {:?}", path_str);
    let path = Path::new(path_str);

    let file_node = repositories::workspaces::files::get_file(&workspace, path)
        .await?
        .ok_or_else(|| OxenError::resource_not_found(path_str))?;

    let tmp_dir = workspace.dir();
    if let Some(response) =
        derived_file_response(&req, &version_store, &file_node, path, &query, &tmp_dir).await?
    {
        return Ok(response);
    }

    stored_file_response(&req, version_store.as_ref(), &file_node).await
}

/// Add files to workspace
#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/files/{path}",
    description = "Upload and stage files to a workspace. Accept a multipart with either gzipped or uncompressed file parts, each holding a file of at most 10 MiB. Use the filename from the file part and compute the file hash from the content. Send a larger file through an upload session (`POST /api/repos/{namespace}/{repo_name}/versions/uploads`). Answer an error status when any file does not stage, listing each such file in `err_files`. When a file fails before staging begins, stage none of the request's files.",
    tag = "Workspace Files",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "The UUID of the workspace", example = "580c0587-c157-417b-9118-8686d63d2745"),
        ("path" = String, Path, description = "The target path to upload the file to", example = "data/train")
    ),
    request_body(
        content_type = "multipart/form-data",
        description = "Multipart upload of file. Each file should be sent as a separate file part",
        content = FileUpload,
    ),
    responses(
        (status = 200, description = "Every file staged", body = FilePathsResponse),
        (status = 404, description = "Workspace not found"),
        (status = 400, description = "Invalid gzip data or a file and folder conflict. No files staged", body = FilesNotStagedResponse),
        (status = 413, description = "A file part is larger than 10 MiB"),
        (status = 500, description = "A file failed to store or stage. `paths` lists the files that staged", body = FilesNotStagedResponse)
    )
)]
pub async fn add(req: HttpRequest, payload: Multipart) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;
    let directory = path_param(&req, "path")?.to_string();

    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    let committed = CommittedFiles::load(&workspace).await?;
    let ReceivedParts {
        files,
        refused,
        failed,
    } = save_parts(payload, &workspace, &committed, &directory).await?;
    let (paths, failed, refused) = if failed.is_empty() {
        add_version_files(&workspace, committed, files, refused).await?
    } else {
        (vec![], failed, refused)
    };
    // A 400 guarantees the workspace is unchanged. A 500 can leave a partial batch.
    if !failed.is_empty() || !refused.is_empty() {
        let (mut response, status) = if failed.is_empty() {
            (HttpResponse::BadRequest(), StatusMessage::bad_request())
        } else {
            (
                HttpResponse::InternalServerError(),
                StatusMessage::internal_server_error(),
            )
        };
        return Ok(response.json(FilesNotStagedResponse {
            status,
            paths,
            err_files: failed.into_iter().chain(refused).collect(),
        }));
    }

    Ok(HttpResponse::Ok().json(FilePathsResponse {
        status: StatusMessage::resource_created(),
        paths,
    }))
}

/// Stage files for removal
#[utoipa::path(
    delete,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/files",
    description = "Stage files for removal from the repository. Accepts both files and directories.",
    tag = "Workspace Files",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "The UUID of the workspace", example = "580c0587-c157-417b-9118-8686d63d2745")
    ),
    request_body(
        content = Vec<String>,
        description = "List of paths to stage for removal",
        example = json!(["images/train/dog_1.jpg", "annotations/incorrect.xml"])
    ),
    responses(
        (status = 200, description = "Files successfully removed", body = FilePathsResponse),
        (status = 206, description = "Some files could not be found/removed (returns paths of files not found)", body = FilePathsResponse),
        (status = 404, description = "Workspace not found")
    )
)]
pub async fn rm_files(
    req: HttpRequest,
    payload: web::Json<Vec<PathBuf>>,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;

    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    let paths_to_remove: Vec<PathBuf> = payload.into_inner();

    let err_files = repositories::workspaces::files::rm(&workspace, &paths_to_remove).await?;
    log::debug!("rm ✅ success! staged files {paths_to_remove:?} as removed");
    log::debug!("err_files: {err_files:?}");

    if err_files.is_empty() {
        Ok(HttpResponse::Ok().json(FilePathsResponse {
            status: StatusMessage::resource_deleted(),
            paths: paths_to_remove,
        }))
    } else {
        let error_paths: Vec<PathBuf> = err_files
            .into_iter()
            .filter_map(|err_info| err_info.path)
            .collect();

        // Return a partial content response with all the paths
        Ok(HttpResponse::PartialContent().json(FilePathsResponse {
            status: StatusMessage::resource_not_found(),
            paths: error_paths,
        }))
    }
}

pub async fn validate(req: HttpRequest, _body: String) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?;
    let repo_name = path_param(&req, "repo_name")?;
    let workspace_id = path_param(&req, "workspace_id")?;
    let repo = get_repo_async(app_data, namespace, repo_name).await?;

    let Some(_workspace) = repositories::workspaces::get_async(&repo, workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    Ok(HttpResponse::Ok().json(StatusMessage::resource_found()))
}

/// Move or rename a file or directory within the workspace
#[utoipa::path(
    patch,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/files/{path}",
    description = "Move or rename a file or directory within the workspace. A directory moves with everything under it.",
    tag = "Workspace Files",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "The UUID of the workspace", example = "580c0587-c157-417b-9118-8686d63d2745"),
        ("path" = String, Path, description = "The current path to the file or directory to move/rename", example = "images/train/dog_1.jpg")
    ),
    request_body(
        content = RenameRequest,
        description = "The new path for the file",
        example = json!({"new_path": "images/train/renamed_dog_1.jpg"})
    ),
    responses(
        (status = 200, description = "File successfully moved/renamed", body = StatusMessage),
        (status = 400, description = "Invalid request (an empty or out-of-workspace path, or new_path is the source or inside it)"),
        (status = 404, description = "Workspace or file not found"),
        (status = 409, description = "new_path already exists in the commit or something is staged there, a file is at a parent of new_path, or the path is staged for removal (including a directory already moved away)")
    )
)]
pub async fn mv(req: HttpRequest, body: String) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let path = request_relative_path(Path::new(path_param(&req, "path")?), false, "path")?;
    let body: RenameRequest = serde_json::from_str(&body)?;
    let new_path = request_relative_path(Path::new(&body.new_path), false, "new_path")?;
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;

    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    repositories::workspaces::files::mv(&workspace, &path, &new_path).await?;

    Ok(HttpResponse::Ok().json(StatusMessage::resource_updated()))
}

/// Copy a file to a new path within the workspace
#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/copy/{path}",
    description = "Stage a copy of a file at a new path: what the workspace stages for the file, with any data frame edits, or else the file in the workspace's base commit. The copy shares the source's content, so nothing is uploaded. A copy with a different extension gets the type and metadata an upload of the same bytes to the new path would.",
    tag = "Workspace Files",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "The UUID of the workspace", example = "580c0587-c157-417b-9118-8686d63d2745"),
        ("path" = String, Path, description = "The path of the file to copy", example = "annotations/train.csv")
    ),
    request_body(
        content = CopyRequest,
        description = "The path for the copy, and whether it replaces a file already there",
        example = json!({"new_path": "annotations/train_results.csv", "overwrite": false})
    ),
    responses(
        (status = 200, description = "Copy staged: resource_created when no file was at new_path, resource_updated when the copy replaced one", body = StatusMessage),
        (status = 400, description = "Invalid request (an empty or out-of-workspace path, or the path is a directory)"),
        (status = 404, description = "Workspace or file not found"),
        (status = 409, description = "A file is at new_path and overwrite is false, a directory is at new_path, new_path is the source, a file is at a parent of new_path, or the source is staged for removal")
    )
)]
pub async fn copy(req: HttpRequest, body: String) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let path = request_relative_path(Path::new(path_param(&req, "path")?), false, "path")?;
    let body: CopyRequest = serde_json::from_str(&body)?;
    let new_path = request_relative_path(Path::new(&body.new_path), false, "new_path")?;
    let if_exists = if body.overwrite {
        IfExists::Replace
    } else {
        IfExists::Refuse
    };
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;

    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    let copied =
        repositories::workspaces::files::copy(&workspace, &path, &new_path, if_exists).await?;

    Ok(HttpResponse::Ok().json(match copied {
        Copied::Added => StatusMessage::resource_created(),
        Copied::Replaced => StatusMessage::resource_updated(),
    }))
}

/// The file parts of a multipart upload, split by whether each is ready to stage.
struct ReceivedParts {
    /// The files to stage, in the order their parts arrived.
    files: Vec<VersionFileToStage>,
    /// Parts labeled gzip that are not gzip data.
    refused: Vec<ErrorFileInfo>,
    /// Files that failed to store or to be inspected.
    failed: Vec<ErrorFileInfo>,
}

/// A file received in a multipart upload and prepared for staging.
struct ReceivedFile {
    file: VersionFileToStage,
    /// The part's position among the upload's file parts.
    part_index: usize,
}

/// Receive each file part of `payload` into memory, as [`receive_part_bytes`] does, and store the files
/// in the repository's version store, several at once. A part's filename is its path in `workspace`
/// relative to `directory`, and a part whose content `committed`, the files of `workspace`'s commit,
/// has at that path is neither stored nor inspected, unless the store has lost the commit's copy.
///
/// A part holding a file of more than `stream_segment_size()` bytes fails the whole upload with
/// 413. Every other part comes back in [`ReceivedParts`], and each that is not ready to stage is
/// logged.
async fn save_parts(
    mut payload: Multipart,
    workspace: &Workspace,
    committed: &Arc<CommittedFiles>,
    directory: &str,
) -> Result<ReceivedParts, OxenHttpError> {
    let version_store = workspace.base_repo.version_store();
    let max_in_flight = util::concurrency::default_num_threads() * 4;
    let mut in_flight: JoinSet<Result<ReceivedFile, ErrorFileInfo>> = JoinSet::new();
    let mut stored = vec![];
    let mut refused = vec![];
    let mut part_count = 0;

    while let Some(field) = payload.try_next().await.map_err(actix_web::Error::from)? {
        let Some(content_disposition) = field.content_disposition().cloned() else {
            continue;
        };
        if !matches!(content_disposition.get_name(), Some("file[]" | "file")) {
            continue;
        }
        let Some(filename) = content_disposition.get_filename() else {
            return Err(OxenHttpError::BadRequest(
                "Missing filename in multipart request".into(),
            ));
        };
        // `workspace_staged_path` joins and normalizes both, preserving subdirectories, rejecting
        // absolute paths and `..` traversal from either the untrusted `directory` or the filename,
        // and collapsing an empty or `.` directory to the workspace root. The client reconciles
        // against the same helper.
        let dst_path =
            util::fs::workspace_staged_path(directory, Path::new(filename)).map_err(|e| {
                OxenHttpError::BadRequest(
                    format!(
                        "Invalid staging path (directory {directory:?}, file {filename:?}): {e}"
                    )
                    .into(),
                )
            })?;
        let part_index = part_count;
        part_count += 1;
        let part = receive_part_bytes(field, dst_path.display().to_string()).await?;
        // Gunzipping and hashing are CPU-bound, so they run off the async runtime.
        let decoded = tasks::spawn_blocking_per_item(move || {
            part.into_file().map(|file| {
                file.map(|data| {
                    let hash = MerkleHash::new(hash_buffer_128bit(&data));
                    ReceivedPart { data, hash }
                })
            })
        })
        .await
        .map_err(|e| OxenError::internal_error(format!("decode task panicked: {e}")))??;
        let part = match decoded {
            Ok(part) => part,
            Err(e) => {
                tracing::warn!(
                    oxen.file_path = %dst_path.display(),
                    exception.message = %e,
                    "Refused an uploaded file part that is not gzip data"
                );
                refused.push(ErrorFileInfo {
                    hash: String::new(),
                    path: Some(dst_path),
                    error: e.to_string(),
                });
                continue;
            }
        };

        // Bound the stores in flight before dispatching the next one.
        while in_flight.len() >= max_in_flight {
            if let Some(result) = in_flight.join_next().await {
                stored.push(store_task_result(result)?);
            }
        }

        let (version_store, committed) = (Arc::clone(&version_store), Arc::clone(committed));
        in_flight.spawn(tasks::inherit_hub(async move {
            let hash = part.hash;
            let stored = |dst_path| store_and_inspect(version_store, part, dst_path);
            match VersionFileToStage::prepare(&committed, dst_path.clone(), hash, stored).await {
                Ok(file) => Ok(ReceivedFile { file, part_index }),
                Err(e) => {
                    tracing::error!(
                        oxen.file_path = %dst_path.display(),
                        oxen.file_hash = %hash,
                        exception.message = %e,
                        "Failed to store an uploaded file"
                    );
                    Err(ErrorFileInfo {
                        hash: hash.to_string(),
                        path: Some(dst_path),
                        error: "Failed to store the file".to_string(),
                    })
                }
            }
        }));
    }

    while let Some(result) = in_flight.join_next().await {
        stored.push(store_task_result(result)?);
    }

    let mut received = vec![];
    let mut failed = vec![];
    for result in stored {
        match result {
            Ok(file) => received.push(file),
            Err(err) => failed.push(err),
        }
    }
    // Stores finish in any order, and staging in arrival order keeps the last of two parts with
    // one path.
    received.sort_by_key(|received| received.part_index);

    Ok(ReceivedParts {
        files: received.into_iter().map(|received| received.file).collect(),
        refused,
        failed,
    })
}

/// A file part's bytes, after any gunzipping, and their hash.
struct ReceivedPart {
    data: Bytes,
    hash: MerkleHash,
}

/// Store `part` in `version_store`, and inspect it to stage at `dst_path`.
async fn store_and_inspect(
    version_store: Arc<dyn VersionStore>,
    part: ReceivedPart,
    dst_path: PathBuf,
) -> Result<InspectedVersionFile, OxenError> {
    let ReceivedPart { data, hash } = part;
    let inspected = tasks::spawn_blocking_per_item({
        let data = data.clone();
        move || InspectedVersionFile::from_bytes(dst_path, hash, data)
    });
    let hash_str = hash.to_string();
    let stored = version_store.store_version(&hash_str, data);
    // Waits for the inspection even when the store fails, since it keeps the part in memory until
    // it ends.
    let (stored, file) = tokio::join!(stored, inspected);
    stored?;
    file?
}

/// A finished store task's file, or the error for a file it failed to store. A task that panicked
/// fails the whole upload with a 500.
fn store_task_result(
    result: Result<Result<ReceivedFile, ErrorFileInfo>, JoinError>,
) -> Result<Result<ReceivedFile, ErrorFileInfo>, OxenHttpError> {
    result
        .map_err(|e| OxenError::internal_error(format!("version store task panicked: {e}")).into())
}

#[cfg(test)]
mod tests {
    use crate::app_data::OxenAppData;
    use crate::controllers;
    use crate::services;
    use crate::test;
    use actix_web::http::{Method, StatusCode, header};
    use actix_web::test::{TestRequest, call_service, read_body, read_body_json};
    use actix_web::{App, web};
    use liboxen::constants::stream_segment_size;
    use liboxen::core::staged::get_staged_db_manager;
    use liboxen::error::OxenError;
    use liboxen::model::StagedEntryStatus;
    use liboxen::model::merkle_tree::node::EMerkleTreeNode;
    use liboxen::model::metadata::generic_metadata::GenericMetadata;
    use liboxen::repositories;
    use liboxen::repositories::workspaces;
    use liboxen::util;
    use liboxen::util::fs::write_to_path;
    use liboxen::view::versions::{
        BeginVersionUploadRequest, CompleteVersionUploadRequest, CompletedFileUpload,
        VersionUploadPartResponse, VersionUploadResponse, VersionUploadStart, WorkspaceDestination,
    };
    use liboxen::view::workspaces::RenameRequest;
    use liboxen::view::{FilePathsResponse, FilesNotStagedResponse, StatusMessageDescription};
    use serde_json::json;
    use std::path::{Path, PathBuf};

    use crate::test::gzip;
    use actix_multipart::test::create_form_data_payload_and_headers;
    use actix_web::web::Bytes;
    use flate2::Compression;
    use mime;

    #[actix_web::test]
    async fn test_controllers_workspace_files() -> Result<(), OxenError> {
        liboxen::test::init_test_env();
        let sync_dir = test::get_sync_dir()?;
        let namespace = "Testing-Namespace";
        let repo_name = "Testing-Name";
        let repo = test::create_local_repo(&sync_dir, namespace, repo_name)?;

        let hello_file = repo.path.join("hello.txt");
        util::fs::write_to_path(&hello_file, "Hello")?;
        util::fs::write_to_path(repo.path.join("exports.csv/a.txt"), "A")?;
        util::fs::write_to_path(repo.path.join("exports.csv/b.csv"), "x,y\n1,2\n")?;
        let rows = "id,label\n1,a\n2,b\n";
        write_to_path(repo.path.join("tables").join("rows.csv"), rows)?;
        write_to_path(
            repo.path.join("frames/frame.json"),
            r#"[{"id":1},{"id":2}]"#,
        )?;
        write_to_path(repo.path.join("frames/rows.csv"), rows)?;
        write_to_path(repo.path.join("notes/note.txt"), "a note")?;
        // JPEG data under a PNG name, which is resized to a PNG.
        image::RgbImage::new(1, 1)
            .save_with_format(repo.path.join("jpeg-named.png"), image::ImageFormat::Jpeg)?;
        repositories::add(&repo, &repo.path).await?;
        let commit = repositories::commit(&repo, "First commit")?;

        let workspace_id = uuid::Uuid::new_v4().to_string();
        repositories::workspaces::create(&repo, &commit, &workspace_id, true)?;

        let files_route = "/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files/{path:.*}";
        let app = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .route(files_route, web::get().to(controllers::workspaces::files::get))
                .route(files_route, web::post().to(controllers::workspaces::files::add))
                .route(files_route, web::patch().to(controllers::workspaces::files::mv))
                .route(
                    "/oxen/{namespace}/{repo_name}/versions/uploads",
                    web::post().to(controllers::versions::uploads::begin),
                )
                .route(
                    "/oxen/{namespace}/{repo_name}/versions/uploads/{upload_id}/parts/{part_number}",
                    web::put().to(controllers::versions::uploads::upload_part),
                )
                .route(
                    "/oxen/{namespace}/{repo_name}/versions/{version_id}/create",
                    web::post().to(controllers::versions::chunks::create),
                )
                .route(
                    "/oxen/{namespace}/{repo_name}/versions/{version_id}/chunks",
                    web::put().to(controllers::versions::chunks::upload),
                )
                .route(
                    "/oxen/{namespace}/{repo_name}/versions/{version_id}/complete",
                    web::post().to(controllers::versions::chunks::complete),
                ),
        )
        .await;

        // Request a file that does not exist in the workspace or the base repo
        let file_path = "this_file_does_not_exist.txt";
        let uri =
            format!("/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files/{file_path}");

        let req = actix_web::test::TestRequest::get().uri(&uri).to_request();

        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::NOT_FOUND);

        let uri =
            format!("/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files/hello.txt");

        let req = actix_web::test::TestRequest::get().uri(&uri).to_request();
        let resp = actix_web::test::call_service(&app, req).await;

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

        // A workspace file serves byte ranges as a committed one does.
        let req = actix_web::test::TestRequest::get()
            .uri(&uri)
            .insert_header((header::RANGE, "bytes=1-3"))
            .to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes 1-3/5"
        );
        assert_eq!(
            actix_http::body::to_bytes(resp.into_body()).await.unwrap(),
            "ell"
        );

        // Through the routes the server registers, a HEAD answers with GET's headers and no body.
        let routed = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .service(
                    web::scope("/oxen/{namespace}/{repo_name}").service(services::workspace()),
                ),
        )
        .await;
        let head = |uri: &str| {
            TestRequest::default()
                .method(Method::HEAD)
                .uri(uri)
                .to_request()
        };
        let resp = call_service(&routed, head(&uri)).await;
        assert_eq!(resp.status(), StatusCode::OK, "HEAD of a workspace file");
        assert_eq!(resp.headers().get(header::CONTENT_LENGTH).unwrap(), "5");
        assert!(
            resp.headers().contains_key(header::ETAG),
            "HEAD sends the ETag"
        );
        assert!(read_body(resp).await.is_empty(), "HEAD sends no body");

        // A resized image's Content-Type is the format it was encoded in, not the source's. A
        // HEAD before the resize sends that type with no length, and makes nothing, and one after
        // sends the cached copy's length.
        let uri = format!(
            "/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files/jpeg-named.png?width=1"
        );
        let resp = call_service(&routed, head(&uri)).await;
        assert_eq!(resp.status(), StatusCode::OK, "HEAD before a resize");
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "image/png"
        );
        assert!(!resp.headers().contains_key(header::CONTENT_LENGTH));
        assert!(read_body(resp).await.is_empty(), "HEAD sends no body");
        let hash = repositories::tree::get_file_by_path(&repo, &commit, "jpeg-named.png")?
            .expect("the image should be in the commit")
            .hash()
            .to_string();
        let cached = repo
            .version_store()
            .get_version_derived_size(&hash, "1x.png")
            .await;
        assert!(
            matches!(cached, Err(OxenError::VersionStoreBlobMissing { .. })),
            "a HEAD makes no resized copy: {cached:?}"
        );
        let req = actix_web::test::TestRequest::get().uri(&uri).to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let content_type = resp.headers().get(header::CONTENT_TYPE).cloned();
        let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        assert_eq!(
            content_type.expect("a resized image should send its content type"),
            image::guess_format(&bytes)
                .expect("a resized image should be in a known format")
                .to_mime_type()
        );
        let cached = repo
            .version_store()
            .get_version_derived_size(&hash, "1x.png")
            .await;
        assert!(
            cached.is_ok(),
            "the GET cached the resized copy: {cached:?}"
        );
        let resp = call_service(&routed, head(&uri)).await;
        assert_eq!(
            resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            bytes.len().to_string().as_str()
        );
        assert!(read_body(resp).await.is_empty(), "HEAD sends no body");

        // Upload a raw (uncompressed) file via multipart; the server hashes the content, stores it
        // in the version store, and stages it. The form-data filename carries the destination path
        // within the target directory ("data").
        let file_content = "uploaded contents";
        let (body, headers) = create_form_data_payload_and_headers(
            "file[]",
            Some("uploaded.txt".to_string()),
            Some(mime::TEXT_PLAIN),
            Bytes::from(file_content),
        );

        let uri = format!("/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files/data");

        let req = actix_web::test::TestRequest::post()
            .uri(&uri)
            .app_data(OxenAppData::new(sync_dir.to_path_buf()));
        let req = headers
            .into_iter()
            .fold(req, |req, hdr| req.insert_header(hdr))
            .set_payload(body)
            .to_request();

        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);

        let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        let response: FilePathsResponse = serde_json::from_slice(&bytes)?;
        assert_eq!(response.status.status, "success");
        assert!(
            response
                .paths
                .iter()
                .any(|p| p.file_name().and_then(|f| f.to_str()) == Some("uploaded.txt")),
            "expected a staged path ending in uploaded.txt, got {:?}",
            response.paths
        );

        // The server computed the content hash and stored the blob in the version store.
        let file_hash = util::hasher::hash_buffer(file_content.as_bytes());
        let stored = repo.version_store().get_version(&file_hash).await?;
        assert_eq!(stored, file_content.as_bytes());

        let req = actix_web::test::TestRequest::get().uri(&uri).to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            actix_web::http::StatusCode::BAD_REQUEST,
            "a GET of the directory the upload staged is refused as not a file"
        );

        // A filename's subdirectory stays under the target directory, an empty target directory
        // (the URI the client builds for the root) stages at the workspace root, and a filename
        // that leaves the target directory is refused.
        let root_uri = format!("/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files/");
        for (target, filename, status, staged) in [
            (
                &uri,
                "nested/dog.txt",
                StatusCode::OK,
                Some("data/nested/dog.txt"),
            ),
            (&root_uri, "root.txt", StatusCode::OK, Some("root.txt")),
            (&uri, "../escape.txt", StatusCode::BAD_REQUEST, None),
        ] {
            let (body, headers) = create_form_data_payload_and_headers(
                "file[]",
                Some(filename.to_string()),
                Some(mime::TEXT_PLAIN),
                Bytes::from(filename),
            );
            let req = headers
                .into_iter()
                .fold(TestRequest::post().uri(target), |req, hdr| {
                    req.insert_header(hdr)
                })
                .set_payload(body)
                .to_request();
            let resp = call_service(&app, req).await;
            assert_eq!(resp.status(), status, "{filename}");
            if let Some(staged) = staged {
                let response: FilePathsResponse = serde_json::from_slice(&read_body(resp).await)?;
                assert_eq!(
                    response.paths,
                    vec![PathBuf::from(staged)],
                    "{filename} stages at {staged}"
                );
            }
        }

        // A CSV within `stream_segment_size()` is staged with the rows it holds, while a part over
        // it is refused with 413 and stages nothing, and so is a gzipped part longer than gzip can
        // make a file of that size, or a small one that unzips past it, as a gzip bomb does. A file
        // uploaded again with the content its commit has is not staged, even after a change to it
        // was, and leaves no directory staged. When the store has lost the committed copy, the
        // upload stores it again.
        let rows_hash = util::hasher::hash_buffer(rows.as_bytes());
        repo.version_store().delete_version(&rows_hash).await?;
        let gzip_type: mime::Mime = "application/gzip".parse().expect("a valid MIME type");
        let packed = gzip(
            &vec![7; (stream_segment_size() + crate::helpers::GZIP_GROWTH_ALLOWANCE) as usize],
            Compression::none(),
        )?;
        let too_big = vec![b'x'; stream_segment_size() as usize + 1];
        let unzipped_bomb = vec![0; stream_segment_size() as usize + 1];
        let bomb = gzip(&unzipped_bomb, Compression::default())?;
        let tables_uri =
            format!("/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files/tables");
        for (target, name, content_type, content, status) in [
            (
                &uri,
                "small.csv",
                mime::TEXT_CSV,
                Bytes::from("id,label\n3,c\n4,d\n"),
                StatusCode::OK,
            ),
            (
                &uri,
                "big.csv",
                mime::TEXT_CSV,
                Bytes::from(too_big),
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            (
                &uri,
                "packed.bin",
                gzip_type.clone(),
                Bytes::from(packed),
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            (
                &uri,
                "bomb.bin",
                gzip_type,
                Bytes::from(bomb),
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            (
                &tables_uri,
                "rows.csv",
                mime::TEXT_CSV,
                Bytes::from("id,label\n1,a\n"),
                StatusCode::OK,
            ),
            (
                &tables_uri,
                "rows.csv",
                mime::TEXT_CSV,
                Bytes::from(rows),
                StatusCode::OK,
            ),
        ] {
            let (body, headers) = create_form_data_payload_and_headers(
                "file[]",
                Some(name.to_string()),
                Some(content_type),
                content,
            );
            let req = headers
                .into_iter()
                .fold(TestRequest::post().uri(target), |req, hdr| {
                    req.insert_header(hdr)
                })
                .set_payload(body)
                .to_request();
            let resp = call_service(&app, req).await;
            assert_eq!(resp.status(), status, "{name}");
            if status == StatusCode::PAYLOAD_TOO_LARGE {
                let refusal: StatusMessageDescription =
                    serde_json::from_slice(&read_body(resp).await)?;
                assert!(
                    refusal.status_description.contains("upload session"),
                    "{name}'s refusal points to upload sessions: {}",
                    refusal.status_description
                );
            }
        }
        let workspace = workspaces::get(&repo, &workspace_id)?
            .ok_or_else(|| OxenError::WorkspaceNotFound(workspace_id.clone().into()))?;
        let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
        let staged = staged_db_manager
            .read_from_staged_db("data/small.csv")?
            .expect("small.csv is staged");
        let EMerkleTreeNode::File(file_node) = staged.node.node else {
            panic!("small.csv is staged as a file");
        };
        let Some(GenericMetadata::MetadataTabular(metadata)) = file_node.metadata() else {
            panic!(
                "small.csv is staged with tabular metadata: {:?}",
                file_node.metadata()
            );
        };
        assert_eq!(
            (metadata.tabular.width, metadata.tabular.height),
            (2, 2),
            "small.csv is staged with its columns and rows"
        );
        assert!(
            !repo
                .version_store()
                .version_exists(&util::hasher::hash_buffer(&unzipped_bomb))
                .await?,
            "a gzip bomb's contents are not stored"
        );
        for path in ["data/big.csv", "data/packed.bin", "data/bomb.bin"] {
            assert!(
                staged_db_manager.read_from_staged_db(path)?.is_none(),
                "{path} is not staged once its part is refused"
            );
        }
        for path in ["tables/rows.csv", "tables"] {
            assert!(
                staged_db_manager.read_from_staged_db(path)?.is_none(),
                "{path} is not staged once rows.csv is uploaded again with its committed content"
            );
        }
        assert!(
            repo.version_store().version_exists(&rows_hash).await?,
            "rows.csv uploaded with its committed content restores the copy the store lost"
        );
        drop(staged_db_manager);
        let uploads_workspace = workspace;

        // A version upload's parts may arrive out of order, and the part that completes the file
        // stages it in the workspace.
        let data: Vec<u8> = (0..stream_segment_size() + 10)
            .map(|i| (i % 251) as u8)
            .collect();
        let hash = util::hasher::hash_buffer(&data);
        let uploads = format!("/oxen/{namespace}/{repo_name}/versions/uploads");
        let staged = || -> Result<_, OxenError> {
            let files = workspaces::status::status(&uploads_workspace)?.staged_files;
            Ok(serde_json::to_value(files)?)
        };
        let before = staged()?;
        let collision = BeginVersionUploadRequest {
            hash: util::hasher::hash_buffer(b"collision"),
            size: 9,
            destination: Some(WorkspaceDestination {
                workspace_id: workspace_id.clone(),
                path: r"hello.txt\child".into(),
            }),
        };
        let begin = || TestRequest::post().uri(&uploads).set_json(&collision);
        let resp = call_service(&app, begin().to_request()).await;
        let begun: VersionUploadResponse = read_body_json(resp).await;
        let VersionUploadStart::AwaitingParts { upload_id, .. } = begun.file else {
            panic!("the file has not been uploaded yet");
        };
        let part = TestRequest::put()
            .uri(&format!("{uploads}/{upload_id}/parts/1"))
            .set_payload("collision")
            .to_request();
        for req in [part, begin().to_request()] {
            let resp = call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT);
            let body: serde_json::Value = read_body_json(resp).await;
            assert_eq!(body["error"]["type"], "file_folder_conflict");
            assert_eq!(
                body["error"]["detail"],
                "hello.txt would be both a file and a folder. Choose another destination."
            );
            assert_eq!(staged()?, before);
        }

        let req = TestRequest::post()
            .uri(&uploads)
            .set_json(BeginVersionUploadRequest {
                hash: hash.clone(),
                size: data.len() as u64,
                destination: Some(WorkspaceDestination {
                    workspace_id: workspace_id.clone(),
                    path: "data/big.bin".into(),
                }),
            })
            .to_request();
        let resp = call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let begun: VersionUploadResponse = serde_json::from_slice(&read_body(resp).await)?;
        let VersionUploadStart::AwaitingParts {
            upload_id,
            part_size,
            num_parts,
            part_window,
        } = begun.file
        else {
            panic!("the store does not have the file yet: {:?}", begun.file);
        };
        assert_eq!(num_parts, 2);
        assert!(
            part_window >= num_parts,
            "the window covers every part of a two-part file: {part_window}"
        );

        let part_size = part_size as usize;
        let parts_uri = |n: u64| format!("{uploads}/{upload_id}/parts/{n}");
        let mut completed = Vec::new();
        for (part_number, part) in [(2, &data[part_size..]), (1, &data[..part_size])] {
            let req = TestRequest::put()
                .uri(&parts_uri(part_number))
                .set_payload(part.to_vec())
                .to_request();
            let resp = call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::OK, "part {part_number}");
            let stored: VersionUploadPartResponse = serde_json::from_slice(&read_body(resp).await)?;
            completed.push(stored.completed);
        }
        assert_eq!(
            completed,
            [false, true],
            "only the part that fills the file completes it"
        );
        assert_eq!(repo.version_store().get_version(&hash).await?, data);
        let workspace = repositories::workspaces::get(&repo, &workspace_id)?
            .ok_or_else(|| OxenError::WorkspaceNotFound(workspace_id.clone().into()))?;
        let status = repositories::workspaces::status::status(&workspace)?;
        drop(workspace);
        assert!(
            status.staged_files.contains_key(Path::new("data/big.bin")),
            "the completed upload is staged at the requested path: {:?}",
            status.staged_files.keys()
        );

        let req = TestRequest::put()
            .uri(&parts_uri(1))
            .set_payload(data[..part_size].to_vec())
            .to_request();
        let resp = call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "a completed upload takes no more parts"
        );

        // Beginning the upload again, as a client that lost the last part's response does, stages
        // the stored file with no parts to send.
        let req = TestRequest::post()
            .uri(&uploads)
            .set_json(BeginVersionUploadRequest {
                hash: hash.clone(),
                size: data.len() as u64,
                destination: Some(WorkspaceDestination {
                    workspace_id: workspace_id.clone(),
                    path: "data/again.bin".into(),
                }),
            })
            .to_request();
        let resp = call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let again: VersionUploadResponse = serde_json::from_slice(&read_body(resp).await)?;
        assert!(
            matches!(again.file, VersionUploadStart::AlreadyStored),
            "a stored file needs no parts: {:?}",
            again.file
        );
        // Beginning an upload of a committed file at its committed path stages nothing.
        let req = TestRequest::post()
            .uri(&uploads)
            .set_json(BeginVersionUploadRequest {
                hash: rows_hash.clone(),
                size: rows.len() as u64,
                destination: Some(WorkspaceDestination {
                    workspace_id: workspace_id.clone(),
                    path: "tables/rows.csv".into(),
                }),
            })
            .to_request();
        assert_eq!(call_service(&app, req).await.status(), StatusCode::OK);
        let workspace = repositories::workspaces::get(&repo, &workspace_id)?
            .ok_or_else(|| OxenError::WorkspaceNotFound(workspace_id.clone().into()))?;
        let status = repositories::workspaces::status::status(&workspace)?;
        drop(workspace);
        assert!(
            status
                .staged_files
                .contains_key(Path::new("data/again.bin")),
            "a stored file is staged at the destination it is begun with: {:?}",
            status.staged_files.keys()
        );
        assert!(
            !status
                .staged_files
                .contains_key(Path::new("tables/rows.csv")),
            "a committed file begun at its committed path is not staged: {:?}",
            status.staged_files.keys()
        );

        // A released client uploads in chunks, which `complete` assembles and stages.
        let chunked: Vec<u8> = (0..stream_segment_size() + 10)
            .map(|i| (i % 241) as u8)
            .collect();
        let chunked_hash = util::hasher::hash_buffer(&chunked);
        let version = format!("/oxen/{namespace}/{repo_name}/versions/{chunked_hash}");
        let req = TestRequest::post()
            .uri(&format!("{version}/create"))
            .set_payload("{}")
            .to_request();
        assert_eq!(call_service(&app, req).await.status(), StatusCode::OK);
        let half = chunked.len() / 2;
        for (offset, chunk) in [(half, &chunked[half..]), (0, &chunked[..half])] {
            let req = TestRequest::put()
                .uri(&format!("{version}/chunks?offset={offset}"))
                .set_payload(chunk.to_vec())
                .to_request();
            assert_eq!(call_service(&app, req).await.status(), StatusCode::OK);
        }
        let req = TestRequest::post()
            .uri(&format!("{version}/complete"))
            .set_json(CompleteVersionUploadRequest {
                files: vec![CompletedFileUpload {
                    hash: chunked_hash.clone(),
                    file_name: "chunked.bin".to_string(),
                    dst_dir: Some("data".into()),
                    num_chunks: Some(2),
                    upload_results: None,
                }],
                workspace_id: Some(workspace_id.clone()),
            })
            .to_request();
        assert_eq!(call_service(&app, req).await.status(), StatusCode::OK);
        assert_eq!(
            repo.version_store().get_version(&chunked_hash).await?,
            chunked,
            "`complete` stores the chunks as one file"
        );
        let workspace = repositories::workspaces::get(&repo, &workspace_id)?
            .ok_or_else(|| OxenError::WorkspaceNotFound(workspace_id.clone().into()))?;
        let status = repositories::workspaces::status::status(&workspace)?;
        drop(workspace);
        assert!(
            status
                .staged_files
                .contains_key(Path::new("data/chunked.bin")),
            "`complete` stages the file at its destination: {:?}",
            status.staged_files.keys()
        );

        // A part labeled gzip that is not gzip data fails the whole upload with 400 and stages none
        // of its files. Without that part, two valid gzipped parts for one path check that the
        // later one is staged. A committed file uploaded with new content and then with its
        // committed content leaves its directory staged for a later file in it.
        let after = gzip(b"after the corrupt part", Compression::default())?;
        let later = gzip(b"later for the same path", Compression::default())?;
        let changed_rows = gzip(b"id,label\n9,z\n", Compression::default())?;
        let committed_rows = gzip(rows.as_bytes(), Compression::default())?;
        let more = gzip(b"more", Compression::default())?;
        // An uncompressed gzip of `stream_segment_size()` bytes arrives longer than that, within
        // the growth gzip is allowed.
        let large: Vec<u8> = (0..stream_segment_size())
            .map(|i| (i % 251) as u8)
            .collect();
        let large_gzipped = gzip(&large, Compression::none())?;
        let boundary = "test-gzip-boundary";
        let gzip_body = |parts: &[(&str, &[u8])]| {
            let mut body: Vec<u8> = Vec::new();
            for (filename, part) in parts {
                body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
                body.extend_from_slice(
                    format!(
                        "Content-Disposition: form-data; name=\"file[]\"; filename=\"{filename}\"\r\n"
                    )
                    .as_bytes(),
                );
                body.extend_from_slice(b"Content-Type: application/gzip\r\n\r\n");
                body.extend_from_slice(part);
                body.extend_from_slice(b"\r\n");
            }
            body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
            body
        };
        let valid_parts: [(&str, &[u8]); 6] = [
            ("data/after.txt", &after),
            ("data/after.txt", &later),
            ("data/large.bin", &large_gzipped),
            ("tables/rows.csv", &changed_rows),
            ("tables/rows.csv", &committed_rows),
            ("tables/more.txt", &more),
        ];
        let with_corrupt: Vec<(&str, &[u8])> = [("data/corrupt.bin", b"not gzip data".as_slice())]
            .into_iter()
            .chain(valid_parts)
            .collect();
        let gzip_request = |body: Vec<u8>| {
            TestRequest::post()
                .uri(&root_uri)
                .insert_header((
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                ))
                .set_payload(body)
                .to_request()
        };

        let workspace = &uploads_workspace;
        workspaces::files::rm(workspace, &["jpeg-named.png".into()]).await?;
        assert!(workspaces::files::unstage(workspace, Path::new("data/nested")).await?);
        let before = staged()?;
        assert_eq!(before["jpeg-named.png"]["status"], "Removed");
        let conflicts = [
            ("notes", "notes"),
            ("root.txt/child", "root.txt"),
            ("hello.txt/child", "hello.txt"),
            ("data/nested", "data/nested"),
            ("jpeg-named.png/c", "jpeg-named.png"),
            ("new/child", "new"),
        ];
        let mut batch = vec![("ok", more.as_slice())];
        batch.extend(conflicts.map(|(path, _)| (path, more.as_slice())));
        batch.push(("new", &more));
        for malformed in [false, true] {
            if malformed {
                batch.insert(0, with_corrupt[0]);
            }
            let resp = call_service(&app, gzip_request(gzip_body(&batch))).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
            let refused: FilesNotStagedResponse = read_body_json(resp).await;
            assert!(refused.paths.is_empty());
            assert_eq!(staged()?, before);
            let mut errors = refused.err_files.iter();
            if malformed {
                let bad = errors.next().expect("the malformed part is reported first");
                assert_eq!(bad.path.as_deref(), Some(Path::new("data/corrupt.bin")));
                assert!(bad.error.starts_with("Failed to decompress gzipped data:"));
            }
            assert_eq!(errors.len(), conflicts.len());
            for (err, (path, conflict)) in errors.zip(conflicts) {
                assert_eq!(err.path.as_deref(), Some(Path::new(path)));
                let expected = format!("{conflict} would be both a file and a folder.");
                assert_eq!(err.error, expected, "{path}");
            }
        }

        // On Windows the backslash already separates folders, so the name is refused before staging.
        #[cfg(unix)]
        {
            // The header escapes each backslash, so the part names the file a\..\b.
            let parts = [("ok", more.as_slice()), (r"a\\..\\b", &more)];
            let resp = call_service(&app, gzip_request(gzip_body(&parts))).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
            let refused: FilesNotStagedResponse = read_body_json(resp).await;
            assert!(refused.paths.is_empty());
            let [err] = refused.err_files.as_slice() else {
                panic!("{:?}", refused.err_files);
            };
            assert_eq!(err.path.as_deref(), Some(Path::new(r"a\..\b")));
            assert_eq!(
                err.error,
                "a/../b is outside the working tree: it has a `..` component"
            );
            assert_eq!(staged()?, before);
        }

        for (name, conflict) in [("notes", "notes"), (r"hello.txt\child", "hello.txt")] {
            // Refusing one file leaves the file added with it unstaged and unstored too
            let paths = ["beside.txt", name].map(|name| workspace.workspace_repo.path.join(name));
            for path in &paths {
                write_to_path(path, "refused")?;
            }
            let added = workspaces::files::add_many(workspace, paths.to_vec()).await;
            assert!(
                matches!(&added, Err(OxenError::FileFolderConflict(path)) if path.to_string() == conflict),
                "{added:?}"
            );
            assert_eq!(staged()?, before);
            let refused_hash = util::hasher::hash_buffer(b"refused");
            assert!(!repo.version_store().version_exists(&refused_hash).await?);
        }

        let resp = call_service(&app, gzip_request(gzip_body(&with_corrupt))).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let response: FilesNotStagedResponse = serde_json::from_slice(&read_body(resp).await)?;
        assert!(
            response.paths.is_empty(),
            "nothing stages beside a refused part"
        );
        assert_eq!(
            response
                .err_files
                .iter()
                .map(|err| err.path.clone())
                .collect::<Vec<_>>(),
            vec![Some(PathBuf::from("data/corrupt.bin"))],
            "the refusal lists the part that is not gzip data"
        );
        let error = &response.err_files[0].error;
        assert!(
            error.starts_with("Failed to decompress gzipped data:"),
            "{error}"
        );
        assert_eq!(staged()?, before);
        {
            let workspace =
                repositories::workspaces::get(&repo, &workspace_id)?.expect("the workspace exists");
            let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
            assert!(
                staged_db_manager
                    .read_from_staged_db("tables/more.txt")?
                    .is_none(),
                "a file sent beside a refused part is not staged"
            );
        }

        let siblings = [("notes/b.txt", more.as_slice()), ("notes.txt", &more)];
        let resp = call_service(&app, gzip_request(gzip_body(&siblings))).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let files = workspaces::status::status(workspace)?.staged_files;
        for (path, _) in siblings {
            assert_eq!(files[Path::new(path)].status, StagedEntryStatus::Added);
        }
        drop(uploads_workspace);

        let body = gzip_body(&valid_parts);
        let resp = call_service(&app, gzip_request(body.clone())).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let response: FilePathsResponse = serde_json::from_slice(&read_body(resp).await)?;
        assert_eq!(
            response.paths,
            [
                "data/after.txt",
                "data/after.txt",
                "data/large.bin",
                "tables/rows.csv",
                "tables/rows.csv",
                "tables/more.txt",
            ]
            .map(PathBuf::from),
        );
        assert!(
            repo.version_store()
                .version_exists(&util::hasher::hash_buffer(&large))
                .await?,
            "a gzipped part that gzip made longer than the file it holds is stored gunzipped"
        );
        // Scoped so the workspace's handles on the repository close before the cleanup below.
        {
            let workspace =
                repositories::workspaces::get(&repo, &workspace_id)?.expect("the workspace exists");
            let staged_db_manager = get_staged_db_manager(&workspace.workspace_repo)?;
            assert!(
                staged_db_manager.read_from_staged_db("tables")?.is_some(),
                "tables is staged for more.txt after rows.csv is unstaged in the same upload"
            );
            let staged = staged_db_manager
                .read_from_staged_db("data/after.txt")?
                .expect("after.txt is staged");
            let EMerkleTreeNode::File(file_node) = staged.node.node else {
                panic!("after.txt is staged as a file");
            };
            assert_eq!(
                file_node.hash().to_string(),
                util::hasher::hash_buffer(b"later for the same path"),
                "the later of two parts for one path is the one staged"
            );
        }

        // Cut the body one byte into the first part's data, so no part is stored.
        let first_data = body
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("the body has a part header")
            + 4;
        let req = actix_web::test::TestRequest::post()
            .uri(&root_uri)
            .app_data(OxenAppData::new(sync_dir.to_path_buf()))
            .insert_header((
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            ))
            .set_payload(body[..first_data + 1].to_vec())
            .to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::BAD_REQUEST);
        let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        let response: serde_json::Value = serde_json::from_slice(&bytes)?;
        assert_eq!(
            response["error"]["detail"], "Multipart stream is incomplete",
            "a truncated body reports the multipart error's own reason"
        );

        // A directory moves whether it is committed or exists only as staged files, and a data
        // frame moves with its index and leaves its committed source staged for removal. These
        // moves run in a workspace of their own.
        let workspace_id = uuid::Uuid::new_v4().to_string();
        let workspace = repositories::workspaces::create(&repo, &commit, &workspace_id, true)?;
        let fresh = workspace.workspace_repo.path.join("fresh.csv/x.txt");
        util::fs::write_to_path(&fresh, "X")?;
        repositories::workspaces::files::add(&workspace, &fresh).await?;
        let frame = Path::new("frames/frame.json");
        let moved_frame = Path::new("frames/moved.json");
        workspaces::data_frames::index(&repo, &workspace, frame).await?;

        for (path, new_path) in [
            ("exports.csv", "renamed"),
            ("fresh.csv", "fresh_renamed"),
            ("frames/frame.json", "frames/moved.json"),
            ("frames/rows.csv", "frames/moved.csv"),
        ] {
            let uri =
                format!("/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files/{path}");
            let req = TestRequest::patch()
                .uri(&uri)
                .set_json(RenameRequest {
                    new_path: new_path.to_string(),
                })
                .to_request();
            let resp = call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::OK, "moving {path} to {new_path}");
        }

        // A move into itself or under a file is refused, and so is a file move onto a file or
        // directory the commit has.
        for (path, new_path, status, error_type) in [
            (
                "renamed",
                "renamed/inner",
                StatusCode::BAD_REQUEST,
                "move_into_itself",
            ),
            (
                "renamed",
                "fresh_renamed/x.txt/inner",
                StatusCode::CONFLICT,
                "not_a_directory",
            ),
            (
                "hello.txt",
                "tables/rows.csv",
                StatusCode::CONFLICT,
                "destination_exists",
            ),
            (
                "hello.txt",
                "tables",
                StatusCode::CONFLICT,
                "destination_exists",
            ),
        ] {
            let uri =
                format!("/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files/{path}");
            let req = TestRequest::patch()
                .uri(&uri)
                .set_json(RenameRequest {
                    new_path: new_path.to_string(),
                })
                .to_request();
            let resp = call_service(&app, req).await;
            assert_eq!(resp.status(), status, "moving {path} to {new_path}");
            let body: serde_json::Value = read_body_json(resp).await;
            assert_eq!(
                body["error"]["type"], error_type,
                "moving {path} to {new_path} is refused as such: {body}"
            );
        }

        assert!(
            workspaces::data_frames::duckdb_path(&workspace, moved_frame).exists(),
            "the moved data frame keeps its index"
        );
        assert!(!workspaces::data_frames::duckdb_path(&workspace, frame).exists());

        let status = repositories::workspaces::status::status(&workspace)?;
        for (path, expected) in [
            ("renamed/a.txt", StagedEntryStatus::Added),
            ("renamed/b.csv", StagedEntryStatus::Added),
            ("fresh_renamed/x.txt", StagedEntryStatus::Added),
            ("frames/moved.json", StagedEntryStatus::Added),
            ("frames/moved.csv", StagedEntryStatus::Added),
            ("frames/frame.json", StagedEntryStatus::Removed),
            ("frames/rows.csv", StagedEntryStatus::Removed),
        ] {
            assert_eq!(
                status
                    .staged_files
                    .get(Path::new(path))
                    .map(|entry| entry.status.clone()),
                Some(expected.clone()),
                "{path} should be staged as {expected:?}"
            );
        }

        // The listing below also covers a file uploaded over HTTP, which the workspace's directory
        // has no copy of, a data frame edited through its index, and a removed directory.
        let uploaded = "uploaded through the files route";
        let (body, headers) = create_form_data_payload_and_headers(
            "file[]",
            Some("new.txt".to_string()),
            Some(mime::TEXT_PLAIN),
            Bytes::from(uploaded),
        );
        let req = TestRequest::post().uri(&format!(
            "/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files/uploads"
        ));
        let req = headers
            .into_iter()
            .fold(req, |req, hdr| req.insert_header(hdr))
            .set_payload(body)
            .to_request();
        let resp = call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK, "uploading uploads/new.txt");
        let table = Path::new("tables/rows.csv");
        workspaces::data_frames::index(&repo, &workspace, table).await?;
        workspaces::data_frames::rows::add(
            &workspace,
            table,
            json!({"id": 3, "label": "a label longer than the file it is added to"}),
        )
        .await?;
        let req = TestRequest::delete()
            .uri(&format!(
                "/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/files"
            ))
            .set_json(vec![PathBuf::from("notes")])
            .to_request();
        let resp = call_service(&routed, req).await;
        assert_eq!(resp.status(), StatusCode::OK, "removing notes");

        // With `paths_only`, the changes routes answer the same paths, page fields, and totals as
        // without it, and nothing else about the files.
        let changes_uri =
            format!("/oxen/{namespace}/{repo_name}/workspaces/{workspace_id}/changes");
        for (uri, removed) in [
            (changes_uri.clone(), 5),
            (format!("{changes_uri}/frames"), 2),
        ] {
            let mut answers = Vec::new();
            for query in ["", "&paths_only=false", "&paths_only=true"] {
                let req = TestRequest::get()
                    .uri(&format!("{uri}?page=1&page_size=100000{query}"))
                    .to_request();
                let resp = call_service(&routed, req).await;
                assert_eq!(resp.status(), StatusCode::OK, "{uri} {query}");
                let answer: serde_json::Value = read_body_json(resp).await;
                answers.push(answer);
            }
            let [full, paths_only_false, by_path] = &answers[..] else {
                panic!("one answer per query");
            };
            assert_eq!(full, paths_only_false, "entries are the default");
            assert_eq!(full["staged"]["removed_files"]["total_entries"], removed);

            // An entry carries the size and type its staged node records. For a moved file, the
            // removal of its source, and each file of a removed directory, those are the committed
            // file's, though none of these paths has a copy in the workspace. A data frame edited
            // through its index keeps the committed file's until a commit exports the edits.
            // The source is the committed file whose node the entry's is, and the upload has none.
            for (key, path, source) in [
                ("added_files", "renamed/b.csv", Some("exports.csv/b.csv")),
                (
                    "removed_files",
                    "exports.csv/b.csv",
                    Some("exports.csv/b.csv"),
                ),
                ("added_files", "frames/moved.csv", Some("frames/rows.csv")),
                ("removed_files", "frames/rows.csv", Some("frames/rows.csv")),
                ("modified_files", "tables/rows.csv", Some("tables/rows.csv")),
                ("removed_files", "notes/note.txt", Some("notes/note.txt")),
                ("added_files", "uploads/new.txt", None),
            ] {
                // A directory's listing holds only the files under it.
                if uri != changes_uri && !path.starts_with("frames/") {
                    continue;
                }
                let entry = full["staged"][key]["entries"]
                    .as_array()
                    .expect("a list has entries")
                    .iter()
                    .find(|entry| entry["filename"] == path)
                    .unwrap_or_else(|| panic!("{uri} lists {path} in {key}"));
                let expected = match source {
                    Some(source) => {
                        let file = repositories::tree::get_file_by_path(&repo, &commit, source)?
                            .expect("the commit has the file");
                        (
                            json!(file.num_bytes()),
                            json!(file.data_type()),
                            json!(file.mime_type()),
                        )
                    }
                    None => (json!(uploaded.len()), json!("text"), json!("text/plain")),
                };
                assert_eq!(
                    (
                        entry["size"].clone(),
                        entry["data_type"].clone(),
                        entry["mime_type"].clone()
                    ),
                    expected,
                    "{path} is listed with the size and type its staged node records"
                );
                assert_eq!(
                    entry["extension"],
                    json!(Path::new(path).extension().and_then(|ext| ext.to_str())),
                    "{path} is listed with its own extension"
                );
            }

            let list = |key: &str| {
                let list = &full["staged"][key];
                let entries: Vec<_> = list["entries"]
                    .as_array()
                    .expect("a list has entries")
                    .iter()
                    .map(|entry| json!({"filename": entry["filename"]}))
                    .collect();
                json!({
                    "entries": entries,
                    "page_number": list["page_number"],
                    "page_size": list["page_size"],
                    "total_pages": list["total_pages"],
                    "total_entries": list["total_entries"],
                })
            };
            let mut expected = full.clone();
            expected["staged"] = json!({
                "added_files": list("added_files"),
                "modified_files": list("modified_files"),
                "removed_files": list("removed_files"),
            });
            assert_eq!(by_path, &expected, "{uri}");
        }

        drop((app, workspace));
        test::cleanup_repo_and_sync_dir(repo, &sync_dir)?;
        Ok(())
    }
}
