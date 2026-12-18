use crate::errors::OxenHttpError;
use crate::helpers::get_repo_async;
use crate::params::{app_data, path_param};
use crate::tasks;

use liboxen::constants;
use liboxen::core::repo_locks;
use liboxen::error::OxenError;
use liboxen::model::Workspace;
use liboxen::repositories;
use liboxen::view::{
    FilePathsResponse, RemoteStagedStatus, RemoteStagedStatusResponse, StagedPaths,
    StagedPathsResponse, StatusMessage, StatusMessageDescription,
};

use actix_web::{HttpRequest, HttpResponse, web};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use std::path::{Path, PathBuf};

#[derive(Deserialize, Debug, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct StagedChangesQuery {
    /// Page number for pagination (default 1)
    page: Option<usize>,
    /// Number of entries per page (default 100, must be at least 1)
    page_size: Option<usize>,
    /// `true` lists each file by its path alone, and `false` (the default) describes each file.
    /// With `true`, each list keeps its page fields and totals, each entry holds only `filename`,
    /// and `added_dirs` is left out.
    #[serde(default)]
    paths_only: bool,
}

/// A workspace's staged changes: an entry describing each file, or its path alone when the request
/// sets `paths_only`.
// A request makes one of these and serializes it at once, so the variants' sizes don't matter.
#[allow(clippy::large_enum_variant)]
#[derive(Serialize, ToSchema)]
#[serde(untagged)]
pub enum StagedChanges {
    Entries(RemoteStagedStatusResponse),
    Paths(StagedPathsResponse),
}

/// List staged changes in a workspace
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/changes",
    description = "List the staged changes (added, modified, and removed files) in a workspace. The added, modified, and removed lists are each paginated independently, with the same page and page_size applied to each list. Each file is listed with the size and type the workspace staged for it, and a data frame edited through the workspace keeps the size and type it had before the edits until they are committed.",
    tag = "Workspace Files",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "The UUID of the workspace", example = "580c0587-c157-417b-9118-8686d63d2745"),
        StagedChangesQuery
    ),
    responses(
        (status = 200, description = "Staged changes in the workspace", body = StagedChanges),
        (status = 400, description = "Invalid page, page_size, or paths_only"),
        (status = 404, description = "Workspace not found")
    )
)]
pub async fn list_root(
    req: HttpRequest,
    query: web::Query<StagedChangesQuery>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    log::debug!("/changes looking up repo: {namespace}/{repo_name}");

    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let page_num = query.page.unwrap_or(constants::DEFAULT_PAGE_NUM);
    let page_size = query.page_size.unwrap_or(constants::DEFAULT_PAGE_SIZE);
    if page_size == 0 {
        return Err(OxenHttpError::BadRequest(
            "page_size must be at least 1".into(),
        ));
    }

    log::debug!("/changes looking up workspace_id: {workspace_id}");
    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        log::debug!("/changes could not find workspace_id: {workspace_id}");
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };
    staged_status_response(
        workspace,
        Path::new("."),
        page_num,
        page_size,
        query.paths_only,
    )
    .await
}

/// List staged changes under a directory in a workspace
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/changes/{path}",
    description = "List the staged changes (added, modified, and removed files) under a directory in a workspace. The added, modified, and removed lists are each paginated independently, with the same page and page_size applied to each list. Each file is listed with the size and type the workspace staged for it, and a data frame edited through the workspace keeps the size and type it had before the edits until they are committed.",
    tag = "Workspace Files",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "The UUID of the workspace", example = "580c0587-c157-417b-9118-8686d63d2745"),
        ("path" = String, Path, description = "The directory to list staged changes under", example = "images/train"),
        StagedChangesQuery
    ),
    responses(
        (status = 200, description = "Staged changes under the directory", body = StagedChanges),
        (status = 400, description = "Invalid page, page_size, or paths_only"),
        (status = 404, description = "Workspace not found")
    )
)]
pub async fn list(
    req: HttpRequest,
    query: web::Query<StagedChangesQuery>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    log::debug!("/changes looking up repo: {namespace}/{repo_name}");

    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let path = PathBuf::from(path_param(&req, "path")?);
    let page_num = query.page.unwrap_or(constants::DEFAULT_PAGE_NUM);
    let page_size = query.page_size.unwrap_or(constants::DEFAULT_PAGE_SIZE);
    if page_size == 0 {
        return Err(OxenHttpError::BadRequest(
            "page_size must be at least 1".into(),
        ));
    }

    log::debug!("/changes looking up workspace_id: {workspace_id}");
    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        log::debug!("/changes could not find workspace_id: {workspace_id}");
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };
    staged_status_response(workspace, &path, page_num, page_size, query.paths_only).await
}

/// The page of `workspace`'s staged changes under `path`, as the changes endpoints answer it.
async fn staged_status_response(
    workspace: Workspace,
    path: &Path,
    page_num: usize,
    page_size: usize,
    paths_only: bool,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let staged = repositories::workspaces::status::status_from_dir_async(&workspace, path).await?;

    let changes = tasks::spawn_blocking(move || {
        let status = StatusMessage::resource_found();
        if paths_only {
            StagedChanges::Paths(StagedPathsResponse {
                status,
                staged: StagedPaths::from_staged(&staged, page_num, page_size),
            })
        } else {
            StagedChanges::Entries(RemoteStagedStatusResponse {
                status,
                staged: RemoteStagedStatus::from_staged(&staged, page_num, page_size),
            })
        }
    })
    .await
    .map_err(OxenError::from)?;
    Ok(HttpResponse::Ok().json(changes))
}

/// Unstage a file from the workspace
#[utoipa::path(
    delete,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/changes/{path}",
    description = "Unstage a file from workspace staging",
    tag = "Workspace Files",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "The UUID of the workspace", example = "580c0587-c157-417b-9118-8686d63d2745"),
        ("path" = String, Path, description = "The path to the file to delete (unstage)", example = "images/train/dog_1.jpg")
    ),
    responses(
        (status = 200, description = "File marked for deletion", body = StatusMessage),
        (status = 404, description = "Workspace or File not found")
    )
)]
pub async fn unstage(req: HttpRequest) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;
    let path = PathBuf::from(path_param(&req, "path")?);

    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    if repositories::workspaces::files::unstage(&workspace, &path).await? {
        Ok(HttpResponse::Ok().json(StatusMessage::resource_deleted()))
    } else {
        Ok(HttpResponse::NotFound().json(StatusMessage::resource_not_found()))
    }
}

/// Unstage files
#[utoipa::path(
    delete,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/changes",
    description = "Unstage files from a workspace. Accepts both files and directories.",
    tag = "Workspace Files",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "The UUID of the workspace", example = "580c0587-c157-417b-9118-8686d63d2745")
    ),
    request_body(
        content = Vec<String>,
        description = "List of paths to unstage from the workspace staging area",
        example = json!(["images/train/revert_me.jpg", "data/config.json"])
    ),
    responses(
        (status = 200, description = "Files unstaged from staging", body = StatusMessage),
        (status = 206, description = "Some files could not be unstaged (returns paths of files not found)", body = FilePathsResponse),
        (status = 404, description = "Workspace not found")
    )
)]
pub async fn unstage_many(
    req: HttpRequest,
    payload: web::Json<Vec<PathBuf>>,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;
    log::debug!("unstage_many found repo {repo_name}, workspace_id {workspace_id}");

    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    // Note: we can't delete the version file here because it may be
    // referenced elsewhere. In order to cleanup eagerly here we would
    // need the staged DB to track whether the version was newly added
    // or already existed.
    let err_paths =
        repositories::workspaces::files::unstage_many(&workspace, payload.into_inner()).await?;

    if err_paths.is_empty() {
        Ok(HttpResponse::Ok().json(StatusMessage::resource_deleted()))
    } else {
        Ok(HttpResponse::PartialContent().json(FilePathsResponse {
            paths: err_paths,
            status: StatusMessage::resource_not_found(),
        }))
    }
}
