use crate::errors::OxenHttpError;
use crate::helpers::get_repo_async;
use crate::params::{app_data, parse_resource_async, path_param};

use liboxen::current_function;
use liboxen::repositories::{entries, workspaces};
use liboxen::view::StatusMessage;
use liboxen::view::entries::EMetadataEntry;
use liboxen::view::entry_metadata::EMetadataEntryResponseView;

use actix_web::{HttpRequest, HttpResponse};
use utoipa;

/// Get file metadata
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/metadata/{resource}",
    tag = "Metadata",
    description = "Get metadata for a file or directory entry, with optional workspace support.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("resource" = String, Path, description = "Path to the file/dir (including branch/commit info)", example = "main/images/train/dog_1.jpg"),
    ),
    responses(
        (status = 200, description = "Metadata for the entry found", body = EMetadataEntryResponseView),
        (status = 404, description = "Entry not found"),
        (status = 400, description = "Invalid resource path")
    )
)]
pub async fn file(req: HttpRequest) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let resource = parse_resource_async(&req, &repo).await?;

    log::debug!(
        "{} resource {}/{}",
        current_function!(),
        repo_name,
        resource
    );

    let entry = if let Some(workspace) = resource.workspace.as_ref() {
        let mut entry = workspaces::get_meta_entry_async(&repo, workspace, &resource.path).await?;
        entry.resource = Some(resource.into());
        EMetadataEntry::WorkspaceMetadataEntry(entry)
    } else {
        let commit = resource.commit.as_ref().ok_or(OxenHttpError::NotFound)?;
        let mut entry = entries::get_meta_entry_async(&repo, commit, &resource.path).await?;
        entry.resource = Some(resource.into());
        EMetadataEntry::MetadataEntry(entry)
    };
    let meta = EMetadataEntryResponseView {
        status: StatusMessage::resource_found(),
        entry,
    };

    Ok(HttpResponse::Ok().json(meta))
}
