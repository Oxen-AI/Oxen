use actix_web::{HttpRequest, HttpResponse, web};
use liboxen::error::OxenError;
use liboxen::model::MerkleHash;
use liboxen::repositories::lost_versions;
use liboxen::view::StatusMessage;
use liboxen::view::versions::{AcknowledgeLostVersionRequest, LostVersionsResponse};

use crate::errors::OxenHttpError;
use crate::helpers::get_repo_async;
use crate::params::{app_data, path_param};
use crate::tasks;

/// GET /versions/lost
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/versions/lost",
    tag = "Version Files",
    description = "The version files this repository has acknowledged as permanently lost, each with when it was acknowledged, by whom, and what was recorded about the loss. A read that reaches one of these hashes leaves that file out rather than failing, so a repository missing a file nothing can supply still serves the rest.",
    summary = "List the version files acknowledged as lost",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
    ),
    responses(
        (status = 200, description = "The acknowledged version files", body = LostVersionsResponse),
        (status = 404, description = "Repository not found"),
    )
)]
pub async fn list(req: HttpRequest) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?;
    let repo_name = path_param(&req, "repo_name")?;
    let repo = get_repo_async(app_data, namespace, repo_name).await?;

    let lost = tasks::spawn_blocking(move || lost_versions::list(&repo))
        .await
        .map_err(OxenError::from)??;
    Ok(HttpResponse::Ok().json(LostVersionsResponse {
        status: StatusMessage::resource_found(),
        lost,
    }))
}

/// POST /versions/{version_id}/lost
#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/versions/{version_id}/lost",
    tag = "Version Files",
    description = "Acknowledge that a version file's bytes are gone for good, after a repair has failed to put them back. The repository then leaves that file out of reads and of a move between storage backends instead of failing whole. The bytes are not written, so a file whose stored bytes no longer hash to their name keeps failing a verify until it is removed. Acknowledging a hash twice keeps the first acknowledgment.",
    summary = "Acknowledge a version file as permanently lost",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("version_id" = String, Path, description = "The version file's hash", example = "a1b2c3d4e5f67890abcdef1234567890"),
    ),
    request_body(content = AcknowledgeLostVersionRequest, content_type = "application/json"),
    responses(
        (status = 200, description = "The acknowledgment this repository carries", body = LostVersionsResponse),
        (status = 400, description = "The version id is not a version file's hash"),
        (status = 404, description = "Repository not found"),
    )
)]
pub async fn acknowledge(
    req: HttpRequest,
    body: web::Json<AcknowledgeLostVersionRequest>,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?;
    let repo_name = path_param(&req, "repo_name")?;
    let version_id = path_param(&req, "version_id")?.to_string();
    let repo = get_repo_async(app_data, namespace, repo_name).await?;

    let hash: MerkleHash = version_id
        .parse()
        .map_err(|_| OxenError::InvalidVersionHash(version_id.clone().into()))?;
    let request = body.into_inner();
    let lost = tasks::spawn_blocking(move || {
        lost_versions::acknowledge_lost(&repo, &[hash], &request.acknowledged_by, &request.reason)
    })
    .await
    .map_err(OxenError::from)??;

    Ok(HttpResponse::Ok().json(LostVersionsResponse {
        status: StatusMessage::resource_found(),
        lost,
    }))
}
