use actix_web::{HttpRequest, HttpResponse};
use liboxen::constants::MIN_OXEN_CLIENT_VERSION;
use liboxen::view::StatusMessage;
use liboxen::view::oxen_version::OxenVersionResponse;
use serde::Serialize;
use utoipa::ToSchema;

/// The git commit this binary was built from, empty when its build could not tell (`build.rs`).
const GIT_COMMIT: &str = env!("OXEN_GIT_COMMIT");

#[derive(Serialize, ToSchema)]
struct ServerVersionResponse {
    #[serde(flatten)]
    status: StatusMessage,
    /// The full id of the git commit checked out at build time, or null when the build can't tell.
    #[schema(required = true)]
    git_commit: Option<&'static str>,
}

/// Check Oxen server status
#[utoipa::path(
    get,
    path = "/api/version",
    tag = "Health",
    description = "Check if the Oxen server is running and responsive, and report its version and \
        the git commit it was built from.",
    responses(
        (status = 200, description = "Server is running", body = ServerVersionResponse)
    )
)]
pub async fn index(_req: HttpRequest) -> HttpResponse {
    let response = ServerVersionResponse {
        status: StatusMessage::resource_found(),
        git_commit: Some(GIT_COMMIT).filter(|commit| !commit.is_empty()),
    };
    HttpResponse::Ok().json(response)
}

pub async fn min_version(_req: HttpRequest) -> HttpResponse {
    let response = OxenVersionResponse {
        status: StatusMessage::resource_found(),
        version: MIN_OXEN_CLIENT_VERSION.to_string(),
    };
    HttpResponse::Ok().json(response)
}
