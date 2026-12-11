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

#[cfg(test)]
mod tests {
    use std::process::Command;

    use actix_web::test::{TestRequest, call_and_read_body, init_service};
    use actix_web::{App, web};
    use liboxen::constants::OXEN_VERSION;
    use liboxen::test::REPO_ROOT;
    use liboxen::view::StatusMessage;
    use liboxen::view::http::{MSG_RESOURCE_FOUND, STATUS_SUCCESS};
    use serde_json::Value;

    #[actix_web::test]
    async fn test_version_reports_the_version_and_the_commit_built_from() {
        let app = init_service(App::new().route("/api/version", web::get().to(super::index))).await;
        let body =
            call_and_read_body(&app, TestRequest::get().uri("/api/version").to_request()).await;

        let status: StatusMessage =
            serde_json::from_slice(&body).expect("a released client parses the body");
        assert_eq!(status.status, STATUS_SUCCESS);
        assert_eq!(status.status_message, MSG_RESOURCE_FOUND);
        assert_eq!(status.oxen_version.as_deref(), Some(OXEN_VERSION));

        // HEAD of the checkout these tests run in, which is the one the server was built from.
        let root = &*REPO_ROOT;
        let head = Command::new("git")
            .args(["rev-parse", "--verify", "HEAD"])
            .current_dir(root)
            .env(
                "GIT_CEILING_DIRECTORIES",
                root.parent().expect("the root has a parent"),
            )
            .output()
            .ok()
            .filter(|output| output.status.success());
        let expected = match head {
            Some(output) => Value::from(
                String::from_utf8(output.stdout)
                    .expect("git prints UTF-8")
                    .trim(),
            ),
            None => Value::Null,
        };
        let body: Value = serde_json::from_slice(&body).expect("the body is JSON");
        assert_eq!(
            body.get("git_commit"),
            Some(&expected),
            "git_commit is HEAD in a checkout and null outside one"
        );
    }
}
