//! Checks what `GET /api/version` reports, including the git commit the server was built from.
//!
//! Lives as its own integration test binary because it runs `git`. A child process has a copy of
//! every file its parent has open until it execs, and on NFS a directory can't be removed while a
//! file deleted from it is still open anywhere. In a binary whose other tests remove their
//! directories, launching a process can fail one of them with `ENOTEMPTY`.

use std::process::Command;

use actix_web::test::{TestRequest, call_and_read_body, init_service};
use actix_web::{App, web};
use liboxen::constants::OXEN_VERSION;
use liboxen::test::REPO_ROOT;
use liboxen::view::StatusMessage;
use liboxen::view::http::{MSG_RESOURCE_FOUND, STATUS_SUCCESS};
use oxen_server::controllers::oxen_version;
use serde_json::Value;

#[actix_web::test]
async fn test_version_reports_the_version_and_the_commit_built_from() {
    let app =
        init_service(App::new().route("/api/version", web::get().to(oxen_version::index))).await;
    let body = call_and_read_body(&app, TestRequest::get().uri("/api/version").to_request()).await;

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
