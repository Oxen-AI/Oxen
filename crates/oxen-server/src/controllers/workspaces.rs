use crate::errors::{OxenHttpError, WorkspaceBranch};
use crate::helpers::{get_repo_async, require_commit_author};
use crate::middleware::with_repo_exclusive_for_client;
use crate::params::{NameParam, app_data, path_param};
use crate::tasks;

use liboxen::constants::INITIAL_COMMIT_MSG;
use liboxen::core::repo_locks;
use liboxen::error::OxenError;
use liboxen::model::{LocalRepository, NewCommitBody, User, Workspace};
use liboxen::repositories;
use liboxen::view::merge::MergeableResponse;
use liboxen::view::workspaces::{ListWorkspaceResponseView, NewWorkspace, WorkspaceResponse};
use liboxen::view::{
    CommitResponse, StatusMessage, StatusMessageDescription, WorkspaceResponseView,
};

use actix_web::{HttpRequest, HttpResponse, web};
use utoipa;

pub mod changes;
pub mod data_frames;
pub mod files;

/// Get or create workspace
#[utoipa::path(
    put,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/get_or_create",
    description = "Create a workspace. If the workspace exists, return it",
    tag = "Workspaces",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
    ),
    request_body(
        content = NewWorkspace,
        description = "Workspace creation details, including base branch and optional name/ID.",
        example = json!({
            "branch_name": "main",
            "name": "bessie_workspace",
            "workspace_id": "b3f27f05-0955-4076-805f-39575853b27b"
        })
    ),
    responses(
        (status = 200, description = "Workspace found or created", body = WorkspaceResponseView),
        (status = 400, description = "Invalid payload or branch not found"),
        (status = 404, description = "Repository not found")
    )
)]
pub async fn get_or_create(
    req: HttpRequest,
    body: String,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;

    let data: Result<NewWorkspace, serde_json::Error> = serde_json::from_str(&body);
    let data = match data {
        Ok(data) => data,
        Err(err) => {
            log::warn!("Unable to parse body. Err: {err}\n{body}");
            return Ok(HttpResponse::BadRequest().json(StatusMessage::error(err.to_string())));
        }
    };

    // Try to get the branch, or create it if the repo is empty
    let branch = match repositories::branches::get_by_name_async(&repo, &data.branch_name).await {
        Ok(branch) => branch,
        Err(OxenError::BranchNotFound(_)) => {
            // Branch doesn't exist - check if repo is empty
            if repositories::commits::head_commit_maybe_async(&repo)
                .await?
                .is_some()
            {
                // Repo has commits but branch doesn't exist - this is an error
                return Ok(
                    HttpResponse::BadRequest().json(StatusMessage::error(format!(
                        "Branch not found: {}. For non-empty repositories, create the branch first.",
                        data.branch_name
                    ))),
                );
            }

            // Repo is empty - create initial commit with the requested branch
            log::debug!(
                "get_or_create: empty repo, creating initial commit on branch {}",
                data.branch_name
            );
            let user = User {
                name: "Oxen".to_string(),
                email: "oxen@oxen.ai".to_string(),
            };
            repositories::commits::create_initial_commit(
                &repo,
                &data.branch_name,
                &user,
                INITIAL_COMMIT_MSG,
            )
            .await?;

            // Now get the newly created branch
            repositories::branches::get_by_name_async(&repo, &data.branch_name).await?
        }
        Err(e) => return Err(e.into()),
    };

    // Return workspace if it already exists
    let workspace_id = data.workspace_id.clone();
    let workspace_name = data.name.clone();
    let workspace_identifier;
    if let Some(workspace_name) = workspace_name {
        workspace_identifier = workspace_name;
    } else {
        workspace_identifier = workspace_id.clone();
    }
    log::debug!("get_or_create workspace_id {workspace_id:?}");
    if let Ok(Some(workspace)) =
        repositories::workspaces::get_async(&repo, &workspace_identifier).await
    {
        return Ok(HttpResponse::Ok().json(WorkspaceResponseView {
            status: StatusMessage::resource_found(),
            workspace: WorkspaceResponse {
                id: workspace_id,
                name: workspace.name.clone(),
                commit: workspace.commit,
                created_at: workspace.created_at,
            },
        }));
    }

    let commit = repositories::commits::get_by_id_async(&repo, &branch.commit_id)
        .await?
        .ok_or_else(|| OxenError::RevisionNotFound(branch.commit_id.as_str().into()))?;

    // Create the workspace
    let workspace = repositories::workspaces::create_with_name(
        &repo,
        &commit,
        &workspace_id,
        data.name.clone(),
        true,
    )
    .await?;

    Ok(HttpResponse::Ok().json(WorkspaceResponseView {
        status: StatusMessage::resource_created(),
        workspace: WorkspaceResponse {
            id: workspace_id,
            name: data.name.clone(),
            commit,
            created_at: workspace.created_at,
        },
    }))
}

/// Get workspace
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}",
    description = "Get an existing workspace by ID",
    tag = "Workspaces",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "ID of the workspace", example = "b3f27f05-0955-4076-805f-39575853b27b"),
    ),
    responses(
        (status = 200, description = "Workspace found", body = WorkspaceResponseView),
        (status = 404, description = "Workspace not found")
    )
)]
pub async fn get(req: HttpRequest) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();

    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    Ok(HttpResponse::Ok().json(WorkspaceResponseView {
        status: StatusMessage::resource_found(),
        workspace: WorkspaceResponse {
            id: workspace.id,
            name: workspace.name,
            commit: workspace.commit,
            created_at: workspace.created_at,
        },
    }))
}

/// Create a new workspace
///
/// **DEPRECATED**: Use PUT (get_or_create) instead. This endpoint now delegates to get_or_create
/// for consistent idempotent behavior. The POST method is retained for backward compatibility.
#[deprecated(note = "Use PUT /workspaces (get_or_create) instead")]
pub async fn create(
    req: HttpRequest,
    body: String,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    // Delegate to get_or_create for consistent behavior
    get_or_create(req, body).await
}

/// List workspaces
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/workspaces",
    description = "List workspaces in the repository",
    tag = "Workspaces",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        NameParam // Query parameter for optional name filtering
    ),
    responses(
        (status = 200, description = "List of workspaces", body = ListWorkspaceResponseView),
        (status = 404, description = "Repository not found")
    )
)]
pub async fn list(
    req: HttpRequest,
    params: web::Query<NameParam>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();

    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    log::debug!("workspaces::list got repo: {:?}", repo.path);

    // When filtering by name, use the indexed O(1) lookup instead of loading all workspaces
    let workspace_views: Vec<WorkspaceResponse> = if let Some(name) = &params.name {
        match repositories::workspaces::get_by_name_async(&repo, name).await? {
            Some(workspace) => vec![WorkspaceResponse {
                id: workspace.id,
                name: workspace.name,
                commit: workspace.commit,
                created_at: workspace.created_at,
            }],
            None => vec![],
        }
    } else {
        repositories::workspaces::list(&repo)
            .await?
            .into_iter()
            .map(|workspace| WorkspaceResponse {
                id: workspace.id,
                name: workspace.name,
                commit: workspace.commit,
                created_at: workspace.created_at,
            })
            .collect()
    };

    Ok(HttpResponse::Ok().json(ListWorkspaceResponseView {
        status: StatusMessage::resource_created(),
        workspaces: workspace_views,
    }))
}

/// Clear workspaces for repo
#[utoipa::path(
    delete,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/clear",
    description = "Deletes all workspaces for the repo",
    tag = "Workspaces",
    params(
        ("namespace" = String, Path, description = "Namespace for the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
    ),
    responses(
        (status = 200, description = "Workspaces cleared", body = StatusMessage),
        (status = 404, description = "Repository not found")
    )
)]
pub async fn clear(req: HttpRequest) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    // Clearing all workspaces is a destructive write; hold the whole-repo exclusive lock so no
    // write lands mid-clear. The sweep is synchronous IO, so it runs off the actix worker thread.
    let clear_repo = repo.clone();
    with_repo_exclusive_for_client(&req, &repo, async move {
        tasks::spawn_blocking(move || repositories::workspaces::clear(&clear_repo))
            .await
            .map_err(OxenError::from)?
    })
    .await?;
    Ok(HttpResponse::Ok().json(StatusMessage::resource_created()))
}

/// Delete workspace
#[utoipa::path(
    delete,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}",
    description = "Delete a workspace by ID",
    tag = "Workspaces",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "ID of the workspace", example = "b3f27f05-0955-4076-805f-39575853b27b"),
    ),
    responses(
        (status = 200, description = "Workspace deleted", body = WorkspaceResponseView),
        (status = 404, description = "Workspace or Repository not found")
    )
)]
pub async fn delete(req: HttpRequest) -> actix_web::Result<HttpResponse, OxenHttpError> {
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

    repositories::workspaces::delete(&workspace).await?;

    Ok(HttpResponse::Ok().json(WorkspaceResponseView {
        status: StatusMessage::resource_created(),
        workspace: WorkspaceResponse {
            id: workspace_id,
            name: workspace.name,
            commit: workspace.commit,
            created_at: workspace.created_at,
        },
    }))
}

/// Check workspace mergeability
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/merge/{branch}",
    description = "Checks if a workspace can be committed and merged onto a branch",
    tag = "Workspaces",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "ID of the workspace", example = "b3f27f05-0955-4076-805f-39575853b27b"),
        ("branch" = String, Path, description = "Target branch name to merge into", example = "main"),
    ),
    responses(
        (status = 200, description = "Mergeability status found", body = MergeableResponse),
        (status = 404, description = "Workspace or target branch not found")
    )
)]
pub async fn mergeability(req: HttpRequest) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let branch_name = path_param(&req, "branch")?.to_string();

    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };
    // The mergeability check does synchronous Merkle-store reads, so run it on the blocking pool
    // rather than stalling an async worker for the duration.
    let mergeable = tasks::spawn_blocking(move || {
        repositories::workspaces::mergeability(&workspace, &branch_name)
    })
    .await
    .map_err(|e| OxenError::internal_error(format!("mergeability task panicked: {e}")))??;

    let response = MergeableResponse {
        status: StatusMessage::resource_found(),
        mergeable,
    };
    Ok(HttpResponse::Ok().json(response))
}

/// Merge workspace into branch
#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/merge/{branch}",
    description = "Commit and merge workspace into the specified branch",
    tag = "Workspaces",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "ID of the workspace", example = "b3f27f05-0955-4076-805f-39575853b27b"),
        ("branch" = String, Path, description = "Target branch name to commit to", example = "main"),
    ),
    request_body(
        content = NewCommitBody,
        description = "Commit details for the workspace merge.",
        example = json!({
            "author": "bessie",
            "email": "bessie@oxen.ai",
            "message": "Commit changes from bessie_workspace"
        })
    ),
    responses(
        (status = 200, description = "Workspace committed successfully", body = CommitResponse),
        (status = 400, description = "Invalid request body, or a staged data frame would be committed with no columns (error type `empty_data_frame`)"),
        (status = 404, description = "Workspace or branch not found"),
        (status = 409, description = "Conflict — a staged file also changed on the target branch since the workspace's base commit"),
        (status = 422, description = "Unprocessable Entity — the commit failed for another reason"),
        (status = 429, description = "Too Many Requests: another commit already holds this commit's id, or another write moved the branch while this commit was being written, so retry after the Retry-After delay")
    )
)]
pub async fn commit(req: HttpRequest, body: String) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;

    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;
    let branch_name = path_param(&req, "branch")?.to_string();

    log::debug!(
        "workspace::commit {namespace}/{repo_name} workspace id {workspace_id} to branch {branch_name} got body: {body}"
    );

    let data: Result<NewCommitBody, serde_json::Error> = serde_json::from_str(&body);

    let data = match data {
        Ok(data) => data,
        Err(err) => {
            log::warn!("unable to parse commit data. Err: {err}\n{body}");
            return Ok(HttpResponse::BadRequest().json(StatusMessage::error(err.to_string())));
        }
    };
    require_commit_author(&data.author, &data.email)?;

    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    match repositories::workspaces::commit(&workspace, &data, &branch_name).await {
        Ok(commit) => {
            log::debug!("workspace::commit ✅ success! commit {commit:?}");
            Ok(HttpResponse::Ok().json(CommitResponse {
                status: StatusMessage::resource_created(),
                commit,
            }))
        }
        Err(OxenError::WorkspaceNotFound(_)) => Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id))),
        Err(OxenError::WorkspaceBehind(workspace)) => {
            Err(workspace_behind(&repo, &branch_name, *workspace).await)
        }
        Err(
            err @ (OxenError::BranchNotFound(_)
            | OxenError::CommitIdTaken(_)
            | OxenError::BranchHeadMismatch { .. }
            | OxenError::TabularExportMissingMetadata(_)),
        ) => Err(err.into()),
        Err(err) => {
            // The 422 below already tells the caller they got this wrong, so `warn!` rather than
            // `error!` — an `error!` here reports every rejected commit as a server fault.
            log::warn!("unable to commit branch {branch_name:?}. Err: {err}");
            Ok(HttpResponse::UnprocessableEntity().json(StatusMessage::error(format!("{err:?}"))))
        }
    }
}

/// Rebase workspace onto branch
#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/rebase/{branch}",
    description = "Move the workspace's base commit to the head of the specified branch without \
                   creating a commit. Everything the workspace has staged stays staged, and files \
                   it has not staged match the branch head. Returns the workspace, \
                   whose commit is now the branch head. A workspace already at the branch head is \
                   returned unchanged. When a staged file also changed on the branch since the \
                   workspace's base commit, the rebase is refused with a 409 and the workspace is \
                   left as it was, base commit and staged changes included.",
    tag = "Workspaces",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "ID or name of the workspace", example = "b3f27f05-0955-4076-805f-39575853b27b"),
        ("branch" = String, Path, description = "Branch whose head becomes the workspace's base commit", example = "main"),
    ),
    responses(
        (status = 200, description = "Workspace is at the branch head", body = WorkspaceResponseView),
        (status = 400, description = "The workspace is not editable"),
        (status = 404, description = "Workspace or branch not found"),
        (status = 409, description = "Conflict: a staged file also changed on the branch since the workspace's base commit")
    )
)]
pub async fn rebase(req: HttpRequest) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let branch_name = path_param(&req, "branch")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;

    let Some(workspace) = repositories::workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    match repositories::workspaces::rebase(&workspace, &branch_name).await {
        Ok(workspace) => Ok(HttpResponse::Ok().json(WorkspaceResponseView {
            status: StatusMessage::resource_found(),
            workspace: workspace.into(),
        })),
        Err(OxenError::WorkspaceNotFound(_)) => Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id))),
        Err(OxenError::WorkspaceBehind(workspace)) => {
            Err(workspace_behind(&repo, &branch_name, *workspace).await)
        }
        Err(err) => Err(err.into()),
    }
}

/// The 409 for a workspace a branch has changed a staged path of since its base commit, reporting
/// the branch head as of the conflict, not as of the request.
async fn workspace_behind(
    repo: &LocalRepository,
    branch_name: &str,
    workspace: Workspace,
) -> OxenHttpError {
    match repositories::branches::get_by_name_async(repo, branch_name).await {
        Ok(branch) => {
            OxenHttpError::WorkspaceBehind(Box::new(WorkspaceBranch { workspace, branch }))
        }
        Err(err) => err.into(),
    }
}

#[cfg(test)]
mod tests {
    use crate::app_data::OxenAppData;
    use crate::services;
    use crate::test;
    use actix_web::http::StatusCode;
    use actix_web::test::{TestRequest, call_service, init_service, read_body};
    use actix_web::{App, web};
    use liboxen::error::OxenError;
    use liboxen::model::NewCommitBody;
    use liboxen::repositories;
    use liboxen::util;
    use liboxen::view::WorkspaceResponseView;
    use serde_json::Value;

    #[actix_web::test]
    async fn test_controllers_workspaces_rebase() -> Result<(), OxenError> {
        liboxen::test::init_test_env();
        let sync_dir = test::get_sync_dir()?;
        let namespace = "Testing-Namespace";
        let repo_name = "Testing-Name";
        let repo = test::create_local_repo(&sync_dir, namespace, repo_name)?;

        let hello_file = repo.path.join("hello.txt");
        util::fs::write_to_path(&hello_file, "Hello")?;
        repositories::add(&repo, &hello_file).await?;
        let base = repositories::commit(&repo, "First commit")?;
        // A branch name with a slash, which the route has to carry whole
        let branch_name = "feature/rebase";
        repositories::branches::create(&repo, branch_name, &base.id)?;

        let stage_edit = |workspace_id: &'static str, content: &'static str| {
            let (repo, base) = (&repo, &base);
            async move {
                let workspace = repositories::workspaces::create(repo, base, workspace_id, true)?;
                let path = workspace.dir().join("hello.txt");
                util::fs::write_to_path(&path, content)?;
                repositories::workspaces::files::add(&workspace, &path).await?;
                Ok::<_, OxenError>(workspace)
            }
        };
        repositories::workspaces::create(&repo, &base, "nothing-staged", true)?;
        repositories::workspaces::create(&repo, &base, "read-only", false)?;
        stage_edit("conflicting", "Hello from the workspace").await?;
        let writer = stage_edit("writer", "Hello from the branch").await?;
        let new_commit = NewCommitBody {
            author: "Bessie".to_string(),
            email: "bessie@oxen.ai".to_string(),
            message: "Edit hello.txt on the branch".to_string(),
        };
        let head = repositories::workspaces::commit(&writer, &new_commit, branch_name).await?;
        // A workspace holds the repository open, which the cleanup below waits on.
        drop(writer);

        let app = init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .service(
                    web::scope("/api/repos/{namespace}/{repo_name}")
                        .service(services::workspaces::workspace()),
                ),
        )
        .await;
        let rebase = |workspace_id: &str, branch_name: &str| {
            let uri = format!(
                "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/rebase/{branch_name}"
            );
            let request = TestRequest::post().uri(&uri).to_request();
            let app = &app;
            async move {
                let response = call_service(app, request).await;
                let status = response.status();
                let body: Value = serde_json::from_slice(&read_body(response).await)?;
                Ok::<_, OxenError>((status, body))
            }
        };

        let (status, body) = rebase("no-such-workspace", branch_name).await?;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            body["status_description"],
            "Workspace not found: no-such-workspace"
        );

        let (status, body) = rebase("nothing-staged", "no/such/branch").await?;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"]["title"], "Branch does not exist");
        let request = TestRequest::post()
            .uri(&format!(
                "/api/repos/{namespace}/{repo_name}/workspaces/nothing-staged/commit/no/such/branch"
            ))
            .set_json(&new_commit)
            .to_request();
        let response = call_service(&app, request).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let commit_body: Value = serde_json::from_slice(&read_body(response).await)?;
        assert_eq!(
            commit_body["error"], body["error"],
            "a commit to a missing branch answers as a rebase onto it does"
        );

        let (status, _) = rebase("read-only", branch_name).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Once to move the base, and again as a workspace already on the branch head
        for _ in 0..2 {
            let (status, body) = rebase("nothing-staged", branch_name).await?;
            assert_eq!(status, StatusCode::OK);
            let view: WorkspaceResponseView = serde_json::from_value(body)?;
            assert_eq!(view.workspace.id, "nothing-staged");
            assert_eq!(view.workspace.commit.id, head.id);
        }

        let (status, body) = rebase("conflicting", branch_name).await?;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"]["title"], "Workspace is behind");
        let conflicting_base = repositories::workspaces::get(&repo, "conflicting")?
            .expect("a refused rebase keeps the workspace")
            .commit
            .id;
        assert_eq!(conflicting_base, base.id);

        test::cleanup_repo_and_sync_dir(repo, &sync_dir)?;
        Ok(())
    }
}
