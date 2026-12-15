use std::collections::HashMap;
use std::path::{Path, PathBuf};

use crate::errors::OxenHttpError;
use crate::tasks;

use actix_web::{HttpRequest, HttpResponse, web};
use liboxen::core::df::tabular;
use liboxen::core::repo_locks;
use liboxen::core::v_latest::diff::get_dir_diff_entry_with_summary;
use liboxen::error::OxenError;
use liboxen::model::data_frame::DataFrameSchemaSize;
use liboxen::model::diff::diff_entry_status::DiffEntryStatus;
use liboxen::model::diff::dir_diff_summary::{DirDiffSummary, DirDiffSummaryImpl};
use liboxen::model::diff::generic_diff_summary::GenericDiffSummary;
use liboxen::model::merkle_tree::node::FileNode;
use liboxen::model::{Commit, DataFrameSize, LocalRepository, Schema};
use liboxen::opts::df_opts::DFOptsView;
use liboxen::opts::{DFOpts, SliceRange};
use liboxen::repositories::revisions::parse_base_head;
use liboxen::view::compare::{
    CommitSide, CompareCommit, CompareCommits, CompareCommitsResponse, CompareDupes,
    CompareEntries, CompareEntryResponse, CompareTabular, CompareTabularResponse,
};
use liboxen::view::compare::{TabularCompareBody, TabularCompareTargetBody};
use liboxen::view::diff::{DirDiffStatus, DirDiffTreeSummary, DirTreeDiffResponse};
use liboxen::view::json_data_frame_view::{DFResourceType, DerivedDFResource};
use liboxen::view::message::OxenMessage;
use liboxen::view::{
    CompareEntriesResponse, JsonDataFrame, JsonDataFrameView, JsonDataFrameViewResponse,
    JsonDataFrameViews, Pagination, StatusMessage,
};
use liboxen::{constants, repositories, util};
use serde::Deserialize;
use utoipa::IntoParams;

use crate::helpers::get_repo_async;
use crate::params::{
    DFOptsQuery, PageNumQuery, app_data, df_opts_query, not_a_range, path_param, resolve_base_head,
    resolve_diff_base,
};

/// List commits between two revisions
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/compare/commits/{base_head}",
    description = "List commits between a 'base' and 'head' commit. Two dots list what head added; three dots list the commits on either side but not both, each tagged with the side it came from.",
    tags = ["Compare", "Commits"], // confusing that this endpoint isn't in the 'commits' namespace. People will look there, so listing it there as well.
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "satellite-images"),
        ("base_head" = String, Path, description = "The base and head revisions separated by '..', or '...' for the commits on either side but not both", example = "main...feature/add-labels"),
        ("page" = Option<usize>, Query, description = "Page number for pagination (starts at 1)"),
        ("page_size" = Option<usize>, Query, description = "Page size for pagination")
    ),
    responses(
        (status = 200, description = "Commits found successfully", body = CompareCommitsResponse),
        (status = 400, description = "Not a base..head or base...head range"),
        (status = 404, description = "Repository or one of the revisions not found")
    )
)]
pub async fn commits(
    req: HttpRequest,
    query: web::Query<PageNumQuery>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?;
    let name = path_param(&req, "repo_name")?;
    let base_head = path_param(&req, "base_head")?;

    // Get the repository or return error
    let repository = get_repo_async(app_data, namespace, name).await?;

    // Page size and number
    let page = query.page.unwrap_or(constants::DEFAULT_PAGE_NUM);
    let page_size = query.page_size.unwrap_or(constants::DEFAULT_PAGE_SIZE);

    // Parse the base and head from the base..head or base...head string
    let (base, head, three_dot) = parse_base_head(base_head)
        .ok_or_else(|| not_a_range(base_head, "base..head or base...head"))?;
    let (base_commit, head_commit) = resolve_base_head(&repository, &base, &head).await?;

    // Three dots (base...head) list the commits on either side of the fork but not both, the way
    // git's `log base...head` does; two dots list only what head added.
    let mut commits: Vec<CompareCommit> = if three_dot {
        let (base_only, head_only) = repositories::commits::list_symmetric_difference(
            &repository,
            &base_commit,
            &head_commit,
        )
        .await?;
        base_only
            .into_iter()
            .map(|commit| CompareCommit {
                commit,
                side: CommitSide::Base,
            })
            .chain(head_only.into_iter().map(|commit| CompareCommit {
                commit,
                side: CommitSide::Head,
            }))
            .collect()
    } else {
        repositories::commits::list_between_exclusive(&repository, &base_commit, &head_commit)
            .await?
            .into_iter()
            .map(|commit| CompareCommit {
                commit,
                side: CommitSide::Head,
            })
            .collect()
    };
    // Newest first across both sides, matching git's default log order.
    commits.sort_by_key(|c| std::cmp::Reverse(c.commit.timestamp));
    let (paginated, pagination) = util::paginate(commits, page, page_size);

    let compare = CompareCommits {
        base_commit,
        head_commit,
        commits: paginated,
    };

    let view = CompareCommitsResponse {
        status: StatusMessage::resource_found(),
        compare,
        pagination,
    };
    Ok(HttpResponse::Ok().json(view))
}

/// List file and directory entries changed between base and head
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/compare/entries/{base_head}",
    tag = "Compare",
    description = "List paginated entries (files and directories) that changed between two revisions with change counts.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "satellite-images"),
        ("base_head" = String, Path, description = "The base and head revisions separated by '..', or '...' to diff from the merge base", example = "main...feature/add-labels"),
        ("page" = Option<usize>, Query, description = "Page number for pagination (starts at 1)"),
        ("page_size" = Option<usize>, Query, description = "Page size for pagination")
    ),
    responses(
        (status = 200, description = "Entries found successfully", body = CompareEntriesResponse),
        (status = 400, description = "Not a base..head or base...head range"),
        (status = 404, description = "Repository or one of the revisions not found")
    )
)]
// TODO: Deprecate
pub async fn entries(
    req: HttpRequest,
    page: web::Query<PageNumQuery>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let dir = PathBuf::new();
    list_dir_entries(req, page, web::Query(DirQuery { dir })).await
}

/// Get diff tree
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/compare/dir_tree/{base_head}",
    tag = "Compare",
    description = "Get a tree structure of directories that have changed between two revisions.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "satellite-images"),
        ("base_head" = String, Path, description = "The base and head revisions separated by '..', or '...' to diff from the merge base", example = "main...feature/add-labels")
    ),
    responses(
        (status = 200, description = "Directory diff tree found successfully", body = DirTreeDiffResponse),
        (status = 400, description = "Not a base..head or base...head range"),
        (status = 404, description = "Repository or one of the revisions not found")
    )
)]
pub async fn dir_tree(req: HttpRequest) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?;
    let name = path_param(&req, "repo_name")?;
    let base_head = path_param(&req, "base_head")?;

    // Get the repository or return error
    let repository = get_repo_async(app_data, namespace, name).await?;

    // Parse the base and head from the base..head or base...head string
    let (base, head, three_dot) = parse_base_head(base_head)
        .ok_or_else(|| not_a_range(base_head, "base..head or base...head"))?;
    let (base_commit, head_commit) = resolve_base_head(&repository, &base, &head).await?;

    let base_commit = resolve_diff_base(&repository, base_commit, &head_commit, three_dot).await?;

    let dir_diffs =
        repositories::diffs::list_changed_dirs(&repository, &base_commit, &head_commit).await?;
    log::debug!("dir_diffs: {dir_diffs:?}");

    let dir_diff_tree = group_dir_diffs_by_dir(dir_diffs);

    let response = DirTreeDiffResponse {
        dirs: dir_diff_tree,
        status: StatusMessage::resource_found(),
    };

    Ok(HttpResponse::Ok().json(response))
}

/// List changed files
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/compare/entries/{base_head}/dir/{dir}",
    description = "List the files and sub-directories within a directory that have changed within a provided commit range. Deprecated: a directory under one named `dir` reaches the wrong revision and directory, so use `GET /api/repos/{namespace}/{repo_name}/compare/dir_entries/{base_head}?dir=<dir>`.",
    tag = "Compare",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "satellite-images"),
        ("base_head" = String, Path, description = "The base and head revisions separated by '..', or '...' to diff from the merge base", example = "main...feature/add-labels"),
        ("dir" = String, Path, description = "The directory path to list entries for", example = "data/test"),
        ("page" = Option<usize>, Query, description = "Page number for pagination (starts at 1)"),
        ("page_size" = Option<usize>, Query, description = "Page size for pagination")
    ),
    responses(
        (status = 200, description = "Entries found successfully", body = CompareEntriesResponse),
        (status = 400, description = "Not a base..head or base...head range"),
        (status = 404, description = "Repository, revision, or directory not found")
    )
)]
#[deprecated(
    note = "Replaced by GET /compare/dir_entries/{base_head}?dir=<dir>, see docs/deprecations.md"
)]
pub async fn dir_entries(
    req: HttpRequest,
    page: web::Query<PageNumQuery>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let dir = PathBuf::from(path_param(&req, "dir")?);
    list_dir_entries(req, page, web::Query(DirQuery { dir })).await
}

/// The directory whose changed entries are listed
#[derive(Deserialize, Debug, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct DirQuery {
    /// The directory path to list entries for, the repository's root when absent or empty
    #[serde(default)]
    #[param(value_type = Option<String>, example = "data/test")]
    dir: PathBuf,
}

/// List changed files
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/compare/dir_entries/{base_head}",
    description = "List the files and sub-directories within a directory that have changed within a provided commit range.",
    tag = "Compare",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "satellite-images"),
        ("base_head" = String, Path, description = "The base and head revisions separated by '..', or '...' to diff from the merge base", example = "main...feature/add-labels"),
        DirQuery,
        PageNumQuery
    ),
    responses(
        (status = 200, description = "Entries found successfully", body = CompareEntriesResponse),
        (status = 400, description = "Not a base..head or base...head range"),
        (status = 404, description = "Repository, revision, or directory not found")
    )
)]
pub async fn list_dir_entries(
    req: HttpRequest,
    page: web::Query<PageNumQuery>,
    dir: web::Query<DirQuery>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?;
    let name = path_param(&req, "repo_name")?;
    let base_head = path_param(&req, "base_head")?;
    let dir = dir.into_inner().dir;

    // Get the repository or return error
    let repository = get_repo_async(app_data, namespace, name).await?;

    // Page size and number
    let page_num = page.page.unwrap_or(constants::DEFAULT_PAGE_NUM);
    let page_size = page.page_size.unwrap_or(constants::DEFAULT_PAGE_SIZE);

    // Parse the base and head from the base..head or base...head string
    let (base, head, three_dot) = parse_base_head(base_head)
        .ok_or_else(|| not_a_range(base_head, "base..head or base...head"))?;
    let (base_commit, head_commit) = resolve_base_head(&repository, &base, &head).await?;

    let base_commit = resolve_diff_base(&repository, base_commit, &head_commit, three_dot).await?;

    let entries_diff = repositories::diffs::list_diff_entries(
        // let entries_diff = repositories::diffs::list_diff_entries_in_dir_top_level(
        &repository,
        &base_commit,
        &head_commit,
        dir.clone(),
        dir.clone(),
        page_num,
        page_size,
    )
    .await?;

    log::debug!("entries_diff: {entries_diff:?}");

    // For this view, exclude anything that isn't a direct child of the directory in question
    let summary = GenericDiffSummary::DirDiffSummary(DirDiffSummary {
        dir: DirDiffSummaryImpl {
            file_counts: entries_diff.counts.clone(),
        },
    });

    log::debug!("summary: {summary:?}");

    let self_entry =
        get_dir_diff_entry_with_summary(&repository, dir, &base_commit, &head_commit, summary)
            .await?;

    let compare = CompareEntries {
        base_commit,
        head_commit,
        counts: entries_diff.counts,
        entries: entries_diff.entries,
        self_diff: self_entry,
    };
    let view = CompareEntriesResponse {
        status: StatusMessage::resource_found(),
        compare,
        pagination: entries_diff.pagination,
    };
    Ok(HttpResponse::Ok().json(view))
}

/// Get file diff
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/compare/file/{base_head}",
    tag = "Compare",
    description = "Get the detailed diff for a specific file between two revisions. A text file gets no line diff when either version is over 1 MiB or 20,000 lines.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "compare-datasets"),
        ("base_head" = String, Path, description = "The base and head revisions separated by '..', or '...' to diff from the merge base, then '/' and the file's path", example = "main..feature/add-labels/data/test/file.txt"),
        ("page" = Option<usize>, Query, description = "Page number for pagination (starts at 1)"),
        ("page_size" = Option<usize>, Query, description = "Page size for pagination")
    ),
    responses(
        (status = 200, description = "File diff found successfully", body = CompareEntryResponse),
        (status = 404, description = "Repository, revision, or file not found")
    )
)]
pub async fn file(
    req: HttpRequest,
    query: web::Query<DFOptsQuery>,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?;
    let name = path_param(&req, "repo_name")?;
    let base_head = path_param(&req, "base_head")?;

    // Get the repository or return error
    let repository = get_repo_async(app_data, namespace, name).await?;

    // Parse the base and head from the base..head/resource string
    // For Example)
    //   main..feature/add-data/path/to/file.txt
    let (base_commit, head_commit, resource) =
        parse_base_head_resource(&repository, base_head).await?;

    log::debug!("base_commit: {base_commit:?}");
    log::debug!("head_commit: {head_commit:?}");
    log::debug!("resource: {resource:?}");
    let (base_entry, head_entry) = {
        let repository = repository.clone();
        let base_commit = base_commit.clone();
        let head_commit = head_commit.clone();
        let resource = resource.clone();
        tasks::spawn_blocking(move || {
            let base_entry = repositories::entries::get_file(&repository, &base_commit, &resource)?;
            let head_entry = repositories::entries::get_file(&repository, &head_commit, &resource)?;
            Ok::<_, OxenError>((base_entry, head_entry))
        })
        .await
        .map_err(OxenError::from)??
    };

    let mut opts = DFOpts::empty();
    opts = df_opts_query::parse_opts(&query, &mut opts)?;

    // A slice or row the caller named is the range they asked for, so only derive one from the
    // page when they named none.
    if opts.slice_indices()?.is_none() {
        let (page, page_size) = opts.page_bounds();
        opts.slice = Some(SliceRange::for_page(page, page_size));
    }

    let diff = repositories::diffs::diff_entries(
        &repository,
        resource,
        base_entry,
        &base_commit,
        head_entry,
        &head_commit,
        opts,
    )
    .await?;

    let view = CompareEntryResponse {
        status: StatusMessage::resource_found(),
        compare: diff,
    };
    Ok(HttpResponse::Ok().json(view))
}

/// Create a tabular data frame diff
#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/compare/data_frames",
    tag = "Data Frames",
    description = "Create and cache a tabular diff comparing two data frames with configurable keys and target columns.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "compare-datasets"),
    ),
    request_body(
        content = TabularCompareBody,
        description = "Tabular comparison configuration (files, revisions, keys, targets)",
    ),
    responses(
        (status = 200, description = "Data frame diff created and cached successfully", body = CompareTabularResponse),
        (status = 400, description = "Bad Request (e.g., failed to parse body)"),
        (status = 404, description = "Repository, revision, or file not found"),
    )
)]
pub async fn create_df_diff(
    req: HttpRequest,
    _query: web::Query<DFOptsQuery>,
    body: String,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let name = path_param(&req, "repo_name")?.to_string();

    let repository = get_repo_async(app_data, &namespace, &name).await?;
    let _write = repo_locks::begin_write(&repository)?;

    let data: Result<TabularCompareBody, serde_json::Error> = serde_json::from_str(&body);
    let data = match data {
        Ok(data) => data,
        Err(err) => {
            log::warn!("unable to parse tabular comparison data. Err: {err}\n{body}");
            return Ok(HttpResponse::BadRequest().json(StatusMessage::error(err.to_string())));
        }
    };

    let resource_1 = PathBuf::from(data.left.path.clone());
    let resource_2 = PathBuf::from(data.right.path.clone());
    let keys = data.keys.clone();
    let targets = data.compare.clone();
    let display = data.display.clone();

    let display_by_column = get_display_by_columns(display);

    let compare_id = data.compare_id.clone();

    let (node_1, node_2) = resolve_compared_files(
        &repository,
        (data.left.version, resource_1),
        (data.right.version, resource_2),
    )
    .await?;

    // TODO: Remove the next two lines when we want to allow mapping
    // different keys and targets from left and right file.
    let keys: Vec<String> = keys.iter().map(|k| k.left.clone()).collect();
    let targets = get_targets_from_req(targets);

    let diff_result = repositories::diffs::diff_tabular_file_nodes(
        &repository,
        Some(&node_1),
        Some(&node_2),
        keys,
        targets,
        display_by_column, // TODONOW: add display handling here
    )
    .await?;

    // Cache the diff on the server
    repositories::diffs::cache_tabular_diff(&repository, &compare_id, &diff_result).await?;

    let mut messages: Vec<OxenMessage> = vec![];

    let cdupes = CompareDupes::from_tabular_diff_dupes(&diff_result.summary.dupes);
    messages.push(cdupes.to_message());

    let view = CompareTabularResponse {
        status: StatusMessage::resource_found(),
        dfs: CompareTabular::from(diff_result),
        messages,
    };

    Ok(HttpResponse::Ok().json(view))
}

/// Update tabular data frame diff
#[utoipa::path(
    put,
    path = "/api/repos/{namespace}/{repo_name}/compare/data_frames/{compare_id}",
    tag = "Data Frames",
    description = "Update an existing cached tabular diff comparison with new configuration.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "compare-datasets"),
        ("compare_id" = String, Path, description = "The unique ID of the comparison session", example = "uuid-1234"),
    ),
    request_body(
        content = TabularCompareBody,
        description = "Updated tabular comparison configuration",
    ),
    responses(
        (status = 200, description = "Data frame diff updated and cached successfully", body = CompareTabularResponse),
        (status = 400, description = "Bad Request"),
        (status = 404, description = "Comparison ID, Repository, revision, or file not found"),
    )
)]
pub async fn update_df_diff(
    req: HttpRequest,
    body: String,
) -> actix_web::Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let name = path_param(&req, "repo_name")?.to_string();
    let compare_id = path_param(&req, "compare_id")?.to_string();
    let repository = get_repo_async(app_data, &namespace, &name).await?;
    let _write = repo_locks::begin_write(&repository)?;

    let data: Result<TabularCompareBody, serde_json::Error> = serde_json::from_str(&body);
    let data = match data {
        Ok(data) => data,
        Err(err) => {
            log::warn!("unable to parse tabular comparison data. Err: {err}\n{body}");
            return Ok(HttpResponse::BadRequest().json(StatusMessage::error(err.to_string())));
        }
    };

    let resource_1 = PathBuf::from(data.left.path);
    let resource_2 = PathBuf::from(data.right.path);
    let keys = data.keys;
    let targets = data.compare;
    let display = data.display;

    log::debug!("display is {display:?}");

    let display_by_column = get_display_by_columns(display);

    log::debug!("display by col is {display_by_column:?}");

    let (node_1, node_2) = resolve_compared_files(
        &repository,
        (data.left.version, resource_1),
        (data.right.version, resource_2),
    )
    .await?;

    // TODO: Remove the next two lines when we want to allow mapping
    // different keys and targets from left and right file.
    let keys = keys.iter().map(|k| k.left.clone()).collect();
    let targets = get_targets_from_req(targets);

    let diff_result = repositories::diffs::diff_tabular_file_nodes(
        &repository,
        Some(&node_1),
        Some(&node_2),
        keys,
        targets,
        display_by_column, // TODONOW: add display handling here
    )
    .await?;

    // Cache the diff on the server
    repositories::diffs::cache_tabular_diff(&repository, &compare_id, &diff_result).await?;

    let mut messages: Vec<OxenMessage> = vec![];

    if diff_result.summary.dupes.left > 0 || diff_result.summary.dupes.right > 0 {
        let cdupes = CompareDupes::from_tabular_diff_dupes(&diff_result.summary.dupes);
        messages.push(cdupes.to_message());
    }

    // Get rid of the mutable borrow after done writing stuff

    let view = CompareTabularResponse {
        status: StatusMessage::resource_found(),
        dfs: CompareTabular::from(diff_result),
        messages,
    };
    Ok(HttpResponse::Ok().json(view))
}

/// Delete DF Diff
#[utoipa::path(
    delete,
    path = "/api/repos/{namespace}/{repo_name}/compare/data_frames/{compare_id}",
    tag = "Data Frames",
    description = "Delete a cached tabular diff comparison by its ID.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "compare-datasets"),
        ("compare_id" = String, Path, description = "The unique ID of the comparison session to delete", example = "uuid-1234"),
    ),
    responses(
        (status = 200, description = "Data frame diff deleted successfully", body = StatusMessage),
        (status = 404, description = "Repository or comparison ID not found")
    )
)]
pub async fn delete_df_diff(req: HttpRequest) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let compare_id = path_param(&req, "compare_id")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;

    repositories::diffs::delete_df_diff(&repo, &compare_id).await?;

    Ok(HttpResponse::Ok().json(StatusMessage::resource_deleted()))
}

/// Get Derived Data Frame
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/compare/data_frames/{compare_id}/diff/{base_head}",
    tag = "Compare",
    description = "Get the derived diff data frame rows with pagination and optional filtering.",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "compare-datasets"),
        ("compare_id" = String, Path, description = "The unique ID of the comparison session", example = "uuid-1234"),
        ("base_head" = String, Path, description = "The base and head revisions separated by '..'", example = "main..feature/add-labels"),
        ("page" = Option<usize>, Query, description = "Page number for pagination (starts at 1)"),
        ("page_size" = Option<usize>, Query, description = "Page size for pagination")
    ),
    responses(
        (status = 200, description = "Derived data frame found successfully", body = JsonDataFrameViewResponse),
        (status = 404, description = "Repository or comparison ID not found"),
    )
)]
pub async fn get_derived_df(
    req: HttpRequest,
    query: web::Query<DFOptsQuery>,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let compare_id = path_param(&req, "compare_id")?.to_string();
    // let base_head = path_param(&req, "base_head")?.to_string();

    let derived_df_path = repositories::diffs::get_diff_cache_path(&repo, &compare_id);

    // TODO: If this structure holds for diff + query, there is some amt of reusability with
    // controllers::df::get logic

    let df = tabular::read_df(derived_df_path, DFOpts::empty()).await?;

    let og_schema = Schema::from_polars(df.schema());

    let mut opts = DFOpts::empty();
    opts = df_opts_query::parse_opts(&query, &mut opts)?;
    log::debug!("get_derived_df got opts: {opts:?}");

    let (page, page_size) = opts.page_bounds();
    // A slice or row the caller named is applied by the transform below, so paginating its
    // result would slice the same frame a second time.
    let paginate_by_page = opts.slice_indices()?.is_none();

    // Clear these for the first transform
    opts.page = None;
    opts.page_size = None;

    let full_height = df.height();
    let full_width = df.width();

    let opts_view = DFOptsView::from_df_opts(&opts);

    // We have to run the query param transforms, then paginate separately
    match tabular::transform(df, opts).await {
        Ok(view_df) => {
            log::debug!("View df {view_df:?}");

            let view_width = view_df.width();
            let view_height = view_df.height();

            // Paginate after transform
            let mut paginated_df = if paginate_by_page {
                let mut paginate_opts = DFOpts::empty();
                paginate_opts.slice = Some(SliceRange::for_page(page, page_size));
                tabular::transform(view_df, paginate_opts).await?
            } else {
                view_df
            };

            let total_pages = (view_height as f64 / page_size as f64).ceil() as usize;
            let source_size = DataFrameSize {
                width: full_width,
                height: full_height,
            };

            // Merge the metadata from the original schema
            let mut view_schema = Schema::from_polars(paginated_df.schema());
            log::debug!("OG schema {og_schema:?}");
            log::debug!("Pre-Slice schema {view_schema:?}");
            view_schema.update_metadata_from_schema(&og_schema);

            log::debug!("View schema {view_schema:?}");

            let df = JsonDataFrame::from_slice(
                &mut paginated_df,
                og_schema.clone(),
                source_size.clone(),
                view_schema.clone(),
            );

            let source_df = DataFrameSchemaSize {
                schema: og_schema,
                size: source_size,
            };

            let view_df = JsonDataFrameView {
                data: df.data,
                schema: view_schema,
                size: DataFrameSize {
                    width: view_width,
                    height: view_height,
                },
                pagination: {
                    Pagination {
                        page_number: page,
                        page_size,
                        total_pages,
                        total_entries: view_height,
                    }
                },
                opts: opts_view,
            };

            let derived_resource = DerivedDFResource {
                resource_type: DFResourceType::Compare,
                resource_id: compare_id.clone(),
                path: format!("/compare/data_frames/{compare_id}/diff"),
            };

            let response = JsonDataFrameViewResponse {
                status: StatusMessage::resource_found(),
                data_frame: JsonDataFrameViews {
                    source: source_df,
                    view: view_df,
                },
                commit: None,
                resource: None,
                derived_resource: Some(derived_resource),
            };

            Ok(HttpResponse::Ok().json(response))
        }
        Err(OxenError::SQLParseError(sql)) => {
            log::warn!("Error parsing SQL: {sql}");
            Err(OxenHttpError::SQLParseError(sql))
        }
        Err(err) => Err(err.into()),
    }
}

async fn parse_base_head_resource(
    repo: &LocalRepository,
    base_head: &str,
) -> Result<(Commit, Commit, PathBuf), OxenHttpError> {
    log::debug!("Parsing base_head_resource: {base_head}");

    // An unparseable range stays a missing resource, since head carries the resource path as well
    // as the revision.
    let (base, head, three_dot) =
        parse_base_head(base_head).ok_or_else(|| OxenError::resource_not_found(base_head))?;
    let base = base.as_str();
    let head = head.as_str();

    // Head is a revision followed by the resource's path, and a branch name may itself contain `/`.
    let (base_commit, head_split) = tokio::try_join!(
        repositories::revisions::get_async(repo, base),
        repositories::revisions::get_by_longest_prefix_async(repo, head),
    )?;
    let base_commit = base_commit.ok_or_else(|| OxenError::RevisionNotFound(base.into()))?;
    let (head_commit, resource) = head_split
        .filter(|(_, resource)| !resource.as_os_str().is_empty())
        .ok_or_else(|| OxenError::RevisionNotFound(head.into()))?;

    log::debug!("Got head_commit: {head_commit:?}");
    log::debug!("Got resource: {resource:?}");
    let base_commit = resolve_diff_base(repo, base_commit, &head_commit, three_dot).await?;

    Ok((base_commit, head_commit, resource))
}

/// The file nodes a data frame comparison reads, each given as a revision and a path, resolved off
/// the async worker.
async fn resolve_compared_files(
    repository: &LocalRepository,
    left: (String, PathBuf),
    right: (String, PathBuf),
) -> Result<(FileNode, FileNode), OxenError> {
    let repository = repository.clone();
    tasks::spawn_blocking(move || {
        let file = |(revision, path): (String, PathBuf)| {
            let commit = repositories::revisions::get(&repository, &revision)?
                .ok_or_else(|| OxenError::RevisionNotFound(revision.into()))?;
            repositories::entries::get_file(&repository, &commit, &path)?.ok_or_else(|| {
                OxenError::ResourceNotFound(format!("{}@{}", path.display(), commit).into())
            })
        };
        Ok((file(left)?, file(right)?))
    })
    .await?
}

fn get_display_by_columns(display: Vec<TabularCompareTargetBody>) -> Vec<String> {
    let mut display_by_column = vec![];
    for d in display {
        if let Some(left) = d.left {
            display_by_column.push(format!("{left}.left"));
        }
        if let Some(right) = d.right {
            display_by_column.push(format!("{right}.right"));
        }
    }
    display_by_column
}

fn get_targets_from_req(targets: Vec<TabularCompareTargetBody>) -> Vec<String> {
    let mut out_targets: Vec<String> = vec![];
    for t in targets {
        if let Some(left) = t.left {
            out_targets.push(left);
        } else if let Some(right) = t.right {
            out_targets.push(right);
        }
    }
    out_targets
}

fn group_dir_diffs_by_dir(dir_diffs: Vec<(PathBuf, DiffEntryStatus)>) -> Vec<DirDiffTreeSummary> {
    // For attaching status to parent in response
    let mut dir_status_map: HashMap<PathBuf, DiffEntryStatus> = HashMap::new();
    for (dir, status) in dir_diffs.iter() {
        dir_status_map.insert(dir.clone(), status.clone());
    }
    // Group by parent
    let mut dir_parent_map: HashMap<PathBuf, Vec<DirDiffStatus>> = HashMap::new();
    for (dir, status) in dir_diffs {
        // Root should not be mapped to itself as a parent, but should exist in the result
        // to handle top-level changes
        if dir == Path::new("") {
            if !dir_parent_map.contains_key(&dir) {
                dir_parent_map.insert(dir.clone(), vec![]);
            }
            continue;
        }
        let parent = dir.parent().unwrap_or(Path::new(""));
        let parent = parent.to_path_buf();
        if !dir_parent_map.contains_key(&parent) {
            dir_parent_map.insert(parent.clone(), vec![]);
        }
        dir_parent_map
            .get_mut(&parent)
            .unwrap()
            .push(DirDiffStatus {
                name: dir.clone(),
                status,
            });
    }

    // If we're over the entity display limit (defaults to 10), only send back 10
    let mut dir_tree: Vec<DirDiffTreeSummary> = vec![];
    for (dir, entries) in dir_parent_map {
        let num_subdirs = entries.len();
        let can_display = num_subdirs > constants::MAX_DISPLAY_DIRS;
        let status = dir_status_map
            .get(&dir)
            .unwrap_or(&DiffEntryStatus::Modified)
            .clone();
        let cropped_entries = if can_display {
            entries[..constants::MAX_DISPLAY_DIRS].to_vec()
        } else {
            entries
        };
        let summary = DirDiffTreeSummary {
            name: dir.clone(),
            status,
            num_subdirs,
            can_display,
            children: cropped_entries,
        };
        dir_tree.push(summary);
    }

    dir_tree
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::ops::Range;

    use actix_web::http::StatusCode;
    use actix_web::test::{TestRequest, call_service, init_service, read_body};
    use actix_web::{App, web};
    use flate2::read::GzDecoder;
    use liboxen::repositories::branches;
    use liboxen::test::write_txt_file_to_path;
    use liboxen::util::fs::write_to_path;
    use liboxen::view::compare::CompareEntryResponse;
    use liboxen::view::{
        CompareEntriesResponse, ListSchemaResponse, PaginatedCommits,
        PaginatedEntryVersionsResponse, PathHistoryPage,
    };
    use liboxen::{error::OxenError, repositories};
    use tar::Archive;

    use crate::app_data::OxenAppData;
    use crate::{routes, test};

    #[actix_web::test]
    async fn test_controllers_compare_create() -> Result<(), OxenError> {
        let sync_dir = test::get_sync_dir()?;

        let namespace = "testing-namespace";
        let repo_name = "testing-repo";

        let repo = test::create_local_repo(&sync_dir, namespace, repo_name)?;

        let csv1 = "a,b,c,d\n1,2,3,4\n4,5,6,7\n9,0,1,2";
        let csv2 = "a,b,c,d\n1,2,3,4\n4,5,6,8\n0,1,9,2";

        // Range separators in a file's own name, which a file compare must keep in the path.
        let dotted_files = ["a...b.txt", "a..b.txt"];
        liboxen::test::write_txt_file_to_path(repo.path.join("file1.csv"), csv1)?;
        liboxen::test::write_txt_file_to_path(repo.path.join("file2.csv"), csv2)?;
        for file in dotted_files {
            liboxen::test::write_txt_file_to_path(repo.path.join(file), csv1)?;
        }

        repositories::add(&repo, &repo.path).await?;

        repositories::status(&repo).await?;

        let commit = repositories::commit(&repo, "commit 1")?;

        let app = init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .service(web::scope("/api/repos").configure(routes::config)),
        )
        .await;
        let app = &app;
        let get = |path: &str| {
            let uri = format!("/api/repos/{namespace}/{repo_name}/{path}");
            async move {
                let resp = call_service(app, TestRequest::get().uri(&uri).to_request()).await;
                let status = resp.status();
                let body = String::from_utf8_lossy(&read_body(resp).await).into_owned();
                (status, body, uri)
            }
        };

        // The deprecated versions route, kept until 0.72.0
        let (status, body, uri) = get("branches/main/versions/file1.csv").await;
        assert_eq!(status, StatusCode::OK, "{uri} answered {body}");
        let versions: PaginatedEntryVersionsResponse = serde_json::from_str(&body)?;
        assert_eq!(
            versions.versions.versions.len(),
            1,
            "file1.csv has one version"
        );

        // A directory under `dir` lists the changes below it, and the repository's root does with
        // no `dir`, for a branch whose own name holds `/dir/`.
        let dir_branch = "release/dir/v2";
        branches::create_checkout(&repo, dir_branch)?;
        write_to_path(repo.path.join("data/dir/sub/file3.csv"), csv1)?;
        repositories::add(&repo, &repo.path).await?;
        repositories::commit(&repo, "add a nested directory")?;
        let compare_entries = async |path: String| {
            let (status, body, uri) = get(&path).await;
            assert_eq!(status, StatusCode::OK, "{uri} answered {body}");
            let compare: CompareEntriesResponse =
                serde_json::from_str(&body).expect("the compare entries response parses");
            compare
                .compare
                .entries
                .into_iter()
                .map(|entry| entry.filename)
                .collect::<Vec<String>>()
        };
        let range = format!("main..{dir_branch}");
        assert_eq!(
            compare_entries(format!("compare/dir_entries/{range}?dir=data%2Fdir%2Fsub")).await,
            ["data/dir/sub/file3.csv"]
        );
        for path in [
            format!("compare/dir_entries/{range}"),
            format!("compare/dir_entries/{range}?dir="),
        ] {
            assert_eq!(
                compare_entries(path).await,
                ["data", "data/dir", "data/dir/sub", "data/dir/sub/file3.csv"]
            );
        }
        // The deprecated route, kept until 0.72.0
        assert_eq!(
            compare_entries(format!("compare/entries/{range}/dir/data")).await,
            ["data/dir", "data/dir/sub", "data/dir/sub/file3.csv"]
        );
        repositories::checkout(&repo, "main").await?;

        repositories::branches::create_checkout(&repo, "feature")?;
        for file in dotted_files {
            liboxen::test::write_txt_file_to_path(repo.path.join(file), csv2)?;
        }
        repositories::add(&repo, &repo.path).await?;
        repositories::commit(&repo, "change the dotted files on feature")?;

        // A file compare takes the longest revision in head, and the path after it is the file.
        let (status, _, uri) = get("compare/file/main..main/file1.csv").await;
        assert_eq!(status, StatusCode::OK, "{uri} names a file at a revision");
        // When the whole of head is a revision there is no file to compare.
        let (status, _, uri) = get("compare/file/main..main").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri} names no file");

        // The range ends right after base, so dots in the file's name stay in its path, in either
        // range syntax.
        for file in dotted_files {
            for range in ["main..feature", "main...feature"] {
                let (status, body, uri) = get(&format!("compare/file/{range}/{file}")).await;
                assert_eq!(status, StatusCode::OK, "{uri} answered {body}");
                let compare: CompareEntryResponse = serde_json::from_str(&body)?;
                assert_eq!(compare.compare.filename, file, "{uri}");
                assert_eq!(compare.compare.status, "modified", "{uri}");
            }
            // A file's history reads the dots in its name as part of its path too.
            let (status, body, uri) = get(&format!("commits/history/feature/{file}")).await;
            assert_eq!(status, StatusCode::OK, "{uri} answered {body}");
            let history: PathHistoryPage = serde_json::from_str(&body)?;
            assert_eq!(
                history.commits.len(),
                2,
                "{uri}: added on main, changed on feature"
            );
        }

        // Through the routes the server registers, a commit's entries database and dir hashes are
        // found by commit id alone, so a branch name is never resolved there, even one that looks
        // like a commit id, and no route answers for a commit's parents. A branch under `history/`
        // reaches the commit history route.
        let hex_branch = "beef";
        for branch in ["history/feature", "feature/x", hex_branch] {
            repositories::branches::create(&repo, branch, &commit.id)?;
        }
        let id = &commit.id;
        for path in [
            format!("{id}/commit_db"),
            format!("{id}/download_dir_hashes_db"),
            format!("{id}..{id}/download_dir_hashes_db"),
        ] {
            let (status, _, uri) = get(&format!("commits/{path}")).await;
            assert_eq!(status, StatusCode::OK, "{uri}");
        }
        for path in [
            "history/feature/commit_db".to_string(),
            "history/feature/parents".to_string(),
            "feature/x/commit_db".to_string(),
            "main/commit_db".to_string(),
            format!("{hex_branch}/commit_db"),
            format!("{id}/parents"),
            "main/download_dir_hashes_db".to_string(),
            format!("main..{id}/download_dir_hashes_db"),
        ] {
            let (status, _, uri) = get(&format!("commits/{path}")).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
        }

        // A branch named like a commit's id selects no other history: the dir hashes and the
        // tree nodes downloaded for the commit cover its own history, not the newer commit the
        // branch points at. Each archive's entries sit under a directory per commit or node hash.
        write_txt_file_to_path(repo.path.join("file3.csv"), csv1)?;
        repositories::add(&repo, &repo.path).await?;
        let later = repositories::commit(&repo, "commit 2")?;
        branches::create(&repo, id, &later.id)?;
        // main points at that commit, so its history and its versions of a file are the
        // commit's own, not those of the branch named like its id.
        let (status, body, uri) = get("commits/history/main").await;
        assert_eq!(status, StatusCode::OK, "{uri} answered {body}");
        let history: PaginatedCommits = serde_json::from_str(&body)?;
        let history_ids: Vec<&str> = history.commits.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(history_ids, [id.as_str()], "{uri}");
        assert_eq!(history.pagination.total_entries, 1, "{uri}");
        let (status, body, uri) = get("file_versions/a..b.txt?branch=main").await;
        assert_eq!(status, StatusCode::OK, "{uri} answered {body}");
        let versions: PaginatedEntryVersionsResponse = serde_json::from_str(&body)?;
        assert_eq!(
            versions.versions.versions.len(),
            1,
            "{uri}: feature's change to the file is not on main"
        );
        // The commit history and dir hashes routes refuse a three-dot range alike.
        let three_dot = format!("{id}...{}", later.id);
        let (status, refusal, uri) = get(&format!("commits/history/{three_dot}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} answered {refusal}");
        assert!(
            refusal.contains(&format!("use {id}..{}", later.id)),
            "{refusal}"
        );
        let (status, body, uri) = get(&format!("commits/{three_dot}/download_dir_hashes_db")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} answered {body}");
        assert_eq!(body, refusal, "{uri}");
        for path in ["compare/commits/main", "merge/main"] {
            let (status, body, uri) = get(path).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} answered {body}");
        }
        // The schemas are those of the commit the id names. HEAD is the later commit on feature,
        // whatever a branch named HEAD points at.
        branches::create(&repo, "HEAD", id)?;
        for (revision, commit_id) in [(id, id), (&"HEAD".to_string(), &later.id)] {
            let (status, body, uri) = get(&format!("schemas/{revision}")).await;
            assert_eq!(status, StatusCode::OK, "{uri} answered {body}");
            let schemas: ListSchemaResponse = serde_json::from_str(&body)?;
            assert_eq!(
                schemas.commit.map(|c| c.id).as_ref(),
                Some(commit_id),
                "{uri}"
            );
        }
        let archive_hashes = async |uri: String, hash_components: Range<usize>| {
            let resp = call_service(app, TestRequest::get().uri(&uri).to_request()).await;
            assert_eq!(resp.status(), StatusCode::OK, "{uri}");
            let body = read_body(resp).await;
            let mut archive = Archive::new(GzDecoder::new(&body[..]));
            archive
                .entries()
                .expect("the archive lists its entries")
                .map(|entry| {
                    let entry = entry.expect("the archive reads each entry");
                    let path = entry.path().expect("each entry has a path");
                    let hash: String = path
                        .iter()
                        .skip(hash_components.start)
                        .take(hash_components.len())
                        .map(|component| component.to_string_lossy())
                        .collect();
                    hash
                })
                .collect::<BTreeSet<String>>()
        };
        let repo_uri = format!("/api/repos/{namespace}/{repo_name}");
        let dir_hashes = archive_hashes(
            format!("{repo_uri}/commits/{id}/download_dir_hashes_db"),
            1..2,
        )
        .await;
        assert_eq!(dir_hashes, BTreeSet::from([id.clone()]));
        // A node's directory is the first 3 characters of its hash, then the rest.
        let nodes = archive_hashes(format!("{repo_uri}/tree/download/{id}"), 2..4).await;
        assert!(nodes.contains(id), "{nodes:?}");
        assert!(!nodes.contains(&later.id), "{nodes:?}");

        test::cleanup_repo_and_sync_dir(repo, &sync_dir)
    }
}
