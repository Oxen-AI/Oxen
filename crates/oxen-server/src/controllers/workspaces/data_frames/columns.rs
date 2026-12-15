use std::path::PathBuf;

use crate::errors::OxenHttpError;
use crate::helpers::get_repo_async;
use crate::params::{app_data, path_param};

use actix_web::{HttpRequest, HttpResponse, web};
use liboxen::core::repo_locks;
use liboxen::error::StringError;
use liboxen::model::Schema;
use liboxen::model::data_frame::DataFrameSchemaSize;
use liboxen::opts::DFOpts;
use liboxen::repositories::data_frames::schemas::get_staged_schema_with_staged_db_manager_async;
use liboxen::repositories::workspaces;
use liboxen::repositories::workspaces::data_frames::columns;
use liboxen::repositories::workspaces::data_frames::is_indexed_async;
use liboxen::view::data_frames::columns::{ColumnToDelete, ColumnToUpdate, NewColumn};
use liboxen::view::json_data_frame_view::JsonDataFrameColumnResponse;
use liboxen::view::{
    JsonDataFrameView, JsonDataFrameViews, StatusMessage, StatusMessageDescription,
};
use serde::Deserialize;
use serde_json::{Value, json};
use utoipa::IntoParams;

pub async fn create(req: HttpRequest, body: String) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;

    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;
    let file_path = PathBuf::from(path_param(&req, "path")?);

    let mut body_json: Value = serde_json::from_str(&body).map_err(|_err| {
        OxenHttpError::BadRequest("Failed to parse NewColumn from request body".into())
    })?;

    if let Some(obj) = body_json.as_object_mut() {
        if let Some(dtype_value) = obj.remove("dtype") {
            obj.insert("data_type".to_string(), dtype_value);
        }
    } else {
        return Err(OxenHttpError::BadRequest(
            "Request body is not a valid JSON object".into(),
        ));
    }

    let new_column: NewColumn = serde_json::from_value(body_json)?;

    log::info!(
        "create column {namespace}/{repo_name} for file {file_path:?} on in workspace id {workspace_id}"
    );
    log::debug!("create column with data {new_column:?}");

    // Get the workspace
    let Some(workspace) = workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    // Make sure the data frame is indexed
    if !is_indexed_async(&workspace, &file_path).await? {
        return Err(OxenHttpError::DatasetNotIndexed(file_path.into()));
    }

    let column_df = columns::add(&workspace, &file_path, new_column).await?;

    let opts = DFOpts::empty();
    let column_schema = Schema::from_polars(column_df.schema());
    let column_df_source = DataFrameSchemaSize::from_df(&column_df, &column_schema);
    let column_df_view = JsonDataFrameView::from_df_opts(column_df, column_schema, &opts).await?;
    let df_views = JsonDataFrameViews {
        source: column_df_source,
        view: column_df_view,
    };

    let response = JsonDataFrameColumnResponse {
        data_frame: df_views,
        commit: None,
        derived_resource: None,
        status: StatusMessage::resource_found(),
        resource: None,
    };

    Ok(HttpResponse::Ok().json(response))
}

/// The column a request changes
#[derive(Deserialize, Debug, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ColumnQuery {
    /// Name of the column
    #[param(example = "label")]
    column: String,
}

pub async fn delete(req: HttpRequest) -> Result<HttpResponse, OxenHttpError> {
    let column = path_param(&req, "column_name")
        .map_err(|_| OxenHttpError::BadRequest("Column name missing in path parameters".into()))?
        .to_string();
    delete_column(req, web::Query(ColumnQuery { column })).await
}

/// Delete a workspace data frame's column the query gives
#[utoipa::path(
    delete,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/data_frames/columns/resource/{path}",
    description = "Delete a column from an indexed data frame in a workspace. Staged into the workspace, so no commit is required.",
    tag = "Workspace Data Frames",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "ID or name of the workspace", example = "b3f27f05-0955-4076-805f-39575853b27b"),
        ("path" = String, Path, description = "Path to the data frame within the repository", example = "annotations/train.csv"),
        ColumnQuery,
    ),
    responses(
        (status = 200, description = "Column deleted, with the data frame's new schema", body = JsonDataFrameColumnResponse),
        (status = 400, description = "The data frame is not indexed in the workspace, or the column could not be deleted"),
        (status = 404, description = "Repository or workspace not found")
    )
)]
pub async fn delete_column(
    req: HttpRequest,
    query: web::Query<ColumnQuery>,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;

    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;
    let file_path = PathBuf::from(path_param(&req, "path")?);

    let column_to_delete = ColumnToDelete {
        name: query.into_inner().column,
    };

    log::info!(
        "Delete column {namespace}/{repo_name} for file {file_path:?} on in workspace id {workspace_id}"
    );
    log::debug!("create column with data {column_to_delete:?}");

    // Get the workspace
    let Some(workspace) = workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    // Make sure the data frame is indexed
    if !is_indexed_async(&workspace, &file_path).await? {
        return Err(OxenHttpError::DatasetNotIndexed(file_path.into()));
    }

    let column_df = match columns::delete(&workspace, &file_path, column_to_delete).await {
        Ok(df) => df,
        Err(e) => {
            log::warn!("Error deleting column: {e:?}");
            return Err(OxenHttpError::BasicError(StringError::from(e.to_string())));
        }
    };

    let opts = DFOpts::empty();
    let column_schema = Schema::from_polars(column_df.schema());
    let column_df_source = DataFrameSchemaSize::from_df(&column_df, &column_schema);
    let column_df_view = JsonDataFrameView::from_df_opts(column_df, column_schema, &opts).await?;

    let df_views = JsonDataFrameViews {
        source: column_df_source,
        view: column_df_view,
    };

    let response = JsonDataFrameColumnResponse {
        data_frame: df_views,
        commit: None,
        derived_resource: None,
        status: StatusMessage::resource_found(),
        resource: None,
    };

    Ok(HttpResponse::Ok().json(response))
}

pub async fn update(req: HttpRequest, body: String) -> Result<HttpResponse, OxenHttpError> {
    let column = path_param(&req, "column_name")
        .map_err(|_| OxenHttpError::BadRequest("Column name missing in path parameters".into()))?
        .to_string();
    update_column(req, web::Query(ColumnQuery { column }), body).await
}

/// Change a workspace data frame's column the query gives
#[utoipa::path(
    put,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/data_frames/columns/resource/{path}",
    description = "Rename a column of an indexed data frame in a workspace, change its data type, or replace its metadata. Staged into the workspace, so no commit is required.",
    tag = "Workspace Data Frames",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "ID or name of the workspace", example = "b3f27f05-0955-4076-805f-39575853b27b"),
        ("path" = String, Path, description = "Path to the data frame within the repository", example = "annotations/train.csv"),
        ColumnQuery,
    ),
    request_body(
        content = Object,
        description = "The column's new name (`new_name`, or `name`), its new data type (`new_data_type`, or `dtype`), and the metadata to store on it, each optional.",
        example = json!({
            "new_name": "category",
            "new_data_type": "str",
            "metadata": { "_oxen": { "render": { "func": "image" } } }
        })
    ),
    responses(
        (status = 200, description = "Column updated, with the data frame's new schema", body = JsonDataFrameColumnResponse),
        (status = 400, description = "Invalid request body, or the data frame is not indexed in the workspace"),
        (status = 404, description = "Repository or workspace not found")
    )
)]
pub async fn update_column(
    req: HttpRequest,
    query: web::Query<ColumnQuery>,
    body: String,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;

    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;
    let file_path = PathBuf::from(path_param(&req, "path")?);
    let column_name = query.into_inner().column;

    let mut body_json: Value = serde_json::from_str(&body).map_err(|_err| {
        OxenHttpError::BadRequest("Failed to parse request body into JSON".into())
    })?;

    let Some(obj) = body_json.as_object_mut() else {
        return Err(OxenHttpError::BadRequest(
            "Request body is not a valid JSON object".into(),
        ));
    };
    if let Some(name_value) = obj.remove("name") {
        obj.insert("new_name".to_string(), name_value);
    }
    if let Some(dtype_value) = obj.remove("dtype") {
        obj.insert("new_data_type".to_string(), dtype_value);
    }
    obj.insert("name".to_string(), json!(column_name));
    let metadata_json = obj.remove("metadata");

    let column_to_update: ColumnToUpdate = serde_json::from_value(body_json).map_err(|_err| {
        OxenHttpError::BadRequest(
            "Failed to parse ColumnToUpdate from modified request body".into(),
        )
    })?;

    log::info!(
        "Update column {namespace}/{repo_name} for file {file_path:?} on in workspace id {workspace_id}"
    );
    log::debug!("update column with data {column_to_update:?}");

    // Get the workspace
    let Some(workspace) = workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    // Make sure the data frame is indexed
    if !is_indexed_async(&workspace, &file_path).await? {
        return Err(OxenHttpError::DatasetNotIndexed(file_path.into()));
    }

    // The metadata write stages against the column's current name, so it runs ahead of a rename.
    if let Some(metadata) = metadata_json {
        columns::add_column_metadata(&workspace, file_path.clone(), column_name, metadata).await?;
    }
    let column_df = columns::update(&workspace, &file_path, column_to_update).await?;

    let opts = DFOpts::empty();
    let column_schema = Schema::from_polars(column_df.schema());
    let column_df_source = DataFrameSchemaSize::from_df(&column_df, &column_schema);
    let column_df_view = JsonDataFrameView::from_df_opts(column_df, column_schema, &opts).await?;

    let mut df_views = JsonDataFrameViews {
        source: column_df_source,
        view: column_df_view,
    };

    let new_schema =
        get_staged_schema_with_staged_db_manager_async(&workspace.workspace_repo, &file_path)
            .await?;
    columns::update_column_schemas(new_schema, &mut df_views);

    let response = JsonDataFrameColumnResponse {
        data_frame: df_views,
        commit: None,
        derived_resource: None,
        status: StatusMessage::resource_found(),
        resource: None,
    };

    Ok(HttpResponse::Ok().json(response))
}

#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/workspaces/{workspace_id}/data_frames/columns/schema/metadata/{path}",
    description = "Set the metadata on a single column of a data frame, the HTTP equivalent of `oxen schemas add <path> -c <column> -m '{...}'`. Staged into the workspace, so no commit is required. Replaces that column's existing metadata wholesale.",
    tag = "Workspace Data Frames",
    params(
        ("namespace" = String, Path, description = "Namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "Name of the repository", example = "ImageNet-1k"),
        ("workspace_id" = String, Path, description = "ID or name of the workspace", example = "b3f27f05-0955-4076-805f-39575853b27b"),
        ("path" = String, Path, description = "Path to the data frame within the repository", example = "annotations/train.csv"),
    ),
    request_body(
        content = Object,
        description = "The column to annotate and the metadata to store on it. `_oxen.render.func` controls how oxen renders the column's values.",
        example = json!({
            "column_name": "file",
            "metadata": { "_oxen": { "render": { "func": "image" } } }
        })
    ),
    responses(
        (status = 200, description = "Column metadata updated", body = StatusMessage),
        (status = 400, description = "Invalid request body, missing `column_name`, the path is not a tabular data frame, or the column does not exist in the schema"),
        (status = 404, description = "Repository, workspace, or data frame not found"),
        (status = 409, description = "The data frame is staged for removal in this workspace")
    )
)]
pub async fn add_column_metadata(
    req: HttpRequest,
    body: String,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;

    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let workspace_id = path_param(&req, "workspace_id")?.to_string();
    let path = path_param(&req, "path")?.to_string();
    let repo = get_repo_async(app_data, &namespace, &repo_name).await?;
    let _write = repo_locks::begin_write(&repo)?;

    let Some(workspace) = workspaces::get_async(&repo, &workspace_id).await? else {
        return Ok(HttpResponse::NotFound()
            .json(StatusMessageDescription::workspace_not_found(workspace_id)));
    };

    let mut parsed_json: serde_json::Value = serde_json::from_str(&body)?;

    // Extract the column_name and metadata from the parsed JSON
    let column_name = parsed_json["column_name"]
        .as_str()
        .ok_or_else(|| OxenHttpError::BasicError("column_name is required".into()))?
        .to_string();
    let column_metadata = parsed_json
        .get_mut("metadata")
        .map(serde_json::Value::take)
        .unwrap_or_default();

    columns::add_column_metadata(&workspace, path.into(), column_name, column_metadata).await?;

    Ok(HttpResponse::Ok().json(StatusMessage::resource_updated()))
}
