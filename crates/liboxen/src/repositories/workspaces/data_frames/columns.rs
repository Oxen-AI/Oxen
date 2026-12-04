use crate::core;
use crate::core::repo_locks;
use crate::error::OxenError;
use crate::model::{Schema, Workspace};

use crate::view::JsonDataFrameViews;
use crate::view::data_frames::columns::{ColumnToDelete, ColumnToUpdate, NewColumn};

use polars::frame::DataFrame;
use std::path::{Path, PathBuf};

pub async fn add(
    workspace: &Workspace,
    file_path: &Path,
    new_column: NewColumn,
) -> Result<DataFrame, OxenError> {
    let file_path = file_path.to_path_buf();
    repo_locks::with_workspace_lock_blocking(workspace, move |workspace, _| {
        core::v_latest::workspaces::data_frames::columns::add(workspace, &file_path, &new_column)
    })
    .await
}

pub async fn update(
    workspace: &Workspace,
    file_path: &Path,
    column_to_update: ColumnToUpdate,
) -> Result<DataFrame, OxenError> {
    let file_path = file_path.to_path_buf();
    repo_locks::with_workspace_lock_blocking(workspace, move |workspace, _| {
        core::v_latest::workspaces::data_frames::columns::update(
            workspace,
            &file_path,
            &column_to_update,
        )
    })
    .await
}

pub async fn delete(
    workspace: &Workspace,
    file_path: &Path,
    column_to_delete: ColumnToDelete,
) -> Result<DataFrame, OxenError> {
    let file_path = file_path.to_path_buf();
    repo_locks::with_workspace_lock_blocking(workspace, move |workspace, _| {
        core::v_latest::workspaces::data_frames::columns::delete(
            workspace,
            &file_path,
            &column_to_delete,
        )
    })
    .await
}

pub async fn add_column_metadata(
    workspace: &Workspace,
    file_path: PathBuf,
    column: String,
    metadata: serde_json::Value,
) -> Result<Schema, OxenError> {
    repo_locks::with_workspace_lock_blocking(workspace, move |workspace, _| {
        core::v_latest::workspaces::data_frames::columns::add_column_metadata(
            &workspace.base_repo,
            workspace,
            &file_path,
            &column,
            &metadata,
        )
    })
    .await
}

/// Carry schema and column metadata staged in the workspace into the response
/// schemas, which are seeded from the *committed* schema.
pub fn update_column_schemas(new_schema: Option<Schema>, df_views: &mut JsonDataFrameViews) {
    if let Some(schema) = new_schema {
        df_views.source.schema.update_metadata_from_schema(&schema);
        df_views.view.schema.update_metadata_from_schema(&schema);
    }
}
