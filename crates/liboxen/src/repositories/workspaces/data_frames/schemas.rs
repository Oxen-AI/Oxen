use crate::constants::TABLE_NAME;
use crate::core;
use crate::core::db::data_frames::df_db::{self, with_df_db_manager};
use crate::core::repo_locks;
use crate::error::OxenError;
use crate::model::{Schema, Workspace};
use crate::repositories;

use std::path::Path;

pub fn get_by_path(workspace: &Workspace, path: impl AsRef<Path>) -> Result<Schema, OxenError> {
    let file_path = path.as_ref();
    let staged_db_path = repositories::workspaces::data_frames::duckdb_path(workspace, file_path);
    let df_schema = with_df_db_manager(&staged_db_path, |manager| {
        manager.with_conn(|conn| Ok(df_db::get_schema(conn, TABLE_NAME)?))
    })?;
    Ok(df_schema)
}

/// Stage `metadata` as `file_path`'s schema metadata, waiting for `workspace`'s lock.
pub async fn add_schema_metadata(
    workspace: &Workspace,
    file_path: &Path,
    metadata: serde_json::Value,
) -> Result<Schema, OxenError> {
    let file_path = file_path.to_path_buf();
    repo_locks::with_workspace_lock_blocking(workspace, move |workspace, _| {
        core::v_latest::workspaces::data_frames::schemas::add_schema_metadata(
            &workspace.base_repo,
            workspace,
            &file_path,
            &metadata,
        )
    })
    .await
}

pub(crate) use crate::core::v_latest::workspaces::data_frames::schemas::update_schema;
