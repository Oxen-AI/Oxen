use std::path::{Path, PathBuf};

use crate::core::db::data_frames::DataFrameError;
use crate::core::df::tabular;
use crate::model::LocalRepository;
use crate::opts::DFOpts;
use crate::repositories;
use crate::repositories::workspaces::data_frames::{
    get_queryable_data_frame_workspace, index_in_read_only_workspace,
};
use crate::{core::db::data_frames::df_db, error::OxenError};
use polars::frame::DataFrame;

pub async fn query_df_from_repo(
    sql: String,
    repo: &LocalRepository,
    path: &PathBuf,
    opts: &DFOpts,
) -> Result<DataFrame, OxenError> {
    let commit = repositories::commits::head_commit(repo)?;

    // A read-only workspace at the commit that holds no usable index of the frame, such as one
    // that indexed another frame or one an older release let stage this one, gets it indexed again.
    let workspace = match get_queryable_data_frame_workspace(repo, path, &commit) {
        Ok(workspace) => workspace,
        Err(OxenError::QueryableWorkspaceNotFound) => {
            index_in_read_only_workspace(repo, &commit, path).await?
        }
        Err(e) => return Err(e),
    };

    let db_path = repositories::workspaces::data_frames::duckdb_path(&workspace, path);
    let df = df_db::with_hardened_query_conn(&db_path, |conn| query_df(conn, sql, Some(opts)))?;

    // If we are doing this from the CLI, we don't want to export the hidden Oxen columns
    let df = tabular::strip_excluded_cols(df)?;
    Ok(df)
}

pub fn query_df(
    conn: &duckdb::Connection,
    sql: String,
    opts: Option<&DFOpts>,
) -> Result<DataFrame, DataFrameError> {
    let df = df_db::select_str(conn, &sql, opts)?;

    Ok(df)
}

pub fn export_df(
    conn: &duckdb::Connection,
    sql: String,
    opts: Option<&DFOpts>,
    tmp_path: &Path,
) -> Result<(), DataFrameError> {
    df_db::export(conn, &sql, opts, tmp_path)
}
