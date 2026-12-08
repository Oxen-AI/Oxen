use crate::core::db::data_frames::df_db::with_hardened_query_conn;
use crate::core::df::{sql, tabular};
use crate::error::OxenError;
use crate::model::ParsedResource;
use crate::model::data_frame::{DataFrameSchemaSize, DataFrameSlice, DataFrameSliceSchemas};
use crate::model::metadata::generic_metadata::GenericMetadata;
use crate::model::{Commit, DataFrameSize, EntryDataType, LocalRepository, Schema};
use crate::opts::DFOpts;
use crate::repositories;
use crate::tasks;
use polars::prelude::IntoLazy as _;

use std::path::Path;

pub mod schemas;

pub async fn get_slice(
    repo: &LocalRepository,
    resource: &ParsedResource,
    path: &Path,
    opts: &DFOpts,
) -> Result<DataFrameSlice, OxenError> {
    let commit = match &resource.workspace {
        Some(ws) => ws.commit.clone(),
        None => resource
            .commit
            .clone()
            .ok_or_else(|| OxenError::basic_str("Commit not found"))?,
    };

    let file_node = match &resource.workspace {
        Some(workspace) => repositories::workspaces::files::get_file(workspace, path).await?,
        None => repositories::tree::get_file_by_path_async(repo, &commit, path).await?,
    }
    .ok_or_else(|| OxenError::path_does_not_exist(path))?;

    log::debug!("get_slice file_node {file_node:?}");

    let metadata = match file_node.metadata() {
        Some(GenericMetadata::MetadataTabular(metadata)) => metadata.tabular.clone(),
        // Only a tabular node is expected to carry tabular metadata, so any other node type means
        // the caller asked for a data frame view of a file that is not one. A tabular node with no
        // metadata is the damaged case, and names itself separately.
        _ if *file_node.data_type() != EntryDataType::Tabular => {
            return Err(OxenError::InvalidFileType(
                format!(
                    "{} is a {} file, which cannot be read as a data frame",
                    path.display(),
                    file_node.data_type()
                )
                .into(),
            ));
        }
        _ => {
            return Err(OxenError::TabularFileMissingMetadata(
                path.to_path_buf().into(),
            ));
        }
    };
    log::debug!("get_slice metadata {metadata:?}");

    let source_schema = metadata.schema;
    let data_frame_size = DataFrameSize {
        width: metadata.width,
        height: metadata.height,
    };

    // A query runs on the queryable index of `commit`, which is built from the commit's file, so it
    // runs only when the file read is the commit's, not one a workspace replaced it with.
    if let Some(sql) = &opts.sql
        && (resource.workspace.is_none()
            || repositories::tree::get_file_by_path_async(repo, &commit, path)
                .await?
                .is_some_and(|committed| committed.hash() == file_node.hash()))
    {
        match handle_sql_querying(
            repo,
            &commit,
            path,
            sql.clone(),
            opts,
            &data_frame_size,
            &source_schema,
        )
        .await
        {
            Ok(slice) => return Ok(slice),
            // A frame nobody has indexed yet has no table to query, so it is paged whole.
            Err(OxenError::QueryableWorkspaceNotFound) => {}
            Err(err) => return Err(err),
        }
    }
    // A query not run above has no table to run on, so it is left out here rather than counted as a
    // filter that sized the view.
    let opts = &DFOpts {
        sql: None,
        ..opts.clone()
    };
    // Read the data frame from the version path
    let version_store = repo.version_store();
    let df = tabular::read_version_df(
        &version_store,
        *file_node.hash(),
        file_node.num_bytes(),
        file_node.extension(),
        opts,
    )
    .await?;
    log::debug!("get_slice df {:?}", df.height());

    // Check what the view height is
    let view_height = if opts.has_filter_transform() {
        df.height()
    } else {
        data_frame_size.height
    };

    // Update the schema metadata from the source schema
    let mut slice_schema = Schema::from_polars(df.schema());
    slice_schema.update_metadata_from_schema(&source_schema);
    log::debug!("get_slice slice_schema {slice_schema:?}");
    // Return a DataFrameSlice
    Ok(DataFrameSlice {
        schemas: DataFrameSliceSchemas {
            source: DataFrameSchemaSize {
                size: data_frame_size,
                schema: source_schema,
            },
            slice: DataFrameSchemaSize {
                size: DataFrameSize {
                    width: df.width(),
                    height: view_height,
                },
                schema: slice_schema,
            },
        },
        slice: df,
        total_entries: view_height,
    })
}

/// Runs `sql` on the indexed copy of the data frame at `path`, failing with
/// `QueryableWorkspaceNotFound` when no workspace holds one.
async fn handle_sql_querying(
    repo: &LocalRepository,
    commit: &Commit,
    path: &Path,
    sql: String,
    opts: &DFOpts,
    data_frame_size: &DataFrameSize,
    source_schema: &Schema,
) -> Result<DataFrameSlice, OxenError> {
    // Finding the queryable workspace opens DuckDB to check the index, and the query reads it.
    // Both are sync DB/filesystem work, so run them as one blocking unit off the worker.
    let query_repo = repo.clone();
    let query_commit = commit.clone();
    let query_path = path.to_path_buf();
    let df = tasks::spawn_blocking(move || -> Result<_, OxenError> {
        let workspace =
            crate::core::v_latest::workspaces::data_frames::get_queryable_data_frame_workspace(
                &query_repo,
                &query_path,
                &query_commit,
            )?;
        let db_path = repositories::workspaces::data_frames::duckdb_path(&workspace, &query_path);
        // No opts: `collect_with_opts` below paginates this path in polars. Passing
        // them here would apply the page twice, in SQL and then again on the page.
        let df = with_hardened_query_conn(&db_path, |conn| sql::query_df(conn, sql, None))?;
        Ok(df)
    })
    .await??;
    log::debug!("handle_sql_querying got df {df:?}");
    let paginated_df = tabular::collect_with_opts(df.clone().lazy(), opts.clone()).await?;

    let mut slice_schema = Schema::from_polars(df.schema());
    slice_schema.update_metadata_from_schema(source_schema);

    Ok(DataFrameSlice {
        schemas: DataFrameSliceSchemas {
            source: DataFrameSchemaSize {
                size: data_frame_size.clone(),
                schema: source_schema.clone(),
            },
            slice: DataFrameSchemaSize {
                size: DataFrameSize {
                    width: paginated_df.width(),
                    height: paginated_df.height(),
                },
                schema: slice_schema,
            },
        },
        slice: paginated_df,
        total_entries: df.height(),
    })
}
