use polars::prelude::DataFrame;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::model::DataFrameSize;
use crate::model::merkle_tree::node::FileNode;
use crate::model::metadata::generic_metadata::GenericMetadata;

// THE DIFFERENCE BETWEEN WRAPPER AND SUMMARY IS JUST THE KEY NAME IN THE JSON RESPONSE
#[derive(Deserialize, Serialize, Debug, Clone, ToSchema)]
pub struct TabularDiffWrapper {
    pub tabular: TabularDiffSummaryImpl,
}

#[derive(Deserialize, Serialize, Debug, Clone, ToSchema)]
pub struct TabularDiffSummary {
    pub summary: TabularDiffSummaryImpl,
}

// Impl is so that we can wrap the json response in the "tabular" field to make summaries easier to distinguish
#[derive(Deserialize, Serialize, Debug, Clone, ToSchema)]
pub struct TabularDiffSummaryImpl {
    pub num_added_rows: usize,
    pub num_added_cols: usize,
    pub num_removed_rows: usize,
    pub num_removed_cols: usize,
    pub schema_has_changed: bool,
}

impl TabularDiffSummary {
    pub fn to_wrapper(&self) -> TabularDiffWrapper {
        TabularDiffWrapper {
            tabular: self.summary.clone(),
        }
    }
}

impl TabularDiffWrapper {
    /// The rows and columns added and removed by the sizes recorded for each file, or `None` when
    /// one has no size recorded, as when it did not parse as a table when it was added.
    pub fn from_file_nodes(
        base_entry: &Option<FileNode>,
        head_entry: &Option<FileNode>,
    ) -> Option<TabularDiffWrapper> {
        let size = |entry: &Option<FileNode>| match entry {
            Some(node) => match node.metadata() {
                Some(GenericMetadata::MetadataTabular(metadata)) => Some(DataFrameSize {
                    height: metadata.tabular.height,
                    width: metadata.tabular.width,
                }),
                _ => None,
            },
            None => Some(DataFrameSize {
                height: 0,
                width: 0,
            }),
        };
        let (base_size, head_size) = (size(base_entry)?, size(head_entry)?);
        Some(TabularDiffWrapper {
            tabular: TabularDiffSummaryImpl {
                num_added_rows: head_size.height.saturating_sub(base_size.height),
                num_added_cols: head_size.width.saturating_sub(base_size.width),
                num_removed_rows: base_size.height.saturating_sub(head_size.height),
                num_removed_cols: base_size.width.saturating_sub(head_size.width),
                // TODO - this can be made less naive
                schema_has_changed: base_entry.is_some()
                    && head_entry.is_some()
                    && base_size.width != head_size.width,
            },
        })
    }

    pub fn maybe_get_size(df: &Option<DataFrame>) -> Option<DataFrameSize> {
        df.as_ref().map(|df| DataFrameSize {
            height: df.height(),
            width: df.width(),
        })
    }

    pub fn schema_has_changed(base_df: &Option<DataFrame>, head_df: &Option<DataFrame>) -> bool {
        if base_df.is_none() && head_df.is_none() {
            return false;
        }

        if let Some(base_df) = base_df
            && let Some(head_df) = head_df
        {
            return TabularDiffWrapper::schema_has_changed_df(base_df, head_df);
        }

        // if we get here, one of the dataframes is None and the other is not
        true
    }

    fn schema_has_changed_df(base_df: &DataFrame, head_df: &DataFrame) -> bool {
        let base_schema = base_df.schema();
        let head_schema = head_df.schema();

        // compare the schemas
        base_schema != head_schema
    }
}
