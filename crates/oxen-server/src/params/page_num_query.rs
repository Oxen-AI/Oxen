use serde::Deserialize;
use utoipa::IntoParams;

#[derive(Deserialize, Debug, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct PageNumQuery {
    /// Page number for pagination (starts at 1)
    pub page: Option<usize>,
    /// Page size for pagination
    pub page_size: Option<usize>,
}

#[derive(Deserialize, Debug, IntoParams)]
pub struct PageNumVersionQuery {
    pub page: Option<usize>,
    pub page_size: Option<usize>,
    pub api_version: Option<String>,
    /// Depth of nested directory traversal. 0 = current directory only (default), 1 = include immediate children, -1 = every level.
    pub depth: Option<isize>,
    /// Sort entries by "name" (default) or "date" (latest commit timestamp).
    pub sort_by: Option<String>,
    /// Reverse the sort order. Default is false (ascending).
    pub reverse: Option<bool>,
}
