use crate::model::Branch;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::StatusMessage;
#[derive(Deserialize, Serialize, Debug, ToSchema)]
pub struct BranchResponse {
    #[serde(flatten)]
    pub status: StatusMessage,
    pub branch: Branch,
}

#[derive(Deserialize, Serialize, Debug, ToSchema)]
pub struct BranchNew {
    pub name: String,
}

#[derive(Deserialize, Serialize, Debug, ToSchema)]
pub struct BranchName {
    pub branch_name: String,
}

#[derive(Deserialize, Serialize, Debug, ToSchema)]
pub struct BranchNewFromBranchName {
    pub new_name: String,
    pub from_name: String,
}

#[derive(Deserialize, Serialize, Debug, ToSchema)]
pub struct BranchNewFromCommitId {
    pub new_name: String,
    pub commit_id: String,
}

#[derive(Deserialize, Serialize, Debug, Default, ToSchema)]
#[serde(default)]
pub struct BranchUpdate {
    pub commit_id: String,
    /// The head the caller read before deciding to move the branch. When set, the server moves
    /// the branch only if it is still there, and refuses with HTTP 409 otherwise.
    pub expected_commit_id: Option<String>,
}

#[derive(Deserialize, Serialize, Debug, ToSchema)]
pub struct BranchRemoteMerge {
    pub client_commit_id: String,
    pub server_commit_id: String,
}

#[derive(Serialize, Deserialize, Debug, ToSchema)]
pub struct ListBranchesResponse {
    #[serde(flatten)]
    pub status: StatusMessage,
    pub branches: Vec<Branch>,
}
