use actix_multipart::MultipartError;
use actix_web::http::StatusCode;
use actix_web::http::header::CACHE_CONTROL;
use actix_web::{HttpResponse, error};
use derive_more::{Display, Error};
use liboxen::constants;
use liboxen::core::db::data_frames::DataFrameError;
use liboxen::core::db::merkle_node::merkle_node_db::MerkleDbError;
use liboxen::error::{OxenError, PathBufError, StringError};
use liboxen::model::{Branch, Workspace};
use liboxen::view::http::{
    ERROR_VERSION_BLOB_MISSING, MSG_BAD_REQUEST, MSG_CONFLICT, MSG_INTERNAL_SERVER_ERROR,
    MSG_RESOURCE_ALREADY_EXISTS, MSG_RESOURCE_GONE, MSG_RESOURCE_NOT_FOUND, MSG_UPDATE_REQUIRED,
    STATUS_ERROR,
};
use liboxen::view::{SQLParseError, StatusMessage, StatusMessageDescription};

use serde_json::json;
use std::io;

#[derive(Debug)]
pub struct WorkspaceBranch {
    pub workspace: Workspace,
    pub branch: Branch,
}

impl std::fmt::Display for WorkspaceBranch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "WorkspaceBranch(workspace={:?}, branch={})",
            self.workspace, self.branch
        )
    }
}

impl std::error::Error for WorkspaceBranch {}

#[derive(Debug, Display, Error)]
pub enum OxenHttpError {
    InternalServerError,
    BadRequest(StringError),
    /// An upload larger than the server takes, with a reason that tells the client what to send
    /// instead. Answered with HTTP 413.
    PayloadTooLarge(StringError),
    MultipartError(MultipartError),
    NotFound,
    AppDataDoesNotExist,
    PathParamDoesNotExist(StringError),
    SQLParseError(StringError),
    NotQueryable,
    DatasetNotIndexed(PathBufError),
    DatasetAlreadyIndexed(PathBufError),
    UpdateRequired(StringError),
    MigrationRequired(StringError),
    WorkspaceBehind(Box<WorkspaceBranch>),
    BasicError(StringError),
    FailedToReadRequestPayload,
    /// The client reset its connection before its request finished, so the server stopped short of
    /// answering it. Answered with HTTP 499, which the client never receives.
    ClientDisconnected,

    // Translate OxenError to OxenHttpError
    InternalOxenError(OxenError),

    // External
    ActixError(actix_web::Error),
    SerdeError(serde_json::Error),
}

// Convert into its [`OxenError`] wrapper and treat it as an [`OxenHttpError::InternalOxenError`].
impl From<DataFrameError> for OxenHttpError {
    fn from(error: DataFrameError) -> Self {
        Self::InternalOxenError(error.into())
    }
}

impl From<OxenError> for OxenHttpError {
    fn from(error: OxenError) -> Self {
        OxenHttpError::InternalOxenError(error)
    }
}

// Convert into its [`OxenError`] wrapper and treat it as an [`OxenHttpError::InternalOxenError`].
impl From<io::Error> for OxenHttpError {
    fn from(error: io::Error) -> Self {
        OxenHttpError::InternalOxenError(OxenError::IO(error))
    }
}

impl From<actix_web::Error> for OxenHttpError {
    fn from(error: actix_web::Error) -> Self {
        OxenHttpError::ActixError(error)
    }
}

impl From<serde_json::Error> for OxenHttpError {
    fn from(error: serde_json::Error) -> Self {
        OxenHttpError::SerdeError(error)
    }
}

impl From<std::string::FromUtf8Error> for OxenHttpError {
    fn from(error: std::string::FromUtf8Error) -> Self {
        OxenHttpError::BadRequest(StringError::new(error.to_string()))
    }
}

impl error::ResponseError for OxenHttpError {
    // NOTICE: We are **NOT** using the status_code() method in error_response().
    //
    //         We instead have opted to directly implement the OxenHttpError -> HTTP status code
    //         mapping directly in the error_response() creation method.
    //
    //         Do not add a `status_code()` method definition here :)

    /// Log level tracks who caused the failure: `error!` for a server-side defect, `warn!` for a
    /// request the client got wrong, `debug!` only when there is no identifying detail worth
    /// recording. `error!` is what reaches Sentry as an issue and `debug!` is filtered out in
    /// production, so a 4xx arm at `error!` turns ordinary client traffic into alerts, and a
    /// named-resource miss at `debug!` leaves nothing to debug from. A server-side defect a retry
    /// cannot get past, such as a lost version file, is a 4xx and still logged at `error!`.
    fn error_response(&self) -> HttpResponse {
        log::debug!("OxenHttpError: {self:?}");
        match self {
            OxenHttpError::InternalServerError => {
                // Silent: this variant carries no detail, so the failure is reported before it
                // is constructed, either at the construction site or by the callee.
                HttpResponse::InternalServerError().json(StatusMessage::internal_server_error())
            }
            OxenHttpError::MultipartError(_) => {
                HttpResponse::BadRequest().json(StatusMessage::bad_request())
            }
            OxenHttpError::FailedToReadRequestPayload => HttpResponse::BadRequest().json(
                StatusMessageDescription::bad_request("Failed to read request payload"),
            ),
            OxenHttpError::ClientDisconnected => {
                log::info!("Client reset its connection before its request finished");
                // 499 Client Closed Request. http accepts any code from 100 to 999.
                let client_closed_request =
                    StatusCode::from_u16(499).unwrap_or(StatusCode::BAD_REQUEST);
                HttpResponse::build(client_closed_request).finish()
            }
            OxenHttpError::PayloadTooLarge(desc) => {
                tracing::warn!(
                    exception.message = %desc,
                    "Refused an upload larger than the server takes"
                );
                HttpResponse::PayloadTooLarge()
                    .json(StatusMessageDescription::bad_request(desc.to_string()))
            }
            OxenHttpError::BadRequest(desc) => {
                let error_json = json!({
                    "error": {
                        "type": "bad_request",
                        "title":
                            "Bad Request",
                        "detail":
                            desc.to_string()
                    },
                    "status": STATUS_ERROR,
                    "status_message": MSG_BAD_REQUEST,
                });
                HttpResponse::BadRequest().json(error_json)
            }
            OxenHttpError::SQLParseError(query) => {
                HttpResponse::BadRequest().json(SQLParseError::new(query.to_string()))
            }
            OxenHttpError::AppDataDoesNotExist => {
                log::error!("AppData does not exist");
                HttpResponse::BadRequest().json(StatusMessage::bad_request())
            }
            OxenHttpError::PathParamDoesNotExist(param) => {
                log::error!(
                    "Param {param} does not exist in resource path, make sure it matches in routes.rs"
                );
                HttpResponse::BadRequest().json(StatusMessage::bad_request())
            }
            OxenHttpError::NotFound => {
                HttpResponse::NotFound().json(StatusMessage::resource_not_found())
            }
            OxenHttpError::NotQueryable => {
                let error_json = json!({
                    "error": {
                        "type": "not_queryable",
                        "title": "DataFrame is too large.",
                        "detail": format!("This DataFrame is too large to query. Upgrade your plan to query larger DataFrames larger than {}", constants::MAX_QUERYABLE_ROWS),
                    },
                    "status": STATUS_ERROR,
                    "status_message": MSG_BAD_REQUEST,
                });
                HttpResponse::BadRequest().json(error_json)
            }
            OxenHttpError::DatasetNotIndexed(path) => {
                let error_json = json!({
                    "error": {
                        "type": "dataset_not_indexed",
                        "title":
                            "Dataset must be indexed.",
                        "detail":
                            format!("This dataset {} is not yet indexed for SQL and NLP querying.", path),
                    },
                    "status": STATUS_ERROR,
                    "status_message": MSG_BAD_REQUEST,
                });
                HttpResponse::BadRequest().json(error_json)
            }
            OxenHttpError::BasicError(error) => {
                let error_json = json!({
                    "error": {
                        "type": "basic_error",
                        "title": "Basic error",
                        "detail": format!("{}", error)
                    },
                    "status": STATUS_ERROR,
                    "status_message": MSG_BAD_REQUEST,
                });
                HttpResponse::BadRequest().json(error_json)
            }
            OxenHttpError::WorkspaceBehind(workspace_branch) => {
                let workspace = &workspace_branch.workspace;
                let branch = &workspace_branch.branch;
                let error_json = json!({
                    "error": {
                        "type": MSG_CONFLICT,
                        "title": "Workspace is behind",
                        "detail": format!("This workspace '{}' is behind on branch '{}' commit {} < {}", workspace.id, branch.name, workspace.commit.id, branch.commit_id)
                    },
                    "status": STATUS_ERROR,
                    "status_message": MSG_CONFLICT,
                });

                HttpResponse::Conflict().json(error_json)
            }
            OxenHttpError::DatasetAlreadyIndexed(path) => {
                let error_json = json!({
                    "error": {
                        "type": "dataset_already_indexed",
                        "title":
                            "Dataset is already indexed.",
                        "detail":
                            format!("This dataset {} is already indexed for SQL and NLP querying.", path),
                    },
                    "status": STATUS_ERROR,
                    "status_message": MSG_RESOURCE_ALREADY_EXISTS,
                });
                HttpResponse::BadRequest().json(error_json)
            }
            OxenHttpError::ActixError(error) => {
                let status = error.as_response_error().status_code();
                if status.is_server_error() {
                    log::error!("Actix error: {error}");
                    HttpResponse::build(status).json(StatusMessage::internal_server_error())
                } else {
                    log::warn!("Request rejected before it reached a handler: {error}");
                    let error_json = json!({
                        "error": {
                            "type": "bad_request",
                            "title": "Bad Request",
                            "detail": format!("{error}"),
                        },
                        "status": STATUS_ERROR,
                        "status_message": MSG_BAD_REQUEST,
                    });
                    HttpResponse::build(status).json(error_json)
                }
            }
            OxenHttpError::SerdeError(_) => handle_serde(),
            OxenHttpError::UpdateRequired(version) => {
                let version_str = version.to_string();
                let error_json = json!({
                    "error": {
                        "type": "update_required",
                        "detail": format!("Oxen CLI out of date. Pushing to OxenHub requires version >= {version_str}."),
                        "title": "Update Required",
                    },
                    "status": STATUS_ERROR,
                    "status_message": MSG_UPDATE_REQUIRED,
                });
                HttpResponse::UpgradeRequired().json(error_json)
            }
            OxenHttpError::MigrationRequired(version) => {
                let version_str = version.to_string();
                let error_json = json!({
                    "error": {
                        "type": "migration_required",
                        "detail": format!("Oxen Server is running a newer minimum required version: {version_str}. A migration may be in progress, hang tight."),
                        "title": "Migration Required",
                    },
                    "status": STATUS_ERROR,
                    "status_message": MSG_UPDATE_REQUIRED,
                });
                HttpResponse::UpgradeRequired().json(error_json)
            }
            OxenHttpError::InternalOxenError(error) => {
                // Catch specific OxenError's and return the appropriate response
                match error {
                    OxenError::RepoNotFound(repo) => {
                        log::debug!("Repo not found: {repo}");
                        HttpResponse::NotFound().json(StatusMessageDescription::not_found(format!(
                            "Repository '{repo}' not found"
                        )))
                    }
                    OxenError::InvalidRepoIdentifier(identifier) => {
                        // Logged louder than an ordinary miss: this error doesn't typically happen
                        // by accident, and could specify an arbitrary location on disk.
                        log::warn!("Rejected invalid repo identifier: {identifier:?}");
                        HttpResponse::BadRequest().json(StatusMessageDescription::bad_request(
                            "A namespace and a repository name must each be a single path segment",
                        ))
                    }
                    OxenError::InvalidTreePath(_) => {
                        log::warn!("Refused a ref advance onto an invalid tree path: {error}");
                        HttpResponse::BadRequest()
                            .json(StatusMessageDescription::bad_request(error.to_string()))
                    }
                    OxenError::PathOutsideWorkingTree { .. }
                    | OxenError::EmptyPath
                    | OxenError::InvalidCommitArchiveEntry(_) => {
                        log::warn!("Rejected request path: {error}");
                        HttpResponse::BadRequest()
                            .json(StatusMessageDescription::bad_request(error.to_string()))
                    }
                    OxenError::InvalidResizeDimension { param, value } => {
                        tracing::warn!(
                            oxen.resize_param = param,
                            oxen.resize_value = value,
                            "Refused an image resize dimension"
                        );
                        HttpResponse::BadRequest()
                            .json(StatusMessageDescription::bad_request(error.to_string()))
                    }
                    OxenError::ListingOverLimit => {
                        tracing::warn!(
                            exception.message = %error,
                            "Refused a directory listing over the entry limit"
                        );
                        HttpResponse::BadRequest()
                            .json(StatusMessageDescription::bad_request(error.to_string()))
                    }
                    OxenError::JsonCellsOverLimit { cells, .. } => {
                        tracing::warn!(
                            oxen.data_frame_cell_count = cells,
                            "Refused JSON that would fill too many data frame cells"
                        );
                        HttpResponse::BadRequest()
                            .json(StatusMessageDescription::bad_request(error.to_string()))
                    }
                    OxenError::MalformedArrowFile(_) | OxenError::MalformedParquetFile(_) => {
                        tracing::warn!(exception.message = %error, "Refused a malformed data frame file");
                        HttpResponse::BadRequest()
                            .json(StatusMessageDescription::bad_request(error.to_string()))
                    }
                    OxenError::ResourceNotFound(resource) => {
                        log::debug!("Resource not found: {resource}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Resource not found",
                                "detail": format!("Could not find path: {}", resource)
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::ParsedResourceNotFound(resource) => {
                        log::debug!("Resource not found: {resource}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Resource not found",
                                "detail": format!("Could not find path: {}", resource)
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::BranchNotFound(branch) => {
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Branch does not exist",
                                "detail": format!("Could not find branch: {}", branch)
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::LockTimeout(msg) => {
                        log::warn!("Repository busy (exclusive lock held): {msg}");
                        let error_json = json!({
                            "error": {
                                "type": "lock_timeout",
                                "title": "Repository is busy",
                                "detail": msg.to_string(),
                            },
                            "status": STATUS_ERROR,
                            "status_message": "too_many_requests",
                        });
                        HttpResponse::TooManyRequests()
                            .insert_header(("Retry-After", "5"))
                            .json(error_json)
                    }
                    OxenError::CommitIdTaken(commit_id) => {
                        tracing::warn!(oxen.commit_id = %commit_id, "Refused a commit whose id is already taken");
                        let error_json = json!({
                            "error": {
                                "type": "commit_id_taken",
                                "title": "Commit id already taken",
                                "detail": error.to_string(),
                            },
                            "status": STATUS_ERROR,
                            "status_message": "too_many_requests",
                        });
                        HttpResponse::TooManyRequests()
                            .insert_header(("Retry-After", "1"))
                            .json(error_json)
                    }
                    OxenError::BranchHeadMismatch { .. } => HttpResponse::TooManyRequests()
                        .insert_header(("Retry-After", "1"))
                        .json(branch_head_mismatch_body(error, "too_many_requests")),
                    OxenError::VersionUploadNotFound(upload_id) => {
                        tracing::warn!(%upload_id, "Version upload not found");
                        HttpResponse::NotFound()
                            .json(StatusMessageDescription::not_found(error.to_string()))
                    }
                    OxenError::VersionUploadPartDeferred {
                        upload_id,
                        part_number,
                        reason,
                    } => {
                        tracing::debug!(
                            %upload_id,
                            part_number,
                            %reason,
                            "Deferred a version upload part"
                        );
                        let error_json = json!({
                            "error": {
                                "type": "upload_part_deferred",
                                "title": "Part cannot be stored yet",
                                "detail": error.to_string(),
                            },
                            "status": STATUS_ERROR,
                            "status_message": "too_many_requests",
                        });
                        HttpResponse::TooManyRequests()
                            .insert_header(("Retry-After", "1"))
                            .json(error_json)
                    }
                    OxenError::InvalidVersionHash(_) => {
                        tracing::warn!(
                            exception.message = %error,
                            "Refused a request that gave something other than a version file hash"
                        );
                        HttpResponse::BadRequest()
                            .json(StatusMessageDescription::bad_request(error.to_string()))
                    }
                    OxenError::VersionUploadRefused(_) => {
                        tracing::warn!(%error, "Refused a version upload request");
                        HttpResponse::BadRequest()
                            .json(StatusMessageDescription::bad_request(error.to_string()))
                    }
                    OxenError::GzipTooLarge { .. } => {
                        tracing::warn!(
                            exception.message = %error,
                            "Refused gzipped data that inflates past its limit"
                        );
                        HttpResponse::PayloadTooLarge()
                            .json(StatusMessageDescription::bad_request(error.to_string()))
                    }
                    OxenError::ThreeDotRangeUnsupported { .. } => {
                        tracing::warn!(exception.message = %error, "Refused a three-dot range");
                        OxenHttpError::BadRequest(error.to_string().into()).error_response()
                    }
                    OxenError::NoMergeBase { base, head } => {
                        log::debug!("No merge base between {base} and {head}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_BAD_REQUEST,
                                "title": "No merge base",
                                "detail": format!(
                                    "'{base}' and '{head}' share no history, so there is no merge base to compare from"
                                ),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::RevisionNotFound(revision) => {
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Revision not found",
                                "detail": format!("Could not find branch or commit: {}", revision)
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::MerkleNodeNotFound(hash) => {
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Merkle node not found",
                                "detail": format!("Could not find Merkle tree node with hash: {hash}")
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::PathDoesNotExist(path) => {
                        log::debug!("Path does not exist: {path}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Path does not exist",
                                "detail": format!("Could not find path: {}", path)
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    // The next four are things a caller got wrong. Each returns a terminal 4xx at
                    // `warn!`, so it stops both the client retrying and the alert that a 5xx at
                    // `error!` raises.
                    OxenError::PathNotFoundInRevision { path, revision } => {
                        log::warn!("Path {path} requested in {revision}, which does not have it");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Path not in revision",
                                "detail": format!("{path} does not exist in {revision}."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::DiffPathInNeitherRevision { path, base, head } => {
                        log::warn!("Diff requested for {path}, absent from {base} and {head}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Path not in either revision",
                                "detail": format!("{path} does not exist in {base} or in {head}, so there is nothing to diff."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::NotAFile(path) => {
                        log::warn!("Single-file endpoint given a directory: {path}");
                        let error_json = json!({
                            "error": {
                                "type": "not_a_file",
                                "title": "Not a single file",
                                "detail": format!("This endpoint serves one file at a time, and {path} is a directory."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::InvalidDataFrameParam {
                        param,
                        value,
                        reason,
                    } => {
                        log::warn!("Invalid {param} parameter {value:?}: {reason}");
                        let error_json = json!({
                            "error": {
                                "type": "invalid_data_frame_param",
                                "title": "Invalid query parameter",
                                "detail": format!("The {param} parameter {value:?} is not usable: {reason}."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::NoChanges => {
                        log::warn!("Commit refused, nothing staged differs from the parent commit");
                        let error_json = json!({
                            "error": {
                                "type": "no_changes",
                                "title": "No changes to commit",
                                "detail": "Nothing staged differs from the parent commit, so there is nothing to commit.",
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::UnprocessableEntity().json(error_json)
                    }
                    OxenError::MoveIntoItself(path) => {
                        tracing::warn!(
                            oxen.file_path = %path,
                            "Move refused, destination is the source or inside it"
                        );
                        let error_json = json!({
                            "error": {
                                "type": "move_into_itself",
                                "title": "Cannot move a path into itself",
                                "detail": format!("{path} cannot be moved to itself or to a path inside it."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::NotADirectory(path) => {
                        tracing::warn!(
                            oxen.file_path = %path.display(),
                            "Refused, a path the request needs as a directory is a file"
                        );
                        let error_json = json!({
                            "error": {
                                "type": "not_a_directory",
                                "title": "Not a directory",
                                "detail": format!("{} is a file, so nothing can be placed beneath it.", path.display()),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        });
                        HttpResponse::Conflict().json(error_json)
                    }
                    OxenError::DestinationAlreadyStaged(path) => {
                        log::warn!("Move refused, destination already staged: {path}");
                        let error_json = json!({
                            "error": {
                                "type": "destination_already_staged",
                                "title": "Destination already staged",
                                "detail": format!("{path} already has a staged entry. Unstage it first, or choose another destination."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        });
                        HttpResponse::Conflict().json(error_json)
                    }
                    OxenError::FileFolderConflict(path) => {
                        tracing::warn!(oxen.file_path = %path, "Workspace file and folder conflict");
                        HttpResponse::Conflict().json(json!({
                            "error": {
                                "type": "file_folder_conflict",
                                "title": "File and folder conflict",
                                "detail": format!("{error} Choose another destination."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        }))
                    }
                    OxenError::DestinationExists(path) => {
                        tracing::warn!(
                            oxen.file_path = %path,
                            "Copy or move refused, destination exists"
                        );
                        let error_json = json!({
                            "error": {
                                "type": "destination_exists",
                                "title": "Destination already exists",
                                "detail": format!("{path} already exists. Choose another destination."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        });
                        HttpResponse::Conflict().json(error_json)
                    }
                    // Only the unsupported-format case is the caller's: they uploaded an image
                    // this build cannot decode. Every other image failure stays a server error.
                    OxenError::ImageError(_) if error.is_image_too_large() => {
                        log::warn!("Image exceeds the decoder's allocation ceiling: {error}");
                        let error_json = json!({
                            "error": {
                                "type": "image_too_large",
                                "title": "Image Too Large",
                                "detail": "This image is larger than the server will decode.",
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::PayloadTooLarge().json(error_json)
                    }
                    OxenError::ImageError(_) if error.is_unsupported_image_format() => {
                        log::warn!("Unsupported image format: {error}");
                        let error_json = json!({
                            "error": {
                                "type": "unsupported_image_format",
                                "title": "Unsupported Image Format",
                                "detail": format!("This image cannot be decoded by the server: {error}"),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::UnsupportedMediaType().json(error_json)
                    }
                    OxenError::RepoAlreadyExists(repo) => {
                        log::warn!("Refused, a repository already holds the name {repo}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_CONFLICT,
                                "title": "Repository already exists",
                                "detail": format!("'{repo}' already names a repository. Choose another name."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        });
                        HttpResponse::Conflict().json(error_json)
                    }
                    OxenError::StorageChangedDuringMove(repo) => {
                        tracing::warn!(oxen.repository_path = %repo, "Storage move refused, the repository's storage changed during it");
                        let error_json = json!({
                            "error": {
                                "type": "storage_changed_during_move",
                                "title": "Storage changed during the move",
                                "detail": "Another operation changed this repository's storage while its version files were moving. Run the move again.",
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        });
                        HttpResponse::Conflict().json(error_json)
                    }
                    OxenError::StorageMoveInProgress(repo) => {
                        tracing::warn!(oxen.repository_path = %repo, "Storage move refused, another move of the repository is running");
                        let error_json = json!({
                            "error": {
                                "type": "storage_move_in_progress",
                                "title": "Storage move in progress",
                                "detail": "This repository is already moving to other storage. Wait for that move to finish, then run this one again if it is still needed.",
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        });
                        HttpResponse::Conflict().json(error_json)
                    }
                    OxenError::PathStagedForRemoval(path) => {
                        log::warn!("Edit refused, path staged for removal: {path}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_CONFLICT,
                                "title": "Path is staged for removal",
                                "detail": format!("Unstage the removal of '{path}' before editing or moving it"),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        });
                        HttpResponse::Conflict().json(error_json)
                    }
                    OxenError::NotADataFrame(path) => {
                        log::debug!("Not a tabular data frame: {path}");
                        let error_json = json!({
                            "error": {
                                "type": "not_a_data_frame",
                                "title": "Not a tabular data frame",
                                "detail": format!("Schema operations need a tabular file: '{path}'")
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::VersionStoreBlobMissing { hash } => {
                        // Not a 404: the commit still lists this file. Not a 5xx either: clients
                        // retry those, and asking again never brings the bytes back. It is still
                        // the server losing data, so it is logged as an error.
                        tracing::error!(
                            oxen.file_hash = %hash,
                            "Version store is missing data for a hash the tree references"
                        );
                        let error_json = json!({
                            "error": {
                                "type": ERROR_VERSION_BLOB_MISSING,
                                "title": "Version data missing",
                                "detail": format!("No stored data for hash {hash}"),
                                "hash": hash,
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_GONE,
                        });
                        // `oxen push --missing-files` can bring the file back, so no cache may keep
                        // this answer
                        HttpResponse::Gone()
                            .insert_header((CACHE_CONTROL, "no-store"))
                            .json(error_json)
                    }
                    OxenError::WorkspaceNotFound(workspace) => {
                        log::warn!("Workspace not found: {workspace}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Workspace does not exist",
                                "detail": format!("Could not find workspace: {}", workspace)
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::WorkspaceStagedDbCorrupted {
                        workspace_id,
                        source,
                    } => {
                        tracing::error!(
                            oxen.workspace_id = %workspace_id,
                            exception.message = %source,
                            "Workspace staged db is corrupted"
                        );
                        let error_json = json!({
                            "error": {
                                "type": "workspace_staged_db_corrupted",
                                "title": "Workspace staged data is inconsistent",
                                "detail": "The staged database for this workspace is in an inconsistent state and cannot be read. The workspace may need to be recreated.",
                                "workspace_id": workspace_id,
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_INTERNAL_SERVER_ERROR,
                        });
                        HttpResponse::InternalServerError().json(error_json)
                    }
                    OxenError::RemoteRepoNotFound { url: remote, .. } => {
                        log::debug!("Remote repo not found: {remote}");
                        HttpResponse::NotFound().json(StatusMessageDescription::not_found(format!(
                            "Remote repository not found: {remote}"
                        )))
                    }
                    OxenError::CommitEntryNotFound(msg) => {
                        log::warn!("{msg}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Entry does not exist",
                                "detail": format!("{}", msg)
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::UpstreamMergeConflict(desc) => {
                        log::warn!("Upstream merge conflict: {desc}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_CONFLICT,
                                "title": "Merge conflict",
                                "detail": format!("{desc}")
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        });
                        HttpResponse::Conflict().json(error_json)
                    }
                    OxenError::WorkspaceNotEditable(workspace_id) => {
                        tracing::warn!(
                            oxen.workspace_id = %workspace_id,
                            "Refused to change a read-only workspace"
                        );
                        HttpResponse::BadRequest()
                            .json(StatusMessageDescription::bad_request(error.to_string()))
                    }
                    // The client's workspace is stale and must be re-indexed or
                    // unstaged first — a 409 so it isn't blindly auto-retried.
                    OxenError::WorkspaceStaleStagedIndex(desc) => {
                        log::warn!("Workspace stale staged index: {desc}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_CONFLICT,
                                "title": "Stale workspace data frame",
                                "detail": format!("{desc}")
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        });
                        HttpResponse::Conflict().json(error_json)
                    }
                    OxenError::InvalidSchema(schema) => {
                        log::warn!("Invalid schema: {schema}");
                        HttpResponse::BadRequest().json(StatusMessageDescription::bad_request(
                            format!("Schema is invalid: '{schema}'"),
                        ))
                    }
                    OxenError::IncompatibleSchemas(schema) => {
                        log::warn!("Incompatible schemas: {schema}");

                        let schema_vals = &schema
                            .fields
                            .iter()
                            .map(|f| format!("{}: {}", f.name, f.dtype))
                            .collect::<Vec<String>>()
                            .join(", ");
                        let error = format!("Schema does not match. Valid Fields [{schema_vals}]");

                        let error_json = json!({
                            "error": {
                                "type": "schema_error",
                                "title": "Incompatible Schemas",
                                "detail": error.to_string(),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::InvalidRepoName(name) => {
                        log::debug!("Invalid repo name: {name}");
                        let error_json = json!({
                            "error": {
                                "type": "invalid_repo_name",
                                "title":
                                    "Invalid Repository Name",
                                "detail":
                                    format!("Invalid repository name '{name}'. Must match [a-zA-Z0-9][a-zA-Z0-9_.-]+"),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::InvalidNamespaceName(name) => {
                        log::debug!("Invalid namespace name: {name}");
                        let error_json = json!({
                            "error": {
                                "type": "invalid_namespace_name",
                                "title":
                                    "Invalid Namespace Name",
                                "detail":
                                    format!("Invalid namespace name '{name}'. Must match [a-zA-Z0-9][a-zA-Z0-9_-]{{1,49}}"),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::UnsupportedRepoVersion(version) => {
                        log::warn!("Unsupported repo on-disk version: {version}");
                        let error_json = json!({
                            "error": {
                                "type": "unsupported_repo_version",
                                "title":
                                    "Unsupported Repository Version",
                                "detail":
                                    format!("This repository is stored in the Oxen v{version} on-disk format, which this server can no longer read. Migrate it up to the current format with an older Oxen release."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::MerkleNodesOnFilesystem(_) => {
                        log::warn!("Repository still on the filesystem merkle node backend");
                        let error_json = json!({
                            "error": {
                                "type": "merkle_nodes_on_filesystem",
                                "title": "Retired Repository Storage Format",
                                "detail": "This repository stores its Merkle nodes on the filesystem backend, which this server can no longer read. Migrate it to LMDB with Oxen 0.61.1.",
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    // Distinct from UnsupportedRepoVersion above: that one trusts the repo's
                    // declared min_version, which can disagree with the bytes actually on disk.
                    // This arm is reached when a node itself turns out to predate the format.
                    OxenError::MerkleDbError(MerkleDbError::PreV025Node { dtype, hash }) => {
                        // Already logged where the node was classified, which also covers the
                        // read paths that never reach an HTTP response.
                        let error_json = json!({
                            "error": {
                                "type": "pre_v0_25_node_format",
                                "title":
                                    "Retired Repository Storage Format",
                                "detail":
                                    format!("This repository contains Merkle nodes written before Oxen v0.25.0, which this server cannot read (first encountered: {dtype:?} node {hash})."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::ImportFileError(desc) => {
                        let error_json = json!({
                            "error": {
                                "type": "bad_request",
                                "title":
                                    "Bad Request",
                                "detail":
                                    desc.to_string()
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::DUCKDB(error) => handle_duckdb(error),
                    OxenError::PolarsError(polars_error) => {
                        handle_polars(polars_error, error.is_polars_io_error())
                    }
                    OxenError::DataFrameError(data_frame_error) => match data_frame_error {
                        DataFrameError::DuckDb(error) => handle_duckdb(error),
                        DataFrameError::Polars(polars_error) => {
                            handle_polars(polars_error, error.is_polars_io_error())
                        }
                        DataFrameError::SerdeJson(_) => handle_serde(),
                        DataFrameError::ColumnNameAlreadyExists(column_name) => {
                            log::warn!("Column Name Already Exists: {column_name}");
                            let error_json = json!({
                                "error": {
                                    "type": "column_error",
                                    "title":
                                        "Column Name Already Exists",
                                    "detail":
                                        format!("Column name '{}' already exists in schema", column_name)
                                },
                                "status": STATUS_ERROR,
                                "status_message": MSG_BAD_REQUEST,
                            });
                            HttpResponse::BadRequest().json(error_json)
                        }
                        DataFrameError::ReservedColumnName(column_name) => {
                            log::warn!("Reserved column name: {column_name}");
                            let error_json = json!({
                                "error": {
                                    "type": "column_error",
                                    "title": "Column Name Is Reserved",
                                    "detail":
                                        format!("Column name '{}' is reserved for Oxen's internal use", column_name)
                                },
                                "status": STATUS_ERROR,
                                "status_message": MSG_BAD_REQUEST,
                            });
                            HttpResponse::BadRequest().json(error_json)
                        }
                        DataFrameError::SqlParse(e) => {
                            log::warn!("SQL parse error: {e}");
                            let error_json = json!({
                                "error": {
                                    "type": "sql_parse_error",
                                    "title": "Invalid SQL",
                                    "detail": format!("{e}"),
                                },
                                "status": STATUS_ERROR,
                                "status_message": MSG_BAD_REQUEST,
                            });
                            HttpResponse::BadRequest().json(error_json)
                        }
                        DataFrameError::ColumnNameNotFound(column_name) => {
                            log::warn!("Column Name Not Found: {column_name}");
                            let error_json = json!({
                                "error": {
                                    "type": "column_error",
                                    "title":
                                        "Column Name Not Found",
                                    "detail":
                                        format!("Column name '{}' not found in schema", column_name)
                                },
                                "status": STATUS_ERROR,
                                "status_message": MSG_BAD_REQUEST,
                            });
                            HttpResponse::BadRequest().json(error_json)
                        }
                        // A SQL query, an index, or an export asked of a file type DuckDB cannot
                        // read, which no retry changes.
                        e @ DataFrameError::InvalidFileType { .. } => {
                            tracing::warn!(
                                "Refused a data frame file type DuckDB does not support"
                            );
                            let error_json = json!({
                                "error": {
                                    "type": "invalid_file_type",
                                    "title": "Unsupported data frame file type",
                                    "detail": format!("{e}"),
                                },
                                "status": STATUS_ERROR,
                                "status_message": MSG_BAD_REQUEST,
                            });
                            HttpResponse::BadRequest().json(error_json)
                        }
                        e @ DataFrameError::NoRowsFound => {
                            log::debug!("No rows found: {e}");
                            let error_json = json!({
                                "error": {
                                    "type": "no_rows_found",
                                    "title": "No rows found",
                                    "detail": format!("{e}"),
                                },
                                "status": STATUS_ERROR,
                                "status_message": MSG_INTERNAL_SERVER_ERROR,
                            });
                            HttpResponse::NotFound().json(error_json)
                        }
                        _ => {
                            log::error!("DataFrame error: {error}");
                            let error_json = json!({
                                "error": {
                                    "type": "data_frame_error",
                                    "title": "Error Reading DataFrame",
                                    "detail": format!("{}", error),
                                },
                                "status": STATUS_ERROR,
                                "status_message": MSG_INTERNAL_SERVER_ERROR,
                            });
                            HttpResponse::InternalServerError().json(error_json)
                        }
                    },
                    thumbnail_error @ OxenError::ThumbnailingNotEnabled => {
                        // Both release images build with `liboxen/ffmpeg`, so reaching this arm means
                        // a build lost the feature and every video-thumbnail request 500s.
                        log::error!("Thumbnailing not enabled: {thumbnail_error}");
                        let error_json = json!({
                            "error": {
                                "type": "thumbnailing_not_enabled",
                                "title": "Thumbnailing Not Enabled",
                                "detail": format!("{thumbnail_error}"),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_INTERNAL_SERVER_ERROR,
                        });
                        HttpResponse::InternalServerError().json(error_json)
                    }
                    // The request is well formed and is refused for what the workspace stages, as a
                    // commit with nothing to commit is, so it gets a 422 rather than a 400.
                    OxenError::TabularExportMissingMetadata(path) => {
                        tracing::warn!(
                            oxen.file_path = ?path,
                            "Commit refused, a data frame would have no columns"
                        );
                        let error_json = json!({
                            "error": {
                                "type": "empty_data_frame",
                                "title": "Cannot commit an empty data frame",
                                "detail": format!(
                                    "The data frame '{}' has no rows to commit (it may be empty after row deletions), so it has no tabular schema. Add at least one row before committing.",
                                    path.to_string_lossy()
                                )
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::UnprocessableEntity().json(error_json)
                    }
                    // A data frame was requested for a file that is not tabular. The file's type
                    // does not change on retry, so the status is terminal.
                    OxenError::InvalidFileType(detail) => {
                        log::warn!("Data frame requested for a non-tabular file: {detail}");
                        let error_json = json!({
                            "error": {
                                "type": "invalid_file_type",
                                "title": "Not a tabular file",
                                "detail": format!("{detail}"),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    // Terminal, not transient: the file was committed without a schema and no
                    // amount of retrying gives it one, so a 5xx would invite a retry loop that
                    // re-reports the same unreadable file on every attempt.
                    OxenError::TabularFileMissingMetadata(path) => {
                        log::warn!("Data frame read refused, {path} has no tabular metadata");
                        let error_json = json!({
                            "error": {
                                "type": "tabular_metadata_missing",
                                "title": "File has no tabular metadata",
                                "detail": format!("{path} was committed without a tabular schema, so it cannot be read as a data frame. Commit a new version of it with at least one row."),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::UnprocessableEntity().json(error_json)
                    }
                    OxenError::LocalRepoNotFound(path) => {
                        log::debug!("Local repo not found: {path}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Local repository not found",
                                "detail": format!("No oxen repository found at {path}")
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::HeadNotFound => {
                        log::debug!("HEAD not found");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "HEAD not found",
                                "detail": "HEAD not found."
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::NoCommitsFound => {
                        log::debug!("No commits found");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "No commits found",
                                "detail": "No commits found."
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::QueryableWorkspaceNotFound => {
                        log::debug!("Queryable workspace not found");
                        let error_json = json!({
                            "error": {
                                "type": MSG_RESOURCE_NOT_FOUND,
                                "title": "Queryable workspace not found",
                                "detail": "Queryable workspace not found."
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_RESOURCE_NOT_FOUND,
                        });
                        HttpResponse::NotFound().json(error_json)
                    }
                    OxenError::WorkspaceBehind(workspace) => {
                        log::warn!("Workspace behind: {workspace}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_CONFLICT,
                                "title": "Workspace is behind",
                                "detail": format!("Workspace '{}' is behind at commit {}", workspace.id, workspace.commit.id)
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_CONFLICT,
                        });
                        HttpResponse::Conflict().json(error_json)
                    }
                    OxenError::ReachableObjectsMissing {
                        missing_nodes,
                        missing_versions,
                    } => {
                        log::warn!(
                            "Refusing branch advance: commit references missing reachable objects ({missing_nodes} node(s), {missing_versions} blob(s))"
                        );
                        let error_json = json!({
                            "error": {
                                "type": "reachable_objects_missing",
                                "title": "Commit references objects missing on server",
                                "detail": format!(
                                    "Refusing to advance the branch: the commit references {missing_nodes} merkle node(s) and {missing_versions} version blob(s) the server is missing. Re-push the missing objects with `oxen push --missing-files`."
                                ),
                                "missing_node_count": missing_nodes,
                                "missing_version_count": missing_versions,
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    OxenError::DirHashIndexMissing { commit } => {
                        log::warn!(
                            "Refusing branch advance: commit {commit} is missing its directory index"
                        );
                        let error_json = json!({
                            "error": {
                                "type": "dir_hash_index_missing",
                                "title": "Commit directory index missing on server",
                                "detail": format!(
                                    "Refusing to advance the branch: commit {commit} is missing its directory index on the server, so its tree can't be served by path. Re-push the commit to repopulate it."
                                ),
                                "commit": commit,
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_BAD_REQUEST,
                        });
                        HttpResponse::BadRequest().json(error_json)
                    }
                    err => {
                        // Surface the error's message so unmapped variants return a real reason
                        // instead of a bare "internal_server_error" that lives only in the logs.
                        //
                        // The error text stays in the message here, unlike the arms above. Error
                        // reporting groups by message, and every unmapped variant reaches this
                        // one line — a constant message would collapse every unrelated failure
                        // into a single bucket. An unmapped error carrying an id still splits per
                        // id; the fix for that is giving it its own arm, not flattening this one.
                        log::error!("Internal server error: {err:?}");
                        let error_json = json!({
                            "error": {
                                "type": MSG_INTERNAL_SERVER_ERROR,
                                "title": format!("{err}"),
                            },
                            "status": STATUS_ERROR,
                            "status_message": MSG_INTERNAL_SERVER_ERROR,
                        });
                        HttpResponse::InternalServerError().json(error_json)
                    }
                }
            }
        }
    }
}

/// Log a refused [`OxenError::BranchHeadMismatch`] and return the error body every response to one
/// carries, with the given `status_message`.
pub(crate) fn branch_head_mismatch_body(
    error: &OxenError,
    status_message: &str,
) -> serde_json::Value {
    if let OxenError::BranchHeadMismatch {
        branch,
        expected,
        actual,
    } = error
    {
        tracing::warn!(
            oxen.branch_name = %branch,
            oxen.expected_commit_id = %expected,
            oxen.actual_commit_id = %actual,
            "Refused to move a branch another write moved first"
        );
    }
    json!({
        "error": {
            "type": "branch_head_mismatch",
            "title": "Branch moved during the write",
            "detail": error.to_string(),
        },
        "status": STATUS_ERROR,
        "status_message": status_message,
    })
}

/// Convert a [`duckdb::Error`] into a HTTP bad request error.
fn handle_duckdb(error: &impl std::error::Error) -> HttpResponse {
    log::warn!("DuckDB error: {error}");
    let error_json = json!({
        "error": {
            "type": "query_error",
            "title": "Could not execute query on Data",
            "detail": format!("{}", error),
        },
        "status": STATUS_ERROR,
        "status_message": MSG_BAD_REQUEST,
    });
    HttpResponse::BadRequest().json(error_json)
}

/// Convert a [`polars::error::PolarsError`] into a HTTP 400, or a 500 when the failure was the
/// server's own IO rather than the caller's data.
fn handle_polars(error: &impl std::error::Error, is_server_side: bool) -> HttpResponse {
    let status_message = if is_server_side {
        tracing::error!(exception.message = ?error, "Polars error reading a data frame");
        MSG_INTERNAL_SERVER_ERROR
    } else {
        tracing::warn!(exception.message = ?error, "Malformed data frame or query");
        MSG_BAD_REQUEST
    };
    let error_json = json!({
        "error": {
            "type": "data_frame_error",
            "title": "Error Reading DataFrame",
            "detail": format!("{}", error),
        },
        "status": STATUS_ERROR,
        "status_message": status_message,
    });
    if is_server_side {
        HttpResponse::InternalServerError().json(error_json)
    } else {
        HttpResponse::BadRequest().json(error_json)
    }
}

/// Convert a [`serde_json::Error`] into a HTTP bad request error.
fn handle_serde() -> HttpResponse {
    HttpResponse::BadRequest().json(StatusMessage::bad_request())
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::ResponseError;
    use actix_web::http::StatusCode;
    use polars::prelude::PolarsError;
    use std::path::PathBuf;
    use std::sync::Arc;

    #[test]
    fn test_unsupported_repo_version_is_a_client_error() {
        // A 5xx here reads as transient to clients, which retry it with backoff. The repo's
        // on-disk format never changes on its own, so the status has to be terminal.
        let error = OxenHttpError::from(OxenError::UnsupportedRepoVersion("0.19.0".into()));
        let status = error.error_response().status();

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(!status.is_server_error());
    }

    #[test]
    fn test_pre_v0_25_node_is_a_client_error() {
        // Same reasoning as above: a node that predates the format never becomes readable by
        // retrying, so the status has to be terminal rather than the 500 this used to return.
        let error = OxenHttpError::from(OxenError::MerkleDbError(MerkleDbError::PreV025Node {
            dtype: liboxen::model::MerkleTreeNodeType::VNode,
            hash: liboxen::model::MerkleHash::new(42),
        }));
        let status = error.error_response().status();

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(!status.is_server_error());
    }

    /// Wraps `error` the way polars does, one `Context` layer per pipeline stage.
    fn with_pipeline_context(error: PolarsError) -> PolarsError {
        ["'parquet scan'", "'slice'", "'sink'"]
            .into_iter()
            .fold(error, |error, stage| PolarsError::Context {
                error: Box::new(error),
                msg: stage.into(),
            })
    }

    /// The `status_message` the caller reads out of an error response body.
    async fn status_message_of(response: HttpResponse) -> String {
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("collect body");
        let parsed: serde_json::Value = serde_json::from_slice(&body).expect("body parses as JSON");
        parsed["status_message"]
            .as_str()
            .expect("body carries a status_message")
            .to_string()
    }

    #[actix_web::test]
    async fn test_data_frame_io_failure_is_reported_as_a_server_error() {
        // Reading the stored file failed on our own IO, which the caller cannot act on. The
        // status and the body have to agree, having once disagreed: a 500 whose body announced a
        // bad request tells the caller and the reader two different things.
        let error = OxenHttpError::from(OxenError::PolarsError(with_pipeline_context(
            PolarsError::IO {
                error: Arc::new(io::Error::from(io::ErrorKind::PermissionDenied)),
                msg: None,
            },
        )));
        let response = error.error_response();

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(status_message_of(response).await, MSG_INTERNAL_SERVER_ERROR);
    }

    #[actix_web::test]
    async fn test_malformed_data_frame_is_reported_as_a_client_error() {
        // The caller supplied a file that will never parse. Arrives through `DataFrameError` and
        // buried under the same pipeline context as the IO case above, so the status turns on
        // reading through the wrapper rather than on which arm was written.
        let error = OxenHttpError::from(OxenError::DataFrameError(DataFrameError::Polars(
            with_pipeline_context(PolarsError::ComputeError(
                "parquet: File out of specification: The file must end with PAR1".into(),
            )),
        )));
        let response = error.error_response();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!response.status().is_server_error());
        assert_eq!(status_message_of(response).await, MSG_BAD_REQUEST);
    }

    #[actix_web::test]
    async fn test_tabular_file_without_metadata_is_terminal_for_the_caller() {
        // Neither the caller's mistake nor a transient fault: the file was committed without a
        // schema. A 5xx would alert on every read and invite the retry that repeats it, so the
        // status has to be terminal even though the caller did nothing wrong.
        let error = OxenHttpError::from(OxenError::TabularFileMissingMetadata(
            PathBuf::from("chat_history.jsonl").into(),
        ));
        let response = error.error_response();

        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(!response.status().is_server_error());
        assert_eq!(status_message_of(response).await, MSG_BAD_REQUEST);
    }

    #[actix_web::test]
    async fn test_data_frame_request_for_a_non_tabular_file_is_a_client_error() {
        // The caller pointed the data frame endpoint at a file that is not a data frame. That is
        // the caller's own mistake and no retry changes the file's type, so it must be terminal
        // and must not read as server breakage.
        let error = OxenHttpError::from(OxenError::InvalidFileType(
            "photo.png is a image file, which cannot be read as a data frame".into(),
        ));
        let response = error.error_response();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!response.status().is_server_error());
        assert_eq!(status_message_of(response).await, MSG_BAD_REQUEST);
    }

    #[actix_web::test]
    async fn test_an_unusable_data_frame_parameter_is_a_client_error() {
        // These reach the server straight off the query string, so a panic or a 5xx here hands a
        // caller the power to fault a request worker with a malformed page or slice.
        let error = OxenHttpError::from(OxenError::InvalidDataFrameParam {
            param: "slice",
            value: "0..0".to_string(),
            reason: "start must be less than end",
        });
        let response = error.error_response();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!response.status().is_server_error());
        assert_eq!(status_message_of(response).await, MSG_BAD_REQUEST);
    }

    #[test]
    fn test_client_mistakes_are_not_server_errors() {
        // Each of these is something a caller got wrong. As a 5xx each one alerted us and invited
        // the client to retry a request that can never succeed, so the status has to be a terminal
        // 4xx, reported at `warn!` rather than `error!`.
        let cases = [
            (
                OxenError::NotAFile(PathBuf::from("some/dir").into()),
                StatusCode::BAD_REQUEST,
            ),
            (OxenError::NoChanges, StatusCode::UNPROCESSABLE_ENTITY),
            (OxenError::ListingOverLimit, StatusCode::BAD_REQUEST),
            (
                OxenError::DestinationAlreadyStaged(PathBuf::from("a.txt").into()),
                StatusCode::CONFLICT,
            ),
        ];

        for (error, expected) in cases {
            let rendered = format!("{error}");
            let status = OxenHttpError::from(error).error_response().status();
            assert_eq!(status, expected, "wrong status for {rendered}");
            assert!(!status.is_server_error(), "{rendered} reported as a 5xx");
        }
    }

    /// Reports two blob-missing errors with different hashes and returns what the reporting
    /// backend received, driving the real `error_response` through the same tracing layer `main`
    /// installs.
    ///
    /// The subscriber here is scoped rather than global, so the `log` -> `tracing` bridge is not
    /// active: a site written with `log::error!` produces no event at all rather than a
    /// differently-grouped one. Reverting a converted site therefore fails the count assertion
    /// below instead of the message one.
    fn reported_events_for_two_hashes() -> Vec<sentry::protocol::Event<'static>> {
        use tracing_subscriber::layer::SubscriberExt;

        let transport = sentry::test::TestTransport::new();
        let mut options = sentry::ClientOptions::default();
        options.dsn = Some(
            "https://public@sentry.invalid/1"
                .parse()
                .expect("the test DSN should parse"),
        );
        options.transport = Some(std::sync::Arc::new(std::sync::Arc::clone(&transport)));
        let hub = std::sync::Arc::new(sentry::Hub::new(
            Some(std::sync::Arc::new(options.into())),
            std::sync::Arc::new(Default::default()),
        ));

        sentry::Hub::run(hub, || {
            let subscriber =
                tracing_subscriber::registry().with(sentry::integrations::tracing::layer());
            tracing::subscriber::with_default(subscriber, || {
                for hash in ["aaa111", "bbb222"] {
                    let error = OxenError::VersionStoreBlobMissing {
                        hash: hash.to_string(),
                    };
                    let _ = OxenHttpError::from(error).error_response();
                }
            });
        });

        transport.fetch_and_clear_events()
    }

    #[test]
    fn missing_blob_reports_group_together_and_keep_the_hash() {
        // Reports are grouped by message, so a hash in the message would file every missing blob
        // as its own issue and a resolved one would never reopen — the recurrence arrives under a
        // new fingerprint. The hash still has to survive somewhere or the report is unactionable.
        let events = reported_events_for_two_hashes();
        assert_eq!(events.len(), 2, "expected one report per call");

        assert_eq!(
            events[0].message, events[1].message,
            "two hashes must share one message, or they group as separate issues"
        );

        let hashes: Vec<String> = events
            .iter()
            .map(|event| {
                format!(
                    "{:?}",
                    event
                        .contexts
                        .get("Rust Tracing Fields")
                        .expect("the hash should ride along as a structured field")
                )
            })
            .collect();
        assert!(hashes[0].contains("aaa111"), "got {}", hashes[0]);
        assert!(hashes[1].contains("bbb222"), "got {}", hashes[1]);
    }

    #[test]
    fn test_actix_errors_keep_the_status_actix_chose() {
        // actix classifies its own errors; answering all of them with 500 turned a client that
        // truncated its upload into an alert. The status has to come from actix, not be replaced.
        let incomplete = OxenHttpError::from(actix_web::Error::from(
            actix_web::error::PayloadError::Incomplete(None),
        ));
        let status = incomplete.error_response().status();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(!status.is_server_error());

        // Overflow is the one payload case actix rates differently, and it must survive too.
        let overflow = OxenHttpError::from(actix_web::Error::from(
            actix_web::error::PayloadError::Overflow,
        ));
        assert_eq!(
            overflow.error_response().status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );
    }

    #[test]
    fn test_path_missing_from_a_revision_is_not_found() {
        // Asking for the history of a path a revision does not contain is the caller naming
        // something that is not there. As a 500 it alerted us and invited a retry that cannot
        // change the answer.
        let error = OxenError::PathNotFoundInRevision {
            path: PathBuf::from("main").into(),
            revision: "main".to_string(),
        };
        let status = OxenHttpError::from(error).error_response().status();

        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(!status.is_server_error());
    }

    #[test]
    fn test_diff_path_in_neither_revision_is_not_found() {
        // Diffing a path neither revision contains is the caller naming something that is not
        // there, not a server failure.
        let error = OxenError::DiffPathInNeitherRevision {
            path: PathBuf::from("a.csv").into(),
            base: "abc123".to_string(),
            head: "def456".to_string(),
        };
        let status = OxenHttpError::from(error).error_response().status();

        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(!status.is_server_error());
    }

    #[test]
    fn test_unsupported_image_format_is_a_client_error() {
        // An image this build cannot decode is the caller's input. Every other image failure is
        // still a server error, so the arm is guarded rather than matching all of `ImageError`.
        let error = OxenError::ImageError(image::ImageError::Unsupported(
            image::error::UnsupportedError::from_format_and_kind(
                image::error::ImageFormatHint::Name("AVIF".to_string()),
                image::error::UnsupportedErrorKind::Format(image::error::ImageFormatHint::Name(
                    "AVIF".to_string(),
                )),
            ),
        ));

        let status = OxenHttpError::from(error).error_response().status();
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert!(!status.is_server_error());
    }
}
