pub mod chunks;
pub mod uploads;

use crate::errors::OxenHttpError;
use crate::helpers::{
    DerivedFileQuery, PartTooLarge, derived_file_response, get_repo, receive_part_bytes,
    stored_file_response,
};
use crate::params::{app_data, parse_resource, path_param};
use crate::tasks;

use actix_multipart::Multipart;
use actix_web::{HttpRequest, HttpResponse, web};
use async_compression::tokio::write::GzipEncoder;
use async_zip::Compression;
use async_zip::base::write::ZipFileWriter;
use bytes::{Bytes, BytesMut};
use flate2::read::GzDecoder;
use futures_util::{Stream, StreamExt, TryStreamExt as _, stream};
use liboxen::core::repo_locks;
use liboxen::error::OxenError;
use liboxen::model::LocalRepository;
use liboxen::model::metadata::metadata_image::ImgResize;
use liboxen::repositories;
use liboxen::storage::{VersionStore, VersionStream};
use liboxen::util;
use liboxen::view::versions::{CleanCorruptedVersionsResponse, VersionFile, VersionFileResponse};
use liboxen::view::{ErrorFileInfo, ErrorFilesResponse, FileWithHash, StatusMessage};
use std::io;
use std::io::Read as StdRead;
use std::io::{Cursor, ErrorKind};
use std::sync::Arc;
use tokio::io::{AsyncWriteExt, DuplexStream};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::{JoinError, JoinSet};
use tokio_tar::Builder;
use tokio_util::compat::FuturesAsyncWriteCompatExt;
use tokio_util::compat::TokioAsyncWriteCompatExt;
use tokio_util::either::Either;
use tokio_util::io::{ReaderStream, StreamReader};
use tokio_util::task::AbortOnDropHandle;
use utoipa::ToSchema;

const DOWNLOAD_BUFFER_SIZE: usize = 2 * 1024 * 1024;

/// The response body for a streamed archive, carrying any failure the writer task reported on
/// `error_rx`. A failure reported after the final chunk still reaches the caller, so a truncated
/// archive is never delivered as a complete one.
fn archive_body_stream(
    reader: DuplexStream,
    error_rx: UnboundedReceiver<OxenError>,
) -> impl Stream<Item = Result<Bytes, OxenHttpError>> {
    stream::unfold(
        (ReaderStream::new(reader), error_rx),
        |(mut reader_stream, mut error_rx)| async move {
            let chunk = reader_stream.next().await;
            // Checked before the chunk is unwrapped, so end-of-body is still a chance to report.
            if let Ok(err) = error_rx.try_recv() {
                log::error!("Stream error: {err}");
                return Some((Err(OxenHttpError::from(err)), (reader_stream, error_rx)));
            }
            let item = chunk?.map_err(OxenHttpError::from);
            Some((item, (reader_stream, error_rx)))
        },
    )
}

/// Whether a write to a streaming response body failed because the client stopped reading it. Such
/// a failure means the response stream is gone, and with it the channel errors are reported on.
fn is_client_disconnect(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
    )
}

/// Get version file metadata
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/versions/{version_id}/metadata",
    tag = "Version Files",
    description = "Get metadata for a specific file version by its hash.",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("version_id" = String, Path, description = "The hash ID of the file version", example = "1eb45ac94f3eab120f3a"),
    ),
    responses(
        (status = 200, description = "File metadata found", body = VersionFileResponse),
        (status = 404, description = "Version file not found"),
    )
)]
pub async fn metadata(req: HttpRequest) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let version_id = path_param(&req, "version_id")?.to_string();

    let repo = get_repo(app_data, namespace, repo_name)?;

    let exists = repo.version_store().version_exists(&version_id).await?;
    if !exists {
        return Err(OxenHttpError::NotFound);
    }

    let file_size = repo.version_store().get_version_size(&version_id).await?;
    Ok(HttpResponse::Ok().json(VersionFileResponse {
        status: StatusMessage::resource_found(),
        version: VersionFile {
            hash: version_id,
            size: file_size,
        },
    }))
}

// Clean corrupted version files for the remote repo
pub async fn clean(req: HttpRequest) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo(app_data, namespace, &repo_name)?;
    let version_store = repo.version_store();
    let result = version_store.clean_corrupted_versions(false).await?;

    Ok(HttpResponse::Ok().json(CleanCorruptedVersionsResponse {
        status: StatusMessage::resource_found(),
        result,
    }))
}

// TODO: Refactor places that call /file/{resource:*} to use this new version store download endpoint
/// Download version file
#[tracing::instrument(skip_all)]
#[utoipa::path(
    get,
    path = "/api/repos/{namespace}/{repo_name}/versions/{resource}",
    tag = "Version Files",
    description = "Download a file by its resource path, with optional image resizing. A HEAD gets the same headers with no body, and never makes a resized image: one not made yet gets no Content-Length.",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
        ("resource" = String, Path, description = "The resource identifier (e.g., 'main/path/to/file.ext' or a commit ID/branch name followed by the file path)", example = "main/images/dog_1.jpg"),
        ImgResize
    ),
    responses(
        (status = 200, description = "File content returned as a stream. Content-Type matches the file's MIME type (e.g., image/jpeg), or the resized image's MIME type.",
            body = Vec<u8>,
            headers(
                ("oxen-revision-id" = String, description = "The commit ID of the file version"),
                ("ETag" = String, description = "The stored file's content hash, quoted. Absent on a resized image or a video thumbnail"),
                ("Accept-Ranges" = String, description = "`bytes` for the stored file. Absent on a resized image or a video thumbnail")
            )
        ),
        (status = 206, description = "The one byte range the Range header asked for, from the stored file. A Range with several ranges, or one that does not parse, gets the whole file with a 200. An If-Range that does not name the file's ETag also gets a 200", body = Vec<u8>,
            headers(
                ("Content-Range" = String, description = "The part sent and the file's size, as in `bytes 0-1023/4096`"),
                ("ETag" = String, description = "The stored file's content hash, quoted"),
                ("oxen-revision-id" = String, description = "The commit ID of the file version")
            )
        ),
        (status = 304, description = "If-None-Match names the stored file's ETag, so the client's copy is current. No body",
            headers(
                ("ETag" = String, description = "The stored file's content hash, quoted")
            )
        ),
        (status = 416, description = "The Range header asks for bytes past the end of the file",
            headers(
                ("Content-Range" = String, description = "The file's size, as in `bytes */4096`")
            )
        ),
        (status = 400, description = "Width or height out of range"),
        (status = 404, description = "Repository, commit, or file not found"),
        (status = 415, description = "The file's image format is not supported for resizing"),
    )
)]
pub async fn download(
    req: HttpRequest,
    query: web::Query<ImgResize>,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo(app_data, &namespace, &repo_name)?;
    // This GET writes a resized derived blob on a cache miss (tech-debt ENG-1373); guard the whole
    // handler so a stop-the-world op (migration/prune/fsck) blocks it.
    let _write = repo_locks::begin_write(&repo)?;
    let version_store = repo.version_store();
    let resource = parse_resource(&req, &repo)?;
    let commit = resource.commit.clone().ok_or(OxenHttpError::NotFound)?;
    let path = resource.path.clone();

    log::debug!("Download resource {namespace}/{repo_name}/{resource} version file");

    let entry = repositories::entries::get_file(&repo, &commit, &path)?
        .ok_or_else(|| OxenError::path_does_not_exist(path.clone()))?;
    // This route serves resized images but no video thumbnails.
    let ImgResize { width, height } = query.into_inner();
    let derived = DerivedFileQuery {
        width,
        height,
        timestamp: None,
        thumbnail: None,
    };
    let tmp_dir = util::fs::oxen_hidden_dir(&repo.path).join("tmp");
    if let Some(response) =
        derived_file_response(&req, &version_store, &entry, &path, &derived, &tmp_dir).await?
    {
        return Ok(response);
    }

    stored_file_response(&req, version_store.as_ref(), &entry).await
}

/// Batch download version files
#[tracing::instrument(skip_all)]
#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/versions/batch-download",
    tag = "Version Files",
    description = "Download multiple files as a gzipped tarball by providing their hashes.",
    summary = "Batch download files (Tarball)",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
    ),
    request_body(
        content = Vec<u8>,
        content_type = "application/gzip",
        description = "Gzip compressed binary payload containing a line-delimited list of merkle hashes to download",
    ),
    responses(
        (status = 200, description = "Tarball of all requested files, gzipped.", content_type = "application/gzip"),
    )
)]
pub async fn batch_download(
    req: HttpRequest,
    mut body: web::Payload,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;
    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo(app_data, namespace, &repo_name)?;

    let mut bytes = web::BytesMut::new();
    while let Some(item) = body.next().await {
        bytes.extend_from_slice(&item.map_err(|_| OxenHttpError::FailedToReadRequestPayload)?);
    }

    log::debug!(
        "batch_download got repo [{}] and content_ids size {}",
        repo_name,
        bytes.len()
    );

    let mut gz = GzDecoder::new(&bytes[..]);
    let mut line_delimited_files = String::new();
    if let Err(e) = gz.read_to_string(&mut line_delimited_files) {
        log::error!("Failed to decompress gzip payload: {e}");
        return Err(OxenHttpError::from(e));
    }

    let file_hashes: Vec<String> = line_delimited_files
        .lines()
        .map(str::trim)
        .filter(|hash| !hash.is_empty())
        .filter(|hash| hash.chars().all(|c| c.is_ascii_hexdigit()))
        .map(|hash| hash.to_string())
        .collect();

    log::debug!("Got {} file hashes", file_hashes.len());

    stream_versions_tar_gz(&repo, file_hashes).await
}

/// How many files an archive (a batch download's tarball or a directory export's zip) fetches at
/// once, in order, ahead of the one it is writing: 32.
const ARCHIVE_FETCHES_IN_FLIGHT: usize = 32;

/// The largest file an archive reads into memory while it waits its turn: 4 MiB, one ranged read
/// of an S3 version file. With [`ARCHIVE_FETCHES_IN_FLIGHT`] fetches, an archive holds at most
/// 128 MiB of files ahead of the one it is writing.
const ARCHIVE_MAX_READ_AHEAD_BYTES: u64 = 4 * 1024 * 1024;

/// A version file fetched for an archive.
enum FetchedVersion {
    /// The whole file, read into memory.
    Read(Bytes),
    /// A file over [`ARCHIVE_MAX_READ_AHEAD_BYTES`], opened and not yet read.
    Unread(VersionStream),
}

impl FetchedVersion {
    fn size(&self) -> u64 {
        match self {
            FetchedVersion::Read(bytes) => bytes.len() as u64,
            FetchedVersion::Unread(stream) => stream.size(),
        }
    }

    /// The file's bytes, from memory or from its stream.
    fn into_reader(self) -> Either<Cursor<Bytes>, StreamReader<VersionStream, Bytes>> {
        match self {
            FetchedVersion::Read(bytes) => Either::Left(Cursor::new(bytes)),
            FetchedVersion::Unread(stream) => Either::Right(StreamReader::new(stream)),
        }
    }
}

/// Open the version file `file_hash`, reading it into memory when it is small enough to hold.
async fn fetch_version(
    version_store: Arc<dyn VersionStore>,
    file_hash: String,
) -> Result<FetchedVersion, OxenError> {
    let mut stream = version_store.get_version_stream(&file_hash).await?;
    if stream.size() > ARCHIVE_MAX_READ_AHEAD_BYTES {
        return Ok(FetchedVersion::Unread(stream));
    }
    let mut bytes = BytesMut::with_capacity(stream.size() as usize);
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk?);
    }
    Ok(FetchedVersion::Read(bytes.freeze()))
}

/// Fetch the version file of each of `items`, whose hash `hash` gives, yielding each item with its
/// file in order, up to [`ARCHIVE_FETCHES_IN_FLIGHT`] ahead of the one the caller is writing. Each
/// fetch runs in a task of its own, so the files after the one being written keep arriving while
/// it is written, and dropping the stream aborts the fetches still running. A failed fetch's error
/// is an [`OxenError::VersionFetchFailed`] naming its hash: by then the archive's 200 has gone out,
/// so the error at the end of its body is the only way the client, and logs upstream, can tell
/// which version file could not be served.
fn fetch_versions_ahead<T: Send + 'static>(
    version_store: Arc<dyn VersionStore>,
    items: Vec<T>,
    hash: fn(&T) -> String,
) -> impl Stream<Item = (T, Result<FetchedVersion, OxenError>)> {
    stream::iter(items)
        .map(move |item| {
            let file_hash = hash(&item);
            let fetch = fetch_version(Arc::clone(&version_store), file_hash.clone());
            let task = AbortOnDropHandle::new(tasks::spawn(fetch));
            async move {
                let fetched = task
                    .await
                    .map_err(|cause| OxenError::JoinError {
                        context: "version fetch task failed: ".to_string(),
                        cause,
                    })
                    .flatten()
                    .map_err(|e| OxenError::VersionFetchFailed {
                        file_hash,
                        source: Box::new(e),
                    });
                (item, fetched)
            }
        })
        .buffered(ARCHIVE_FETCHES_IN_FLIGHT)
}

pub async fn stream_versions_tar_gz(
    repo: &LocalRepository,
    file_hashes: Vec<String>,
) -> Result<HttpResponse, OxenHttpError> {
    let version_store = repo.version_store();

    // Pre-flight existence check before sending response headers. Once we commit to a
    // 200 streaming response, a missing blob mid-stream truncates the connection and
    // upstream proxies surface that as a 502 — masking the real cause and triggering
    // client retries. Verifying every hash up front lets us return a structured 404
    // listing the missing hashes so the client can fail fast.
    let missing = version_store.find_missing_versions(&file_hashes).await?;
    if !missing.is_empty() {
        log::warn!(
            "batch_download: {} of {} requested version blob(s) missing on server",
            missing.len(),
            file_hashes.len()
        );
        return Err(OxenHttpError::InternalOxenError(
            OxenError::VersionsMissingOnServer { hashes: missing },
        ));
    }

    let (writer, reader) = tokio::io::duplex(DOWNLOAD_BUFFER_SIZE);

    let (error_tx, error_rx) = tokio::sync::mpsc::unbounded_channel();

    let writer_task = async move {
        let enc = GzipEncoder::new(writer);
        let mut tar = Builder::new(enc);

        let mut fetches = fetch_versions_ahead(version_store, file_hashes, String::clone);

        let mut had_error = false;
        let mut client_gone = false;
        while let Some((file_hash, fetched)) = fetches.next().await {
            let fetched = match fetched {
                Ok(fetched) => fetched,
                Err(e) => {
                    tracing::error!(oxen.file_hash = %file_hash, exception.message = %e, "Failed to get version");
                    error_tx.send(e).ok();
                    had_error = true;
                    break;
                }
            };

            let mut header = tokio_tar::Header::new_gnu();
            header.set_size(fetched.size());
            if let Err(e) = header.set_path(&file_hash) {
                tracing::error!(oxen.file_hash = %file_hash, exception.message = %e, "Failed to set tar path for version");
                error_tx
                    .send(OxenError::basic_str(format!(
                        "Failed to set path for {file_hash}: {e}"
                    )))
                    .ok();
                had_error = true;
                break;
            }
            header.set_mode(0o644);
            header.set_uid(0);
            header.set_gid(0);
            header.set_cksum();

            let appended = tar.append(&header, fetched.into_reader()).await;
            if let Err(e) = appended {
                if is_client_disconnect(&e) {
                    log::debug!("Client stopped reading at version {file_hash}");
                    client_gone = true;
                } else {
                    tracing::error!(oxen.file_hash = %file_hash, exception.message = %e, "Failed to append version to tar");
                    error_tx.send(OxenError::IO(e)).ok();
                    had_error = true;
                }
                break;
            }
            log::debug!("Successfully appended data to tarball for hash: {file_hash}");
        }
        // Stop the fetches still running before finishing the archive.
        drop(fetches);

        // Finishing the tar and the encoder writes the trailing bytes of the response body, which
        // a client that has stopped reading cannot receive.
        if !client_gone && let Err(e) = tar.finish().await {
            if is_client_disconnect(&e) {
                log::debug!("Client stopped reading before the tarball was finished");
                client_gone = true;
            } else {
                log::error!("Failed to finish tar: {e}");
                error_tx.send(OxenError::IO(e)).ok();
                had_error = true;
            }
        }

        if !client_gone {
            match tar.into_inner().await {
                Ok(mut enc) => {
                    if let Err(e) = enc.shutdown().await {
                        if is_client_disconnect(&e) {
                            log::debug!("Client stopped reading before the encoder was flushed");
                            client_gone = true;
                        } else {
                            log::error!("Failed to shutdown gzip encoder: {e}");
                            error_tx.send(OxenError::IO(e)).ok();
                            had_error = true;
                        }
                    }
                }
                Err(e) => {
                    log::error!("Failed to get encoder: {e}");
                    error_tx.send(OxenError::IO(e)).ok();
                    had_error = true;
                }
            };
        }

        if had_error {
            log::warn!("Stream closed due to earlier error");
        } else if !client_gone {
            log::info!("Streaming completed successfully");
        }
    };

    // The body streams after the handler returns, outside the request hub.
    tasks::spawn(writer_task);

    let stream = archive_body_stream(reader, error_rx);

    Ok(HttpResponse::Ok()
        .content_type("application/gzip")
        .streaming(stream))
}

pub async fn stream_versions_zip(
    repo: &LocalRepository,
    files: Vec<FileWithHash>,
) -> Result<HttpResponse, OxenHttpError> {
    let version_store = repo.version_store();
    let (writer, reader) = tokio::io::duplex(DOWNLOAD_BUFFER_SIZE);

    let (error_tx, error_rx) = tokio::sync::mpsc::unbounded_channel();

    let writer_task = async move {
        let compat_writer = writer.compat_write();
        let mut zip_writer = ZipFileWriter::new(compat_writer);
        let mut had_error = false;

        let mut fetches = fetch_versions_ahead(version_store, files, |file| file.hash.clone());
        while let Some((file, fetched)) = fetches.next().await {
            let Some(path) = file.path.to_str() else {
                tracing::error!(oxen.file_path = %file.path.display(), "A directory export's path is not valid UTF-8");
                error_tx
                    .send(OxenError::basic_str("Invalid UTF-8 in path"))
                    .ok();
                had_error = true;
                break;
            };
            let hash = file.hash;

            let fetched = match fetched {
                Ok(fetched) => fetched,
                Err(e) => {
                    tracing::error!(oxen.file_hash = %hash, exception.message = %e, "Could not fetch a version file for a directory export");
                    error_tx.send(e).ok();
                    had_error = true;
                    break;
                }
            };

            let zip_entry = async_zip::ZipEntryBuilder::new(path.into(), Compression::Deflate)
                .uncompressed_size(fetched.size())
                .unix_permissions(0o644)
                .build();
            let entry_writer = match zip_writer.write_entry_stream(zip_entry).await {
                Ok(writer) => writer,
                Err(e) => {
                    tracing::error!(oxen.file_hash = %hash, exception.message = %e, "Could not start a zip entry for a version file");
                    error_tx.send(OxenError::IO(std::io::Error::other(e))).ok();
                    had_error = true;
                    break;
                }
            };

            let mut compat_writer = entry_writer.compat_write();
            if let Err(e) =
                tokio::io::copy_buf(&mut fetched.into_reader(), &mut compat_writer).await
            {
                tracing::error!(oxen.file_hash = %hash, exception.message = %e, "Could not write a version file into its zip entry");
                error_tx.send(OxenError::IO(std::io::Error::other(e))).ok();
                had_error = true;
                break;
            }

            let entry_writer = compat_writer.into_inner();
            if let Err(e) = entry_writer.close().await {
                tracing::error!(oxen.file_hash = %hash, exception.message = %e, "Could not close a version file's zip entry");
                error_tx.send(OxenError::IO(std::io::Error::other(e))).ok();
                had_error = true;
                break;
            }

            tracing::debug!(oxen.file_hash = %hash, "Wrote a version file into the directory export's zip");
        }
        // Stop the fetches still running before finishing the archive.
        drop(fetches);

        if let Err(e) = zip_writer.close().await {
            log::error!("Failed to finish zip file: {e}");
            error_tx.send(OxenError::IO(std::io::Error::other(e))).ok();
            had_error = true;
        } else {
            log::info!("Successfully finished zip file");
        }

        // zip.close() typically handles the shutdown, but we check inner writer if needed
        if !had_error {
            log::info!("Streaming completed successfully");
        } else {
            log::warn!("Stream closed due to earlier error");
        }
    };

    // The body streams after the handler returns, outside the request hub.
    tasks::spawn(writer_task);

    let stream = archive_body_stream(reader, error_rx);

    Ok(HttpResponse::Ok()
        .content_type("application/zip")
        .streaming(stream))
}

#[derive(ToSchema)]
pub struct UploadVersionFile {
    #[schema(value_type = String, format = Binary)]
    pub file: Vec<u8>,
}

/// Batch upload version files
#[utoipa::path(
    post,
    path = "/api/repos/{namespace}/{repo_name}/versions",
    tag = "Version Files",
    description = "Upload multiple files via multipart form, identified by their content hashes. Each part holds a file of at most 10 MiB. Send a larger file through an upload session (`POST /api/repos/{namespace}/{repo_name}/versions/uploads`).",
    summary = "Batch upload files (Multipart)",
    params(
        ("namespace" = String, Path, description = "The namespace of the repository", example = "ox"),
        ("repo_name" = String, Path, description = "The name of the repository", example = "ImageNet-1k"),
    ),
    request_body(
        content_type = "multipart/form-data",
        description = "Multipart upload of files. Each form field 'file[]' or 'file' should contain the file content (optionally gzip compressed), and the filename should be the content hash (e.g., 'file.jpg' is not used, the hash is the identifier).",
        content = UploadVersionFile,
    ),
    responses(
        (status = 200, description = "Files successfully uploaded (check err_files for failures)", body = ErrorFilesResponse),
        (status = 400, description = "Invalid multipart request"),
        (status = 404, description = "Repository not found"),
        (status = 413, description = "A file part is larger than 10 MiB"),
    )
)]
pub async fn batch_upload(
    req: HttpRequest,
    payload: Multipart,
) -> Result<HttpResponse, OxenHttpError> {
    let app_data = app_data(&req)?;

    let namespace = path_param(&req, "namespace")?.to_string();
    let repo_name = path_param(&req, "repo_name")?.to_string();
    let repo = get_repo(app_data, namespace, &repo_name)?;
    let _write = repo_locks::begin_write(&repo)?;
    let err_files = save_multiparts(payload, &repo).await?;
    log::debug!("batch upload complete with err_files: {}", err_files.len());

    Ok(HttpResponse::Ok().json(ErrorFilesResponse {
        status: StatusMessage::resource_created(),
        err_files,
    }))
}

/// Receive each file part of `payload` into memory and store it in `repo`'s version store, several at
/// once. A part's filename is its file's hash. A part holding a file of more than
/// `stream_segment_size()` bytes fails the whole upload with 413. A part that is not gzip data
/// though labeled so, or that fails to store, comes back as an [`ErrorFileInfo`] for the client to
/// retry.
pub async fn save_multiparts(
    mut payload: Multipart,
    repo: &LocalRepository,
) -> Result<Vec<ErrorFileInfo>, OxenHttpError> {
    // Reading the multipart stream stays serial (fields arrive in order), and the stores in flight
    // are capped so the parts held in memory stay bounded.
    let version_store = repo.version_store();

    let max_in_flight = util::concurrency::default_num_threads() * 4; // 32 (or less on small boxes)
    let mut in_flight: JoinSet<Result<Option<ErrorFileInfo>, PartTooLarge>> = JoinSet::new();
    let mut err_files: Vec<ErrorFileInfo> = vec![];

    while let Some(field) = payload.try_next().await.map_err(actix_web::Error::from)? {
        let Some(content_disposition) = field.content_disposition().cloned() else {
            continue;
        };

        if !matches!(content_disposition.get_name(), Some("file[]" | "file")) {
            continue;
        }

        // The file hash is passed in as the filename. In version store, the file hash is the identifier.
        let Some(upload_filehash) = content_disposition.get_filename().map(str::to_string) else {
            return Err(OxenHttpError::BadRequest(
                "Missing hash in multipart request".into(),
            ));
        };
        log::debug!("upload file_hash: {upload_filehash:?}");

        let part =
            receive_part_bytes(field, format!("The file with hash {upload_filehash}")).await?;

        // Bound the in-flight stores (and thus buffered bytes) before dispatching the next one.
        while in_flight.len() >= max_in_flight {
            if let Some(result) = in_flight.join_next().await
                && let Some(err_file) = store_task_result(result)?
            {
                err_files.push(err_file);
            }
        }

        let version_store = Arc::clone(&version_store);
        in_flight.spawn(tasks::inherit_hub(async move {
            // Gunzipping is CPU-bound, so only a gzipped part goes to the blocking pool.
            let file = if part.is_gzipped() {
                match tasks::spawn_blocking_per_item(move || part.into_file()).await {
                    Ok(file) => file?,
                    Err(e) => Err(OxenError::internal_error(format!(
                        "decompression task failed: {e}"
                    ))),
                }
            } else {
                part.into_file()?
            };
            let data = match file {
                Ok(data) => data,
                Err(e) => {
                    tracing::warn!(
                        oxen.file_hash = %upload_filehash,
                        exception.message = %e,
                        "Failed to gunzip an uploaded version file"
                    );
                    return Ok(Some(ErrorFileInfo {
                        hash: upload_filehash,
                        path: None,
                        error: format!("Failed to decompress version: {e}"),
                    }));
                }
            };

            match version_store.store_version(&upload_filehash, data).await {
                Ok(_) => {
                    log::debug!("Successfully stored version for hash: {upload_filehash}");
                    Ok(None)
                }
                Err(e) => {
                    log::error!("Failed to store version for hash {upload_filehash}: {e}");
                    Ok(Some(ErrorFileInfo {
                        hash: upload_filehash,
                        path: None,
                        error: format!("Failed to store version: {e}"),
                    }))
                }
            }
        }));
    }

    while let Some(result) = in_flight.join_next().await {
        if let Some(err_file) = store_task_result(result)? {
            err_files.push(err_file);
        }
    }

    Ok(err_files)
}

// A finished store task's per-file error, if any: `Ok(Some)` is a retryable per-file store
// failure. A part too large to hold, or a `JoinError` (the store task panicked), surfaces as `Err`
// so the batch fails rather than reporting an entry the client would retry in vain.
fn store_task_result(
    result: Result<Result<Option<ErrorFileInfo>, PartTooLarge>, JoinError>,
) -> Result<Option<ErrorFileInfo>, OxenHttpError> {
    match result {
        Ok(Ok(stored)) => Ok(stored),
        Ok(Err(too_large)) => Err(too_large.into()),
        Err(join_err) => Err(OxenError::internal_error(format!(
            "version store task panicked: {join_err}"
        ))
        .into()),
    }
}

#[cfg(test)]
mod tests {
    use super::is_client_disconnect;
    use crate::app_data::OxenAppData;
    use crate::controllers;
    use crate::services;
    use crate::test;
    use actix_multipart::test::create_form_data_payload_and_headers;
    use actix_web::http::StatusCode;
    use actix_web::http::header;
    use actix_web::{App, body, web, web::Bytes};
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use liboxen::constants::stream_segment_size;
    use liboxen::error::OxenError;
    use liboxen::repositories;
    use liboxen::util;
    use liboxen::util::fs::AtomicFile;
    use liboxen::view::{ErrorFilesResponse, FileWithHash, StatusMessageDescription};
    use mime;
    use std::io::{Read, Write};
    use std::path::PathBuf;

    #[actix_web::test]
    async fn test_a_writer_failure_after_the_last_chunk_still_reaches_the_caller() {
        use super::archive_body_stream;
        use futures_util::StreamExt;
        use tokio::io::AsyncWriteExt;

        let (mut writer, reader) = tokio::io::duplex(64 * 1024);
        let (error_tx, error_rx) = tokio::sync::mpsc::unbounded_channel();

        // A complete-looking body, then a failure the writer only discovers at the end.
        writer.write_all(b"archive bytes").await.expect("write");
        writer.flush().await.expect("flush");
        let mut stream = Box::pin(archive_body_stream(reader, error_rx));

        let first = stream.next().await.expect("a chunk");
        assert_eq!(
            first.expect("chunk is ok"),
            Bytes::from_static(b"archive bytes")
        );

        error_tx
            .send(OxenError::basic_str("could not finish the archive"))
            .expect("queue the failure");
        drop(writer);

        let tail = stream.next().await.expect("the failure, not end of body");
        assert!(
            tail.is_err(),
            "a failure reported after the last chunk must not end the body cleanly"
        );
    }

    #[test]
    fn test_a_client_that_stopped_reading_is_not_a_server_failure() {
        use std::io::{Error, ErrorKind};

        for kind in [
            ErrorKind::BrokenPipe,
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionAborted,
        ] {
            assert!(
                is_client_disconnect(&Error::new(kind, "disconnected")),
                "{kind:?} means the client stopped reading"
            );
        }

        for kind in [
            ErrorKind::PermissionDenied,
            ErrorKind::NotFound,
            ErrorKind::OutOfMemory,
            ErrorKind::UnexpectedEof,
        ] {
            assert!(
                !is_client_disconnect(&Error::new(kind, "server side")),
                "{kind:?} is a server-side failure worth reporting"
            );
        }
    }

    #[actix_web::test]
    async fn test_controllers_versions_download_and_batch_upload() -> Result<(), OxenError> {
        liboxen::test::init_test_env();
        let sync_dir = test::get_sync_dir()?;
        let namespace = "Testing-Namespace";
        let repo_name = "Testing-Name";
        let repo = test::create_local_repo(&sync_dir, namespace, repo_name)?;

        util::fs::create_dir_all(repo.path.join("data"))?;
        let relative_path = "data/hello.txt";
        let hello_file = repo.path.join(relative_path);
        let file_content = "Hello";
        util::fs::write_to_path(&hello_file, file_content)?;
        let image_path = "data/pixel.png";
        let image_file = repo.path.join(image_path);
        let png_bytes = [
            0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48,
            0x44, 0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00,
            0x00, 0x1f, 0x15, 0xc4, 0x89, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x44, 0x41, 0x54, 0x78,
            0x9c, 0x63, 0xf8, 0xcf, 0xc0, 0xf0, 0x1f, 0x00, 0x05, 0x00, 0x01, 0xff, 0x89, 0x99,
            0x3d, 0x1d, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
        ];
        AtomicFile::new(&image_file).write(&png_bytes)?;
        // JPEG data under a PNG name, which is resized to a PNG.
        let misnamed_path = "data/jpeg-named.png";
        image::RgbImage::new(1, 1)
            .save_with_format(repo.path.join(misnamed_path), image::ImageFormat::Jpeg)?;
        repositories::add(&repo, &repo.path.join("data")).await?;
        repositories::commit(&repo, "First commit")?;

        let app = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .route(
                    "/oxen/{namespace}/{repo_name}/versions/{version_id}/metadata",
                    web::get().to(controllers::versions::metadata),
                )
                .route(
                    "/oxen/{namespace}/{repo_name}/versions/{resource:.*}",
                    web::get().to(controllers::versions::download),
                )
                .route(
                    "/oxen/{namespace}/{repo_name}/versions",
                    web::post().to(controllers::versions::batch_upload),
                ),
        )
        .await;
        let get = |uri: String| {
            actix_web::test::TestRequest::get()
                .uri(&uri)
                .app_data(OxenAppData::new(sync_dir.to_path_buf()))
                .to_request()
        };

        // A version id the store cannot turn into a path is answered, rather than taken as far
        // as the store, and one that could name a version file is answered as absent.
        for version_id in ["nonexistent", "zz"] {
            let uri = format!("/oxen/{namespace}/{repo_name}/versions/{version_id}/metadata");
            let resp = actix_web::test::call_service(&app, get(uri)).await;
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "{version_id:?} is not a version file hash"
            );
        }
        let uri = format!(
            "/oxen/{namespace}/{repo_name}/versions/abcdef0123456789abcdef0123456789/metadata"
        );
        let resp = actix_web::test::call_service(&app, get(uri)).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let uri = format!("/oxen/{namespace}/{repo_name}/versions/main/{relative_path}");
        let resp = actix_web::test::call_service(&app, get(uri)).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            file_content.len().to_string().as_str()
        );
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
                .unwrap(),
            header::CONTENT_LENGTH.as_str()
        );
        let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        assert_eq!(bytes, "Hello");

        // A resized image's Content-Length is the length of the resized body.
        let uri =
            format!("/oxen/{namespace}/{repo_name}/versions/main/{image_path}?width=2&height=2");
        let resp = actix_web::test::call_service(&app, get(uri)).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
                .unwrap(),
            header::CONTENT_LENGTH.as_str()
        );
        let content_length = resp
            .headers()
            .get(header::CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let bytes = body::to_bytes(resp.into_body()).await.unwrap();
        assert_eq!(content_length, bytes.len());
        let resized = image::load_from_memory(&bytes).expect("the resized image decodes");
        assert_eq!(
            (resized.width(), resized.height()),
            (1, 1),
            "a size over the image's own gets the image at its own size"
        );

        // A resized image's Content-Type is the format it was encoded in, not the source's.
        let uri =
            format!("/oxen/{namespace}/{repo_name}/versions/main/{misnamed_path}?width=1&height=1");
        let resp = actix_web::test::call_service(&app, get(uri)).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let content_type = resp.headers().get(header::CONTENT_TYPE).cloned();
        let bytes = body::to_bytes(resp.into_body()).await.unwrap();
        assert_eq!(
            content_type.expect("a resized image should send its content type"),
            image::guess_format(&bytes)
                .expect("a resized image should be in a known format")
                .to_mime_type()
        );

        // Through the routes the server registers, a HEAD answers with GET's headers and no body.
        let routed = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .service(web::scope("/oxen/{namespace}/{repo_name}").service(services::versions())),
        )
        .await;
        let head = |uri: String| {
            actix_web::test::TestRequest::default()
                .method(actix_web::http::Method::HEAD)
                .uri(&uri)
                .to_request()
        };
        let uri = format!("/oxen/{namespace}/{repo_name}/versions/main/{relative_path}");
        let resp = actix_web::test::call_service(&routed, head(uri)).await;
        assert_eq!(resp.status(), StatusCode::OK, "HEAD of a version file");
        assert_eq!(
            resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            file_content.len().to_string().as_str()
        );
        assert!(
            resp.headers().contains_key(header::ETAG),
            "HEAD sends the ETag"
        );
        let bytes = body::to_bytes(resp.into_body()).await.unwrap();
        assert!(bytes.is_empty(), "HEAD sent {bytes:?}");

        // A size up to 2048 is accepted, and one of zero or over 2048 is refused, on HEAD too.
        for (query, status) in [
            ("height=2048", actix_web::http::StatusCode::OK),
            ("width=0", actix_web::http::StatusCode::BAD_REQUEST),
            ("height=2049", actix_web::http::StatusCode::BAD_REQUEST),
        ] {
            let uri = format!("/oxen/{namespace}/{repo_name}/versions/main/{image_path}?{query}");
            let resp = actix_web::test::call_service(&routed, head(uri.clone())).await;
            assert_eq!(resp.status(), status, "HEAD {query}");
            let resp = actix_web::test::call_service(&app, get(uri)).await;
            assert_eq!(resp.status(), status, "{query}");
        }

        let uri =
            format!("/oxen/{namespace}/{repo_name}/versions/nonexistent_commit_id/{relative_path}");
        let resp = actix_web::test::call_service(&app, get(uri)).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::NOT_FOUND);

        let uri = format!("/oxen/{namespace}/{repo_name}/versions");
        let file_content = "Test Content";
        let file_hash = util::hasher::hash_str(file_content);

        // compress file content
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(file_content.as_bytes())?;
        let compressed_bytes = encoder.finish()?;

        // create multipart request
        let (body, headers) = create_form_data_payload_and_headers(
            "file[]",
            Some(file_hash.clone()),
            Some("application/gzip".parse::<mime::Mime>().unwrap()),
            Bytes::from(compressed_bytes),
        );
        let req = actix_web::test::TestRequest::post()
            .uri(&uri)
            .app_data(OxenAppData::new(sync_dir.to_path_buf()));
        let req = headers
            .into_iter()
            .fold(req, |req, hdr| req.insert_header(hdr))
            .set_payload(body)
            .to_request();

        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        let response: ErrorFilesResponse = serde_json::from_slice(&bytes)?;
        assert_eq!(response.status.status, "success");
        assert!(response.err_files.is_empty());

        // verify file is stored correctly
        let version_store = repo.version_store();
        let stored_data = version_store.get_version(&file_hash).await?;
        assert_eq!(stored_data, file_content.as_bytes());

        // Build one multipart body with several gzipped `file[]` parts sharing a boundary.
        let contents = ["one", "two", "three", "four", "five"];
        let hashes: Vec<String> = contents
            .iter()
            .map(|&c| util::hasher::hash_str(c))
            .collect();
        let boundary = "test-batch-boundary";
        let mut body: Vec<u8> = Vec::new();
        for (content, hash) in contents.iter().zip(&hashes) {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(content.as_bytes())?;
            let compressed = encoder.finish()?;

            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            body.extend_from_slice(
                format!("Content-Disposition: form-data; name=\"file[]\"; filename=\"{hash}\"\r\n")
                    .as_bytes(),
            );
            body.extend_from_slice(b"Content-Type: application/gzip\r\n\r\n");
            body.extend_from_slice(&compressed);
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());

        let req = actix_web::test::TestRequest::post()
            .uri(&uri)
            .app_data(OxenAppData::new(sync_dir.to_path_buf()))
            .insert_header((
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            ))
            .set_payload(body)
            .to_request();

        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        let response: ErrorFilesResponse = serde_json::from_slice(&bytes)?;
        assert_eq!(response.status.status, "success");
        assert!(response.err_files.is_empty());

        // Every file in the batch is stored, independent of store order/concurrency.
        for (content, hash) in contents.iter().zip(&hashes) {
            let stored = version_store.get_version(hash).await?;
            assert_eq!(stored, content.as_bytes());
        }

        // A file of up to `stream_segment_size()` bytes is stored, plain or gzipped, and even
        // gzipped without compression, which makes its part longer than the file. A part holding a
        // larger file, plain or gzipped, fails the request with a 413 that points to upload
        // sessions, and a part that is not gzip data though labeled so comes back for the client to
        // retry.
        let largest = vec![7; stream_segment_size() as usize];
        let too_big = vec![b'x'; stream_segment_size() as usize + 1];
        let gzip_type: mime::Mime = "application/gzip".parse().expect("a valid MIME type");
        let plain = b"plain bytes".to_vec();
        let not_gzip = b"not gzip data".to_vec();
        // Each case's file, how its part is labeled and sent, the status, and whether it is stored.
        for (name, file, content_type, part, status, stored) in [
            (
                "largest",
                &largest,
                gzip_type.clone(),
                test::gzip(&largest, Compression::none())?,
                StatusCode::OK,
                true,
            ),
            (
                "plain",
                &plain,
                mime::APPLICATION_OCTET_STREAM,
                plain.clone(),
                StatusCode::OK,
                true,
            ),
            (
                "too big",
                &too_big,
                mime::APPLICATION_OCTET_STREAM,
                too_big.clone(),
                StatusCode::PAYLOAD_TOO_LARGE,
                false,
            ),
            (
                "unzips too big",
                &too_big,
                gzip_type.clone(),
                test::gzip(&too_big, Compression::default())?,
                StatusCode::PAYLOAD_TOO_LARGE,
                false,
            ),
            (
                "not gzip",
                &not_gzip,
                gzip_type.clone(),
                not_gzip.clone(),
                StatusCode::OK,
                false,
            ),
        ] {
            // The store checks a file's content against the hash its part is named by.
            let hash = util::hasher::hash_buffer(file);
            let (body, headers) = create_form_data_payload_and_headers(
                "file[]",
                Some(hash.clone()),
                Some(content_type),
                Bytes::from(part),
            );
            let req = actix_web::test::TestRequest::post()
                .uri(&uri)
                .app_data(OxenAppData::new(sync_dir.to_path_buf()));
            let req = headers
                .into_iter()
                .fold(req, |req, hdr| req.insert_header(hdr))
                .set_payload(body)
                .to_request();
            let resp = actix_web::test::call_service(&app, req).await;
            assert_eq!(resp.status(), status, "{name}");
            let bytes = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
            if status == StatusCode::PAYLOAD_TOO_LARGE {
                let refusal: StatusMessageDescription = serde_json::from_slice(&bytes)?;
                assert!(
                    refusal.status_description.contains(&hash)
                        && refusal.status_description.contains("upload session"),
                    "{name}: {}",
                    refusal.status_description
                );
            } else {
                // A file that is not stored comes back for the client to retry.
                let response: ErrorFilesResponse = serde_json::from_slice(&bytes)?;
                let retried: Vec<&str> =
                    response.err_files.iter().map(|f| f.hash.as_str()).collect();
                let expected: Vec<&str> = if stored { vec![] } else { vec![hash.as_str()] };
                assert_eq!(retried, expected, "{name}");
            }
            assert_eq!(version_store.version_exists(&hash).await?, stored, "{name}");
            if stored {
                assert_eq!(&version_store.get_version(&hash).await?, file, "{name}");
            }
        }

        // A batch download writes every file in the order asked, with more files than it fetches
        // at once and one too large to read ahead early in the batch.
        let mut files: Vec<Vec<u8>> = (0..40)
            .map(|i| format!("batch download file {i}").into_bytes())
            .collect();
        files.insert(1, vec![3; 4 * 1024 * 1024 + 1]);
        files.insert(2, Vec::new());
        let mut batch_hashes = Vec::new();
        for file in &files {
            let hash = util::hasher::hash_buffer(file);
            version_store
                .store_version(&hash, Bytes::from(file.clone()))
                .await?;
            batch_hashes.push(hash);
        }
        let app = actix_web::test::init_service(
            App::new()
                .app_data(OxenAppData::new(sync_dir.clone()))
                .route(
                    "/oxen/{namespace}/{repo_name}/versions/batch-download",
                    web::post().to(controllers::versions::batch_download),
                ),
        )
        .await;
        let req = actix_web::test::TestRequest::post()
            .uri(&format!(
                "/oxen/{namespace}/{repo_name}/versions/batch-download"
            ))
            .app_data(OxenAppData::new(sync_dir.to_path_buf()))
            .set_payload(test::gzip(
                batch_hashes.join("\n").as_bytes(),
                Compression::default(),
            )?)
            .to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(&body[..]));
        let mut downloaded = Vec::new();
        for entry in archive.entries()? {
            let mut entry = entry?;
            let path = entry.path()?.to_string_lossy().into_owned();
            let mut bytes = Vec::new();
            entry.read_to_end(&mut bytes)?;
            downloaded.push((path, bytes));
        }
        let expected: Vec<(String, Vec<u8>)> = batch_hashes
            .iter()
            .cloned()
            .zip(files.iter().cloned())
            .collect();
        assert!(
            downloaded == expected,
            "the archive holds each file asked for, in order: got {:?}",
            downloaded.iter().map(|(path, _)| path).collect::<Vec<_>>()
        );

        // A directory export writes the same files into a zip in the order asked, each under its
        // path and with the size its entry header gives.
        let export: Vec<FileWithHash> = batch_hashes
            .iter()
            .enumerate()
            .map(|(i, hash)| FileWithHash {
                path: PathBuf::from(format!("dir/file{i}.bin")),
                hash: hash.clone(),
            })
            .collect();
        let resp = controllers::versions::stream_versions_zip(&repo, export)
            .await
            .expect("the export starts");
        assert_eq!(resp.status(), StatusCode::OK);
        let body = actix_http::body::to_bytes(resp.into_body()).await.unwrap();
        let mut zip =
            zip::ZipArchive::new(std::io::Cursor::new(body)).expect("the export is a zip");
        let mut exported = Vec::new();
        for index in 0..zip.len() {
            let mut entry = zip.by_index(index).expect("the entry opens");
            let path = entry.name().to_string();
            let mut bytes = Vec::new();
            entry
                .read_to_end(&mut bytes)
                .expect("the entry reads back with a matching CRC");
            assert_eq!(entry.size(), bytes.len() as u64, "{path}");
            exported.push((path, bytes));
        }
        let expected: Vec<(String, Vec<u8>)> = (0..files.len())
            .map(|i| format!("dir/file{i}.bin"))
            .zip(files)
            .collect();
        assert!(
            exported == expected,
            "the zip holds each file asked for, in order: got {:?}",
            exported.iter().map(|(path, _)| path).collect::<Vec<_>>()
        );

        test::cleanup_repo_and_sync_dir(repo, &sync_dir)?;
        Ok(())
    }
}
