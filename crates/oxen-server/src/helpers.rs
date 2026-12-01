use std::future::Future;
use std::io::{self, BufWriter, Write};
use std::panic;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use actix_multipart::Field;
use actix_web::body;
use actix_web::http::header::{
    self, ContentRange, ContentRangeSpec, ETag, EntityTag, IfNoneMatch, IfRange, Range,
};
use actix_web::http::{Method, StatusCode};
use actix_web::web::{Bytes, BytesMut, Payload};
use actix_web::{HttpMessage, HttpRequest, HttpResponse, HttpResponseBuilder};
use bytesize::ByteSize;
use futures_util::TryStreamExt as _;
use futures_util::stream::{self, StreamExt as _};
use liboxen::api::requests::RepoNew;
use liboxen::constants::{STREAMING_BUF_SIZE, stream_segment_size};
use liboxen::error::{OxenError, StringError};
use liboxen::model::MerkleHash;
use liboxen::model::merkle_tree::node::FileNode;
use liboxen::model::metadata::metadata_image::ImgResize;
use liboxen::model::metadata::metadata_video::VideoThumbnail;
use liboxen::model::{LocalRepository, User};
use liboxen::repositories;
use liboxen::repositories::versions::previews;
use liboxen::storage::VersionStore;
use liboxen::util;
use liboxen::util::compression::decompress_gzip_capped;
use liboxen::view::StatusMessage;
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, Interval, interval_at};
use tokio_util::io::{StreamReader, SyncIoBridge};

use crate::app_data::OxenAppData;
use crate::errors::OxenHttpError;
use crate::tasks;

/// Look up a repo by `<namespace>/<name>` under the server's sync dir.
pub fn get_repo(
    app_data: &OxenAppData,
    namespace: impl AsRef<str>,
    name: impl AsRef<str>,
) -> Result<LocalRepository, OxenHttpError> {
    let repo = repositories::get_by_namespace_and_name(
        &app_data.path,
        &namespace,
        &name,
        app_data.config.storage.s3(),
    )?;
    let Some(repo) = repo else {
        return Err(
            OxenError::RepoNotFound(Box::new(RepoNew::from_namespace_name(
                &namespace, &name, None,
            )))
            .into(),
        );
    };
    Ok(repo)
}

/// Look up a repo by `<namespace>/<name>` under the server's sync dir, off the async worker.
pub async fn get_repo_async(
    app_data: &OxenAppData,
    namespace: &str,
    name: &str,
) -> Result<LocalRepository, OxenHttpError> {
    let repo = repositories::get_by_namespace_and_name_async(
        &app_data.path,
        namespace,
        name,
        app_data.config.storage.s3(),
    )
    .await?;
    let Some(repo) = repo else {
        return Err(
            OxenError::RepoNotFound(Box::new(RepoNew::from_namespace_name(
                namespace, name, None,
            )))
            .into(),
        );
    };
    Ok(repo)
}

/// The detail of the 400 a request gets when the commit it has the server write lacks an author
/// name or email.
pub(crate) const MISSING_COMMIT_AUTHOR: &str = "Commits need an author name and email. Set them \
    with `oxen config --name \"Your Name\" --email you@example.com` and try again.";

/// Refuses a commit author whose `name` or `email` is blank, with a 400 carrying
/// [`MISSING_COMMIT_AUTHOR`].
pub(crate) fn require_commit_author(name: &str, email: &str) -> Result<(), OxenHttpError> {
    if name.trim().is_empty() || email.trim().is_empty() {
        return Err(OxenHttpError::BadRequest(MISSING_COMMIT_AUTHOR.into()));
    }
    Ok(())
}

/// The author of a commit the server writes: `name` and `email`, or a 400 carrying
/// [`MISSING_COMMIT_AUTHOR`] when either is missing or blank.
pub fn create_user_from_options(
    name: Option<String>,
    email: Option<String>,
) -> actix_web::Result<User, OxenHttpError> {
    let (Some(name), Some(email)) = (name, email) else {
        return Err(OxenHttpError::BadRequest(MISSING_COMMIT_AUTHOR.into()));
    };
    require_commit_author(&name, &email)?;
    Ok(User { name, email })
}

pub fn expose_response_header(builder: &mut HttpResponseBuilder, header_name: header::HeaderName) {
    builder.append_header((header::ACCESS_CONTROL_EXPOSE_HEADERS, header_name.as_str()));
}

pub fn expose_content_length(builder: &mut HttpResponseBuilder) {
    expose_response_header(builder, header::CONTENT_LENGTH);
}

/// The header naming the last commit that changed a served file.
const REVISION_HEADER: &str = "oxen-revision-id";

pub fn file_stream_response(
    mime_type: &str,
    last_commit_id: &str,
    content_length: Option<u64>,
) -> HttpResponseBuilder {
    let mut response = HttpResponse::Ok();
    response.content_type(mime_type);
    if let Some(content_length) = content_length {
        response.no_chunking(content_length);
    }
    response.insert_header((REVISION_HEADER, last_commit_id));
    expose_content_length(&mut response);
    response
}

/// The response that serves `file`'s stored bytes, or for a HEAD its headers alone, with the
/// file's content hash as its strong ETag. A matching `If-None-Match` gets 304, and on a GET, one
/// byte range in `Range` gets 206 with that part, or 416 when it lies past the end of the file.
pub(crate) async fn stored_file_response(
    req: &HttpRequest,
    version_store: &dyn VersionStore,
    file: &FileNode,
) -> Result<HttpResponse, OxenHttpError> {
    let hash = *file.hash();
    let size = file.num_bytes();
    let last_commit_id = file.last_commit_id().to_string();
    let etag = EntityTag::new_strong(hash.to_string());

    // RFC 9110 evaluates If-None-Match before Range, and compares its tags weakly.
    let unchanged = match req.get_header::<IfNoneMatch>() {
        Some(IfNoneMatch::Any) => true,
        Some(IfNoneMatch::Items(tags)) => tags.iter().any(|tag| tag.weak_eq(&etag)),
        None => false,
    };
    if unchanged {
        // RFC 9110 has a server ignore preconditions when the answer without them would be an
        // error, so a blob the tree references but the store lost still reports as lost.
        require_stored(version_store, hash).await?;
        return Ok(HttpResponse::NotModified()
            .insert_header(ETag(etag))
            .insert_header((REVISION_HEADER, last_commit_id))
            .finish());
    }

    // RFC 9110 has a server ignore `Range` on a HEAD.
    let head = req.method() == Method::HEAD;
    let answer = if head {
        RangeAnswer::Whole
    } else {
        range_answer(req, &etag, size)
    };
    match answer {
        RangeAnswer::Unsatisfiable => {
            let mut response = HttpResponse::RangeNotSatisfiable();
            add_validators(&mut response, etag);
            let range = ContentRangeSpec::Bytes {
                range: None,
                instance_length: Some(size),
            };
            Ok(response.insert_header(ContentRange(range)).finish())
        }
        RangeAnswer::Part { first, last } => {
            let part = version_store
                .get_version_range_stream(hash, first, last)
                .await?;
            let mut response =
                file_stream_response(file.mime_type(), &last_commit_id, Some(last - first + 1));
            add_validators(&mut response, etag);
            let range = ContentRangeSpec::Bytes {
                range: Some((first, last)),
                instance_length: Some(size),
            };
            Ok(response
                .status(StatusCode::PARTIAL_CONTENT)
                .insert_header(ContentRange(range))
                .streaming(part))
        }
        RangeAnswer::Whole => {
            let mut response = file_stream_response(file.mime_type(), &last_commit_id, Some(size));
            add_validators(&mut response, etag);
            if head {
                // HTTP/1 actix still polls a HEAD response's body to the end and discards it, so
                // streaming the blob here would read the whole file (a full object download on
                // S3) for nothing. Check the blob exists instead, so a missing one is the same
                // error GET returns, and answer with GET's headers over an empty body.
                require_stored(version_store, hash).await?;
                return Ok(response.streaming(stream::empty::<Result<Bytes, io::Error>>()));
            }
            let stream = version_store.get_version_stream(&hash.to_string()).await?;
            Ok(response.streaming(stream))
        }
    }
}

/// A download's query for a resized copy of an image or a thumbnail of a video, in place of the
/// stored file.
#[derive(Deserialize, Debug)]
pub struct DerivedFileQuery {
    // Shared parameters (can be used for both image resize and video thumbnail)
    pub width: Option<u32>,
    pub height: Option<u32>,
    // Video thumbnail specific parameters
    pub timestamp: Option<f64>,
    pub thumbnail: Option<bool>,
}

/// A copy made from a stored file in place of its own bytes.
enum DerivedFile {
    Resized(ImgResize),
    Thumbnail(VideoThumbnail),
}

/// The response for a download of `file` at `path` whose query asks for a resized copy of an
/// image or a thumbnail of a video, or `None` when it asks for neither of the two that applies to
/// the file's type, so the stored file answers. Neither copy carries the stored file's ETag or
/// serves a byte range, since its bytes are not the stored file's. A HEAD answers with GET's
/// headers and never makes the copy: a cached one sends its length, and one not made yet sends
/// none. `tmp_dir` takes a local copy of a video a thumbnail is made from, when the store needs
/// one.
pub(crate) async fn derived_file_response(
    req: &HttpRequest,
    version_store: &Arc<dyn VersionStore>,
    file: &FileNode,
    path: &Path,
    query: &DerivedFileQuery,
    tmp_dir: &Path,
) -> Result<Option<HttpResponse>, OxenHttpError> {
    let hash = *file.hash();
    let mime_type = file.mime_type();
    let last_commit_id = file.last_commit_id().to_string();

    let derived =
        if (query.width.is_some() || query.height.is_some()) && mime_type.starts_with("image/") {
            // Handle image resize
            DerivedFile::Resized(ImgResize {
                width: query.width,
                height: query.height,
            })
        } else if query.thumbnail == Some(true) && mime_type.starts_with("video/") {
            // Handle video thumbnail - requires thumbnail=true parameter
            DerivedFile::Thumbnail(VideoThumbnail {
                width: query.width,
                height: query.height,
                timestamp: query.timestamp,
                thumbnail: query.thumbnail,
            })
        } else {
            return Ok(None);
        };

    if req.method() == Method::HEAD {
        let (size, content_type) = match &derived {
            DerivedFile::Resized(resize) => {
                previews::cached_image_resize(version_store.as_ref(), hash, path, resize).await?
            }
            DerivedFile::Thumbnail(thumbnail) => {
                let size =
                    previews::cached_video_thumbnail(version_store.as_ref(), hash, thumbnail)
                        .await?;
                (size, "image/jpeg")
            }
        };
        let mut response = file_stream_response(content_type, &last_commit_id, size);
        if size.is_some() {
            // An empty stream keeps the Content-Length the builder carries, as
            // `stored_file_response` does for a HEAD.
            return Ok(Some(
                response.streaming(stream::empty::<Result<Bytes, io::Error>>()),
            ));
        }
        // A GET would make the copy from the version file, so a lost one is the error GET returns.
        require_stored(version_store.as_ref(), hash).await?;
        // A body of no size sends neither Content-Length nor Transfer-Encoding.
        return Ok(Some(response.body(body::None::new())));
    }

    let (stream, size, content_type) = match derived {
        DerivedFile::Resized(resize) => {
            log::debug!("img_resize {resize:?}");
            previews::handle_image_resize(Arc::clone(version_store), hash, path, resize).await?
        }
        DerivedFile::Thumbnail(thumbnail) => {
            log::debug!("video_thumbnail {thumbnail:?}");
            let (stream, size) = previews::handle_video_thumbnail(
                Arc::clone(version_store),
                hash,
                thumbnail,
                tmp_dir,
            )
            .await?;
            (stream, size, "image/jpeg")
        }
    };
    let response =
        file_stream_response(content_type, &last_commit_id, Some(size)).streaming(stream);
    Ok(Some(response))
}

/// Fails with the error a read of the blob would give when the store does not hold `hash`.
async fn require_stored(
    version_store: &dyn VersionStore,
    hash: MerkleHash,
) -> Result<(), OxenHttpError> {
    let hash = hash.to_string();
    if !version_store.version_exists(&hash).await? {
        return Err(OxenError::VersionStoreBlobMissing { hash }.into());
    }
    Ok(())
}

/// Adds the headers a client checks its copy of a stored file against and asks for part of it
/// with: `ETag`, `Accept-Ranges`, and both exposed to browser scripts with `Content-Range`.
fn add_validators(response: &mut HttpResponseBuilder, etag: EntityTag) {
    response
        .insert_header(ETag(etag))
        .insert_header((header::ACCEPT_RANGES, "bytes"));
    for name in [header::ACCEPT_RANGES, header::CONTENT_RANGE, header::ETAG] {
        expose_response_header(response, name);
    }
}

/// What part of a stored file a GET's `Range` asks for.
enum RangeAnswer {
    /// No range, or none this server serves: the whole file with a 200.
    Whole,
    /// Bytes `first..=last`, with a 206.
    Part { first: u64, last: u64 },
    /// A range that starts past the end of the file, with a 416.
    Unsatisfiable,
}

/// What part of a file `size` bytes long, whose ETag is `etag`, the request's `Range` asks for.
fn range_answer(req: &HttpRequest, etag: &EntityTag, size: u64) -> RangeAnswer {
    // A malformed `Range`, or one with several ranges, gets the whole file, as RFC 9110 allows.
    let Some(Range::Bytes(specs)) = req.get_header::<Range>() else {
        return RangeAnswer::Whole;
    };
    let [spec] = specs.as_slice() else {
        return RangeAnswer::Whole;
    };
    // `If-Range` asks for the part only if the file is still the one it names, compared strongly,
    // so bytes of two versions never get spliced together. This server sends no Last-Modified, so
    // a date never matches.
    let names_this_file = match req.get_header::<IfRange>() {
        Some(IfRange::EntityTag(tag)) => tag.strong_eq(etag),
        Some(IfRange::Date(_)) | None => false,
    };
    if req.headers().contains_key(header::IF_RANGE) && !names_this_file {
        return RangeAnswer::Whole;
    }
    match spec.to_satisfiable_range(size) {
        Some((first, last)) => RangeAnswer::Part { first, last },
        None => RangeAnswer::Unsatisfiable,
    }
}

/// Interval between newline keep-alive bytes emitted while a long operation runs.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

/// Stream `work`'s JSON result, emitting a newline keep-alive byte every [`HEARTBEAT_INTERVAL`]
/// until it finishes. The leading newlines keep the idle timers along the connection (proxy, load
/// balancer, client) from firing during the silent stretch while the server processes a request,
/// and every JSON parser skips leading whitespace, so the client reads the final body unchanged.
///
/// The `200 OK` status commits with the first byte, so a failure once the work has started is
/// reported as a `StatusMessage::error` in the body — which the client still reads as a failure via
/// the body's `status` field — rather than as an error status code. `work` must own everything it
/// captures (`'static`); resolve the repo and read the request body before calling this so those
/// failures still return a real error status.
///
/// `work` runs to completion even when the client goes away before reading the body.
///
/// Call from the request handler, not from another task — `work` inherits the calling thread's
/// crash-reporting context, and a panic inside it reports under that request.
pub fn stream_with_heartbeat<F, T>(work: F) -> HttpResponse
where
    F: Future<Output = Result<T, OxenError>> + 'static,
    T: Serialize + 'static,
{
    stream_with_heartbeat_every(work, HEARTBEAT_INTERVAL)
}

/// [`stream_with_heartbeat`] with an explicit heartbeat interval (tests use a short one).
fn stream_with_heartbeat_every<F, T>(work: F, heartbeat_interval: Duration) -> HttpResponse
where
    F: Future<Output = Result<T, OxenError>> + 'static,
    T: Serialize + 'static,
{
    enum State<T> {
        Running {
            work: JoinHandle<Result<T, OxenError>>,
            ticker: Interval,
        },
        Done,
    }

    let body = stream::unfold(
        State::Running {
            work: actix_web::rt::spawn(tasks::inherit_hub(work)),
            ticker: interval_at(Instant::now() + heartbeat_interval, heartbeat_interval),
        },
        |state| async move {
            let State::Running {
                mut work,
                mut ticker,
            } = state
            else {
                return None;
            };
            // An operation that finishes (or fails) within the first interval returns its result
            // with no heartbeat; otherwise emit a newline each interval and keep waiting.
            tokio::select! {
                biased;
                result = &mut work => {
                    // Re-raise a panic inside the work here, where the body reads it.
                    let result = result.unwrap_or_else(|err| panic::resume_unwind(err.into_panic()));
                    Some((Ok(result_to_json_bytes(result)), State::Done))
                }
                _ = ticker.tick() => {
                    Some((
                        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"\n")),
                        State::Running { work, ticker },
                    ))
                }
            }
        },
    );

    HttpResponse::Ok()
        .content_type("application/json")
        .streaming(body)
}

/// Serialize a heartbeat operation's outcome: the value on success, or a `StatusMessage::error`
/// (which the client reads as a failure) on error.
fn result_to_json_bytes<T: Serialize>(result: Result<T, OxenError>) -> Bytes {
    match result {
        Ok(value) => match serde_json::to_vec(&value) {
            Ok(bytes) => Bytes::from(bytes),
            Err(err) => {
                log::error!("failed to serialize heartbeat response body: {err}");
                error_status_bytes(&format!("failed to serialize response: {err}"))
            }
        },
        Err(err) => {
            log::error!("operation behind heartbeat stream failed: {err}");
            error_status_bytes(&err.to_string())
        }
    }
}

fn error_status_bytes(message: &str) -> Bytes {
    match serde_json::to_vec(&StatusMessage::error(message)) {
        Ok(bytes) => Bytes::from(bytes),
        Err(_) => Bytes::from_static(
            b"{\"status\":\"error\",\"status_message\":\"internal serialization error\"}",
        ),
    }
}

/// A request body written to a temporary file, which is deleted when this drops.
pub(crate) struct SpooledBody {
    pub(crate) file: NamedTempFile,
    /// The size of the file.
    pub(crate) len: u64,
}

/// How many chunks of a request body can wait for the disk while it is written to a file. The bound
/// slows a fast client to the speed of the disk rather than keeping the body in memory.
const SPOOL_CHANNEL_CAPACITY: usize = 8;

/// Write `body` to a new temporary file in `dir`.
pub(crate) async fn spool_to_temp_file(
    mut body: Payload,
    dir: PathBuf,
) -> Result<SpooledBody, OxenHttpError> {
    let (tx, rx) = mpsc::channel::<Bytes>(SPOOL_CHANNEL_CAPACITY);
    let chunks = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|chunk| (Ok::<_, io::Error>(chunk), rx))
    });
    let mut reader = SyncIoBridge::new(StreamReader::new(Box::pin(chunks)));
    let writer = tasks::spawn_blocking_per_item(move || -> Result<SpooledBody, OxenError> {
        util::fs::create_dir_all(&dir)?;
        let file = NamedTempFile::new_in(&dir)?;
        let mut buffered = BufWriter::with_capacity(STREAMING_BUF_SIZE, file.as_file());
        let len = io::copy(&mut reader, &mut buffered)?;
        buffered.flush()?;
        drop(buffered); // release the borrow of `file` before handing it back
        Ok(SpooledBody { file, len })
    });
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(actix_web::Error::from)?;
        // A send error means the writer ended early (a write failed). Stop reading and
        // let the join below surface the underlying error.
        if tx.send(chunk).await.is_err() {
            break;
        }
    }
    drop(tx); // close the channel so the writer reads to the end
    let spooled = writer
        .await
        .map_err(|e| OxenError::internal_error(format!("spool task panicked: {e}")))??;
    Ok(spooled)
}

/// How many bytes gzip may add to a file part whose content does not compress, 64 KiB. zlib's own
/// bound adds about 3.2 KiB to 10 MiB.
pub(crate) const GZIP_GROWTH_ALLOWANCE: u64 = 64 * 1024;

/// A multipart file part's bytes as they arrived, before any gunzipping.
pub(crate) struct PartBytes {
    bytes: Bytes,
    gzipped: bool,
    /// What identifies the part to the client.
    label: String,
}

/// A file part that holds a file larger than `stream_segment_size()`, which fails the whole upload
/// with 413. Unlike [`OxenHttpError`], it can be returned from a spawned task.
pub(crate) struct PartTooLarge {
    label: String,
}

impl From<PartTooLarge> for OxenHttpError {
    fn from(part: PartTooLarge) -> Self {
        let limit = ByteSize::b(stream_segment_size()).display().iec();
        OxenHttpError::PayloadTooLarge(StringError::new(format!(
            "{} is larger than the {limit} a file part may hold. Send a larger file through an \
             upload session (POST /versions/uploads).",
            part.label
        )))
    }
}

impl PartBytes {
    /// Whether the part was labeled `application/gzip`, so [`Self::into_file`] gunzips it.
    pub(crate) fn is_gzipped(&self) -> bool {
        self.gzipped
    }

    /// The file the part holds, gunzipped when the part was labeled `application/gzip`. The outer
    /// error is a gzipped part that unzips past `stream_segment_size()` bytes, and the inner one is
    /// a gzipped part that is not gzip data. Gunzipping is CPU-bound, so call this off the async
    /// runtime when [`Self::is_gzipped`].
    pub(crate) fn into_file(self) -> Result<Result<Bytes, OxenError>, PartTooLarge> {
        let PartBytes {
            bytes,
            gzipped,
            label,
        } = self;
        if !gzipped {
            return Ok(Ok(bytes));
        }
        match decompress_gzip_capped(&bytes, stream_segment_size()) {
            Ok(file) => Ok(Ok(Bytes::from(file))),
            Err(OxenError::GzipTooLarge { .. }) => Err(PartTooLarge { label }),
            Err(e) => Ok(Err(e)),
        }
    }
}

/// Receive `field`, the file part that `label` identifies to the client, into memory. Fails with
/// [`PartTooLarge`] once the part passes `stream_segment_size()` bytes, or passes it by more than
/// [`GZIP_GROWTH_ALLOWANCE`] when it is labeled `application/gzip`.
pub(crate) async fn receive_part_bytes(
    mut field: Field,
    label: String,
) -> Result<PartBytes, OxenHttpError> {
    let gzipped = field
        .content_type()
        .is_some_and(|mime| mime.type_() == mime::APPLICATION && mime.subtype() == "gzip");
    let max_len = if gzipped {
        stream_segment_size() + GZIP_GROWTH_ALLOWANCE
    } else {
        stream_segment_size()
    };
    let mut received = BytesMut::new();
    while let Some(chunk) = field.try_next().await.map_err(actix_web::Error::from)? {
        if (received.len() + chunk.len()) as u64 > max_len {
            return Err(PartTooLarge { label }.into());
        }
        received.extend_from_slice(&chunk);
    }
    Ok(PartBytes {
        bytes: received.freeze(),
        gzipped,
        label,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_expose_content_length_sets_header() {
        let mut builder = HttpResponse::Ok();
        expose_content_length(&mut builder);

        let response = builder.finish();
        let value = response
            .headers()
            .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
            .unwrap()
            .to_str()
            .unwrap();

        assert_eq!(value, header::CONTENT_LENGTH.as_str());
    }

    #[test]
    fn test_expose_content_length_appends_to_existing_headers() {
        let mut builder = HttpResponse::Ok();
        builder.insert_header((header::ACCESS_CONTROL_EXPOSE_HEADERS, "X-Existing-Header"));
        expose_content_length(&mut builder);

        let response = builder.finish();
        let values: Vec<&str> = response
            .headers()
            .get_all(header::ACCESS_CONTROL_EXPOSE_HEADERS)
            .map(|value| value.to_str().unwrap())
            .collect();

        assert_eq!(
            values,
            vec!["X-Existing-Header", header::CONTENT_LENGTH.as_str()]
        );
    }

    // A slow operation streams leading newline heartbeats, then its JSON result — and the whole
    // body still deserializes (leading whitespace is skipped), the way the client parses it.
    #[actix_web::test]
    async fn test_stream_with_heartbeat_emits_newlines_then_json() {
        let work = async {
            tokio::time::sleep(Duration::from_millis(60)).await;
            Ok(StatusMessage::success("done"))
        };
        let response = stream_with_heartbeat_every(work, Duration::from_millis(15));
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("collect body");

        assert!(body.starts_with(b"\n"), "expected a leading heartbeat byte");
        let parsed: StatusMessage = serde_json::from_slice(&body).expect("body parses as JSON");
        assert_eq!(parsed.status, "success");
    }

    // A failure once the work has started is reported in the body as an error StatusMessage.
    #[actix_web::test]
    async fn test_stream_with_heartbeat_reports_error_in_body() {
        let work = async { Err::<StatusMessage, _>(OxenError::basic_str("boom")) };
        let response = stream_with_heartbeat_every(work, Duration::from_millis(15));
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("collect body");

        let parsed: StatusMessage = serde_json::from_slice(&body).expect("error body parses");
        assert_eq!(parsed.status, "error");
        assert!(parsed.status_message.contains("boom"));
    }

    // The work behind a body the client never reads still runs to completion.
    #[actix_web::test]
    async fn test_stream_with_heartbeat_finishes_work_whose_body_was_dropped() {
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let work = async move {
            finished_tx.send(()).expect("the test awaits the finish");
            Ok(StatusMessage::success("done"))
        };
        drop(stream_with_heartbeat_every(work, Duration::from_millis(15)));

        assert!(
            finished_rx.await.is_ok(),
            "the work ran to completion after its body was dropped"
        );
    }

    // A fast operation finishes before the first tick, so it emits its result with no heartbeat.
    #[actix_web::test]
    async fn test_stream_with_heartbeat_fast_op_emits_no_heartbeat() {
        let work = async { Ok(StatusMessage::success("done")) };
        let response = stream_with_heartbeat_every(work, Duration::from_millis(15));
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("collect body");

        assert!(
            !body.starts_with(b"\n"),
            "a fast operation should emit no heartbeat"
        );
        let parsed: StatusMessage = serde_json::from_slice(&body).expect("body parses as JSON");
        assert_eq!(parsed.status, "success");
    }
}
