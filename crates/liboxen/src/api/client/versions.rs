use crate::api;
use crate::api::client;
use crate::constants::{max_retries, stream_segment_size};
use crate::error::OxenError;
use crate::model::{CommitEntry, LocalRepository, MerkleHash, RemoteRepository};
use crate::storage::VersionStore;
use crate::tasks;
use crate::util::concurrency;
use crate::util::fs::{AtomicFile, AtomicFileBatch};
use crate::view::versions::{
    BeginVersionUploadRequest, CleanCorruptedVersionsResponse, MISSING_VERSION_FILE_SUFFIX,
    VersionFile, VersionFileResponse, VersionUploadPartResponse, VersionUploadResponse,
    VersionUploadStart, WorkspaceDestination,
};
use crate::view::{ErrorFileInfo, ErrorFilesResponse};

use crate::core::progress::push_progress::PushProgress;
use async_compression::tokio::bufread::GzipDecoder;
use bytes::Bytes;
use flate2::Compression;
use flate2::write::GzEncoder;
use futures_util::StreamExt;
use futures_util::stream;
use http::header::{CONTENT_LENGTH, RETRY_AFTER};
use http::{Method, StatusCode};
use rand::{RngExt, rng};
use tokio_tar::Archive;
use tokio_util::io::{ReaderStream, StreamReader};

use std::collections::HashSet;
use std::io::{SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, BufReader};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinHandle;
use tokio::time::sleep;

// Multipart upload strategy, based off of AWS S3 Multipart Upload and huggingface hf_transfer
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html
// https://github.com/huggingface/hf_transfer/blob/main/src/lib.rs#L104
const BASE_WAIT_TIME: usize = 300;
const MAX_WAIT_TIME: usize = 10_000;

/// Get the size of a version
pub async fn get(
    repository: &RemoteRepository,
    version_id: MerkleHash,
) -> Result<Option<VersionFile>, OxenError> {
    let uri = format!("/versions/{version_id}/metadata");
    let url = api::endpoint::url_from_repo(repository, &uri)?;
    log::debug!("api::client::versions::get {url}");

    let client = client::new_for_url(&url)?;
    let res = client.get(&url).send().await?;
    if res.status() == 404 {
        return Ok(None);
    }

    let body = client::parse_json_body(&url, res).await?;
    let response: Result<VersionFileResponse, serde_json::Error> = serde_json::from_str(&body);
    match response {
        Ok(version_file) => Ok(Some(version_file.version)),
        Err(err) => Err(OxenError::basic_str(format!(
            "api::client::versions::get() Could not deserialize response [{err}]\n{body}"
        ))),
    }
}

pub async fn clean(
    remote_repo: &RemoteRepository,
) -> Result<CleanCorruptedVersionsResponse, OxenError> {
    let uri = "/versions";
    let url = api::endpoint::url_from_repo(remote_repo, uri)?;
    log::debug!("api::client::versions::clean {url}");

    let client = client::new_for_url(&url)?;
    let res = client.delete(&url).send().await?;
    let body = client::parse_json_body(&url, res).await?;
    let response: Result<CleanCorruptedVersionsResponse, serde_json::Error> =
        serde_json::from_str(&body);
    match response {
        Ok(response) => Ok(response),
        Err(err) => Err(OxenError::basic_str(format!(
            "api::client::versions::clean() Could not deserialize response [{err}]\n{body}"
        ))),
    }
}

/// Uploads the large file at `file_path`, whose content hashes to `hash`, in parts, and stages it at
/// `destination` when one is given. A file the server already has is staged without sending it.
pub async fn parallel_large_file_upload(
    remote_repo: &RemoteRepository,
    file_path: &Path,
    hash: MerkleHash,
    destination: Option<WorkspaceDestination>,
    progress: Option<&Arc<PushProgress>>,
) -> Result<(), OxenError> {
    let size = file_path
        .metadata()
        .map_err(|_| OxenError::path_does_not_exist(file_path))?
        .len();
    let client = api::client::new_for_remote_repo(remote_repo)?;
    let url = api::endpoint::url_from_repo(remote_repo, "/versions/uploads")?;
    let request = BeginVersionUploadRequest {
        hash: hash.to_string(),
        size,
        destination,
    };

    // Reports bytes to `progress`, never more than the file's size, so the parts an upload begun
    // again sends a second time are not counted twice.
    let mut reported = 0;
    let mut report = |len: u64| {
        if let Some(progress) = progress {
            let len = len.min(size - reported);
            progress.add_bytes(len);
            reported += len;
        }
    };

    let attempts = max_retries() + 1;
    let mut completed = false;
    for _ in 0..attempts {
        let response =
            send_retrying(|| async { Ok(client.post(&url).json(&request).send().await?) }).await?;
        let body = client::parse_json_body(&url, response).await?;
        let begun: VersionUploadResponse = serde_json::from_str(&body)?;
        let (upload_id, part_size, num_parts, part_window) = match begun.file {
            VersionUploadStart::AwaitingParts {
                upload_id,
                part_size,
                num_parts,
                part_window,
            } => (upload_id, part_size, num_parts, part_window),
            VersionUploadStart::AlreadyStored => {
                completed = true;
                break;
            }
            VersionUploadStart::Unknown => {
                return Err(OxenError::internal_error(format!(
                    "{url} began an upload this client does not recognize: {body}"
                )));
            }
        };

        let parts_url = api::endpoint::url_from_repo(
            remote_repo,
            &format!("/versions/uploads/{upload_id}/parts"),
        )?;
        let requests = Semaphore::new(concurrency::num_threads_for_items(num_parts as usize));
        let mut parts = stream::iter(1..=num_parts)
            .map(|part_number| {
                let offset = (part_number - 1) * part_size;
                let len = part_size.min(size - offset);
                let url = format!("{parts_url}/{part_number}");
                let (client, requests) = (&client, &requests);
                async move {
                    let _request = requests.acquire().await.map_err(|err| {
                        OxenError::internal_error(format!("Failed to wait for a request: {err}"))
                    })?;
                    send_part(client, &url, file_path, offset, len)
                        .await
                        .map(|sent| (sent, len))
                }
            })
            // The server accepts a part at most `part_window` parts past the first it has not
            // hashed, which is never past the first part still in flight.
            .buffered(part_window.max(1) as usize);
        while let Some(sent) = parts.next().await {
            let (sent, len) = sent?;
            match sent {
                PartSent::Stored => report(len),
                PartSent::Completed => {
                    completed = true;
                    break;
                }
                PartSent::UploadGone => break,
            }
        }
        if completed {
            break;
        }
        // The server no longer has the upload: it completed without a response reaching us, or it
        // was aborted. Beginning again tells the two apart.
        log::debug!("Beginning the upload of {hash} again");
    }
    if !completed {
        return Err(OxenError::internal_error(format!(
            "{url} did not complete the upload of {hash} after {attempts} attempts"
        )));
    }
    report(size);
    if let Some(progress) = progress {
        progress.add_files(1);
    }
    Ok(())
}

/// What sending one part of an upload did.
#[derive(Debug, PartialEq, Eq)]
enum PartSent {
    /// The server stored the part, and waits for others.
    Stored,
    /// The part completed the upload.
    Completed,
    /// The server no longer has the upload.
    UploadGone,
}

/// Send the `len` bytes of `file_path` at `offset` as the part at `url`.
async fn send_part(
    client: &reqwest::Client,
    url: &str,
    file_path: &Path,
    offset: u64,
    len: u64,
) -> Result<PartSent, OxenError> {
    // A part sent again is ignored once the server stores it, so a part whose response is lost
    // partway through is sent again to learn what became of it.
    for _ in 0..=max_retries() {
        let response = send_retrying(|| async {
            let mut file = tokio::fs::File::open(file_path).await?;
            file.seek(SeekFrom::Start(offset)).await?;
            let body = reqwest::Body::wrap_stream(ReaderStream::with_capacity(
                file.take(len),
                1024 * 1024,
            ));
            Ok(client
                .put(url)
                .header(CONTENT_LENGTH, len)
                .body(body)
                .send()
                .await?)
        })
        .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(PartSent::UploadGone);
        }
        let body = match client::parse_json_body(url, response).await {
            Err(OxenError::HTTP(err)) if err.is_body() || err.is_decode() => {
                log::warn!("Lost the response for the part at {url}: {err}");
                continue;
            }
            body => body?,
        };
        let stored: VersionUploadPartResponse = serde_json::from_str(&body)?;
        return Ok(if stored.completed {
            PartSent::Completed
        } else {
            PartSent::Stored
        });
    }
    Err(OxenError::internal_error(format!(
        "Lost every response for the part at {url}"
    )))
}

/// Send the request `send` makes, and send it again when it fails to send or gets a response that
/// may clear up on its own (408, 425, 429, or a 5xx other than 501 and 505), up to `max_retries` times.
/// Each retry waits for the response's `Retry-After`, or else a backoff. Returns the last response.
async fn send_retrying<F, Fut>(mut send: F) -> Result<reqwest::Response, OxenError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<reqwest::Response, OxenError>>,
{
    let max_retries = max_retries();
    let transient = |status: StatusCode| match status {
        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_EARLY | StatusCode::TOO_MANY_REQUESTS => true,
        StatusCode::NOT_IMPLEMENTED | StatusCode::HTTP_VERSION_NOT_SUPPORTED => false,
        status => status.is_server_error(),
    };
    let mut attempt = 0;
    loop {
        let sent = send().await;
        let retry_after = match &sent {
            Ok(response) if !transient(response.status()) => return sent,
            Ok(response) => response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|seconds| seconds.parse().ok())
                .map(Duration::from_secs),
            Err(err) => {
                log::warn!("Failed to send a request, attempt {attempt}: {err}");
                None
            }
        };
        if attempt >= max_retries {
            return sent;
        }
        let backoff = || {
            Duration::from_millis(exponential_backoff(BASE_WAIT_TIME, attempt, MAX_WAIT_TIME) as u64)
        };
        sleep(retry_after.unwrap_or_else(backoff)).await;
        attempt += 1;
    }
}

/// What a batch download stored, and the files it found the server has no version file for.
pub(crate) struct DownloadedBatch {
    /// The total size of the files stored.
    pub(crate) size: u64,
    /// The `(hash, path)` pairs of the files the server has no version file for.
    pub(crate) missing: Vec<(String, PathBuf)>,
}

/// Download the version files `entries` gives the hashes of into `destination`, making up to
/// `max_retries` attempts (at least one) with a growing wait between them until one succeeds or
/// fails in a way retrying cannot fix. `entries` pairs each hash with the path it is for, which a
/// directory destination writes to and errors report. A file the server has no version file for is
/// returned in [`DownloadedBatch::missing`], with the rest stored. Each file bound for a directory
/// is read whole into memory, and the batch's are published together once it ends.
#[tracing::instrument(skip_all)]
pub(crate) async fn download_batch(
    remote_repo: &RemoteRepository,
    entries: &[(String, PathBuf)],
    destination: &DownloadDestination,
) -> Result<DownloadedBatch, OxenError> {
    let attempts = (max_retries() as u64).max(1);
    let mut attempt = 1;
    let last_err = loop {
        match try_download_batch(remote_repo, entries, destination).await {
            Ok(downloaded) => return Ok(downloaded),
            // Short-circuit on errors that won't change on retry (auth failures, 4xx responses).
            // Without this, a doomed pull pays the full exponential backoff before surfacing the
            // diagnostic.
            Err(err) if err.is_fatal_for_retry() => return Err(err),
            Err(err) if attempt == attempts => break err,
            Err(err) => {
                tracing::warn!(
                    exception.message = %err,
                    "Could not download a batch of version files, so it is retried"
                );
                sleep(Duration::from_secs(attempt * attempt)).await;
                attempt += 1;
            }
        }
    };

    let last_error = last_err.to_string();
    tracing::error!(
        oxen.entry_count = entries.len(),
        exception.message = %last_error,
        "A batch download of version files failed on every attempt"
    );
    Err(OxenError::DownloadBatchExhausted {
        num_files: entries.len(),
        attempts,
        entries: entries.to_vec(),
        last_error,
    })
}

/// Ask the server for the version files `entries` gives the hashes of, and return the tarball its
/// response streams, with an entry for each file in the order asked. The entry for a file the
/// server has no version file for is empty, with [`MISSING_VERSION_FILE_SUFFIX`] after its hash.
async fn request_batch(
    remote_repo: &RemoteRepository,
    entries: &[(String, PathBuf)],
) -> Result<Archive<impl AsyncRead + Unpin + Send + use<>>, OxenError> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    for (hash, _path) in entries {
        encoder.write_all(format!("{hash}\n").as_bytes())?;
    }
    let body = encoder.finish()?;

    let url = api::endpoint::url_from_repo(remote_repo, "/versions")?;
    let client = client::new_for_url(&url)?;
    let query_method = Method::from_bytes(b"QUERY")
        .map_err(|err| OxenError::internal_error(format!("Not an HTTP method: {err}")))?;
    let res = client.request(query_method, &url).body(body).send().await?;
    let res = client::handle_non_json_response(&url, res).await?;

    let reader = StreamReader::new(
        res.bytes_stream()
            .map(|chunk| chunk.map_err(std::io::Error::other)),
    );
    Ok(Archive::new(GzipDecoder::new(BufReader::new(reader))))
}

/// Where a download puts each file it receives.
#[derive(Clone)]
pub(crate) enum DownloadDestination {
    /// A local version store, under each file's hash.
    VersionStore(Arc<dyn VersionStore>),
    /// A directory, at each file's path, checked against its hash.
    Directory(PathBuf),
}

/// How many files of a batch bound for a directory wait, read into memory, for the thread writing
/// them: 2, each at most [`stream_segment_size`].
const DIRECTORY_WRITES_IN_FLIGHT: usize = 2;

/// Writes the files of one attempt at a batch into a directory: each to a temp file on a blocking
/// thread as it arrives, then all of them into place together. Dropped before
/// [`publish`][Self::publish], it leaves the directory as it was.
struct DirectoryWriter<'a> {
    dst: &'a Path,
    files: mpsc::Sender<(AtomicFile, Bytes)>,
    writer: JoinHandle<Result<AtomicFileBatch, OxenError>>,
}

impl<'a> DirectoryWriter<'a> {
    /// Start writing files under `dst`.
    fn start(dst: &'a Path) -> Self {
        let (files, mut received) =
            mpsc::channel::<(AtomicFile, Bytes)>(DIRECTORY_WRITES_IN_FLIGHT);
        let root = dst.to_path_buf();
        let writer = tasks::spawn_blocking(move || {
            let batch = AtomicFileBatch::new(&root);
            while let Some((file, contents)) = received.blocking_recv() {
                batch.write(file, &contents)?;
            }
            Ok(batch)
        });
        Self { dst, files, writer }
    }

    /// Write `contents` to a temp file for `path`, checked against `hash`.
    async fn write(&mut self, hash: &str, path: &Path, contents: Bytes) -> Result<(), OxenError> {
        let file = AtomicFile::new(self.dst.join(path)).with_hash(hash.parse()?);
        if self.files.send((file, contents)).await.is_err() {
            // The writer stopped early, and its result says why
            return Err(match (&mut self.writer).await? {
                Err(err) => err,
                Ok(_) => OxenError::internal_error("A batch download's writer stopped early"),
            });
        }
        Ok(())
    }

    /// Move every file written into place.
    async fn publish(self) -> Result<(), OxenError> {
        drop(self.files);
        let batch = self.writer.await??;
        tasks::spawn_blocking(move || batch.publish()).await?
    }
}

/// Where one attempt at a batch puts each file it receives.
enum BatchWriter<'a> {
    VersionStore(&'a Arc<dyn VersionStore>),
    Directory(DirectoryWriter<'a>),
}

/// One attempt at [`download_batch`].
async fn try_download_batch(
    remote_repo: &RemoteRepository,
    entries: &[(String, PathBuf)],
    destination: &DownloadDestination,
) -> Result<DownloadedBatch, OxenError> {
    let mut archive = request_batch(remote_repo, entries).await?;
    let mut writer = match destination {
        DownloadDestination::VersionStore(version_store) => {
            BatchWriter::VersionStore(version_store)
        }
        DownloadDestination::Directory(dst) => BatchWriter::Directory(DirectoryWriter::start(dst)),
    };
    let mut downloaded = DownloadedBatch {
        size: 0,
        missing: Vec::new(),
    };
    let mut unreceived = entries.iter();

    // Store each file of the archive, in the order the batch asked for them
    let mut files = archive.entries()?;
    while let Some(file) = files.next().await {
        let Some(entry @ (hash, path)) = unreceived.next() else {
            return Err(OxenError::internal_error(
                "A batch download sent more files than it asked for",
            ));
        };
        let mut file = file.map_err(|err| {
            OxenError::internal_error(format!("Could not read {path:?} from a batch: {err}"))
        })?;
        let name = file.path()?.to_string_lossy().into_owned();
        if name.strip_suffix(MISSING_VERSION_FILE_SUFFIX) == Some(hash) {
            downloaded.missing.push(entry.clone());
            continue;
        }
        if name != *hash {
            return Err(OxenError::internal_error(format!(
                "A batch download sent {name} where it asked for {hash}"
            )));
        }

        let file_size = file.header().raw_file_size()?;
        match &mut writer {
            BatchWriter::VersionStore(version_store) => {
                version_store
                    .store_version_from_reader(hash, Box::new(file), file_size)
                    .await?
            }
            BatchWriter::Directory(directory) => {
                // The size comes from the server, so it sizes the buffer only up to the largest
                // file a batch is asked for
                let capacity = file_size.min(stream_segment_size());
                let mut contents = Vec::with_capacity(usize::try_from(capacity).unwrap_or(0));
                file.read_to_end(&mut contents).await?;
                directory.write(hash, path, contents.into()).await?;
            }
        }
        downloaded.size += file_size;
    }
    if unreceived.next().is_some() {
        return Err(OxenError::internal_error(
            "A batch download ended before all its files",
        ));
    }
    if let BatchWriter::Directory(directory) = writer {
        directory.publish().await?;
    }
    Ok(downloaded)
}

/// Multipart batch upload with retry
/// Uploads a batch of small files to the server in parallel and retries on failure
/// Returns a list of files that failed to upload
pub async fn multipart_batch_upload_with_retry(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    chunk: &[CommitEntry],
    client: &reqwest::Client,
) -> Result<(), OxenError> {
    let mut files_to_retry: Vec<ErrorFileInfo> = vec![];
    let mut attempt: usize = 0;
    let max_retries = max_retries();
    // Held so an exhausted retry budget reports the transport failure that actually stopped us,
    // rather than an empty per-file list.
    let mut transport_err: Option<OxenError> = None;

    while attempt < max_retries {
        attempt += 1;

        match multipart_batch_upload(
            local_repo,
            remote_repo,
            chunk,
            client,
            files_to_retry.clone(),
        )
        .await
        {
            Ok(err_files) => {
                transport_err = None;
                files_to_retry = err_files;
                if files_to_retry.is_empty() {
                    return Ok(());
                }
            }
            // The batch never reached the server, or its response was lost. Re-post the same set:
            // version files are content-addressed, so the server treats a repeat as a no-op. Without
            // this the whole push dies on one dropped connection, and a push fans out to many
            // concurrent batches, so a small per-connection failure rate fails most pushes.
            Err(err) if !err.is_fatal_for_retry() => {
                log::warn!(
                    "versions batch upload attempt {attempt} of {max_retries} failed: {err}"
                );
                transport_err = Some(err);
            }
            Err(err) => return Err(err),
        }

        if attempt < max_retries {
            let wait_time = exponential_backoff(BASE_WAIT_TIME, attempt, MAX_WAIT_TIME);
            sleep(Duration::from_millis(wait_time as u64)).await;
        }
    }

    match transport_err {
        Some(err) => Err(err),
        None => Err(OxenError::basic_str(format!(
            "Failed to upload files: {files_to_retry:#?}"
        ))),
    }
}

pub async fn multipart_batch_upload(
    local_repo: &LocalRepository,
    remote_repo: &RemoteRepository,
    chunk: &[CommitEntry],
    client: &reqwest::Client,
    files_to_retry: Vec<ErrorFileInfo>,
) -> Result<Vec<ErrorFileInfo>, OxenError> {
    let version_store = local_repo.version_store();
    let mut form = reqwest::multipart::Form::new();
    let mut err_files: Vec<ErrorFileInfo> = vec![];

    // if it's the first try, we don't have any files to retry
    let retry_hashes: HashSet<String> = if files_to_retry.is_empty() {
        HashSet::new()
    } else {
        files_to_retry.iter().map(|f| f.hash.clone()).collect()
    };

    for commit_entry in chunk {
        let file_hash = &commit_entry.hash;

        // if it's not the first try and the file is not in the retry list, skip
        if !files_to_retry.is_empty() && !retry_hashes.contains(file_hash) {
            continue;
        }

        let data = version_store.get_version(file_hash).await?;
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        std::io::copy(&mut data.as_slice(), &mut encoder)?;
        let compressed_bytes = match encoder.finish() {
            Ok(bytes) => bytes,
            Err(e) => {
                log::error!("Failed to finish gzip for file {}: {}", file_hash, e);
                err_files.push(ErrorFileInfo {
                    hash: file_hash.clone(),
                    path: None,
                    error: format!("Failed to finish gzip for file {}: {}", file_hash, e),
                });
                continue;
            }
        };

        let file_part = reqwest::multipart::Part::bytes(compressed_bytes)
            .file_name(commit_entry.hash.clone())
            .mime_str("application/gzip")?;
        form = form.part("file[]", file_part);
    }

    // If there are nodes to mark as synced, re-route API call
    let uri = ("/versions").to_string();

    let url = api::endpoint::url_from_repo(remote_repo, &uri)?;

    // Post the node hashes to sync on the first chunk upload

    let response = client.post(&url).multipart(form).send().await?;
    let body = client::parse_json_body(&url, response).await?;
    let response: ErrorFilesResponse = serde_json::from_str(&body)?;

    err_files.extend(response.err_files);

    Ok(err_files)
}

pub fn exponential_backoff(base_wait_time: usize, n: usize, max: usize) -> usize {
    log::debug!(
        "Exponential backoff got called with base_wait_time {base_wait_time}. n {n}, and max {max}"
    );
    (base_wait_time + n.pow(2) + jitter()).min(max)
}

fn jitter() -> usize {
    rng().random_range(0..=500)
}

#[cfg(test)]
mod tests {
    use crate::api;
    use crate::error::OxenError;
    use crate::model::MerkleHash;
    use crate::test;
    use crate::util::hasher::u128_hash_file_contents;

    use std::path::PathBuf;

    use super::{DownloadDestination, PartSent, download_batch, send_part};

    #[tokio::test]
    async fn test_send_part_waits_out_a_429_and_reports_a_gone_upload() -> Result<(), OxenError> {
        let mut server = mockito::Server::new_async().await;
        let deferred = server
            .mock("PUT", "/parts/1")
            .with_status(429)
            .with_header("retry-after", "0")
            .create_async()
            .await;
        let completed = server
            .mock("PUT", "/parts/1")
            .with_body(
                r#"{"status":"success","status_message":"resource_created","completed":true}"#,
            )
            .create_async()
            .await;
        let gone = server
            .mock("PUT", "/parts/2")
            .with_status(404)
            .create_async()
            .await;
        let cut_off = server
            .mock("PUT", "/parts/3")
            .with_chunked_body(|body| {
                body.write_all(br#"{"status":"success""#)?;
                Err(std::io::Error::other("the connection drops"))
            })
            .create_async()
            .await;
        let resent = server
            .mock("PUT", "/parts/3")
            .with_body(
                r#"{"status":"success","status_message":"resource_created","completed":false}"#,
            )
            .create_async()
            .await;
        // Reading the system's proxy settings takes most of a quarter second on macOS.
        let client = reqwest::Client::builder().no_proxy().build()?;
        let file = test::test_30k_parquet();

        let part_1 = format!("{}/parts/1", server.url());
        assert_eq!(
            send_part(&client, &part_1, &file, 0, 10).await?,
            PartSent::Completed,
            "a part refused with 429 is sent again after its Retry-After"
        );
        let part_2 = format!("{}/parts/2", server.url());
        assert_eq!(
            send_part(&client, &part_2, &file, 10, 10).await?,
            PartSent::UploadGone
        );
        let part_3 = format!("{}/parts/3", server.url());
        assert_eq!(
            send_part(&client, &part_3, &file, 20, 10).await?,
            PartSent::Stored,
            "a part whose response is cut off partway through is sent again"
        );
        deferred.assert_async().await;
        completed.assert_async().await;
        gone.assert_async().await;
        cut_off.assert_async().await;
        resent.assert_async().await;
        Ok(())
    }

    #[cfg_attr(windows, ignore = "oxen-server is not supported on Windows")]
    #[tokio::test]
    async fn test_upload_in_parts_then_batch_download() -> Result<(), OxenError> {
        test::run_empty_remote_repo_test(|local_repo, remote_repo| async move {
            let path = test::test_30k_parquet();
            let hash = MerkleHash::new(u128_hash_file_contents(&path)?);
            api::client::versions::parallel_large_file_upload(
                &remote_repo,
                &path,
                hash,
                None,
                None,
            )
            .await?;

            let version = api::client::versions::get(&remote_repo, hash).await?;
            assert_eq!(
                version.map(|version| version.size),
                Some(path.metadata()?.len()),
                "the server stores the whole file"
            );

            // The file the server lacks comes first, so the batch has to carry on past it.
            let missing = MerkleHash::new(u128::MAX);
            let batch = vec![
                (missing.to_string(), PathBuf::from("data/missing.parquet")),
                (hash.to_string(), PathBuf::from("data/whole.parquet")),
            ];
            let whole_len = path.metadata()?.len();
            let destination = DownloadDestination::VersionStore(local_repo.version_store());
            let downloaded = download_batch(&remote_repo, &batch, &destination).await?;
            assert_eq!(
                downloaded.missing,
                batch[..1],
                "the missing file alone is returned"
            );
            assert_eq!(
                downloaded.size, whole_len,
                "the file after the missing one is counted"
            );
            assert!(
                local_repo
                    .version_store()
                    .version_exists(&hash.to_string())
                    .await?,
                "the file after the missing one is stored"
            );

            let dst = local_repo.path.join("download");
            let downloaded = download_batch(
                &remote_repo,
                &batch,
                &DownloadDestination::Directory(dst.clone()),
            )
            .await?;
            assert_eq!(
                downloaded.missing,
                batch[..1],
                "the missing file alone is returned"
            );
            let mut written = vec![];
            for file in std::fs::read_dir(dst.join("data"))? {
                let file = file?;
                written.push((file.file_name(), file.metadata()?.len()));
            }
            assert_eq!(
                written,
                [("whole.parquet".into(), whole_len)],
                "the file after the missing one is written whole, and the missing one not at all"
            );

            Ok(remote_repo)
        })
        .await
    }
}
