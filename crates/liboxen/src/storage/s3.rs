use crate::error::OxenError;
use crate::model::MerkleHash;
use crate::storage::version_store::{is_listable_version_hash, parse_version_hash};
use crate::tasks;
use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_config::timeout::TimeoutConfig;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::operation::head_object::HeadObjectError;
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier};
use aws_sdk_s3::{Client, config::Region, primitives::ByteStream};
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream;
use futures::{FutureExt, StreamExt, TryStreamExt};
use log;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::iter;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::io::AsyncReadExt;
use tokio::sync::OnceCell;
use tokio::time::timeout;
use tokio_stream::Stream;
use tokio_util::io::StreamReader;
use tokio_util::task::AbortOnDropHandle;
use tracing::{Instrument, Span};
use url::Url;

use super::version_store::{
    BoxedByteStream, VersionLocation, VersionStore, VersionStream, VersionUpload,
};
use crate::constants::VERSION_FILE_NAME;
use crate::util::fs::AtomicFile;
use crate::util::hasher;
use crate::view::versions::CleanCorruptedVersionsResult;
use xxhash_rust::xxh3::Xxh3;

/// The largest file uploaded to S3 in a single PUT, which reads all of it into memory first: the
/// smallest size a multipart upload splits into two full parts.
const DEFAULT_ONESHOT_SIZE: u64 = 2 * MIN_PART_SIZE as u64;

/// The smallest part S3 accepts, 5 MiB, except the last.
pub(crate) const MIN_PART_SIZE: usize = 5 * 1024 * 1024;

/// The most parts one S3 multipart upload accepts.
pub(crate) const MAX_PARTS: usize = 10_000;

/// The most keys S3 accepts in one DeleteObjects request.
const DELETE_OBJECTS_MAX_KEYS: usize = 1000;

/// The size of each ranged GET that reads a version file larger than it, 4 MiB.
const RANGE_PART_SIZE: u64 = 4 * 1024 * 1024;

/// How many ranged GETs one read of a version file keeps in flight, which also caps how many parts
/// it holds in memory: 128 MiB of 4 MiB parts.
const RANGE_READS_IN_FLIGHT: usize = 32;

/// The longest one ranged GET may take, from sending the request to receiving its last byte.
const RANGE_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// The S3 client every store in the process shares, so connections and resolved credentials carry
/// over from one request to the next. The server reads one bucket in one region.
static CLIENT: OnceCell<Arc<Client>> = OnceCell::const_new();

/// The process's S3 client, built for `region` on first use. Its timeouts bound the wait for a
/// response's first byte and for a whole operation with its retries, but not the reading of a
/// streamed response body.
async fn shared_client(region: &str) -> Arc<Client> {
    let client = CLIENT
        .get_or_init(|| async {
            let timeouts = TimeoutConfig::builder()
                .read_timeout(Duration::from_secs(60))
                .operation_timeout(Duration::from_secs(5 * 60))
                .build();
            let config = aws_config::defaults(BehaviorVersion::latest())
                .region(Region::new(region.to_string()))
                .timeout_config(timeouts)
                .load()
                .await;
            Arc::new(Client::new(&config))
        })
        .await;
    Arc::clone(client)
}

/// Reads bytes `start..=end` of `key`, failing once `RANGE_READ_TIMEOUT` has passed.
async fn read_range(
    client: Arc<Client>,
    bucket: String,
    key: String,
    start: u64,
    end: u64,
) -> io::Result<Bytes> {
    let read = async {
        let resp = client
            .get_object()
            .bucket(&bucket)
            .key(&key)
            .range(format!("bytes={start}-{end}"))
            .send()
            .await
            .map_err(|e| io::Error::other(format!("S3 get_object failed for key {key}: {e}")))?;
        let body = resp
            .body
            .collect()
            .await
            .map_err(io::Error::other)?
            .into_bytes();
        if body.len() as u64 != end - start + 1 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "S3 returned {} bytes for bytes {start}-{end} of key {key}",
                    body.len()
                ),
            ));
        }
        Ok(body)
    };
    within_range_deadline(read, &key, start, end).await
}

/// Runs `read` of bytes `start..=end` of `key`, failing once `RANGE_READ_TIMEOUT` has passed.
async fn within_range_deadline(
    read: impl Future<Output = io::Result<Bytes>>,
    key: &str,
    start: u64,
    end: u64,
) -> io::Result<Bytes> {
    timeout(RANGE_READ_TIMEOUT, read).await.map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!("S3 read of bytes {start}-{end} of {key} timed out"),
        )
    })?
}

/// Server-supplied S3 configuration carried separately from per-repo `StorageConfig`. The bucket
/// and region are server-wide settings (the server can rotate them without rewriting every repo's
/// config), so they never appear in `.oxen/config.toml` — only in the server's TOML, then threaded
/// through repo construction. Clients of liboxen pass `None` for this when no S3 backend is
/// server-enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Opts {
    pub bucket: String,
    pub region: String,
}

/// Classifies a failed `get_object`. An absent key means the store holds no data for `hash`;
/// every other cause keeps its message and names the key that could not be read, so a failure
/// identifies the blob behind it.
fn object_read_error(
    hash: &str,
    key: &str,
    err: SdkError<GetObjectError, HttpResponse>,
) -> OxenError {
    if let SdkError::ServiceError(service_err) = &err
        && matches!(service_err.err(), GetObjectError::NoSuchKey(_))
    {
        return OxenError::VersionStoreBlobMissing {
            hash: hash.to_string(),
        };
    }
    OxenError::InternalError(format!("S3 get_object failed for key {key}: {err}").into())
}

/// Classifies a failed `head_object`. An absent key means the store holds no data for `hash`;
/// every other cause keeps its message and names the key that could not be read.
fn object_head_error(
    hash: &str,
    key: &str,
    err: SdkError<HeadObjectError, HttpResponse>,
) -> OxenError {
    if let SdkError::ServiceError(service_err) = &err
        && matches!(service_err.err(), HeadObjectError::NotFound(_))
    {
        return OxenError::VersionStoreBlobMissing {
            hash: hash.to_string(),
        };
    }
    OxenError::InternalError(format!("S3 head_object failed for key {key}: {err}").into())
}

/// S3 implementation of version storage
#[derive(Debug)]
pub struct S3VersionStore {
    client: OnceCell<Arc<Client>>,
    bucket: String,
    /// AWS region the bucket lives in (from the server's S3 config). Used to build the client
    /// directly, avoiding a `GetBucketLocation` round-trip per store.
    region: String,
    prefix: String,
    /// Threshold (bytes) below which we upload with a single PUT rather than a multipart upload.
    oneshot_size: u64,
    /// Size (bytes) of the ranged GETs that read a version file larger than this.
    range_part_size: u64,
    /// Optional endpoint override (S3-compatible stores, the in-process s3s test fixture, MinIO,
    /// etc.). `None` selects the default AWS endpoint. Surfaced through `VersionLocation::S3` so
    /// cloud-aware readers (Polars `CloudOptions`, DuckDB `SET s3_endpoint=...`) hit the same
    /// host as the version store itself.
    endpoint_url: Option<String>,
}

impl S3VersionStore {
    /// Create a new S3VersionStore
    ///
    /// # Arguments
    /// * `bucket` - S3 bucket name
    /// * `region` - AWS region the bucket lives in
    /// * `prefix` - Prefix for all objects in the bucket
    pub fn new(bucket: String, region: String, prefix: String) -> Self {
        Self {
            client: OnceCell::new(),
            bucket,
            region,
            prefix,
            oneshot_size: DEFAULT_ONESHOT_SIZE,
            range_part_size: RANGE_PART_SIZE,
            endpoint_url: None,
        }
    }

    async fn client(&self) -> Arc<Client> {
        Arc::clone(
            self.client
                .get_or_init(|| shared_client(&self.region))
                .await,
        )
    }

    /// Verify the configured bucket exists and is reachable with the current credentials and
    /// region (HeadBucket). Object read/write permission is not probed.
    async fn check_bucket_accessible(&self) -> Result<(), OxenError> {
        let client = self.client().await;
        client
            .head_bucket()
            .bucket(&self.bucket)
            .send()
            .await
            .map_err(|err| {
                OxenError::internal_error(format!(
                    "Cannot access S3 bucket '{}': {err}",
                    self.bucket
                ))
            })?;
        Ok(())
    }

    #[cfg(test)]
    pub fn new_with_client(
        client: Arc<Client>,
        bucket: String,
        region: String,
        prefix: String,
        endpoint_url: Option<String>,
    ) -> Self {
        Self {
            client: OnceCell::new_with(Some(client)),
            bucket,
            region,
            prefix,
            oneshot_size: DEFAULT_ONESHOT_SIZE,
            range_part_size: RANGE_PART_SIZE,
            endpoint_url,
        }
    }

    /// Get the directory containing a version file
    fn version_dir(&self, digest: MerkleHash) -> String {
        format!("{}/{}", self.prefix, digest)
    }

    /// Get the full path for a version file
    fn generate_key(&self, digest: MerkleHash) -> String {
        format!("{}/{}", self.version_dir(digest), VERSION_FILE_NAME)
    }

    /// Get the S3 key for a chunk at a specific offset
    fn chunk_key(&self, digest: MerkleHash, offset: u64) -> String {
        format!("{}/chunks/{}", self.version_dir(digest), offset)
    }

    /// Get the S3 key prefix for all chunks of a version
    fn chunks_prefix(&self, digest: MerkleHash) -> String {
        format!("{}/chunks/", self.version_dir(digest))
    }

    /// Stream the key of every object under `prefix`, one per item, in key order. Keys arrive page
    /// by page, so a caller over a large prefix (a whole repo's version objects) bounds its own
    /// memory instead of holding the entire key set at once.
    async fn stream_objects_with_prefix(
        &self,
        prefix: &str,
    ) -> Result<impl Stream<Item = Result<String, OxenError>> + Send, OxenError> {
        let client = self.client().await;
        let bucket = self.bucket.clone();
        let prefix = prefix.to_string();

        enum Page {
            Start,
            After(String),
            Done,
        }

        Ok(stream::try_unfold(Page::Start, move |state| {
            let client = client.clone();
            let bucket = bucket.clone();
            let prefix = prefix.clone();
            async move {
                let start_after = match state {
                    Page::Done => return Ok(None),
                    Page::Start => None,
                    Page::After(key) => Some(key),
                };

                let mut req = client.list_objects_v2().bucket(&bucket).prefix(&prefix);
                if let Some(key) = start_after {
                    req = req.start_after(key);
                }
                let resp = req.send().await?;

                let keys: Vec<String> = resp
                    .contents
                    .unwrap_or_default()
                    .into_iter()
                    .map(|obj| {
                        obj.key.ok_or_else(|| {
                            OxenError::internal_error(format!(
                                "list_objects_v2 returned an object with no key under {prefix}"
                            ))
                        })
                    })
                    .collect::<Result<_, _>>()?;
                // Page with `start_after` rather than continuation tokens: the in-memory test
                // server honors the former and never issues the latter. A truncated page with no
                // key leaves nowhere to resume from, so it errors instead of silently ending a
                // partial listing.
                let next = match (resp.is_truncated.unwrap_or(false), keys.last()) {
                    (true, Some(last)) => Page::After(last.clone()),
                    (true, None) => {
                        return Err(OxenError::internal_error(format!(
                            "list_objects_v2 reported more objects under {prefix} but returned none"
                        )));
                    }
                    (false, _) => Page::Done,
                };

                Ok::<_, OxenError>(Some((stream::iter(keys).map(Ok::<_, OxenError>), next)))
            }
        })
        .try_flatten())
    }

    /// Delete every object under `prefix`, one DeleteObjects request per batch of keys as they
    /// stream in, so the full key set is never held in memory at once.
    async fn delete_objects_with_prefix(&self, prefix: &str) -> Result<(), OxenError> {
        const MAX_CONCURRENT_DELETES: usize = 16;

        self.stream_objects_with_prefix(prefix)
            .await?
            .try_chunks(DELETE_OBJECTS_MAX_KEYS)
            .map_err(|e| e.1)
            .try_for_each_concurrent(MAX_CONCURRENT_DELETES, |batch| {
                self.delete_object_batch(batch)
            })
            .await
    }

    /// Delete `keys` with a single DeleteObjects request. S3 accepts at most
    /// `DELETE_OBJECTS_MAX_KEYS` keys per request.
    async fn delete_object_batch(&self, keys: Vec<String>) -> Result<(), OxenError> {
        let objects: Vec<ObjectIdentifier> = keys
            .into_iter()
            .map(|k| ObjectIdentifier::builder().key(k).build())
            .collect::<Result<_, _>>()?;

        let delete = Delete::builder().set_objects(Some(objects)).build()?;

        let resp = self
            .client()
            .await
            .delete_objects()
            .bucket(&self.bucket)
            .delete(delete)
            .send()
            .await?;

        if let Some(errors) = resp.errors
            && !errors.is_empty()
        {
            let key_failures = errors
                .iter()
                .map(|e| {
                    (
                        e.key.as_deref().unwrap_or("?").into(),
                        e.message.as_deref().unwrap_or("?").into(),
                    )
                })
                .collect::<Vec<_>>();
            return Err(OxenError::DeleteFailure(key_failures));
        }

        Ok(())
    }

    /// Bytes `first..=last` of `key` in parts of `range_part_size`, yielded in order, with at most
    /// `RANGE_READS_IN_FLIGHT` downloading at once. `opened` is the open ranged GET of the first
    /// part, and the rest are ranged GETs. Dropping the stream aborts the parts still downloading.
    fn read_parts(
        &self,
        client: Arc<Client>,
        key: String,
        first: u64,
        last: u64,
        opened: GetObjectOutput,
    ) -> BoxedByteStream {
        let part_size = self.range_part_size;
        let first_key = key.clone();
        let first_end = last.min(first + part_size - 1);
        let first_part = async move {
            let read = async {
                let body = opened
                    .body
                    .collect()
                    .await
                    .map_err(io::Error::other)?
                    .into_bytes();
                if body.len() as u64 != first_end - first + 1 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!(
                            "S3 returned {} bytes for bytes {first}-{first_end} of key {first_key}",
                            body.len()
                        ),
                    ));
                }
                Ok(body)
            };
            within_range_deadline(read, &first_key, first, first_end).await
        }
        .boxed();
        let bucket = self.bucket.clone();
        let other_parts = (1..(last - first + 1).div_ceil(part_size)).map(move |i| {
            let start = first + i * part_size;
            let end = last.min(start + part_size - 1);
            read_range(Arc::clone(&client), bucket.clone(), key.clone(), start, end).boxed()
        });
        // Each part downloads in a task of its own at S3's pace. The first part's response is
        // already open, so its task starts now: a caller that holds the stream before reading it
        // would otherwise leave that response unread, and a connection left unread for minutes
        // can be reset. The other parts start while the stream is read, after the caller's span
        // stops being current, so each task carries the span this ran in.
        let span = Span::current();
        let spawn = move |part: BoxFuture<'static, io::Result<Bytes>>| {
            let task = AbortOnDropHandle::new(tasks::spawn(part.instrument(span.clone())));
            async move { task.await.map_err(io::Error::other)? }.boxed()
        };
        let first = spawn(first_part);
        let spawned = iter::once(first).chain(other_parts.map(spawn));
        Box::new(stream::iter(spawned).buffered(RANGE_READS_IN_FLIGHT))
    }
}

/// Verify the S3 bucket named in `opts` exists and is reachable with the server's configured
/// credentials and region. Called at server startup so a misconfigured bucket fails the boot
/// loudly instead of surfacing as a 500 on the first request.
///
/// Reachability only: per-repo object write access is validated when each repo's store is
/// initialized (see [`VersionStore::init`]).
pub async fn verify_s3_bucket_reachable(opts: &S3Opts) -> Result<(), OxenError> {
    // The bucket-level HeadBucket probe ignores the object-key prefix.
    S3VersionStore::new(opts.bucket.clone(), opts.region.clone(), String::new())
        .check_bucket_accessible()
        .await
}

#[async_trait]
impl VersionStore for S3VersionStore {
    async fn init(&self) -> Result<(), OxenError> {
        // Reachability + read access.
        self.check_bucket_accessible().await?;

        // Write access: round-trip a small sentinel object under this store's prefix.
        let client = self.client().await;
        let test_key = format!("{}/_permission_check", self.prefix);
        let body = ByteStream::from("permission-check".as_bytes().to_vec());
        client
            .put_object()
            .bucket(&self.bucket)
            .key(&test_key)
            .body(body)
            .send()
            .await
            .map_err(|err| {
                OxenError::basic_str(format!("S3 write permission check failed: {err}"))
            })?;
        client
            .delete_object()
            .bucket(&self.bucket)
            .key(&test_key)
            .send()
            .await
            .map_err(|err| {
                OxenError::basic_str(format!("Failed to delete _permission_check: {err}"))
            })?;
        Ok(())
    }

    /// Streams file content to S3 without writing to disk.
    ///
    /// The caller must provide the file size up front. Files up to `oneshot_size`
    /// (`DEFAULT_ONESHOT_SIZE` unless a test lowers it) are uploaded in a single PUT request.
    /// Larger files are uploaded via multipart upload with a dynamically chosen part size and up to
    /// 16 concurrent part uploads.
    /// If any part fails, the multipart upload is cancelled so no orphaned parts are left behind.
    ///
    /// Bytes are hashed (xxh3-128) as they stream from the reader and verified against the
    /// expected `hash` parameter. A mismatch aborts the upload before it is committed to S3, so
    /// no corrupt or misnamed object is ever visible.
    async fn store_version_from_reader(
        &self,
        hash: &str,
        reader: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
        size: u64,
    ) -> Result<(), OxenError> {
        let client = self.client().await;
        let key = self.generate_key(parse_version_hash(hash)?);

        const MAX_PART_SIZE: usize = 5 * 1024 * 1024 * 1024; // 5 GB, S3 maximum
        const MAX_CONCURRENT_UPLOADS: usize = 16;

        let mut reader = tokio::io::BufReader::new(reader);

        // Files at or below the oneshot threshold: single put_object. Hash the fully-read
        // buffer and verify before uploading so we never write corrupt or misnamed data to S3.
        if size <= self.oneshot_size {
            let mut buf = Vec::with_capacity(size as usize);
            tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut buf)
                .await
                .map_err(|e| OxenError::upload(&format!("Failed to read: {e}")))?;
            let computed = hasher::hash_buffer(&buf);
            if computed != hash {
                return Err(OxenError::upload(&format!(
                    "store_version_from_reader hash mismatch: expected {hash}, computed {computed}"
                )));
            }
            client
                .put_object()
                .bucket(&self.bucket)
                .key(&key)
                .body(ByteStream::from(buf))
                .send()
                .await?;
            return Ok(());
        }

        // Scale part size to fit within S3's 10,000 part limit for the file size.
        let part_size = ((size as usize).div_ceil(MAX_PARTS)).clamp(MIN_PART_SIZE, MAX_PART_SIZE);

        // Large file: multipart upload
        let upload = client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await?;

        let upload_id = upload
            .upload_id()
            .ok_or_else(|| OxenError::upload("S3 multipart upload missing upload_id"))?
            .to_string();

        // Read parts sequentially and upload them concurrently via spawned tasks. Each upload
        // starts running immediately on the tokio runtime, so uploads proceed in the background
        // while we read the next part. FuturesUnordered holds the JoinHandles for collecting
        // results and enforcing backpressure.
        //
        // Bytes are fed into `hasher` synchronously before each part is moved into its upload
        // task, so the final digest covers every byte S3 will see. We check the digest before
        // calling complete_multipart_upload — on mismatch we fall into the Err(..) branch which
        // aborts the multipart upload, so no object is committed.
        let mut uploads = futures::stream::FuturesUnordered::new();
        let mut completed_parts = Vec::new();
        let mut part_num = 1;
        let mut hasher = Xxh3::new();

        let result: Result<(), OxenError> = async {
            loop {
                let mut buf = vec![0u8; part_size];
                let n = read_full(&mut reader, &mut buf).await?;
                if n == 0 {
                    break;
                }
                buf.truncate(n);
                hasher.update(&buf);
                uploads.push(tasks::spawn(upload_part(
                    client.clone(),
                    self.bucket.clone(),
                    key.clone(),
                    upload_id.clone(),
                    part_num,
                    Bytes::from(buf),
                )));
                part_num += 1;

                // Stop reading until we have less than MAX_CONCURRENT_UPLOADS in flight
                while uploads.len() >= MAX_CONCURRENT_UPLOADS {
                    match uploads.next().await {
                        Some(Ok(result)) => completed_parts.push(result?),
                        Some(Err(e)) => {
                            return Err(OxenError::upload(&format!("Upload task panicked: {e}")));
                        }
                        None => break, // Shouldn't be possible since we check uploads.len() first
                    }
                }
            }

            // Wait for remaining uploads
            while let Some(join_result) = uploads.next().await {
                match join_result {
                    Ok(result) => completed_parts.push(result?),
                    Err(e) => return Err(OxenError::upload(&format!("Upload task panicked: {e}"))),
                }
            }

            // All parts uploaded successfully — verify the aggregate hash before committing.
            let computed = format!("{:x}", hasher.digest128());
            if computed != hash {
                return Err(OxenError::upload(&format!(
                    "store_version_from_reader hash mismatch: expected {hash}, computed {computed}"
                )));
            }
            Ok(())
        }
        .await;

        match result {
            // All parts uploaded successfully
            Ok(()) => {
                // Complete the multipart upload with the required special request
                completed_parts.sort_by_key(|p| p.part_number);

                let completed = CompletedMultipartUpload::builder()
                    .set_parts(Some(completed_parts))
                    .build();

                client
                    .complete_multipart_upload()
                    .bucket(&self.bucket)
                    .key(&key)
                    .upload_id(&upload_id)
                    .multipart_upload(completed)
                    .send()
                    .await?;
                Ok(())
            }
            // Upload failed
            Err(e) => {
                // cancel in-flight tasks
                for handle in uploads.iter() {
                    // we don't need to await aborted handles--they stop at the next await point automatically
                    handle.abort();
                }
                // abort the multipart upload
                let _ = client
                    .abort_multipart_upload()
                    .bucket(&self.bucket)
                    .key(&key)
                    .upload_id(&upload_id)
                    .send()
                    .await;
                Err(e)
            }
        }
    }

    async fn store_version(&self, hash: &str, data: Bytes) -> Result<(), OxenError> {
        let client = self.client().await;
        log::debug!("Storing version to S3");
        let key = self.generate_key(parse_version_hash(hash)?);

        // Reject data that does not hash to its key before uploading anything.
        let computed = hasher::hash_buffer(&data);
        if computed != hash {
            return Err(OxenError::upload(&format!(
                "store_version hash mismatch: expected {hash}, computed {computed}"
            )));
        }

        let body = ByteStream::from(data);
        client
            .put_object()
            .bucket(&self.bucket)
            .key(&key)
            .body(body)
            .send()
            .await
            .map_err(|_| OxenError::Basic("failed to store version in S3".into()))?;

        Ok(())
    }

    async fn store_version_derived(
        &self,
        orig_hash: &str,
        derived_filename: &str,
        derived_data: Bytes,
    ) -> Result<(), OxenError> {
        let client = self.client().await;
        let key = format!(
            "{}/{}",
            self.version_dir(parse_version_hash(orig_hash)?),
            derived_filename
        );

        client
            .put_object()
            .bucket(&self.bucket)
            .key(&key)
            .body(ByteStream::from(derived_data))
            .send()
            .await
            .map_err(|e| {
                OxenError::basic_str(format!("failed to store derived version file in S3: {e}"))
            })?;
        log::debug!("Saved derived version file {key}");

        Ok(())
    }

    async fn get_version_size(&self, hash: &str) -> Result<u64, OxenError> {
        let client = self.client().await;
        let key = self.generate_key(parse_version_hash(hash)?);

        let resp = client
            .head_object()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await
            .map_err(|e| object_head_error(hash, &key, e))?;

        let size = resp
            .content_length()
            .ok_or_else(|| OxenError::basic_str("S3 object missing content_length"))?
            as u64;
        Ok(size)
    }

    async fn get_version(&self, hash: &str) -> Result<Vec<u8>, OxenError> {
        let client = self.client().await;
        let key = self.generate_key(parse_version_hash(hash)?);

        let resp = client
            .get_object()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await
            .map_err(|e| object_read_error(hash, &key, e))?;

        let data = resp
            .body
            .collect()
            .await
            .map_err(|e| OxenError::basic_str(format!("S3 read body failed: {e}")))?
            .into_bytes()
            .to_vec();

        Ok(data)
    }

    async fn get_version_derived_size(
        &self,
        orig_hash: &str,
        derived_filename: &str,
    ) -> Result<u64, OxenError> {
        let client = self.client().await;
        let key = format!(
            "{}/{}",
            self.version_dir(parse_version_hash(orig_hash)?),
            derived_filename
        );

        let resp = client
            .head_object()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await
            .map_err(|e| object_head_error(orig_hash, &key, e))?;

        let size = resp
            .content_length()
            .ok_or_else(|| OxenError::basic_str("S3 object missing content_length"))?
            as u64;
        Ok(size)
    }

    /// A version file larger than one ranged part streams from several ranged GETs at once,
    /// holding at most `RANGE_READS_IN_FLIGHT` parts in memory.
    async fn get_version_stream(&self, hash: &str) -> Result<VersionStream, OxenError> {
        let client = self.client().await;
        let key = self.generate_key(parse_version_hash(hash)?);

        let part_size = self.range_part_size;
        let first = client
            .get_object()
            .bucket(&self.bucket)
            .key(&key)
            .range(format!("bytes=0-{}", part_size - 1))
            .send()
            .await;
        let resp = match first {
            Ok(resp) => resp,
            // S3 refuses a range of an empty object, which has no byte 0.
            Err(err)
                if err
                    .raw_response()
                    .is_some_and(|r| r.status().as_u16() == 416) =>
            {
                return Ok(VersionStream::new(0, Box::new(stream::empty())));
            }
            Err(err) => return Err(object_read_error(hash, &key, err)),
        };

        // `Content-Range` ends in the object's total size, as in `bytes 0-9/1234`. Without one, S3
        // ignored the range and is sending the whole object.
        let size = match resp.content_range() {
            Some(range) => range
                .rsplit_once('/')
                .and_then(|(_, total)| total.parse::<u64>().ok())
                .ok_or_else(|| {
                    OxenError::internal_error(format!(
                        "S3 sent an unreadable Content-Range for key {key}: {range}"
                    ))
                })?,
            None => resp
                .content_length()
                .and_then(|len| u64::try_from(len).ok())
                .ok_or_else(|| {
                    OxenError::internal_error(format!("S3 sent no length for key {key}"))
                })?,
        };
        if size <= part_size || resp.content_range().is_none() {
            // The first response holds the whole file.
            let body = ByteStreamAdapter { inner: resp.body };
            return Ok(VersionStream::new(size, Box::new(body)));
        }

        let parts = self.read_parts(client, key, 0, size - 1, resp);
        Ok(VersionStream::new(size, parts))
    }

    async fn get_version_range_stream(
        &self,
        hash: MerkleHash,
        first: u64,
        last: u64,
    ) -> Result<BoxedByteStream, OxenError> {
        let client = self.client().await;
        let key = self.generate_key(hash);
        let hash = hash.to_string();
        let first_end = last.min(first + self.range_part_size - 1);
        let resp = client
            .get_object()
            .bucket(&self.bucket)
            .key(&key)
            .range(format!("bytes={first}-{first_end}"))
            .send()
            .await
            .map_err(|err| object_read_error(&hash, &key, err))?;
        // A store that ignores `Range` sends the whole object, from its first byte, with no
        // `Content-Range`, so any answer but the part asked for is refused.
        let asked = format!("bytes {first}-{first_end}/");
        if !resp
            .content_range()
            .is_some_and(|range| range.starts_with(&asked))
        {
            return Err(OxenError::internal_error(format!(
                "S3 sent Content-Range {:?} for bytes {first}-{first_end} of key {key}",
                resp.content_range()
            )));
        }
        if first_end == last {
            // The first response holds the whole range, and its length has to be the range's.
            let expected = i64::try_from(last - first + 1).ok();
            if resp.content_length() != expected {
                return Err(OxenError::internal_error(format!(
                    "S3 sent Content-Length {:?} for bytes {first}-{first_end} of key {key}",
                    resp.content_length()
                )));
            }
            return Ok(Box::new(ByteStreamAdapter { inner: resp.body }));
        }
        Ok(self.read_parts(client, key, first, last, resp))
    }

    async fn get_version_derived_stream(
        &self,
        orig_hash: &str,
        derived_filename: &str,
    ) -> Result<BoxedByteStream, OxenError> {
        let client = self.client().await;
        let key = format!(
            "{}/{}",
            self.version_dir(parse_version_hash(orig_hash)?),
            derived_filename
        );

        let resp = client
            .get_object()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await
            .map_err(|e| object_read_error(orig_hash, &key, e))?;

        let adapter = ByteStreamAdapter { inner: resp.body };
        Ok(Box::new(adapter) as Box<_>)
    }

    async fn version_location(&self, hash: &str) -> Result<VersionLocation, OxenError> {
        Ok(VersionLocation::S3 {
            url: format!(
                "s3://{}/{}",
                self.bucket,
                self.generate_key(parse_version_hash(hash)?)
            ),
            region: self.region.clone(),
            endpoint_url: self.endpoint_url.clone(),
        })
    }

    async fn read_url(
        &self,
        hash: MerkleHash,
        valid_for: Duration,
    ) -> Result<Option<Url>, OxenError> {
        let key = self.generate_key(hash);
        let presigning = PresigningConfig::expires_in(valid_for).map_err(|err| {
            OxenError::internal_error(format!("Invalid S3 presigning lifetime: {err}"))
        })?;
        let request = (self.client().await)
            .get_object()
            .bucket(&self.bucket)
            .key(&key)
            .presigned(presigning)
            .await
            .map_err(|err| {
                OxenError::internal_error(format!("S3 presigning failed for key {key}: {err}"))
            })?;
        let url = Url::parse(request.uri()).map_err(|err| {
            OxenError::internal_error(format!("S3 presigned a malformed URL for key {key}: {err}"))
        })?;
        Ok(Some(url))
    }

    /// Copy a version file to a destination path on the local filesystem, creating any necessary
    /// parent directories. The publish is atomic and the published file is stamped with `mtime`
    /// alongside the bytes — any error leaves the prior contents (if any) at `dest_path`
    /// untouched, never a torn or wrong-mtime file.
    // TODO: We should probably only allow writing to a specific set of path prefixes
    async fn copy_version_to_path(
        &self,
        hash: &str,
        dest_path: &Path,
        mtime: SystemTime,
    ) -> Result<(), OxenError> {
        let mut stream = StreamReader::new(self.get_version_stream(hash).await?);
        AtomicFile::new(dest_path)
            .with_mtime(mtime)
            .stream_async(&mut stream)
            .await
    }

    async fn store_version_chunk(
        &self,
        hash: &str,
        offset: u64,
        data: Bytes,
    ) -> Result<(), OxenError> {
        let client = self.client().await;
        let key = self.chunk_key(parse_version_hash(hash)?, offset);

        client
            .put_object()
            .bucket(&self.bucket)
            .key(&key)
            .body(ByteStream::from(data))
            .send()
            .await?;

        Ok(())
    }

    async fn list_version_chunks(&self, hash: &str) -> Result<Vec<u64>, OxenError> {
        let prefix = self.chunks_prefix(parse_version_hash(hash)?);
        // One hash's chunk count is bounded, so collecting the offsets to sort them is fine.
        let mut keys = pin!(self.stream_objects_with_prefix(&prefix).await?);
        let mut offsets = Vec::new();
        while let Some(key) = keys.try_next().await? {
            if let Some(offset_str) = key.strip_prefix(&prefix)
                && let Ok(offset) = offset_str.parse::<u64>()
            {
                offsets.push(offset);
            }
        }
        offsets.sort();

        Ok(offsets)
    }

    async fn version_exists(&self, hash: &str) -> Result<bool, OxenError> {
        let client = self.client().await;
        let key = self.generate_key(parse_version_hash(hash)?);

        match client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
        {
            Ok(_) => Ok(true),

            Err(SdkError::ServiceError(err)) => match err.err() {
                HeadObjectError::NotFound(_) => Ok(false),
                err => Err(OxenError::basic_str(format!(
                    "version_exists failed with S3 head_object error: {err:?}"
                ))),
            },

            Err(err) => Err(OxenError::basic_str(format!(
                "version_exists failed with S3 head_object error: {err:?}"
            ))),
        }
    }

    async fn delete_version(&self, hash: &str) -> Result<(), OxenError> {
        let prefix = format!("{}/", self.version_dir(parse_version_hash(hash)?));
        self.delete_objects_with_prefix(&prefix).await
    }

    async fn destroy(&self) -> Result<(), OxenError> {
        // A store's prefix scopes it to one repository; an empty prefix would make this
        // delete every object in the bucket.
        if self.prefix.is_empty() {
            return Err(OxenError::internal_error(
                "refusing to destroy an S3 version store with an empty prefix",
            ));
        }
        // The trailing slash keeps the listing from matching sibling repos whose prefix
        // starts with this one (e.g. `ns/repo` vs `ns/repo2`).
        self.delete_objects_with_prefix(&format!("{}/", self.prefix))
            .await
    }

    async fn list_versions(&self) -> Result<Vec<String>, OxenError> {
        // Each version is stored at `{self.prefix}/{hash}/...`. To enumerate the hashes
        // without reading every leaf object, ask S3 for the common prefixes under
        // `{self.prefix}/` with `/` as the delimiter — S3 collapses all keys sharing a
        // given `{hash}/` into one entry. Keys that sit directly under the prefix with no
        // further slash (e.g. the init-time `_permission_check`) come back as Contents
        // rather than CommonPrefixes, so they don't appear in the result.
        let client = self.client().await;
        let base = format!("{}/", self.prefix);
        let mut hashes = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut req = client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(&base)
                .delimiter("/");
            if let Some(token) = &continuation_token {
                req = req.continuation_token(token);
            }

            let resp = req.send().await?;

            if let Some(common_prefixes) = resp.common_prefixes {
                for cp in common_prefixes {
                    if let Some(hash) = cp
                        .prefix
                        .as_deref()
                        .and_then(|p| p.strip_prefix(&base))
                        .and_then(|s| s.strip_suffix('/'))
                    {
                        if !is_listable_version_hash(hash) {
                            continue;
                        }
                        hashes.push(hash.to_string());
                    }
                }
            }

            if resp.is_truncated.unwrap_or(false) {
                continuation_token = resp.next_continuation_token;
            } else {
                break;
            }
        }

        // S3 already returns keys in UTF-8 byte order, so we don't need to explicitly sort hashes.
        Ok(hashes)
    }

    async fn combine_version_chunks(&self, hash: &str) -> Result<(), OxenError> {
        let digest = parse_version_hash(hash)?;
        // 1. List chunk offsets (already sorted by list_version_chunks)
        let offsets = self.list_version_chunks(hash).await?;
        if offsets.is_empty() {
            return Ok(());
        }
        log::debug!("combine_version_chunks found {} chunks", offsets.len());

        let client = self.client().await;
        let key = self.generate_key(digest);

        // 2. Create multipart upload
        let upload = client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await?;
        let upload_id = upload
            .upload_id()
            .ok_or_else(|| OxenError::upload("S3 multipart upload missing upload_id"))?
            .to_string();

        // 3. Stream chunks and upload as multipart parts
        let mut part_buf: Vec<u8> = Vec::new();
        let mut part_num: i32 = 1;
        let mut completed_parts: Vec<CompletedPart> = Vec::new();
        let mut hasher = Xxh3::new();

        let result: Result<(), OxenError> = async {
            for (i, offset) in offsets.iter().enumerate() {
                let is_last_chunk = i == offsets.len() - 1;

                // Download chunk from S3
                let resp = client
                    .get_object()
                    .bucket(&self.bucket)
                    .key(self.chunk_key(digest, *offset))
                    .send()
                    .await?;
                let chunk_bytes = resp
                    .body
                    .collect()
                    .await
                    .map_err(|e| {
                        OxenError::basic_str(format!(
                            "Failed to read chunk body at offset {offset}: {e}"
                        ))
                    })?
                    .into_bytes();

                // Feed every byte through the hasher in offset order so the digest covers the whole
                // reassembled file.
                hasher.update(&chunk_bytes);

                // Append to part buffer
                part_buf.extend_from_slice(&chunk_bytes);

                // Upload part when buffer is large enough (or on last chunk)
                while part_buf.len() >= MIN_PART_SIZE || (is_last_chunk && !part_buf.is_empty()) {
                    let drain_len = if part_buf.len() >= MIN_PART_SIZE && !is_last_chunk {
                        MIN_PART_SIZE
                    } else if is_last_chunk && part_buf.len() <= MIN_PART_SIZE {
                        // Last flush — drain everything
                        part_buf.len()
                    } else {
                        MIN_PART_SIZE
                    };

                    let part_data: Vec<u8> = part_buf.drain(..drain_len).collect();
                    let part = upload_part(
                        client.clone(),
                        self.bucket.clone(),
                        key.clone(),
                        upload_id.clone(),
                        part_num,
                        Bytes::from(part_data),
                    )
                    .await?;
                    completed_parts.push(part);
                    part_num += 1;

                    // If this is the last chunk and buffer is empty, stop
                    if is_last_chunk && part_buf.is_empty() {
                        break;
                    }
                }
            }

            // The reassembled file must hash to its key; on mismatch we fall to the abort below and
            // commit nothing.
            let computed = MerkleHash::new(hasher.digest128());
            if computed != digest {
                return Err(OxenError::upload(&format!(
                    "combine_version_chunks hash mismatch: expected {digest}, computed {computed}"
                )));
            }
            Ok(())
        }
        .await;

        // On failure, abort the multipart upload
        if let Err(e) = result {
            let _ = client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(&key)
                .upload_id(&upload_id)
                .send()
                .await;
            return Err(e);
        }

        // 4. Complete multipart upload
        let completed = CompletedMultipartUpload::builder()
            .set_parts(Some(completed_parts))
            .build();
        client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(&key)
            .upload_id(&upload_id)
            .multipart_upload(completed)
            .send()
            .await?;

        // 5. Delete chunk objects
        self.delete_objects_with_prefix(&self.chunks_prefix(parse_version_hash(hash)?))
            .await?;

        Ok(())
    }

    async fn begin_version_upload(
        &self,
        hash: MerkleHash,
        size: u64,
        _part_size: u64,
    ) -> Result<Box<dyn VersionUpload>, OxenError> {
        let client = self.client().await;
        let key = self.generate_key(hash);
        let upload = client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await?;
        let upload_id = upload
            .upload_id()
            .ok_or_else(|| OxenError::upload("S3 multipart upload missing upload_id"))?
            .to_string();
        Ok(Box::new(S3VersionUpload {
            client,
            bucket: self.bucket.clone(),
            key,
            upload_id,
            expected_hash: hash,
            size,
            parts: Mutex::new(BTreeMap::new()),
        }))
    }

    async fn clean_corrupted_versions(
        &self,
        _dry_run: bool,
    ) -> Result<CleanCorruptedVersionsResult, OxenError> {
        // TODO: Implement S3 version chunk combination
        Err(OxenError::basic_str(
            "S3VersionStore clean_corrupted_versions not yet implemented",
        ))
    }

    fn storage_kind(&self) -> crate::storage::StorageKind {
        crate::storage::StorageKind::S3
    }
}

/// Uploads a single part in an ongoing multipart S3 upload operation.
async fn upload_part(
    client: Arc<Client>,
    bucket: String,
    key: String,
    upload_id: String,
    part_num: i32,
    data: Bytes,
) -> Result<CompletedPart, OxenError> {
    let resp = client
        .upload_part()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .part_number(part_num)
        .body(ByteStream::from(data))
        .send()
        .await?;

    let etag = resp
        .e_tag()
        .map(|s| s.to_string())
        .ok_or_else(|| OxenError::upload("S3 upload_part response missing ETag"))?;

    Ok(CompletedPart::builder()
        .part_number(part_num)
        .e_tag(etag)
        .build())
}

/// A version file stored as an S3 multipart upload, one part per [`VersionUpload::upload_part`].
/// Completing it checks that the stored parts run from part 1 with no gap and add up to its size.
struct S3VersionUpload {
    client: Arc<Client>,
    bucket: String,
    key: String,
    upload_id: String,
    expected_hash: MerkleHash,
    size: u64,
    /// Each stored part and its length in bytes, by part number. A part stored again replaces it.
    parts: Mutex<BTreeMap<i32, (CompletedPart, u64)>>,
}

#[async_trait]
impl VersionUpload for S3VersionUpload {
    async fn upload_part(&self, part_number: u64, data: Bytes) -> Result<(), OxenError> {
        let part_num = i32::try_from(part_number).map_err(|_| {
            OxenError::internal_error(format!("S3 part number {part_number} is out of range"))
        })?;
        let len = data.len() as u64;
        let part = upload_part(
            Arc::clone(&self.client),
            self.bucket.clone(),
            self.key.clone(),
            self.upload_id.clone(),
            part_num,
            data,
        )
        .await?;
        self.parts.lock().insert(part_num, (part, len));
        Ok(())
    }

    async fn complete(&self, actual_hash: MerkleHash) -> Result<(), OxenError> {
        if actual_hash != self.expected_hash {
            self.abort().await?;
            return Err(OxenError::HashMismatch {
                path: self.key.clone().into(),
                expected: self.expected_hash,
                actual: actual_hash,
            });
        }
        let parts = std::mem::take(&mut *self.parts.lock());
        let stored: u64 = parts.values().map(|(_, len)| len).sum();
        let contiguous = parts.keys().zip(1..).all(|(&n, expected)| n == expected);
        if stored != self.size || !contiguous {
            self.abort().await?;
            return Err(OxenError::internal_error(format!(
                "The parts stored for {} are not a run from part 1 covering its {} bytes: {} parts \
                 of {stored} bytes in all",
                self.key,
                self.size,
                parts.len()
            )));
        }
        let completed = CompletedMultipartUpload::builder()
            .set_parts(Some(parts.into_values().map(|(part, _)| part).collect()))
            .build();
        let result = self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(&self.key)
            .upload_id(&self.upload_id)
            .multipart_upload(completed)
            .send()
            .await;
        if let Err(err) = result {
            if let Err(abort_err) = self.abort().await {
                tracing::warn!(
                    key = %self.key,
                    error = %abort_err,
                    "Failed to abort an S3 upload whose completion failed"
                );
            }
            return Err(err.into());
        }
        Ok(())
    }

    async fn abort(&self) -> Result<(), OxenError> {
        self.client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(&self.key)
            .upload_id(&self.upload_id)
            .send()
            .await?;
        Ok(())
    }
}

/// Read from `reader` until `buf` is full or EOF, returning the number of
/// bytes read. Unlike a single `read()` call this won't return a short read
/// unless EOF is reached.
async fn read_full(
    reader: &mut (dyn tokio::io::AsyncRead + Send + Unpin),
    buf: &mut [u8],
) -> Result<usize, OxenError> {
    let mut offset = 0;
    while offset < buf.len() {
        let n = reader
            .read(&mut buf[offset..])
            .await
            .map_err(|e| OxenError::upload(&format!("Failed to read from reader: {e}")))?;
        if n == 0 {
            break;
        }
        offset += n;
    }
    Ok(offset)
}

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

pub struct ByteStreamAdapter {
    inner: ByteStream,
}

impl Stream for ByteStreamAdapter {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => Poll::Ready(Some(Ok(bytes))),
            Poll::Ready(Some(Err(e))) => {
                let err = io::Error::other(format!("{e}"));
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::storage::version_store::VersionStore;

    use aws_sdk_s3::config::retry::RetryConfig;
    use std::net::SocketAddr;
    use std::str::FromStr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::net::TcpListener;

    /// The error a server from [`spawn_s3s`] answers a read partway through an object with.
    const PARTWAY_REFUSAL: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error>\
        <Code>AccessDenied</Code><Message>refused partway through the object</Message></Error>";

    /// Spin up an in-process s3s server on a loopback port. The returned temp dir and join handle
    /// must be kept alive for the server's lifetime. While `refuse_partway` is set, the server refuses
    /// every ranged read that does not start at an object's first byte, as a store failing partway
    /// through a file does.
    async fn spawn_s3s(
        refuse_partway: Arc<AtomicBool>,
    ) -> (SocketAddr, tempfile::TempDir, tokio::task::JoinHandle<()>) {
        let tmp = tempfile::TempDir::new().unwrap();
        let fs = s3s_fs::FileSystem::new(tmp.path()).unwrap();

        let mut builder = s3s::service::S3ServiceBuilder::new(fs);
        builder.set_auth(s3s::auth::SimpleAuth::from_single("test", "test"));
        let s3s = builder.build();
        let service = hyper::service::service_fn(move |req: http::Request<_>| {
            let refused = refuse_partway.load(Ordering::Relaxed)
                && (req.headers().get(http::header::RANGE))
                    .is_some_and(|range| !range.as_bytes().starts_with(b"bytes=0-"));
            let s3s = s3s.clone();
            async move {
                if refused {
                    return Ok(http::Response::builder()
                        .status(http::StatusCode::FORBIDDEN)
                        .body(s3s::Body::from(Bytes::from_static(
                            PARTWAY_REFUSAL.as_bytes(),
                        )))
                        .unwrap());
                }
                hyper::service::Service::call(&s3s, req).await
            }
        });

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_handle = tasks::spawn(async move {
            loop {
                let (stream, _) = match listener.accept().await {
                    Ok(conn) => conn,
                    Err(_) => break,
                };
                let service = service.clone();
                tasks::spawn(async move {
                    let stream = hyper_util::rt::TokioIo::new(stream);
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(stream, service)
                        .await;
                });
            }
        });

        (addr, tmp, server_handle)
    }

    /// An S3 store on an in-process s3s server, in a bucket of its own. Keep the returned temp dir
    /// and join handle alive for as long as the store is used.
    pub(crate) async fn setup() -> (
        S3VersionStore,
        tempfile::TempDir,
        tokio::task::JoinHandle<()>,
    ) {
        let (store, tmp, server_handle, _) = setup_refusable().await;
        (store, tmp, server_handle)
    }

    /// What [`setup`] gives, and the switch that has the server refuse reads partway through an
    /// object (see [`spawn_s3s`]).
    async fn setup_refusable() -> (
        S3VersionStore,
        tempfile::TempDir,
        tokio::task::JoinHandle<()>,
        Arc<AtomicBool>,
    ) {
        let refuse_partway = Arc::new(AtomicBool::new(false));
        let (addr, tmp, server_handle) = spawn_s3s(Arc::clone(&refuse_partway)).await;

        // Unique bucket per test — `polars-io`'s cloud-store cache is keyed by bucket, so any two
        // cloud_reads tests sharing a bucket name will collide on a stale endpoint (the first
        // test's torn-down `s3s` port). A per-test bucket sidesteps the cache entirely.
        let bucket = format!("test-bucket-{}", uuid::Uuid::new_v4());

        let client = build_test_client(addr);
        client.create_bucket().bucket(&bucket).send().await.unwrap();

        let store = S3VersionStore::new_with_client(
            Arc::new(client),
            bucket,
            "us-west-1".to_string(),
            "test-namespace/test-repo".to_string(),
            Some(format!("http://{addr}")),
        );

        (store, tmp, server_handle, refuse_partway)
    }

    /// Every object key under `prefix`, in the order the lister produced them.
    async fn list_keys(store: &S3VersionStore, prefix: &str) -> Vec<String> {
        store
            .stream_objects_with_prefix(prefix)
            .await
            .expect("lister should start")
            .try_collect()
            .await
            .expect("lister should page to the end")
    }

    fn build_test_client(addr: SocketAddr) -> Client {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-west-1"))
            .endpoint_url(format!("http://{addr}"))
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                "test", "test", None, None, "test",
            ))
            .force_path_style(true)
            // Production's client comes from aws_config and retries 5xx; a direct config must opt
            // in. `s3s-fs` serves a listing by walking the bucket directory and stat-ing every
            // entry, and answers 500 InternalError when an entry is unlinked between the two, so
            // any listing that overlaps a delete needs a retry budget outlasting that delete.
            .retry_config(RetryConfig::standard().with_max_attempts(6))
            .build();
        Client::from_conf(config)
    }

    #[tokio::test]
    async fn test_check_bucket_accessible_succeeds() {
        let (store, _tmp, _server) = setup().await;
        store.check_bucket_accessible().await.unwrap();
    }

    #[tokio::test]
    async fn test_destroy_removes_only_this_stores_objects() {
        let (addr, _tmp, _server) = spawn_s3s(Arc::default()).await;
        let client = Arc::new(build_test_client(addr));
        client
            .create_bucket()
            .bucket("test-bucket")
            .send()
            .await
            .unwrap();

        let store = S3VersionStore::new_with_client(
            Arc::clone(&client),
            "test-bucket".to_string(),
            "us-west-1".to_string(),
            "ns/repo".to_string(),
            Some(format!("http://{addr}")),
        );
        // A sibling repo whose prefix extends this store's prefix must survive the destroy.
        let sibling = S3VersionStore::new_with_client(
            client,
            "test-bucket".to_string(),
            "us-west-1".to_string(),
            "ns/repo2".to_string(),
            Some(format!("http://{addr}")),
        );

        let one_hash = hasher::hash_buffer(b"one");
        let sibling_hash = hasher::hash_buffer(b"sibling");
        store
            .store_version(&one_hash, Bytes::from_static(b"one"))
            .await
            .unwrap();
        store
            .store_version_chunk("bbbb2222", 0, Bytes::from_static(b"chunk"))
            .await
            .unwrap();
        sibling
            .store_version(&sibling_hash, Bytes::from_static(b"sibling"))
            .await
            .unwrap();

        store.destroy().await.unwrap();

        assert!(store.list_versions().await.unwrap().is_empty());
        assert!(!store.version_exists(&one_hash).await.unwrap());
        assert!(sibling.version_exists(&sibling_hash).await.unwrap());
    }

    #[tokio::test]
    async fn test_destroy_refuses_empty_prefix() {
        let (addr, _tmp, _server) = spawn_s3s(Arc::default()).await;
        let client = Arc::new(build_test_client(addr));
        client
            .create_bucket()
            .bucket("test-bucket")
            .send()
            .await
            .unwrap();

        let store = S3VersionStore::new_with_client(
            client,
            "test-bucket".to_string(),
            "us-west-1".to_string(),
            String::new(),
            Some(format!("http://{addr}")),
        );
        assert!(store.destroy().await.is_err());
    }

    #[tokio::test]
    async fn test_check_bucket_accessible_fails_for_missing_bucket() {
        // Server is up but this bucket was never created -- the probe must error so the boot
        // hard-fails rather than letting a misconfigured bucket through.
        let (addr, _tmp, _server) = spawn_s3s(Arc::default()).await;
        let store = S3VersionStore::new_with_client(
            Arc::new(build_test_client(addr)),
            "missing-bucket".to_string(),
            "us-west-1".to_string(),
            "test-namespace/test-repo".to_string(),
            Some(format!("http://{addr}")),
        );
        assert!(store.check_bucket_accessible().await.is_err());
    }

    #[tokio::test]
    async fn test_init_round_trips_permission_check() {
        let (store, _tmp, _server) = setup().await;
        store.init().await.unwrap();
    }

    #[tokio::test]
    async fn test_version_location_returns_s3_variant_with_endpoint() {
        let (store, _tmp, _server) = setup().await;
        let hash = "abcdef1234567890";

        let location = store.version_location(hash).await.unwrap();
        match location {
            VersionLocation::S3 {
                url,
                region,
                endpoint_url,
            } => {
                assert_eq!(
                    url,
                    format!("s3://{}/test-namespace/test-repo/{hash}/data", store.bucket)
                );
                assert_eq!(region, "us-west-1");
                let endpoint = endpoint_url.expect("test setup configures a loopback endpoint");
                assert!(
                    endpoint.starts_with("http://127.0.0.1:"),
                    "expected loopback endpoint url, got {endpoint:?}"
                );
            }
            other => panic!("expected S3 variant, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_store_and_get_small_version_from_reader() {
        let (store, _tmp, _server) = setup().await;
        let data = b"hello world";
        let hash = hasher::hash_buffer(data);

        let cursor = std::io::Cursor::new(data.to_vec());
        store
            .store_version_from_reader(&hash, Box::new(cursor), data.len() as u64)
            .await
            .unwrap();

        let retrieved = store.get_version(&hash).await.unwrap();
        assert_eq!(retrieved, data);

        let uploaded = b"uploaded from a temp file";
        let uploaded_hash: MerkleHash = hasher::hash_buffer(uploaded).parse().unwrap();
        let mut temp = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut temp, uploaded).unwrap();
        let local = store
            .store_version_from_temp_file(uploaded_hash, temp, uploaded.len() as u64)
            .await
            .unwrap();
        assert_eq!(
            store.get_version(&uploaded_hash.to_string()).await.unwrap(),
            uploaded
        );
        assert_eq!(
            std::fs::read(&*local).unwrap(),
            uploaded,
            "the S3 store hands back the temp file to read"
        );
    }

    #[tokio::test]
    async fn test_store_and_get_large_version_from_reader() {
        let (mut store, _tmp, _server) = setup().await;
        // Send every non-empty version as a multipart upload.
        store.oneshot_size = 0;

        // One full part and a 1-byte last part, distinct so parts stored out of order mismatch.
        let mut data = vec![1u8; MIN_PART_SIZE];
        data.push(2);
        let hash = hasher::hash_buffer(&data);

        let cursor = std::io::Cursor::new(data.clone());
        store
            .store_version_from_reader(&hash, Box::new(cursor), data.len() as u64)
            .await
            .unwrap();

        let retrieved = store.get_version(&hash).await.unwrap();
        assert_eq!(retrieved.len(), data.len());
        assert_eq!(retrieved, data);
    }

    #[tokio::test]
    async fn test_store_version_from_reader_exact_part_boundary() {
        let (mut store, _tmp, _server) = setup().await;
        // Send every non-empty version as a multipart upload.
        store.oneshot_size = 0;

        // Two full parts and no partial last part, distinct so parts stored out of order mismatch.
        let mut data = vec![1u8; MIN_PART_SIZE];
        data.resize(2 * MIN_PART_SIZE, 2);
        let hash = hasher::hash_buffer(&data);

        let cursor = std::io::Cursor::new(data.clone());
        store
            .store_version_from_reader(&hash, Box::new(cursor), data.len() as u64)
            .await
            .unwrap();

        let retrieved = store.get_version(&hash).await.unwrap();
        assert_eq!(retrieved, data);
    }

    #[tokio::test]
    async fn test_store_version_from_reader_empty() {
        let (store, _tmp, _server) = setup().await;
        let hash = hasher::hash_buffer(&[]);

        let cursor = std::io::Cursor::new(Vec::new());
        store
            .store_version_from_reader(&hash, Box::new(cursor), 0)
            .await
            .unwrap();

        let retrieved = store.get_version(&hash).await.unwrap();
        assert!(retrieved.is_empty());

        let stream = store.get_version_stream(&hash).await.unwrap();
        assert_eq!(stream.size(), 0, "an empty version file has no bytes");
        let streamed: Vec<Bytes> = stream.try_collect().await.unwrap();
        assert!(
            streamed.concat().is_empty(),
            "an empty version file streams back empty, though S3 refuses any range of it"
        );
    }

    #[tokio::test]
    async fn test_copy_version_to_path_streams_to_dest() {
        let (mut store, _tmp, _server) = setup().await;
        // 4-byte parts, so the reads below take several ranged GETs, or one for the shortest file.
        store.range_part_size = 4;
        let data = b"streamed to destination";
        let hash = hasher::hash_buffer(data);

        store
            .store_version(&hash, Bytes::from_static(data))
            .await
            .unwrap();

        let dest_dir = tempfile::TempDir::new().unwrap();
        let dest_path = dest_dir.path().join("subdir/output.bin");
        let mtime = SystemTime::UNIX_EPOCH + std::time::Duration::new(1_700_000_000, 123_456_789);

        store
            .copy_version_to_path(&hash, &dest_path, mtime)
            .await
            .unwrap();

        let contents = tokio::fs::read(&dest_path).await.unwrap();
        assert_eq!(contents, data);

        // A range that starts and ends inside parts, one inside a single part, and one that ends
        // at the file's last byte.
        let merkle_hash = MerkleHash::from_str(&hash).unwrap();
        for (first, last) in [(3, 13), (5, 6), (20, 22)] {
            let part: Vec<Bytes> = store
                .get_version_range_stream(merkle_hash, first, last)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert_eq!(
                part.concat(),
                data[first as usize..=last as usize],
                "bytes {first} to {last}"
            );
        }
        let actual_mtime = std::fs::metadata(&dest_path).unwrap().modified().unwrap();
        assert_eq!(actual_mtime, mtime);

        let whole_parts = b"twelve bytes";
        let whole_parts_hash = hasher::hash_buffer(whole_parts);
        store
            .store_version(&whole_parts_hash, Bytes::from_static(whole_parts))
            .await
            .unwrap();
        let stream = store.get_version_stream(&whole_parts_hash).await.unwrap();
        assert_eq!(
            stream.size(),
            whole_parts.len() as u64,
            "a file of several parts gets its size from the first part's Content-Range"
        );
        let streamed: Vec<Bytes> = stream.try_collect().await.unwrap();
        assert_eq!(
            streamed.concat(),
            whole_parts,
            "a file of exactly three parts streams back whole and in order"
        );

        let under_a_part = b"abc";
        let under_a_part_hash = hasher::hash_buffer(under_a_part);
        store
            .store_version(&under_a_part_hash, Bytes::from_static(under_a_part))
            .await
            .unwrap();
        let stream = store.get_version_stream(&under_a_part_hash).await.unwrap();
        assert_eq!(
            stream.size(),
            under_a_part.len() as u64,
            "a file smaller than one part gets its size from the first ranged GET"
        );
        let streamed: Vec<Bytes> = stream.try_collect().await.unwrap();
        assert_eq!(
            streamed.concat(),
            under_a_part,
            "a file smaller than one part streams back from the first ranged GET alone"
        );
    }

    #[tokio::test]
    async fn test_store_version_chunk() {
        let (store, _tmp, _server) = setup().await;
        let hash = "abcdef1234567890abcdef1234567890";
        let digest: MerkleHash = hash.parse().expect("a version file hash");
        let chunk_data = Bytes::from_static(b"hello chunk");

        store
            .store_version_chunk(hash, 0, chunk_data.clone())
            .await
            .expect("store_version_chunk should succeed");

        // Verify by reading the object back directly from S3
        let client = store.client().await;
        let resp = client
            .get_object()
            .bucket(&store.bucket)
            .key(store.chunk_key(digest, 0))
            .send()
            .await
            .expect("chunk object should exist");
        let body = resp
            .body
            .collect()
            .await
            .expect("body should collect")
            .into_bytes();
        assert_eq!(body, chunk_data);
    }

    #[tokio::test]
    async fn test_store_version_chunk_multiple_offsets() {
        let (store, _tmp, _server) = setup().await;
        let hash = "abcdef1234567890abcdef1234567890";
        let digest: MerkleHash = hash.parse().expect("a version file hash");

        store
            .store_version_chunk(hash, 0, Bytes::from_static(b"chunk-0"))
            .await
            .expect("store chunk at offset 0 should succeed");
        store
            .store_version_chunk(hash, 1024, Bytes::from_static(b"chunk-1024"))
            .await
            .expect("store chunk at offset 1024 should succeed");

        // Verify each chunk stored independently
        let client = store.client().await;

        let body0 = client
            .get_object()
            .bucket(&store.bucket)
            .key(store.chunk_key(digest, 0))
            .send()
            .await
            .expect("chunk at offset 0 should exist")
            .body
            .collect()
            .await
            .expect("body should collect")
            .into_bytes();
        assert_eq!(&body0[..], b"chunk-0");

        let body1024 = client
            .get_object()
            .bucket(&store.bucket)
            .key(store.chunk_key(digest, 1024))
            .send()
            .await
            .expect("chunk at offset 1024 should exist")
            .body
            .collect()
            .await
            .expect("body should collect")
            .into_bytes();
        assert_eq!(&body1024[..], b"chunk-1024");
    }

    #[tokio::test]
    async fn test_delete_version_removes_data_and_chunks() {
        let (store, _tmp, _server) = setup().await;
        let hash = hasher::hash_buffer(b"main data");
        let digest: MerkleHash = hash.parse().expect("a version file hash");
        let hash = hash.as_str();

        // Store main data + two chunks
        store
            .store_version(hash, Bytes::from_static(b"main data"))
            .await
            .unwrap();
        store
            .store_version_chunk(hash, 0, Bytes::from_static(b"chunk-0"))
            .await
            .unwrap();
        store
            .store_version_chunk(hash, 1024, Bytes::from_static(b"chunk-1024"))
            .await
            .unwrap();

        assert!(store.version_exists(hash).await.unwrap());

        // Delete
        store
            .delete_version(hash)
            .await
            .expect("delete_version should succeed");

        // Verify nothing remains under the version prefix
        assert!(!store.version_exists(hash).await.unwrap());

        let prefix = format!("{}/", store.version_dir(digest));
        let remaining = list_keys(&store, &prefix).await;
        assert!(
            remaining.is_empty(),
            "expected no objects, found: {:?}",
            remaining
        );
    }

    #[tokio::test]
    async fn test_stream_and_delete_objects_with_prefix_paginate() {
        let (store, _tmp, _server) = setup().await;
        let client = store.client().await;

        // Seed more than one page of keys (list_objects_v2 returns <= 1000 per response) and more
        // than one delete batch, so both the lister's paging and the batched delete cross their
        // 1000-key boundary.
        let count: usize = DELETE_OBJECTS_MAX_KEYS + 1;
        let prefix = format!("{}/paginate", store.prefix);
        let puts = (0..count).map(|i| {
            let client = client.clone();
            let bucket = store.bucket.clone();
            let key = format!("{prefix}/{i:05}");
            async move {
                client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from_static(b"x"))
                    .send()
                    .await
                    .unwrap();
            }
        });
        stream::iter(puts).for_each_concurrent(32, |put| put).await;

        let listed = list_keys(&store, &prefix).await;
        assert_eq!(listed.len(), count, "lister must page across every key");

        if let Err(err) = store.delete_objects_with_prefix(&prefix).await {
            // Keys are deleted one batch per DELETE_OBJECTS_MAX_KEYS, so the survivor count
            // names which batch failed.
            let survivors = async {
                let keys: Vec<String> = store
                    .stream_objects_with_prefix(&prefix)
                    .await?
                    .try_collect()
                    .await?;
                Ok::<_, OxenError>(keys.len())
            }
            .await;
            let survivors = match survivors {
                Ok(remaining) => format!("{remaining} still present"),
                Err(e) => format!("survivors uncountable: {e}"),
            };
            panic!("batched delete of {count} keys under {prefix} failed ({survivors}): {err}");
        }

        let remaining = list_keys(&store, &prefix).await;
        assert!(
            remaining.is_empty(),
            "batched delete must remove every key, {} remain",
            remaining.len()
        );
    }

    #[tokio::test]
    async fn test_delete_version_missing_is_noop() {
        let (store, _tmp, _server) = setup().await;
        let hash = "deadbeefdeadbeefdeadbeefdeadbeef";

        // No objects exist; should not error
        store
            .delete_version(hash)
            .await
            .expect("delete of missing version should succeed");
    }

    #[tokio::test]
    async fn test_list_version_chunks() {
        let (store, _tmp, _server) = setup().await;
        let hash = "abcdef1234567890abcdef1234567890";

        store
            .store_version_chunk(hash, 0, Bytes::from_static(b"chunk-0"))
            .await
            .unwrap();
        store
            .store_version_chunk(hash, 10240, Bytes::from_static(b"chunk-10240"))
            .await
            .unwrap();
        store
            .store_version_chunk(hash, 20480, Bytes::from_static(b"chunk-20480"))
            .await
            .unwrap();

        let offsets = store.list_version_chunks(hash).await.unwrap();
        assert_eq!(offsets, vec![0, 10240, 20480]);
    }

    #[tokio::test]
    async fn test_list_version_chunks_empty() {
        let (store, _tmp, _server) = setup().await;
        let hash = "abcdef1234567890abcdef1234567890";

        let offsets = store.list_version_chunks(hash).await.unwrap();
        assert!(offsets.is_empty());
    }

    #[tokio::test]
    async fn test_list_version_chunks_isolates_by_hash() {
        let (store, _tmp, _server) = setup().await;
        let hash_a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let hash_b = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

        store
            .store_version_chunk(hash_a, 0, Bytes::from_static(b"a-chunk"))
            .await
            .unwrap();
        store
            .store_version_chunk(hash_b, 0, Bytes::from_static(b"b-chunk-0"))
            .await
            .unwrap();
        store
            .store_version_chunk(hash_b, 512, Bytes::from_static(b"b-chunk-512"))
            .await
            .unwrap();

        let offsets_a = store.list_version_chunks(hash_a).await.unwrap();
        assert_eq!(offsets_a, vec![0]);

        let offsets_b = store.list_version_chunks(hash_b).await.unwrap();
        assert_eq!(offsets_b, vec![0, 512]);
    }

    #[tokio::test]
    async fn test_delete_version_isolates_by_hash() {
        let (store, _tmp, _server) = setup().await;
        let hash_a = hasher::hash_buffer(b"a data");
        let hash_a = hash_a.as_str();
        let hash_b = hasher::hash_buffer(b"b data");
        let hash_b = hash_b.as_str();

        store
            .store_version(hash_a, Bytes::from_static(b"a data"))
            .await
            .unwrap();
        store
            .store_version(hash_b, Bytes::from_static(b"b data"))
            .await
            .unwrap();

        store.delete_version(hash_a).await.unwrap();

        assert!(!store.version_exists(hash_a).await.unwrap());
        assert!(store.version_exists(hash_b).await.unwrap());
    }

    #[tokio::test]
    async fn test_combine_version_chunks() {
        let (store, _tmp, _server) = setup().await;

        // Pre-compute the hash of the combined data
        let combined = b"chunk-0chunk-10240chunk-20480";
        let hash = hasher::hash_buffer(combined);
        let digest: MerkleHash = hash.parse().expect("a version file hash");

        // Store three chunks
        store
            .store_version_chunk(&hash, 0, Bytes::from_static(b"chunk-0"))
            .await
            .expect("store chunk 0");
        store
            .store_version_chunk(&hash, 10240, Bytes::from_static(b"chunk-10240"))
            .await
            .expect("store chunk 10240");
        store
            .store_version_chunk(&hash, 20480, Bytes::from_static(b"chunk-20480"))
            .await
            .expect("store chunk 20480");

        // Combine, through an uppercase spelling of the same hash, so the content check compares
        // hashes rather than the strings they were declared with.
        store
            .combine_version_chunks(&hash.to_uppercase())
            .await
            .expect("combine_version_chunks should succeed");

        // Verify VERSION object has the correct content
        let client = store.client().await;
        let resp = client
            .get_object()
            .bucket(&store.bucket)
            .key(store.generate_key(digest))
            .send()
            .await
            .expect("VERSION object should exist");
        let body = resp.body.collect().await.expect("body").into_bytes();
        assert_eq!(&body[..], combined);

        // Verify chunk objects were deleted
        let chunk_keys = list_keys(&store, &store.chunks_prefix(digest)).await;
        assert!(
            chunk_keys.is_empty(),
            "chunks should be deleted after combine, found: {chunk_keys:?}"
        );

        // An upload's parts land in any order and publish once the digest matches. Every part but
        // the last holds the minimum S3 requires.
        let part_size = MIN_PART_SIZE;
        let data: &[u8] = &vec![7; part_size + 3];
        let hash = hasher::hash_buffer(data);
        let digest: MerkleHash = hash.parse().expect("a version file hash parses");
        let upload_parts = |upload: Box<dyn VersionUpload>, parts: [_; 2]| async move {
            for (n, part) in parts {
                upload
                    .upload_part(n, Bytes::copy_from_slice(part))
                    .await
                    .expect("upload part");
            }
            upload
        };
        let in_reverse = [(2, &data[part_size..]), (1, &data[..part_size])];
        let upload = store
            .begin_version_upload(digest, data.len() as u64, part_size as u64)
            .await
            .expect("begin upload");
        let upload = upload_parts(upload, in_reverse).await;
        upload
            .upload_part(2, Bytes::copy_from_slice(&data[part_size..]))
            .await
            .expect("upload part 2 again");
        upload.complete(digest).await.expect("complete upload");
        assert_eq!(
            store.get_version(&hash).await.expect("get version"),
            data,
            "a part stored twice appears once"
        );

        let wrong = hasher::hash_buffer(b"some other file");
        let upload = store
            .begin_version_upload(
                wrong.parse().expect("a version file hash parses"),
                data.len() as u64,
                part_size as u64,
            )
            .await
            .expect("begin upload");
        let upload = upload_parts(upload, in_reverse).await;
        let mismatch = upload.complete(digest).await;
        assert!(
            matches!(mismatch, Err(OxenError::HashMismatch { .. })),
            "a digest other than the upload's hash publishes nothing: {mismatch:?}"
        );
        assert!(!store.version_exists(&wrong).await.expect("version exists"));
        let after_abort = upload.upload_part(1, Bytes::from_static(b"x")).await;
        assert!(after_abort.is_err(), "the mismatched upload is aborted");

        // An upload whose stored parts do not cover the file publishes nothing, even when given the
        // matching digest: a short last part, and a gap where part 2 belongs. The parts can be
        // smaller than S3's minimum, since the store refuses them before asking S3 to complete.
        let partial = b"abcd";
        let partial_hash = hasher::hash_buffer(partial);
        let partial_digest: MerkleHash = partial_hash.parse().expect("a version file hash parses");
        let short = [(1, &partial[..2]), (2, &partial[2..3])];
        let gap = [(1, &partial[..2]), (3, &partial[2..])];
        for parts in [short, gap] {
            let upload = store
                .begin_version_upload(partial_digest, partial.len() as u64, 2)
                .await
                .expect("begin upload");
            let upload = upload_parts(upload, parts).await;
            let numbers = parts.map(|(n, _)| n);
            let refused = upload.complete(partial_digest).await;
            assert!(
                matches!(refused, Err(OxenError::InternalError(_))),
                "parts {numbers:?} do not cover the file: {refused:?}"
            );
            assert!(
                !store
                    .version_exists(&partial_hash)
                    .await
                    .expect("version exists"),
                "parts {numbers:?} publish nothing"
            );
            let after_abort = upload.upload_part(1, Bytes::from_static(b"x")).await;
            assert!(
                after_abort.is_err(),
                "the upload of parts {numbers:?} is aborted"
            );
        }

        // Parts that cover the file but fall below S3's minimum part size reach S3, which refuses
        // to complete the upload.
        let upload = store
            .begin_version_upload(partial_digest, partial.len() as u64, 2)
            .await
            .expect("begin upload");
        let upload = upload_parts(upload, [(1, &partial[..2]), (2, &partial[2..])]).await;
        let refused = upload.complete(partial_digest).await;
        assert!(
            matches!(refused, Err(OxenError::AwsError(_))),
            "S3 refuses a part below its minimum: {refused:?}"
        );
        let after_abort = upload.upload_part(1, Bytes::from_static(b"x")).await;
        assert!(after_abort.is_err(), "the upload S3 refused is aborted");
    }

    // An absent key reaches us through two different SDK error enums — GetObjectError for reads
    // and HeadObjectError for size lookups — so both classifiers are checked against a live
    // endpoint rather than assumed from the SDK's types.
    #[tokio::test]
    async fn test_reads_of_absent_key_report_missing_blob() {
        let (store, _tmp, _server) = setup().await;
        let hash = "deadbeefdeadbeefdeadbeefdeadbeef";

        let missing = |err: &Option<OxenError>| matches!(err, Some(OxenError::VersionStoreBlobMissing { hash: h }) if h == hash);

        let get = store.get_version(hash).await.err();
        assert!(missing(&get), "get_version: got {get:?}");

        let size = store.get_version_size(hash).await.err();
        assert!(missing(&size), "get_version_size: got {size:?}");

        let stream = store.get_version_stream(hash).await.err();
        assert!(missing(&stream), "get_version_stream: got {stream:?}");

        let range = store
            .get_version_range_stream(MerkleHash::from_str(hash).unwrap(), 0, 7)
            .await
            .err();
        assert!(missing(&range), "get_version_range_stream: got {range:?}");

        let derived_size = store
            .get_version_derived_size(hash, "100x100.png")
            .await
            .err();
        assert!(
            missing(&derived_size),
            "get_version_derived_size: got {derived_size:?}"
        );

        let derived = store
            .get_version_derived_stream(hash, "100x100.png")
            .await
            .err();
        assert!(
            missing(&derived),
            "get_version_derived_stream: got {derived:?}"
        );
    }

    #[tokio::test]
    async fn test_store_version_from_reader_hash_mismatch_oneshot() {
        let (store, _tmp, _server) = setup().await;
        let data = b"hello world";
        // Pass a plausible-looking but incorrect hash (not the xxh3-128 of `data`).
        let wrong_hash = "deadbeefdeadbeefdeadbeefdeadbeef";

        let cursor = std::io::Cursor::new(data.to_vec());
        let result = store
            .store_version_from_reader(wrong_hash, Box::new(cursor), data.len() as u64)
            .await;

        assert!(
            matches!(result, Err(OxenError::Upload(_))),
            "expected Upload error for hash mismatch, got {result:?}"
        );

        // The oneshot path rejects before uploading, so no object should exist at the key.
        assert!(
            !store.version_exists(wrong_hash).await.unwrap(),
            "no object should exist at the mismatched hash's key"
        );
    }

    #[tokio::test]
    async fn test_store_version_from_reader_hash_mismatch_multipart() {
        let (mut store, _tmp, _server) = setup().await;
        // Drop the threshold below the data size so this exercises the multipart path. Any size
        // above the threshold works — the S3 5MB-minimum rule applies only to non-last parts,
        // so a single-part multipart upload is fine.
        store.oneshot_size = 512;

        let data = vec![42u8; 1024];
        let wrong_hash = "deadbeefdeadbeefdeadbeefdeadbeef";

        let cursor = std::io::Cursor::new(data.clone());
        let result = store
            .store_version_from_reader(wrong_hash, Box::new(cursor), data.len() as u64)
            .await;

        assert!(
            matches!(result, Err(OxenError::Upload(_))),
            "expected Upload error for hash mismatch, got {result:?}"
        );

        // Multipart upload should have been aborted before completion, so no object is visible
        // at the key.
        assert!(
            !store.version_exists(wrong_hash).await.unwrap(),
            "no object should exist at the mismatched hash's key"
        );
    }

    #[tokio::test]
    async fn test_rejects_mismatched_content() {
        use crate::storage::version_store::verify_suite;
        let (store, _tmp, _server) = setup().await;
        verify_suite::assert_rejects_mismatched_content(&store).await;
    }

    #[tokio::test]
    async fn test_list_versions() {
        let (store, _tmp, _server) = setup().await;

        // Insert out of order; list_versions is documented to return sorted results.
        let hash_a = hasher::hash_buffer(b"a data");
        let hash_b = hasher::hash_buffer(b"b data");
        let hash_c = hasher::hash_buffer(b"c data");
        store
            .store_version(&hash_c, Bytes::from_static(b"c data"))
            .await
            .unwrap();
        store
            .store_version(&hash_a, Bytes::from_static(b"a data"))
            .await
            .unwrap();
        store
            .store_version(&hash_b, Bytes::from_static(b"b data"))
            .await
            .unwrap();

        // A prefix that is not a version file hash spelled the way the store writes it is left
        // out, so every string the store hands back resolves to the prefix it came from. The
        // second is a padded spelling of the hash `ab`, which a write predating canonicalization
        // could have left.
        for stray in ["not-a-hash", &format!("{:032x}", 0xab_u128)] {
            store
                .client()
                .await
                .put_object()
                .bucket(&store.bucket)
                .key(format!("{}/{stray}/VERSION", store.prefix))
                .body(ByteStream::from_static(b"stray"))
                .send()
                .await
                .expect("the stray prefix should be written");
        }

        let mut expected = vec![hash_a, hash_b, hash_c];
        expected.sort();
        let versions = store.list_versions().await.unwrap();
        assert_eq!(versions, expected);
    }

    #[tokio::test]
    async fn test_list_versions_empty() {
        let (store, _tmp, _server) = setup().await;

        let versions = store.list_versions().await.unwrap();
        assert!(versions.is_empty());
    }

    #[tokio::test]
    async fn test_list_versions_collapses_chunks_and_derived() {
        // A version's chunks and derived files live under the same `{prefix}/{hash}/` tree.
        // With common-prefix listing they should collapse to a single entry per hash.
        let (store, _tmp, _server) = setup().await;

        let hash = hasher::hash_buffer(b"main");
        let hash = hash.as_str();
        store
            .store_version(hash, Bytes::from_static(b"main"))
            .await
            .unwrap();
        store
            .store_version_chunk(hash, 0, Bytes::from_static(b"chunk-0"))
            .await
            .unwrap();
        store
            .store_version_chunk(hash, 1024, Bytes::from_static(b"chunk-1024"))
            .await
            .unwrap();
        store
            .store_version_derived(hash, "thumb.jpg", Bytes::from_static(b"thumbnail bytes"))
            .await
            .unwrap();

        let versions = store.list_versions().await.unwrap();
        assert_eq!(versions, vec![hash]);
    }

    /// Tabular reads served directly from S3 via `tabular::read_version_df`. Exercises the Polars
    /// cloud-scan paths (Parquet/JSONL/IPC, and a large CSV) and the in-memory paths (JSON, and any
    /// other CSV or TSV), all against the s3s fixture.
    ///
    /// Each test's `setup()` mints a UUID-tagged bucket so `polars-io`'s cloud-store cache (keyed
    /// by bucket) never collides — without that, a second test's cloud scan reuses the first
    /// test's cached client and dials its now-dead loopback port.
    mod cloud_reads {
        use super::*;
        use crate::core::df::tabular;
        use crate::model::EntryDataType;
        use crate::model::metadata::generic_metadata::GenericMetadata;
        use crate::opts::{DFOpts, SliceRange};
        use crate::repositories::metadata::{
            MIN_FETCH, StoredVersion, inspect_bytes, inspect_stored,
        };
        use crate::test;
        use polars::prelude::*;
        use std::fs;
        use std::path::{Path, PathBuf};

        /// Make the s3s fixture credentials discoverable by Polars' `from_env` cloud-scan path
        /// (used for the columnar formats). All s3s tests share these fixed creds, and nothing else
        /// in the test binary reads AWS credentials from the environment (the `S3VersionStore`
        /// client is injected), so a one-time set is safe.
        fn set_test_aws_env() {
            use std::sync::Once;
            static ONCE: Once = Once::new();
            ONCE.call_once(|| {
                // SAFETY: Set exactly once to constant values; no concurrent reader of these
                // variables exists in the test binary, so there is no data race on the environment.
                unsafe {
                    std::env::set_var("AWS_ACCESS_KEY_ID", "test");
                    std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
                    std::env::set_var("AWS_REGION", "us-west-1");
                }
            });
        }

        /// Build an s3s-backed store as a trait object, the form `read_version_df` consumes.
        async fn setup_dyn() -> (
            Arc<dyn VersionStore>,
            tempfile::TempDir,
            tokio::task::JoinHandle<()>,
        ) {
            set_test_aws_env();
            let (store, tmp, server) = setup().await;
            (Arc::new(store), tmp, server)
        }

        /// Store `bytes` as a version file and return its hash and size.
        async fn upload(store: &Arc<dyn VersionStore>, bytes: Vec<u8>) -> (MerkleHash, u64) {
            let hash = hasher::hash_buffer(&bytes);
            let len = bytes.len() as u64;
            store
                .store_version_from_reader(&hash, Box::new(std::io::Cursor::new(bytes)), len)
                .await
                .unwrap();
            (hash.parse().expect("a version file's hash parses"), len)
        }

        /// Reads `stored`, the hash and size of a version file in `store`, as a data frame with
        /// `extension`.
        async fn read(
            store: &Arc<dyn VersionStore>,
            (hash, size): (MerkleHash, u64),
            extension: &str,
            opts: &DFOpts,
        ) -> Result<DataFrame, OxenError> {
            tabular::read_version_df(store, hash, size, extension, opts).await
        }

        fn sample_df() -> DataFrame {
            df! { "a" => &[1i64, 2, 3], "b" => &["x", "y", "z"] }.unwrap()
        }

        fn sample_parquet() -> Vec<u8> {
            let mut buf = Vec::new();
            ParquetWriter::new(&mut buf)
                .finish(&mut sample_df())
                .unwrap();
            buf
        }

        fn sample_ipc() -> Vec<u8> {
            let mut buf = Vec::new();
            IpcWriter::new(&mut buf).finish(&mut sample_df()).unwrap();
            buf
        }

        const SAMPLE_JSONL: &[u8] =
            b"{\"a\":1,\"b\":\"x\"}\n{\"a\":2,\"b\":\"y\"}\n{\"a\":3,\"b\":\"z\"}\n";
        const SAMPLE_JSON: &[u8] =
            b"[{\"a\":1,\"b\":\"x\"},{\"a\":2,\"b\":\"y\"},{\"a\":3,\"b\":\"z\"}]";
        const SAMPLE_CSV: &[u8] = b"a,b\n1,x\n2,y\n3,z\n";

        /// Assert a round-tripped frame matches `sample_df` by value, not just shape — catches
        /// header-as-data, column swaps, and dtype/null coercion that a shape-only check misses.
        fn assert_sample_df(df: &DataFrame, case: &str) {
            assert_eq!((df.height(), df.width()), (3, 2), "{case}");
            assert_eq!(
                df.column("a").unwrap().i64().unwrap().get(0),
                Some(1),
                "{case}"
            );
            assert_eq!(
                df.column("b").unwrap().str().unwrap().get(2),
                Some("z"),
                "{case}"
            );
        }

        /// Every tabular format reads back from S3 by value, a stored file inspects as it does in
        /// memory, and a read failing partway through a stored file fails its inspection with the
        /// store's error, on a multi-threaded runtime.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn test_read_s3_formats() {
            set_test_aws_env();
            let (store, _tmp, _server, refuse_partway) = setup_refusable().await;
            let store: Arc<dyn VersionStore> = Arc::new(store);
            let cases = [
                ("parquet", sample_parquet(), "Parquet cloud scan"),
                ("arrow", sample_ipc(), "IPC cloud scan"),
                ("csv", SAMPLE_CSV.to_vec(), "CSV, fetched whole"),
                (
                    "tsv",
                    b"a\tb\n1\tx\n2\ty\n3\tz\n".to_vec(),
                    "TSV, fetched whole",
                ),
                // A mis-sniff defaulting to comma yields one column, not the sample's two.
                (
                    "csv",
                    b"a;b\n1;x\n2;y\n3;z\n".to_vec(),
                    "semicolon-delimited .csv, fetched whole",
                ),
                ("jsonl", SAMPLE_JSONL.to_vec(), "JSONL cloud scan"),
                (
                    "json",
                    SAMPLE_JSON.to_vec(),
                    "JSON array, fetched whole since Polars has no cloud reader for it",
                ),
            ];
            for (ext, bytes, case) in cases {
                let stored = upload(&store, bytes).await;
                let df = read(&store, stored, ext, &DFOpts::empty())
                    .await
                    .unwrap_or_else(|e| panic!("{case}: {e}"));
                assert_sample_df(&df, case);
            }

            let mut files: Vec<(PathBuf, Vec<u8>)> = [
                test::test_csv_file_with_name("mixed_data_types.csv"),
                test::test_spam_ham(),
                test::test_text_jsonl(),
                test::test_text_json(),
                test::test_1k_parquet(),
                test::test_img_file_with_name("cat_1.jpg"),
                test::test_audio_file_with_name("121-121726-0005.wav"),
                test::test_video_file_with_name("basketball.mp4"),
                test::test_text_file_with_name("hello.txt"),
            ]
            .into_iter()
            .map(|path| {
                let bytes = fs::read(&path).unwrap();
                (path, bytes)
            })
            .collect();
            files.push((PathBuf::from("frame.arrow"), sample_ipc()));
            // `count` rows under `header`, each ending in `tail`, with a string in `b` at a row past
            // a stored file's first fetch and among the rows schema inference reads.
            let csv = |header: &str, count: usize, tail: &str| {
                let rows: String = (0..count)
                    .map(|i| match i {
                        9_000 => format!("{i},x{tail}\n"),
                        _ => format!("{i},{i}{tail}\n"),
                    })
                    .collect();
                format!("{header}\n{rows}").into_bytes()
            };
            // A head cut short of the string infers another type for `b`.
            files.push((PathBuf::from("rows.csv"), csv("a,b", 12_000, "")));
            // basketball.mp4 with a `free` box the size of a stored file's first fetch ahead of its
            // `moov`, which the video extractor then reads past that fetch.
            let late_moov = {
                let mp4 = fs::read(test::test_video_file_with_name("basketball.mp4")).unwrap();
                let mut moov_at = 0;
                while mp4[moov_at + 4..moov_at + 8] != *b"moov" {
                    let size = mp4[moov_at..moov_at + 4].try_into().unwrap();
                    moov_at += u32::from_be_bytes(size) as usize;
                }
                let mut bytes = mp4[..moov_at].to_vec();
                bytes.extend_from_slice(&u32::try_from(8 + MIN_FETCH).unwrap().to_be_bytes());
                bytes.extend_from_slice(b"free");
                bytes.resize(bytes.len() + MIN_FETCH as usize, 0);
                bytes.extend_from_slice(&mp4[moov_at..]);
                bytes
            };
            files.push((PathBuf::from("late_moov.mp4"), late_moov.clone()));
            for (path, bytes) in files {
                let (mime_type, data_type, metadata) =
                    inspect_uploaded(&store, &path, bytes.clone())
                        .await
                        .unwrap_or_else(|e| panic!("{path:?}: {e}"));
                let in_memory = inspect_bytes(Bytes::from(bytes), &path).unwrap();
                assert!(metadata.is_some(), "{path:?} has metadata to compare");
                assert_eq!(
                    (mime_type, data_type),
                    (in_memory.0, in_memory.1),
                    "{path:?}"
                );
                assert_eq!(
                    hasher::maybe_get_metadata_hash(&metadata).unwrap(),
                    hasher::maybe_get_metadata_hash(&in_memory.2).unwrap(),
                    "{path:?} gets the same metadata read from S3 as from memory"
                );
            }

            // Rows too wide for those inference reads to fit in the most of a stored CSV fetched
            // into memory, so its schema comes from the rows that fit, before the string in `b`.
            let wide = format!(",{}", "c".repeat(8 * 1024));
            let (_, _, metadata) =
                inspect_uploaded(&store, Path::new("wide.csv"), csv("a,b,c", 10_050, &wide))
                    .await
                    .expect("wide.csv inspects");
            let Some(GenericMetadata::MetadataTabular(metadata)) = metadata else {
                panic!("wide.csv has tabular metadata, not {metadata:?}");
            };
            let dtypes: Vec<_> = (metadata.tabular.schema.fields.iter())
                .map(|field| field.dtype.as_str())
                .collect();
            assert_eq!(dtypes, ["i64", "i64", "str"], "wide.csv's column types");
            assert_eq!(metadata.tabular.height, 10_050, "wide.csv counts every row");

            // A read that fails partway through a file fails its inspection with the store's error,
            // rather than inspecting it as a file with no metadata. The Parquet file's footer check
            // and the video extractor read the footer and the MP4 file's `moov` past the first fetch
            // of each file's start, through the store.
            refuse_partway.store(true, Ordering::Relaxed);
            let parquet = fs::read(test::test_30k_parquet()).unwrap();
            for (path, bytes) in [("wiki_30k.parquet", parquet), ("late_moov.mp4", late_moov)] {
                let Err(err) = inspect_uploaded(&store, Path::new(path), bytes).await else {
                    panic!("a read partway through {path} fails its inspection");
                };
                assert!(
                    err.to_string().contains("S3 get_object failed"),
                    "{path}'s inspection fails with the store's error, not {err}"
                );
            }
        }

        /// A CSV reads from S3 as it does from a local file: fetched whole, from its first rows
        /// when it is large and they hold the page read, and from a Polars scan of the store
        /// otherwise.
        #[tokio::test]
        async fn test_read_s3_csv_matches_local() {
            set_test_aws_env();
            let (store, tmp, _server) = setup().await;
            // Polars dials this endpoint, where nothing listens, and the store's client does not.
            let unscannable: Arc<dyn VersionStore> = Arc::new(S3VersionStore::new_with_client(
                store.client().await,
                store.bucket.clone(),
                store.region.clone(),
                store.prefix.clone(),
                Some("http://127.0.0.1:1".to_string()),
            ));
            let scannable: Arc<dyn VersionStore> = Arc::new(store);

            // Each file runs past the first 4 MiB, which hold 10,000 rows with 1 MiB to spare.
            // Nearly every byte is inside a quoted field, so those 4 MiB end inside one. `a` has a
            // string near the end of the rows its type is inferred from.
            let pad = "c".repeat(260);
            let quoted: String = (0..16_000)
                .map(|i| match i {
                    9_990 => format!("x,{i},\"{pad}\"\n"),
                    _ => format!("{i},{i},\"two\n{pad}\"\n"),
                })
                .collect();
            // Polars counts the rows after an unescaped quote as one until the next quote, though
            // it parses each, so the count reaches 10,000 only over shorter rows.
            let pad = "c".repeat(90);
            let stray: String = (0..45_000)
                .map(|i| match i % 100 {
                    0 => format!("{i},5\" pipe,{pad}\n"),
                    _ => format!("{i},{i},{pad}\n"),
                })
                .collect();

            // The first 4 MiB hold too few of these rows to infer the type of `a` from, though the
            // blank lines above the header would make up the count.
            let pad = "c".repeat(600);
            let wide: String = (0..10_000)
                .map(|i| match i {
                    9_990 => format!("x,{i},{pad}\n"),
                    _ => format!("{i},{i},{pad}\n"),
                })
                .collect();

            let slice = |start, end| DFOpts {
                slice: Some(SliceRange::new(start, end).unwrap()),
                ..DFOpts::empty()
            };
            let selected = DFOpts {
                columns: Some("b".to_string()),
                ..slice(9_900, 10_000)
            };
            let sorted = DFOpts {
                sort_by: Some("b".to_string()),
                should_reverse: true,
                ..slice(0, 100)
            };
            // Whether a large file's first rows answer each read.
            let quoted_reads = vec![
                ("the first page", slice(0, 100), true),
                ("columns of the last page types come from", selected, true),
                ("a page past those", slice(12_000, 12_100), false),
                ("a sorted page", sorted, false),
            ];
            let stray_reads = vec![("a page", slice(5_000, 5_100), true)];
            let wide_reads = vec![("the first page", slice(0, 100), false)];
            for (name, header, rows, reads) in [
                ("quoted.csv", "a,b,c\n".to_string(), quoted, quoted_reads),
                ("stray.csv", "a,b,c\n".to_string(), stray, stray_reads),
                (
                    "wide.csv",
                    "\n".repeat(11_000) + "a,b,c\n",
                    wide,
                    wide_reads,
                ),
            ] {
                let bytes = (header + &rows).into_bytes();
                let path = tmp.path().join(name);
                fs::write(&path, &bytes).unwrap();
                let stored = upload(&scannable, bytes).await;
                // Read as though it were too large to fetch whole.
                let large = (stored.0, u64::from(u32::MAX));
                for (at, (case, opts, in_first_rows)) in reads.iter().enumerate() {
                    let local = tabular::read_df(&path, opts.clone()).await.unwrap();
                    let large_store = if *in_first_rows {
                        &unscannable
                    } else {
                        &scannable
                    };
                    let mut stores = vec![(large_store, large)];
                    // A file fetched whole is fetched the same way for every read.
                    if at == 0 {
                        stores.push((&unscannable, stored));
                    }
                    for (store, stored) in stores {
                        let case = format!("{case} of {name}, {} bytes", stored.1);
                        let df = read(store, stored, "csv", opts)
                            .await
                            .unwrap_or_else(|e| panic!("{case}: {e}"));
                        assert_eq!(df.schema(), local.schema(), "{case}");
                        assert!(df.equals_missing(&local), "{case}: {df} vs {local}");
                    }
                }
            }
        }

        /// What inspecting `bytes`, stored in `store` as the version file at `path`, gives.
        async fn inspect_uploaded(
            store: &Arc<dyn VersionStore>,
            path: &Path,
            bytes: Vec<u8>,
        ) -> Result<(String, EntryDataType, Option<GenericMetadata>), OxenError> {
            let (hash, size) = upload(store, bytes).await;
            let VersionLocation::S3 {
                url,
                region,
                endpoint_url,
            } = store.version_location(&hash.to_string()).await.unwrap()
            else {
                panic!("an S3 store keeps {hash} in S3");
            };
            let version = StoredVersion::new(
                Arc::clone(store),
                hash,
                size,
                url,
                &region,
                endpoint_url.as_deref(),
            )
            .await
            .unwrap();
            inspect_stored(version, path, None).await
        }

        /// Transforms and rejected reads on the current-thread runtime the actix server uses. A
        /// transform that drives the cloud `LazyFrame` (collect or schema resolution) must run off
        /// the async worker via spawn_blocking, or Polars' `block_in_place` panics ("can call
        /// blocking only when running on the multi-threaded runtime").
        #[tokio::test]
        async fn test_read_s3_transforms_current_thread() {
            let (store, _tmp, _server) = setup_dyn().await;
            let parquet = upload(&store, sample_parquet()).await;
            let jsonl = upload(&store, SAMPLE_JSONL.to_vec()).await;
            let csv = upload(&store, SAMPLE_CSV.to_vec()).await;
            let json = upload(&store, SAMPLE_JSON.to_vec()).await;

            let take = DFOpts {
                take: Some("0,2".to_string()),
                ..DFOpts::empty()
            };
            let df = read(&store, parquet, "parquet", &take)
                .await
                .expect("take over a Parquet scan");
            assert_eq!((df.height(), df.width()), (2, 2));
            let a = df.column("a").unwrap().i64().unwrap();
            assert_eq!((a.get(0), a.get(1)), (Some(1), Some(3)));

            let column_at = DFOpts {
                item: Some("b:2".to_string()),
                ..DFOpts::empty()
            };
            let df = read(&store, parquet, "parquet", &column_at)
                .await
                .expect("column_at over a Parquet scan");
            assert_eq!(df.get(0).unwrap()[0], AnyValue::String("z"));

            // A filter resolves the schema, and the scan's root differs per format. A CSV and a
            // JSON array are fetched from the store whole.
            let filter = DFOpts {
                filter: Some("a == 2".to_string()),
                ..DFOpts::empty()
            };
            let cases = [
                (parquet, "parquet"),
                (jsonl, "jsonl"),
                (csv, "csv"),
                (json, "json"),
            ];
            for (stored, ext) in cases {
                let case = format!("filter over a {ext} scan");
                let df = read(&store, stored, ext, &filter)
                    .await
                    .unwrap_or_else(|e| panic!("{case}: {e}"));
                assert_eq!((df.height(), df.width()), (1, 2), "{case}");
                assert_eq!(
                    df.column("b").unwrap().str().unwrap().get(0),
                    Some("y"),
                    "{case}"
                );
            }

            // A transform whose collect hits an S3 error returns the error rather than panicking.
            let column_at_first = DFOpts {
                item: Some("b:0".to_string()),
                ..DFOpts::empty()
            };
            let never_stored = (MerkleHash::new(0xdeadbeef), parquet.1);
            let missing = read(&store, never_stored, "parquet", &column_at_first).await;
            assert!(missing.is_err(), "column_at over an object never stored");

            let not_a_frame = upload(&store, b"not a data frame".to_vec()).await;
            let result = read(&store, not_a_frame, "xlsx", &DFOpts::empty()).await;
            assert!(result.is_err(), "an unknown extension is rejected");
        }

        /// End-to-end: index a workspace data frame whose version file lives in S3.
        ///
        /// Drives the S3 branch of `workspaces::data_frames::index`: `version_location` returns
        /// `S3`, so the bytes are streamed to a temp file via `copy_version_to_path` and DuckDB
        /// reads that local path. The DuckDB database itself stays on local disk; only the version
        /// file is sourced from the s3s fixture, exercising the path that has no local version
        /// file to fall back on.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn test_index_workspace_data_frame_from_s3() -> Result<(), crate::error::OxenError> {
            // DuckDB indexing is skipped on Windows across the workspace tests; mirror that.
            if std::env::consts::OS == "windows" {
                return Ok(());
            }

            use crate::config::UserConfig;
            use crate::constants::TABLE_NAME;
            use crate::core::db::data_frames::df_db;
            use crate::core::db::data_frames::df_db::with_df_db_manager;
            use crate::core::staged::staged_db_manager::get_staged_db_manager;
            use crate::model::metadata::generic_metadata::GenericMetadata;
            use crate::model::{LocalRepository, Workspace};
            use crate::repositories;
            use crate::repositories::versions::uploads::{PartStored, Upload, UploadStart};
            use crate::util::hasher::hash_buffer;
            use crate::view::versions::WorkspaceDestination;
            use std::path::{Path, PathBuf};

            let (s3_store, _tmp, _server) = setup_dyn().await;

            crate::test::run_bounding_box_csv_repo_test_fully_committed_async(|repo| async move {
                let file_path = Path::new("annotations")
                    .join("train")
                    .join("bounding_box.csv");
                let commit = repositories::commits::head_commit(&repo)?;

                // Mirror the committed file's version bytes into the S3 store under the same hash
                // so the S3-backed index path has them to fetch.
                let node =
                    repositories::tree::get_node_by_path_with_children(&repo, &commit, &file_path)?
                        .expect("committed file should resolve in the merkle tree");
                let hash = node.hash.to_string();
                let bytes = repo.version_store().get_version(&hash).await?;
                s3_store.store_version(&hash, bytes.into()).await?;

                // Build a workspace, then point its base repo at the S3-backed store.
                let workspace_id = UserConfig::identifier()?;
                let workspace =
                    repositories::workspaces::create(&repo, &commit, workspace_id, true)?;
                let s3_base = LocalRepository::new_for_testing(&workspace.base_repo, s3_store);
                let s3_workspace = Workspace {
                    base_repo: s3_base,
                    ..workspace
                };

                // version_location -> S3 -> copy_version_to_path(temp) -> DuckDB read of the temp.
                repositories::workspaces::data_frames::index(
                    &s3_workspace.base_repo,
                    &s3_workspace,
                    &file_path,
                )
                .await?;

                // The indexed table should be populated from the S3-sourced bytes.
                let db_path =
                    repositories::workspaces::data_frames::duckdb_path(&s3_workspace, &file_path);
                let count = with_df_db_manager(&db_path, |manager| {
                    manager.with_conn(|conn| {
                        let n = df_db::count(conn, TABLE_NAME)?;
                        Ok(n)
                    })
                })?;
                assert!(count > 0, "expected the S3-indexed table to have rows");

                // An upload into the workspace counts its file's lines as its parts arrive.
                let data = Bytes::from_static(b"one\ntwo\nthree");
                let hash = hash_buffer(&data);
                let destination = WorkspaceDestination {
                    workspace_id: s3_workspace.id.clone(),
                    path: PathBuf::from("uploaded.txt"),
                };
                let UploadStart::AwaitingParts(upload) = Upload::begin(
                    &s3_workspace.base_repo,
                    &hash,
                    data.len() as u64,
                    Some(destination),
                )
                .await?
                else {
                    panic!("the store does not have {hash} yet");
                };
                let receiving = upload.receive_part(1)?.expect("part 1 is not received yet");
                assert_eq!(receiving.store(data.clone()).await?, PartStored::Completed);
                assert_eq!(
                    s3_workspace
                        .base_repo
                        .version_store()
                        .get_version(&hash)
                        .await?,
                    data
                );
                // An upload of a file the store has stages it from the bytes it reads back.
                let again = WorkspaceDestination {
                    workspace_id: s3_workspace.id.clone(),
                    path: PathBuf::from("again.txt"),
                };
                assert!(matches!(
                    Upload::begin(
                        &s3_workspace.base_repo,
                        &hash,
                        data.len() as u64,
                        Some(again)
                    )
                    .await?,
                    UploadStart::AlreadyStored
                ));
                // A data frame's height comes from the line counts taken as its parts arrive.
                let csv = Bytes::from_static(b"a,b\n1,2\n3,4\n5,6\n");
                let csv_hash = hash_buffer(&csv);
                let csv_destination = WorkspaceDestination {
                    workspace_id: s3_workspace.id.clone(),
                    path: PathBuf::from("uploaded.csv"),
                };
                let UploadStart::AwaitingParts(upload) = Upload::begin(
                    &s3_workspace.base_repo,
                    &csv_hash,
                    csv.len() as u64,
                    Some(csv_destination),
                )
                .await?
                else {
                    panic!("the store does not have {csv_hash} yet");
                };
                let receiving = upload.receive_part(1)?.expect("part 1 is not received yet");
                assert_eq!(receiving.store(csv.clone()).await?, PartStored::Completed);
                let staged_db = get_staged_db_manager(&s3_workspace.workspace_repo)?;
                for path in ["uploaded.txt", "again.txt"] {
                    let staged = staged_db
                        .read_from_staged_db(path)?
                        .unwrap_or_else(|| panic!("{path} is staged"));
                    let file = staged.node.file()?;
                    let num_lines = match file.metadata() {
                        Some(GenericMetadata::MetadataText(text)) => text.text.num_lines,
                        other => panic!("{path} is staged as text: {other:?}"),
                    };
                    assert_eq!(num_lines, 3, "{path} is staged with its line count");
                    assert_eq!(file.num_bytes(), data.len() as u64, "{path}");
                }
                let staged = staged_db
                    .read_from_staged_db("uploaded.csv")?
                    .expect("uploaded.csv is staged");
                match staged.node.file()?.metadata() {
                    Some(GenericMetadata::MetadataTabular(tabular)) => {
                        assert_eq!(tabular.tabular.height, 3, "the header and trailing newline");
                        assert_eq!(tabular.tabular.width, 2);
                    }
                    other => panic!("uploaded.csv is staged as a data frame: {other:?}"),
                }
                drop(staged_db);

                Ok(())
            })
            .await
        }
    }
}
