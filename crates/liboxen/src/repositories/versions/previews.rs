//! Resized copies of image version files and thumbnails of video version files, made on request
//! and cached in the version store beside the file they come from.

#[cfg(feature = "ffmpeg")]
use std::collections::HashMap;
use std::io::Cursor;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
#[cfg(feature = "ffmpeg")]
use std::sync::OnceLock;
#[cfg(feature = "ffmpeg")]
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use image::imageops::FilterType;
use image::metadata::Orientation;
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, Limits};
#[cfg(feature = "ffmpeg")]
use image::{ImageBuffer, Rgb};
use tokio_stream::Stream;
#[cfg(feature = "ffmpeg")]
use video_rs::ffmpeg::Error as FfmpegError;
#[cfg(feature = "ffmpeg")]
use video_rs::{DecoderBuilder, Error as VideoError, Location, Options};

use crate::constants::MAX_RESIZE_DIMENSION;
use crate::error::OxenError;
use crate::model::MerkleHash;
use crate::model::metadata::metadata_image::ImgResize;
use crate::model::metadata::metadata_video::VideoThumbnail;
use crate::storage::version_store::VersionStore;
use crate::tasks;

/// The most memory decoding an image for a resize may allocate: 1 GiB.
const MAX_RESIZE_DECODE_BYTES: u64 = 1024 * 1024 * 1024;

/// How long the URL a video's thumbnail is read through stays valid: 5 minutes.
#[cfg(feature = "ffmpeg")]
const VIDEO_READ_URL_LIFETIME: Duration = Duration::from_secs(5 * 60);

/// The longest FFmpeg waits on one read of a video it reads by URL: 60 seconds.
#[cfg(feature = "ffmpeg")]
const VIDEO_URL_IO_TIMEOUT: Duration = Duration::from_secs(60);

/// The version file `file_hash` resized as `img_resize` asks, with its length and its MIME type.
/// The copy is encoded in the format `file_path`'s extension names, which can differ from the
/// format of the version file's content, so the MIME type returned is the one to send with it.
pub async fn handle_image_resize(
    version_store: Arc<dyn VersionStore>,
    file_hash: MerkleHash,
    file_path: &Path,
    img_resize: ImgResize,
) -> Result<
    (
        Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>,
        u64,
        &'static str,
    ),
    OxenError,
> {
    log::debug!("img_resize {img_resize:?}");
    // Refuse a copy the server cannot write before reading or decoding anything.
    let (derived_filename, output_format) = image_resize_target(file_path, &img_resize)?;

    let (stream, content_length) = resize_cache_image_version_store(
        version_store,
        file_hash,
        &derived_filename,
        output_format,
        img_resize,
    )
    .await?;
    log::debug!("Got the resized image! {derived_filename}");

    Ok((stream, content_length, output_format.to_mime_type()))
}

/// The length of the cached copy of the version file `file_hash` resized as `img_resize` asks, or
/// `None` when no copy is cached yet, with the MIME type [`handle_image_resize`] sends it with.
/// Makes no copy, and refuses what [`handle_image_resize`] refuses before it reads the file.
pub async fn cached_image_resize(
    version_store: &dyn VersionStore,
    file_hash: MerkleHash,
    file_path: &Path,
    img_resize: &ImgResize,
) -> Result<(Option<u64>, &'static str), OxenError> {
    let (derived_filename, output_format) = image_resize_target(file_path, img_resize)?;
    let size = cached_derived_size(version_store, file_hash, &derived_filename).await?;
    Ok((size, output_format.to_mime_type()))
}

/// The name a copy resized as `img_resize` asks is cached under, and the format it is encoded in.
/// Refuses a size out of range, and a path whose extension names no format the server can write.
fn image_resize_target(
    file_path: &Path,
    img_resize: &ImgResize,
) -> Result<(String, ImageFormat), OxenError> {
    check_resize_dimensions(img_resize.width, img_resize.height)?;
    let width = img_resize.width.map(|w| w.to_string()).unwrap_or_default();
    let height = img_resize.height.map(|h| h.to_string()).unwrap_or_default();
    // The extension picks the cached copy's format, so a path with none gets a name no format
    // matches, which refuses the resize.
    let extension = file_path
        .extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or_default();
    let derived_filename = format!("{width}x{height}.{extension}");
    let output_format = ImageFormat::from_path(&derived_filename)?;
    Ok((derived_filename, output_format))
}

/// The length of the file cached as `derived_filename` beside the version file `file_hash`, or
/// `None` when there is none.
async fn cached_derived_size(
    version_store: &dyn VersionStore,
    file_hash: MerkleHash,
    derived_filename: &str,
) -> Result<Option<u64>, OxenError> {
    // Each store reports a derived file it lacks as a missing blob, so one size read answers both
    // whether the file is cached and how long it is.
    match version_store
        .get_version_derived_size(&file_hash.to_string(), derived_filename)
        .await
    {
        Ok(size) => Ok(Some(size)),
        Err(OxenError::VersionStoreBlobMissing { .. }) => Ok(None),
        Err(err) => Err(err),
    }
}

/// Refuses a requested width or height of zero or over [`MAX_RESIZE_DIMENSION`].
fn check_resize_dimensions(width: Option<u32>, height: Option<u32>) -> Result<(), OxenError> {
    for (param, value) in [("width", width), ("height", height)] {
        if let Some(value) = value
            && !(1..=MAX_RESIZE_DIMENSION).contains(&value)
        {
            return Err(OxenError::InvalidResizeDimension { param, value });
        }
    }
    Ok(())
}

/// The most one area-averaging step shrinks each side. `thumbnail_exact` sums each output pixel's
/// block of source pixels in a `u32`, which a block over about 16.8 million pixels at 8 bits, or
/// 65,536 at 16 bits, overflows. A step of at most 16 per side keeps a block to a few hundred.
const MAX_THUMBNAIL_STEP: u32 = 16;

/// The image `image_data` encodes, turned the way its orientation tag says to show it and resized
/// as [`resize_within_source`] does. The width and height are those of the turned image.
fn resize_upright(
    image_data: &[u8],
    width: Option<u32>,
    height: Option<u32>,
) -> Result<DynamicImage, OxenError> {
    let mut limits = Limits::default();
    limits.max_alloc = Some(MAX_RESIZE_DECODE_BYTES);
    let mut reader = ImageReader::new(Cursor::new(image_data)).with_guessed_format()?;
    reader.limits(limits.clone());
    let mut decoder = reader.into_decoder()?;
    // `into_decoder` leaves the decoded image's own buffer out of the limit, unlike `decode`.
    limits.reserve(decoder.total_bytes())?;
    decoder.set_limits(limits)?;
    // An image whose tag cannot be read still gets a copy, as it is stored.
    let orientation = decoder.orientation().unwrap_or(Orientation::NoTransforms);
    let img = DynamicImage::from_decoder(decoder)?;

    let (width, height) = match orientation {
        Orientation::Rotate90
        | Orientation::Rotate270
        | Orientation::Rotate90FlipH
        | Orientation::Rotate270FlipH => (height, width),
        _ => (width, height),
    };
    // A quarter turn copies the image, so it runs on the shrunk one.
    let mut img = resize_within_source(img, width, height);
    img.apply_orientation(orientation);
    Ok(img)
}

/// `img` resized as a request asks, never past its own size. A width and a height give the exact
/// size, and one of them alone gives a square the image is fitted into, keeping its aspect ratio.
fn resize_within_source(
    img: DynamicImage,
    width: Option<u32>,
    height: Option<u32>,
) -> DynamicImage {
    match (width, height) {
        (Some(width), Some(height)) => {
            let (width, height) = (width.min(img.width()), height.min(img.height()));
            shrink_to(img, width, height)
        }
        (Some(side), None) | (None, Some(side)) => fit_within_box(img, side, side),
        (None, None) => img,
    }
}

/// `img` shrunk to fit a `box_width` x `box_height` box, keeping its aspect ratio. A box at or
/// over the image's size returns the image as it is.
fn fit_within_box(img: DynamicImage, box_width: u32, box_height: u32) -> DynamicImage {
    // Rounds as `DynamicImage::thumbnail` does.
    let scale = (f64::from(box_width) / f64::from(img.width()))
        .min(f64::from(box_height) / f64::from(img.height()))
        .min(1.0);
    let fit = |length: u32| ((f64::from(length) * scale).round() as u32).max(1);
    let (width, height) = (fit(img.width()), fit(img.height()));
    shrink_to(img, width, height)
}

/// `img` shrunk to `target_width` x `target_height`, each at most its own side. Besides the
/// shrunk image, it allocates only the steps on the way there, each about 1/256 the size of the
/// image before it, except for a float image, which takes one Lanczos3 resize.
#[allow(clippy::disallowed_methods)] // The steps keep `thumbnail_exact`'s sums from overflowing.
fn shrink_to(mut img: DynamicImage, target_width: u32, target_height: u32) -> DynamicImage {
    if (img.width(), img.height()) == (target_width, target_height) {
        return img;
    }
    if matches!(
        img,
        DynamicImage::ImageRgb32F(_) | DynamicImage::ImageRgba32F(_)
    ) {
        // `thumbnail_exact` rounds each average by adding half the block's pixel count before
        // dividing, which adds 0.5 to every float channel in each step. Lanczos3 keeps float
        // values, and its buffer of the source's width by the target's height in `f32` RGBA is
        // at most 4/3 the size of a float image already decoded.
        return img.resize_exact(target_width, target_height, FilterType::Lanczos3);
    }
    while (img.width(), img.height()) != (target_width, target_height) {
        let step_width = target_width.max(img.width().div_ceil(MAX_THUMBNAIL_STEP));
        let step_height = target_height.max(img.height().div_ceil(MAX_THUMBNAIL_STEP));
        img = img.thumbnail_exact(step_width, step_height);
    }
    img
}

/// The name a video thumbnail of the requested size is cached under. A requested timestamp has no
/// part in it, since every thumbnail is taken from the video's first frame.
#[cfg(feature = "ffmpeg")]
fn video_thumbnail_filename(width: Option<u32>, height: Option<u32>) -> String {
    let extension = "jpg";
    let (width_str, height_str) = match (width, height) {
        (Some(w), Some(h)) => (w.to_string(), h.to_string()),
        (Some(w), None) => (w.to_string(), "auto".to_string()),
        (None, Some(h)) => ("auto".to_string(), h.to_string()),
        (None, None) => ("320".to_string(), "240".to_string()),
    };
    format!("thumbnail_{width_str}x{height_str}.{extension}")
}

async fn resize_cache_image_version_store(
    version_store: Arc<dyn VersionStore>,
    img_hash: MerkleHash,
    derived_filename: &str,
    output_format: ImageFormat,
    resize: ImgResize,
) -> Result<
    (
        Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>,
        u64,
    ),
    OxenError,
> {
    let img_hash_str = img_hash.to_string();
    if let Some(content_length) =
        cached_derived_size(version_store.as_ref(), img_hash, derived_filename).await?
    {
        log::debug!("In the resize cache! {derived_filename}");
        let stream = version_store
            .get_version_derived_stream(&img_hash_str, derived_filename)
            .await?;
        return Ok((stream.boxed(), content_length));
    }

    log::debug!("create resized image {derived_filename} from hash {img_hash}");
    let image_data = version_store.get_version(&img_hash_str).await?;

    let buf = tasks::spawn_blocking(move || -> Result<Vec<u8>, OxenError> {
        let mut buf = Vec::new();
        resize_upright(&image_data, resize.width, resize.height)?
            .write_to(&mut Cursor::new(&mut buf), output_format)?;
        Ok(buf)
    })
    .await??;
    // Pre-`Bytes::from` once so we can share the same allocation between the version-store write
    // and the streamed response without copying. `Bytes::clone` is an atomic refcount bump.
    let bytes = Bytes::from(buf);
    let content_length = bytes.len() as u64;
    version_store
        .store_version_derived(&img_hash_str, derived_filename, bytes.clone())
        .await?;

    let stream: Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>> =
        futures::stream::once(async move { Ok(bytes) }).boxed();

    Ok((stream, content_length))
}

/// Initialize the FFmpeg/libav globals once per process for video decoding.
#[cfg(feature = "ffmpeg")]
fn ensure_video_decoding_initialized() -> Result<(), OxenError> {
    static INIT: OnceLock<Result<(), String>> = OnceLock::new();
    INIT.get_or_init(|| video_rs::init().map_err(|e| e.to_string()))
        .clone()
        .map_err(|e| OxenError::internal_error(format!("Failed to initialize video decoding: {e}")))
}

/// Why a video's thumbnail was not made.
#[cfg(feature = "ffmpeg")]
enum ThumbnailFailure {
    /// FFmpeg could not open the video's source (unreachable, refused, or stalled), which says
    /// nothing about the video itself.
    SourceUnreadable(OxenError),
    /// The video was read and could not be thumbnailed.
    Video(OxenError),
}

#[cfg(feature = "ffmpeg")]
impl From<ThumbnailFailure> for OxenError {
    fn from(failure: ThumbnailFailure) -> Self {
        match failure {
            ThumbnailFailure::SourceUnreadable(err) | ThumbnailFailure::Video(err) => err,
        }
    }
}

#[cfg(feature = "ffmpeg")]
impl From<OxenError> for ThumbnailFailure {
    fn from(err: OxenError) -> Self {
        ThumbnailFailure::Video(err)
    }
}

/// A JPEG of the video's first frame at `source`, fit within `width` by `height`.
/// `thumbnail.timestamp` is not yet honored.
#[cfg(feature = "ffmpeg")]
fn video_thumbnail_jpeg(
    source: Location,
    width: u32,
    height: u32,
) -> Result<Vec<u8>, ThumbnailFailure> {
    ensure_video_decoding_initialized()?;

    // Over HTTP, FFmpeg verifies the server's certificate and gives up on a read that stalls.
    let options = Options::from(HashMap::from([
        ("tls_verify".to_string(), "1".to_string()),
        (
            "rw_timeout".to_string(),
            VIDEO_URL_IO_TIMEOUT.as_micros().to_string(),
        ),
    ]));
    let mut decoder = DecoderBuilder::new(source)
        .with_options(&options)
        .build()
        .map_err(|e| {
            let err =
                OxenError::internal_error(format!("Failed to open video for thumbnailing: {e}"));
            match e {
                // FFmpeg read the source and found no video it can decode.
                VideoError::BackendError(
                    FfmpegError::InvalidData
                    | FfmpegError::StreamNotFound
                    | FfmpegError::DecoderNotFound,
                ) => ThumbnailFailure::Video(err),
                VideoError::BackendError(_) => ThumbnailFailure::SourceUnreadable(err),
                _ => ThumbnailFailure::Video(err),
            }
        })?;

    let (frame_width, frame_height) = decoder.size();
    let (_timestamp, frame) = decoder
        .decode()
        .map_err(|e| OxenError::internal_error(format!("Failed to decode video frame: {e}")))?;

    // video-rs hands back an RGB frame as a contiguous (height, width, 3) ndarray.
    let pixels = frame
        .as_slice()
        .ok_or_else(|| OxenError::internal_error("Decoded video frame was not contiguous"))?;
    let img: ImageBuffer<Rgb<u8>, Vec<u8>> =
        ImageBuffer::from_raw(frame_width, frame_height, pixels.to_vec()).ok_or_else(|| {
            OxenError::internal_error("Failed to build image buffer from video frame")
        })?;

    let thumb = fit_within_box(DynamicImage::ImageRgb8(img), width, height);

    let mut buf = Vec::new();
    thumb
        .write_to(&mut Cursor::new(&mut buf), image::ImageFormat::Jpeg)
        .map_err(|e| OxenError::internal_error(format!("Failed to encode thumbnail: {e}")))?;
    Ok(buf)
}

/// Generate a video's JPEG thumbnail with video-rs (FFmpeg) and store it in the version store,
/// unless it is cached already. Returns the thumbnail's length.
#[cfg(feature = "ffmpeg")]
async fn generate_video_thumbnail_version_store(
    version_store: Arc<dyn VersionStore>,
    video_hash: MerkleHash,
    derived_filename: &str,
    thumbnail: VideoThumbnail,
    dir: &Path,
) -> Result<u64, OxenError> {
    log::debug!(
        "generate thumbnail derived_filename {derived_filename} from video hash {video_hash}"
    );
    if let Some(size) =
        cached_derived_size(version_store.as_ref(), video_hash, derived_filename).await?
    {
        return Ok(size);
    }
    let hash_str = video_hash.to_string();

    // The thumbnail fits inside this box, keeping the frame's aspect ratio.
    let (output_width, output_height) = match (thumbnail.width, thumbnail.height) {
        (Some(w), Some(h)) => (w, h),
        (Some(w), None) => (w, w), // Use width for both if only width specified
        (None, Some(h)) => (h, h), // Use height for both if only height specified
        (None, None) => (320, 240),
    };

    let thumbnail_from = |source| {
        tasks::spawn_blocking(move || video_thumbnail_jpeg(source, output_width, output_height))
    };

    // A store that hands out a URL lets FFmpeg read only the byte ranges the first frame needs.
    let from_url = match version_store
        .read_url(video_hash, VIDEO_READ_URL_LIFETIME)
        .await?
    {
        Some(url) => match thumbnail_from(Location::Network(url)).await? {
            Ok(buf) => Some(buf),
            Err(ThumbnailFailure::SourceUnreadable(err)) => {
                tracing::warn!(
                    oxen.file_hash = %video_hash,
                    exception.message = %err,
                    "FFmpeg could not open a video by URL, so the whole video file is read instead"
                );
                None
            }
            Err(ThumbnailFailure::Video(err)) => return Err(err),
        },
        None => None,
    };

    let buf = match from_url {
        Some(buf) => buf,
        None => {
            // The guard `version_file` is held on the async side (its drop runs after the blocking
            // generation below) so a materialized S3 temp outlives the read; the closure takes a
            // plain path copy.
            let version_file = version_store.materialize(&hash_str, dir).await?;
            thumbnail_from(Location::File(version_file.to_pathbuf())).await??
        }
    };

    // Save the thumbnail image
    let size = buf.len() as u64;
    version_store
        .store_version_derived(&hash_str, derived_filename, buf.into())
        .await?;

    log::debug!("saved thumbnail {derived_filename}");
    Ok(size)
}

/// Handle video thumbnail generation: generate thumbnail if needed and return a stream, with the
/// thumbnail's length. Only enabled if the 'ffmpeg' feature is enabled.
#[allow(unused_variables)]
pub async fn handle_video_thumbnail(
    version_store: Arc<dyn VersionStore>,
    file_hash: MerkleHash,
    video_thumbnail: VideoThumbnail,
    dir: &Path,
) -> Result<
    (
        Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>,
        u64,
    ),
    OxenError,
> {
    check_resize_dimensions(video_thumbnail.width, video_thumbnail.height)?;

    #[cfg(not(feature = "ffmpeg"))]
    {
        let _ = (version_store, file_hash, video_thumbnail, dir);
        Err(OxenError::ThumbnailingNotEnabled)
    }

    #[cfg(feature = "ffmpeg")]
    {
        log::debug!("video_thumbnail {video_thumbnail:?}");
        let derived_filename =
            video_thumbnail_filename(video_thumbnail.width, video_thumbnail.height);

        let size = generate_video_thumbnail_version_store(
            version_store.clone(),
            file_hash,
            &derived_filename,
            video_thumbnail,
            dir,
        )
        .await?;

        log::debug!("In the thumbnail cache! {derived_filename}");
        let stream = version_store
            .get_version_derived_stream(&file_hash.to_string(), &derived_filename)
            .await?;
        Ok((stream.boxed(), size))
    }
}

/// The length of the cached thumbnail of the video version file `file_hash` that
/// `video_thumbnail` asks for, or `None` when none is cached yet. Makes no thumbnail, and refuses
/// what [`handle_video_thumbnail`] refuses before it reads the video.
pub async fn cached_video_thumbnail(
    version_store: &dyn VersionStore,
    file_hash: MerkleHash,
    video_thumbnail: &VideoThumbnail,
) -> Result<Option<u64>, OxenError> {
    check_resize_dimensions(video_thumbnail.width, video_thumbnail.height)?;

    #[cfg(not(feature = "ffmpeg"))]
    {
        let _ = (version_store, file_hash);
        Err(OxenError::ThumbnailingNotEnabled)
    }

    #[cfg(feature = "ffmpeg")]
    {
        let derived_filename =
            video_thumbnail_filename(video_thumbnail.width, video_thumbnail.height);
        cached_derived_size(version_store, file_hash, &derived_filename).await
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_resize_within_source_never_scales_past_the_source() {
        let resized = |width, height| {
            let img =
                super::resize_within_source(image::DynamicImage::new_rgb8(4, 2), width, height);
            (img.width(), img.height())
        };
        assert_eq!(resized(Some(2), Some(1)), (2, 1));
        assert_eq!(
            resized(Some(8), Some(1)),
            (4, 1),
            "each side stops at the source's"
        );
        assert_eq!(resized(Some(8), Some(8)), (4, 2));
        assert_eq!(
            resized(None, Some(2)),
            (2, 1),
            "one side gives a square the image fits in, keeping its aspect ratio"
        );
        assert_eq!(resized(Some(512), None), (4, 2));
        let boxed = super::fit_within_box(image::DynamicImage::new_rgb8(4, 2), 4, 1);
        assert_eq!(
            (boxed.width(), boxed.height()),
            (2, 1),
            "a box that is not square fits the image's tighter side"
        );
    }

    #[test]
    fn test_resize_upright_turns_a_tagged_photo() {
        // Stored 32 x 16, white on the left half and black on the right.
        let stored =
            image::DynamicImage::ImageLuma8(image::ImageBuffer::from_fn(32, 16, |x, _| {
                image::Luma([if x < 16 { 255 } else { 0 }])
            }));
        for (tag, width, height, size, starts_white) in [
            (1, Some(16), Some(8), (16, 8), true),
            (3, Some(16), Some(8), (16, 8), false),
            (5, Some(8), Some(16), (8, 16), true),
            (6, Some(8), Some(16), (8, 16), true),
            (6, Some(8), None, (4, 8), true),
            (7, Some(8), Some(16), (8, 16), false),
            (8, Some(8), Some(16), (8, 16), false),
        ] {
            // A little endian TIFF header, then one entry: tag 0x0112 as a single 16 bit value.
            let exif = [
                b'I', b'I', 42, 0, 8, 0, 0, 0, 1, 0, 0x12, 0x01, 3, 0, 1, 0, 0, 0, tag, 0, 0, 0, 0,
                0, 0, 0,
            ];
            let mut jpeg = Vec::new();
            let mut encoder = image::codecs::jpeg::JpegEncoder::new(&mut jpeg);
            image::ImageEncoder::set_exif_metadata(&mut encoder, exif.to_vec())
                .expect("a JPEG should take an orientation tag");
            stored
                .write_with_encoder(encoder)
                .expect("the tagged photo should encode");

            let upright = super::resize_upright(&jpeg, width, height)
                .expect("the tagged photo should resize")
                .into_luma8();
            assert_eq!(upright.dimensions(), size, "tag {tag}");
            assert_eq!(
                upright.get_pixel(0, 0).0[0] > 127,
                starts_white,
                "the top left corner under tag {tag}"
            );
        }
    }

    #[test]
    fn test_resize_within_source_averages_large_downscales_without_overflow() {
        // Shrinking 512 x 256 to 1 x 1 in one step sums 131,072 pixels of 65,535 each, which
        // overflows a `u32`. One side alone goes through `fit_within_box`, as video thumbnails do.
        let white = || {
            image::DynamicImage::ImageLuma16(image::ImageBuffer::from_pixel(
                512,
                256,
                image::Luma([u16::MAX]),
            ))
        };
        for (width, height) in [(Some(1), Some(1)), (Some(1), None)] {
            let resized = super::resize_within_source(white(), width, height).into_luma16();
            assert_eq!(resized.dimensions(), (1, 1));
            assert!(
                resized.pixels().all(|pixel| pixel.0 == [u16::MAX]),
                "{width:?} x {height:?} gave {:?}",
                resized.as_raw()
            );
        }
    }

    #[test]
    fn test_resize_within_source_keeps_float_values() {
        let constant = || {
            image::DynamicImage::ImageRgb32F(image::ImageBuffer::from_pixel(
                512,
                256,
                image::Rgb([0.0, 0.25, 1.0]),
            ))
        };
        for (width, height) in [(Some(2), Some(1)), (Some(2), None)] {
            let resized = super::resize_within_source(constant(), width, height).into_rgb32f();
            assert_eq!(resized.dimensions(), (2, 1));
            for pixel in resized.pixels() {
                for (got, want) in pixel.0.iter().zip([0.0, 0.25, 1.0]) {
                    assert!(
                        (got - want).abs() < 1e-4,
                        "{width:?} x {height:?} gave {:?}",
                        resized.as_raw()
                    );
                }
            }
        }
    }

    #[cfg(feature = "ffmpeg")]
    #[tokio::test]
    async fn test_video_thumbnail_on_s3_reads_the_video_by_url() {
        use std::sync::Arc;

        use bytes::Bytes;
        use futures::StreamExt;

        use crate::model::metadata::metadata_video::VideoThumbnail;
        use crate::storage::s3::tests::setup;
        use crate::storage::version_store::VersionStore;
        use crate::test;
        use crate::util::hasher;

        let (store, _bucket_dir, _server) = setup().await;
        let video = Bytes::from(
            std::fs::read(test::test_video_file_with_name("basketball.mp4"))
                .expect("the test video should be readable"),
        );
        let hash = hasher::hash_buffer(&video);
        store
            .store_version(&hash, video)
            .await
            .expect("the S3 store should take the video");

        // Reading the whole video needs a directory for its local copy, and this one cannot exist.
        let file = tempfile::NamedTempFile::new().expect("a temp file should be creatable");
        std::fs::write(file.path(), "this file holds text, not a video")
            .expect("the temp file should be writable");
        let no_dir = file.path().join("copies");
        let thumbnail = VideoThumbnail {
            width: Some(64),
            height: Some(64),
            timestamp: None,
            thumbnail: Some(true),
        };
        let hash = hash.parse().expect("the content hash should parse");
        let store: Arc<dyn VersionStore> = Arc::new(store);
        // Asking for the cached thumbnail's length makes no thumbnail.
        let cached = super::cached_video_thumbnail(store.as_ref(), hash, &thumbnail)
            .await
            .expect("the cache lookup should succeed");
        assert_eq!(cached, None, "no thumbnail is cached before one is made");
        let (mut stream, size) =
            super::handle_video_thumbnail(Arc::clone(&store), hash, thumbnail, &no_dir)
                .await
                .expect("the thumbnail should be made from the video's URL alone");
        let mut jpeg = Vec::new();
        while let Some(chunk) = stream.next().await {
            jpeg.extend_from_slice(&chunk.expect("the stored thumbnail should stream"));
        }
        assert_eq!(
            size,
            jpeg.len() as u64,
            "the length returned is the thumbnail's"
        );
        let thumbnail = VideoThumbnail {
            width: Some(64),
            height: Some(64),
            timestamp: None,
            thumbnail: Some(true),
        };
        let cached = super::cached_video_thumbnail(store.as_ref(), hash, &thumbnail)
            .await
            .expect("the cache lookup should succeed");
        assert_eq!(
            cached,
            Some(size),
            "the made thumbnail is cached with its length"
        );
        let decoded = image::load_from_memory_with_format(&jpeg, image::ImageFormat::Jpeg)
            .expect("the thumbnail should be a JPEG");
        assert!(
            decoded.width() <= 64 && decoded.height() <= 64,
            "the thumbnail fits the box it was asked for, not {}x{}",
            decoded.width(),
            decoded.height()
        );

        // Only a source FFmpeg cannot open sends the thumbnail to the whole-file fallback.
        let refused = "http://127.0.0.1:1/video"
            .parse()
            .expect("the URL should parse");
        assert!(
            matches!(
                super::video_thumbnail_jpeg(video_rs::Location::Network(refused), 64, 64),
                Err(super::ThumbnailFailure::SourceUnreadable(_))
            ),
            "a refused connection says nothing about the video"
        );
        assert!(
            matches!(
                super::video_thumbnail_jpeg(video_rs::Location::File(file.path().into()), 64, 64),
                Err(super::ThumbnailFailure::Video(_))
            ),
            "a source FFmpeg reads and finds no video in fails without the fallback"
        );
    }
}
