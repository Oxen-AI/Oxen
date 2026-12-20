//! Helper functions to get metadata from the video files.
//!

use crate::{error::OxenError, model::metadata::MetadataVideo};

use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::time::Duration;

/// Detects the video metadata of the MP4 or QuickTime file `data` reads: the movie's duration, and
/// the size of its video track with the lowest ID.
pub fn get_metadata(mut data: impl Read + Seek) -> Result<MetadataVideo, OxenError> {
    let size = data.seek(SeekFrom::End(0))?;
    let moov = find_box(&mut data, &(0..size), b"moov")?;

    let mvhd = find_box(&mut data, &moov.body, b"mvhd")?;
    let mvhd = read_start(&mut data, &mvhd, 32)?;
    let mut fields = mvhd.as_slice();
    let [version, ..] = take::<4>(&mut fields)?;
    // Creation and modification times come before the timescale, 64 bits each in version 1
    let (timescale, duration) = if version == 1 {
        take::<16>(&mut fields)?;
        let timescale = u32::from_be_bytes(take(&mut fields)?);
        (timescale, u64::from_be_bytes(take(&mut fields)?))
    } else {
        take::<8>(&mut fields)?;
        let timescale = u32::from_be_bytes(take(&mut fields)?);
        (timescale, u32::from_be_bytes(take(&mut fields)?).into())
    };
    let millis = (duration.checked_mul(1000))
        .and_then(|duration| duration.checked_div(u64::from(timescale)))
        .ok_or_else(|| OxenError::internal_error("Could not get video duration"))?;
    let duration = Duration::from_millis(millis).as_secs_f64();

    let mut video = None;
    let mut at = moov.body.start;
    while let Some(child) = box_at(&mut data, at, moov.body.end)? {
        at = child.body.end;
        if child.kind == *b"trak"
            && let Some((id, width, height)) = video_track(&mut data, &child)?
            && video.is_none_or(|(lowest, _, _)| id < lowest)
        {
            video = Some((id, width, height));
        }
    }
    let (_, width, height) =
        video.ok_or_else(|| OxenError::internal_error("Could not get video track"))?;
    Ok(MetadataVideo::new(
        duration,
        width as usize,
        height as usize,
    ))
}

/// The ID, width, and height of `trak` when it is a video track, passing over timecode and other
/// tracks. An H.264 track's size comes from its sample description, and any other's from its track
/// header. The two disagree for anamorphic video, and earlier releases recorded sizes this way, so
/// changing either source changes the metadata recorded for the same file.
fn video_track(
    data: &mut (impl Read + Seek),
    trak: &Mp4Box,
) -> Result<Option<(u32, u32, u32)>, OxenError> {
    let mdia = find_box(data, &trak.body, b"mdia")?;
    let hdlr = find_box(data, &mdia.body, b"hdlr")?;
    let hdlr = read_start(data, &hdlr, 12)?;
    let mut fields = hdlr.as_slice();
    // Version, flags, and a field QuickTime names the component type
    take::<8>(&mut fields)?;
    if take::<4>(&mut fields)? != *b"vide" {
        return Ok(None);
    }

    let tkhd = find_box(data, &trak.body, b"tkhd")?;
    let tkhd = read_start(data, &tkhd, 96)?;
    let mut fields = tkhd.as_slice();
    let [version, ..] = take::<4>(&mut fields)?;
    // Creation and modification times come before the ID, and a reserved field and the duration
    // after it. All but the reserved field are 64 bits in version 1.
    let id = if version == 1 {
        take::<16>(&mut fields)?;
        let id = u32::from_be_bytes(take(&mut fields)?);
        take::<12>(&mut fields)?;
        id
    } else {
        take::<8>(&mut fields)?;
        let id = u32::from_be_bytes(take(&mut fields)?);
        take::<8>(&mut fields)?;
        id
    };
    // Reserved fields, layer, alternate group, volume, and the display matrix
    take::<52>(&mut fields)?;
    // In 16.16 fixed point
    let width = u32::from_be_bytes(take(&mut fields)?) >> 16;
    let height = u32::from_be_bytes(take(&mut fields)?) >> 16;

    let minf = find_box(data, &mdia.body, b"minf")?;
    let stbl = find_box(data, &minf.body, b"stbl")?;
    let stsd = find_box(data, &stbl.body, b"stsd")?;
    // Version, flags, and the entry count come before the first entry
    let entry = box_at(data, stsd.body.start + 8, stsd.body.end)?
        .ok_or_else(|| OxenError::internal_error("Could not find a sample description"))?;
    if entry.kind != *b"avc1" {
        return Ok(Some((id, width, height)));
    }
    let avc1 = read_start(data, &entry, 28)?;
    let mut fields = avc1.as_slice();
    // Reserved fields, data reference index, and predefined fields
    take::<24>(&mut fields)?;
    let width = u16::from_be_bytes(take(&mut fields)?);
    let height = u16::from_be_bytes(take(&mut fields)?);
    Ok(Some((id, width.into(), height.into())))
}

/// A box's type, and where the bytes after its header lie in the file.
struct Mp4Box {
    kind: [u8; 4],
    body: Range<u64>,
}

/// The first box of type `kind` among the boxes laid end to end in `within`.
fn find_box(
    data: &mut (impl Read + Seek),
    within: &Range<u64>,
    kind: &[u8; 4],
) -> Result<Mp4Box, OxenError> {
    let mut at = within.start;
    while let Some(next) = box_at(data, at, within.end)? {
        if next.kind == *kind {
            return Ok(next);
        }
        at = next.body.end;
    }
    Err(OxenError::internal_error(format!(
        "Could not find a {} box",
        String::from_utf8_lossy(kind)
    )))
}

/// The box starting at byte `at` of a run of boxes ending at byte `end`, or `None` when fewer bytes
/// are left than a box header takes, as after the 4-byte zero QuickTime lets a list of user data end
/// with.
fn box_at(data: &mut (impl Read + Seek), at: u64, end: u64) -> Result<Option<Mp4Box>, OxenError> {
    if end.saturating_sub(at) < 8 {
        return Ok(None);
    }
    data.seek(SeekFrom::Start(at))?;
    let mut header = [0; 8];
    data.read_exact(&mut header)?;
    let mut fields = header.as_slice();
    let size = u32::from_be_bytes(take(&mut fields)?);
    let kind = take::<4>(&mut fields)?;
    let (header_size, size) = match size {
        // The size is the 64 bits after the type
        1 => {
            let mut size = [0; 8];
            data.read_exact(&mut size)?;
            (16, u64::from_be_bytes(size))
        }
        // The box fills the rest of the run
        0 => (8, end - at),
        size => (8, u64::from(size)),
    };
    // Every box ends past its header, so each step moves forward and every input finishes.
    if size < header_size || size > end - at {
        return Err(OxenError::internal_error(format!(
            "The {} box at byte {at} has a size of {size}, which does not fit",
            String::from_utf8_lossy(&kind)
        )));
    }
    Ok(Some(Mp4Box {
        kind,
        body: at + header_size..at + size,
    }))
}

/// Up to the first `len` bytes of `mp4_box`'s body.
fn read_start(
    data: &mut (impl Read + Seek),
    mp4_box: &Mp4Box,
    len: u64,
) -> Result<Vec<u8>, OxenError> {
    data.seek(SeekFrom::Start(mp4_box.body.start))?;
    let mut bytes = Vec::new();
    (data.take(len.min(mp4_box.body.end - mp4_box.body.start))).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// The next `N` bytes of `fields`, which then start after them.
fn take<const N: usize>(fields: &mut &[u8]) -> Result<[u8; N], OxenError> {
    let (taken, rest) = (fields.split_first_chunk())
        .ok_or_else(|| OxenError::internal_error("A video box ends before its fields do"))?;
    *fields = rest;
    Ok(*taken)
}

#[cfg(test)]
mod tests {
    use crate::model::EntryDataType;
    use crate::model::metadata::MetadataVideo;
    use crate::model::metadata::generic_metadata::GenericMetadata;
    use crate::repositories;
    use crate::test;

    use approx::assert_relative_eq;
    use std::io::Cursor;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn test_get_metadata_video_mp4() {
        let file = test::test_video_file_with_name("basketball.mp4");
        let metadata = repositories::metadata::get(file).unwrap();
        println!("metadata: {metadata:?}");

        assert_eq!(metadata.size, 23599);
        assert_eq!(metadata.data_type, EntryDataType::Video);
        assert_eq!(metadata.mime_type, "video/mp4");

        let metadata: MetadataVideo = match metadata.metadata.unwrap() {
            GenericMetadata::MetadataVideo(metadata) => metadata,
            _ => panic!("Wrong metadata type"),
        };

        assert_eq!(metadata.video.width, 128);
        assert_eq!(metadata.video.height, 176);
        assert_relative_eq!(metadata.video.num_seconds, 1.6);

        // A video with timecode tracks, a type the MP4 reader does not recognize, gets the metadata
        // of its first video track: track 1 is 32x24 and track 2 is 16x16.
        let file = test::test_video_file_with_name("two_videos_timecode.mp4");
        let metadata = repositories::metadata::get(file)
            .expect("two_videos_timecode.mp4 is readable and has a recognized video type");
        let Some(GenericMetadata::MetadataVideo(metadata)) = metadata.metadata else {
            panic!(
                "two_videos_timecode.mp4 has video metadata, not {:?}",
                metadata.metadata
            );
        };
        assert_eq!((metadata.video.width, metadata.video.height), (32, 24));
        assert_relative_eq!(metadata.video.num_seconds, 1.0);

        // A video whose movie header has a timescale of 0 fails to give metadata rather than
        // panicking. In a version 0 header the timescale follows the version and flags and two
        // 4-byte timestamps.
        let mut bytes = std::fs::read(test::test_video_file_with_name("basketball.mp4"))
            .expect("basketball.mp4 is readable");
        let mvhd = (bytes.windows(4))
            .position(|fourcc| fourcc == b"mvhd")
            .expect("basketball.mp4 has a movie header");
        assert_eq!(
            bytes[mvhd + 4],
            0,
            "basketball.mp4's movie header is version 0"
        );
        bytes[mvhd + 16..mvhd + 20].fill(0);
        assert!(super::get_metadata(Cursor::new(bytes)).is_err());

        // An H.264 video's size comes from its sample description, and any other codec's from its
        // track header. A copy whose track header says 200 wide keeps the H.264 width of 128 until
        // its sample description names another codec. A version 0 track header's width, in 16.16
        // fixed point, follows 76 bytes of other fields.
        let mut bytes = std::fs::read(test::test_video_file_with_name("basketball.mp4"))
            .expect("basketball.mp4 is readable");
        let tkhd = (bytes.windows(4))
            .position(|fourcc| fourcc == b"tkhd")
            .expect("basketball.mp4 has a track header");
        assert_eq!(
            bytes[tkhd + 4],
            0,
            "basketball.mp4's track header is version 0"
        );
        bytes[tkhd + 80..tkhd + 84].copy_from_slice(&(200u32 << 16).to_be_bytes());
        let metadata = super::get_metadata(Cursor::new(bytes.clone()))
            .expect("the copy with a wider track header has video metadata");
        assert_eq!(
            metadata.video.width, 128,
            "the H.264 sample description's width"
        );
        let stsd = (bytes.windows(4))
            .position(|fourcc| fourcc == b"stsd")
            .expect("basketball.mp4 has a sample description");
        assert_eq!(
            &bytes[stsd + 16..stsd + 20],
            b"avc1",
            "basketball.mp4 is H.264"
        );
        bytes[stsd + 16..stsd + 20].copy_from_slice(b"hvc1");
        let metadata = super::get_metadata(Cursor::new(bytes))
            .expect("the copy described as HEVC has video metadata");
        assert_eq!(metadata.video.width, 200, "the track header's width");

        // A sample description entry can give its size in the 64 bits after its type, which
        // pushes its dimensions back by 8 bytes. Every box holding the entry grows by those 8.
        let mut bytes = std::fs::read(test::test_video_file_with_name("basketball.mp4"))
            .expect("basketball.mp4 is readable");
        let moov = (bytes.windows(4))
            .position(|fourcc| fourcc == b"moov")
            .expect("basketball.mp4 has a movie box")
            - 4;
        let box_start = |bytes: &[u8], kind: &[u8]| {
            moov + (bytes[moov..].windows(4))
                .position(|fourcc| fourcc == kind)
                .expect("basketball.mp4's movie box holds the box")
                - 4
        };
        for kind in [b"moov", b"trak", b"mdia", b"minf", b"stbl", b"stsd"] {
            let at = box_start(&bytes, kind);
            let size = u32::from_be_bytes(bytes[at..at + 4].try_into().expect("4 bytes"));
            bytes[at..at + 4].copy_from_slice(&(size + 8).to_be_bytes());
        }
        let entry = box_start(&bytes, b"stsd") + 16;
        let entry_size = u32::from_be_bytes(bytes[entry..entry + 4].try_into().expect("4 bytes"));
        bytes[entry..entry + 4].copy_from_slice(&1u32.to_be_bytes());
        bytes.splice(
            entry + 8..entry + 8,
            u64::from(entry_size + 8).to_be_bytes(),
        );
        let metadata = super::get_metadata(Cursor::new(bytes))
            .expect("the copy with a 64-bit entry size has video metadata");
        assert_eq!(
            (metadata.video.width, metadata.video.height),
            (128, 176),
            "the H.264 sample description's size"
        );
    }

    #[test]
    fn test_get_metadata_video_mov() {
        let file = test::test_video_file_with_name("dog_skatez.mov");
        let expected_size = std::fs::metadata(&file).unwrap().len();
        let metadata = repositories::metadata::get(&file).unwrap();
        println!("metadata: {metadata:?}");

        assert_eq!(metadata.size, expected_size);
        assert_eq!(metadata.data_type, EntryDataType::Video);
        assert_eq!(metadata.mime_type, "video/quicktime");

        let metadata: MetadataVideo = match metadata.metadata.unwrap() {
            GenericMetadata::MetadataVideo(metadata) => metadata,
            _ => panic!("Wrong metadata type"),
        };

        assert_eq!(metadata.video.width, 64);
        assert_eq!(metadata.video.height, 64);
        assert_relative_eq!(metadata.video.num_seconds, 1.0);

        // QuickTime lets a list of user data end in a 4-byte zero, and a reader that takes that
        // zero for a box's size reads the same zero forever. A copy whose movie box opens with
        // such a list keeps its metadata, and zeroing any 4 bytes of the movie box still gives an
        // answer.
        let bytes = std::fs::read(&file).expect("dog_skatez.mov is readable");
        let moov = (bytes.windows(4))
            .position(|fourcc| fourcc == b"moov")
            .expect("dog_skatez.mov has a movie box")
            - 4;
        let moov_size = u32::from_be_bytes(bytes[moov..moov + 4].try_into().expect("4 bytes"));
        let mut terminated = bytes.clone();
        terminated.splice(moov + 8..moov + 8, *b"\0\0\0\x0cudta\0\0\0\0");
        terminated[moov..moov + 4].copy_from_slice(&(moov_size + 12).to_be_bytes());
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || {
            let terminated = super::get_metadata(Cursor::new(terminated));
            for at in moov + 8..moov + moov_size as usize - 4 {
                let mut zeroed = bytes.clone();
                zeroed[at..at + 4].fill(0);
                let _ = super::get_metadata(Cursor::new(zeroed));
            }
            sender.send(terminated)
        });
        let terminated = (receiver.recv_timeout(Duration::from_secs(10)))
            .expect("every copy is read within 10 seconds")
            .expect("the copy with a terminated user data list has video metadata");
        assert_eq!((terminated.video.width, terminated.video.height), (64, 64));
        assert_relative_eq!(terminated.video.num_seconds, 1.0);
    }
}
