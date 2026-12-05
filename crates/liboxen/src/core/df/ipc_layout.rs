//! The layout of an Arrow IPC file, checked against the file's own bytes before polars reads it.

use std::collections::{HashMap, VecDeque};
use std::io::{BufReader, Read, Seek, SeekFrom};

use polars::prelude::IdxSize;
use polars_arrow::datatypes::{
    ArrowDataType, Field, IntegerType, PhysicalType, PrimitiveType, UnionMode,
};
use polars_arrow::io::ipc::IpcField;
use polars_arrow::io::ipc::format::ipc::planus::ReadAsRoot;
use polars_arrow::io::ipc::format::ipc::{Block, MessageHeaderRef, MessageRef, RecordBatchRef};
use polars_arrow::io::ipc::read::read_file_metadata;
use serde::Deserialize;

use crate::error::OxenError;

/// The bytes a compressed Arrow file's buffers may decompress to for each byte it holds, past
/// `MIN_DECOMPRESSED_LIMIT`.
const DECOMPRESSED_BYTES_PER_FILE_BYTE: u64 = 32;

/// The bytes any compressed Arrow file's buffers may decompress to, 1 GiB.
const MIN_DECOMPRESSED_LIMIT: u64 = 1 << 30;

/// The footer key polars keeps each record batch's cumulative row count under, which its reader
/// trusts over the record batches' own lengths.
const POLARS_IPC_METADATA_KEY: &str = "__POLARS_IPC_METADATA";

/// The marker an IPC message's length may follow.
const CONTINUATION_MARKER: [u8; 4] = [0xff; 4];

/// The rows the Arrow IPC file `reader` holds. Fails with `OxenError::MalformedArrowFile` when a
/// record batch lies outside the file or a buffer outside its batch's body, a length is negative,
/// a column runs past its batch, the rows pass polars' limit or disagree with polars' row counts,
/// a compressed buffer a read decompresses is empty, a compressed offsets buffer decompresses to
/// less than one offset, a compressed buffer of values aligned to 16 bytes is stored as is, or the
/// compressed buffers decompress to more than 32 times the file's size and more than 1 GiB.
pub(super) fn rows(reader: impl Read + Seek) -> Result<usize, OxenError> {
    let mut reader = BufReader::new(reader);
    let file_len = reader.seek(SeekFrom::End(0))?;
    check_footer_len(&mut reader, file_len)?;
    let metadata = read_file_metadata(&mut reader)?;

    let mut dictionaries = HashMap::new();
    for (field, ipc_field) in metadata
        .schema
        .iter_values()
        .zip(&metadata.ipc_schema.fields)
    {
        dictionary_types(field, ipc_field, &mut dictionaries);
    }

    let mut decompressed = 0u64;
    for block in metadata.dictionaries.iter().flatten() {
        let (message, body) = read_message(&mut reader, block, file_len)?;
        let message = parse(&message)?;
        let MessageHeaderRef::DictionaryBatch(dictionary) = header(&message)? else {
            return Err(malformed("a dictionary block holds no dictionary batch"));
        };
        let id = dictionary.id().map_err(flatbuffer)?;
        let dtype = dictionaries
            .get(&id)
            .ok_or_else(|| malformed("a dictionary batch matches no dictionary in the schema"))?;
        let batch = dictionary
            .data()
            .map_err(flatbuffer)?
            .ok_or_else(|| malformed("a dictionary batch holds no record batch"))?;
        let mut columns = Columns::new(&mut reader, batch, body)?;
        columns.column(dtype)?;
        decompressed = decompressed.saturating_add(columns.decompressed);
    }

    let mut rows = 0u64;
    let mut cum_rows = Vec::with_capacity(metadata.blocks.len());
    for block in &metadata.blocks {
        let (message, body) = read_message(&mut reader, block, file_len)?;
        let message = parse(&message)?;
        let MessageHeaderRef::RecordBatch(batch) = header(&message)? else {
            return Err(malformed("a record batch block holds no record batch"));
        };
        let batch_rows = non_negative(batch.length().map_err(flatbuffer)?, "record batch length")?;
        rows = rows.saturating_add(batch_rows);
        cum_rows.push(rows);
        let mut columns = Columns::new(&mut reader, batch, body)?;
        for field in metadata.schema.iter_values() {
            if columns.column(&field.dtype)? > batch_rows {
                return Err(malformed("a column runs past its record batch"));
            }
        }
        decompressed = decompressed.saturating_add(columns.decompressed);
    }

    if rows > IdxSize::MAX.into() {
        return Err(malformed(format!(
            "its record batches hold {rows} rows, over the limit of {}",
            IdxSize::MAX
        )));
    }
    if let Some(json) = metadata
        .custom_metadata
        .as_deref()
        .and_then(|custom| custom.get(POLARS_IPC_METADATA_KEY))
    {
        let counted: PolarsIpcMetadata = serde_json::from_str(json)
            .map_err(|err| malformed(format!("its polars row counts do not parse: {err}")))?;
        if counted.record_batch_cum_len != cum_rows {
            return Err(malformed(
                "its polars row counts disagree with its record batches",
            ));
        }
    }
    let limit = file_len
        .saturating_mul(DECOMPRESSED_BYTES_PER_FILE_BYTE)
        .max(MIN_DECOMPRESSED_LIMIT);
    if decompressed > limit {
        return Err(malformed(format!(
            "its compressed buffers decompress to {decompressed} bytes, over the limit of {limit}"
        )));
    }
    usize::try_from(rows).map_err(|_| malformed("it holds more rows than this machine can count"))
}

/// The cumulative row counts polars keeps in a file's footer.
#[derive(Deserialize)]
struct PolarsIpcMetadata {
    record_batch_cum_len: Vec<u64>,
}

/// Fails when the file is too short for a footer or its footer runs past the file's start.
fn check_footer_len(reader: &mut (impl Read + Seek), file_len: u64) -> Result<(), OxenError> {
    // The file ends with the footer's length, as 4 bytes, and the 6-byte magic.
    let footer_end = file_len
        .checked_sub(10)
        .ok_or_else(|| malformed("it is too short to hold a footer"))?;
    reader.seek(SeekFrom::Start(footer_end))?;
    let mut footer_len = [0u8; 4];
    reader.read_exact(&mut footer_len)?;
    let footer_len = non_negative(i32::from_le_bytes(footer_len).into(), "footer length")?;
    if footer_len > footer_end {
        return Err(malformed("its footer runs past the start of the file"));
    }
    Ok(())
}

/// Adds the value type of each dictionary in `field` and its children to `types`, by id.
fn dictionary_types(field: &Field, ipc_field: &IpcField, types: &mut HashMap<i64, ArrowDataType>) {
    let dtype = field.dtype.to_storage();
    let dtype = match dtype {
        ArrowDataType::Dictionary(_, values, _) => {
            if let Some(id) = ipc_field.dictionary_id {
                types.insert(id, values.as_ref().clone());
            }
            values.to_storage()
        }
        _ => dtype,
    };
    for (child, ipc_child) in children(dtype).iter().zip(&ipc_field.fields) {
        dictionary_types(child, ipc_child, types);
    }
}

/// The child fields of a nested type.
fn children(dtype: &ArrowDataType) -> &[Field] {
    match dtype {
        ArrowDataType::List(child)
        | ArrowDataType::LargeList(child)
        | ArrowDataType::FixedSizeList(child, _)
        | ArrowDataType::Map(child, _) => std::slice::from_ref(child.as_ref()),
        ArrowDataType::Struct(fields) => fields,
        ArrowDataType::Union(union) => &union.fields,
        _ => &[],
    }
}

/// A record batch's body, as an offset into the file and a length.
struct Body {
    start: u64,
    len: u64,
}

/// Reads the message `block` points to, with the body that follows it, after checking that both
/// lie inside the file's first `file_len` bytes.
fn read_message(
    reader: &mut (impl Read + Seek),
    block: &Block,
    file_len: u64,
) -> Result<(Vec<u8>, Body), OxenError> {
    let offset = non_negative(block.offset, "block offset")?;
    let meta_len = non_negative(block.meta_data_length.into(), "block metadata length")?;
    let body_len = non_negative(block.body_length, "block body length")?;
    // An i64 offset plus an i32 length cannot overflow a u64.
    let start = offset + meta_len;
    if meta_len < 8 || start.checked_add(body_len).is_none_or(|end| end > file_len) {
        return Err(malformed("a block lies outside the file"));
    }

    reader.seek(SeekFrom::Start(offset))?;
    let mut prefix = [0u8; 4];
    reader.read_exact(&mut prefix)?;
    let mut prefix_len = 4;
    if prefix == CONTINUATION_MARKER {
        reader.read_exact(&mut prefix)?;
        prefix_len = 8;
    }
    let message_len = non_negative(i32::from_le_bytes(prefix).into(), "message length")?;
    if prefix_len + message_len > meta_len {
        return Err(malformed("a message runs past its block's metadata"));
    }
    let mut message = Vec::new();
    reader.take(message_len).read_to_end(&mut message)?;
    Ok((
        message,
        Body {
            start,
            len: body_len,
        },
    ))
}

fn parse(message: &[u8]) -> Result<MessageRef<'_>, OxenError> {
    MessageRef::read_as_root(message).map_err(flatbuffer)
}

fn header<'a>(message: &MessageRef<'a>) -> Result<MessageHeaderRef<'a>, OxenError> {
    message
        .header()
        .map_err(flatbuffer)?
        .ok_or_else(|| malformed("a message has no header"))
}

/// How a read uses a buffer, as polars reads a record batch.
enum BufferUse {
    /// Not at all, as the validity of a column with no nulls.
    Skipped,
    /// As a bitmap of this many rows, decompressed to whatever length the buffer declares.
    Bitmap(u64),
    /// As values of a fixed width, decompressed to at most this many bytes.
    Fixed(u64),
    /// As values of a type aligned to 16 bytes, decompressed to at most this many bytes. A read
    /// uses a buffer stored as is in place, where the 8-byte length before it leaves it off that
    /// alignment.
    Wide(u64),
    /// As the offsets of this many rows, each `width` bytes, decompressed to at most one more
    /// offset than the rows. A read takes the last offset, so it needs at least one.
    Offsets { rows: u64, width: u64 },
    /// As variable-length values up to the last offset, decompressed to whatever length the buffer
    /// declares. A read takes none of it when the last offset is 0.
    Values,
    /// As a view column's data buffer, decompressed to whatever length the buffer declares. A read
    /// decompresses every one, empty or not.
    Variadic,
}

/// A field node: a column's length and null count.
struct Node {
    len: u64,
    nulls: u64,
}

/// A record batch's field nodes and buffers, taken in schema order as polars reads them.
struct Columns<'r, R> {
    reader: &'r mut R,
    body_start: u64,
    compressed: bool,
    nodes: VecDeque<Node>,
    buffers: VecDeque<(u64, u64)>,
    variadic_counts: VecDeque<u64>,
    /// The bytes its compressed buffers decompress to.
    decompressed: u64,
}

impl<'r, R: Read + Seek> Columns<'r, R> {
    /// Checks that `batch`'s lengths are not negative and its buffers lie inside its `body`.
    fn new(reader: &'r mut R, batch: RecordBatchRef, body: Body) -> Result<Self, OxenError> {
        let mut nodes = VecDeque::new();
        for node in batch.nodes().map_err(flatbuffer)?.into_iter().flatten() {
            nodes.push_back(Node {
                len: non_negative(node.length(), "field node length")?,
                nulls: non_negative(node.null_count(), "field node null count")?,
            });
        }
        let mut buffers = VecDeque::new();
        for buffer in batch.buffers().map_err(flatbuffer)?.into_iter().flatten() {
            let offset = non_negative(buffer.offset(), "buffer offset")?;
            let len = non_negative(buffer.length(), "buffer length")?;
            if offset.checked_add(len).is_none_or(|end| end > body.len) {
                return Err(malformed("a buffer lies outside its record batch's body"));
            }
            buffers.push_back((offset, len));
        }
        let mut variadic_counts = VecDeque::new();
        for count in batch
            .variadic_buffer_counts()
            .map_err(flatbuffer)?
            .into_iter()
            .flatten()
        {
            variadic_counts.push_back(non_negative(count, "variadic buffer count")?);
        }
        Ok(Self {
            reader,
            body_start: body.start,
            compressed: batch.compression().map_err(flatbuffer)?.is_some(),
            nodes,
            buffers,
            variadic_counts,
            decompressed: 0,
        })
    }

    /// Takes the nodes and buffers of a column of `dtype`, and gives the column's length.
    fn column(&mut self, dtype: &ArrowDataType) -> Result<u64, OxenError> {
        let node = self
            .nodes
            .pop_front()
            .ok_or_else(|| malformed("a record batch has fewer field nodes than its schema"))?;
        let len = node.len;
        let validity = if node.nulls > 0 {
            BufferUse::Bitmap(len)
        } else {
            BufferUse::Skipped
        };
        let dtype = dtype.to_storage();
        match dtype.to_physical_type() {
            PhysicalType::Null => {}
            PhysicalType::Boolean => {
                self.buffer(validity)?;
                self.buffer(BufferUse::Bitmap(len))?;
            }
            PhysicalType::Primitive(primitive) => {
                self.buffer(validity)?;
                let bytes = len.saturating_mul(primitive_width(primitive));
                self.buffer(match primitive {
                    PrimitiveType::Int128 | PrimitiveType::UInt128 | PrimitiveType::Int256 => {
                        BufferUse::Wide(bytes)
                    }
                    _ => BufferUse::Fixed(bytes),
                })?;
            }
            PhysicalType::Binary | PhysicalType::Utf8 => {
                self.buffer(validity)?;
                self.buffer(BufferUse::Offsets {
                    rows: len,
                    width: 4,
                })?;
                self.buffer(BufferUse::Values)?;
            }
            PhysicalType::LargeBinary | PhysicalType::LargeUtf8 => {
                self.buffer(validity)?;
                self.buffer(BufferUse::Offsets {
                    rows: len,
                    width: 8,
                })?;
                self.buffer(BufferUse::Values)?;
            }
            PhysicalType::FixedSizeBinary => {
                let ArrowDataType::FixedSizeBinary(size) = dtype else {
                    return Err(malformed("a fixed-size binary column has no size"));
                };
                self.buffer(validity)?;
                let size = u64::try_from(*size).unwrap_or(u64::MAX);
                self.buffer(BufferUse::Fixed(len.saturating_mul(size)))?;
            }
            PhysicalType::List | PhysicalType::Map => {
                self.buffer(validity)?;
                self.buffer(BufferUse::Offsets {
                    rows: len,
                    width: 4,
                })?;
                self.children(dtype)?;
            }
            PhysicalType::LargeList => {
                self.buffer(validity)?;
                self.buffer(BufferUse::Offsets {
                    rows: len,
                    width: 8,
                })?;
                self.children(dtype)?;
            }
            PhysicalType::FixedSizeList | PhysicalType::Struct => {
                self.buffer(validity)?;
                self.children(dtype)?;
            }
            PhysicalType::Union => {
                let ArrowDataType::Union(union) = dtype else {
                    return Err(malformed("a union column has no union type"));
                };
                self.buffer(BufferUse::Fixed(len))?;
                if union.mode == UnionMode::Dense {
                    self.buffer(BufferUse::Fixed(len.saturating_mul(4)))?;
                }
                self.children(dtype)?;
            }
            PhysicalType::Dictionary(key) => {
                self.buffer(validity)?;
                let bytes = len.saturating_mul(integer_width(key));
                self.buffer(match key {
                    IntegerType::Int128 | IntegerType::UInt128 => BufferUse::Wide(bytes),
                    _ => BufferUse::Fixed(bytes),
                })?;
            }
            PhysicalType::BinaryView | PhysicalType::Utf8View => {
                self.buffer(validity)?;
                self.buffer(BufferUse::Fixed(len.saturating_mul(16)))?;
                let count = self.variadic_counts.pop_front().ok_or_else(|| {
                    malformed("a record batch has fewer variadic buffer counts than its schema")
                })?;
                for _ in 0..count {
                    self.buffer(BufferUse::Variadic)?;
                }
            }
        }
        Ok(len)
    }

    fn children(&mut self, dtype: &ArrowDataType) -> Result<(), OxenError> {
        for child in children(dtype) {
            self.column(&child.dtype)?;
        }
        Ok(())
    }

    /// Takes the next buffer, which a read uses as `read`, and adds what it decompresses to.
    fn buffer(&mut self, read: BufferUse) -> Result<(), OxenError> {
        let (offset, len) = self
            .buffers
            .pop_front()
            .ok_or_else(|| malformed("a record batch has fewer buffers than its schema"))?;
        let decompressed = match read {
            BufferUse::Skipped
            | BufferUse::Bitmap(0)
            | BufferUse::Fixed(0)
            | BufferUse::Wide(0) => return Ok(()),
            BufferUse::Values if len == 0 => return Ok(()),
            _ if !self.compressed => return Ok(()),
            _ => self.declared_len(offset, len, &read)?,
        };
        let decompressed = match read {
            BufferUse::Fixed(most) | BufferUse::Wide(most) => decompressed.min(most),
            BufferUse::Offsets { width, .. } if decompressed < width => {
                return Err(malformed("a compressed offsets buffer holds no offset"));
            }
            BufferUse::Offsets { rows, width } => {
                decompressed.min(rows.saturating_add(1).saturating_mul(width))
            }
            _ => decompressed,
        };
        self.decompressed = self.decompressed.saturating_add(decompressed);
        Ok(())
    }

    /// The length the compressed buffer at `offset`, which a read uses as `read`, declares it
    /// decompresses to.
    fn declared_len(&mut self, offset: u64, len: u64, read: &BufferUse) -> Result<u64, OxenError> {
        // A compressed buffer opens with its decompressed length, or -1 when the rest is stored
        // as is.
        if len < 8 {
            return Err(malformed(
                "a compressed buffer is too short to hold its length",
            ));
        }
        self.reader
            .seek(SeekFrom::Start(self.body_start + offset))?;
        let mut declared = [0u8; 8];
        self.reader.read_exact(&mut declared)?;
        match i64::from_le_bytes(declared) {
            -1 if matches!(read, BufferUse::Wide(_)) => Err(malformed(
                "a compressed buffer of values aligned to 16 bytes is stored as is",
            )),
            -1 => Ok(len - 8),
            declared => non_negative(declared, "decompressed buffer length"),
        }
    }
}

fn primitive_width(primitive: PrimitiveType) -> u64 {
    match primitive {
        PrimitiveType::Int8 | PrimitiveType::UInt8 => 1,
        PrimitiveType::Int16 | PrimitiveType::UInt16 | PrimitiveType::Float16 => 2,
        PrimitiveType::Int32 | PrimitiveType::UInt32 | PrimitiveType::Float32 => 4,
        PrimitiveType::Int64
        | PrimitiveType::UInt64
        | PrimitiveType::Float64
        | PrimitiveType::DaysMs => 8,
        PrimitiveType::MonthDayMillis => 12,
        PrimitiveType::Int128 | PrimitiveType::UInt128 | PrimitiveType::MonthDayNano => 16,
        PrimitiveType::Int256 => 32,
    }
}

fn integer_width(integer: IntegerType) -> u64 {
    match integer {
        IntegerType::Int8 | IntegerType::UInt8 => 1,
        IntegerType::Int16 | IntegerType::UInt16 => 2,
        IntegerType::Int32 | IntegerType::UInt32 => 4,
        IntegerType::Int64 | IntegerType::UInt64 => 8,
        IntegerType::Int128 | IntegerType::UInt128 => 16,
    }
}

fn non_negative(value: i64, what: &str) -> Result<u64, OxenError> {
    u64::try_from(value).map_err(|_| malformed(format!("a {what} is negative ({value})")))
}

fn flatbuffer(err: impl std::fmt::Display) -> OxenError {
    malformed(format!("its metadata does not parse: {err}"))
}

fn malformed(reason: impl Into<String>) -> OxenError {
    OxenError::MalformedArrowFile(reason.into().into())
}

#[cfg(test)]
pub(super) mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use polars::prelude::*;
    use polars_arrow::io::ipc::write::{FileWriter, WriteOptions};

    use super::{MessageHeaderRef, header, parse, read_message, rows};
    use crate::error::OxenError;

    pub(in crate::core::df) fn ipc(
        df: &mut DataFrame,
        compression: Option<IpcCompression>,
    ) -> Vec<u8> {
        let mut bytes = Vec::new();
        IpcWriter::new(&mut bytes)
            .with_compression(compression)
            .finish(df)
            .expect("the data frame writes as Arrow IPC");
        bytes
    }

    /// `bytes` with every little-endian `from` in its first `within` bytes replaced by `to`, and
    /// how many it replaced.
    pub(in crate::core::df) fn patched(
        bytes: &[u8],
        within: usize,
        from: i64,
        to: i64,
    ) -> (Vec<u8>, usize) {
        let (from, to) = (from.to_le_bytes(), to.to_le_bytes());
        let mut bytes = bytes.to_vec();
        let mut count = 0;
        let mut i = 0;
        while i + 8 <= within.min(bytes.len()) {
            if bytes[i..i + 8] == from {
                bytes[i..i + 8].copy_from_slice(&to);
                count += 1;
                i += 8;
            } else {
                i += 1;
            }
        }
        (bytes, count)
    }

    /// `df` as Arrow IPC whose footer carries polars' cumulative row counts as `cum_len`.
    fn ipc_with_row_counts(df: &DataFrame, cum_len: &str) -> Vec<u8> {
        let schema = Arc::new(df.schema().to_arrow(CompatLevel::newest()));
        let mut bytes = Vec::new();
        let mut writer =
            FileWriter::try_new(&mut bytes, schema, None, WriteOptions { compression: None })
                .expect("the writer starts");
        writer.set_custom_metadata(vec![(
            super::POLARS_IPC_METADATA_KEY.to_string(),
            format!(r#"{{"record_batch_cum_len":{cum_len}}}"#),
        )]);
        for chunk in df.iter_chunks(CompatLevel::newest(), false) {
            writer.write(&chunk, None).expect("the record batch writes");
        }
        writer.finish().expect("the footer writes");
        bytes
    }

    /// Where the buffer at `index` in `bytes`' first record batch starts, and its length.
    fn first_batch_buffer(bytes: &[u8], index: usize) -> (usize, i64) {
        let mut reader = Cursor::new(bytes);
        let metadata =
            polars_arrow::io::ipc::read::read_file_metadata(&mut reader).expect("the footer reads");
        let (message, body) = read_message(&mut reader, &metadata.blocks[0], bytes.len() as u64)
            .expect("the first record batch's message reads");
        let message = parse(&message).expect("the message parses");
        let Ok(MessageHeaderRef::RecordBatch(batch)) = header(&message) else {
            panic!("the first block holds a record batch");
        };
        let buffers = batch
            .buffers()
            .expect("the buffers parse")
            .expect("it has buffers");
        let buffer = buffers.iter().nth(index).expect("the buffer exists");
        let start = body.start + u64::try_from(buffer.offset()).expect("the offset is positive");
        (
            usize::try_from(start).expect("the start fits"),
            buffer.length(),
        )
    }

    fn refused(bytes: Vec<u8>) -> bool {
        matches!(
            rows(Cursor::new(bytes)),
            Err(OxenError::MalformedArrowFile(_))
        )
    }

    #[test]
    fn test_ipc_layout_rows() {
        let n = 100_003i64;
        let height = n as usize;
        // Strings past 12 bytes are kept in data buffers rather than inside their views.
        let text = "abcdefghijklmnopq";
        let mut mixed = df!(
            "c" => (0..n).collect::<Vec<_>>(),
            "s" => vec![text; height],
            "b" => (0..n).map(|i| (i % 3 != 0).then_some(i % 2 == 0)).collect::<Vec<_>>(),
        )
        .and_then(|df| {
            let categories = DataType::from_categories(Categories::global());
            let labels = Series::new("k".into(), vec!["x"; height]).cast(&categories)?;
            df.hstack(&[labels.into()])
        })
        .expect("the columns build");
        let rows_of = |bytes: &[u8]| rows(Cursor::new(bytes)).expect("the file reads");
        let plain = ipc(&mut mixed, None);
        assert_eq!(rows_of(&plain), height);
        let lz4 = ipc(&mut mixed, Some(IpcCompression::LZ4));
        assert_eq!(
            rows_of(&lz4),
            height,
            "a compressed file with a dictionary reads"
        );

        let mut ints = mixed.select(["c"]).expect("the column selects");
        let ints_plain = ipc(&mut ints, None);
        // The metadata comes before the first body, inside the first 4 KiB.
        let (negative, count) = patched(&ints_plain, 4096, n, -5);
        assert_eq!(count, 2, "the batch length and the field node length");
        assert!(refused(negative), "a negative record batch length");

        let (long, count) = patched(&ints_plain, 4096, n * 8, 2_400_000_000);
        assert_eq!(count, 1, "the values buffer's length");
        assert!(refused(long), "a buffer past its record batch's body");

        let mut two = ints
            .slice(0, 50_001)
            .vstack(&ints.slice(50_001, 50_002))
            .expect("the two batches build");
        let two_batches = ipc(&mut two, None);
        assert_eq!(rows_of(&two_batches), height, "rows add across batches");
        let (past, count) = patched(&two_batches, two_batches.len(), 50_001, 3_000_000_000);
        let (past, more) = patched(&past, past.len(), 50_002, 3_000_000_000);
        assert!(count > 0 && more > 0, "both batches declare 3 billion rows");
        assert!(refused(past), "rows past polars' limit");

        let counted = ipc_with_row_counts(&two, "[50001,100003]");
        assert_eq!(rows_of(&counted), height, "polars' row counts agree");
        assert!(
            refused(ipc_with_row_counts(&two, "[50001]")),
            "polars' row counts for fewer batches than the file holds"
        );

        // A compressed buffer opens with its decompressed length. The string column's first data
        // buffer follows the integers' validity and values and its own validity and views.
        let (data_start, data_len) = first_batch_buffer(&lz4, 4);
        let mut bomb = lz4.clone();
        bomb[data_start..data_start + 8].copy_from_slice(&(1i64 << 34).to_le_bytes());
        assert!(refused(bomb), "string data decompressing to 16 GiB");

        let (_, values_len) = first_batch_buffer(&lz4, 1);
        let (empty, count) = patched(&lz4, 4096, values_len, 0);
        assert_eq!(
            count, 1,
            "the first column's compressed values buffer's length"
        );
        assert!(
            refused(empty),
            "an empty compressed buffer a read decompresses"
        );

        // A read decompresses every data buffer of a view column, the string column's first
        // among them.
        let (no_data, count) = patched(&lz4, 4096, data_len, 0);
        assert_eq!(count, 1, "the string column's first data buffer's length");
        assert!(refused(no_data), "an empty compressed data buffer");

        // A read takes the last of a string column's offsets, which the oldest format keeps in
        // their own buffer, after the column's validity.
        let mut one_string = mixed.select(["s"]).expect("the column selects").slice(0, 1);
        let mut one_large = Vec::new();
        IpcWriter::new(&mut one_large)
            .with_compression(Some(IpcCompression::LZ4))
            .with_compat_level(CompatLevel::oldest())
            .finish(&mut one_string)
            .expect("the data frame writes as Arrow IPC");
        assert_eq!(rows_of(&one_large), 1, "a compressed file of offsets reads");
        let (start, len) = first_batch_buffer(&one_large, 1);
        let mut no_offset = one_large.clone();
        no_offset[start..start + 8].copy_from_slice(&0i64.to_le_bytes());
        assert!(refused(no_offset), "offsets decompressing to nothing");
        // A compressed buffer may hold its bytes as is behind a length of -1. The column's two
        // offsets take 16 bytes, fewer than compressing them took.
        let as_is = [-1i64, 0, text.len() as i64].map(i64::to_le_bytes).concat();
        assert!(
            len >= as_is.len() as i64,
            "the compressed offsets buffer has room for the offsets as is"
        );
        let (mut stored, count) = patched(&one_large, 4096, len, as_is.len() as i64);
        assert_eq!(count, 1, "the offsets buffer's length");
        stored[start..start + as_is.len()].copy_from_slice(&as_is);
        assert_eq!(rows_of(&stored), 1, "offsets stored as is");

        // A read uses 16-byte values stored as is in place, after their 8-byte length. Spread
        // values compress to more bytes than they take.
        let spread = (0..64i128)
            .map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835_u128 as i128))
            .collect::<Vec<_>>();
        let mut wide = Series::new("w".into(), spread).into_frame();
        let wide_lz4 = ipc(&mut wide, Some(IpcCompression::LZ4));
        assert_eq!(rows_of(&wide_lz4), 64, "compressed 16-byte values read");
        let (start, len) = first_batch_buffer(&wide_lz4, 1);
        let as_is = 8 + 64 * 16;
        assert!(
            len >= as_is,
            "the compressed values buffer has room for the values as is"
        );
        let (mut stored, count) = patched(&wide_lz4, 4096, len, as_is);
        assert_eq!(count, 1, "the values buffer's length");
        stored[start..start + 8].copy_from_slice(&(-1i64).to_le_bytes());
        assert!(refused(stored), "16-byte values stored as is");

        assert!(refused(b"ARROW1".to_vec()), "a file too short for a footer");
    }
}
