//! A Parquet file's footer, decoded with a bounded reader before polars decodes it.

use std::cell::Cell;
use std::io::{self, Read, Seek, SeekFrom};

use polars_parquet_format::FileMetaData;
use polars_parquet_format::thrift::protocol::{
    TCompactInputProtocol, TFieldIdentifier, TInputProtocol, TListIdentifier, TMapIdentifier,
    TMessageIdentifier, TSetIdentifier, TStructIdentifier, TType,
};
use polars_parquet_format::thrift::{self, ProtocolErrorKind, new_protocol_error};

use crate::error::OxenError;

/// The elements any list in a footer may declare, 16,777,216, far more than the columns or row
/// groups of any file a data frame read takes.
const MAX_LIST_LEN: u32 = 1 << 24;

/// The bytes a footer's decode may count for its lists, structs, and strings, for each byte of the
/// footer.
const DECODE_LIMIT_PER_FOOTER_BYTE: usize = 16;

/// The magic number a Parquet file ends with.
const PARQUET_MAGIC: [u8; 4] = *b"PAR1";

/// The bytes after a Parquet file's footer: the footer's length, then the magic number.
const TRAILER_LEN: u64 = 8;

/// The bytes read from a file's end to find its footer, 64 KiB, which hold most footers whole.
const TAIL_LEN: u64 = 64 * 1024;

/// The rows the Parquet file `reader` holds, from its footer. Fails with
/// `OxenError::MalformedParquetFile` when the file does not end with a Parquet footer, or the
/// footer does not decode as the Parquet format's metadata, declares a field as another type than
/// the format gives it, holds a list longer than its remaining bytes or `MAX_LIST_LEN`, or counts
/// past `DECODE_LIMIT_PER_FOOTER_BYTE` times its size as it decodes. A footer whose column orders
/// use the IEEE 754 total order fails too.
pub(super) fn rows(reader: impl Read + Seek) -> Result<usize, OxenError> {
    let footer = footer(reader)?
        .ok_or_else(|| malformed("the file does not end with a Parquet footer".to_string()))?;
    let unread = Cell::new(footer.len());
    let mut protocol = DeclaredTypes {
        inner: TCompactInputProtocol::new(
            Unread {
                bytes: &footer,
                unread: &unread,
            },
            footer.len().saturating_mul(DECODE_LIMIT_PER_FOOTER_BYTE),
        ),
        declared: None,
        unread: &unread,
    };
    let metadata = FileMetaData::read_from_in_protocol(&mut protocol).map_err(|err| {
        malformed(match err {
            thrift::Error::Protocol(err) if !err.message.is_empty() => err.message,
            err => err.to_string(),
        })
    })?;
    usize::try_from(metadata.num_rows)
        .map_err(|_| malformed(format!("the footer counts {} rows", metadata.num_rows)))
}

/// The footer of the Parquet file `reader`, or `None` when it has no Parquet trailer.
fn footer(mut reader: impl Read + Seek) -> Result<Option<Vec<u8>>, OxenError> {
    let file_len = reader.seek(SeekFrom::End(0))?;
    if file_len < TRAILER_LEN {
        return Ok(None);
    }
    let tail_len = file_len.min(TAIL_LEN);
    reader.seek(SeekFrom::Start(file_len - tail_len))?;
    let mut tail = vec![0; tail_len as usize];
    reader.read_exact(&mut tail)?;
    let (before, trailer) = tail.split_at(tail.len() - TRAILER_LEN as usize);
    let &[l0, l1, l2, l3, m0, m1, m2, m3] = trailer else {
        return Ok(None);
    };
    let footer_len = u64::from(u32::from_le_bytes([l0, l1, l2, l3]));
    if [m0, m1, m2, m3] != PARQUET_MAGIC || footer_len + TRAILER_LEN > file_len {
        return Ok(None);
    }
    let footer_len = footer_len as usize;
    let mut footer = vec![0; footer_len];
    let in_tail = footer_len.min(before.len());
    let missing = footer_len - in_tail;
    footer[missing..].copy_from_slice(&before[before.len() - in_tail..]);
    if missing > 0 {
        reader.seek(SeekFrom::Start(file_len - TRAILER_LEN - footer_len as u64))?;
        reader.read_exact(&mut footer[..missing])?;
    }
    Ok(Some(footer))
}

/// A footer's bytes, counting how many are left to read.
struct Unread<'a> {
    bytes: &'a [u8],
    unread: &'a Cell<usize>,
}

impl Read for Unread<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let len = self.bytes.read(buf)?;
        self.unread.set(self.bytes.len());
        Ok(len)
    }
}

/// A thrift reader that refuses a field decoded as another type than the one it declares, and a
/// list longer than the footer's unread bytes or `MAX_LIST_LEN`.
struct DeclaredTypes<'a, P> {
    inner: P,
    /// The type the field being read declares, until its value is read.
    declared: Option<TType>,
    unread: &'a Cell<usize>,
}

impl<P> DeclaredTypes<'_, P> {
    fn expect(&mut self, read: TType) -> thrift::Result<()> {
        match self.declared.take() {
            Some(declared) if declared != read => Err(new_protocol_error(
                ProtocolErrorKind::InvalidData,
                format!("a field declared as {declared:?} is decoded as {read:?}"),
            )),
            _ => Ok(()),
        }
    }
}

impl<P: TInputProtocol> TInputProtocol for DeclaredTypes<'_, P> {
    fn read_message_begin(&mut self) -> thrift::Result<TMessageIdentifier> {
        self.inner.read_message_begin()
    }

    fn read_message_end(&mut self) -> thrift::Result<()> {
        self.inner.read_message_end()
    }

    fn read_struct_begin(&mut self) -> thrift::Result<Option<TStructIdentifier>> {
        self.expect(TType::Struct)?;
        self.inner.read_struct_begin()
    }

    fn read_struct_end(&mut self) -> thrift::Result<()> {
        self.inner.read_struct_end()
    }

    fn read_field_begin(&mut self) -> thrift::Result<TFieldIdentifier> {
        let field = self.inner.read_field_begin()?;
        self.declared = (field.field_type != TType::Stop).then_some(field.field_type);
        Ok(field)
    }

    fn read_field_end(&mut self) -> thrift::Result<()> {
        self.inner.read_field_end()
    }

    fn read_bool(&mut self) -> thrift::Result<bool> {
        self.expect(TType::Bool)?;
        self.inner.read_bool()
    }

    fn read_bytes(&mut self) -> thrift::Result<Vec<u8>> {
        self.expect(TType::String)?;
        self.inner.read_bytes()
    }

    fn read_i8(&mut self) -> thrift::Result<i8> {
        self.expect(TType::I08)?;
        self.inner.read_i8()
    }

    fn read_i16(&mut self) -> thrift::Result<i16> {
        self.expect(TType::I16)?;
        self.inner.read_i16()
    }

    fn read_i32(&mut self) -> thrift::Result<i32> {
        self.expect(TType::I32)?;
        self.inner.read_i32()
    }

    fn read_i64(&mut self) -> thrift::Result<i64> {
        self.expect(TType::I64)?;
        self.inner.read_i64()
    }

    fn read_double(&mut self) -> thrift::Result<f64> {
        self.expect(TType::Double)?;
        self.inner.read_double()
    }

    fn read_string(&mut self) -> thrift::Result<String> {
        self.expect(TType::String)?;
        self.inner.read_string()
    }

    fn read_list_begin(&mut self) -> thrift::Result<TListIdentifier> {
        self.expect(TType::List)?;
        let list = self.inner.read_list_begin()?;
        if list.size > MAX_LIST_LEN {
            return Err(new_protocol_error(
                ProtocolErrorKind::SizeLimit,
                format!(
                    "a list declares {} elements, over the limit of {MAX_LIST_LEN}",
                    list.size
                ),
            ));
        }
        // Every element takes at least a byte.
        if list.size as usize > self.unread.get() {
            return Err(new_protocol_error(
                ProtocolErrorKind::SizeLimit,
                format!(
                    "a list declares {} elements in {} remaining bytes",
                    list.size,
                    self.unread.get()
                ),
            ));
        }
        Ok(list)
    }

    fn read_list_end(&mut self) -> thrift::Result<()> {
        self.inner.read_list_end()
    }

    fn read_set_begin(&mut self) -> thrift::Result<TSetIdentifier> {
        self.expect(TType::Set)?;
        self.inner.read_set_begin()
    }

    fn read_set_end(&mut self) -> thrift::Result<()> {
        self.inner.read_set_end()
    }

    fn read_map_begin(&mut self) -> thrift::Result<TMapIdentifier> {
        self.expect(TType::Map)?;
        self.inner.read_map_begin()
    }

    fn read_map_end(&mut self) -> thrift::Result<()> {
        self.inner.read_map_end()
    }

    fn read_byte(&mut self) -> thrift::Result<u8> {
        self.inner.read_byte()
    }
}

fn malformed(reason: String) -> OxenError {
    OxenError::MalformedParquetFile(reason.into())
}

#[cfg(test)]
pub(super) mod tests {
    use std::fs::File;
    use std::io::Cursor;

    use polars::prelude::*;

    use super::{MAX_LIST_LEN, PARQUET_MAGIC, rows};
    use crate::error::OxenError;
    use crate::test;

    /// A Parquet file whose footer is `footer`, with no data before it.
    pub(in crate::core::df) fn parquet(footer: &[u8]) -> Vec<u8> {
        let len = u32::try_from(footer.len()).expect("the footer's length fits its trailer");
        [&PARQUET_MAGIC, footer, &len.to_le_bytes(), &PARQUET_MAGIC].concat()
    }

    /// A footer whose schema declares `len` elements and holds none of them.
    pub(in crate::core::df) fn schema_of_len(mut len: u32) -> Vec<u8> {
        // Field 1, the version, the i32 1. Field 2, the schema, a list of structs whose length
        // follows its header.
        let mut footer = vec![0x15, 0x02, 0x19, 0xfc];
        while len >= 0x80 {
            footer.push((len & 0x7f) as u8 | 0x80);
            len >>= 7;
        }
        footer.push(len as u8);
        footer
    }

    fn refusal(file: Vec<u8>) -> String {
        match rows(Cursor::new(file)) {
            Err(err @ OxenError::MalformedParquetFile(_)) => err.to_string(),
            other => panic!("the file is refused, got {other:?}"),
        }
    }

    #[test]
    fn test_parquet_footer_rows() -> Result<(), OxenError> {
        let mut df = df!("a" => [1i64, 2, 3], "b" => ["x", "y", "z"])?;
        let mut written = Vec::new();
        ParquetWriter::new(&mut written).finish(&mut df)?;
        assert_eq!(rows(Cursor::new(written))?, df.height(), "polars' own file");
        for path in [
            test::test_100_parquet(),
            test::test_1k_parquet(),
            test::test_30k_parquet(),
            test::test_binary_column_parquet_file(),
        ] {
            let expected = ParquetReader::new(File::open(&path)?).num_rows()?;
            assert_eq!(rows(File::open(&path)?)?, expected, "{path:?}'s rows");
        }
        refusal(b"PAR1PAR".to_vec());
        refusal(b"not a parquet file".to_vec());

        // A footer that runs into the file's first bytes, and footers too short to hold the
        // schema they declare.
        let schema = schema_of_len(i32::MAX as u32);
        let len = u32::try_from(schema.len()).expect("the footer's length fits its trailer");
        refusal([schema.as_slice(), &len.to_le_bytes(), &PARQUET_MAGIC].concat());
        refusal(parquet(&schema_of_len(1000)));
        let mut short = schema_of_len(150);
        short.resize(100, 0);
        let short = refusal(parquet(&short));
        assert!(short.contains("remaining bytes"), "{short}");
        // Long enough for the decode's byte limit to take the schema's header.
        let mut past_limit = schema_of_len(MAX_LIST_LEN + 1);
        past_limit.resize(MAX_LIST_LEN as usize / 2 + 1, 0);
        let past_limit = refusal(parquet(&past_limit));
        assert!(past_limit.contains("over the limit"), "{past_limit}");

        // The schema's field declared as an i32 whose bytes hold a list header and length.
        let mistyped = refusal(parquet(&[
            0x15, 0x02, 0x15, 0xfc, 0xff, 0xff, 0xff, 0xff, 0x07, 0x00,
        ]));
        assert!(mistyped.contains("declared as I32"), "{mistyped}");
        // A footer that ends inside the version field.
        refusal(parquet(&[0x15]));
        Ok(())
    }
}
