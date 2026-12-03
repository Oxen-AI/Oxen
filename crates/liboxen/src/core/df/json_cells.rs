//! The cells a JSON document fills when it is decoded into a data frame.

use std::fmt;
use std::io::BufRead;

use polars::io::json::remove_bom;
use polars::prelude::PlHashMap;
use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};

use crate::constants::MAX_JSON_CELLS;
use crate::core::db::data_frames::DataFrameError;
use crate::error::OxenError;

/// The bytes of JSON lines that may fill each cell past `MAX_JSON_CELLS`. Rows of flat values fill
/// a cell for every 6 bytes or more, so a file fills cells faster only when its objects lack keys
/// that other objects at the same place hold.
const JSON_LINES_BYTES_PER_CELL: u64 = 4;

/// Fails with `OxenError::JsonCellsOverLimit` when decoding `json` into a data frame would fill
/// more than `MAX_JSON_CELLS` cells, and with `DataFrameError::SerdeJson` when it is not JSON.
pub(super) fn check(json: &[u8]) -> Result<(), OxenError> {
    within_limit(count(json)?, MAX_JSON_CELLS)
}

/// Fails with `OxenError::JsonCellsOverLimit` when decoding the JSON lines `reader` holds into a
/// data frame would fill more than `MAX_JSON_CELLS` cells and more than a cell per
/// `JSON_LINES_BYTES_PER_CELL` bytes, and with `DataFrameError::SerdeJson` when a line is not JSON.
pub(super) fn check_lines(reader: impl BufRead) -> Result<(), OxenError> {
    let (cells, bytes) = count_lines(reader)?;
    within_limit(cells, MAX_JSON_CELLS.max(bytes / JSON_LINES_BYTES_PER_CELL))
}

fn within_limit(cells: u64, limit: u64) -> Result<(), OxenError> {
    if cells > limit {
        return Err(OxenError::JsonCellsOverLimit { cells, limit });
    }
    Ok(())
}

/// The cells, values and nulls alike, that decoding `json` into a data frame fills. Each object
/// found at a place in the document's nesting fills a cell for every key found at that place, a
/// null where it lacks the key, so the count can far exceed the document's size.
fn count(json: &[u8]) -> Result<u64, OxenError> {
    let mut root = Place::default();
    record(&mut root, json)?;
    // A top-level object is one row, and a top-level array's elements are its rows.
    Ok(root.cells(1))
}

/// The cells decoding the JSON lines `reader` holds into a data frame fills, with each line a row,
/// and the bytes it holds.
fn count_lines(mut reader: impl BufRead) -> Result<(u64, u64), OxenError> {
    let mut row = Place::default();
    let mut row_count = 0;
    let mut bytes = 0;
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = reader.read_until(b'\n', &mut line)?;
        if read == 0 {
            break;
        }
        bytes += read as u64;
        let json = remove_bom(&line)?;
        if json.trim_ascii().is_empty() {
            continue;
        }
        record(&mut row, json)?;
        row_count += 1;
    }
    Ok((row.cells(row_count), bytes))
}

/// Reads the one JSON value `json` holds into `place`. Fails with `DataFrameError::SerdeJson` when
/// it is not JSON or anything but whitespace follows the value.
fn record(place: &mut Place, json: &[u8]) -> Result<(), OxenError> {
    let mut deserializer = serde_json::Deserializer::from_slice(json);
    Record(place)
        .deserialize(&mut deserializer)
        .and_then(|()| deserializer.end())
        .map_err(DataFrameError::from)?;
    Ok(())
}

/// What a JSON document holds at one place in its nesting, across every value found there.
#[derive(Default)]
struct Place {
    /// The keys of the objects found here, each with what was found under it.
    keys: PlHashMap<String, Place>,
    /// What the elements of the arrays found here hold.
    elements: Option<Box<Place>>,
    /// The elements of every array found here.
    element_count: u64,
}

impl Place {
    /// The cells filled at and below this place for `rows` rows.
    fn cells(&self, rows: u64) -> u64 {
        let own = rows.saturating_mul(self.keys.len() as u64);
        let under_keys = self
            .keys
            .values()
            .map(|place| place.cells(rows))
            .fold(0, u64::saturating_add);
        let in_elements = self
            .elements
            .as_ref()
            .map_or(0, |elements| elements.cells(self.element_count));
        own.saturating_add(under_keys).saturating_add(in_elements)
    }
}

/// Reads one JSON value into the `Place` it was found at.
struct Record<'a>(&'a mut Place);

impl<'de> DeserializeSeed<'de> for Record<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Record<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(place) = map.next_key_seed(Key(&mut self.0.keys))? {
            map.next_value_seed(Record(place))?;
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let elements = self.0.elements.get_or_insert_with(Box::default);
        while seq.next_element_seed(Record(elements))?.is_some() {
            self.0.element_count += 1;
        }
        Ok(())
    }
}

/// Reads an object's key into the `Place` under it, keeping a copy of the key only the first time
/// it is found.
struct Key<'a>(&'a mut PlHashMap<String, Place>);

impl<'de, 'a> DeserializeSeed<'de> for Key<'a> {
    type Value = &'a mut Place;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de, 'a> Visitor<'de> for Key<'a> {
    type Value = &'a mut Place;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("an object key")
    }

    fn visit_str<E: Error>(self, key: &str) -> Result<Self::Value, E> {
        Ok(self.0.entry_ref(key).or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::{JSON_LINES_BYTES_PER_CELL, count, count_lines};
    use crate::error::OxenError;
    use itertools::Itertools;
    use polars::prelude::{DataFrame, DataType, JsonFormat, JsonReader, SerReader, Series};
    use std::io::Cursor;

    /// The cells `series` fills below its own, in the fields of its structs and the elements of
    /// its lists.
    fn cells_below(series: &Series) -> Result<u64, OxenError> {
        Ok(match series.dtype() {
            DataType::Struct(_) => {
                let mut cells = 0;
                for field in series.struct_()?.fields_as_series() {
                    cells += series.len() as u64 + cells_below(&field)?;
                }
                cells
            }
            DataType::List(_) => cells_below(&series.list()?.get_inner())?,
            _ => 0,
        })
    }

    /// The cells `df` fills, its own and those below them.
    fn cells_in(df: &DataFrame) -> Result<u64, OxenError> {
        let mut cells = (df.height() * df.width()) as u64;
        for column in df.columns() {
            cells += cells_below(column.as_materialized_series())?;
        }
        Ok(cells)
    }

    #[test]
    fn test_count_json_cells() -> Result<(), OxenError> {
        let cases = [
            ("[]", 0, "an empty array has no rows"),
            (r#"{"a": 1, "b": 2}"#, 2, "a top-level object is one row"),
            (
                r#"[{"a": 1}, {"b": 2}, {"c": 3}]"#,
                9,
                "every row fills every key",
            ),
            (
                r#"[{"a": [1, 2, 3]}, {"a": []}]"#,
                2,
                "an array of scalars is one cell",
            ),
            (
                r#"[{"a": {"x": 1}}, {"a": {"y": 2}}, {"a": null}, {}]"#,
                4 + 4 * 2,
                "a nested object's keys fill for every row, null or missing included",
            ),
            (
                r#"[{"a": [{"k0": 0}, {"k1": 0}, {"k2": 0}]}, {"a": [{"k3": 0}]}]"#,
                2 + 4 * 4,
                "an array of objects fills every key for every element across rows",
            ),
            (
                r#"[{"a": [[{"x": 1}], [{"y": 2}]]}]"#,
                1 + 2 * 2,
                "arrays nest like any other place",
            ),
        ];
        for (json, cells, why) in cases {
            assert_eq!(count(json.as_bytes())?, cells, "{why}: {json}");
            // Polars' own decode is the oracle for what the count models.
            let df = JsonReader::new(Cursor::new(json)).finish()?;
            assert_eq!(cells_in(&df)?, cells, "polars fills as many cells: {json}");
        }
        assert!(count(b"[{\"a\": 1}").is_err(), "a truncated document fails");
        assert!(count(b"{\"a\": 1} []").is_err(), "a second value fails");
        assert_eq!(
            count(b"{\"a\": 1} \n")?,
            1,
            "whitespace may follow the value"
        );

        // Every line is a row, and a blank line is none.
        let lines = "{\"a\": [{\"k0\": 0}, {\"k1\": 0}]}\n\n{\"b\": 1}\n{\"a\": [{\"k2\": 0}]}";
        let cells = 3 * 2 + 3 * 3;
        assert_eq!(count_lines(lines.as_bytes())?, (cells, lines.len() as u64));
        // Polars' decode of the same lines is the oracle here too.
        let df = JsonReader::new(Cursor::new(lines.replace("\n\n", "\n")))
            .with_json_format(JsonFormat::JsonLines)
            .finish()?;
        assert_eq!(cells_in(&df)?, cells, "polars fills as many cells");
        assert!(
            count_lines("{\"a\": 1}\n{\"a\": 1} trailing\n".as_bytes()).is_err(),
            "a line with more than one value fails"
        );

        // Rows of one-letter keys with one-digit values are as dense as flat rows get, and stay
        // under the cells per byte a large file of JSON lines may fill.
        let row = format!(
            "{{{}}}\n",
            ('a'..='z').map(|key| format!(r#""{key}":0"#)).join(",")
        );
        let (cells, bytes) = count_lines(row.repeat(100).as_bytes())?;
        assert_eq!(cells, 100 * 26);
        assert!(
            cells * JSON_LINES_BYTES_PER_CELL < bytes,
            "{cells} cells in {bytes} bytes"
        );
        Ok(())
    }
}
