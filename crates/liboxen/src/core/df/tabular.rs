use bytes::Bytes;
use duckdb::ToSql;
use polars::io::cloud::CloudOptions;
use polars::io::csv::read::count_rows_from_slice_par;
use polars::io::json::remove_bom;
use polars::io::mmap::ReaderBytes;
use polars::io::prelude::_csv_read_internal::CountLines;
use polars::polars_utils::slice_enum::Slice;
use polars::prelude::DataType as PolarsDataType;
use polars::prelude::*;
use polars_buffer::Buffer;
use qsv_sniffer::metadata::Metadata as SniffedCsv;
use serde_json::json;
use std::collections::HashSet;
use std::num::NonZeroUsize;

use crate::constants;
use crate::constants::EXCLUDE_OXEN_COLS;
use crate::core::df::filter::DFLogicalOp;
use crate::core::df::pretty_print;
use crate::core::df::sql;
use crate::error::OxenError;
use crate::model::DataFrameSize;
use crate::model::data_frame::schema::DataType;
use crate::model::merkle_tree::node::MerkleTreeNode;
use crate::model::{LocalRepository, MerkleHash};
use crate::opts::DFOpts;
use crate::repositories;
use crate::repositories::metadata::{ByteSource, MIN_FETCH, StoredVersion};
use crate::storage::{VersionLocation, VersionStore};
use crate::tasks;
use crate::util::fs::{AtomicFile, LineCounts, line_counts, read_first_n_bytes};
use crate::util::hasher;
use std::sync::Arc;

use comfy_table::Table;
use indicatif::ProgressBar;
use serde_json::Value;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{BufReader, Cursor};
use std::path::{Path, PathBuf};

use super::filter::{DFFilterExp, DFFilterOp, DFFilterVal};
use super::ipc_layout;
use super::json_cells;
use super::parquet_footer;

const READ_ERROR: &str = "Could not read tabular data";

/// How many rows a CSV's schema is inferred from.
const CSV_INFER_SCHEMA_LENGTH: usize = 10_000;
/// The most of a stored CSV fetched into memory to infer its schema from when it is staged, 64 MiB.
const MAX_CSV_HEAD_LEN: u64 = 64 * 1024 * 1024;
/// The largest stored CSV read by fetching all of it into memory, 32 MiB.
const MAX_CSV_IN_MEMORY_LEN: u64 = 32 * 1024 * 1024;
/// How much of the start of a larger stored CSV is fetched to read a page of its first rows, 4 MiB.
const CSV_FIRST_ROWS_LEN: u64 = 4 * 1024 * 1024;
/// How far into those bytes the rows the schema is inferred from may run, 3 MiB. Polars parses
/// them all in one batch, a multiple of 2,000,000 bytes and 32 KiB more, which then ends within the
/// 4 MiB and holds the same rows it does in a read of the whole file.
const CSV_INFERRED_ROWS_LEN: usize = 3 * 1024 * 1024;
/// How many rows a JSON or JSON lines file's schema is inferred from.
const JSON_INFER_SCHEMA_LENGTH: NonZeroUsize = NonZeroUsize::new(10_000).unwrap();

impl ByteSource<'_> {
    fn scan_sources(&self) -> Result<ScanSources, OxenError> {
        match self {
            ByteSource::Path(path) => {
                Ok(ScanSource::Path(PlRefPath::try_from_path(path)?).into_sources())
            }
            ByteSource::Memory(data) => {
                Ok(ScanSource::Buffer(Buffer::from_owner(data.clone())).into_sources())
            }
            ByteSource::Stored(version) => {
                Ok(ScanSource::Path(PlRefPath::new(&version.url)).into_sources())
            }
        }
    }

    /// The options a scan needs to reach the bytes, for a version file in S3.
    fn cloud_options(&self) -> Option<CloudOptions> {
        match self {
            ByteSource::Stored(version) => Some(version.cloud_options.clone()),
            ByteSource::Path(_) | ByteSource::Memory(_) => None,
        }
    }

    /// The hive partitioning to scan with: as for any file, or off for bytes in memory or in S3.
    fn hive_options(&self) -> HiveOptions {
        match self {
            ByteSource::Path(_) => HiveOptions::default(),
            ByteSource::Memory(_) | ByteSource::Stored(_) => HiveOptions::new_disabled(),
        }
    }

    /// The CSV dialect sniffed from the first [`CSV_SNIFF_SAMPLE_BYTES`] of the bytes, or `None`
    /// when the sniffer finds none. Fails when the bytes cannot be read.
    fn sniff(&self) -> Result<Option<SniffedCsv>, OxenError> {
        let sample = read_first_n_bytes(&mut self.open()?, CSV_SNIFF_SAMPLE_BYTES)?;
        match qsv_sniffer::Sniffer::new().sniff_reader(Cursor::new(sample)) {
            Ok(sniffed) => Ok(Some(sniffed)),
            Err(err) => {
                log::warn!("Error sniffing csv -> {err:?}");
                Ok(None)
            }
        }
    }
}

fn base_lazy_csv_reader(sources: ScanSources, dialect: CsvDialect) -> LazyCsvReader {
    let reader = LazyCsvReader::new_with_sources(sources);
    reader
        .with_glob(false)
        .with_infer_schema_length(Some(CSV_INFER_SCHEMA_LENGTH))
        .with_ignore_errors(true)
        .with_has_header(true)
        .with_truncate_ragged_lines(true)
        .with_separator(dialect.delimiter)
        .with_eol_char(b'\n')
        .with_quote_char(dialect.quote_char)
        .with_rechunk(true)
        .with_encoding(CsvEncoding::LossyUtf8)
}

fn lazy_jsonl_reader(sources: ScanSources) -> LazyJsonLineReader {
    LazyJsonLineReader::new_with_sources(sources)
        .with_infer_schema_length(Some(JSON_INFER_SCHEMA_LENGTH))
}

/// Read a JSON array, which cannot be scanned lazily, so the whole array is read. Fails without
/// decoding a document that would fill more than `constants::MAX_JSON_CELLS` cells.
fn read_json(source: &ByteSource) -> Result<LazyFrame, OxenError> {
    let mut reader = match source {
        ByteSource::Stored(version) => Box::new(Cursor::new(version.read_all()?)),
        ByteSource::Path(_) | ByteSource::Memory(_) => source.open()?,
    };
    let bytes = ReaderBytes::from(&mut reader);
    let json = remove_bom(&bytes)?;
    json_cells::check(json)?;
    let df = JsonReader::new(Cursor::new(&*bytes))
        .infer_schema_len(Some(JSON_INFER_SCHEMA_LENGTH))
        .finish()
        .map_err(|e| {
            OxenError::internal_error(format!("Could not read json data from {source:?}: {e}"))
        })?;
    Ok(df.lazy())
}

pub fn take(df: LazyFrame, indices: Vec<u32>) -> Result<DataFrame, OxenError> {
    let idx = IdxCa::new(PlSmallStr::from_str("idx"), &indices);
    let collected = df
        .collect()
        .map_err(|e| OxenError::basic_str(format!("{e:?}")))?;
    // log::debug!("take indices {:?}", indices);
    // log::debug!("from df {:?}", collected);
    collected
        .take(&idx)
        .map_err(|e| OxenError::basic_str(format!("{e:?}")))
}

/// A scan of at most `n_rows` rows of `source`, a CSV with `dialect`.
fn scan_df_csv(
    source: &ByteSource,
    dialect: CsvDialect,
    n_rows: Option<usize>,
) -> Result<LazyFrame, OxenError> {
    base_lazy_csv_reader(source.scan_sources()?, dialect)
        .with_cloud_options(source.cloud_options())
        .with_n_rows(n_rows)
        .finish()
        .map_err(|_| OxenError::internal_error(format!("{READ_ERROR}: {source:?}")))
}

/// The size and schema of `version`, a stored data frame file with `extension`. Rows counted from
/// its lines come from `lines` when they were taken as it arrived, and otherwise from a download of
/// the file. Fails when the store cannot give the bytes, and gives the read's error for content that
/// cannot be parsed.
pub(crate) async fn stored_size_and_schema(
    version: &StoredVersion,
    extension: &str,
    lines: Option<LineCounts>,
) -> Result<Result<(DataFrameSize, SchemaRef), OxenError>, OxenError> {
    let Some(header) = header_lines(Some(extension)) else {
        let version = version.clone();
        let extension = extension.to_string();
        return Ok(tasks::spawn_blocking(move || {
            get_size_and_schema_with_extension(&ByteSource::Stored(&version), Some(&extension))
        })
        .await?);
    };
    // The schema is read while the lines are counted, and either failing stops the other.
    let scanning = stored_schema(version, extension);
    let counting = async {
        match lines {
            Some(lines) => Ok(lines),
            None => version.download_line_counts(false).await,
        }
    };
    tokio::pin!(scanning, counting);
    let scanned = tokio::select! {
        scanned = &mut scanning => match scanned? {
            Ok(schema) => Ok((schema, counting.await?)),
            Err(err) => Err(err),
        },
        lines = &mut counting => {
            let lines = lines?;
            scanning.await?.map(|schema| (schema, lines))
        }
    };
    Ok(scanned.map(|(schema, lines)| {
        let size = DataFrameSize {
            width: schema.len(),
            height: height_from_lines(&lines, header),
        };
        (size, schema)
    }))
}

/// The schema of `version`, a stored data frame file with `extension` whose rows are counted from
/// its lines. A CSV's schema is read from its first bytes, fetched on the async runtime. Fails when
/// the store cannot give the bytes, and gives the read's error for content that cannot be parsed.
async fn stored_schema(
    version: &StoredVersion,
    extension: &str,
) -> Result<Result<SchemaRef, OxenError>, OxenError> {
    let extension = extension.to_string();
    if !is_csv(&extension) {
        let version = version.clone();
        return Ok(tasks::spawn_blocking(move || {
            scan_schema(&ByteSource::Stored(&version), Some(&extension)).map(|(_, schema)| schema)
        })
        .await?);
    }
    let sample = version.fetch_head(CSV_SNIFF_SAMPLE_BYTES).await?;
    let dialect = tasks::spawn_blocking(move || {
        CsvDialect::sniff(&ByteSource::Memory(sample), &extension, &DFOpts::empty())
    })
    .await?;
    let dialect = match dialect {
        Ok(dialect) => dialect,
        Err(err) => return Ok(Err(err)),
    };
    let head = csv_head(version, dialect.quote_char).await?;
    Ok(tasks::spawn_blocking(move || {
        scan_df_csv(
            &ByteSource::Memory(head),
            dialect,
            Some(constants::DEFAULT_PAGE_SIZE),
        )?
        .collect_schema()
        .map_err(|err| OxenError::basic_str(format!("{err:?}")))
    })
    .await?)
}

/// The first bytes of `version`, a CSV quoted with `quote_char`, holding every row its schema is
/// inferred from or as many of them as fit in [`MAX_CSV_HEAD_LEN`], or all of it when it is shorter.
async fn csv_head(version: &StoredVersion, quote_char: Option<u8>) -> Result<Bytes, OxenError> {
    let mut head = version.fetch_head(MIN_FETCH).await?;
    while (head.len() as u64) < version.size().min(MAX_CSV_HEAD_LEN) {
        let counted = head.clone();
        let rows = tasks::spawn_blocking(move || {
            count_rows_from_slice_par(
                Buffer::from_owner(counted),
                quote_char,
                None,
                b'\n',
                true,
                0,
                0,
                0,
                false,
            )
        })
        .await?;
        // The last row counted can be cut short, so a row past those inference reads leaves them
        // whole.
        let len = match rows {
            Ok(rows) if rows > CSV_INFER_SCHEMA_LENGTH + 1 => break,
            // Where the rows counted so far put enough of them, with a quarter to spare.
            Ok(rows) if rows > 0 => head.len() * (CSV_INFER_SCHEMA_LENGTH + 2) / rows * 5 / 4,
            // No whole row past the header yet, or compressed bytes cut short, which do not count.
            Ok(_) | Err(_) => 0,
        };
        head = version
            .fetch_head((len.max(2 * head.len()) as u64).min(MAX_CSV_HEAD_LEN))
            .await?;
    }
    Ok(head)
}

/// The bytes to read `version`, a CSV with `extension`, from with `opts`: all of it, or the whole
/// rows at its start when it is large and they hold the page `opts` select. `None` when it is too
/// large to fetch and they do not.
///
/// Scanning a CSV in S3, Polars infers its schema with a chain of small requests before it reads
/// any rows. Do not hand it the schema to skip them: it then splits the file into other batches,
/// and pages of a CSV with unescaped quotes hold other rows than they do read from a local file.
async fn csv_in_memory(
    version: &StoredVersion,
    extension: &str,
    opts: &DFOpts,
) -> Result<Option<Bytes>, OxenError> {
    if version.size() <= MAX_CSV_IN_MEMORY_LEN {
        return Ok(Some(version.fetch_head(version.size()).await?));
    }
    if (opts.first_rows_needed()?).is_none_or(|rows| rows > CSV_INFER_SCHEMA_LENGTH) {
        return Ok(None);
    }
    let head = version.fetch_head(CSV_FIRST_ROWS_LEN).await?;
    let extension = extension.to_string();
    let opts = opts.clone();
    tasks::spawn_blocking(move || {
        let source = ByteSource::Memory(head.clone());
        let dialect = CsvDialect::sniff(&source, &extension, &opts)?;
        let lines = CountLines::new(dialect.quote_char, b'\n', None);
        // Polars skips the blank lines above the header, which is a line too.
        let header_at = (head.iter())
            .position(|byte| !matches!(byte, b'\n' | b'\r'))
            .unwrap_or(head.len());
        let inferred_rows = &head[header_at..head.len().min(CSV_INFERRED_ROWS_LEN).max(header_at)];
        if lines.count_rows(inferred_rows, false).0 <= CSV_INFER_SCHEMA_LENGTH + 1 {
            return Ok(None);
        }
        // Nothing past the page's batch is needed, but Polars fails a read that parses a row cut
        // short inside a quoted field.
        let (_, rows_end) = lines.count_rows(&head, false);
        Ok(Some(head.slice(..rows_end)))
    })
    .await?
}

fn scan_df_jsonl(source: &ByteSource, n_rows: Option<usize>) -> Result<LazyFrame, OxenError> {
    // Polars' JSON lines scan expands any path it is given as a glob pattern, so a path is scanned
    // as the file it names, opened.
    let sources = match source {
        ByteSource::Path(path) => ScanSource::File(Arc::new(
            File::open(path).map_err(|err| OxenError::file_open_error(path, err))?,
        ))
        .into_sources(),
        ByteSource::Memory(_) | ByteSource::Stored(_) => source.scan_sources()?,
    };
    lazy_jsonl_reader(sources)
        .with_cloud_options(source.cloud_options())
        .with_n_rows(n_rows)
        .finish()
        .map_err(|_| OxenError::internal_error(format!("{READ_ERROR}: {source:?}")))
}

fn scan_df_parquet(source: &ByteSource, n_rows: Option<usize>) -> Result<LazyFrame, OxenError> {
    parquet_footer::rows(source.open()?)?;
    let args = ScanArgsParquet {
        n_rows,
        hive_options: source.hive_options(),
        cloud_options: source.cloud_options(),
        glob: false,
        ..Default::default()
    };
    LazyFrame::scan_parquet_sources(source.scan_sources()?, args).map_err(|_| {
        OxenError::internal_error(format!(
            "Error scanning parquet file {READ_ERROR}: {source:?}"
        ))
    })
}

fn scan_df_arrow(source: &ByteSource, n_rows: Option<usize>) -> Result<LazyFrame, OxenError> {
    ipc_layout::rows(source.open()?)?;
    LazyFrame::scan_ipc_sources(
        source.scan_sources()?,
        IpcScanOptions::default(),
        UnifiedScanArgs {
            hive_options: source.hive_options(),
            ..ipc_scan_args(n_rows, source.cloud_options())
        },
    )
    .map_err(|_| OxenError::internal_error(format!("{READ_ERROR}: {source:?}")))
}

pub async fn add_col_lazy(
    df: LazyFrame,
    name: &str,
    val: &str,
    dtype: &str,
    at: Option<usize>,
) -> Result<LazyFrame, OxenError> {
    let mut df = match tasks::spawn_blocking(move || -> Result<DataFrame, OxenError> {
        df.collect()
            .map_err(|e| OxenError::basic_str(format!("{e:?}")))
    })
    .await?
    {
        Ok(df) => df,
        Err(e) => return Err(OxenError::basic_str(format!("{e:?}"))),
    };

    let dtype = DataType::from_string(dtype).to_polars();

    let column = Series::new_empty(PlSmallStr::from_str(name), &dtype);
    let column = column
        .extend_constant(val_from_str_and_dtype(val, &dtype), df.height())
        .map_err(|e| OxenError::basic_str(format!("{e:?}")))?;
    if let Some(at) = at {
        df.insert_column(at, column.into_column())
            .map_err(|e| OxenError::basic_str(format!("{e:?}")))?;
    } else {
        df.with_column(column.into_column())
            .map_err(|e| OxenError::basic_str(format!("{e:?}")))?;
    }
    let df = df.lazy();
    Ok(df)
}

pub fn add_col(
    mut df: DataFrame,
    name: &str,
    val: &str,
    dtype: &str,
) -> Result<DataFrame, OxenError> {
    let dtype = DataType::from_string(dtype).to_polars();

    let column = Series::new_empty(PlSmallStr::from_str(name), &dtype);
    let column = column
        .extend_constant(val_from_str_and_dtype(val, &dtype), df.height())
        .map_err(|e| OxenError::basic_str(format!("{e:?}")))?;
    df.with_column(column.into_column())
        .map_err(|e| OxenError::basic_str(format!("{e:?}")))?;
    Ok(df)
}

pub async fn add_row(df: LazyFrame, data: String) -> Result<LazyFrame, OxenError> {
    let df = match tasks::spawn_blocking(move || -> Result<DataFrame, OxenError> {
        df.collect()
            .map_err(|e| OxenError::basic_str(format!("{e:?}")))
    })
    .await?
    {
        Ok(df) => df,
        Err(e) => return Err(OxenError::basic_str(format!("{e:?}"))),
    };

    let new_row = row_from_str_and_schema(data, df.schema())?;
    log::debug!("add_row og df: {df:?}");
    log::debug!("add_row new_row: {new_row:?}");
    let df = df
        .vstack(&new_row)
        .map_err(|e| OxenError::basic_str(format!("{e:?}")))?
        .lazy();
    Ok(df)
}

pub fn n_duped_rows(df: &DataFrame, cols: &[&str]) -> Result<u64, OxenError> {
    let cols = cols
        .iter()
        .map(|c| PlSmallStr::from_str(c))
        .collect::<Vec<PlSmallStr>>();
    let dupe_mask = df.select(cols)?.is_duplicated()?;
    let n_dupes = dupe_mask.sum().unwrap() as u64; // Can unwrap - sum implemented for boolean
    Ok(n_dupes)
}

pub fn row_from_str_and_schema(
    data: impl AsRef<str>,
    schema: &SchemaRef,
) -> Result<DataFrame, OxenError> {
    if serde_json::from_str::<Value>(data.as_ref()).is_ok() {
        return parse_str_to_df(data);
    }

    let values: Vec<&str> = data.as_ref().split(',').collect();

    if values.len() != schema.len() {
        return Err(OxenError::basic_str(format!(
            "Error: Added row must have same number of columns as df\nRow columns: {}\ndf columns: {}",
            values.len(),
            schema.len()
        )));
    }

    let mut vec: Vec<Column> = Vec::new();

    for ((name, dtype), value) in schema.iter_names_and_dtypes().zip(values) {
        let typed_val = val_from_str_and_dtype(value, dtype);
        match Series::from_any_values_and_dtype(name.clone(), &[typed_val], dtype, false) {
            Ok(series) => {
                vec.push(Column::Series(series.into()));
            }
            Err(err) => {
                return Err(OxenError::basic_str(format!("Error parsing json: {err}")));
            }
        }
    }

    let df = DataFrame::new_infer_height(vec)?;

    Ok(df)
}

pub fn parse_str_to_df(data: impl AsRef<str>) -> Result<DataFrame, OxenError> {
    let data = data.as_ref();

    if data == "{}" {
        return Ok(DataFrame::default());
    }

    let cursor = Cursor::new(data.as_bytes());

    let reader = JsonReader::new(cursor).with_json_format(JsonFormat::JsonLines);

    match reader.finish() {
        Ok(df) => Ok(df),
        Err(err) => Err(OxenError::basic_str(format!("Error parsing json: {err}"))),
    }
}

/// A data frame of the row `data`. Fails without decoding a row that would fill more than
/// `constants::MAX_JSON_CELLS` cells.
pub fn parse_json_to_df(data: &serde_json::Value) -> Result<DataFrame, OxenError> {
    let data = serde_json::to_string(data)?;
    json_cells::check(data.as_bytes())?;
    parse_str_to_df(data)
}

fn val_from_str_and_dtype<'a>(s: &'a str, dtype: &polars::prelude::DataType) -> AnyValue<'a> {
    match dtype {
        polars::prelude::DataType::Boolean => {
            AnyValue::Boolean(s.parse::<bool>().expect("val must be bool"))
        }
        polars::prelude::DataType::UInt8 => AnyValue::UInt8(s.parse::<u8>().expect("must be u8")),
        polars::prelude::DataType::UInt16 => {
            AnyValue::UInt16(s.parse::<u16>().expect("must be u16"))
        }
        polars::prelude::DataType::UInt32 => {
            AnyValue::UInt32(s.parse::<u32>().expect("must be u32"))
        }
        polars::prelude::DataType::UInt64 => {
            AnyValue::UInt64(s.parse::<u64>().expect("must be u64"))
        }
        polars::prelude::DataType::Int8 => AnyValue::Int8(s.parse::<i8>().expect("must be i8")),
        polars::prelude::DataType::Int16 => AnyValue::Int16(s.parse::<i16>().expect("must be i16")),
        polars::prelude::DataType::Int32 => AnyValue::Int32(s.parse::<i32>().expect("must be i32")),
        polars::prelude::DataType::Int64 => AnyValue::Int64(s.parse::<i64>().expect("must be i64")),
        polars::prelude::DataType::Float32 => {
            AnyValue::Float32(s.parse::<f32>().expect("must be f32"))
        }
        polars::prelude::DataType::Float64 => {
            AnyValue::Float64(s.parse::<f64>().expect("must be f64"))
        }
        polars::prelude::DataType::String => AnyValue::String(s),
        polars::prelude::DataType::Null => AnyValue::Null,
        _ => panic!("Currently do not support data type {dtype}"),
    }
}

fn val_from_df_and_filter<'a>(
    df: &mut LazyFrame,
    filter: &'a DFFilterVal,
) -> Result<AnyValue<'a>, OxenError> {
    // Resolving the schema collects metadata; for a cloud-backed frame this is real S3 IO, so
    // propagate the error rather than panicking on a transient failure.
    let schema = df.collect_schema()?;
    if let Some(value) = schema.iter_fields().find(|f| f.name == filter.field) {
        Ok(val_from_str_and_dtype(&filter.value, value.dtype()))
    } else {
        log::error!("Unknown field {:?}", filter.field);
        Ok(AnyValue::Null)
    }
}

fn lit_from_any(value: &AnyValue) -> Expr {
    match value {
        AnyValue::Boolean(val) => lit(*val),
        AnyValue::Float64(val) => lit(*val),
        AnyValue::Float32(val) => lit(*val),
        AnyValue::Int64(val) => lit(*val),
        AnyValue::Int32(val) => lit(*val),
        AnyValue::String(val) => lit(*val),
        AnyValue::StringOwned(val) => lit(val.to_string()),
        val => panic!("Unknown data type for [{val}] to create literal"),
    }
}

fn filter_from_val(df: &mut LazyFrame, filter: &DFFilterVal) -> Result<Expr, OxenError> {
    let val = val_from_df_and_filter(df, filter)?;
    let val = lit_from_any(&val);
    Ok(match filter.op {
        DFFilterOp::EQ => col(&filter.field).eq(val),
        DFFilterOp::GT => col(&filter.field).gt(val),
        DFFilterOp::LT => col(&filter.field).lt(val),
        DFFilterOp::GTE => col(&filter.field).gt_eq(val),
        DFFilterOp::LTE => col(&filter.field).lt_eq(val),
        DFFilterOp::NEQ => col(&filter.field).neq(val),
    })
}

fn filter_df(mut df: LazyFrame, filter: &DFFilterExp) -> Result<LazyFrame, OxenError> {
    log::debug!("Got filter: {filter:?}");
    if filter.vals.is_empty() {
        return Ok(df);
    }

    let mut vals = filter.vals.iter();
    let mut expr: Expr = filter_from_val(&mut df, vals.next().unwrap())?;
    for op in &filter.logical_ops {
        let chain_expr: Expr = filter_from_val(&mut df, vals.next().unwrap())?;

        match op {
            DFLogicalOp::AND => expr = expr.and(chain_expr),
            DFLogicalOp::OR => expr = expr.or(chain_expr),
        }
    }

    Ok(df.filter(expr))
}

fn unique_df(df: LazyFrame, columns: Vec<String>) -> Result<LazyFrame, OxenError> {
    log::debug!("Got unique: {columns:?}");
    Ok(df.unique(
        Some(by_name(columns, true, false)),
        UniqueKeepStrategy::First,
    ))
}

fn unique_count_df(df: LazyFrame, columns: Vec<String>) -> Result<LazyFrame, OxenError> {
    log::debug!("Got unique_count: {columns:?}");
    let group_by_cols: Vec<Expr> = columns.iter().map(col).collect();
    Ok(df.group_by(group_by_cols).agg([len().alias("count")]))
}

pub async fn transform(df: DataFrame, opts: DFOpts) -> Result<DataFrame, OxenError> {
    let df = transform_lazy(df.lazy(), opts.clone()).await?;
    tasks::spawn_blocking(move || -> Result<DataFrame, OxenError> {
        Ok(transform_slice_lazy(df, &opts)?.collect()?)
    })
    .await?
}

pub async fn transform_lazy(mut df: LazyFrame, opts: DFOpts) -> Result<LazyFrame, OxenError> {
    // INVARIANT: this runs on the caller's async runtime. Any eager Polars work added below
    // (`.collect()` / `.collect_schema()`) must run inside `spawn_blocking` (see the filter and
    // take branches): a cloud-backed `LazyFrame` drives `block_in_place`, which panics on the
    // server's current-thread runtime.
    log::debug!("transform_lazy Got transform ops {opts:?}");
    if let Some(vstack) = opts.clone().vstack {
        log::debug!("transform_lazy Got files to stack {vstack:?}");
        let mut frames = vec![df];
        for path in vstack.iter() {
            let empty_opts = DFOpts::empty();
            let extension = path.extension().and_then(OsStr::to_str).ok_or_else(|| {
                OxenError::basic_str(format!("Cannot vstack file without extension: {path:?}"))
            })?;

            let new_df = _read_lazy_df_with_extension(path.clone(), extension, &empty_opts).await?;
            frames.push(new_df);
        }
        df = concat(frames, Default::default())
            .map_err(|e| OxenError::basic_str(format!("{e:?}")))?;
    }

    if let Some(col_vals) = opts.add_col_vals()? {
        df = add_col_lazy(
            df,
            &col_vals.name,
            &col_vals.value,
            &col_vals.dtype,
            opts.at,
        )
        .await?;
    }

    if let Some(data) = &opts.add_row {
        df = add_row(df, data.to_owned()).await?;
    }

    match opts.get_filter() {
        Ok(filter) => {
            if let Some(filter) = filter {
                // `filter_df` resolves the frame schema (`collect_schema`) to build the predicate;
                // run it off the async runtime so a cloud frame doesn't block_in_place-panic.
                df = tasks::spawn_blocking(move || filter_df(df, &filter)).await??;
            }
        }
        Err(err) => {
            log::error!("Could not parse filter: {err}");
        }
    }

    if let Some(sql) = opts.sql.clone()
        && let Some(repo_dir) = opts.repo_dir.as_ref()
    {
        let repo = LocalRepository::from_dir(repo_dir)?;
        df = sql::query_df_from_repo(sql, &repo, &opts.path.clone().unwrap_or_default(), &opts)
            .await?
            .lazy();
    }

    if opts.should_randomize {
        log::debug!("transform_lazy randomizing df");
        let shuffle_col = "__oxen_shuffle";
        df = df
            .with_row_index(shuffle_col, None)
            .with_column(col(shuffle_col).shuffle(Some(rand::random())))
            .sort([shuffle_col], Default::default())
            .drop(by_name([shuffle_col], true, false));
    }

    if let Some(columns) = opts.unique_columns() {
        df = unique_df(df, columns)?;
    }

    if let Some(columns) = opts.unique_count_columns() {
        df = unique_count_df(df, columns)?;
    }

    if let Some(sort_by) = &opts.sort_by {
        df = df.sort([sort_by], Default::default());
    }

    if opts.should_reverse {
        df = df.reverse();
    }

    if let Some(columns) = opts.columns_names()
        && !columns.is_empty()
    {
        log::debug!("transform_lazy selecting columns: {columns:?}");
        let cols = columns.iter().map(col).collect::<Vec<Expr>>();
        df = df.select(&cols);
    }

    if let Some(names) = &opts.rename_col {
        if names.contains(":") {
            let parts = names.split(":").collect::<Vec<&str>>();
            let old_name = parts[0];
            let new_name = parts[1];

            if old_name.is_empty() || new_name.is_empty() {
                log::error!("Invalid rename_col format: old name and new name cannot be empty");
                return Err(OxenError::basic_str(format!(
                    "Invalid rename_col format `{names}`"
                )));
            }

            df = df.rename([old_name], [new_name], true);
        } else {
            log::error!("Invalid rename_col format: {names}");
            return Err(OxenError::basic_str(format!(
                "Invalid rename_col format '{names}', expected 'old_name:new_name'"
            )));
        }
    }

    // These ops should be the last ops since they depends on order
    if let Some(indices) = opts.take_indices()? {
        // `take` collects the frame, so run it off the async runtime: a cloud frame's collect
        // drives Polars `block_in_place`, which panics on the server's current-thread runtime.
        // Mirrors the spawn_blocking-wrapped collects in `add_col_lazy`/`add_row`.
        let df_to_take = df.clone();
        let new_df = tasks::spawn_blocking(move || take(df_to_take, indices)).await??;
        df = new_df.lazy();
    }
    Ok(df)
}

// Separate out slice transform because it needs to be done after other transforms
pub fn transform_slice_lazy(mut df: LazyFrame, opts: &DFOpts) -> Result<LazyFrame, OxenError> {
    // Maybe slice it up
    df = slice(df, opts)?;
    df = head(df, opts);
    df = tail(df, opts);

    if let Some(item) = opts.column_at()? {
        // `collect` is real S3 IO for a cloud-backed frame, and col/index come from user input;
        // propagate errors rather than panicking via `unwrap`.
        let full_df = df.collect()?;
        let value = full_df.column(&item.col)?.get(item.index)?;
        let s1 = Column::Series(Series::new(PlSmallStr::from_str(""), &[value]).into());
        let df = DataFrame::new_infer_height(vec![s1])?;
        return Ok(df.lazy());
    }

    log::debug!("transform_slice_lazy before collect");
    Ok(df)
}

pub fn strip_excluded_cols(df: DataFrame) -> Result<DataFrame, OxenError> {
    let schema = df.schema();
    let excluded_cols = EXCLUDE_OXEN_COLS
        .iter()
        .map(|c| c.to_string())
        .collect::<HashSet<String>>();
    let fields = schema
        .iter_fields()
        .map(|f| f.name.to_string())
        .collect::<Vec<String>>();
    let select_cols = fields
        .iter()
        .filter(|c| !excluded_cols.contains(*c))
        .map(|c| c.to_string())
        .collect::<Vec<String>>();
    let cols = select_cols.iter().map(col).collect::<Vec<Expr>>();
    let result = df.lazy().select(&cols).collect();
    result.map_err(|e| OxenError::basic_str(format!("{e:?}")))
}

fn head(df: LazyFrame, opts: &DFOpts) -> LazyFrame {
    if let Some(head) = opts.head {
        df.slice(0, head as u32)
    } else {
        df
    }
}

fn tail(df: LazyFrame, opts: &DFOpts) -> LazyFrame {
    if let Some(tail) = opts.tail {
        df.slice(-(tail as i64), tail as u32)
    } else {
        df
    }
}

// `SliceRange` enforces `0 <= start < end` at construction, so there is no unusable range to
// reject.
fn slice(df: LazyFrame, opts: &DFOpts) -> Result<LazyFrame, OxenError> {
    log::debug!("SLICE {:?}", opts.slice);
    let Some(range) = opts.slice_indices()? else {
        return Ok(df);
    };
    log::debug!("SLICE with indices {range}");
    Ok(df.slice(range.start, range.row_count()))
}

pub fn df_add_row_num(df: DataFrame) -> Result<DataFrame, OxenError> {
    df.with_row_index(PlSmallStr::from_str(constants::ROW_NUM_COL_NAME), Some(0))
        .map_err(|e| OxenError::basic_str(format!("{e:?}")))
}

pub fn df_add_row_num_starting_at(df: DataFrame, start: u32) -> Result<DataFrame, OxenError> {
    df.with_row_index(
        PlSmallStr::from_str(constants::ROW_NUM_COL_NAME),
        Some(start),
    )
    .map_err(|e| OxenError::basic_str(format!("{e:?}")))
}

pub fn any_val_to_bytes(value: &AnyValue) -> Vec<u8> {
    match value {
        AnyValue::Null => Vec::<u8>::new(),
        AnyValue::Int64(val) => val.to_le_bytes().to_vec(),
        AnyValue::Int32(val) => val.to_le_bytes().to_vec(),
        AnyValue::Int8(val) => val.to_le_bytes().to_vec(),
        AnyValue::Float32(val) => val.to_le_bytes().to_vec(),
        AnyValue::Float64(val) => val.to_le_bytes().to_vec(),
        AnyValue::String(val) => val.as_bytes().to_vec(),
        AnyValue::StringOwned(val) => val.as_bytes().to_vec(),
        AnyValue::Boolean(val) => vec![if *val { 1 } else { 0 }],
        // TODO: handle rows with lists...
        // AnyValue::List(val) => {
        //     match val.dtype() {
        //         DataType::Int32 => {},
        //         DataType::Float32 => {},
        //         DataType::String => {},
        //         DataType::UInt8 => {},
        //         x => panic!("unable to parse list with value: {} and type: {:?}", x, x.inner_dtype())
        //     }
        // },
        AnyValue::Datetime(val, TimeUnit::Milliseconds, _) => val.to_le_bytes().to_vec(),
        _ => value.to_string().as_bytes().to_vec(),
    }
}

pub fn any_val_to_json(value: AnyValue) -> Value {
    match value {
        AnyValue::Null => Value::Null,
        AnyValue::Boolean(b) => Value::Bool(b),
        AnyValue::Int32(n) => json!(n),
        AnyValue::Int64(n) => json!(n),
        AnyValue::Float32(f) => json!(f),
        AnyValue::Float64(f) => json!(f),
        AnyValue::String(s) => Value::String(s.to_string()),
        AnyValue::StringOwned(s) => Value::String(s.to_string()),
        AnyValue::List(l) => series_to_json_array(&l),
        AnyValue::StructOwned(s) => {
            let mut map = serde_json::Map::new();

            let values = &s.0; // &Vec<AnyValue<'_>>
            let fields = &s.1; // &Vec<Field>

            for (i, field) in fields.iter().enumerate() {
                if let Some(value) = values.get(i) {
                    let field_name = field.name();
                    let field_json = any_val_to_json(value.clone());

                    map.insert(field_name.to_string(), field_json);
                }
            }

            Value::Object(map)
        }
        AnyValue::Struct(_len, struct_array, fields) => struct_array_to_json(struct_array, fields),

        other => panic!("Unsupported dtype in JSON conversion: {other:?}"),
    }
}

fn series_to_json_array(series: &polars::prelude::Series) -> Value {
    let mut array = Vec::with_capacity(series.len());
    for i in 0..series.len() {
        let val = series.get(i).unwrap_or(AnyValue::Null);
        array.push(any_val_to_json(val));
    }
    Value::Array(array)
}

fn struct_array_to_json(
    struct_array: &polars::prelude::StructArray,
    fields: &[polars::prelude::Field],
) -> Value {
    match DataFrame::try_from(struct_array.clone()) {
        Ok(df) => {
            let mut rows = Vec::with_capacity(df.height());
            for i in 0..df.height() {
                let mut map = serde_json::Map::new();
                for col in df.columns() {
                    let val = col.get(i).unwrap_or(AnyValue::Null);
                    map.insert(col.name().to_string(), any_val_to_json(val));
                }
                rows.push(Value::Object(map));
            }
            Value::Array(rows)
        }
        Err(e) => {
            log::warn!("Failed to convert StructArray to DataFrame: {e:?}");
            let mut map = serde_json::Map::new();
            for (i, field) in fields.iter().enumerate() {
                if let Some(values) = struct_array.values().get(i) {
                    let len = values.len();
                    if len > 0 {
                        let val_str = format!("{values:?}");
                        // Look for actual URL or string content
                        if let Some(start) = val_str.find("https://") {
                            // Extract URL starting from https://
                            let rest = &val_str[start..];
                            if let Some(end) = rest.find('"').or(rest.find(']')) {
                                let url = &rest[..end];
                                map.insert(
                                    field.name().to_string(),
                                    Value::String(url.to_string()),
                                );
                                continue;
                            }
                        } else if let Some(start) = val_str.find("http://") {
                            let rest = &val_str[start..];
                            if let Some(end) = rest.find('"').or(rest.find(']')) {
                                let url = &rest[..end];
                                map.insert(
                                    field.name().to_string(),
                                    Value::String(url.to_string()),
                                );
                                continue;
                            }
                        }
                    }
                }
                map.insert(field.name().to_string(), Value::Null);
            }
            if map.is_empty() {
                Value::Null
            } else {
                Value::Object(map)
            }
        }
    }
}

fn polars_time_unit_to_duckdb(tu: TimeUnit) -> duckdb::types::TimeUnit {
    match tu {
        TimeUnit::Nanoseconds => duckdb::types::TimeUnit::Nanosecond,
        TimeUnit::Microseconds => duckdb::types::TimeUnit::Microsecond,
        TimeUnit::Milliseconds => duckdb::types::TimeUnit::Millisecond,
    }
}

pub fn value_to_tosql(value: AnyValue) -> Box<dyn ToSql> {
    match value {
        AnyValue::String(s) => Box::new(s.to_string()),
        AnyValue::StringOwned(s) => Box::new(s.to_string()),
        AnyValue::Int32(n) => Box::new(n),
        AnyValue::Int64(n) => Box::new(n),
        AnyValue::Float32(f) => Box::new(f),
        AnyValue::Float64(f) => Box::new(f),
        AnyValue::Boolean(b) => Box::new(b),
        AnyValue::Null => Box::new(None::<i32>),
        AnyValue::Datetime(val, tu, _tz) => Box::new(duckdb::types::Value::Timestamp(
            polars_time_unit_to_duckdb(tu),
            val,
        )),
        AnyValue::DatetimeOwned(val, tu, _tz) => Box::new(duckdb::types::Value::Timestamp(
            polars_time_unit_to_duckdb(tu),
            val,
        )),
        AnyValue::List(l) => Box::new(series_to_json_array(&l).to_string()),
        AnyValue::StructOwned(s) => {
            let json_value = any_val_to_json(AnyValue::StructOwned(s));
            Box::new(json_value.to_string())
        }
        other => panic!("Unsupported dtype: {other:?}"),
    }
}

pub fn df_hash_rows(df: DataFrame) -> Result<DataFrame, OxenError> {
    let num_rows = df.height() as i64;

    let mut col_names = vec![];
    let schema = df.schema();
    for field in schema.iter_fields() {
        col_names.push(col(field.name().clone()));
    }
    // println!("Hashing: {:?}", col_names);
    // println!("{:?}", df);

    let df = df
        .lazy()
        .select([
            all().as_expr(),
            as_struct(col_names)
                .apply(
                    move |s| {
                        // log::debug!("s: {:?}", s);

                        let pb = ProgressBar::new(num_rows as u64);
                        // downcast to struct
                        let ca = s.struct_()?;
                        let s_a = &ca.fields_as_series();
                        let num_rows = s_a[0].len();

                        let mut hashes = vec![];
                        for i in 0..num_rows {
                            // log::debug!("row: {:?}", i);
                            let mut buffer: Vec<u8> = vec![];
                            for series in s_a.iter() {
                                let elem = series.get(i).unwrap();
                                // log::debug!("column: {:?} elem: {:?}", j, elem);
                                let mut elem_bytes = any_val_to_bytes(&elem);
                                buffer.append(&mut elem_bytes);
                            }
                            pb.inc(1);
                            let result = hasher::hash_buffer(&buffer);
                            hashes.push(result);
                        }
                        pb.finish_and_clear();

                        Ok(Column::Series(
                            Series::new(PlSmallStr::from_str(""), hashes).into(),
                        ))
                    },
                    string_field,
                )
                .alias(constants::ROW_HASH_COL_NAME),
        ])
        .collect()
        .unwrap();
    log::debug!("Hashed rows: {df}");
    Ok(df)
}

/// The output field of an expression that produces strings.
pub(crate) fn string_field(_: &Schema, field: &Field) -> PolarsResult<Field> {
    Ok(Field::new(field.name().clone(), PolarsDataType::String))
}

// Maybe pass in fields here?
pub fn df_hash_rows_on_cols(
    df: DataFrame,
    hash_fields: &[String],
    out_col_name: &str,
) -> Result<DataFrame, PolarsError> {
    let num_rows = df.height() as i64;

    log::debug!("df_hash_rows_on_cols df is {df:?}");
    log::debug!("df_hash_rows_on_cols hash_fields is {hash_fields:?}");
    log::debug!("df_hash_rows_on_cols out_col_name is {out_col_name:?}");

    // Create a vector to store columns to be hashed
    let col_names = df
        .schema()
        .iter_fields()
        .filter_map(|field| {
            let field_name = field.name();
            if hash_fields.contains(&field_name.to_string()) {
                Some(col(field_name.clone()))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    // This is to allow asymmetric target hashing for added / removed cols in default behavior
    if col_names.is_empty() {
        let null_string_col = lit(Null {}).alias(out_col_name);
        return df.lazy().with_column(null_string_col).collect();
    }

    // Continue as before
    let df = df
        .lazy()
        .select([
            all().as_expr(),
            as_struct(col_names)
                .apply(
                    move |s| {
                        let pb = ProgressBar::new(num_rows as u64);
                        // downcast to struct
                        let ca = s.struct_()?;
                        let s_a = &ca.fields_as_series();
                        let num_rows = s_a[0].len();

                        let mut hashes = vec![];
                        for i in 0..num_rows {
                            // log::debug!("row: {:?}", i);
                            let mut buffer: Vec<u8> = vec![];
                            for series in s_a.iter() {
                                let elem = series.get(i).unwrap();
                                // log::debug!("\telem: {:?}", elem);
                                let mut elem_bytes = any_val_to_bytes(&elem);
                                buffer.append(&mut elem_bytes);
                            }
                            pb.inc(1);
                            let result = hasher::hash_buffer(&buffer);
                            hashes.push(result);
                        }
                        pb.finish_and_clear();

                        Ok(Column::Series(
                            Series::new(PlSmallStr::from_str(""), hashes).into(),
                        ))
                    },
                    string_field,
                )
                .alias(out_col_name),
        ])
        .collect()?;
    log::debug!("Hashed rows: {df}");
    Ok(df)
}

#[derive(Clone, Copy)]
struct CsvDialect {
    delimiter: u8,
    quote_char: Option<u8>,
}

/// Parse the user-specified CSV delimiter/quote overrides from `DFOpts`. Either may be `None`, in
/// which case that value is sniffed from the data instead.
fn parse_user_csv_opts(opts: &DFOpts) -> Result<(Option<u8>, Option<u8>), OxenError> {
    let user_delimiter = match &opts.delimiter {
        Some(delimiter) => {
            if delimiter.len() != 1 {
                return Err(OxenError::InvalidDelimiter);
            }
            Some(delimiter.as_bytes()[0])
        }
        None => None,
    };

    let user_quote = match opts.quote_char.as_ref() {
        Some(s) => {
            let b = s.as_bytes();
            if !b.is_empty() {
                Some(b[0])
            } else {
                return Err(OxenError::InvalidQuoteChar);
            }
        }
        None => None,
    };

    Ok((user_delimiter, user_quote))
}

impl CsvDialect {
    /// The dialect of `source`, a CSV with `extension`, whose fields a TSV delimits with tabs. The
    /// delimiter and quote character `opts` sets win over the sniffed ones.
    fn sniff(source: &ByteSource, extension: &str, opts: &DFOpts) -> Result<Self, OxenError> {
        let (user_delimiter, user_quote) = parse_user_csv_opts(opts)?;
        let dialect = match user_delimiter {
            Some(delimiter) if user_quote.is_some() => Self {
                delimiter,
                quote_char: user_quote,
            },
            _ => Self::from_sniffed(source.sniff()?, user_delimiter, user_quote),
        };
        Ok(match extension {
            "tsv" => Self {
                delimiter: b'\t',
                ..dialect
            },
            _ => dialect,
        })
    }

    /// Combine sniffer output with the user overrides into a final dialect, falling back to RFC
    /// 4180 defaults when sniffing failed.
    fn from_sniffed(
        sniffed: Option<SniffedCsv>,
        user_delimiter: Option<u8>,
        user_quote: Option<u8>,
    ) -> Self {
        match sniffed {
            Some(metadata) => {
                log::debug!("Sniffed csv dialect: {:?}", metadata.dialect);
                Self {
                    delimiter: user_delimiter.unwrap_or(metadata.dialect.delimiter),
                    quote_char: user_quote.or_else(|| Some(sniffed_quote(&metadata))),
                }
            }
            None => Self {
                delimiter: user_delimiter.unwrap_or(DEFAULT_DELIMITER),
                quote_char: user_quote.or(Some(DEFAULT_QUOTE_CHAR)),
            },
        }
    }
}

const DEFAULT_QUOTE_CHAR: u8 = b'"';
const DEFAULT_DELIMITER: u8 = b',';

/// Never disable quoting from the sniffer: extract the detected
/// quote char or fall back to the RFC 4180 double-quote default.
fn sniffed_quote(metadata: &qsv_sniffer::metadata::Metadata) -> u8 {
    match metadata.dialect.quote {
        qsv_sniffer::metadata::Quote::Some(ch) => ch,
        qsv_sniffer::metadata::Quote::None => DEFAULT_QUOTE_CHAR,
    }
}

pub async fn read_df(path: impl AsRef<Path>, opts: DFOpts) -> Result<DataFrame, OxenError> {
    log::debug!("Reading df with path: {:?}", path.as_ref());
    let path = path.as_ref();
    if !path.exists() {
        return Err(OxenError::path_does_not_exist(path));
    }

    let extension = path.extension().and_then(OsStr::to_str);

    if let Some(extension) = extension {
        read_df_with_extension(path, extension, &opts).await
    } else {
        let err =
            format!("Could not load data frame with path: {path:?} and extension: {extension:?}");
        Err(OxenError::basic_str(err))
    }
}

/// Read a tabular file from a local filesystem path. For version files held by a `VersionStore`,
/// use [`read_version_df`] instead so access goes through the store's byte interface.
pub async fn read_df_with_extension(
    path: &Path,
    extension: &str,
    opts: &DFOpts,
) -> Result<DataFrame, OxenError> {
    let df_lazy = _read_lazy_df_with_extension(path.to_path_buf(), extension, opts).await?;
    collect_with_opts(df_lazy, opts.clone()).await
}

async fn _read_lazy_df_with_extension(
    path: PathBuf,
    extension: &str,
    opts: &DFOpts,
) -> Result<LazyFrame, OxenError> {
    let extension = extension.to_string();
    let opts_clone = opts.clone();

    tasks::spawn_blocking(move || {
        if !path.exists() {
            return Err(OxenError::entry_does_not_exist(&path));
        }

        scan_df_with_extension(
            &ByteSource::Path(&path),
            Some(&extension),
            &opts_clone,
            None,
        )
    })
    .await
    .map_err(|e| OxenError::basic_str(format!("Task panicked: {e}")))?
}

/// Apply any `DFOpts` transform to a lazy frame and collect it into a `DataFrame` off the async
/// runtime. Shared by the local and S3 read paths. The IO-bearing transform pipeline
/// (`transform_lazy`) runs on the caller's runtime; the eager slice and the final collect then
/// share one `spawn_blocking` so a cloud-backed frame's collect never drives `block_in_place` on
/// the server's current-thread runtime.
pub(crate) async fn collect_with_opts(
    df_lazy: LazyFrame,
    opts: DFOpts,
) -> Result<DataFrame, OxenError> {
    if opts.has_transform() {
        let transformed = transform_lazy(df_lazy, opts.clone()).await?;
        tasks::spawn_blocking(move || {
            transform_slice_lazy(transformed, &opts)?
                .collect()
                .map_err(OxenError::from)
        })
        .await?
    } else {
        tasks::spawn_blocking(move || df_lazy.collect().map_err(OxenError::from)).await?
    }
}

/// Head bytes a CSV/TSV dialect is sniffed from. qsv_sniffer reads whole lines and stops
/// once the cumulative size passes its 16 KiB default sample, so it normally inspects ~16 KiB; the
/// extra headroom here covers wide rows. If we have trouble sniffing wide rows, we can try
/// increasing this value.
const CSV_SNIFF_SAMPLE_BYTES: u64 = 64 * 1024;

/// Read the tabular version file `hash`, `size` bytes long, with `extension`.
pub async fn read_version_df(
    version_store: &Arc<dyn VersionStore>,
    hash: MerkleHash,
    size: u64,
    extension: &str,
    opts: &DFOpts,
) -> Result<DataFrame, OxenError> {
    let df_lazy = match version_store.version_location(&hash.to_string()).await? {
        VersionLocation::Local(path) => _read_lazy_df_with_extension(path, extension, opts).await?,
        VersionLocation::S3 {
            url,
            region,
            endpoint_url,
        } => {
            let version = StoredVersion::new(
                Arc::clone(version_store),
                hash,
                size,
                url,
                &region,
                endpoint_url.as_deref(),
            )
            .await?;
            let in_memory = if is_csv(extension) {
                csv_in_memory(&version, extension, opts).await?
            } else {
                None
            };
            let extension = extension.to_string();
            let scan_opts = opts.clone();
            tasks::spawn_blocking(move || {
                let source = match in_memory {
                    Some(bytes) => ByteSource::Memory(bytes),
                    None => ByteSource::Stored(&version),
                };
                scan_df_with_extension(&source, Some(&extension), &scan_opts, None)
            })
            .await??
        }
    };
    collect_with_opts(df_lazy, opts.clone()).await
}

/// Scan arguments for an IPC file, reading at most `n_rows` rows from its start.
fn ipc_scan_args(n_rows: Option<usize>, cloud_options: Option<CloudOptions>) -> UnifiedScanArgs {
    UnifiedScanArgs {
        cloud_options,
        cache: true,
        pre_slice: n_rows.map(|len| Slice::Positive { offset: 0, len }),
        glob: false,
        ..Default::default()
    }
}

/// Read a version file by hash whose extension isn't known to the caller, resolving it from the
/// committed file node. Version files are content-addressed (stored as `.../data`), so the
/// extension never comes from the stored object itself.
pub async fn maybe_read_version_df(
    repo: &LocalRepository,
    version_store: &Arc<dyn VersionStore>,
    hash: &str,
    path: impl AsRef<Path>,
    commit_id: &str,
    opts: &DFOpts,
) -> Result<DataFrame, OxenError> {
    let commit = repositories::commits::get_by_id(repo, commit_id)?
        .ok_or_else(|| OxenError::commit_id_does_not_exist(commit_id))?;
    let node = repositories::tree::get_file_by_path(repo, &commit, &path)?
        .ok_or_else(|| OxenError::entry_does_not_exist(&path))?;
    let size = version_store.get_version_size(hash).await?;
    read_version_df(version_store, hash.parse()?, size, node.extension(), opts).await
}

pub fn scan_df(
    path: impl AsRef<Path>,
    opts: &DFOpts,
    total_rows: usize,
) -> Result<LazyFrame, OxenError> {
    let input_path = path.as_ref();
    log::debug!("Scanning df {input_path:?}");
    let extension = input_path.extension().and_then(OsStr::to_str);
    scan_df_with_extension(
        &ByteSource::Path(input_path),
        extension,
        opts,
        Some(total_rows),
    )
}

/// A scan of at most `n_rows` rows of `source`, a data frame file with `extension`. A stored
/// version file's reads block, so scan it off the async runtime.
fn scan_df_with_extension(
    source: &ByteSource,
    extension: Option<&str>,
    opts: &DFOpts,
    n_rows: Option<usize>,
) -> Result<LazyFrame, OxenError> {
    tracing::debug!(
        oxen.data_frame_source = ?source,
        file.extension = ?extension,
        "Scanning a data frame"
    );
    match extension {
        Some("ndjson" | "jsonl") => {
            // Polars decodes lines past the `n_rows` it returns, so every line is counted.
            json_cells::check_lines(BufReader::with_capacity(1 << 20, source.open()?))?;
            scan_df_jsonl(source, n_rows)
        }
        Some("json") => read_json(source),
        Some(extension) if is_csv(extension) => {
            scan_df_csv(source, CsvDialect::sniff(source, extension, opts)?, n_rows)
        }
        Some("parquet") => scan_df_parquet(source, n_rows),
        Some("arrow") => scan_df_arrow(source, n_rows),
        _ => Err(OxenError::basic_str(format!(
            "Could not load data frame {source:?} with extension {extension:?}"
        ))),
    }
}

pub fn get_size(path: impl AsRef<Path>) -> Result<DataFrameSize, OxenError> {
    let input_path = path.as_ref();
    let extension = input_path.extension().and_then(OsStr::to_str);
    let (size, _) = get_size_and_schema_with_extension(&ByteSource::Path(input_path), extension)?;
    Ok(size)
}

/// The size and schema of `source`, a data frame file with `extension`.
pub(crate) fn get_size_and_schema_with_extension(
    source: &ByteSource,
    extension: Option<&str>,
) -> Result<(DataFrameSize, SchemaRef), OxenError> {
    let (lazy_df, schema) = scan_schema(source, extension)?;
    let height = match (header_lines(extension), extension) {
        (Some(header), _) => height_from_lines(&line_counts(source.open()?, false)?, header),
        (None, Some("parquet")) => parquet_footer::rows(source.open()?)?,
        (None, Some("arrow")) => ipc_layout::rows(source.open()?)?,
        (None, Some("json")) => {
            let df = lazy_df
                .collect()
                .map_err(|_| OxenError::basic_str("Could not collect json df"))?;
            df.height()
        }
        _ => {
            return Err(OxenError::basic_str(format!(
                "Unknown file type get_size {source:?} {extension:?}"
            )));
        }
    };
    Ok((
        DataFrameSize {
            width: schema.len(),
            height,
        },
        schema,
    ))
}

/// Whether a data frame file with `extension` is read as a CSV.
fn is_csv(extension: &str) -> bool {
    matches!(extension, "csv" | "tsv" | "data")
}

/// The lines before the first row of a data frame file with `extension` whose rows are counted from
/// its lines: 1 for CSV and TSV, and 0 for `.data` and JSON lines. `None` for any other format.
fn header_lines(extension: Option<&str>) -> Option<usize> {
    match extension {
        Some("csv" | "tsv") => Some(1),
        Some("data" | "jsonl" | "ndjson") => Some(0),
        _ => None,
    }
}

/// A scan of `source`, a data frame file with `extension`, and its schema.
fn scan_schema(
    source: &ByteSource,
    extension: Option<&str>,
) -> Result<(LazyFrame, SchemaRef), OxenError> {
    tracing::debug!(
        oxen.data_frame_source = ?source,
        file.extension = ?extension,
        "Reading a data frame's schema"
    );

    // Don't need that many rows to get the width
    let num_scan_rows = constants::DEFAULT_PAGE_SIZE;
    let mut lazy_df =
        scan_df_with_extension(source, extension, &DFOpts::empty(), Some(num_scan_rows))?;
    let schema = lazy_df.collect_schema().map_err(|err| {
        source.record_scan_error(&err);
        OxenError::basic_str(format!("{err:?}"))
    })?;
    Ok((lazy_df, schema))
}

/// The rows of a data frame file with `lines`, whose first `header` lines come before its rows.
fn height_from_lines(lines: &LineCounts, header: usize) -> usize {
    lines.lines(true).0 - header
}

pub fn write_df_json<P: AsRef<Path>>(df: &mut DataFrame, output: P) -> Result<(), OxenError> {
    let output = output.as_ref();
    log::debug!("Writing file {output:?}");
    log::debug!("{df:?}");
    AtomicFile::new(output).write_with(|w| {
        JsonWriter::new(w)
            .with_json_format(JsonFormat::Json)
            .finish(df)
            .map_err(|e| OxenError::internal_error(format!("{e:?}")))
    })
}

pub fn write_df_jsonl<P: AsRef<Path>>(df: &mut DataFrame, output: P) -> Result<(), OxenError> {
    let output = output.as_ref();
    log::debug!("Writing file {output:?}");
    AtomicFile::new(output).write_with(|w| {
        JsonWriter::new(w)
            .with_json_format(JsonFormat::JsonLines)
            .finish(df)
            .map_err(|e| OxenError::internal_error(format!("{e:?}")))
    })
}

pub fn write_df_csv<P: AsRef<Path>>(
    df: &mut DataFrame,
    output: P,
    delimiter: u8,
) -> Result<(), OxenError> {
    let output = output.as_ref();
    log::debug!("Writing file {output:?}");
    AtomicFile::new(output).write_with(|w| {
        CsvWriter::new(w)
            .include_header(true)
            .with_separator(delimiter)
            .finish(df)
            .map_err(|e| OxenError::internal_error(format!("{e:?}")))
    })
}

pub fn write_df_parquet<P: AsRef<Path>>(df: &mut DataFrame, output: P) -> Result<(), OxenError> {
    let output = output.as_ref();
    log::debug!("Writing file {output:?}");
    AtomicFile::new(output).write_with(|w| {
        ParquetWriter::new(w)
            .finish(df)
            .map(|_bytes_written| ())
            .map_err(|e| OxenError::internal_error(format!("{e:?}")))
    })
}

pub fn write_df_arrow<P: AsRef<Path>>(df: &mut DataFrame, output: P) -> Result<(), OxenError> {
    let output = output.as_ref();
    log::debug!("Writing file {output:?}");
    AtomicFile::new(output).write_with(|w| {
        IpcWriter::new(w)
            .finish(df)
            .map_err(|e| OxenError::internal_error(format!("{e:?}")))
    })
}

pub fn write_df(df: &mut DataFrame, path: impl AsRef<Path>) -> Result<(), OxenError> {
    let path = path.as_ref();
    let extension = path.extension().and_then(OsStr::to_str);
    let err = format!("Unknown file type write_df {path:?} {extension:?}");

    match extension {
        Some(extension) => match extension {
            "ndjson" => write_df_jsonl(df, path),
            "jsonl" => write_df_jsonl(df, path),
            "json" => write_df_json(df, path),
            "tsv" => write_df_csv(df, path, b'\t'),
            "csv" => write_df_csv(df, path, b','),
            "parquet" => write_df_parquet(df, path),
            "arrow" => write_df_arrow(df, path),
            _ => Err(OxenError::basic_str(err)),
        },
        None => Err(OxenError::basic_str(err)),
    }
}

pub async fn copy_df(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
) -> Result<DataFrame, OxenError> {
    let mut df = read_df(input, DFOpts::empty()).await?;
    write_df_arrow(&mut df, output)?;
    Ok(df)
}

pub async fn copy_df_add_row_num(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
) -> Result<DataFrame, OxenError> {
    let df = read_df(input, DFOpts::empty()).await?;
    let mut df = df
        .lazy()
        .with_row_index("_row_num", Some(0))
        .collect()
        .map_err(|e| OxenError::basic_str(format!("{e:?}")))?;
    write_df_arrow(&mut df, output)?;
    Ok(df)
}

pub async fn show_path(input: impl AsRef<Path>, opts: DFOpts) -> Result<DataFrame, OxenError> {
    log::debug!("Got opts {opts:?}");
    let df = read_df(input, opts.clone()).await?;
    log::debug!("Transform finished");
    if opts.column_at()?.is_some() {
        for val in df.get(0).unwrap() {
            match val {
                polars::prelude::AnyValue::List(vals) => {
                    for val in vals.iter() {
                        println!("{val}")
                    }
                }
                _ => {
                    println!("{val}")
                }
            }
        }
    } else if opts.should_page {
        let output = pretty_print::df_to_pager(&df, &opts)?;
        match minus::page_all(output) {
            Ok(_) => {}
            Err(e) => {
                eprintln!("Error while paging: {e}");
            }
        }
    } else {
        let pretty_df = pretty_print::df_to_str(&df);
        println!("{pretty_df}");
    }
    Ok(df)
}

pub fn get_schema(input: impl AsRef<Path>) -> Result<crate::model::Schema, OxenError> {
    let opts = DFOpts::empty();
    // don't need many rows to get schema
    let total_rows = constants::DEFAULT_PAGE_SIZE;
    let mut df = scan_df(input, &opts, total_rows)?;
    let schema = df
        .collect_schema()
        .map_err(|e| OxenError::basic_str(format!("{e:?}")))?;

    Ok(crate::model::Schema::from_polars(&schema))
}

pub fn schema_to_string<P: AsRef<Path>>(
    input: P,
    flatten: bool,
    opts: &DFOpts,
) -> Result<String, OxenError> {
    let mut df = scan_df(input, opts, constants::DEFAULT_PAGE_SIZE)?;
    let schema = df
        .collect_schema()
        .map_err(|e| OxenError::basic_str(format!("{e:?}")))?;

    if flatten {
        let result = polars_schema_to_flat_str(&schema);
        Ok(result)
    } else {
        let mut table = Table::new();
        table.set_header(vec!["column", "dtype"]);

        for field in schema.iter_fields() {
            let dtype = DataType::from_polars(field.dtype());
            let field_str = field.name().to_string();
            let dtype_str = DataType::as_str(&dtype);
            table.add_row(vec![field_str, dtype_str]);
        }

        Ok(format!("{table}"))
    }
}

pub fn polars_schema_to_flat_str(schema: &Schema) -> String {
    let mut result = String::new();
    for (i, field) in schema.iter_fields().enumerate() {
        if i != 0 {
            result = format!("{result},");
        }

        let dtype = DataType::from_polars(field.dtype());
        let field_str = field.name().to_string();
        let dtype_str = DataType::as_str(&dtype);
        result = format!("{result}{field_str}:{dtype_str}");
    }

    result
}

/// Read and print a data frame held in a commit, resolved from its merkle tree node.
pub async fn show_node(
    repo: LocalRepository,
    node: &MerkleTreeNode,
    opts: DFOpts,
) -> Result<DataFrame, OxenError> {
    let file_node = node.file()?;
    let version_store = repo.version_store();
    let df = read_version_df(
        &version_store,
        *file_node.hash(),
        file_node.num_bytes(),
        file_node.extension(),
        &opts,
    )
    .await?;

    let pretty_df = pretty_print::df_to_str(&df);
    println!("{pretty_df}");

    Ok(df)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::MAX_JSON_CELLS;
    use crate::core::db::data_frames::DataFrameError;
    use crate::core::df::{filter, tabular};
    use crate::test::{self, TEST_DATA_DIR};
    use crate::util::fs;
    use crate::view::JsonDataFrameView;
    use crate::{
        error::OxenError,
        opts::{DFOpts, SliceRange},
    };
    use itertools::Itertools;

    #[test]
    fn test_filter_single_expr() -> Result<(), OxenError> {
        let query = Some("label == dog".to_string());
        let df = df!(
            "image" => &["0000.jpg", "0001.jpg", "0002.jpg"],
            "label" => &["cat", "dog", "unknown"],
            "min_x" => &["0.0", "1.0", "2.0"],
            "max_x" => &["3.0", "4.0", "5.0"],
        )
        .unwrap();

        let filter = filter::parse(query)?.unwrap();
        let filtered_df = tabular::filter_df(df.lazy(), &filter)?.collect().unwrap();

        assert_eq!(
            r"shape: (1, 4)
┌──────────┬───────┬───────┬───────┐
│ image    ┆ label ┆ min_x ┆ max_x │
│ ---      ┆ ---   ┆ ---   ┆ ---   │
│ str      ┆ str   ┆ str   ┆ str   │
╞══════════╪═══════╪═══════╪═══════╡
│ 0001.jpg ┆ dog   ┆ 1.0   ┆ 4.0   │
└──────────┴───────┴───────┴───────┘",
            format!("{filtered_df}")
        );

        Ok(())
    }

    #[test]
    fn test_filter_multiple_or_expr() -> Result<(), OxenError> {
        let query = Some("label == dog || label == cat".to_string());
        let df = df!(
            "image" => &["0000.jpg", "0001.jpg", "0002.jpg"],
            "label" => &["cat", "dog", "unknown"],
            "min_x" => &["0.0", "1.0", "2.0"],
            "max_x" => &["3.0", "4.0", "5.0"],
        )
        .unwrap();

        let filter = filter::parse(query)?.unwrap();
        let filtered_df = tabular::filter_df(df.lazy(), &filter)?.collect().unwrap();

        println!("{filtered_df}");

        assert_eq!(
            r"shape: (2, 4)
┌──────────┬───────┬───────┬───────┐
│ image    ┆ label ┆ min_x ┆ max_x │
│ ---      ┆ ---   ┆ ---   ┆ ---   │
│ str      ┆ str   ┆ str   ┆ str   │
╞══════════╪═══════╪═══════╪═══════╡
│ 0000.jpg ┆ cat   ┆ 0.0   ┆ 3.0   │
│ 0001.jpg ┆ dog   ┆ 1.0   ┆ 4.0   │
└──────────┴───────┴───────┴───────┘",
            format!("{filtered_df}")
        );

        Ok(())
    }

    #[test]
    fn test_filter_multiple_and_expr() -> Result<(), OxenError> {
        let query = Some("label == dog && is_correct == true".to_string());
        let df = df!(
            "image" => &["0000.jpg", "0001.jpg", "0002.jpg"],
            "label" => &["dog", "dog", "unknown"],
            "min_x" => &[0.0, 1.0, 2.0],
            "max_x" => &[3.0, 4.0, 5.0],
            "is_correct" => &[true, false, false],
        )
        .unwrap();

        let filter = filter::parse(query)?.unwrap();
        let filtered_df = tabular::filter_df(df.lazy(), &filter)?.collect().unwrap();

        println!("{filtered_df}");

        assert_eq!(
            r"shape: (1, 5)
┌──────────┬───────┬───────┬───────┬────────────┐
│ image    ┆ label ┆ min_x ┆ max_x ┆ is_correct │
│ ---      ┆ ---   ┆ ---   ┆ ---   ┆ ---        │
│ str      ┆ str   ┆ f64   ┆ f64   ┆ bool       │
╞══════════╪═══════╪═══════╪═══════╪════════════╡
│ 0000.jpg ┆ dog   ┆ 0.0   ┆ 3.0   ┆ true       │
└──────────┴───────┴───────┴───────┴────────────┘",
            format!("{filtered_df}")
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_unique_single_field() -> Result<(), OxenError> {
        let fields = "label";
        let df = df!(
            "image" => &["0000.jpg", "0001.jpg", "0002.jpg"],
            "label" => &["dog", "dog", "unknown"],
            "min_x" => &[0.0, 1.0, 2.0],
            "max_x" => &[3.0, 4.0, 5.0],
            "is_correct" => &[true, false, false],
        )
        .unwrap();

        let mut opts = DFOpts::from_unique(fields);
        // sort for tests because it comes back random
        opts.sort_by = Some(String::from("image"));
        let filtered_df = tabular::transform(df, opts).await?;

        println!("{filtered_df}");

        assert_eq!(
            r"shape: (2, 5)
┌──────────┬─────────┬───────┬───────┬────────────┐
│ image    ┆ label   ┆ min_x ┆ max_x ┆ is_correct │
│ ---      ┆ ---     ┆ ---   ┆ ---   ┆ ---        │
│ str      ┆ str     ┆ f64   ┆ f64   ┆ bool       │
╞══════════╪═════════╪═══════╪═══════╪════════════╡
│ 0000.jpg ┆ dog     ┆ 0.0   ┆ 3.0   ┆ true       │
│ 0002.jpg ┆ unknown ┆ 2.0   ┆ 5.0   ┆ false      │
└──────────┴─────────┴───────┴───────┴────────────┘",
            format!("{filtered_df}")
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_unique_multi_field() -> Result<(), OxenError> {
        let fields = "image,label";
        let df = df!(
            "image" => &["0000.jpg", "0000.jpg", "0002.jpg"],
            "label" => &["dog", "dog", "dog"],
            "min_x" => &[0.0, 1.0, 2.0],
            "max_x" => &[3.0, 4.0, 5.0],
            "is_correct" => &[true, false, false],
        )
        .unwrap();

        let mut opts = DFOpts::from_unique(fields);
        // sort for tests because it comes back random
        opts.sort_by = Some(String::from("image"));
        let filtered_df = tabular::transform(df, opts).await?;

        println!("{filtered_df}");

        assert_eq!(
            r"shape: (2, 5)
┌──────────┬───────┬───────┬───────┬────────────┐
│ image    ┆ label ┆ min_x ┆ max_x ┆ is_correct │
│ ---      ┆ ---   ┆ ---   ┆ ---   ┆ ---        │
│ str      ┆ str   ┆ f64   ┆ f64   ┆ bool       │
╞══════════╪═══════╪═══════╪═══════╪════════════╡
│ 0000.jpg ┆ dog   ┆ 0.0   ┆ 3.0   ┆ true       │
│ 0002.jpg ┆ dog   ┆ 2.0   ┆ 5.0   ┆ false      │
└──────────┴───────┴───────┴───────┴────────────┘",
            format!("{filtered_df}")
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_unique_count_single_field() -> Result<(), OxenError> {
        let df = df!(
            "image" => &["0000.jpg", "0001.jpg", "0002.jpg", "0003.jpg"],
            "label" => &["dog", "dog", "unknown", "dog"],
        )
        .unwrap();

        let mut opts = DFOpts::empty();
        opts.unique_count = Some(String::from("label"));
        opts.sort_by = Some(String::from("label"));
        let result_df = tabular::transform(df, opts).await?;

        println!("{result_df}");

        assert_eq!(
            r"shape: (2, 2)
┌─────────┬───────┐
│ label   ┆ count │
│ ---     ┆ ---   │
│ str     ┆ u32   │
╞═════════╪═══════╡
│ dog     ┆ 3     │
│ unknown ┆ 1     │
└─────────┴───────┘",
            format!("{result_df}")
        );

        Ok(())
    }

    #[test]
    fn test_read_json() -> Result<(), OxenError> {
        let df = tabular::read_json(&ByteSource::Path(&test::test_text_json()))?.collect()?;

        println!("{df}");

        assert_eq!(
            r"shape: (2, 3)
┌─────┬───────────┬──────────┐
│ id  ┆ text      ┆ category │
│ --- ┆ ---       ┆ ---      │
│ i64 ┆ str       ┆ str      │
╞═════╪═══════════╪══════════╡
│ 1   ┆ I love it ┆ positive │
│ 1   ┆ I hate it ┆ negative │
└─────┴───────────┴──────────┘",
            format!("{df}")
        );

        // A row whose array of `side` objects has `side` distinct keys fills a cell more than
        // `side` squared.
        let side = MAX_JSON_CELLS.isqrt() + 1;
        let wide = json!({"a": (0..side).map(|i| json!({format!("k{i}"): 0})).collect_vec()});
        let refused = parse_json_to_df(&wide);
        assert!(
            matches!(refused, Err(OxenError::JsonCellsOverLimit { .. })),
            "a row that would fill too many cells is refused before it is decoded: {refused:?}"
        );

        Ok(())
    }

    /// A paginated or row-limited read of a JSONL file whose last row spans the 75% byte mark
    /// returns its rows (ENG-1579).
    #[tokio::test]
    async fn test_read_jsonl_slice_when_last_row_spans_three_quarter_mark() -> Result<(), OxenError>
    {
        test::run_empty_dir_test_async(|dir| async move {
            let path = dir.join("chat_history.jsonl");
            let mut contents = String::new();
            for id in 0..6 {
                contents.push_str(&format!("{{\"id\":{id},\"text\":\"short\"}}\n"));
            }
            let long_text = "x".repeat(20_000);
            contents.push_str(&format!("{{\"id\":6,\"text\":\"{long_text}\"}}\n"));
            fs::write_to_path(&path, contents)?;

            let mut opts = DFOpts::empty();
            opts.slice = Some(SliceRange::for_page(1, 100));
            let df = tabular::read_df_with_extension(&path, "jsonl", &opts).await?;
            assert_eq!(df.height(), 7);
            assert_eq!(df.column("id")?.i64()?.get(6), Some(6));
            assert_eq!(
                df.column("text")?.str()?.get(6),
                Some(long_text.as_str()),
                "the long last row comes back whole"
            );

            // A row limit is pushed down as the same kind of slice.
            let scanned = tasks::spawn_blocking(move || -> Result<DataFrame, OxenError> {
                tabular::scan_df_jsonl(&ByteSource::Path(&path), Some(3))?
                    .collect()
                    .map_err(OxenError::from)
            })
            .await??;
            assert_eq!(scanned.height(), 3);

            Ok(())
        })
        .await
    }

    #[test]
    fn test_read_jsonl() -> Result<(), OxenError> {
        let df =
            tabular::scan_df_jsonl(&ByteSource::Path(&test::test_text_jsonl()), None)?.collect()?;

        println!("{df}");

        assert_eq!(
            r"shape: (2, 3)
┌─────┬───────────┬──────────┐
│ id  ┆ text      ┆ category │
│ --- ┆ ---       ┆ ---      │
│ i64 ┆ str       ┆ str      │
╞═════╪═══════════╪══════════╡
│ 1   ┆ I love it ┆ positive │
│ 1   ┆ I hate it ┆ negative │
└─────┴───────────┴──────────┘",
            format!("{df}")
        );

        // A second line whose array of `side` objects has `side` distinct keys fills a cell more
        // than `side` squared, so every read of the file is refused, however few rows it returns.
        let side = MAX_JSON_CELLS.isqrt() + 1;
        let elements = (0..side).map(|i| format!(r#"{{"k{i}": 0}}"#)).join(",");
        let source = ByteSource::Memory(Bytes::from(format!(
            "{{\"a\": []}}\n{{\"a\": [{elements}]}}\n"
        )));
        let mut first_row = DFOpts::empty();
        first_row.slice = Some(SliceRange::new(0, 1)?);
        for (opts, n_rows, read) in [
            (DFOpts::empty(), None, "a read of every line"),
            (first_row, None, "a page of the first row"),
            (DFOpts::empty(), Some(1), "a scan of the first row"),
        ] {
            let refused = scan_df_with_extension(&source, Some("jsonl"), &opts, n_rows);
            assert!(
                matches!(refused, Err(OxenError::JsonCellsOverLimit { .. })),
                "{read} is refused before it is decoded: {:?}",
                refused.err()
            );
        }
        let malformed = ByteSource::Memory(Bytes::from("{\"a\": 1}\n{\"a\": \n"));
        let refused = scan_df_with_extension(&malformed, Some("jsonl"), &DFOpts::empty(), None);
        assert!(
            matches!(
                refused,
                Err(OxenError::DataFrameError(DataFrameError::SerdeJson(_)))
            ),
            "a line that is not JSON is an error in the data: {:?}",
            refused.err()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_sniff_empty_rows_carriage_return_csv() -> Result<(), OxenError> {
        let opts = DFOpts::empty();
        let df = tabular::read_df(test::test_csv_empty_rows_carriage_return(), opts).await?;
        assert_eq!(df.width(), 4);
        Ok(())
    }

    #[tokio::test]
    async fn test_sniff_delimiter_tabs() -> Result<(), OxenError> {
        let opts = DFOpts::empty();
        let df = tabular::read_df(test::test_tabs_csv(), opts).await?;
        assert_eq!(df.width(), 4);
        Ok(())
    }

    #[tokio::test]
    async fn test_sniff_emoji_csv() -> Result<(), OxenError> {
        let opts = DFOpts::empty();
        let df = tabular::read_df(test::test_emojis(), opts).await?;
        assert_eq!(df.width(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_slice_parquet_lazy() -> Result<(), OxenError> {
        let mut opts = DFOpts::empty();
        opts.slice = Some(SliceRange::new(329, 333)?);
        let df = tabular::scan_df_parquet(&ByteSource::Path(&test::test_1k_parquet()), Some(333))?;
        let df = tabular::transform_lazy(df, opts.clone()).await?;

        let mut df = match tasks::spawn_blocking(move || -> Result<DataFrame, OxenError> {
            tabular::transform_slice_lazy(df.lazy(), &opts)?
                .collect()
                .map_err(OxenError::from)
        })
        .await?
        {
            Ok(df) => df,
            Err(e) => return Err(e),
        };
        println!("{df:?}");

        assert_eq!(df.width(), 3);
        assert_eq!(df.height(), 4);

        let json = JsonDataFrameView::json_from_df(&mut df);
        println!("{}", json[0]);
        assert_eq!(
            Some("Advanced Encryption Standard"),
            json[0]["title"].as_str()
        );
        assert_eq!(Some("April 26"), json[1]["title"].as_str());
        assert_eq!(Some("Anisotropy"), json[2]["title"].as_str());
        assert_eq!(Some("Alpha decay"), json[3]["title"].as_str());

        Ok(())
    }

    #[tokio::test]
    async fn test_slice_parquet_full_read() -> Result<(), OxenError> {
        let mut opts = DFOpts::empty();
        opts.slice = Some(SliceRange::new(329, 333)?);
        let mut df = tabular::read_df(test::test_1k_parquet(), opts).await?;
        println!("{df:?}");

        assert_eq!(df.width(), 3);
        assert_eq!(df.height(), 4);

        let json = JsonDataFrameView::json_from_df(&mut df);
        println!("{}", json[0]);
        assert_eq!(
            Some("Advanced Encryption Standard"),
            json[0]["title"].as_str()
        );
        assert_eq!(Some("April 26"), json[1]["title"].as_str());
        assert_eq!(Some("Anisotropy"), json[2]["title"].as_str());
        assert_eq!(Some("Alpha decay"), json[3]["title"].as_str());

        Ok(())
    }

    #[tokio::test]
    async fn test_parse_file_with_unmatched_quotes() -> Result<(), OxenError> {
        let df = tabular::read_df(test::test_spam_ham(), DFOpts::empty()).await?;
        assert_eq!(df.width(), 2);
        assert_eq!(df.height(), 100);
        Ok(())
    }

    #[tokio::test]
    async fn test_read_csv_with_quoted_fields_default() -> Result<(), OxenError> {
        let df = tabular::read_df(
            TEST_DATA_DIR
                .join("test")
                .join("csvs")
                .join("quoted_fields.csv"),
            DFOpts::empty(),
        )
        .await?;
        assert_eq!(df.width(), 3);
        assert_eq!(df.height(), 10);

        let desc_col = df.column("description").unwrap();
        let alice_desc = desc_col.str().unwrap().get(0).unwrap();
        assert!(
            alice_desc.contains(','),
            "Alice's description should contain a comma: {alice_desc}"
        );
        Ok(())
    }

    #[test]
    fn test_sniff_csv_dialect_detects_quote_char() -> Result<(), OxenError> {
        let dialect = CsvDialect::sniff(
            &ByteSource::Path(
                &TEST_DATA_DIR
                    .join("test")
                    .join("csvs")
                    .join("quoted_fields.csv"),
            ),
            "csv",
            &DFOpts::empty(),
        )?;
        assert_eq!(dialect.delimiter, b',');
        assert_eq!(dialect.quote_char, Some(b'"'));
        Ok(())
    }

    #[test]
    fn test_sniff_csv_dialect_fails_when_the_bytes_cannot_be_read() {
        let missing = TEST_DATA_DIR.join("test").join("csvs").join("missing.csv");
        let result = CsvDialect::sniff(&ByteSource::Path(&missing), "csv", &DFOpts::empty());
        assert!(
            result.is_err(),
            "a CSV whose bytes cannot be read gets no fallback dialect"
        );
    }

    #[test]
    fn test_reject_empty_quote() -> Result<(), OxenError> {
        let r = CsvDialect::sniff(
            &ByteSource::Path(
                &TEST_DATA_DIR
                    .join("test")
                    .join("csvs")
                    .join("quoted_fields.csv"),
            ),
            "csv",
            &{
                let mut opts = DFOpts::empty();
                opts.quote_char = Some("".to_string());
                opts
            },
        );
        assert!(matches!(r, Err(OxenError::InvalidQuoteChar)));
        Ok(())
    }

    #[tokio::test]
    async fn test_csv_video_captions_quoting() -> Result<(), OxenError> {
        let df = tabular::read_df(
            TEST_DATA_DIR
                .join("test")
                .join("csvs")
                .join("caption_video_gen_fmt.csv"),
            DFOpts::empty(),
        )
        .await?;
        assert_eq!(df.height(), 10);
        assert_eq!(df.width(), 2);
        let columns = df
            .get_column_names()
            .iter()
            .map(|c| c.to_string())
            .sorted()
            .collect::<Vec<_>>();
        assert_eq!(columns, vec!["caption", "media_path"]);
        let nl = if cfg!(windows) { "\r\n" } else { "\n" };
        let expected = format!(
            "[VISUAL]: Jade Mills, a woman in her 60s with blonde shoulder-length hair, sits in a professional podcast interview setting. She wears a dusty pink blazer over a white high-neck lace top with intricate detailing. The background features a soft teal-green gradient with large windows showing blurred outdoor scenery. A professional black microphone on a boom arm is positioned to her right. Jade Mills gazes slightly upward and to her left with a contemplative expression, her eyes looking off-camera. Her posture is upright and engaged, seated on what appears to be a dark chair or couch with teal cushions visible at the edge of the frame.{nl}{nl}[CHARACTER_SPEECH]: Jade Mills: I don't want a baby in a wife on the road with me, and he left. So..."
        );
        assert_eq!(
            df.column("caption")
                .unwrap()
                .get(0)
                .unwrap()
                .str_value()
                .to_string()
                .as_str(),
            expected
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_any_val_to_json_primitive_types() -> Result<(), OxenError> {
        use polars::prelude::AnyValue;
        use serde_json::Value;
        use serde_json::json;

        let val = AnyValue::Null;
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, Value::Null);

        let val = AnyValue::Boolean(true);
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, Value::Bool(true));

        let val = AnyValue::Int32(42);
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, json!(42));

        let val = AnyValue::Int64(42);
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, json!(42));

        let val = AnyValue::Float32(3.41);
        let json = tabular::any_val_to_json(val);
        if let serde_json::Value::Number(num) = json {
            let float_val = num.as_f64().unwrap();
            assert!(
                (float_val - 3.41).abs() < 0.0001,
                "Float32 value should be approximately 3.41"
            );
        } else {
            panic!("Expected a JSON number");
        }

        let val = AnyValue::Float64(3.41);
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, json!(3.41));

        let val = AnyValue::String("hello");
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, Value::String("hello".to_string()));

        let val = AnyValue::StringOwned("hello".to_string().into());
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, Value::String("hello".to_string()));

        Ok(())
    }

    #[tokio::test]
    async fn test_any_val_to_json_list_types() -> Result<(), OxenError> {
        use polars::prelude::{AnyValue, PlSmallStr, Series};
        use serde_json::json;

        let s = Series::new(PlSmallStr::from_str("ints"), &[1, 2, 3]);
        let val = AnyValue::List(s);
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, json!([1, 2, 3]));

        let s = Series::new(PlSmallStr::from_str("floats"), &[1.1, 2.2, 3.3]);
        let val = AnyValue::List(s);
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, json!([1.1, 2.2, 3.3]));

        let s = Series::new(PlSmallStr::from_str("strings"), &["a", "b", "c"]);
        let val = AnyValue::List(s);
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, json!(["a", "b", "c"]));

        let s = Series::new(PlSmallStr::from_str("bools"), &[true, false, true]);
        let val = AnyValue::List(s);
        let json = tabular::any_val_to_json(val);
        assert_eq!(json, json!([true, false, true]));

        Ok(())
    }

    #[test]
    fn test_struct_owned_to_json() -> Result<(), OxenError> {
        use polars::datatypes::DataType as PolarsDataType;
        use polars::prelude::{AnyValue, Field, PlSmallStr};

        let fields = vec![
            Field::new(PlSmallStr::from_str("name"), PolarsDataType::String),
            Field::new(PlSmallStr::from_str("age"), PolarsDataType::Int32),
            Field::new(PlSmallStr::from_str("active"), PolarsDataType::Boolean),
        ];

        let values = vec![
            AnyValue::String("John Doe"),
            AnyValue::Int32(30),
            AnyValue::Boolean(true),
        ];

        let struct_owned = AnyValue::StructOwned(Box::new((values, fields)));

        let json = tabular::any_val_to_json(struct_owned);

        if let serde_json::Value::Object(map) = json {
            assert_eq!(map.len(), 3);
            assert_eq!(map.get("name").unwrap(), "John Doe");
            assert_eq!(map.get("age").unwrap(), 30);
            assert_eq!(map.get("active").unwrap(), true);
        } else {
            panic!("Expected a JSON object");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_transform_randomize() -> Result<(), OxenError> {
        let mut opts = DFOpts::empty();
        opts.should_randomize = true;
        let df = tabular::read_df(test::test_1k_parquet(), opts).await?;
        // All rows should still be present, just in a different order
        let height = df.height();
        assert!(height > 0);
        assert_eq!(df.width(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn test_transform_rename_col() -> Result<(), OxenError> {
        let mut opts = DFOpts::empty();
        opts.rename_col = Some("title:new_title".to_string());
        let df = tabular::read_df(test::test_1k_parquet(), opts).await?;
        assert!(df.height() > 0);
        assert!(df.column("new_title").is_ok());
        assert!(df.column("title").is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_transform_add_col() -> Result<(), OxenError> {
        let mut opts = DFOpts::empty();
        opts.add_col = Some("new_col:test_val:str".to_string());
        let df = tabular::read_df(test::test_1k_parquet(), opts).await?;
        assert!(df.height() > 0);
        assert_eq!(df.width(), 4);
        assert!(df.column("new_col").is_ok());
        Ok(())
    }

    #[tokio::test]
    async fn test_transform_add_row() -> Result<(), OxenError> {
        let mut opts = DFOpts::empty();
        let base_df = tabular::read_df(test::test_1k_parquet(), DFOpts::empty()).await?;
        let expected_height = base_df.height() + 1;
        opts.add_row =
            Some(r#"{"id":"999","url":"https://example.com","title":"new_title"}"#.to_string());
        let df = tabular::read_df(test::test_1k_parquet(), opts).await?;
        assert_eq!(df.height(), expected_height);
        Ok(())
    }

    #[tokio::test]
    async fn test_transform_vstack() -> Result<(), OxenError> {
        let base_df = tabular::read_df(test::test_1k_parquet(), DFOpts::empty()).await?;
        let base_height = base_df.height();

        let mut opts = DFOpts::empty();
        opts.vstack = Some(vec![test::test_1k_parquet()]);
        let df = tabular::read_df(test::test_1k_parquet(), opts).await?;
        assert_eq!(df.height(), base_height * 2);
        assert_eq!(df.width(), base_df.width());
        Ok(())
    }

    /// Overwriting a data frame publishes a fresh inode instead of truncating the existing one.
    /// Readers hold these files memory-mapped (`scan_parquet`, `IpcReader`), and a mapping whose
    /// inode is truncated underneath it faults with SIGBUS on the next page touch — so every
    /// `write_df_*` has to rename over its target rather than reopen it with `O_TRUNC`.
    #[cfg(unix)]
    #[test]
    fn test_write_df_publishes_a_new_inode() -> Result<(), OxenError> {
        use std::os::unix::fs::MetadataExt;

        test::run_empty_dir_test(|dir| {
            let mut df =
                df!("a" => [1i64, 2, 3], "b" => ["x", "y", "z"]).expect("df! should build a frame");

            for extension in ["parquet", "arrow", "csv", "tsv", "jsonl", "ndjson", "json"] {
                let path = dir.join(format!("cache.{extension}"));
                tabular::write_df(&mut df, &path)?;
                let first = std::fs::metadata(&path)?.ino();

                tabular::write_df(&mut df, &path)?;
                let second = std::fs::metadata(&path)?.ino();

                assert_ne!(
                    first, second,
                    "overwriting cache.{extension} reused the inode instead of renaming over it",
                );
            }
            Ok(())
        })
    }

    #[test]
    fn test_arrow_reads_check_the_files_layout() -> Result<(), OxenError> {
        let n = 100_003i64;
        let mut ints = df!("c" => (0..n).collect::<Vec<_>>())?;
        let plain = ipc_layout::tests::ipc(&mut ints, None);
        let source = ByteSource::Memory(Bytes::from(plain.clone()));
        let (size, _) = get_size_and_schema_with_extension(&source, Some("arrow"))?;
        assert_eq!(
            size.height,
            ints.height(),
            "staging counts the rows the file holds"
        );

        // Polars sizes the values buffer it reads into from the length the file declares.
        let (long, count) = ipc_layout::tests::patched(&plain, 4096, n * 8, 2_400_000_000);
        assert_eq!(count, 1, "the values buffer's length");
        let source = ByteSource::Memory(Bytes::from(long));
        let page = scan_df_with_extension(&source, Some("arrow"), &DFOpts::empty(), Some(100));
        assert!(
            matches!(page, Err(OxenError::MalformedArrowFile(_))),
            "a page read refuses a buffer past its record batch's body, got {:?}",
            page.map(|_| ())
        );
        Ok(())
    }

    #[test]
    fn test_parquet_reads_check_the_footer() {
        let footer = parquet_footer::tests::schema_of_len(i32::MAX as u32);
        let source = ByteSource::Memory(Bytes::from(parquet_footer::tests::parquet(&footer)));
        let page = scan_df_with_extension(&source, Some("parquet"), &DFOpts::empty(), Some(100));
        assert!(
            matches!(page, Err(OxenError::MalformedParquetFile(_))),
            "a page read refuses a schema list longer than its footer, got {:?}",
            page.map(|_| ())
        );
        let size = get_size_and_schema_with_extension(&source, Some("parquet"));
        assert!(
            matches!(size, Err(OxenError::MalformedParquetFile(_))),
            "staging's metadata read refuses it too, got {:?}",
            size.map(|_| ())
        );
    }

    #[tokio::test]
    async fn test_reads_a_path_as_the_file_it_names() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|dir| async move {
            for extension in ["parquet", "arrow", "csv", "tsv", "jsonl", "ndjson"] {
                let named = dir.join(format!("cache[1].{extension}"));
                tabular::write_df(&mut df!("a" => [1i64])?, &named)?;
                tabular::write_df(
                    &mut df!("a" => [1i64, 2])?,
                    dir.join(format!("cache1.{extension}")),
                )?;
                let df = tabular::read_df(&named, DFOpts::empty()).await?;
                assert_eq!(
                    df.height(),
                    1,
                    "{named:?} reads as itself, not as a glob pattern"
                );
            }
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_show_node_reads_committed_data_frame() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let relative_path = Path::new("data.csv");
            let full_path = repo.path.join(relative_path);
            tokio::fs::write(&full_path, "a,b\n1,2\n3,4\n").await?;
            repositories::add(&repo, &full_path).await?;
            let commit = repositories::commit(&repo, "add data")?;

            let node =
                repositories::tree::get_node_by_path_with_children(&repo, &commit, relative_path)?
                    .expect("committed file node exists");

            let df = tabular::show_node(repo.clone(), &node, DFOpts::empty()).await?;

            // Column names prove the CSV was parsed as a CSV rather than as JSON lines.
            assert_eq!(df.get_column_names(), vec!["a", "b"]);
            assert_eq!(df.height(), 2);

            Ok(())
        })
        .await
    }
}
