//! Constants used throughout the codebase
//!

use std::sync::LazyLock;

/// Rust library version
pub const OXEN_VERSION: &str = env!("CARGO_PKG_VERSION");

/// # Filenames and dirs
/// .oxen is the name of the hidden directory where all our data lives
pub const OXEN_HIDDEN_DIR: &str = ".oxen";
/// Folder name for oxen home within `.cache`, `.config`., etc.
pub const OXEN: &str = "oxen";
/// ~/.config/oxen holds config files
pub const CONFIG_DIR: &str = ".config";
/// .oxenignore is the name of the file that contains the ignore patterns
pub const OXEN_IGNORE_FILE: &str = ".oxenignore";
/// Root path for repositories
pub const ROOT_PATH: &str = "/";
/// Config file for the repository
pub const REPO_CONFIG_FILENAME: &str = "config.toml";
/// Where a repository records the version files it has acknowledged as permanently lost
pub const LOST_VERSIONS_DIR: &str = "lost_versions";
/// HEAD file holds onto where the head commit is (commit_id or branch name)
pub const HEAD_FILE: &str = "HEAD";
/// refs/ is a key,val store of branch names to commit ids
pub const REFS_DIR: &str = "refs";
/// history/ dir is a list of directories named after commit ids
pub const HISTORY_DIR: &str = "history";
/// prefix for the cached stats dirs
pub const CACHE_DIR: &str = "cache";
/// prefix for the commit count dirs
pub const COMMIT_COUNT_DIR: &str = "cache/commit_count";
/// name of the schema db
pub const SCHEMAS_DIR: &str = "schemas";
/// schemas node in merkle tree
pub const SCHEMAS_TREE_PREFIX: &str = ".oxen";
// name of dir for locking branches during push
pub const BRANCH_LOCKS_DIR: &str = "locks";
/// prefix for the commit rows
pub const ROWS_DIR: &str = "rows";
/// prefix for the commit entry files
pub const FILES_DIR: &str = "files";
/// prefix for the cached dataframes
pub const DATA_FRAMES_DIR: &str = "data_frames";
/// prefix for the cached dataframes
pub const DATA_FRAME_STATUS_DIR: &str = "data_frame_status";
/// prefix for the commit entry dirs
pub const DIRS_DIR: &str = "dirs";
/// prefix for a commit dir => hash maping
pub const DIR_HASHES_DIR: &str = "dir_hashes";
/// prefix for the commit merkle tree db
pub const TREE_DIR: &str = "tree";
/// Directory under `.oxen/tree` holding per-node files: node sync status, and the retired
/// filesystem merkle node backend's nodes
pub const NODES_DIR: &str = "nodes";
/// directory holding the LMDB env for the LMDB merkle node backend
pub const NODES_LMDB_DIR: &str = "nodes_lmdb";
/// prefix for cached compare dfs
pub const COMPARES_DIR: &str = "compares";
/// prefix for the left commit pointer in cached compares
pub const LEFT_COMPARE_COMMIT: &str = "LEFT";
/// prefix for the right commit pointer in cached compares
pub const RIGHT_COMPARE_COMMIT: &str = "RIGHT";
/// prefix for the stats dir
pub const STATS_DIR: &str = "stats";
/// prefix for the staged dirs
pub const STAGED_DIR: &str = "staged";
/// Name of the table in the duckdb db used for remote staging
pub const TABLE_NAME: &str = "df";
/// Oxen's internal columns in duckdb remote staging tables. These names are
/// reserved: a data frame whose own schema contains one of them cannot be
/// indexed, and row payloads carrying them have those keys stripped.
pub const OXEN_COLS: [&str; 2] = [OXEN_ID_COL, OXEN_ROW_ID_COL];
/// Marker table written by the indexer alongside [`TABLE_NAME`]. Its presence
/// is the provenance signal that the staged table was produced by the current
/// indexer — a db without it (written by an older version, which tracked
/// changes in extra columns, or left by an interrupted index) must be
/// rebuilt. A table, unlike a column, can never collide with user data.
pub const INDEX_META_TABLE: &str = "_oxen_index_meta";
/// Table holding the hashes of the files a workspace data frame's staged table holds the rows of:
/// the file it was built from, or once a workspace commit has written it out, the file the commit
/// read it against and the file it wrote. An index of a file the workspace has since replaced at the
/// path is told apart from a current one by its hash. Each row also carries the generation of the
/// build it describes, so a commit records nothing on a table rebuilt after it wrote the table out.
/// An index built before this table existed has none.
pub(crate) const INDEX_SOURCE_TABLE: &str = "_oxen_index_source";
/// Oxen's internal columns to exclude from dfs
pub const EXCLUDE_OXEN_COLS: [&str; 5] = [
    OXEN_ID_COL,
    OXEN_ROW_ID_COL,
    EVAL_STATUS_COL,
    EVAL_ERROR_COL,
    EVAL_DURATION_COL,
];
/// Oxen's internal id column in duckdb remote staging tables
pub const OXEN_ID_COL: &str = "_oxen_id";
/// Insertion-order index column in duckdb remote staging tables. DuckDB
/// UPDATEs physically relocate rows, so an unordered SELECT reshuffles pages
/// after any edit; reads order by this column to keep row order stable.
pub const OXEN_ROW_ID_COL: &str = "_oxen_row_id";
/// Sequence that assigns [`OXEN_ROW_ID_COL`] to newly inserted rows, so
/// appended rows land at the end in a stable order.
pub const OXEN_ROW_ID_SEQ: &str = "_oxen_row_id_seq";
/// Name of the folder of the cache dir in which dfs are indexed as duckdbs
pub const DUCKDB_CACHE_DIR: &str = "duckdb";
/// Default name for duckdb table used for indexing dataframes
pub const DUCKDB_DF_TABLE_NAME: &str = "df";
/// Max number of rows to query from a dataframe
pub const MAX_QUERYABLE_ROWS: usize = 5_000_000;
/// The largest version, in bytes, a single-file line diff reads. A larger one gets no line diff.
pub(crate) const MAX_TEXT_DIFF_BYTES: u64 = 1024 * 1024;
/// The most lines a version can have for a single-file line diff. A longer one gets no line diff.
pub(crate) const MAX_TEXT_DIFF_LINES: usize = 20_000;
/// prefix for the sync status dirs to tell if commits are synced locally
pub const SYNC_STATUS_DIR: &str = "sync_status";
/// Flag for if the repository was cloned in a shallow fashion
pub const SHALLOW_FLAG: &str = "SHALLOW";
/// prefix for the commit indices
pub const INDICES_DIR: &str = "indices";
/// prefix for the schema fields that are indexed
pub const FIELDS_DIR: &str = "fields";
/// versions/ is where all the versions are stored so that we can use to quickly swap between versions of the file
pub const VERSIONS_DIR: &str = "versions";
/// Storage of file node representations in objects dir
pub const OBJECT_FILES_DIR: &str = "files";
/// File name for files stored in versions directory (>0.8.4). (Was commit id <= 0.8.4)
pub const VERSION_FILE_NAME: &str = "data";
/// File name for chunks of files stored in versions directory
pub const VERSION_CHUNK_FILE_NAME: &str = "chunk";
/// Chunks directory for version files
pub const VERSION_CHUNKS_DIR: &str = "chunks";
/// merge/ is where any merge conflicts are stored so that we can get rid of them
pub const MERGE_DIR: &str = "merge";
/// mods/ holds the per-data-frame DuckDB databases used to query and edit
/// workspace data frames (path kept for on-disk compatibility with existing
/// indexed workspaces).
pub const MODS_DIR: &str = "mods";
/// workspaces/ is where we can make remote changes without having to clone locally
pub const WORKSPACES_DIR: &str = "workspaces";
/// workspace configuration, written whenever a workspace is created or its commit changes
pub const WORKSPACE_CONFIG: &str = "workspace.toml";
/// workspace configuration under its former name, read so pre-rename workspaces still load
pub const WORKSPACE_CONFIG_LEGACY: &str = "WORKSPACE_CONFIG";
/// workspace_name_index/ is a RocksDB mapping workspace names to workspace IDs for O(1) lookup
pub const WORKSPACE_NAME_INDEX_DIR: &str = "workspace_name_index";

/// A client-side three-way merge writes MERGE_HEAD and ORIG_HEAD to keep track of its parents until
/// the commit that finishes it
pub const MERGE_HEAD_FILE: &str = "MERGE_HEAD";
/// A client-side three-way merge writes MERGE_HEAD and ORIG_HEAD to keep track of its parents until
/// the commit that finishes it
pub const ORIG_HEAD_FILE: &str = "ORIG_HEAD";
/// Written at the start of a client-side merge and removed after HEAD advances.
/// Contents are the target commit id. Presence means a merge was interrupted
/// mid-mutation and a retry targeting the same commit should force-restore.
pub const MERGE_IN_PROGRESS_FILE: &str = "MERGE_IN_PROGRESS";

/// Key for if something is synced
pub const IS_SYNCED: &str = "IS_SYNCED";

/// Default branch name: main
pub const DEFAULT_BRANCH_NAME: &str = "main";
/// Default remote name: origin
pub const DEFAULT_REMOTE_NAME: &str = "origin";
/// Default remote host: hub.oxen.ai
pub const DEFAULT_HOST: &str = "hub.oxen.ai";
/// Default remote scheme: https
pub const DEFAULT_SCHEME: &str = "https";

/// Default Namespace: ox
pub const DEFAULT_NAMESPACE: &str = "ox";

/// Initial Commit Message
pub const INITIAL_COMMIT_MSG: &str = "Initialized Repo 🐂";

/// Internal Name When Performing Computation
pub const ROW_NUM_COL_NAME: &str = "_row_num";
/// Internal Name When Performing Computation
pub const ROW_HASH_COL_NAME: &str = "_row_hash";
/// Internal Name When Performing Computation
pub const FILE_ROW_NUM_COL_NAME: &str = "_file_row_num";
// Internal Name When Performing Computation
pub const TARGETS_HASH_COL: &str = "_targets_hash";
// Internal Name When Performing Computation
pub const KEYS_HASH_COL: &str = "_keys_hash";
// Internal Name When Performing Computation
pub const DIFF_STATUS_COL: &str = "_oxen_diff_status";

/// Internal Name For Evaluations Status
pub const EVAL_STATUS_COL: &str = "_oxen_eval_status";
// Internal Name For Evaluations Error
pub const EVAL_ERROR_COL: &str = "_oxen_eval_error";
// Internal Name For Evaluations Duration
pub const EVAL_DURATION_COL: &str = "_oxen_eval_duration";

// Data transfer
/// Threshold and segment size for the streamed-transfer path. Files at-or-below this size
/// are grouped, zipped, and transferred as one batch; files above it are split into
/// fixed-size segments of this many bytes and transferred in parallel. The same value
/// also sizes each parallel-transfer segment, so it serves a dual role (threshold + unit).
///
/// 10 MiB in production. Tests override this via `OXEN_STREAM_SEGMENT_SIZE` (read by
/// [`stream_segment_size`]) so test fixtures can be small while still exercising the
/// streamed-transfer code path.
///
/// Not to be confused with content-defined chunking of version files, which uses its
/// own terminology.
pub const STREAM_SEGMENT_SIZE: u64 = 1024 * 1024 * 10;
/// Standard buffer size for streaming I/O across the codebase — `BufReader` / `BufWriter`
/// capacities, per-chunk sizes in Channel hand-off pipelines, and similar.
pub const STREAMING_BUF_SIZE: usize = 10 * 1024 * 1024;
/// The largest file an upload session or a workspace upload accepts, 1 TiB. This is provisional, to
/// be raised when users need larger files.
pub const MAX_FILE_SIZE: u64 = 1024 * 1024 * 1024 * 1024;
// Allow up to N concurrent upload tasks
/// Allow up to N concurrent upload tasks
pub const MAX_CONCURRENT_UPLOADS: usize = 30;
/// Cap on parallel version-store calls (an existence or size probe, or a deletion) used when bulk
/// operations act on many hashes at once. Sized for network requests rather than CPU work, so it's
/// higher than `DEFAULT_NUM_WORKERS`.
pub const MAX_CONCURRENT_VERSION_PROBES: usize = 32;
// Limit zip file downloads to batches of size N
/// Limit zip file downloads to batches of size N
pub const MAX_ZIP_DOWNLOAD_SIZE: u64 = 1024 * 1024 * 1024; // 1 GB
/// The most pixels an image resize or a video thumbnail has on each side. It bounds the output
/// buffer a request can have the server allocate.
pub(crate) const MAX_RESIZE_DIMENSION: u32 = 2048;
/// The most cells, values and nulls alike, a JSON document may fill when decoded into a data frame.
/// Decoding this many cells of objects nested in an array takes more than 3 GiB.
pub(crate) const MAX_JSON_CELLS: u64 = 50_000_000;
// Retry and back off of upload tasks N times
/// Retry and back off of upload tasks N times
#[cfg(test)]
pub const NUM_HTTP_RETRIES: u64 = 1;
#[cfg(not(test))]
pub const NUM_HTTP_RETRIES: u64 = 5;
/// Number of workers
pub const DEFAULT_NUM_WORKERS: usize = 8;
/// Default vnode size
pub const DEFAULT_VNODE_SIZE: u64 = 10_000;

/// Pagination page size of 10
pub const DEFAULT_PAGE_SIZE: usize = 100;
/// Pagination page number of 1
pub const DEFAULT_PAGE_NUM: usize = 1;

/// Minimum client (CLI) version the server accepts on the wire. A standalone client-protocol
/// floor, independent of any repo/node format version.
pub const MIN_OXEN_CLIENT_VERSION: &str = "0.36.0";

/// Filepath used to track repo and server-level migration status
pub const LAST_MIGRATION_FILE: &str = "last_migration.txt";

/// Constraints for diff and compare size
pub const MAX_DISPLAY_DIRS: usize = 10;

// Oxen stack size
pub const OXEN_STACK_SIZE: usize = 16_777_216;

// Parse the maximum number of retries allowed on upload from environment variable
pub fn max_retries() -> usize {
    if let Ok(max_retries) = std::env::var("OXEN_NUM_RETRIES") {
        // If the environment variable is set, use that
        if let Ok(max_retries) = max_retries.parse::<usize>() {
            max_retries
        } else {
            // If parsing failed, fall back to default
            NUM_HTTP_RETRIES.try_into().unwrap()
        }
    } else {
        // Environment variable not set, use default
        NUM_HTTP_RETRIES.try_into().unwrap()
    }
}

/// Returns the active streamed-transfer segment size (see [`STREAM_SEGMENT_SIZE`]).
///
/// Reads `OXEN_STREAM_SEGMENT_SIZE` once at first call and caches the result for the
/// remainder of the process. The env var must be set before this function is first
/// invoked — that's why `bin/test` exports it before launching `oxen-server` and
/// the test runner.
pub fn stream_segment_size() -> u64 {
    static CACHED: LazyLock<u64> = LazyLock::new(|| {
        std::env::var("OXEN_STREAM_SEGMENT_SIZE")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(STREAM_SEGMENT_SIZE)
    });
    *CACHED
}
