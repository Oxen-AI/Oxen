use crate::error::OxenError;

use rocksdb::{DB, IteratorMode, WriteBatch, WriteOptions};
use std::str;

/// More efficient than get since it does not actual deserialize the value
pub fn has_key<S: AsRef<str>>(db: &DB, key: S) -> bool {
    let key = key.as_ref();
    let bytes = key.as_bytes();
    match db.get_pinned(bytes) {
        Ok(Some(_value)) => true,
        Ok(None) => false,
        Err(err) => {
            log::error!("Error checking for entry: {err}");
            false
        }
    }
}

/// Count the number of entries in the db
pub fn count(db: &DB) -> Result<usize, OxenError> {
    let iter = db.iterator(IteratorMode::Start);
    Ok(iter.count())
}

/// Remove key from database
pub fn delete<S: AsRef<str>>(db: &DB, key: S) -> Result<(), OxenError> {
    let key = key.as_ref();
    log::debug!("kv_db::delete {:?} from db: {:?}", key, db.path());

    db.delete(key)?;
    Ok(())
}

/// More efficient than `list` since it does not deserialize the values
pub fn list_keys(db: &DB) -> Result<Vec<String>, OxenError> {
    let iter = db.iterator(IteratorMode::Start);
    let mut keys: Vec<String> = vec![];
    for item in iter {
        match item {
            Ok((key, _value)) => {
                match str::from_utf8(&key) {
                    Ok(key) => {
                        // return full path
                        keys.push(String::from(key));
                    }
                    _ => {
                        log::error!("list_keys() Could not decode key {key:?}")
                    }
                }
            }
            _ => {
                return Err(OxenError::basic_str(
                    "Could not read iterate over db values",
                ));
            }
        }
    }
    Ok(keys)
}

/// Remove all values from the db in one atomic write, so a reader sees either every value or none
pub fn clear(db: &DB) -> Result<(), OxenError> {
    let iter = db.iterator(IteratorMode::Start);
    let mut batch = WriteBatch::default();
    for item in iter {
        match item {
            Ok((key, _)) => {
                batch.delete(key);
            }
            _ => {
                return Err(OxenError::basic_str(
                    "Could not read iterate over db values",
                ));
            }
        }
    }
    db.write(batch)?;
    Ok(())
}

/// Applies `batch` in one atomic write and syncs it. On macOS the sync is a plain `fsync(2)`, so a
/// power loss can still lose the write until `sync_filesystem` or an `AtomicFile` publish drains the
/// drive's cache.
pub(crate) fn write_synced(db: &DB, batch: WriteBatch) -> Result<(), OxenError> {
    let mut opts = WriteOptions::default();
    opts.set_sync(true);
    db.write_opt(batch, &opts)?;
    Ok(())
}
