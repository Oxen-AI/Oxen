//! The version files a repository has acknowledged as permanently lost.
//!
//! A version file is lost when no good copy of its bytes exists anywhere: every clone has dropped
//! it, or the bytes left at its path no longer hash to it. Acknowledging the loss keeps the rest
//! of the repository usable, since a read that finds nothing at one of these hashes leaves that
//! file out rather than failing whole, and a move between storage backends leaves it behind
//! rather than failing on bytes the target refuses.
//!
//! A read reaches for the bytes rather than hashing them, so a file whose bytes are still there
//! and no longer hash to their name is served as it always was, acknowledged or not, until
//! `clean_corrupted_versions` removes it and the acknowledgment takes over.
//!
//! The record is its own store under `.oxen/lost_versions`, outside the content-addressed store,
//! so the hash's own path still holds either the file's bytes or nothing. Sentinel bytes written
//! at that path would stop hashing to the name they are stored under, which the corrupt-version
//! scan deletes and a verify reports as corruption.

use std::collections::HashSet;
use std::path::PathBuf;
use std::str::FromStr;

use bytesize::ByteSize;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::constants::{LOST_VERSIONS_DIR, OXEN_HIDDEN_DIR};
use crate::core::repo_locks;
use crate::error::OxenError;
use crate::lmdb::store::{LmdbSlot, LmdbStore};
use crate::model::{LocalRepository, MerkleHash};

/// One entry per acknowledged version file, each a hash and a line or two about the loss, so a
/// repository that lost every version file it has still fits many times over.
const LOST_VERSIONS_MAP_SIZE: ByteSize = ByteSize::mib(256);
const LOST_VERSIONS_DB_NAME: &str = "lost_versions";

/// A version file whose bytes are gone, and the acknowledgment that they are not coming back.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LostVersion {
    /// The hash, spelled the way the version store keys the file by it.
    pub hash: String,
    #[serde(with = "time::serde::rfc3339")]
    pub acknowledged_at: OffsetDateTime,
    /// Who acknowledged the loss, as an operator's name or a remote's host.
    pub acknowledged_by: String,
    /// What the acknowledgment recorded about the loss.
    pub reason: String,
}

/// What an entry holds beyond the hash it is keyed by.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
struct Acknowledgment {
    #[serde(with = "time::serde::rfc3339::option")]
    acknowledged_at: Option<OffsetDateTime>,
    acknowledged_by: String,
    reason: String,
}

impl Acknowledgment {
    fn into_lost(self, hash: String) -> LostVersion {
        LostVersion {
            hash,
            acknowledged_at: self.acknowledged_at.unwrap_or(OffsetDateTime::UNIX_EPOCH),
            acknowledged_by: self.acknowledged_by,
            reason: self.reason,
        }
    }
}

/// One repository's acknowledged losses. Its env opens on the first read or write.
struct LostVersionsStore {
    lmdb: LmdbSlot,
}

impl LostVersionsStore {
    fn new(repo: &LocalRepository) -> Self {
        LostVersionsStore {
            lmdb: LmdbSlot::new(store_dir(repo)),
        }
    }

    /// Every acknowledgment the repository carries.
    fn list(&self) -> Result<Vec<LostVersion>, OxenError> {
        self.read(|db, txn| {
            let mut lost = Vec::new();
            for entry in db.iter(txn)? {
                let (hash, acknowledgment) = entry?;
                let acknowledgment: Acknowledgment = serde_json::from_slice(&acknowledgment)?;
                lost.push(acknowledgment.into_lost(String::from_utf8_lossy(&hash).into_owned()));
            }
            Ok(lost)
        })
    }

    /// The hashes [`LostVersionsStore::list`] reports, for a caller checking a batch at once.
    fn hashes(&self) -> Result<HashSet<String>, OxenError> {
        self.read(|db, txn| {
            let mut hashes = HashSet::new();
            for hash in db.iter_keys(txn)? {
                hashes.insert(String::from_utf8_lossy(hash?).into_owned());
            }
            Ok(hashes)
        })
    }

    fn contains(&self, hash: MerkleHash) -> Result<bool, OxenError> {
        self.read(|db, txn| Ok(db.contains(txn, hash.to_string().as_bytes())?))
    }

    /// Record every hash the repository has not acknowledged already, in one commit, and report
    /// what each one now carries.
    fn acknowledge(
        &self,
        hashes: &[MerkleHash],
        acknowledged_by: &str,
        reason: &str,
    ) -> Result<Vec<LostVersion>, OxenError> {
        self.write(|db, txn| {
            let mut acknowledged = Vec::with_capacity(hashes.len());
            let mut added = 0;
            for hash in hashes {
                let hash = hash.to_string();
                if let Some(already) = db.get(txn, hash.as_bytes())? {
                    let already: Acknowledgment = serde_json::from_slice(&already)?;
                    acknowledged.push(already.into_lost(hash));
                    continue;
                }
                let acknowledgment = Acknowledgment {
                    acknowledged_at: Some(OffsetDateTime::now_utc()),
                    acknowledged_by: acknowledged_by.to_string(),
                    reason: reason.to_string(),
                };
                db.put(txn, hash.as_bytes(), &serde_json::to_vec(&acknowledgment)?)?;
                acknowledged.push(acknowledgment.into_lost(hash));
                added += 1;
            }
            if added > 0 {
                tracing::warn!(
                    oxen.lost_version_count = added,
                    "Acknowledged version files as permanently lost"
                );
            }
            Ok(acknowledged)
        })
    }
}

impl LmdbStore for LostVersionsStore {
    const LMDB_MAP_SIZE: ByteSize = LOST_VERSIONS_MAP_SIZE;
    const LMDB_DB_NAME: &'static str = LOST_VERSIONS_DB_NAME;

    fn lmdb_slot(&self) -> &LmdbSlot {
        &self.lmdb
    }
}

fn store_dir(repo: &LocalRepository) -> PathBuf {
    repo.path.join(OXEN_HIDDEN_DIR).join(LOST_VERSIONS_DIR)
}

/// Every version file this repository has acknowledged as lost.
pub fn list(repo: &LocalRepository) -> Result<Vec<LostVersion>, OxenError> {
    LostVersionsStore::new(repo).list()
}

/// The hashes [`list`] reports, for a caller checking a batch of them at once.
pub(crate) fn hashes(repo: &LocalRepository) -> Result<HashSet<String>, OxenError> {
    LostVersionsStore::new(repo).hashes()
}

/// Whether `hash` names a version file this repository has acknowledged as lost.
pub(crate) fn is_lost(repo: &LocalRepository, hash: MerkleHash) -> Result<bool, OxenError> {
    LostVersionsStore::new(repo).contains(hash)
}

/// Split `batch` into the ones this repository has acknowledged as lost and the ones it has not,
/// each compared by the spelling the version store keys its file by. A hash that does not parse
/// is not one the store ever wrote, so it comes back among the ones that were not acknowledged.
pub fn split_lost(
    repo: &LocalRepository,
    batch: Vec<String>,
) -> Result<(Vec<String>, Vec<String>), OxenError> {
    let acknowledged = hashes(repo)?;
    Ok(batch.into_iter().partition(|hash| {
        MerkleHash::from_str(hash).is_ok_and(|parsed| acknowledged.contains(&parsed.to_string()))
    }))
}

/// Acknowledge that every hash in `hashes` names a version file whose bytes are gone for good, in
/// one commit, and report the record each one now carries. A hash the repository has already
/// acknowledged keeps the acknowledgment it has.
///
/// Call it outside an exclusive section, since it registers a write in flight.
pub fn acknowledge_lost(
    repo: &LocalRepository,
    hashes: &[MerkleHash],
    acknowledged_by: &str,
    reason: &str,
) -> Result<Vec<LostVersion>, OxenError> {
    // Held across the commit, so no maintenance operation runs its exclusive section while an
    // acknowledgment lands.
    let _write = repo_locks::begin_write(repo)?;
    LostVersionsStore::new(repo).acknowledge(hashes, acknowledged_by, reason)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test;

    #[test]
    fn test_list_is_empty_without_a_record() -> Result<(), OxenError> {
        test::run_empty_local_repo_test(|repo| {
            assert!(list(&repo)?.is_empty());
            assert!(!is_lost(&repo, MerkleHash::new(0xab))?);
            Ok(())
        })
    }

    #[test]
    fn test_acknowledge_lost_records_the_hash_once() -> Result<(), OxenError> {
        test::run_empty_local_repo_test(|repo| {
            let hash = MerkleHash::new(0xab);
            let first = acknowledge_lost(&repo, &[hash], "operator", "corrupted before the move")?;
            assert_eq!(first[0].hash, "ab");
            assert!(is_lost(&repo, hash)?);

            // A second acknowledgment keeps the first one's record rather than replacing it.
            let again = acknowledge_lost(&repo, &[hash], "someone else", "another reason")?;
            assert_eq!(again, first);
            assert_eq!(list(&repo)?.len(), 1);
            Ok(())
        })
    }

    #[test]
    fn test_acknowledge_lost_keys_by_canonical_spelling() -> Result<(), OxenError> {
        test::run_empty_local_repo_test(|repo| {
            acknowledge_lost(&repo, &[MerkleHash::new(0xab)], "operator", "gone")?;
            assert_eq!(hashes(&repo)?, HashSet::from(["ab".to_string()]));

            // The spelling an upload canonicalized away still finds the entry.
            let (lost, missing) = split_lost(&repo, vec!["00AB".to_string(), "cd".to_string()])?;
            assert_eq!(lost, vec!["00AB".to_string()]);
            assert_eq!(missing, vec!["cd".to_string()]);
            Ok(())
        })
    }

    #[test]
    fn test_acknowledge_lost_records_a_batch_in_one_commit() -> Result<(), OxenError> {
        test::run_empty_local_repo_test(|repo| {
            let batch = [MerkleHash::new(0xab), MerkleHash::new(0xcd)];
            let acknowledged = acknowledge_lost(&repo, &batch, "operator", "gone everywhere")?;
            assert_eq!(acknowledged.len(), 2);
            assert_eq!(
                hashes(&repo)?,
                HashSet::from(["ab".to_string(), "cd".to_string()])
            );
            Ok(())
        })
    }
}
