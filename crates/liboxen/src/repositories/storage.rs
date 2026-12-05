//! Moving a repository's version files between the local and S3 storage backends.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::LazyLock;

use futures_util::{StreamExt, stream};
use parking_lot::Mutex;
use tokio_util::io::StreamReader;

use crate::config::RepositoryConfig;
use crate::constants::MAX_CONCURRENT_VERSION_PROBES;
use crate::core::repo_locks;
use crate::error::OxenError;
use crate::model::LocalRepository;
use crate::repositories::lost_versions;
use crate::storage::{StorageConfig, StorageKind, VersionStore, create_version_store};
use crate::tasks;
use crate::util;

/// Move `repo`'s version files to the `kind` backend, switch the repository to it, and delete the
/// old backend's copies. Does nothing when `repo` is already on `kind`.
///
/// Writes to `repo` keep landing while most of the files copy, and are refused only while the move
/// copies what arrived since and switches. A move that stops part-way is finished by running it
/// again, and one that stops while deleting leaves the rest of the old copies in place.
///
/// # Errors
/// [`OxenError::S3BackendMissingServerOpts`] when moving to S3 on a server with no bucket, and
/// [`OxenError::S3RepoWithoutIdentity`] when moving to S3 a repository that records no UUID, and
/// [`OxenError::StorageChangedDuringMove`] when another operation switched `repo`'s storage while
/// this move copied, and [`OxenError::StorageMoveInProgress`] when another move of `repo` is still
/// running in this process.
#[tracing::instrument(
    skip_all,
    fields(oxen.repository_path = %repo.path.display(), oxen.target_storage_kind = %kind)
)]
pub async fn move_to(repo: &LocalRepository, kind: StorageKind) -> Result<(), OxenError> {
    let _moving = MoveInProgress::begin(repo)?;
    if repo.storage_config().kind == kind {
        tracing::info!("The repository is already on this storage");
        return Ok(());
    }
    let to = StorageConfig {
        kind,
        versions_path: None,
    };
    let source = repo.version_store();
    let target = create_version_store(&repo.path, &to, repo.repo_uuid(), repo.server_s3_opts())?;
    let (source, target) = (source.as_ref(), target.as_ref());

    target.init().await?;
    let lost = read_acknowledged(repo).await?;
    let moved = copy_missing(source, target, Vec::new(), &lost).await?;
    let moved =
        repo_locks::with_repo_exclusive(repo, catch_up_and_switch(repo, source, target, moved))
            .await?;
    delete_old_copies(repo, source, &moved).await;
    Ok(())
}

/// The directories of the repositories this process is moving.
static MOVING: LazyLock<Mutex<HashSet<PathBuf>>> = LazyLock::new(Default::default);

/// One repository's move, which keeps any other move of that repository from starting until this
/// drops.
struct MoveInProgress {
    repo_dir: PathBuf,
}

impl MoveInProgress {
    /// Records a move of `repo`, or refuses with [`OxenError::StorageMoveInProgress`] when one is
    /// already running.
    fn begin(repo: &LocalRepository) -> Result<Self, OxenError> {
        if !MOVING.lock().insert(repo.path.clone()) {
            return Err(OxenError::StorageMoveInProgress(repo.path.clone().into()));
        }
        Ok(Self {
            repo_dir: repo.path.clone(),
        })
    }
}

impl Drop for MoveInProgress {
    fn drop(&mut self) {
        MOVING.lock().remove(&self.repo_dir);
    }
}

/// Copy what `target` lacks beyond `moved`, the hashes an earlier pass moved, switch `repo` to
/// `target`'s backend, and return the hashes of every version file `target` now holds for `repo`.
/// Refuses when `repo`'s storage has changed since it was loaded. Run with `repo` held exclusively.
async fn catch_up_and_switch(
    repo: &LocalRepository,
    source: &dyn VersionStore,
    target: &dyn VersionStore,
    moved: Vec<String>,
) -> Result<Vec<String>, OxenError> {
    let path = util::fs::config_filepath(&repo.path);
    let mut config = RepositoryConfig::from_file(&path)?;
    if config.storage.clone().unwrap_or_default() != *repo.storage_config() {
        return Err(OxenError::StorageChangedDuringMove(
            repo.path.clone().into(),
        ));
    }

    let lost = read_acknowledged(repo).await?;
    let moved = copy_missing(source, target, moved, &lost).await?;
    let kind = target.storage_kind();
    config.storage = Some(StorageConfig {
        kind,
        versions_path: None,
    });
    config.save(&path)?;
    tracing::info!(oxen.target_storage_kind = %kind, oxen.moved_version_count = moved.len(), "Switched the repository to its new storage");
    Ok(moved)
}

/// Delete `moved` from `source`, the store `repo` has switched away from, while holding a write on
/// `repo`, so pushes continue and a second move or a prune waits for the delete to finish. A copy
/// that is not deleted only costs space.
async fn delete_old_copies(repo: &LocalRepository, source: &dyn VersionStore, moved: &[String]) {
    let from = repo.storage_config().kind;
    let _write = match repo_locks::begin_write(repo) {
        Ok(write) => write,
        Err(err) => {
            tracing::warn!(
                oxen.source_storage_kind = %from,
                exception.message = %err,
                "Left every version file on the storage a repository moved from"
            );
            return;
        }
    };
    tracing::info!(oxen.source_storage_kind = %from, oxen.moved_version_count = moved.len(), "Deleting the old copies of the version files");
    let undeleted = stream::iter(moved.iter().cloned())
        .map(|hash| async move {
            let result = source.delete_version(&hash).await;
            if let Err(err) = &result {
                tracing::warn!(oxen.file_hash = %hash, exception.message = %err, "Failed to delete the old copy of a version");
            }
            result.is_err()
        })
        .buffer_unordered(MAX_CONCURRENT_VERSION_PROBES)
        .fold(0, |count, failed| async move { count + usize::from(failed) })
        .await;
    if undeleted > 0 {
        tracing::error!(
            oxen.undeleted_version_count = undeleted,
            oxen.source_storage_kind = %from,
            "Left version files on the storage a repository moved from"
        );
    }
}

/// The version files `repo` has acknowledged as permanently lost, read off the runtime's threads.
async fn read_acknowledged(repo: &LocalRepository) -> Result<HashSet<String>, OxenError> {
    let repo = repo.clone();
    tasks::spawn_blocking(move || lost_versions::hashes(&repo)).await?
}

/// Copy into `target` every version file `source` holds that `target` lacks, other than those in
/// `moved`, and return `moved` together with the hashes of every other version file `source`
/// holds, all of which `target` then holds too.
///
/// A version file whose data `source` lacks, such as one whose chunked upload has not completed,
/// is left out. A version file in `lost`, which the repository has acknowledged as gone, is copied
/// like any other, and left where it is when that copy fails, since bytes that no longer hash to
/// their name would otherwise fail the whole move.
async fn copy_missing(
    source: &dyn VersionStore,
    target: &dyn VersionStore,
    mut moved: Vec<String>,
    lost: &HashSet<String>,
) -> Result<Vec<String>, OxenError> {
    let skip: HashSet<&str> = moved.iter().map(String::as_str).collect();
    let mut to_move: Vec<String> = source
        .list_versions()
        .await?
        .into_iter()
        .filter(|hash| !skip.contains(hash.as_str()))
        .collect();
    let without_data: HashSet<String> = source
        .find_missing_versions(&to_move)
        .await?
        .into_iter()
        .collect();
    to_move.retain(|hash| !without_data.contains(hash));

    let missing = target.find_missing_versions(&to_move).await?;
    tracing::info!(
        oxen.moved_version_count = moved.len(),
        oxen.found_version_count = to_move.len(),
        oxen.missing_version_count = missing.len(),
        "Copying the version files the target storage lacks"
    );
    // Finish every copy before returning an error, so no upload is dropped part-way.
    let copies: Vec<(String, Result<(), OxenError>)> = stream::iter(missing)
        .map(|hash| async move {
            let copied = async {
                let stream = source.get_version_stream(&hash).await?;
                let size = stream.size();
                let reader = StreamReader::new(stream);
                target
                    .store_version_from_reader(&hash, Box::new(reader), size)
                    .await
            }
            .await;
            (hash, copied)
        })
        .buffer_unordered(MAX_CONCURRENT_VERSION_PROBES)
        .collect()
        .await;

    let mut left_behind: HashSet<String> = HashSet::new();
    let mut failure = None;
    for (hash, copied) in copies {
        let Err(err) = copied else { continue };
        if lost.contains(&hash) {
            tracing::warn!(
                oxen.file_hash = %hash,
                exception.message = %err,
                "Left a version file acknowledged as lost on the storage moved from"
            );
            left_behind.insert(hash);
        } else if failure.is_none() {
            failure = Some(err);
        }
    }
    if let Some(err) = failure {
        return Err(err);
    }

    to_move.retain(|hash| !left_behind.contains(hash));
    moved.append(&mut to_move);
    Ok(moved)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use std::str::FromStr;

    use super::*;
    use crate::model::MerkleHash;
    use crate::storage::VersionLocation;
    use crate::storage::s3;
    use crate::test;
    use crate::util::hasher;

    #[tokio::test]
    async fn test_move_leaves_behind_a_corrupt_version_acknowledged_as_lost()
    -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let (bucket, _tmp, _server) = s3::tests::setup().await;
            let local = repo.version_store();
            let kept = hasher::hash_buffer(b"kept");
            local
                .store_version(&kept, Bytes::from_static(b"kept"))
                .await?;
            let corrupt = hasher::hash_buffer(b"corrupt");
            local
                .store_version(&corrupt, Bytes::from_static(b"corrupt"))
                .await?;
            // Bytes an interrupted write left behind, which no longer hash to the name they are
            // stored under, so the target refuses them and the whole move used to fail.
            let VersionLocation::Local(path) = local.version_location(&corrupt).await? else {
                panic!("the test repository is not on local storage");
            };
            std::fs::write(&path, b"interrupted")?;
            lost_versions::acknowledge_lost(
                &repo,
                &[MerkleHash::from_str(&corrupt)?],
                "operator",
                "corrupted by an interrupted write",
            )?;

            let acknowledged = lost_versions::hashes(&repo)?;
            let moved = copy_missing(local.as_ref(), &bucket, Vec::new(), &acknowledged).await?;

            assert_eq!(moved, vec![kept.clone()], "only the readable file moves");
            assert!(
                bucket.version_exists(&kept).await?,
                "the readable file reaches the target store"
            );
            assert!(
                !bucket.version_exists(&corrupt).await?,
                "the acknowledged file is left where it is"
            );
            Ok(())
        })
        .await
    }

    /// A version file acknowledged as lost whose bytes are still readable moves like any other,
    /// so an acknowledgment made in error costs no data.
    #[tokio::test]
    async fn test_move_carries_a_readable_version_acknowledged_as_lost() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let (bucket, _tmp, _server) = s3::tests::setup().await;
            let local = repo.version_store();
            let readable = hasher::hash_buffer(b"readable");
            local
                .store_version(&readable, Bytes::from_static(b"readable"))
                .await?;
            lost_versions::acknowledge_lost(
                &repo,
                &[MerkleHash::from_str(&readable)?],
                "operator",
                "acknowledged in error",
            )?;

            let acknowledged = lost_versions::hashes(&repo)?;
            let moved = copy_missing(local.as_ref(), &bucket, Vec::new(), &acknowledged).await?;

            assert_eq!(moved, vec![readable.clone()]);
            assert!(bucket.version_exists(&readable).await?);
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_move_versions_to_s3_and_back() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let moving = MoveInProgress::begin(&repo)?;
            assert!(
                matches!(
                    move_to(&repo, StorageKind::S3).await,
                    Err(OxenError::StorageMoveInProgress(_))
                ),
                "a repository already moving refuses a second move"
            );
            drop(moving);
            assert!(
                matches!(
                    move_to(&repo, StorageKind::S3).await,
                    Err(OxenError::S3BackendMissingServerOpts)
                ),
                "a repository on a server with no S3 bucket cannot move to S3, once no move runs"
            );

            let (bucket, _tmp, _server) = s3::tests::setup().await;
            let local = repo.version_store();
            let mut hashes = Vec::new();
            for content in ["first", "second", "third"] {
                let hash = hasher::hash_buffer(content.as_bytes());
                local.store_version(&hash, Bytes::from(content)).await?;
                hashes.push(hash);
            }
            // S3 already holds one, as after an earlier move that stopped part-way.
            bucket
                .store_version(&hashes[0], Bytes::from("first"))
                .await?;
            // A version with chunks and no data yet, as during a chunked upload.
            let unfinished = hasher::hash_buffer(b"unfinished");
            local
                .store_version_chunk(&unfinished, 0, Bytes::from("unfin"))
                .await?;

            let moved = copy_missing(local.as_ref(), &bucket, Vec::new(), &HashSet::new()).await?;
            let mut sorted = moved.clone();
            sorted.sort();
            let mut expected = hashes.clone();
            expected.sort();
            assert_eq!(
                sorted, expected,
                "every version with data is copied, and only those"
            );

            // Lands after the first copy, as a push while the bulk of the files copy would.
            let late = hasher::hash_buffer(b"fourth");
            local.store_version(&late, Bytes::from("fourth")).await?;
            hashes.push(late.clone());

            let moved = catch_up_and_switch(&repo, local.as_ref(), &bucket, moved).await?;
            assert!(
                bucket.version_exists(&late).await?,
                "the final pass copies what arrived after the first"
            );
            assert_eq!(
                LocalRepository::from_dir(&repo.path)?.storage_config().kind,
                StorageKind::S3
            );
            delete_old_copies(&repo, local.as_ref(), &moved).await;
            for hash in &hashes {
                assert!(
                    !local.version_exists(hash).await?,
                    "the local copy of {hash} is deleted once S3 holds it"
                );
            }
            assert!(
                matches!(
                    catch_up_and_switch(&repo, local.as_ref(), &bucket, Vec::new()).await,
                    Err(OxenError::StorageChangedDuringMove(_))
                ),
                "a move begun before another one switched the repository stops"
            );

            let on_s3 = LocalRepository::from_dir(&repo.path)?;
            let moved = copy_missing(&bucket, local.as_ref(), Vec::new(), &HashSet::new()).await?;
            let moved = catch_up_and_switch(&on_s3, &bucket, local.as_ref(), moved).await?;
            delete_old_copies(&on_s3, &bucket, &moved).await;
            let back = LocalRepository::from_dir(&repo.path)?;
            assert_eq!(back.storage_config().kind, StorageKind::Local);
            for hash in &hashes {
                assert!(
                    local.version_exists(hash).await?,
                    "{hash} is back on local storage"
                );
            }
            assert_eq!(
                bucket.find_missing_versions(&hashes).await?.len(),
                hashes.len(),
                "the S3 copies are deleted once local storage holds them"
            );

            move_to(&back, StorageKind::Local).await?;
            Ok(())
        })
        .await
    }
}
