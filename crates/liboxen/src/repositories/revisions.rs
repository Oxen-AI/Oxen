//! Revisions can either be commits by id or head commits on branches by name

use std::iter;
use std::path::{Path, PathBuf};

use crate::api;
use crate::api::client::file::GetFileOpts;
use crate::error::OxenError;
use crate::model::{Commit, LocalRepository};
use crate::repositories;
use crate::repositories::commits;
use crate::storage::BoxedByteStream;
use crate::tasks;

/// Get a commit object from a commit id or branch name
/// Returns Ok(None) if the revision does not exist
pub fn get(repo: &LocalRepository, revision: impl AsRef<str>) -> Result<Option<Commit>, OxenError> {
    let revision = revision.as_ref();
    if revision == "HEAD" {
        let commit = repositories::commits::head_commit(repo)?;
        return Ok(Some(commit));
    }

    let commit_id = repositories::branches::get_commit_id(repo, revision)?
        .unwrap_or_else(|| revision.to_string());
    let commit = repositories::commits::get_by_id(repo, &commit_id)?;
    Ok(commit)
}

/// Get a commit object from a commit id or branch name, off the async worker.
/// Returns Ok(None) if the revision does not exist
pub async fn get_async(
    repo: &LocalRepository,
    revision: &str,
) -> Result<Option<Commit>, OxenError> {
    let repo = repo.clone();
    let revision = revision.to_string();
    tasks::spawn_blocking(move || get(&repo, &revision)).await?
}

/// Split a `base..head` or `base...head` string into base, head, and whether it used three-dot
/// syntax. Three dots select the merge base of base and head (git's `base...head`), and two dots
/// compare the two revisions directly. Head may carry a path after its revision, and dots in that
/// path stay in head. Returns `None` when the string holds no `..`.
pub fn parse_base_head(base_head: &str) -> Option<(String, String, bool)> {
    // A revision never contains `..` or ends in `.` (`RefManager::is_invalid_branch_name` refuses
    // both in a branch name, and a commit id is hex), so the first `..` ends base, and a dot right
    // after it makes the range three-dot.
    let (base, rest) = base_head.split_once("..")?;
    let (head, three_dot) = match rest.strip_prefix('.') {
        Some(head) => (head, true),
        None => (rest, false),
    };
    Some((base.to_string(), head.to_string(), three_dot))
}

/// Split a `base..head` string into base and head, refusing `base...head` with a
/// `ThreeDotRangeUnsupported`. For callers with no merge-base behavior to offer. Returns `None`
/// when the string holds no `..`.
pub fn parse_two_dot(base_head: &str) -> Result<Option<(String, String)>, OxenError> {
    match parse_base_head(base_head) {
        Some((base, head, true)) => Err(OxenError::ThreeDotRangeUnsupported { base, head }),
        Some((base, head, false)) => Ok(Some((base, head))),
        None => Ok(None),
    }
}

/// Look up both ends of a `base..head` range by commit id, never resolving a branch name. An end
/// that is not a commit's id is a `RevisionNotFound`, base's first.
pub fn get_commit_range(
    repo: &LocalRepository,
    base: &str,
    head: &str,
) -> Result<(Commit, Commit), OxenError> {
    let base_commit =
        commits::get_by_id(repo, base)?.ok_or_else(|| OxenError::RevisionNotFound(base.into()))?;
    let head_commit =
        commits::get_by_id(repo, head)?.ok_or_else(|| OxenError::RevisionNotFound(head.into()))?;
    Ok((base_commit, head_commit))
}

/// Look up `base_head`, a commit id or a `base..head` range of two, by commit id alone. A range
/// also returns its head, and a three-dot range is refused as in [`parse_two_dot`].
pub fn get_commit_or_range(
    repo: &LocalRepository,
    base_head: &str,
) -> Result<(Commit, Option<Commit>), OxenError> {
    if let Some((base, head)) = parse_two_dot(base_head)? {
        let (base_commit, head_commit) = get_commit_range(repo, &base, &head)?;
        return Ok((base_commit, Some(head_commit)));
    }
    let commit = commits::get_by_id(repo, base_head)?
        .ok_or_else(|| OxenError::RevisionNotFound(base_head.into()))?;
    Ok((commit, None))
}

/// The sync core of [`get_by_longest_prefix_async`].
fn get_by_longest_prefix(
    repo: &LocalRepository,
    revision_path: &str,
) -> Result<Option<(Commit, PathBuf)>, OxenError> {
    let prefix_ends = revision_path
        .match_indices('/')
        .map(|(end, _)| end)
        .chain(iter::once(revision_path.len()));
    for end in prefix_ends.rev() {
        if let Some(commit) = get(repo, &revision_path[..end])? {
            let path = revision_path.get(end + 1..).unwrap_or_default();
            return Ok(Some((commit, PathBuf::from(path))));
        }
    }
    Ok(None)
}

/// Split a `revision/path` string at the longest leading run of `/`-separated components that
/// resolves to a revision (a branch name, which may itself contain `/`, a commit id, or `HEAD`),
/// and return that revision's commit with the rest of the string as a path, off the async worker.
/// The path is empty when the whole string is a revision. Returns Ok(None) if no leading run
/// resolves to a revision.
pub async fn get_by_longest_prefix_async(
    repo: &LocalRepository,
    revision_path: &str,
) -> Result<Option<(Commit, PathBuf)>, OxenError> {
    let repo = repo.clone();
    let revision_path = revision_path.to_string();
    tasks::spawn_blocking(move || get_by_longest_prefix(&repo, &revision_path)).await?
}

/// Streams the raw bytes of `path` as it existed at `revision`.
///
/// `revision` may be a branch name, a commit id, or `HEAD`. May make a network call to the
/// configured `origin` remote when the file's bytes aren't available locally, so a remote must be
/// set and reachable in that case. Errors if `revision` does not resolve to a commit, or if `path`
/// is not a file in that commit.
pub async fn get_version_stream_from_revision(
    repo: &LocalRepository,
    revision: &str,
    path: impl AsRef<Path>,
) -> Result<BoxedByteStream, OxenError> {
    let path = path.as_ref();

    let commit =
        get(repo, revision)?.ok_or_else(|| OxenError::RevisionNotFound(revision.into()))?;
    let file_node = repositories::tree::get_file_by_path(repo, &commit, path)?
        .ok_or_else(|| OxenError::entry_does_not_exist_in_commit(path, &commit.id))?;
    let hash = file_node.hash().to_string();

    let version_store = repo.version_store();
    if version_store.version_exists(&hash).await? {
        return Ok(Box::new(version_store.get_version_stream(&hash).await?));
    }

    // The file is known in the merkle tree but its bytes aren't stored locally;
    // stream them from the remote by the resolved commit id and path.
    let remote_repo = api::client::repositories::get_default_remote(repo).await?;
    api::client::file::get_file(&remote_repo, &commit.id, path, GetFileOpts::default()).await
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use crate::error::OxenError;
    use crate::{repositories, test, util};
    use tokio_stream::StreamExt;

    use super::{parse_base_head, parse_two_dot};

    #[test]
    fn test_parse_base_head() {
        // The third dot never bleeds into head, and dots in a path after head's revision stay in
        // head.
        for (base_head, expected) in [
            ("main..feature", ("main", "feature", false)),
            ("main...feature", ("main", "feature", true)),
            (
                "main..feature/a...b.csv",
                ("main", "feature/a...b.csv", false),
            ),
            (
                "main..feature/a..b.csv",
                ("main", "feature/a..b.csv", false),
            ),
            (
                "main..feature/dir.../a.csv",
                ("main", "feature/dir.../a.csv", false),
            ),
            (
                "main...feature/a...b.csv",
                ("main", "feature/a...b.csv", true),
            ),
        ] {
            let (base, head, three_dot) = parse_base_head(base_head).unwrap();
            assert_eq!(
                (base.as_str(), head.as_str(), three_dot),
                expected,
                "{base_head}"
            );
        }

        assert_eq!(parse_base_head("main"), None);

        // Callers with no merge-base behavior refuse three dots rather than read them as two.
        let two_dot = ("main".to_string(), "feature".to_string());
        assert_eq!(parse_two_dot("main..feature").unwrap(), Some(two_dot));
        let err = parse_two_dot("main...feature").unwrap_err();
        assert!(
            matches!(err, OxenError::ThreeDotRangeUnsupported { .. }),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn test_get_by_longest_prefix_splits_at_the_longest_revision() -> Result<(), OxenError> {
        test::run_one_commit_local_repo_test_async(|repo| async move {
            let head = repositories::commits::head_commit(&repo)?;
            for branch in ["feature", "feature/x", "a"] {
                repositories::branches::create_from_head(&repo, branch)?;
            }
            let split = |revision_path: &str| {
                repositories::revisions::get_by_longest_prefix(&repo, revision_path).map(|found| {
                    found.map(|(commit, path)| (commit.id, path.to_string_lossy().into_owned()))
                })
            };

            // Both `feature` and `feature/x` are branches, so the longer one takes the path's
            // second component.
            assert_eq!(
                split("feature/x/data/train.csv")?,
                Some((head.id.clone(), "data/train.csv".to_string()))
            );
            // The revision's name appearing again later in the path stays in the path.
            assert_eq!(
                split("a/x/a.txt")?,
                Some((head.id.clone(), "x/a.txt".to_string()))
            );
            assert_eq!(
                split(&format!("{}/README.md", head.id))?,
                Some((head.id.clone(), "README.md".to_string()))
            );
            assert_eq!(split("feature/x")?, Some((head.id.clone(), String::new())));
            assert_eq!(split("missing/data/train.csv")?, None);

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_get_version_stream_reads_committed_bytes_without_touching_worktree()
    -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let relative_path = PathBuf::from("hello.txt");
            let full_path = repo.path.join(&relative_path);

            util::fs::write_to_path(&full_path, "head version")?;
            repositories::add(&repo, &full_path).await?;
            repositories::commit(&repo, "add hello")?;

            // Modify the working tree so we can prove the read comes from the commit, not from
            // disk.
            util::fs::write_to_path(&full_path, "working version")?;

            let mut stream = repositories::revisions::get_version_stream_from_revision(
                &repo,
                "HEAD",
                &relative_path,
            )
            .await?;
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.next().await {
                bytes.extend_from_slice(&chunk?);
            }

            assert_eq!(String::from_utf8(bytes).unwrap(), "head version");
            assert_eq!(util::fs::read_from_path(&full_path)?, "working version");

            Ok(())
        })
        .await
    }
}
