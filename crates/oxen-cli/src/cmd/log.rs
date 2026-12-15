use anyhow::Context;
use async_trait::async_trait;
use clap::{Arg, ArgMatches, Command};
use colored::Colorize;
use minus::Pager;
use std::fmt::Write;
use time::format_description;

use liboxen::error::OxenError;
use liboxen::model::{Commit, LocalRepository};
use liboxen::repositories::commits;
use liboxen::repositories::revisions;

use crate::cmd::RunCmd;

pub struct LogCmd;

const NAME: &str = "log";

fn write_to_pager(output: &mut Pager, text: &str) -> Result<(), anyhow::Error> {
    writeln!(output, "{text}").context("Could not write to pager.")
}

#[async_trait]
impl RunCmd for LogCmd {
    fn name(&self) -> &str {
        NAME
    }

    fn args(&self) -> Command {
        Command::new(NAME)
            .about("See log of commits")
            .arg(
                Arg::new("revision")
                    .long("revision")
                    .help("A branch name, a commit id, or a range of two commit ids (`base..head`). Defaults to HEAD.")
                    .action(clap::ArgAction::Set),
            )
            .arg(
                Arg::new("number")
                    .long("number")
                    .short('n')
                    .help("Number of commits to show")
                    .default_value("20"),
            )
    }

    async fn run(&self, args: &ArgMatches) -> Result<(), anyhow::Error> {
        // Look up from the current dir for .oxen directory
        let repo = LocalRepository::from_current_dir()?;

        let num_commits = args
            .get_one::<String>("number")
            .expect("Must supply number")
            .parse::<usize>()
            .expect("number must be a valid integer.");
        let revision = args.get_one::<String>("revision").map(String::from);
        self.log_commits(&repo, revision, num_commits).await?;

        Ok(())
    }
}

/// The history `revision` selects: a `base..head` range of commit ids, or a branch name or commit
/// id and everything it reaches
fn history_of(repo: &LocalRepository, revision: &str) -> Result<Vec<Commit>, OxenError> {
    if let Some((base, head)) = revisions::parse_two_dot(revision)? {
        let (base_commit, head_commit) = revisions::get_commit_range(repo, &base, &head)?;
        return commits::list_between(repo, &base_commit, &head_commit);
    }
    let commit = revisions::get(repo, revision)?
        .ok_or_else(|| OxenError::RevisionNotFound(revision.into()))?;
    commits::list_from(repo, &commit)
}

impl LogCmd {
    pub async fn log_commits(
        &self,
        repo: &LocalRepository,
        revision: Option<String>,
        num_commits: usize,
    ) -> Result<(), anyhow::Error> {
        let history = history_of(repo, revision.as_deref().unwrap_or("HEAD"))?;
        let history = history.iter().take(num_commits);

        // Fri, 21 Oct 2022 16:08:39 -0700
        let format = format_description::parse_borrowed::<1>(
            "[weekday], [day] [month repr:long] [year] [hour]:[minute]:[second] [offset_hour sign:mandatory]",
        ).unwrap();

        let mut output = Pager::new();

        for commit in history {
            let commit_id_str = format!("commit {}", commit.id).yellow();
            write_to_pager(&mut output, &format!("{commit_id_str}\n"))?;
            write_to_pager(&mut output, &format!("Author: {}", commit.author))?;
            write_to_pager(
                &mut output,
                &format!("Date:   {}\n", commit.timestamp.format(&format).unwrap()),
            )?;
            write_to_pager(&mut output, &format!("    {}\n", commit.message))?;
        }

        match minus::page_all(output) {
            Ok(_) => {}
            Err(e) => {
                eprintln!("Error while paging: {e}");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use liboxen::error::OxenError;
    use liboxen::repositories::commits;
    use liboxen::test::run_one_commit_local_repo_test_async;

    use super::history_of;

    #[tokio::test]
    async fn test_log_history_of_a_revision() -> Result<(), OxenError> {
        run_one_commit_local_repo_test_async(|repo| async move {
            let head = commits::head_commit(&repo)?;
            let range = format!("{}..{}", head.id, head.id);
            let ids: Vec<String> = history_of(&repo, &range)?
                .into_iter()
                .map(|c| c.id)
                .collect();
            assert_eq!(ids, [head.id], "a range of two commit ids lists the range");
            let err = history_of(&repo, "nope").expect_err("no branch or commit is named nope");
            assert!(matches!(err, OxenError::RevisionNotFound(_)), "{err:?}");
            Ok(())
        })
        .await
    }
}
