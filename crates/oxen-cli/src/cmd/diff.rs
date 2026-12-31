use anyhow::Context;
use async_trait::async_trait;
use clap::{Arg, Command};
use colored::ColoredString;
use colored::Colorize;
use minus::Pager;
use std::fmt::Write;
use std::path::{Path, PathBuf};

use liboxen::core::df::pretty_print;
use liboxen::core::df::tabular;
use liboxen::error::OxenError;
use liboxen::model::diff::tabular_diff::TabularDiffMods;
use liboxen::model::diff::{ChangeType, DiffResult, MISSING_FILE_NAME, TextDiff};
use liboxen::opts::DiffOpts;
use liboxen::repositories;

use crate::cmd::RunCmd;

pub struct DiffCmd;

const NAME: &str = "diff";
const DIFFSEP: &str = "..";

fn writeln_to_pager(output: &mut Pager, text: &str) -> Result<(), anyhow::Error> {
    writeln!(output, "{text}").context("Could not write to pager.")
}

#[async_trait]
impl RunCmd for DiffCmd {
    fn name(&self) -> &str {
        NAME
    }

    fn args(&self) -> Command {
        // Setups the CLI args for the command

        Command::new(NAME)
            .about("Show changes between commits, commit and working tree, etc")
            .arg(
                Arg::new("commits_or_files")
                    .help(format!("Commits, commit ranges (commit1{DIFFSEP}commit2)"))
                    .num_args(0..)
                    .action(clap::ArgAction::Append)
                    .value_name("commit | branch"),
            )
            .arg(
                Arg::new("paths")
                    .help("Limit diff to specific paths")
                    .num_args(0..)
                    .last(true)
                    .action(clap::ArgAction::Append)
                    .value_name("path"),
            )
            .arg(
                Arg::new("keys")
                    .long("keys")
                    .short('k')
                    .help("Comma-separated list of columns to compare on")
                    .use_value_delimiter(true)
                    .action(clap::ArgAction::Set),
            )
            .arg(
                Arg::new("compares")
                    .long("compares")
                    .short('c')
                    .help("Comma-separated list of columns to compare changes between")
                    .use_value_delimiter(true)
                    .action(clap::ArgAction::Set),
            )
            .arg(
                Arg::new("output")
                    .long("output")
                    .short('o')
                    .help("Output directory path to write the results")
                    .action(clap::ArgAction::Set),
            )
    }

    async fn run(&self, args: &clap::ArgMatches) -> Result<(), anyhow::Error> {
        // Parse Args
        let opts = DiffCmd::parse_args(args);
        let output = opts.output.clone();

        let mut diff_result = repositories::diffs::diff(opts).await?;

        DiffCmd::print_diff_result(&diff_result)?;
        DiffCmd::maybe_save_diff_output(&mut diff_result, output)?;

        Ok(())
    }
}

impl DiffCmd {
    pub fn parse_args(args: &clap::ArgMatches) -> DiffOpts {
        let commits_or_files: Vec<String> = args
            .get_many::<String>("commits_or_files")
            .map(|values| values.cloned().collect())
            .unwrap_or_default();

        let paths: Vec<String> = args
            .get_many::<String>("paths")
            .map(|values| values.cloned().collect())
            .unwrap_or_default();

        let path = paths.first().map(PathBuf::from).unwrap_or_default();
        let (path_1, path_2, revision_1, revision_2) = match commits_or_files.as_slice() {
            // oxen diff [-- <path>]: what is staged, or HEAD, with the working tree
            [] => (path, None, None, None),
            [arg] => match arg.split_once(DIFFSEP) {
                // oxen diff <revision1>..<revision2> [-- <path>]
                Some((revision_1, revision_2)) => (
                    path,
                    None,
                    Some(revision_1.to_string()),
                    Some(revision_2.to_string()),
                ),
                // oxen diff <revision> [-- <path>]: the revision with the working tree
                None => (path, None, Some(arg.clone()), None),
            },
            // oxen diff <file1> <file2>: two files on disk
            [file_1, file_2] if Path::new(file_1).exists() && Path::new(file_2).exists() => (
                PathBuf::from(file_1),
                Some(PathBuf::from(file_2)),
                None,
                None,
            ),
            // oxen diff <revision1> <revision2> [-- <path>], leaving out any further arguments
            [revision_1, revision_2, ..] => (
                path,
                None,
                Some(revision_1.clone()),
                Some(revision_2.clone()),
            ),
        };

        let keys: Vec<String> = args
            .get_many::<String>("keys")
            .map(|values| values.cloned().collect())
            .unwrap_or_default();

        let targets: Vec<String> = args
            .get_many::<String>("compares")
            .map(|values| values.cloned().collect())
            .unwrap_or_default();

        let output = args.get_one::<String>("output").map(PathBuf::from);

        DiffOpts {
            repo_dir: None,
            path_1,
            path_2,
            keys,
            targets,
            revision_1,
            revision_2,
            output,
        }
    }

    pub fn print_diff_result(results: &Vec<DiffResult>) -> Result<(), anyhow::Error> {
        let mut p = Pager::new();

        for result in results {
            match result {
                DiffResult::Tabular(diff) => {
                    // println!("{:?}", ct.summary);
                    DiffCmd::print_file_names(&mut p, &diff.filename1, &diff.filename2)?;
                    DiffCmd::print_column_changes(&mut p, &diff.summary.modifications)?;
                    DiffCmd::print_row_changes(&mut p, &diff.summary.modifications)?;
                    writeln_to_pager(&mut p, pretty_print::df_to_str(&diff.contents).as_str())?;
                }
                DiffResult::Text(diff) => {
                    DiffCmd::print_text_diff(&mut p, diff)?;
                }
                DiffResult::Undiffable(files) => {
                    writeln_to_pager(&mut p, &files.to_string())?;
                }
            }
        }

        match minus::page_all(p) {
            Ok(_) => {}
            Err(e) => {
                eprintln!("Error while paging: {e}");
            }
        }

        Ok(())
    }

    fn print_row_changes(p: &mut Pager, mods: &TabularDiffMods) -> Result<(), anyhow::Error> {
        let mut outputs: Vec<ColoredString> = vec![];

        if mods.row_counts.modified + mods.row_counts.added + mods.row_counts.removed == 0 {
            println!();
            return Ok(());
        }

        outputs.push("\nRow changes: \n".into());
        if mods.row_counts.modified > 0 {
            outputs.push(format!("   Δ {} (modified)\n", mods.row_counts.modified).yellow());
        }

        if mods.row_counts.added > 0 {
            outputs.push(format!("   + {} (added)\n", mods.row_counts.added).green());
        }

        if mods.row_counts.removed > 0 {
            outputs.push(format!("   - {} (removed)\n", mods.row_counts.removed).red());
        }

        for output in outputs {
            writeln_to_pager(p, &output)?;
        }

        writeln_to_pager(p, "\n".to_string().as_str())?;

        Ok(())
    }

    // TODO: Truncate to "and x more"
    fn print_column_changes(p: &mut Pager, mods: &TabularDiffMods) -> Result<(), anyhow::Error> {
        let mut outputs: Vec<ColoredString> = vec![];

        if !mods.col_changes.added.is_empty() || !mods.col_changes.removed.is_empty() {
            outputs.push("Column changes:\n".into());
        }

        for col in &mods.col_changes.added {
            outputs.push(format!("   + {} ({})\n", col.name, col.dtype).green());
        }

        for col in &mods.col_changes.removed {
            outputs.push(format!("   - {} ({})\n", col.name, col.dtype).red());
        }

        for output in outputs {
            writeln_to_pager(p, &format!("{output}"))?;
        }

        Ok(())
    }

    fn print_file_names(
        p: &mut Pager,
        filename1: &Option<String>,
        filename2: &Option<String>,
    ) -> Result<(), anyhow::Error> {
        let filename1 = filename1.as_deref().unwrap_or(MISSING_FILE_NAME);
        let filename2 = filename2.as_deref().unwrap_or(MISSING_FILE_NAME);
        writeln_to_pager(
            p,
            &format!("--- from file: {filename1}\n+++ to file: {filename2}"),
        )
    }

    fn print_text_diff(p: &mut Pager, diff: &TextDiff) -> Result<(), anyhow::Error> {
        DiffCmd::print_file_names(p, &diff.filename1, &diff.filename2)?;

        for line in &diff.lines {
            match line.modification {
                ChangeType::Unchanged | ChangeType::Modified => writeln_to_pager(p, &line.text)?,
                ChangeType::Added => writeln_to_pager(p, &format!("+ {}", line.text.green()))?,
                ChangeType::Removed => writeln_to_pager(p, &format!("- {}", line.text.red()))?,
            }
        }
        Ok(())
    }

    pub fn maybe_save_diff_output(
        result: &mut Vec<DiffResult>,
        output: Option<PathBuf>,
    ) -> Result<(), OxenError> {
        for result in result {
            if let Some(ref file_path) = output {
                match result {
                    DiffResult::Tabular(result) => {
                        let mut df = result.contents.clone();
                        tabular::write_df(&mut df, file_path.clone())?;
                    }
                    DiffResult::Text(_) => {
                        println!("Saving to disk not supported for text output");
                    }
                    DiffResult::Undiffable(files) => {
                        println!("Nothing to save to disk: {files}");
                    }
                }
            }
        }
        // Save to disk if we have an output

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_args_revisions() {
        let cases: [(&[&str], _, _, _); 5] = [
            (&["diff"], None, None, ""),
            (&["diff", "main"], Some("main"), None, ""),
            (
                &["diff", "main", "--", "a.txt"],
                Some("main"),
                None,
                "a.txt",
            ),
            (&["diff", "main..HEAD"], Some("main"), Some("HEAD"), ""),
            (&["diff", "main", "HEAD"], Some("main"), Some("HEAD"), ""),
        ];
        for (args, revision_1, revision_2, path) in cases {
            let opts = DiffCmd::parse_args(&DiffCmd.args().get_matches_from(args));
            assert_eq!(
                (opts.revision_1.as_deref(), opts.revision_2.as_deref()),
                (revision_1, revision_2),
                "{args:?}"
            );
            assert_eq!(opts.path_1, Path::new(path), "{args:?}");
        }
    }
}
