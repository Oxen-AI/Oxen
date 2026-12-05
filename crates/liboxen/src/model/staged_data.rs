use colored::{ColoredString, Colorize};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};

use crate::config::RepositoryConfig;
use crate::model::{
    StagedEntry, StagedEntryStatus, StagedSchema, SummarizedStagedDirStats,
    merge_conflict::EntryMergeConflict,
};

// TODO: Display if in Remote mode repo;

pub const MSG_CLEAN_REPO: &str = "nothing to commit, working tree clean\n";
pub const MSG_OXEN_ADD_FILE_EXAMPLE: &str =
    "  (use \"oxen add <file>...\" to update what will be committed)\n";
pub const MSG_OXEN_UNSYNCED_FILE_EXAMPLE: &str =
    "  (use \"oxen restore <file>...\" to download file contents)\n";
pub const MSG_OXEN_RM_FILE_EXAMPLE: &str =
    "  (use \"oxen add/rm <file>...\" to update what will be committed)\n";
pub const MSG_OXEN_ADD_DIR_EXAMPLE: &str =
    "  (use \"oxen add <dir>...\" to update what will be committed)\n";
pub const MSG_OXEN_UNSYNCED_DIR_EXAMPLE: &str =
    "  (use \"oxen restore <dir>...\" to download directories)\n";
pub const MSG_OXEN_RM_DIR_EXAMPLE: &str =
    "  (use \"oxen add/rm <dir>...\" to update what will be committed)\n";
pub const MSG_OXEN_ADD_FILE_RESOLVE_CONFLICT: &str =
    "  (use \"oxen add <file>...\" to mark resolution)\n";
pub const MSG_OXEN_RESTORE_FILE: &str =
    "  (use \"oxen restore <file>...\" to discard changes in working directory)";
pub const MSG_OXEN_RESTORE_STAGED_FILE: &str =
    "  (use \"oxen restore --staged <file> ...\" to unstage)\n";
pub const MSG_OXEN_SHOW_SCHEMA_STAGED: &str =
    "  (use \"oxen schemas --staged <PATH_OR_HASH>\" to view staged schema)\n";

#[derive(Debug, Clone)]
pub struct StagedDataOpts {
    pub paths: Vec<PathBuf>, // Paths to start the search at
    pub skip: usize,
    pub limit: usize,
    pub print_all: bool,
    pub is_remote: bool,
    pub ignore: Option<HashSet<PathBuf>>,
}

impl StagedDataOpts {
    pub fn from_paths(paths: &[PathBuf]) -> StagedDataOpts {
        StagedDataOpts {
            paths: paths.to_owned(),
            ..Default::default()
        }
    }

    pub fn from_paths_remote_mode(paths: &[PathBuf]) -> StagedDataOpts {
        StagedDataOpts {
            paths: paths.to_owned(),
            is_remote: true,
            ..Default::default()
        }
    }
}

impl Default for StagedDataOpts {
    fn default() -> StagedDataOpts {
        StagedDataOpts {
            paths: vec![PathBuf::from("")],
            skip: 0,
            limit: 10,
            print_all: false,
            is_remote: false,
            ignore: None,
        }
    }
}

impl fmt::Display for StagedData {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let opts = StagedDataOpts::default();
        let outputs = self.__collect_outputs(&opts);

        for output in outputs {
            write!(f, "{output}")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct StagedData {
    pub staged_dirs: SummarizedStagedDirStats,
    pub staged_files: HashMap<PathBuf, StagedEntry>, // All the staged entries will be in here
    pub staged_schemas: HashMap<PathBuf, StagedSchema>, // All the staged entrisumes will be in here
    pub untracked_dirs: Vec<(PathBuf, usize)>,
    pub untracked_files: Vec<PathBuf>,
    pub unsynced_dirs: Vec<(PathBuf, usize)>,
    pub unsynced_files: Vec<PathBuf>,
    /// Tracked files whose working copy differs from what is staged for them, or from HEAD. A
    /// remote-mode repository compares only the files with nothing staged.
    pub modified_files: HashSet<PathBuf>,
    pub moved_files: Vec<(PathBuf, PathBuf, String)>,
    pub removed_files: HashSet<PathBuf>,
    /// Files whose working copy differs from HEAD AND whose HEAD-expected blob is missing
    /// from the local version store. The user can't fix these with `oxen restore` alone —
    /// they'd hit `RestoreFailed` / `VersionStoreDataMissing` because there's nothing to
    /// restore from. Surfaced separately so the user knows to run `oxen fetch
    /// --missing-files` first.
    pub unrestorable_files: HashSet<PathBuf>,
    /// Files whose version file the repository has acknowledged as permanently lost, which no
    /// fetch can put back. Mutually exclusive with `unrestorable_files` for the same path.
    pub lost_files: HashSet<PathBuf>,
    pub merge_conflicts: Vec<EntryMergeConflict>,
}

impl StagedData {
    pub fn empty() -> StagedData {
        StagedData {
            staged_dirs: SummarizedStagedDirStats::new(),
            staged_files: HashMap::new(),
            staged_schemas: HashMap::new(),
            untracked_dirs: vec![],
            untracked_files: vec![],
            unsynced_dirs: vec![],
            unsynced_files: vec![],
            modified_files: HashSet::new(),
            removed_files: HashSet::new(),
            unrestorable_files: HashSet::new(),
            lost_files: HashSet::new(),
            moved_files: vec![],
            merge_conflicts: vec![],
        }
    }

    // Unsynced dirs and files not included
    pub fn is_clean(&self) -> bool {
        self.staged_files.is_empty()
            && self.staged_dirs.is_empty()
            && self.staged_schemas.is_empty()
            && self.untracked_files.is_empty()
            && self.untracked_dirs.is_empty()
            && self.modified_files.is_empty()
            && self.removed_files.is_empty()
            && self.unrestorable_files.is_empty()
            && self.lost_files.is_empty()
            && self.merge_conflicts.is_empty()
            && self.moved_files.is_empty()
    }

    /// Paths in the staged set whose entry carries this status.
    pub fn paths_with_status(&self, status: StagedEntryStatus) -> impl Iterator<Item = &PathBuf> {
        self.staged_files
            .iter()
            .filter(move |(_, entry)| entry.status == status)
            .map(|(path, _)| path)
    }

    pub fn has_modified_entries(&self) -> bool {
        !self.modified_files.is_empty()
            || !self.unrestorable_files.is_empty()
            || !self.lost_files.is_empty()
    }

    pub fn has_merge_conflicts(&self) -> bool {
        !self.merge_conflicts.is_empty()
    }

    /// Line by line output that we want to print
    ///
    /// # Arguments
    ///
    /// * `skip` - File index to skip printing for
    /// * `limit` - Max number of files to show
    /// * `print_all` - If true, ignores skip and limit and prints everything
    ///
    fn __collect_outputs(&self, opts: &StagedDataOpts) -> Vec<ColoredString> {
        let mut outputs: Vec<ColoredString> = vec![];

        if self.is_clean() {
            // If in remote-mode repo, check for unsynced files
            if let Ok(repo) = RepositoryConfig::from_current_dir()
                && repo.remote_mode.unwrap_or(false)
            {
                self.__collect_unsynced_dirs(&mut outputs, opts);
                self.__collect_unsynced_files(&mut outputs, opts);
            }
            outputs.push(MSG_CLEAN_REPO.to_string().normal());
            return outputs;
        }

        self.staged_dirs(&mut outputs, opts);
        self.staged_files(&mut outputs, opts);
        self.staged_schemas(&mut outputs, opts);
        self.__collect_modified_files(&mut outputs, opts);
        self.collect_unrestorable_files(&mut outputs, opts);
        self.collect_lost_files(&mut outputs, opts);
        self.__collect_merge_conflicts(&mut outputs, opts);
        self.__collect_unsynced_dirs(&mut outputs, opts);
        self.__collect_unsynced_files(&mut outputs, opts);
        self.__collect_untracked_dirs(&mut outputs, opts);
        self.__collect_untracked_files(&mut outputs, opts);
        self.__collect_removed_files(&mut outputs, opts);

        outputs
    }

    pub fn print(&self) {
        let opts = StagedDataOpts::default();
        let outputs = self.__collect_outputs(&opts);

        for output in outputs {
            print!("{output}")
        }
    }

    pub fn print_with_params(&self, opts: &StagedDataOpts) {
        let outputs = self.__collect_outputs(opts);
        for output in outputs {
            print!("{output}");
        }
    }

    pub fn __collect_merge_conflicts(
        &self,
        outputs: &mut Vec<ColoredString>,
        opts: &StagedDataOpts,
    ) {
        if self.merge_conflicts.is_empty() {
            return;
        }

        outputs.push("Merge conflicts:".to_string().normal());
        outputs.push(format!("  {MSG_OXEN_ADD_FILE_RESOLVE_CONFLICT}").normal());

        self.__collapse_outputs(
            &self.merge_conflicts,
            |conflict| {
                let path = &conflict.base_entry.path;

                // println!(
                //     "    LCA {} {:?}",
                //     conflict.lca_entry.commit_id,
                //     conflict.lca_entry.version_file()
                // );
                // println!(
                //     "    HEAD {} {:?}",
                //     conflict.base_entry.commit_id,
                //     conflict.base_entry.version_file()
                // );
                // println!(
                //     "    MERGE {} {:?}",
                //     conflict.merge_entry.commit_id,
                //     conflict.merge_entry.version_file()
                // );

                vec![
                    "  both modified: ".to_string().yellow(),
                    format!("{}\n", path.to_str().unwrap()).yellow().bold(),
                ]
            },
            outputs,
            opts,
        );
        outputs.push("\n".normal());
    }

    pub fn unstaged_files(&self) -> Vec<PathBuf> {
        let mut files: Vec<PathBuf> = Vec::new();
        // files.extend(self.untracked_files.clone());
        files.extend(self.modified_files.clone());
        // A move's destination edited after staging is in `modified_files` too
        files.extend(
            self.moved_files
                .iter()
                .map(|(path, _removed_path, _hash)| path)
                .filter(|path| !self.modified_files.contains(*path))
                .cloned(),
        );
        // files.extend(self.removed_files.clone());

        // This is a placeholder for the unstaged files logic
        files
    }

    fn staged_dirs(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        let mut dirs: Vec<Vec<ColoredString>> = vec![];
        for (path, staged_dirs) in self.staged_dirs.paths.iter() {
            let mut dir_row: Vec<ColoredString> = vec![];
            for staged_dir in staged_dirs.iter() {
                if *path == Path::new("") {
                    continue;
                }

                match staged_dir.status {
                    StagedEntryStatus::Added => {
                        dir_row.push("  added: ".green());
                    }
                    StagedEntryStatus::Modified => {
                        dir_row.push("  modified: ".green());
                    }
                    StagedEntryStatus::Removed => {
                        dir_row.push("  removed: ".green());
                    }
                    StagedEntryStatus::Unmodified => {
                        // dir_row.push("  unmodified: ".green());
                    }
                }

                dir_row.push(staged_dir.path.to_str().unwrap().to_string().green().bold());

                let num_files_str = match staged_dir.num_files_staged {
                    1 => Some(format!(" with {} file\n", staged_dir.num_files_staged).normal()),
                    0 => {
                        // limit since we don't have any staged files in this dir
                        log::warn!("Added dir with no files staged: {path:?}");
                        None
                    }
                    _ => Some(format!(" with {} files\n", staged_dir.num_files_staged).normal()),
                };
                if let Some(num_files_str) = num_files_str {
                    dir_row.push(num_files_str);
                } else {
                    dir_row.push("\n".normal());
                }

                if !dir_row.is_empty() {
                    dirs.push(dir_row.clone());
                    dir_row.clear();
                }
            }
        }

        if dirs.is_empty() {
            return;
        }

        outputs.push("Directories to be committed\n".normal());
        self.__collapse_outputs(&dirs, |dir| dir.to_vec(), outputs, opts);
        outputs.push("\n".normal());
    }

    fn staged_files(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        if self.staged_files.is_empty() {
            return;
        }
        outputs.push("Files to be committed:\n".normal());
        if (!self.staged_files.is_empty() || !self.staged_dirs.is_empty()) && !opts.is_remote {
            outputs.push(MSG_OXEN_RESTORE_STAGED_FILE.normal())
        }

        let files = &self.staged_files;
        // // For each added, look for a removed with the same hash. If there is a match, delete both entries and replace them with a moved entry
        let mut files_vec: Vec<(&PathBuf, &StagedEntry)> = files.iter().collect();

        // For display purposes, filter out the entries that are already displayed in moved_files
        let moved_paths: HashSet<&PathBuf> = self
            .moved_files
            .iter()
            .flat_map(|(path, removed_path, _hash)| vec![path, removed_path])
            .collect();

        files_vec.retain(|(p, _)| !moved_paths.contains(p));

        files_vec.sort_by(|(a, _), (b, _)| a.partial_cmp(b).unwrap());
        self.__collapse_outputs(
            &files_vec,
            |(path, entry)| match entry.status {
                StagedEntryStatus::Removed => {
                    vec![
                        "  removed: ".green(),
                        format!("{}\n", path.to_str().unwrap()).green().bold(),
                    ]
                }
                StagedEntryStatus::Modified => {
                    vec![
                        "  modified: ".green(),
                        format!("{}\n", path.to_str().unwrap()).green().bold(),
                    ]
                }
                StagedEntryStatus::Added => {
                    vec![
                        "  new file: ".green(),
                        format!("{}\n", path.to_str().unwrap()).green().bold(),
                    ]
                }
                StagedEntryStatus::Unmodified => {
                    vec![]
                }
            },
            outputs,
            opts,
        );

        let mut moved_entries = self.moved_files.clone();
        moved_entries.sort_by(|(_, old_a, _), (_, old_b, _)| old_a.partial_cmp(old_b).unwrap());

        self.__collapse_outputs(
            &self.moved_files,
            |(path, removed_path, _hash)| {
                vec![
                    "  moved: ".green(),
                    format!(
                        "{} -> {}\n",
                        removed_path.to_str().unwrap(),
                        path.to_str().unwrap()
                    )
                    .green()
                    .bold(),
                ]
            },
            outputs,
            opts,
        );

        // TODO: Can this be more generic?
        let total = self.staged_dirs.num_files_staged;
        if opts.is_remote && total > opts.limit {
            let remaining = total - opts.limit;
            outputs.push(format!("  ... and {remaining} others\n").normal());
        }
        outputs.push("\n".normal());
    }

    fn staged_schemas(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        if self.staged_schemas.is_empty() {
            return;
        }
        outputs.push("Schemas to be committed\n".normal());
        outputs.push(MSG_OXEN_SHOW_SCHEMA_STAGED.normal());

        let mut files_vec: Vec<(&PathBuf, &StagedSchema)> = self.staged_schemas.iter().collect();
        files_vec.sort_by(|(a, _), (b, _)| a.partial_cmp(b).unwrap());
        self.__collapse_outputs(
            &files_vec,
            |(path, staged_schema)| {
                let schema_ref = &staged_schema.schema.hash;

                match staged_schema.status {
                    StagedEntryStatus::Removed => {
                        vec![
                            "  removed schema: ".green(),
                            format!("{} {}\n", path.to_str().unwrap(), schema_ref)
                                .green()
                                .bold(),
                        ]
                    }
                    StagedEntryStatus::Modified => {
                        vec![
                            "  modified schema: ".green(),
                            format!("{} {}\n", path.to_str().unwrap(), schema_ref)
                                .green()
                                .bold(),
                        ]
                    }
                    StagedEntryStatus::Added => {
                        vec![
                            "  new schema: ".green(),
                            format!("{} {}\n", path.to_str().unwrap(), schema_ref)
                                .green()
                                .bold(),
                        ]
                    }
                    StagedEntryStatus::Unmodified => {
                        vec![]
                    }
                }
            },
            outputs,
            opts,
        );
        outputs.push("\n".normal());
    }

    fn __collect_modified_files(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        if self.modified_files.is_empty() {
            // nothing to print
            return;
        }

        outputs.push("Modified files:".to_string().normal());

        if opts.is_remote {
            outputs.push("\n".to_string().normal());
        } else {
            outputs.push(format!("  {MSG_OXEN_ADD_FILE_EXAMPLE}").normal());
        }

        let mut files: Vec<PathBuf> = self.modified_files.iter().cloned().collect();
        files.sort();

        self.__collapse_outputs(
            &files,
            |file| {
                vec![
                    "  modified: ".to_string().yellow(),
                    format!("{}\n", file.to_str().unwrap()).yellow().bold(),
                ]
            },
            outputs,
            opts,
        );
        outputs.push("\n".normal());
    }

    fn collect_lost_files(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        if self.lost_files.is_empty() {
            return;
        }

        outputs.push(
            "Files whose version file is gone for good:"
                .to_string()
                .normal(),
        );
        outputs.push(
            "  (acknowledged as permanently lost, so no fetch can put them back)\n"
                .to_string()
                .normal(),
        );

        let mut files: Vec<PathBuf> = self.lost_files.iter().cloned().collect();
        files.sort();

        self.__collapse_outputs(
            &files,
            |file| {
                vec![
                    "  lost: ".to_string().red(),
                    format!("{}\n", file.to_str().unwrap()).red().bold(),
                ]
            },
            outputs,
            opts,
        );
        outputs.push("\n".normal());
    }

    fn collect_unrestorable_files(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        if self.unrestorable_files.is_empty() {
            return;
        }

        outputs.push("Unrestorable files:".to_string().normal());
        outputs.push(
            "  (run \"oxen fetch --missing-files\" to re-fetch HEAD's expected blobs, then \"oxen restore\")\n"
                .to_string()
                .normal(),
        );

        let mut files: Vec<PathBuf> = self.unrestorable_files.iter().cloned().collect();
        files.sort();

        self.__collapse_outputs(
            &files,
            |file| {
                vec![
                    "  unrestorable: ".to_string().red(),
                    format!("{}\n", file.to_str().unwrap()).red().bold(),
                ]
            },
            outputs,
            opts,
        );
        outputs.push("\n".normal());
    }

    fn __collect_removed_files(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        if self.removed_files.is_empty() {
            // nothing to print
            return;
        }

        outputs.push("Removed Files\n".to_string().normal());
        outputs.push(MSG_OXEN_RM_FILE_EXAMPLE.to_string().normal());

        let mut files: Vec<PathBuf> = self.removed_files.iter().cloned().collect();
        files.sort();

        self.__collapse_outputs(
            &files,
            |file| {
                vec![
                    "  removed: ".to_string().red(),
                    format!("{}\n", file.to_str().unwrap()).red().bold(),
                ]
            },
            outputs,
            opts,
        );
        outputs.push("\n".normal());
    }

    fn __collect_unsynced_dirs(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        // List untracked files
        if !self.unsynced_dirs.is_empty() {
            outputs.push("Unsynced Directories\n".normal());
            outputs.push(MSG_OXEN_UNSYNCED_DIR_EXAMPLE.normal());

            let mut dirs = self.unsynced_dirs.clone();
            dirs.sort_by(|(a, _), (b, _)| a.partial_cmp(b).unwrap());

            let max_dir_len = dirs
                .iter()
                .map(|(path, _size)| path.to_str().unwrap().len())
                .max()
                .unwrap();

            self.__collapse_outputs(
                &dirs,
                |(path, size)| {
                    let path_str = path.to_str().unwrap();
                    let num_spaces = max_dir_len - path_str.len();
                    vec![
                        format!("  {} {}", path_str, StagedData::spaces(num_spaces))
                            .white()
                            .bold(),
                        format!("({} {})\n", size, StagedData::item_str_plural(*size)).normal(),
                    ]
                },
                outputs,
                opts,
            );
            outputs.push("\n".normal());
        }
    }

    fn __collect_unsynced_files(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        // List untracked files
        if !self.unsynced_files.is_empty() {
            outputs.push("Unsynced Files\n".normal());
            outputs.push(MSG_OXEN_UNSYNCED_FILE_EXAMPLE.normal());

            let mut files = self.unsynced_files.clone();
            files.sort();

            self.__collapse_outputs(
                &files,
                |f| vec![format!("  {}\n", f.to_str().unwrap()).white().bold()],
                outputs,
                opts,
            );
            outputs.push("\n".normal());
        }
    }

    fn __collect_untracked_dirs(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        // List untracked files
        if !self.untracked_dirs.is_empty() {
            outputs.push("Untracked Directories\n".normal());
            outputs.push(MSG_OXEN_ADD_DIR_EXAMPLE.normal());

            let mut dirs = self.untracked_dirs.clone();
            dirs.sort_by(|(a, _), (b, _)| a.partial_cmp(b).unwrap());

            let max_dir_len = dirs
                .iter()
                .map(|(path, _size)| path.to_str().unwrap().len())
                .max()
                .unwrap();

            self.__collapse_outputs(
                &dirs,
                |(path, size)| {
                    let path_str = path.to_str().unwrap();
                    let num_spaces = max_dir_len - path_str.len();
                    vec![
                        format!("  {} {}", path_str, StagedData::spaces(num_spaces))
                            .red()
                            .bold(),
                        format!("({} {})\n", size, StagedData::item_str_plural(*size)).normal(),
                    ]
                },
                outputs,
                opts,
            );
            outputs.push("\n".normal());
        }
    }

    fn __collect_untracked_files(&self, outputs: &mut Vec<ColoredString>, opts: &StagedDataOpts) {
        // List untracked files
        if !self.untracked_files.is_empty() {
            outputs.push("Untracked Files\n".normal());
            outputs.push(MSG_OXEN_ADD_FILE_EXAMPLE.normal());

            let mut files = self.untracked_files.clone();
            files.sort();

            self.__collapse_outputs(
                &files,
                |f| vec![format!("  {}\n", f.to_str().unwrap()).red().bold()],
                outputs,
                opts,
            );
            outputs.push("\n".normal());
        }
    }

    fn __collapse_outputs<T, F>(
        &self,
        inputs: &[T],
        to_components: F,
        outputs: &mut Vec<ColoredString>,
        opts: &StagedDataOpts,
    ) where
        F: Fn(&T) -> Vec<ColoredString>,
    {
        log::debug!(
            "__collapse_outputs inputs.len(): {} opts: {:?}",
            inputs.len(),
            opts
        );
        if inputs.is_empty() {
            return;
        }

        let total = opts.skip + opts.limit;
        for (i, input) in inputs.iter().enumerate() {
            if i < opts.skip && !opts.print_all {
                continue;
            }
            if i >= total && !opts.print_all {
                break;
            }
            let mut components = to_components(input);
            outputs.append(&mut components);
        }

        if inputs.len() > opts.limit && !opts.print_all {
            let remaining = inputs.len() - opts.limit;
            outputs.push(format!("  ... and {remaining} others\n").normal());
        }
    }

    pub fn item_str_plural(n: usize) -> String {
        if n == 1 {
            String::from("item")
        } else {
            String::from("items")
        }
    }

    pub fn spaces(n: usize) -> String {
        let mut ret = String::from("");
        for _ in 0..n {
            ret.push(' ');
        }
        ret
    }
}

#[cfg(test)]
mod tests {

    use colored::Colorize;
    use std::path::PathBuf;

    use crate::model::StagedEntryStatus;
    use crate::model::staged_data::{
        MSG_CLEAN_REPO, MSG_OXEN_ADD_DIR_EXAMPLE, MSG_OXEN_ADD_FILE_EXAMPLE,
        MSG_OXEN_RESTORE_STAGED_FILE, MSG_OXEN_RM_FILE_EXAMPLE, StagedDataOpts,
    };
    use crate::model::{StagedData, StagedEntry};

    #[test]
    fn test_staged_data_collect_clean_repo() {
        let staged_data = StagedData::empty();
        let opts = StagedDataOpts::default();
        let outputs = staged_data.__collect_outputs(&opts);
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].to_string(), MSG_CLEAN_REPO);
    }

    #[test]
    fn staged_files() {
        let mut staged_data = StagedData::empty();
        staged_data.staged_files.insert(
            PathBuf::from("file_1.jpg"),
            StagedEntry::empty_status(StagedEntryStatus::Added),
        );
        staged_data.staged_files.insert(
            PathBuf::from("file_2.jpg"),
            StagedEntry::empty_status(StagedEntryStatus::Added),
        );
        staged_data.staged_files.insert(
            PathBuf::from("file_3.jpg"),
            StagedEntry::empty_status(StagedEntryStatus::Added),
        );
        staged_data.staged_files.insert(
            PathBuf::from("file_4.jpg"),
            StagedEntry::empty_status(StagedEntryStatus::Added),
        );
        staged_data.staged_files.insert(
            PathBuf::from("file_5.jpg"),
            StagedEntry::empty_status(StagedEntryStatus::Added),
        );

        let opts = StagedDataOpts {
            limit: 3,
            ..StagedDataOpts::default()
        };
        let outputs = staged_data.__collect_outputs(&opts);
        assert_eq!(outputs[0], "Files to be committed:\n".normal());
        assert_eq!(outputs[1], MSG_OXEN_RESTORE_STAGED_FILE.normal());
        assert_eq!(outputs[2], "  new file: ".green());
        assert_eq!(outputs[3], "file_1.jpg\n".green().bold());
        assert_eq!(outputs[4], "  new file: ".green());
        assert_eq!(outputs[5], "file_2.jpg\n".green().bold());
        assert_eq!(outputs[6], "  new file: ".green());
        assert_eq!(outputs[7], "file_3.jpg\n".green().bold());
        assert_eq!(outputs[8], "  ... and 2 others\n".normal());
    }

    #[test]
    fn staged_files_length() {
        let mut staged_data = StagedData::empty();
        staged_data.staged_files.insert(
            PathBuf::from("file_1.jpg"),
            StagedEntry::empty_status(StagedEntryStatus::Added),
        );
        staged_data.staged_files.insert(
            PathBuf::from("file_2.jpg"),
            StagedEntry::empty_status(StagedEntryStatus::Added),
        );
        staged_data.staged_files.insert(
            PathBuf::from("file_3.jpg"),
            StagedEntry::empty_status(StagedEntryStatus::Added),
        );
        staged_data.staged_files.insert(
            PathBuf::from("file_4.jpg"),
            StagedEntry::empty_status(StagedEntryStatus::Added),
        );
        staged_data.staged_files.insert(
            PathBuf::from("file_5.jpg"),
            StagedEntry::empty_status(StagedEntryStatus::Added),
        );

        let opts = StagedDataOpts {
            limit: 3,
            skip: 2,
            ..StagedDataOpts::default()
        };
        let outputs = staged_data.__collect_outputs(&opts);
        assert_eq!(outputs[0], "Files to be committed:\n".normal());
        assert_eq!(outputs[1], MSG_OXEN_RESTORE_STAGED_FILE.normal());
        assert_eq!(outputs[2], "  new file: ".green());
        assert_eq!(outputs[3], "file_3.jpg\n".green().bold());
        assert_eq!(outputs[4], "  new file: ".green());
        assert_eq!(outputs[5], "file_4.jpg\n".green().bold());
        assert_eq!(outputs[6], "  new file: ".green());
        assert_eq!(outputs[7], "file_5.jpg\n".green().bold());
        assert_eq!(outputs[8], "  ... and 2 others\n".normal());
    }

    #[test]
    fn test_staged_data_collect_untracked_files() {
        let mut staged_data = StagedData::empty();
        staged_data
            .untracked_files
            .push(PathBuf::from("file_1.jpg"));
        staged_data
            .untracked_files
            .push(PathBuf::from("file_2.jpg"));
        staged_data
            .untracked_files
            .push(PathBuf::from("file_3.jpg"));
        staged_data
            .untracked_files
            .push(PathBuf::from("file_4.jpg"));
        staged_data
            .untracked_files
            .push(PathBuf::from("file_5.jpg"));

        let opts = StagedDataOpts {
            limit: 3,
            ..StagedDataOpts::default()
        };
        let outputs = staged_data.__collect_outputs(&opts);
        assert_eq!(outputs[0], "Untracked Files\n".normal());
        assert_eq!(outputs[1], MSG_OXEN_ADD_FILE_EXAMPLE.normal());
        assert_eq!(outputs[2], "  file_1.jpg\n".red().bold());
        assert_eq!(outputs[3], "  file_2.jpg\n".red().bold());
        assert_eq!(outputs[4], "  file_3.jpg\n".red().bold());
        assert_eq!(outputs[5], "  ... and 2 others\n".normal());
    }

    #[test]
    fn test_staged_data_collect_untracked_files_print_all() {
        let mut staged_data = StagedData::empty();
        staged_data
            .untracked_files
            .push(PathBuf::from("file_1.jpg"));
        staged_data
            .untracked_files
            .push(PathBuf::from("file_2.jpg"));
        staged_data
            .untracked_files
            .push(PathBuf::from("file_3.jpg"));
        staged_data
            .untracked_files
            .push(PathBuf::from("file_4.jpg"));
        staged_data
            .untracked_files
            .push(PathBuf::from("file_5.jpg"));

        let opts = StagedDataOpts {
            print_all: true,
            ..StagedDataOpts::default()
        };
        let outputs = staged_data.__collect_outputs(&opts);
        assert_eq!(outputs[0], "Untracked Files\n".normal());
        assert_eq!(outputs[1], MSG_OXEN_ADD_FILE_EXAMPLE.normal());
        assert_eq!(outputs[2], "  file_1.jpg\n".red().bold());
        assert_eq!(outputs[3], "  file_2.jpg\n".red().bold());
        assert_eq!(outputs[4], "  file_3.jpg\n".red().bold());
        assert_eq!(outputs[5], "  file_4.jpg\n".red().bold());
        assert_eq!(outputs[6], "  file_5.jpg\n".red().bold());
    }

    #[test]
    fn test_staged_data_collect_untracked_dirs() {
        let mut staged_data = StagedData::empty();
        staged_data
            .untracked_dirs
            .push((PathBuf::from("train"), 10));
        staged_data.untracked_dirs.push((PathBuf::from("test"), 4));
        staged_data
            .untracked_dirs
            .push((PathBuf::from("annotations"), 1));

        let opts = StagedDataOpts {
            limit: 3,
            ..StagedDataOpts::default()
        };
        let outputs = staged_data.__collect_outputs(&opts);
        assert_eq!(outputs[0], "Untracked Directories\n".normal());
        assert_eq!(outputs[1], MSG_OXEN_ADD_DIR_EXAMPLE.normal());
        assert_eq!(outputs[2], "  annotations ".red().bold());
        assert_eq!(outputs[3], "(1 item)\n".normal());
        assert_eq!(outputs[4], "  test        ".red().bold());
        assert_eq!(outputs[5], "(4 items)\n".normal());
        assert_eq!(outputs[6], "  train       ".red().bold());
        assert_eq!(outputs[7], "(10 items)\n".normal());
    }

    #[test]
    fn test_staged_data_remove_file() {
        let mut staged_data = StagedData::empty();
        staged_data.removed_files.insert(PathBuf::from("README.md"));

        let opts = StagedDataOpts::default();
        let outputs = staged_data.__collect_outputs(&opts);
        assert_eq!(outputs[0], "Removed Files\n".normal());
        assert_eq!(outputs[1], MSG_OXEN_RM_FILE_EXAMPLE.normal());
        assert_eq!(outputs[2], "  removed: ".red());
        assert_eq!(outputs[3], "README.md\n".red().bold());
    }
}
