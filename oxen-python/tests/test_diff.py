import os

from oxen import Repo, diff


def test_tabular_diff_added_row(shared_datadir):
    repo_dir = os.path.join(shared_datadir, "Diffs")

    result = diff(
        os.path.join(repo_dir, "prompts.csv"),
        os.path.join(repo_dir, "prompts_added_row.csv"),
    )

    df = result.tabular.data
    assert df.shape[0] == 1
    assert df.shape[1] == 3


def test_text_diff_markdown_file_no_changes(shared_datadir):
    repo_dir = os.path.join(shared_datadir, "Diffs")

    # Add markdown file
    filename = os.path.join(repo_dir, "README.md")
    with open(filename, "w") as f:
        f.write(
            "# Cats vs. Dogs\n\nWhich is it? We will be using machine learning to find out!"
        )

    result = diff(filename, filename)

    print(result.get())

    assert result.text.num_added == 0
    assert result.text.num_removed == 0


def test_diff_of_files_that_cannot_be_diffed(tmp_path):
    first = tmp_path / "first.bin"
    second = tmp_path / "second.bin"
    first.write_bytes(b"\xff\x00\x01")
    second.write_bytes(b"\xff\x00\x02")

    result = diff(first, second)

    assert result.format == "undiffable"
    assert result.get() == f"Binary files {first} and {second} differ"
    assert result.undiffable == result.get()
    assert result.text is None

    unchanged = diff(first, first)

    assert unchanged.format == "unchanged"
    assert unchanged.get() is None
    assert unchanged.undiffable is None


def test_diff_revisions_with_a_relative_repo_dir(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    repo = Repo("data")
    repo.init()
    # A directory in the repository with the repository's own name
    file = tmp_path / "data" / "data" / "x.txt"
    file.parent.mkdir()
    commits = []
    for text in ["first\n", "second\n"]:
        file.write_text(text)
        repo.add(str(file))
        commits.append(repo.commit(text).id)

    first, second = commits
    path = os.path.join("data", "x.txt")
    result = diff(path, repo_dir="data", revision_left=first, revision_right=second)

    assert (result.text.num_added, result.text.num_removed) == (1, 1)

    # HEAD matches the working copy, and the first commit does not
    result = diff(str(file), repo_dir=str(tmp_path / "data"), revision_left=first)

    assert (result.text.num_added, result.text.num_removed) == (1, 1)

    # A working copy's path can start with the repository's directory
    path = os.path.join("data", "data", "x.txt")
    result = diff(path, repo_dir="data", revision_left=first)

    assert (result.text.num_added, result.text.num_removed) == (1, 1)
