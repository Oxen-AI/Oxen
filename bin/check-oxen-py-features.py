#!/usr/bin/env python3
"""Fail when maturin's build of oxen-py would compile a crate the workspace build already compiled.

CI builds the workspace without oxen-py, then maturin builds oxen-py. Cargo reuses a crate from the
first build only when the second asks for it with the same features, so `crates/oxen-py/Cargo.toml`
turns on the features the workspace build gets through its other members. This script compares the
two builds' unit graphs, which compiles nothing.

Usage: bin/check-oxen-py-features.py [--maturin-features FEATURES] <workspace cargo build arguments>
  e.g. bin/check-oxen-py-features.py --workspace --exclude oxen-py

`--unit-graph` is unstable, so the script sets `RUSTC_BOOTSTRAP=1` for its two cargo calls.
"""

import json
import os
import subprocess
import sys
import tomllib
from argparse import ArgumentParser
from collections import defaultdict
from graphlib import TopologicalSorter
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
PYPROJECT = REPO_ROOT / "oxen-python" / "pyproject.toml"


def unit_graph(args):
    """Return the units `cargo build <args>` would compile, without compiling them."""
    out = subprocess.run(
        ["cargo", "build", *args, "-Z", "unstable-options", "--unit-graph"],
        cwd=REPO_ROOT,
        env=dict(os.environ, RUSTC_BOOTSTRAP="1"),
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    ).stdout
    return json.loads(out)["units"]


def maturin_args(extra_features):
    """Return the cargo arguments maturin builds oxen-py with, from pyproject.toml."""
    maturin = tomllib.loads(PYPROJECT.read_text())["tool"]["maturin"]
    manifest = (PYPROJECT.parent / maturin["manifest-path"]).resolve()
    features = ",".join(maturin["features"] + extra_features)
    return ["--manifest-path", str(manifest), "--lib", "--features", features]


def unit_key(unit):
    """Return what identifies a unit apart from its features and dependencies."""
    return (
        unit["pkg_id"],
        unit["target"]["name"],
        tuple(unit["target"]["kind"]),
        unit["mode"],
        unit["platform"],
        json.dumps(unit["profile"], sort_keys=True),
    )


def identities(units):
    """Return each unit's identity. Cargo reuses a unit's artifact only when identities match."""
    deps = {i: [d["index"] for d in u["dependencies"]] for i, u in enumerate(units)}
    ids = {}
    for i in TopologicalSorter(deps).static_order():
        features = tuple(sorted(units[i]["features"]))
        ids[i] = hash(
            (unit_key(units[i]), features, tuple(sorted(ids[d] for d in deps[i])))
        )
    return ids


def describe(unit, workspace_variants):
    """Return how a rebuilt unit's own features differ from the workspace build's closest match."""
    label = f"{unit['pkg_id']} ({unit['target']['kind'][0]}, {unit['mode']})"
    if not workspace_variants:
        return f"{label}: the workspace build uses another profile or target"
    features = set(unit["features"])
    closest = min(workspace_variants, key=lambda variant: len(variant ^ features))
    lacks, adds = sorted(closest - features), sorted(features - closest)
    return f"{label}: oxen-py lacks {lacks}, adds {adds}"


def main():
    parser = ArgumentParser(allow_abbrev=False)
    parser.add_argument("--maturin-features", action="append", default=[])
    options, workspace_args = parser.parse_known_args()

    workspace = unit_graph(workspace_args)
    maturin = unit_graph(maturin_args(options.maturin_features))
    workspace_ids = set(identities(workspace).values())
    maturin_ids = identities(maturin)
    workspace_packages = {u["pkg_id"] for u in workspace}
    variants = defaultdict(list)
    for unit in workspace:
        variants[unit_key(unit)].append(set(unit["features"]))

    # The workspace build never compiles some packages (oxen-py, pyo3), so nothing can share those.
    rebuilt = [
        unit
        for i, unit in enumerate(maturin)
        if maturin_ids[i] not in workspace_ids and unit["pkg_id"] in workspace_packages
    ]
    print(
        f"maturin would compile {len(rebuilt)} of its {len(maturin)} units a second time"
    )
    if not rebuilt:
        return 0

    # A unit is rebuilt for its own features or for a dependency's. Only the first kind needs a fix.
    causes = [u for u in rebuilt if set(u["features"]) not in variants[unit_key(u)]]
    for unit in causes or rebuilt:
        print(f"  {describe(unit, variants[unit_key(unit)])}")
    print(
        "Make the features match in crates/oxen-py/Cargo.toml: turn on what oxen-py lacks, and "
        "drop what it adds or turn that on in the workspace build too."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
