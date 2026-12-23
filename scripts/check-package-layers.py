#!/usr/bin/env python3
"""Reject a package dependency that does not point to a lower layer.

Every Cargo and Python package in the repository has a layer in LAYERS, lowest
first. A package may depend only on packages in a lower layer: not on one above
it, and not on one beside it. Dev, build, optional and target-specific
dependencies count too, because Cargo accepts a cycle that runs through a dev
dependency. docs/architecture.md describes the layers.

Only manifests are read, so a test that launches another package's program as a
separate process is not seen.

Usage: check-package-layers.py [repository root]
"""

from __future__ import annotations

import os
import re
import sys
import tomllib
from pathlib import Path

LAYERS = [
    ("foundations", ["awa-macros", "pg-session-lock"]),
    ("core model", ["awa-model"]),
    ("telemetry", ["awa-metrics"]),
    ("runtime", ["awa-worker"]),
    ("test support", ["awa-testing"]),
    ("public surfaces", ["awa", "awa-ui"]),
    ("integrations", ["awa-seaorm", "awa-cli"]),
    # awa-python is the crate and awa-pg the wheel built from it.
    ("Python", ["awa-python", "awa-pg"]),
    ("demos", ["awa-rust-demo-shop", "awa-demo-shop"]),
]

# Top-level directories that hold no package of awa's. They match `not_code` in
# .github/workflows/ci.yml, whose paths never re-run the job that runs this
# check. correctness/ has a crate that uses a published awa release on purpose.
NOT_PACKAGES = {"benchmarks", "correctness", "docs", "skills"}

SKIPPED_DIRECTORIES = {"target", "node_modules"}
CARGO_TABLES = ["dependencies", "dev-dependencies", "build-dependencies"]
REQUIREMENT_NAME = re.compile(r"\s*([A-Za-z0-9][A-Za-z0-9._-]*)")


def normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def manifests(root: Path) -> list[Path]:
    found = []
    for directory, children, files in os.walk(root):
        skipped = SKIPPED_DIRECTORIES | (NOT_PACKAGES if Path(directory) == root else set())
        children[:] = sorted(c for c in children if c not in skipped and not c.startswith("."))
        found += [Path(directory, f) for f in ("Cargo.toml", "pyproject.toml") if f in files]
    return found


def cargo_package(manifest: dict, workspace: dict) -> tuple[str, list[tuple[str, str]]] | None:
    """The package's name and its (table, dependency) pairs."""
    if "package" not in manifest:
        return None
    dependencies = []
    for scope in [manifest, *manifest.get("target", {}).values()]:
        for table in CARGO_TABLES:
            for key, spec in scope.get(table, {}).items():
                if isinstance(spec, dict) and spec.get("workspace"):
                    spec = workspace.get(key, {})
                name = spec.get("package", key) if isinstance(spec, dict) else key
                dependencies.append((table, normalize(name)))
    return normalize(manifest["package"]["name"]), dependencies


def python_package(manifest: dict) -> tuple[str, list[tuple[str, str]]] | None:
    """The project's name and its (table, dependency) pairs."""
    project = manifest.get("project")
    if project is None:
        return None
    tables = {"dependencies": project.get("dependencies", [])}
    for extra, requirements in project.get("optional-dependencies", {}).items():
        tables[f"optional-dependencies.{extra}"] = requirements
    for group, requirements in manifest.get("dependency-groups", {}).items():
        tables[f"dependency-groups.{group}"] = requirements
    tables["build-system.requires"] = manifest.get("build-system", {}).get("requires", [])
    dependencies = [
        (table, normalize(REQUIREMENT_NAME.match(requirement).group(1)))
        for table, requirements in tables.items()
        for requirement in requirements
        # A dependency group can also hold an {include-group = "..."} table.
        if isinstance(requirement, str)
    ]
    return normalize(project["name"]), dependencies


def workspace_dependencies(path: Path, root: Path) -> dict:
    """The [workspace.dependencies] that the manifest at `path` inherits from."""
    for directory in path.parents:
        candidate = directory / "Cargo.toml"
        if candidate.exists():
            workspace = tomllib.loads(candidate.read_text(encoding="utf-8")).get("workspace")
            if workspace is not None:
                return workspace.get("dependencies", {})
        if directory == root:
            break
    return {}


def findings(root: Path, layers=LAYERS) -> list[str]:
    layer_of = {package: i for i, (_, packages) in enumerate(layers) for package in packages}
    problems = []
    seen = set()
    for path in manifests(root):
        manifest = tomllib.loads(path.read_text(encoding="utf-8"))
        if path.name == "Cargo.toml":
            package = cargo_package(manifest, workspace_dependencies(path, root))
        else:
            package = python_package(manifest)
        if package is None:
            continue
        name, dependencies = package
        seen.add(name)
        where = path.relative_to(root).as_posix()
        if name not in layer_of:
            problems.append(f"{where}: {name} has no layer; add it to LAYERS")
            continue
        for table, dependency in dependencies:
            if layer_of.get(dependency, -1) >= layer_of[name]:
                problems.append(
                    f"{where}: {name} (layer {layer_of[name]}) must not depend on "
                    f"{dependency} (layer {layer_of[dependency]}) in [{table}]"
                )
    problems += [
        f"LAYERS lists {package}, which has no manifest" for package in layer_of if package not in seen
    ]
    return problems


def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
    problems = findings(root)
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        print(
            "\nA package may depend only on packages in a lower layer. "
            "See scripts/check-package-layers.py.",
            file=sys.stderr,
        )
        return 1
    print(f"package layers: {len(LAYERS)} layers, no inversions")
    return 0


if __name__ == "__main__":
    sys.exit(main())
