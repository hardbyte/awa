#!/usr/bin/env python3
"""Decide which CI jobs run, and on which PostgreSQL and Python versions.

The `changes` job in .github/workflows/ci.yml runs `ci_plan.py github` and
writes the result to its outputs. scripts/external-ci.py uses the same plan, so
a run on another machine covers the legs GitHub would run and is recorded
against the same inputs.

A run has one of three tiers:

  light     lint, build and the quick jobs. Every pull request and every push
            to main.
  core      light, plus every test suite on the newest PostgreSQL that CI
            treats as stable, the claim path on the oldest supported one, and
            one Python. Pull requests labelled full-ci.
  complete  everything on every version, plus the Windows wheels. Nightly, for
            a push that changes the version, on release branches, and on manual
            runs.

`reuse` says whether a job may be skipped because it already passed on the same
inputs. A complete run with reuse off is what a release needs.
"""

import argparse
import hashlib
import json
import os
import subprocess
import sys
import tomllib

LABEL = "full-ci"
WEEKLY_CRON = "17 13 * * 6"

SHARDS = [
    "migrations-1",
    "migrations-2",
    "migrations-3",
    "migrations-4",
    "heavy",
    "rest",
    "worker",
    "workspace",
]

# PostgreSQL 16 is supported, and plans some claim queries differently from 17
# and later. The shard that runs the claim path covers it.
RUST_TEST_LEGS = {
    "core": [("18", shard) for shard in SHARDS] + [("16", "heavy")],
    "complete": [(pg, shard) for pg in ("17", "18", "19") for shard in SHARDS]
    + [("16", "heavy")],
}
QUEUE_STORAGE_POSTGRES = {"core": ["18"], "complete": ["17", "18", "19"]}
# The newest two interpreters only. The wheel is abi3-py310 so one artifact
# covers the whole 3.10+ support window, and abi3 keeps the C API stable across
# it; these legs exercise the SDK's asyncio integration (pyo3-async-runtimes),
# which is where version skew lands, and it lands on the newest releases. When
# a new CPython ships, add it here and drop the oldest.
PYTHON_VERSIONS = {"core": ["3.15"], "complete": ["3.14", "3.15"]}

# Top-level paths that no code job reads. Leaving a path out of this list only
# costs a re-run; listing one that a job reads lets a change to it skip the job.
NOT_CODE = {
    ".coderabbit.yaml",
    "docs",
    "mkdocs.yml",
    "requirements-docs.txt",
    "CHANGELOG.md",
    "AGENTS.md",
    "benchmarks",
    "correctness",
    "skills",
}
# Jobs that read some of those paths after all, and jobs that read little else.
# validate-grafana.sh checks the dashboards under docs/grafana.
# documented_roles_runtime_test runs the grants in the roles guide, and
# jobs_view_scaling_test the queries in the dashboard and alerts.
CODE_JOBS = {
    "rust-lint": [],
    "rust-build": [],
    "rust-test": ["docs/security/database-roles.md", "docs/grafana"],
    "rust-test-queue-storage": [],
    "rust-test-alloydb-omni": [],
    "rust-bridge-tokio-pg": [],
    "unique-key-features": [],
    "otel-range": [],
    "python-build-test": [],
    "python-shutdown": [],
    "frontend-e2e": [],
    "cli-wheel-build": [],
    "windows-wheel-build": [],
    "cli-smoke": [],
    "chaos-smoke": [],
    "telemetry-validation": ["docs/grafana"],
}
PATH_JOBS = {
    "tla-storage": ["correctness"],
    "agent-skills": ["skills"],
    "frontend-lint": ["awa-ui/frontend"],
}

# Jobs that scripts/external-ci.py can run, and that a pull request may
# therefore skip on a pass recorded from outside GitHub Actions.
EXTERNAL_JOBS = ["rust-test", "rust-test-queue-storage", "python-build-test"]
STATUS_PREFIX = "external-ci/"


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], check=True, capture_output=True, text=True
    ).stdout


def matrices(tier: str) -> dict:
    legs = tier if tier in RUST_TEST_LEGS else "core"
    return {
        "rust-test": {
            "include": [
                {"postgres": pg, "shard": shard} for pg, shard in RUST_TEST_LEGS[legs]
            ]
        },
        "rust-test-queue-storage": {"postgres": QUEUE_STORAGE_POSTGRES[legs]},
        "python-build-test": {"python": PYTHON_VERSIONS[legs]},
    }


def keys(tree: str, tier: str) -> dict[str, str]:
    """Return each job's pass key for a tree.

    A key is the job name plus a digest of the git hashes of the paths the job
    reads, of .github, and of the job's matrix, so a pass on fewer versions
    never stands for a pass on more.
    """
    entries = {}
    for line in git("ls-tree", tree).splitlines():
        meta, name = line.split("\t", 1)
        entries[name] = meta.split()[2]

    def path_hash(path: str) -> str:
        return f"{path} {git('rev-parse', '--verify', f'{tree}:{path}').strip()}"

    workflows = path_hash(".github")
    code = [f"{n} {h}" for n, h in sorted(entries.items()) if n not in NOT_CODE]
    legs = matrices(tier)
    inputs = {job: code + [path_hash(p) for p in extra] for job, extra in CODE_JOBS.items()}
    inputs |= {job: [path_hash(p) for p in paths] for job, paths in PATH_JOBS.items()}
    result = {}
    for job, lines in inputs.items():
        matrix = json.dumps(legs.get(job, {}), sort_keys=True)
        digest = hashlib.sha256("\n".join([workflows, *lines, matrix]).encode())
        result[job] = f"ci-pass-v2-{job}-{digest.hexdigest()[:40]}"
    return result


def workspace_version(rev: str) -> str:
    return tomllib.loads(git("show", f"{rev}:Cargo.toml"))["workspace"]["package"]["version"]


def version_changed(before: str) -> bool:
    """Whether HEAD changes the workspace version. Unknown counts as changed."""
    try:
        return workspace_version(before) != workspace_version("HEAD")
    except (subprocess.CalledProcessError, KeyError, tomllib.TOMLDecodeError):
        return True


def select(
    event: str, ref: str, labels: list[str], cron: str, new_version: bool
) -> tuple[str, bool]:
    """Return (tier, reuse) for a run."""
    if event == "pull_request":
        return ("core" if LABEL in labels else "light"), True
    if event == "push" and ref == "refs/heads/main" and not new_version:
        return "light", True
    # The weekly run repeats everything, to catch what a key cannot see: the
    # floating stable toolchain, -alpine images and unpinned test dependencies.
    if event == "schedule" and cron != WEEKLY_CRON:
        return "complete", True
    return "complete", False


def external_passes(statuses: list[dict], job_keys: dict[str, str]) -> dict[str, bool]:
    """Return the jobs with a commit status that records a pass on these inputs."""
    passed = {}
    for status in statuses:
        job = status.get("context", "").removeprefix(STATUS_PREFIX)
        if (
            status.get("context") == STATUS_PREFIX + job
            and job in EXTERNAL_JOBS
            and status.get("state") == "success"
            and (status.get("description") or "").split(" ")[0] == job_keys[job]
        ):
            passed[job] = True
    return passed


def github(env: dict[str, str]) -> dict[str, str]:
    """Return the `changes` job's outputs."""
    event = env["EVENT"]
    new_version = event == "push" and version_changed(env.get("BEFORE", ""))
    tier, reuse = select(
        event, env["REF"], json.loads(env.get("LABELS") or "[]"), env.get("CRON", ""), new_version
    )
    job_keys = keys("HEAD", tier)
    external = {}
    if event == "pull_request" and tier != "light":
        external = external_passes(json.loads(env.get("STATUSES") or "[]"), job_keys)
    legs = matrices(tier)
    return {
        "tier": tier,
        "full": json.dumps(tier != "light"),
        "complete": json.dumps(tier == "complete"),
        "reuse": json.dumps(reuse),
        "keys": json.dumps(job_keys),
        "external": json.dumps(external),
        "rust_test_matrix": json.dumps(legs["rust-test"]),
        "queue_storage_matrix": json.dumps(legs["rust-test-queue-storage"]),
        "python_matrix": json.dumps(legs["python-build-test"]),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["github"])
    parser.parse_args()
    outputs = github(dict(os.environ))
    lines = "".join(f"{name}={value}\n" for name, value in outputs.items())
    sys.stdout.write(lines)
    if path := os.environ.get("GITHUB_OUTPUT"):
        with open(path, "a", encoding="utf-8") as f:
            f.write(lines)
    return 0


if __name__ == "__main__":
    sys.exit(main())
