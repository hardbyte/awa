#!/usr/bin/env python3
"""Run a pull request's slow test suites on this machine instead of on GitHub.

    scripts/external-ci.py                       run every suite below
    scripts/external-ci.py --job rust-test       run one of them
    scripts/external-ci.py --list                show the commands, run nothing
    scripts/external-ci.py --post                also record the result on GitHub

It runs the legs the full-ci label would run (scripts/ci_plan.py holds the
list), each against its own fresh PostgreSQL container, and writes a summary
that names the commit and a digest of the files the suite read.

--post records each suite as a commit status. A pull request run with the
full-ci label skips a suite whose status is a pass on exactly the inputs it
would test itself; if main or the branch has moved since, the digest differs
and GitHub runs the suite. Only an account that can write to the repository
can create a commit status, so a pull request from a fork cannot record its
own pass. Pushes to main, the nightly run and releases never read them.

The suites build and run the checked-out code with your user's access to this
machine. Read an outside contributor's changes before you run them here.
"""

import argparse
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

import ci_plan

ROOT = Path(__file__).resolve().parents[1]
REPOSITORY = "hardbyte/awa"
VENV = "target/external-ci/venv"
DATABASE = "awa_test"

# The commands each leg runs, as ci.yml runs them. A test checks that the two
# files agree. {name} is filled in from the leg's matrix entry.
PYTHON_COMMANDS = [
    'uv venv .venv --python "{python}"',
    "uv pip install maturin pytest pytest-asyncio asyncpg django greenlet"
    ' "psycopg[binary]" sqlalchemy mypy==2.5.0',
    ".venv/bin/maturin develop",
    ".venv/bin/python scripts/check_stubs.py",
    '.venv/bin/pytest tests/ -v -m "not chaos" --durations=25',
    ".venv/bin/pytest tests/test_chaos_recovery.py -v -m chaos",
    ".venv/bin/python examples/quickstart.py",
    ".venv/bin/python examples/sync_api.py",
]
QUEUE_STORAGE_COMMAND = "cargo test -p awa --test integration_test"
SHARD_COMMAND = './scripts/ci-test-shard.sh "{shard}"'


def legs(job: str) -> list[dict]:
    """Return the legs of a job: name, PostgreSQL version, directory, commands."""
    matrix = ci_plan.matrices("core")[job]
    if job == "rust-test":
        return [
            {
                "name": f"pg{leg['postgres']} {leg['shard']}",
                "postgres": leg["postgres"],
                "commands": [SHARD_COMMAND.format(**leg)],
            }
            for leg in matrix["include"]
        ]
    if job == "rust-test-queue-storage":
        return [
            {
                "name": f"pg{postgres}",
                "postgres": postgres,
                "env": {"AWA_TEST_ENGINE": "queue_storage"},
                "commands": [QUEUE_STORAGE_COMMAND],
            }
            for postgres in matrix["postgres"]
        ]
    # The checkout's own awa-python/.venv is left alone.
    venv = str(ROOT / VENV)
    return [
        {
            "name": f"py{python}",
            "postgres": "17",
            "directory": "awa-python",
            "env": {"VIRTUAL_ENV": venv},
            "commands": [
                command.format(python=python)
                .replace("uv venv .venv", f"uv venv --clear '{venv}'")
                .replace(".venv/bin", f"'{venv}/bin'")
                for command in PYTHON_COMMANDS
            ],
        }
        for python in matrix["python"]
    ]


def run(*args: str, check: bool = True) -> str:
    return subprocess.run(args, check=check, capture_output=True, text=True, cwd=ROOT).stdout


class Postgres:
    """A throwaway PostgreSQL container on a free local port."""

    def __init__(self, version: str):
        self.version = version

    def __enter__(self) -> str:
        self.container = run(
            "docker", "run", "--detach", "--rm", "--shm-size=256m",
            "--env", "POSTGRES_PASSWORD=postgres", "--env", f"POSTGRES_DB={DATABASE}",
            "--publish", "127.0.0.1::5432", f"postgres:{self.version}-alpine",
        ).strip()  # fmt: skip
        port = run("docker", "port", self.container, "5432/tcp").split(":")[-1].strip()
        # Ask over TCP: the image's setup phase listens on the socket only.
        for _ in range(60):
            ready = subprocess.run(
                ["docker", "exec", "-e", "PGPASSWORD=postgres", self.container, "psql",
                 "-h", "127.0.0.1", "-U", "postgres", "-d", DATABASE, "-tAc", "SELECT 1"],
                capture_output=True,
            )  # fmt: skip
            if ready.returncode == 0:
                return f"postgres://postgres:postgres@localhost:{port}/{DATABASE}"
            time.sleep(1)
        self.__exit__()
        raise RuntimeError(f"PostgreSQL {self.version} did not start")

    def __exit__(self, *_):
        run("docker", "rm", "--force", self.container, check=False)


def run_leg(leg: dict, log: Path, database: type = Postgres) -> bool:
    """Run one leg, with its output in a log file. Return whether it passed."""
    env = {k: v for k, v in os.environ.items() if k not in ("GH_TOKEN", "GITHUB_TOKEN")}
    env |= {"CI": "true", "SQLX_OFFLINE": "true", **leg.get("env", {})}
    with log.open("w", encoding="utf-8") as output, database(leg["postgres"]) as url:
        for command in leg["commands"]:
            output.write(f"$ {command}\n")
            output.flush()
            result = subprocess.run(
                ["bash", "-euo", "pipefail", "-c", command],
                cwd=ROOT / leg.get("directory", "."),
                env=env | {"DATABASE_URL": url},
                stdout=output,
                stderr=subprocess.STDOUT,
            )
            if result.returncode != 0:
                output.write(f"exit status {result.returncode}\n")
                return False
    return True


def summary(sha: str, results: list[dict]) -> str:
    """Return the results as Markdown."""
    passed = all(leg["passed"] for result in results for leg in result["legs"])
    lines = [
        f"## External CI: {'passed' if passed else 'FAILED'}",
        "",
        f"Commit `{sha}` on {platform.system()} {platform.machine()}, "
        f"{run('rustc', '--version', check=False).strip()}.",
        "",
        "| Suite | Leg | Result | Time |",
        "| --- | --- | --- | --- |",
    ]
    for result in results:
        for leg in result["legs"]:
            outcome = "passed" if leg["passed"] else "**failed**"
            lines.append(
                f"| {result['job']} | {leg['name']} | {outcome} | {leg['seconds'] / 60:.1f} min |"
            )
    lines += ["", "Inputs:", ""]
    lines += [f"- `{result['key']}`" for result in results]
    return "\n".join(lines) + "\n"


def status(result: dict) -> dict:
    """Return the commit status that records one suite."""
    passed = all(leg["passed"] for leg in result["legs"])
    minutes = sum(leg["seconds"] for leg in result["legs"]) / 60
    return {
        "context": ci_plan.STATUS_PREFIX + result["job"],
        "state": "success" if passed else "failure",
        "description": f"{result['key']} {'passed' if passed else 'failed'}"
        f" outside Actions, {len(result['legs'])} legs, {minutes:.0f} min",
    }


def post(sha: str, results: list[dict]) -> None:
    for result in results:
        fields = [f"{name}={value}" for name, value in status(result).items()]
        args = [part for field in fields for part in ("-f", field)]
        run("gh", "api", "-X", "POST", f"repos/{REPOSITORY}/statuses/{sha}", *args)


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--job", action="append", choices=ci_plan.EXTERNAL_JOBS)
    parser.add_argument("--base", default="origin/main", help="the pull request's base")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--post", action="store_true")
    options = parser.parse_args()
    jobs = options.job or ci_plan.EXTERNAL_JOBS

    if options.list:
        for job in jobs:
            for leg in legs(job):
                print(f"{job} [{leg['name']}] on PostgreSQL {leg['postgres']}")
                print("".join(f"    {command}\n" for command in leg["commands"]), end="")
        return 0

    os.chdir(ROOT)
    if run("git", "status", "--porcelain"):
        sys.exit("The checkout has uncommitted or untracked files; the result would not be the commit's.")
    sha = run("git", "rev-parse", "HEAD").strip()
    keys = ci_plan.keys("HEAD", "core")
    # GitHub tests the pull request merged into its base.
    merged = subprocess.run(
        ["git", "merge-tree", "--write-tree", options.base, "HEAD"], capture_output=True, text=True
    )
    if merged.returncode != 0:
        sys.exit(f"HEAD does not merge cleanly into {options.base}.")
    merged_keys = ci_plan.keys(merged.stdout.split()[0], "core")
    stale = [job for job in jobs if keys[job] != merged_keys[job]]
    if stale:
        sys.exit(
            f"{options.base} has code this branch lacks, so GitHub would not count the result for"
            f" {', '.join(stale)}. Merge {options.base} first."
        )

    logs = ROOT / "target" / "external-ci" / sha
    logs.mkdir(parents=True, exist_ok=True)
    results = []
    for job in jobs:
        done = []
        for leg in legs(job):
            log = logs / f"{job}-{leg['name'].replace(' ', '-')}.log"
            print(f"{job} [{leg['name']}] ...", end=" ", flush=True)
            started = time.monotonic()
            passed = run_leg(leg, log)
            seconds = time.monotonic() - started
            print(f"{'passed' if passed else f'FAILED, see {log}'} ({seconds / 60:.1f} min)")
            done.append({"name": leg["name"], "passed": passed, "seconds": seconds})
        results.append({"job": job, "key": keys[job], "legs": done})

    if run("git", "rev-parse", "HEAD").strip() != sha or run("git", "status", "--porcelain"):
        sys.exit("The checkout changed during the run, so there is no result to record.")
    text = summary(sha, results)
    (logs / "summary.md").write_text(text, encoding="utf-8")
    (logs / "summary.json").write_text(json.dumps({"sha": sha, "results": results}, indent=2))
    print(f"\n{text}")
    if options.post:
        post(sha, results)
        print(f"Recorded on {REPOSITORY}@{sha[:12]}.")
    return 0 if all(leg["passed"] for r in results for leg in r["legs"]) else 1


if __name__ == "__main__":
    sys.exit(main())
