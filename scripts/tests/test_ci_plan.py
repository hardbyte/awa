import contextlib
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import ci_plan  # noqa: E402

spec = importlib.util.spec_from_file_location("external_ci", ROOT / "scripts/external-ci.py")
external_ci = importlib.util.module_from_spec(spec)
spec.loader.exec_module(external_ci)

CI = (ROOT / ".github/workflows/ci.yml").read_text()
RELEASE = (ROOT / ".github/workflows/release.yml").read_text()
MAIN = "refs/heads/main"


class SelectTests(unittest.TestCase):
    def assert_plan(self, expected, event, ref=MAIN, labels=(), cron="", new_version=False):
        self.assertEqual(ci_plan.select(event, ref, list(labels), cron, new_version), expected)

    def test_pull_requests(self):
        self.assert_plan(("light", True), "pull_request", "refs/pull/1/merge")
        self.assert_plan(("core", True), "pull_request", "refs/pull/1/merge", ["docs", "full-ci"])

    def test_push_to_main_is_light_unless_it_changes_the_version(self):
        self.assert_plan(("light", True), "push")
        self.assert_plan(("complete", False), "push", new_version=True)

    def test_release_branches_and_manual_runs_repeat_everything(self):
        self.assert_plan(("complete", False), "push", "refs/heads/release/0.7")
        self.assert_plan(("complete", False), "workflow_dispatch")

    def test_nightly_run_reuses_passes_and_the_weekly_one_does_not(self):
        crons = re.findall(r'- cron: "([^"]+)"', CI)
        self.assertEqual(len(crons), 2)
        self.assertIn(ci_plan.WEEKLY_CRON, crons)
        nightly = next(cron for cron in crons if cron != ci_plan.WEEKLY_CRON)
        self.assert_plan(("complete", True), "schedule", cron=nightly)
        self.assert_plan(("complete", False), "schedule", cron=ci_plan.WEEKLY_CRON)

    def test_a_complete_run_covers_every_core_leg(self):
        core, complete = ci_plan.matrices("core"), ci_plan.matrices("complete")
        legs = [{tuple(leg.items()) for leg in m["rust-test"]["include"]} for m in (core, complete)]
        self.assertLess(legs[0], legs[1])
        self.assertEqual(len(legs[1]), 25)
        for job, key in [("rust-test-queue-storage", "postgres"), ("python-build-test", "python")]:
            self.assertLess(set(core[job][key]), set(complete[job][key]))


class Repository:
    """A small git repository with the top-level paths the keys read."""

    def __init__(self, directory):
        self.path = Path(directory)
        self.git("init", "--quiet")
        for name in [
            ".github/workflows/ci.yml",
            "awa/src/lib.rs",
            "awa-ui/frontend/package.json",
            "correctness/model.tla",
            "docs/guide.md",
            "docs/grafana/dashboard.json",
            "docs/security/database-roles.md",
            "skills/SKILL.md",
        ]:
            self.write(name, name)
        self.write("Cargo.toml", '[workspace.package]\nversion = "0.7.0"\n')
        self.commit()

    def git(self, *args):
        identity = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        return subprocess.run(
            ["git", *identity, *args], cwd=self.path, check=True, capture_output=True, text=True
        ).stdout.strip()

    def write(self, name, text):
        path = self.path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def commit(self):
        self.git("add", "--all")
        self.git("commit", "--quiet", "--message", "change")
        return self.git("rev-parse", "HEAD")


class KeyTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repo = Repository(directory.name)
        context = contextlib.chdir(directory.name)
        context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)

    def changed_by(self, name):
        before = ci_plan.keys("HEAD", "core")
        self.repo.write(name, "changed")
        self.repo.commit()
        after = ci_plan.keys("HEAD", "core")
        return {job for job in after if after[job] != before[job]}

    def test_prose_changes_no_key(self):
        self.assertEqual(self.changed_by("docs/guide.md"), set())
        self.assertEqual(self.changed_by("CHANGELOG.md"), set())

    def test_code_changes_every_code_job(self):
        self.assertEqual(self.changed_by("awa/src/lib.rs"), set(ci_plan.CODE_JOBS))

    def test_a_new_top_level_path_counts_as_code(self):
        self.assertEqual(self.changed_by("new-crate/lib.rs"), set(ci_plan.CODE_JOBS))

    def test_a_workflow_change_changes_every_key(self):
        every = set(ci_plan.CODE_JOBS) | set(ci_plan.PATH_JOBS)
        self.assertEqual(self.changed_by(".github/workflows/ci.yml"), every)

    def test_jobs_that_read_some_docs(self):
        self.assertEqual(
            self.changed_by("docs/grafana/dashboard.json"), {"rust-test", "telemetry-validation"}
        )
        self.assertEqual(self.changed_by("docs/security/database-roles.md"), {"rust-test"})
        self.assertEqual(self.changed_by("correctness/model.tla"), {"tla-storage"})

    def test_a_core_pass_is_not_a_complete_pass(self):
        core, complete = ci_plan.keys("HEAD", "core"), ci_plan.keys("HEAD", "complete")
        differ = {job for job in core if core[job] != complete[job]}
        self.assertEqual(differ, {"rust-test", "rust-test-queue-storage", "python-build-test"})

    def test_version_change(self):
        first = self.repo.git("rev-parse", "HEAD")
        self.repo.write("Cargo.toml", '[workspace.package]\nversion = "0.7.0"\n# note\n')
        second = self.repo.commit()
        self.assertFalse(ci_plan.version_changed(first))
        self.repo.write("Cargo.toml", '[workspace.package]\nversion = "0.7.1"\n')
        self.repo.commit()
        self.assertTrue(ci_plan.version_changed(second))
        self.assertTrue(ci_plan.version_changed("0" * 40))

    def outputs(self, statuses, labels=("full-ci",), event="pull_request"):
        return ci_plan.github(
            {
                "EVENT": event,
                "REF": "refs/pull/1/merge",
                "LABELS": json.dumps(labels),
                "STATUSES": json.dumps(statuses),
            }
        )

    def test_a_posted_pass_counts_only_on_the_same_inputs(self):
        result = {
            "job": "rust-test",
            "key": ci_plan.keys("HEAD", "core")["rust-test"],
            "legs": [{"name": "pg18 rest", "passed": True, "seconds": 60}],
        }
        status = external_ci.status(result)
        self.assertLessEqual(len(status["description"]), 140)
        passed = lambda *args, **kwargs: json.loads(self.outputs(*args, **kwargs)["external"])
        self.assertEqual(passed([status]), {"rust-test": True})
        self.assertEqual(passed([status], labels=()), {})
        self.assertEqual(passed([status], event="workflow_dispatch"), {})
        result["legs"][0]["passed"] = False
        self.assertEqual(passed([external_ci.status(result)]), {})
        for change in [
            {"state": "pending"},
            {"context": "external-ci/rust-lint"},
            {"context": "rust-test"},
            {"description": None},
            {"description": "passed"},
        ]:
            with self.subTest(change):
                self.assertEqual(passed([status | change]), {})
        self.repo.write("awa/src/lib.rs", "changed")
        self.repo.commit()
        self.assertEqual(passed([status]), {})


class WorkflowTests(unittest.TestCase):
    """The workflow files name the jobs, keys and commands the scripts use."""

    jobs = set(ci_plan.CODE_JOBS) | set(ci_plan.PATH_JOBS)

    def section(self, job):
        return re.search(rf"\n  {job}:\n(.*?)(?=\n  [\w-]+:\n|\Z)", CI, re.DOTALL).group(1)

    def test_every_keyed_job_is_looked_up_skipped_and_saved(self):
        lookups = re.findall(r"- \{ id: ([\w-]+), uses: actions/cache/restore", CI)
        saves = re.findall(r"steps\.passed\.outputs\.save\)\['([\w-]+)'\]", CI)
        self.assertEqual(sorted(lookups), sorted(self.jobs))
        self.assertEqual(sorted(saves), sorted(self.jobs))
        for job in self.jobs:
            self.assertIn(f"!fromJSON(needs.changes.outputs.passed)['{job}']", self.section(job))

    def test_a_complete_pass_needs_every_job(self):
        every = set(re.findall(r"^  ([\w-]+):$", CI[CI.index("\njobs:\n") :], re.MULTILINE))
        needs = set(re.findall(r"^      - ([\w-]+)$", self.section("full-ci-passed"), re.MULTILINE))
        self.assertEqual(needs, every - {"full-ci-passed", "pass-markers"})
        self.assertIn("name: Full CI passed", self.section("full-ci-passed"))
        self.assertIn('.name == "Full CI passed"', RELEASE)

    def test_external_commands_match_the_workflow(self):
        commands = [
            *external_ci.PYTHON_COMMANDS,
            external_ci.QUEUE_STORAGE_COMMAND,
            external_ci.SHARD_COMMAND,
        ]
        for command in commands:
            with self.subTest(command):
                self.assertIn(re.sub(r"\{(\w+)\}", r"${{ matrix.\1 }}", command), CI)

    def test_every_external_job_has_legs(self):
        for job in ci_plan.EXTERNAL_JOBS:
            self.assertTrue(external_ci.legs(job))


class RunLegTests(unittest.TestCase):
    def run_leg(self, *commands):
        database = lambda version: contextlib.nullcontext(f"postgres://{version}")
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory, "log")
            leg = {"postgres": "18", "commands": commands}
            return external_ci.run_leg(leg, log, database), log.read_text()

    def test_stops_at_the_first_failure(self):
        passed, log = self.run_leg('echo "$DATABASE_URL"', "exit 3", "echo unreachable")
        self.assertFalse(passed)
        self.assertIn("postgres://18", log)
        self.assertIn("exit status 3", log)
        self.assertNotIn("unreachable\n", log)

    def test_passes_when_every_command_does(self):
        self.assertTrue(self.run_leg("true", "true")[0])

    def test_summary_names_the_commit_and_the_failure(self):
        legs = [
            {"name": "pg18 rest", "passed": True, "seconds": 90},
            {"name": "pg16 heavy", "passed": False, "seconds": 30},
        ]
        results = [{"job": "rust-test", "key": "k", "legs": legs}]
        text = external_ci.summary("abc123", results)
        self.assertIn("FAILED", text)
        self.assertIn("abc123", text)
        self.assertIn("| rust-test | pg16 heavy | **failed** | 0.5 min |", text)
        self.assertEqual(external_ci.status(results[0])["state"], "failure")


if __name__ == "__main__":
    unittest.main()
