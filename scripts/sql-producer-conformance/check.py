#!/usr/bin/env python3
"""Check a producer in any language against the awa.insert_job contract.

    check.py --database-url URL -- COMMAND [ARG ...]

COMMAND reads one job per line on standard input, adds it through the code
under test, and answers each with one line before it reads the next:

    in   {"kind": ..., "queue": ..., "args": ..., "opts": ...}
    out  {"id": 1, "state": "available", "run_at": "...", "unique_key": "<hex>" or null}
    out  {"error": "<SQLSTATE>"}

The script compares the answers, and the jobs it reads back with psql, with
cases.json. Use a throwaway database: it deletes the jobs of the kind
awa_conformance, before and after. The contract is docs/add-jobs-from-sql.md.
"""

import argparse
import datetime
import json
import os
import pathlib
import queue
import signal
import subprocess
import sys
import threading

ANSWER_SECONDS = 60
CASES = pathlib.Path(__file__).with_name("cases.json")


def read_json(text):
    """Parse JSON so that 1e300 equals the digits jsonb writes for it."""
    return json.loads(text, parse_int=lambda digits: int(digits) if len(digits) < 17 else float(digits))


class Database:
    def __init__(self, url):
        self.url = url

    def query(self, sql):
        command = ["psql", self.url, "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", sql]
        return subprocess.run(command, check=True, stdout=subprocess.PIPE, encoding="utf-8").stdout

    def clear(self):
        self.query("DELETE FROM awa.jobs WHERE kind = 'awa_conformance'")

    def job(self, job_id):
        text = self.query(f"SELECT to_jsonb(jobs) FROM awa.jobs WHERE id = {int(job_id)}")
        return read_json(text) if text.strip() else None


def moment(text):
    return datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))


def problems(case, add, database):
    """Yield what a producer got wrong in one case."""
    answer = add(case["job"])
    if "error" in case:
        if answer.get("error") != case["error"]:
            yield f"expected error {case['error']}, got {answer}"
        return
    if "error" in answer:
        yield f"expected a job, got {answer}"
        return
    for field, expected in case["result"].items():
        actual = answer.get(field)
        if field == "run_at" and actual:
            # Many languages' times stop at milliseconds, so only the stored one must be exact.
            same = abs(moment(actual) - moment(expected)) < datetime.timedelta(milliseconds=1)
        else:
            same = actual == expected
        if not same:
            yield f"{field}: expected {expected!r}, got {actual!r}"
    stored = database.job(answer.get("id"))
    if stored is None:
        yield f"no job with the id {answer.get('id')!r}"
        return
    expected_job = {"kind": case["job"]["kind"], "queue": case["job"]["queue"], "args": case["job"]["args"]}
    if "run_at" in case["result"] and moment(stored["run_at"]) != moment(case["result"]["run_at"]):
        yield f"stored run_at: expected {case['result']['run_at']!r}, got {stored['run_at']!r}"
    for field, expected in {**expected_job, **case.get("stored", {})}.items():
        if stored[field] != expected:
            yield f"stored {field}: expected {expected!r}, got {stored[field]!r}"
    if "again" in case:
        answer = add(case["job"])
        if answer.get("error") != case["again"]:
            yield f"a second time: expected error {case['again']}, got {answer}"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", required=True)
    parser.add_argument("command", nargs="+")
    options = parser.parse_args()
    database = Database(options.database_url)
    database.clear()
    # Its own process group, so that stopping it also stops what it started.
    producer = subprocess.Popen(
        options.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding="utf-8", start_new_session=True
    )
    answers = queue.Queue()

    def read_answers():
        for line in producer.stdout:
            answers.put(line)
        answers.put(None)

    threading.Thread(target=read_answers, daemon=True).start()

    def add(job):
        producer.stdin.write(json.dumps(job) + "\n")
        producer.stdin.flush()
        try:
            line = answers.get(timeout=ANSWER_SECONDS)
        except queue.Empty:
            sys.exit(f"the producer didn't answer in {ANSWER_SECONDS} s, at {job!r:.200}")
        if line is None:
            sys.exit(f"the producer stopped at {job!r:.200}")
        return json.loads(line)

    cases = read_json(CASES.read_text(encoding="utf-8"))
    failed = 0
    try:
        for case in cases:
            found = list(problems(case, add, database))
            failed += bool(found)
            for problem in found:
                print(f"FAIL {case['name']}: {problem}")
    finally:
        try:
            producer.stdin.close()
            producer.wait(timeout=30)
        except (BrokenPipeError, subprocess.TimeoutExpired):
            pass
        finally:
            try:
                os.killpg(producer.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            producer.wait()
            database.clear()
    print(f"{len(cases) - failed} of {len(cases)} cases passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
