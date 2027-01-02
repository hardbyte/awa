#!/usr/bin/env python3
"""Fail when awa/_awa.pyi and the compiled awa._awa module disagree.

Runs mypy's stubtest on the installed extension and drops two kinds of report
that say nothing about drift:

- PyO3 writes a default it cannot show as a literal as `...` in the text
  signature, so stubtest sees "Ellipsis" where the stub gives the real value.
  The parameter having a default is still checked.
- PyO3 classes cannot be subclassed, and the stubs do not mark each `@final`.

Everything else is drift: a name missing on either side, a parameter that is
missing, renamed, keyword-only on one side, or has a default on one side only,
and a literal default that differs.

Usage: python scripts/check_stubs.py   (in an environment with the extension
built by `maturin develop`, and mypy installed)
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

MODULE = "awa._awa"
ALLOWLIST = Path(__file__).resolve().parent.parent / "stubtest-allowlist.txt"

NOT_DRIFT = (
    re.compile(r"has a default value of Ellipsis, which is different from stub parameter default"),
    re.compile(r"cannot be subclassed at runtime, but isn't marked with @final"),
)
REPORT = re.compile(rf"^{re.escape(MODULE)}(\.\S+)? ")


def drift(stubtest_output: str) -> list[str]:
    """The lines of concise stubtest output that report drift.

    A line that is not a report about the module is kept too, so a stubtest
    that failed to run cannot pass.
    """
    kept = []
    for line in stubtest_output.splitlines():
        line = line.strip()
        if not line or line.startswith("Found ") or line.startswith("Success:"):
            continue
        if REPORT.match(line) and any(pattern.search(line) for pattern in NOT_DRIFT):
            continue
        kept.append(line)
    return kept


def main() -> int:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy.stubtest",
            MODULE,
            "--concise",
            "--ignore-disjoint-bases",
            "--allowlist",
            str(ALLOWLIST),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    output = result.stdout + result.stderr
    problems = drift(output)
    reported = any(REPORT.match(line.strip()) for line in output.splitlines())
    if result.returncode != 0 and not problems and not reported:
        problems = [f"stubtest exited with {result.returncode} and no report:", output.strip()]
    if problems:
        print(f"{MODULE}: the stubs and the compiled module disagree:", file=sys.stderr)
        for line in problems:
            print(f"  {line}", file=sys.stderr)
        print(
            "Fix python/awa/_awa.pyi or the #[pyo3(signature = ...)], "
            "or add the name to stubtest-allowlist.txt with a reason.",
            file=sys.stderr,
        )
        return 1
    print(f"{MODULE}: stubs match the compiled module")
    return 0


if __name__ == "__main__":
    sys.exit(main())
