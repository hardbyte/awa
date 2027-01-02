"""The stub gate (#378): `scripts/check_stubs.py` passes on this tree and fails on drift."""

import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import awa

pytest.importorskip("mypy.stubtest")

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "check_stubs.py"


def _check(package_parent: Path | None = None) -> subprocess.CompletedProcess[str]:
    env = None
    if package_parent is not None:
        import os

        env = {**os.environ, "PYTHONPATH": str(package_parent), "MYPYPATH": str(package_parent)}
    return subprocess.run(
        [sys.executable, str(SCRIPT)], capture_output=True, text=True, env=env, check=False
    )


def _drifted_copy(tmp_path: Path, old: str, new: str) -> Path:
    """A copy of the installed package whose stub has `old` replaced by `new`."""
    package = Path(awa.__file__).resolve().parent
    shutil.copytree(package, tmp_path / "awa", ignore=shutil.ignore_patterns("__pycache__"))
    stub = tmp_path / "awa" / "_awa.pyi"
    text = stub.read_text()
    assert text.count(old) == 1, old
    stub.write_text(text.replace(old, new))
    return tmp_path


def test_the_stubs_match_the_compiled_module():
    result = _check()
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("old", "new", "reported"),
    [
        # A method the module has and the stub lost.
        ("    async def close(self) -> None: ...\n", "", "awa._awa.Client.close is not present in stub"),
        # A method the stub has and the module does not.
        (
            "def derive_kind(name: str) -> str: ...",
            "def derive_kind(name: str) -> str: ...\ndef derive_queue(name: str) -> str: ...",
            "awa._awa.derive_queue is not present at runtime",
        ),
        # A renamed parameter.
        ("def derive_kind(name: str) -> str: ...", "def derive_kind(label: str) -> str: ...", "derive_kind"),
        # A literal default that differs.
        ("async def shutdown(self, timeout_ms: int = 2000)", "async def shutdown(self, timeout_ms: int = 5000)", "shutdown"),
    ],
)
def test_drift_fails_the_check(tmp_path, old, new, reported):
    result = _check(_drifted_copy(tmp_path, old, new))
    assert result.returncode == 1, result.stdout + result.stderr
    assert reported in result.stderr, result.stderr


def test_reports_that_are_not_drift_are_dropped():
    spec = importlib.util.spec_from_file_location("check_stubs", SCRIPT)
    assert spec is not None and spec.loader is not None
    check_stubs = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(check_stubs)
    output = "\n".join(
        [
            'awa._awa.Client.insert is inconsistent, runtime parameter "queue" has a default value of Ellipsis, which is different from stub parameter default \'default\'',
            "awa._awa.Job cannot be subclassed at runtime, but isn't marked with @final in the stub",
            "awa._awa.Client.close is not present in stub",
            "error: not checked stubs for awa._awa",
        ]
    )
    assert check_stubs.drift(output) == [
        "awa._awa.Client.close is not present in stub",
        "error: not checked stubs for awa._awa",
    ]
