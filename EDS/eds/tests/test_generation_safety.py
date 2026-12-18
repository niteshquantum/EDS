"""Fresh-process checks for the batch CLI and both demo entry points."""

import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from eds.core.config import read_yaml_mapping

ROOT = Path(__file__).resolve().parents[2]


def _run(cwd: Path, script: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-B", str(ROOT / script), *args],
        cwd=cwd,
        env={**os.environ, "PYTHONIOENCODING": "cp1252:strict"},
        capture_output=True,
        encoding="cp1252",
    )


def _batch(
    cwd: Path, domain: str, target: Path, encoding: str = "utf-8", **settings: str
) -> subprocess.CompletedProcess[str]:
    config = cwd / "batch.yaml"
    config.write_text(
        yaml.safe_dump(
            {
                "mode": "batch",
                "domain": domain,
                "start_date": "2026-01-01",
                "end_date": "2026-01-01",
                "project_dir": str(target),
                **settings,
            }
        ),
        encoding=encoding,
    )
    return _run(cwd, "generate.py", "--config", str(config))


@pytest.mark.parametrize("domain", ["retail", "healthcare"])
@pytest.mark.parametrize("kind", ["file", "empty", "populated"])
def test_batch_refuses_existing_path(tmp_path: Path, domain: str, kind: str) -> None:
    """Reject files and directories without modifying their contents."""
    target = tmp_path / "existing"
    if kind == "file":
        target.write_bytes(b"keep")
    else:
        target.mkdir()
        if kind == "populated":
            (target / "data").mkdir()
            (target / "data" / "keep.parquet").write_bytes(b"original")

    result = _batch(tmp_path, domain, target)
    assert result.returncode != 0
    assert "already exists" in result.stderr and "project_dir" in result.stderr
    if kind == "file":
        assert target.read_bytes() == b"keep"
    elif kind == "empty":
        assert list(target.iterdir()) == []
    else:
        assert set(target.rglob("*")) == {target / "data", target / "data" / "keep.parquet"}
        assert (target / "data" / "keep.parquet").read_bytes() == b"original"


@pytest.mark.parametrize(
    "script,folder", [("demo.py", "my-shop"), ("demo_healthcare.py", "my-hospital")]
)
def test_demo_refuses_unrelated_directory(tmp_path: Path, script: str, folder: str) -> None:
    """Protect an existing directory even when it lacks a project manifest."""
    target = tmp_path / folder
    target.mkdir()
    marker = target / "keep.txt"
    marker.write_bytes(b"original")
    result = _run(tmp_path, script)
    assert result.returncode != 0
    assert "fresh working directory" in result.stderr
    assert list(target.iterdir()) == [marker]
    assert marker.read_bytes() == b"original"


@pytest.mark.parametrize("domain", ["retail", "healthcare"])
def test_bad_domain_configuration_leaves_no_project(tmp_path: Path, domain: str) -> None:
    """Reject invalid domain settings before reserving the project path."""
    target = tmp_path / "new-parent" / "project"
    result = _batch(tmp_path, domain, target, domain_config_dir="missing-configs")
    assert result.returncode != 0
    assert "Invalid domain configuration" in result.stderr
    assert not target.parent.exists()


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
def test_domain_yaml_encoding(tmp_path: Path, encoding: str) -> None:
    """Read the first key identically with and without a UTF-8 BOM."""
    path = tmp_path / "simulation.yaml"
    path.write_text("locale: en_US\n", encoding=encoding)
    assert read_yaml_mapping(path) == {"locale": "en_US"}


@pytest.mark.parametrize(
    "domain,encoding,count", [("retail", "utf-8", 39), ("healthcare", "utf-8-sig", 35)]
)
def test_one_day_batch_cp1252(tmp_path: Path, domain: str, encoding: str, count: int) -> None:
    """Generate one day from a fresh interpreter with CP1252 console output."""
    target = tmp_path / "new" / "project-\u03bb"
    result = _batch(tmp_path, domain, target, encoding)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "2026-01-01 -> 2026-01-01" in result.stdout
    assert "Status: COMPLETED" in result.stdout
    assert "Stages completed: 4/4" in result.stdout
    assert len(list((target / "data").glob("*.parquet"))) == count
