"""Exercise batch planning without domains imported by other tests."""

import subprocess
import sys
from pathlib import Path

import pytest
import yaml


@pytest.mark.parametrize("domain", ["retail", "healthcare"])
def test_batch_registers_domain_before_planning(tmp_path: Path, domain: str) -> None:
    config = tmp_path / "batch.yaml"
    config.write_text(
        yaml.safe_dump(
            {
                "domain": domain,
                "mode": "batch",
                "start_date": "2026-01-01",
                "end_date": "2026-01-01",
                "project_dir": str(tmp_path / domain),
            }
        ),
        encoding="utf-8",
    )
    # Keep real CLI parsing and run planning. Stop at the scheduler boundary.
    probe = """
from unittest.mock import patch
from eds.platform.domain import list_domains

assert list_domains() == ()
import generate

with patch("eds.platform.scheduler.scheduler.execute", side_effect=SystemExit) as execute:
    try:
        generate.main()
    except SystemExit:
        pass
    execute.assert_called_once()
    run, executor = execute.call_args.args
    assert run.project.manifest.domain in list_domains()
    print(run.project.manifest.domain)
"""
    result = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", probe, "--config", str(config)],
        cwd=Path(__file__).resolve().parents[2],
        capture_output=True,
        encoding="utf-8",
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.splitlines()[-1] == domain
