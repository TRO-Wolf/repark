from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from _acceptance import LEG_ENV, RUN_ATTEMPT_ENV, RUN_ID_ENV
from test_aws_acceptance_stand_in_assumptions import (
    CELLS,
    RECORDS_NAME,
    SUMMARY_NAME,
    failures,
    read_records,
)
from test_stand_in_assumptions_local import (
    Watched,
    fake,
    listening,
    place_developer_config,
    prepare,
    stand_in,
)

REPO = Path(__file__).resolve().parents[4]
MODULE = "python/repark/tests/parity/test_aws_acceptance_stand_in_assumptions.py"
CLEARED = ("AWS_", "REPARK_ACCEPT", "TABLE_BUCKET_ARN", "PYTEST_")
ENTRY_SECONDS = 200


def entry_environment(service: Watched) -> dict[str, str]:
    kept = {key: value for key, value in os.environ.items() if not key.startswith(CLEARED)}
    return {
        **kept,
        "REPARK_AWS_ACCEPTANCE": "1",
        "REPARK_ACCEPT_BRONZE_BUCKET": "made-up-bronze",
        "REPARK_ACCEPT_WAREHOUSE": f"s3://{stand_in.BUCKET}",
        "TABLE_BUCKET_ARN": fake.ARN,
        RUN_ID_ENV: "0",
        RUN_ATTEMPT_ENV: "0",
        LEG_ENV: "si",
        "AWS_ACCESS_KEY_ID": "made-up-key",
        "AWS_SECRET_ACCESS_KEY": "made-up-secret",
        "AWS_SESSION_TOKEN": "made-up-token",
        "AWS_REGION": "made-up-region",
        "AWS_DEFAULT_REGION": "made-up-region",
        "AWS_ENDPOINT_URL": service.url,
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_CONFIG_FILE": os.devnull,
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        "REPARK_CONFIG": "",
    }


def run_the_entry(root: Path) -> tuple[subprocess.CompletedProcess[str], Watched]:
    service = Watched(root / "both")
    try:
        prepare(service, "glue")
        done = subprocess.run(
            [sys.executable, "-m", "pytest", MODULE, "-q", "-rA", f"--basetemp={root / 'entry'}"],
            cwd=REPO,
            env=entry_environment(service),
            capture_output=True,
            text=True,
            timeout=ENTRY_SECONDS,
            check=False,
        )
    finally:
        service.close()
    return done, service


@pytest.mark.parametrize("place", ["named", "home"])
def test_the_module_entry_runs_every_cell_against_the_stand_in(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, place: str
) -> None:
    with listening() as (url, received):
        place_developer_config(place, tmp_path, url, monkeypatch)
        done, service = run_the_entry(tmp_path)
    assert received == []
    shown = f"{done.stdout[-6000:]}\n{done.stderr[-2000:]}"
    assert done.returncode == 0, shown
    assert f"{len(CELLS)} passed" in done.stdout, shown
    assert service.unknown == [] and service.unconfigured == []
    records = read_records(tmp_path / "entry" / RECORDS_NAME)
    assert list(dict.fromkeys(record["cell"] for record in records)) == [c.name for c in CELLS]
    assert failures(records) == []
    summary = (tmp_path / "entry" / SUMMARY_NAME).read_text(encoding="utf-8")
    assert summary.startswith("## Stand-in assumptions: ")
