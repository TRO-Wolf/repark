from __future__ import annotations

import os
import re
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.errors import PySparkException
from repark.spark.session import _reset_active_session_for_tests

CAUSE = re.compile(
    r"^DataInvalid => Failed to read file \S+/ns/t/metadata/v3\.metadata\.json: "
    r"Permission denied \(os error 13\)$"
)


@pytest.fixture(autouse=True)
def _fresh_sessions() -> Iterator[None]:
    _reset_active_session_for_tests()
    yield
    _reset_active_session_for_tests()


def _open(warehouse: Path) -> Any:
    _reset_active_session_for_tests()
    return (
        ReparkSession.builder.config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .getOrCreate()
    )


def _refused_metadata(warehouse: Path) -> Path:
    session = _open(warehouse)
    session.sql("CREATE NAMESPACE hc.ns")
    session.sql("CREATE TABLE hc.ns.t (id BIGINT) USING iceberg")
    session.sql("INSERT INTO hc.ns.t VALUES (1)")
    session.stop()
    metadata = warehouse / "ns" / "t" / "metadata"
    versions = sorted(
        int(path.name.removeprefix("v").removesuffix(".metadata.json"))
        for path in metadata.glob("v*.metadata.json")
    )
    latest = versions[-1]
    refused = metadata / f"v{latest + 1}.metadata.json"
    shutil.copyfile(metadata / f"v{latest}.metadata.json", refused)
    (metadata / "version-hint.text").write_text(str(latest + 1))
    refused.chmod(0)
    return refused


def test_a_refused_metadata_file_of_the_local_catalog_names_the_reason(tmp_path: Path) -> None:
    refused = _refused_metadata(tmp_path)
    try:
        if os.access(refused, os.R_OK):
            pytest.skip("this user reads a file without read permission")
        session = _open(tmp_path)
        with pytest.raises(PySparkException) as error:
            session.sql("SELECT * FROM hc.ns.t").collect()
        assert CAUSE.search(str(error.value)), str(error.value)
    finally:
        refused.chmod(0o644)
