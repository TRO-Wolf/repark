from __future__ import annotations

import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from dbt.adapters.repark.impl import ReparkAdapter
from dbt_common.exceptions import DbtRuntimeError

sys.path.append(str(Path(__file__).resolve().parents[2] / "repark" / "tests" / "iceberg"))

from _fake_table_service import FakeTableService, catalog_settings

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests


@pytest.fixture
def service(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeTableService]:
    for name, value in (
        ("AWS_EC2_METADATA_DISABLED", "true"),
        ("AWS_REGION", "us-east-1"),
        ("AWS_ACCESS_KEY_ID", "key"),
        ("AWS_SECRET_ACCESS_KEY", "secret"),
    ):
        monkeypatch.setenv(name, value)
    _reset_active_session_for_tests()
    fake = FakeTableService()
    fake.namespaces = {"gold": {}}
    yield fake
    _reset_active_session_for_tests()
    fake.close()


@pytest.mark.parametrize("kind", ["s3tables", "glue"])
def test_a_refused_listing_is_not_an_empty_schema(
    service: FakeTableService, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    builder = ReparkSession.builder.appName("dbt-refused-listing")
    for key, value in catalog_settings(service, kind, "c").items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    adapter = object.__new__(ReparkAdapter)
    monkeypatch.setattr(ReparkAdapter, "_session", lambda _: session)
    gold = adapter.Relation.create(database="c", schema="gold", identifier="")
    absent = adapter.Relation.create(database="c", schema="absent", identifier="")
    assert adapter.list_relations_without_caching(gold) == []
    assert adapter.list_relations_without_caching(absent) == []
    service.refuse("ListTables", "gold")
    with pytest.raises(DbtRuntimeError, match="AccessDeniedException"):
        adapter.list_relations_without_caching(gold)
