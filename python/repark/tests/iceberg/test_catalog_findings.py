from __future__ import annotations

from pathlib import Path

import pytest
from _opened_stand_in import KINDS, numbers, stand_in

from repark import ReparkSession
from repark.errors import AnalysisException, PySparkException, UnsupportedOperationException
from repark_parity.icematrix.service_verdict import read_book

WITHOUT_A_CELL = {"SVC-PATH-LOAD-SETTINGS"}


def open_finding(name: str) -> pytest.MarkDecorator:
    return pytest.mark.xfail(strict=True, raises=(AssertionError, PySparkException), reason=name)


def run(session: ReparkSession, *statements: str) -> None:
    for statement in statements:
        session.sql(statement).collect()


@open_finding("SVC-BRANCH-NAME")
@pytest.mark.parametrize("kind", KINDS)
def test_a_branch_takes_an_insert(tmp_path: Path, kind: str) -> None:
    with stand_in(tmp_path, kind) as (session, _):
        run(
            session, "CREATE TABLE sc.ns.t (id INT) USING iceberg", "INSERT INTO sc.ns.t VALUES (1)"
        )
        run(
            session,
            "ALTER TABLE sc.ns.t CREATE BRANCH b",
            "INSERT INTO sc.ns.t.branch_b VALUES (2)",
        )
        assert numbers(session, "sc.ns.t.branch_b") == [1, 2]


@open_finding("SVC-VIEW-REFUSAL")
@pytest.mark.parametrize("kind", KINDS)
def test_a_view_is_refused_with_the_ruled_text(tmp_path: Path, kind: str) -> None:
    with stand_in(tmp_path, kind) as (session, _):
        ruled = "Creating a view is not supported by catalog: sc"
        with pytest.raises(UnsupportedOperationException, match=ruled):
            run(session, "CREATE VIEW sc.ns.v AS SELECT 1 AS id")


@open_finding("SVC-NOT-FOUND")
@pytest.mark.parametrize("kind", KINDS)
def test_a_drop_reports_an_absent_table_as_absent(tmp_path: Path, kind: str) -> None:
    with (
        stand_in(tmp_path, kind) as (session, _),
        pytest.raises(AnalysisException, match="TABLE_OR_VIEW_NOT_FOUND"),
    ):
        run(session, "DROP TABLE sc.ns.gone")


@open_finding("SVC-GLUE-NO-LOCATION")
def test_a_glue_database_without_a_location_uses_the_warehouse(tmp_path: Path) -> None:
    with stand_in(tmp_path, "glue") as (session, _):
        run(session, "CREATE NAMESPACE sc.plain", "CREATE TABLE sc.plain.t (id INT) USING iceberg")
        assert numbers(session, "sc.plain.t") == []


def test_a_glue_name_with_capitals_is_refused_or_found_again(tmp_path: Path) -> None:
    with stand_in(tmp_path, "glue") as (session, _):
        try:
            run(session, "CREATE TABLE sc.ns.Mixed (id INT) USING iceberg")
        except PySparkException:
            return
        assert numbers(session, "sc.ns.Mixed") == []


@open_finding("SVC-NAMESPACE-PROPERTIES")
def test_a_namespace_comment_is_refused_or_kept(tmp_path: Path) -> None:
    with stand_in(tmp_path, "s3tables") as (session, _):
        try:
            run(session, "CREATE NAMESPACE sc.told COMMENT 'why'")
        except PySparkException:
            return
        assert "why" in str(session.sql("DESCRIBE NAMESPACE EXTENDED sc.told").collect())


@open_finding("SVC-PATH-REWRITE-TWICE")
def test_rewrite_table_path_stages_each_manifest_once(tmp_path: Path) -> None:
    with stand_in(tmp_path, "s3tables") as (session, service):
        run(session, "CREATE TABLE sc.ns.t (id INT) USING iceberg")
        run(session, "INSERT INTO sc.ns.t VALUES (1)", "INSERT INTO sc.ns.t VALUES (2)")
        home = service.namespaces["ns"]["t"]["warehouseLocation"]
        call = f"table => 'ns.t', source_prefix => '{home}', target_prefix => 's3://elsewhere/t'"
        run(session, f"CALL sc.system.rewrite_table_path({call})")


@pytest.mark.parametrize("kind", KINDS)
def test_an_open_session_finds_a_table_that_another_one_created(tmp_path: Path, kind: str) -> None:
    with stand_in(tmp_path, kind) as (session, _):
        other = session.newSession()
        run(other, "SHOW TABLES IN sc.ns")
        run(session, "CREATE TABLE sc.ns.t (id INT) USING iceberg")
        assert numbers(other) == []


@open_finding("SVC-OTHER-SESSION-NAMESPACE")
def test_an_open_session_finds_a_table_in_a_namespace_that_another_one_created(
    tmp_path: Path,
) -> None:
    with stand_in(tmp_path, "s3tables") as (session, _):
        other = session.newSession()
        run(session, "CREATE NAMESPACE sc.later", "CREATE TABLE sc.later.t (id INT) USING iceberg")
        assert numbers(other, "sc.later.t") == []


@open_finding("SVC-PATH-LOAD-SETTINGS")
def test_a_load_by_path_uses_the_storage_settings_of_the_session(tmp_path: Path) -> None:
    with stand_in(tmp_path, "glue") as (session, service):
        run(
            session, "CREATE TABLE sc.ns.t (id INT) USING iceberg", "INSERT INTO sc.ns.t VALUES (1)"
        )
        assert session.read.format("iceberg").load("s3://shared-warehouse/ns/t").count() == 1
        assert service.unconfigured == []


def test_every_finding_with_a_fixed_answer_has_a_reproduction_here() -> None:
    marks = {
        mark.kwargs["reason"]
        for name, test in globals().items()
        if name.startswith("test_")
        for mark in getattr(test, "pytestmark", ())
        if mark.name == "xfail"
    }
    listed = {
        entry["id"].removesuffix("-S3T")
        for entries in read_book().values()
        for entry in entries.values()
        if entry["verdict"] == "DIFFERENT" and not entry.get("unstable")
    }
    assert marks == listed | WITHOUT_A_CELL
