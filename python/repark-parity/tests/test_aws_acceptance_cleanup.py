"""Stubbed-client pins for scripts/aws_acceptance_cleanup.py: nothing here touches AWS.

pins: aws-ephemeral-runs-1/C-004, C-005, C-006, C-007, C-008, C-011, C-020, C-021
"""

from __future__ import annotations

import sys
from typing import Any

import pytest
from cleanup_stubs import (
    _NOW,
    _SCRATCH,
    _WAREHOUSE,
    _Client,
    _deleted,
    _table,
    cleanup,
)


@pytest.mark.parametrize(
    "prefix",
    [
        "testing_r1a1_acc_",
        "testing_r40079497082a1_u_",
        "testing_r0a1_x_",
        "testing_r43100789993a1_fm_",
        "testing_r43100789993a1_cf_",
    ],
)
def test_a_well_formed_run_and_leg_prefix_is_accepted(prefix: str) -> None:
    """The five leg shapes the workflow and the local default produce validate."""
    assert cleanup.validate_run_prefix(prefix) == prefix


def test_the_stale_append_leg_prefix_is_accepted_and_selects_only_its_own_tables() -> None:
    prefix = "testing_r43100789993a1_sa_"
    assert cleanup.validate_run_prefix(prefix) == prefix
    assert cleanup.run_prefix_of(f"{prefix}glue_5_v2_sql_r") == prefix
    tables = [_table(f"{prefix}glue_5_v2_sql_r"), _table("testing_r43100789993a1_cf_g5_glue_c1")]
    chosen = cleanup.select_by_prefix(tables, prefix)
    assert [table.name for table in chosen] == [f"{prefix}glue_5_v2_sql_r"]


@pytest.mark.parametrize(
    "prefix",
    [
        "",
        "testing_",
        "testing_r_",
        "testing_r12a1_",
        "testing_rabc_acc_",
        "testing_r12_",
        "testing_r12_acc_",
        "testing_r12a_acc_",
        "testing_r12a1b_acc_",
        "testing_r12a1_acc",
        "xtesting_r12a1_acc_",
        "testing_r12a1_acc_x",
        "testing_r12a1_acc_ ",
        "testing_R12_acc_",
        "testing_r12a1_dbt_",
        "testing_r12a1_a_",
        "testing_r12a1_uu_",
        "*",
        "testing_r12a1_acc_*",
        "testing_r१२a1_acc_",
    ],
)
def test_a_prefix_that_is_not_exactly_testing_r_digits_leg_is_refused(prefix: str) -> None:
    """Any other shape, including the bare legacy prefix, raises before a client exists."""
    with pytest.raises(ValueError, match="testing_r<digits>a<digits>_<acc"):
        cleanup.validate_run_prefix(prefix)


def test_a_prefix_selects_only_its_own_tables_and_not_a_longer_run_id() -> None:
    """Run 12 does not take run 123's tables, the legacy tables or the bench table."""
    tables = [
        _table("testing_r12a1_acc_a"),
        _table("testing_r12a1_acc_b"),
        _table("testing_r123a1_acc_a"),
        _table("testing_old_entity"),
        _table("ice_read_perf_bench"),
        _table("other"),
    ]
    chosen = cleanup.select_by_prefix(tables, "testing_r12a1_acc_")
    assert [table.name for table in chosen] == ["testing_r12a1_acc_a", "testing_r12a1_acc_b"]


def test_the_bench_table_is_never_selected_by_any_mode() -> None:
    """The bench name is excluded by prefix selection, age selection and the deletion guard."""
    bench = _table("ice_read_perf_bench", age_hours=999)
    assert cleanup.select_by_prefix([bench], "testing_r1a1_acc_") == []
    assert cleanup.select_older_than([bench], 1, _NOW) == []
    with pytest.raises(ValueError, match="not a testing_r<digits>a<digits>_"):
        cleanup.assert_deletable("ice_read_perf_bench")
    glue, s3 = _Client(), _Client()
    with pytest.raises(ValueError, match="not a testing_r<digits>a<digits>_"):
        cleanup.delete_glue_tables(glue, "db", [bench])
    with pytest.raises(ValueError, match="not a testing_r<digits>a<digits>_"):
        cleanup.delete_s3tables(s3, "arn", "ns", [bench])
    assert glue.calls == [] and s3.calls == []


def test_the_age_filter_removes_a_prefix_only_when_its_newest_table_is_old() -> None:
    """A run with one fresh table stays whole; a wholly old run goes; legacy names stay."""
    tables = [
        _table("testing_r1a1_acc_a", age_hours=30),
        _table("testing_r1a1_acc_b", age_hours=25),
        _table("testing_r2a1_acc_a", age_hours=48),
        _table("testing_r2a1_acc_b", age_hours=2),
        _table("testing_r3a1_acc_a", age_hours=24.5),
        _table("testing_legacy", age_hours=900),
    ]
    chosen = cleanup.select_older_than(tables, 24, _NOW)
    assert [table.name for table in chosen] == [
        "testing_r1a1_acc_a",
        "testing_r1a1_acc_b",
        "testing_r3a1_acc_a",
    ]


def test_the_age_filter_keeps_a_table_exactly_at_the_cutoff() -> None:
    """The comparison is strict: a table of exactly N hours is not older than N hours."""
    assert cleanup.select_older_than([_table("testing_r1a1_acc_a", age_hours=24)], 24, _NOW) == []


def test_the_selection_mode_needs_a_positive_age() -> None:
    """A zero or negative age would take a running job's tables, so it raises."""
    for hours in (0, -1):
        with pytest.raises(ValueError, match="positive"):
            cleanup.select_tables([], None, hours, _NOW)
    with pytest.raises(ValueError, match="positive"):
        cleanup.select_tables([], None, None, _NOW)


@pytest.mark.parametrize(
    ("location", "allowed"),
    [
        (f"{_SCRATCH}/testing_r1a1_acc_a", True),
        (f"{_SCRATCH}/testing_r1a1_acc_a/", True),
        (f"{_SCRATCH}/testing_r1a1_acc_a/data/part-0", True),
        (_SCRATCH, False),
        (f"{_SCRATCH}/", False),
        ("s3://example-warehouse/", False),
        ("s3://example-warehouse/other/testing_r1a1_acc_a", False),
        ("s3://example-warehouse/testing_repark_acceptance_x/testing_r1a1_acc_a", False),
        ("s3://another-bucket/testing_repark_acceptance/testing_r1a1_acc_a", False),
        (f"{_SCRATCH}/../prod/testing_r1a1_acc_a", False),
        ("", False),
        (None, False),
    ],
)
def test_the_location_guard_allows_only_paths_strictly_below_the_scratch_prefix(
    location: str | None, allowed: bool
) -> None:
    """Only a path strictly under the warehouse scratch prefix may have objects deleted."""
    assert cleanup.location_under_scratch(location, _WAREHOUSE) is allowed
    assert cleanup.location_under_scratch(location, _WAREHOUSE.rstrip("/")) is allowed


def test_an_outside_location_lists_and_deletes_no_objects() -> None:
    """A table whose location is outside the scratch prefix costs no S3 call at all."""
    s3 = _Client([{"Contents": [{"Key": "x"}]}])
    assert cleanup.scratch_object_keys(s3, "s3://example-warehouse/prod/t", _WAREHOUSE) == []
    assert (
        cleanup.scratch_object_keys(
            s3, "gs://example-warehouse/testing_repark_acceptance/t", _WAREHOUSE
        )
        == []
    )
    assert s3.calls == []


def test_an_inside_location_lists_with_a_trailing_slash_prefix() -> None:
    """The listing prefix ends in a slash so a sibling table with a longer name is not swept."""
    s3 = _Client(
        [{"Contents": [{"Key": "testing_repark_acceptance/testing_r1a1_acc_a/m.json"}]}, {}]
    )
    keys = cleanup.scratch_object_keys(s3, f"{_SCRATCH}/testing_r1a1_acc_a", _WAREHOUSE)
    assert keys == [("example-warehouse", "testing_repark_acceptance/testing_r1a1_acc_a/m.json")]
    assert _deleted(s3, "paginate") == [
        {"Bucket": "example-warehouse", "Prefix": "testing_repark_acceptance/testing_r1a1_acc_a/"}
    ]


def test_glue_deletes_go_out_in_batches_of_one_hundred() -> None:
    """250 tables become three batch calls of 100, 100 and 50, each carrying only names."""
    tables = [_table(f"testing_r9a1_acc_{index:03d}") for index in range(250)]
    glue = _Client()
    assert cleanup.delete_glue_tables(glue, "testing_repark_acceptance", tables) == []
    calls = _deleted(glue, "batch_delete_table")
    assert [len(call["TablesToDelete"]) for call in calls] == [100, 100, 50]
    assert {call["DatabaseName"] for call in calls} == {"testing_repark_acceptance"}
    assert [name for call in calls for name in call["TablesToDelete"]] == [t.name for t in tables]


def test_a_glue_batch_error_is_returned_with_the_table_names() -> None:
    """Glue reporting an error for a table puts that table in the failed list."""
    glue = _Client()
    glue.errors = [{"TableName": "testing_r9a1_acc_000", "ErrorDetail": {"ErrorCode": "Denied"}}]
    failed = cleanup.delete_glue_tables(glue, "db", [_table("testing_r9a1_acc_000")])
    assert failed == ["testing_r9a1_acc_000"]


def test_object_deletes_go_out_in_batches_of_one_thousand_per_bucket() -> None:
    """2500 keys become batches of 1000, 1000 and 500 with quiet responses."""
    objects = [("example-warehouse", f"testing_repark_acceptance/t/{n}") for n in range(2500)]
    s3 = _Client()
    assert cleanup.delete_scratch_objects(s3, objects) == 0
    calls = _deleted(s3, "delete_objects")
    assert [len(call["Delete"]["Objects"]) for call in calls] == [1000, 1000, 500]
    assert all(call["Delete"]["Quiet"] is True for call in calls)


def test_an_object_delete_error_is_counted() -> None:
    """A refused key is counted so a leftover object is not reported as clean."""
    s3 = _Client()
    s3.errors = [{"Key": "k", "Code": "AccessDenied"}]
    assert cleanup.delete_scratch_objects(s3, [("b", "k")]) == 1


def test_s3_tables_deletes_one_table_at_a_time_in_the_scratch_namespace() -> None:
    """Each S3 Tables table is deleted by bucket ARN, namespace and name."""
    client = _Client()
    tables = [_table("testing_r5a1_acc_a"), _table("testing_r5a1_acc_b")]
    assert cleanup.delete_s3tables(client, "arn:x", "testing_repark_acceptance", tables) == []
    assert _deleted(client, "delete_table") == [
        {"tableBucketARN": "arn:x", "namespace": "testing_repark_acceptance", "name": name}
        for name in ("testing_r5a1_acc_a", "testing_r5a1_acc_b")
    ]


def test_listing_reads_every_page_of_both_catalogs() -> None:
    """Names, times and Glue locations survive the page walk; no descriptor gives None."""
    glue = _Client(
        [
            {
                "TableList": [
                    {"Name": "a", "CreateTime": _NOW, "StorageDescriptor": {"Location": "l"}}
                ]
            },
            {"TableList": [{"Name": "b", "CreateTime": _NOW}]},
        ]
    )
    listed = cleanup.list_glue_tables(glue, "db")
    assert [(t.name, t.location) for t in listed] == [("a", "l"), ("b", None)]
    s3t = _Client(
        [
            {"tables": [{"name": "a", "createdAt": _NOW}]},
            {"tables": [{"name": "b", "createdAt": _NOW}]},
        ]
    )
    assert [t.name for t in cleanup.list_s3tables(s3t, "arn", "ns")] == ["a", "b"]


class _Ordered(_Client):
    """A client stub that appends every delete to a shared order list."""

    def __init__(self, order: list[str], pages: list[dict[str, Any]] | None = None) -> None:
        """Share the order list with the other stub."""
        super().__init__(pages)
        self.order = order

    def batch_delete_table(self, **kwargs: Any) -> dict[str, Any]:
        """Record a Glue batch delete in the shared order."""
        self.order.append("tables")
        return super().batch_delete_table(**kwargs)

    def delete_objects(self, **kwargs: Any) -> dict[str, Any]:
        """Record an S3 batch delete in the shared order."""
        self.order.append("objects")
        return super().delete_objects(**kwargs)


_LISTING = [{"Contents": [{"Key": "testing_repark_acceptance/testing_r4a1_acc_a/f"}]}]


def test_a_dry_run_issues_no_delete_call(capsys: pytest.CaptureFixture[str]) -> None:
    """Without the execute switch the Glue and S3 Tables paths only report counts."""
    tables = [_table("testing_r4a1_acc_a", location=f"{_SCRATCH}/testing_r4a1_acc_a")]
    glue, s3, s3t = _Client(), _Client(_LISTING), _Client()
    cleanup.clean_glue(glue, s3, _WAREHOUSE, tables, execute=False)
    cleanup.clean_s3tables(s3t, "arn", tables, execute=False)
    assert _deleted(glue, "batch_delete_table") == []
    assert _deleted(s3t, "delete_table") == []
    assert _deleted(s3, "delete_objects") == []
    assert "glue: 1 tables, 1 objects selected" in capsys.readouterr().out


def test_an_executed_glue_cleanup_deletes_the_tables_then_the_objects() -> None:
    """The order is the table entries first, then the objects below each table's location."""
    tables = [_table("testing_r4a1_acc_a", location=f"{_SCRATCH}/testing_r4a1_acc_a")]
    order: list[str] = []
    glue, s3 = _Ordered(order), _Ordered(order, _LISTING)
    cleanup.clean_glue(glue, s3, _WAREHOUSE, tables, execute=True)
    assert order == ["tables", "objects"]


def test_the_command_line_needs_exactly_one_mode() -> None:
    """Neither mode, or both modes, is a usage error."""
    parser = cleanup.build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args([])
    with pytest.raises(SystemExit):
        parser.parse_args(["--run-prefix", "testing_r1a1_acc_", "--older-than-hours", "24"])
    parsed = parser.parse_args(["--older-than-hours", "24", "--execute"])
    assert parsed.execute is True and parsed.run_prefix is None
    assert parser.parse_args(["--run-prefix", "testing_r1a1_acc_"]).execute is False


def test_main_refuses_a_bad_prefix_before_any_client_or_environment_read(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A malformed prefix exits 2 before boto3 is imported or the warehouse is read."""
    monkeypatch.delenv("REPARK_ACCEPT_WAREHOUSE", raising=False)
    monkeypatch.setitem(sys.modules, "boto3", None)
    assert cleanup.main(["--run-prefix", "testing_"]) == 2
    assert "testing_r<digits>a<digits>_<acc" in capsys.readouterr().err


def test_a_run_and_leg_prefix_selects_only_its_own_leg_of_its_own_run() -> None:
    """Leg acc of run 12 takes neither leg u or x of run 12 nor the same leg of run 123."""
    tables = [
        _table("testing_r12a1_acc_a"),
        _table("testing_r12a1_u_a"),
        _table("testing_r12a1_x_a"),
        _table("testing_r123a1_acc_a"),
        _table("testing_r12a1_acc"),
        _table("testing_r12a1_accounts"),
    ]
    chosen = cleanup.select_by_prefix(tables, "testing_r12a1_acc_")
    assert [table.name for table in chosen] == ["testing_r12a1_acc_a"]


def test_the_age_filter_matches_any_leg_and_groups_by_the_full_run_and_leg_prefix() -> None:
    """Old leg u goes while the fresh leg acc of the same run stays; a bare name groups alone."""
    tables = [
        _table("testing_r5a1_u_a", age_hours=30),
        _table("testing_r5a1_u_b", age_hours=29),
        _table("testing_r5a1_acc_a", age_hours=2),
        _table("testing_r6a1_x_a", age_hours=50),
        _table("testing_r7a1_orphan", age_hours=60),
        _table("testing_r8a1_acc_a", age_hours=1),
    ]
    chosen = cleanup.select_older_than(tables, 24, _NOW)
    assert [table.name for table in chosen] == [
        "testing_r5a1_u_a",
        "testing_r5a1_u_b",
        "testing_r6a1_x_a",
        "testing_r7a1_orphan",
    ]


@pytest.mark.parametrize(
    ("prefix", "stem"),
    [
        ("testing_r12a1_acc_", "u12s3path_r12a1_acc_"),
        ("testing_r40079497082a1_u_", "u12s3path_r40079497082a1_u_"),
        ("testing_r0a1_x_", "u12s3path_r0a1_x_"),
    ],
)
def test_the_object_stem_follows_the_run_and_leg_prefix(prefix: str, stem: str) -> None:
    """The path-write stem is derived from the same validated prefix."""
    assert cleanup.path_object_stem(prefix) == stem


def test_the_object_stem_refuses_an_unvalidated_prefix() -> None:
    """A prefix without a leg yields no stem."""
    with pytest.raises(ValueError, match="testing_r<digits>a<digits>_<acc"):
        cleanup.path_object_stem("testing_r12a1_")


def test_path_objects_are_listed_by_the_leg_stem_below_the_scratch_prefix() -> None:
    """The listing prefix is the warehouse scratch prefix plus the leg stem; strays are dropped."""
    base = "testing_repark_acceptance/u12s3path_r12a1_acc_"
    s3 = _Client(
        [
            {"Contents": [{"Key": f"{base}aa/parquet/part-0"}, {"Key": f"{base}bb/x"}]},
            {"Contents": [{"Key": "testing_repark_acceptance/u12s3path_r12a1_acc"}]},
        ]
    )
    keys = cleanup.path_object_keys(s3, _WAREHOUSE, "testing_r12a1_acc_")
    assert keys == [
        ("example-warehouse", f"{base}aa/parquet/part-0"),
        ("example-warehouse", f"{base}bb/x"),
    ]
    assert _deleted(s3, "paginate") == [{"Bucket": "example-warehouse", "Prefix": base}]


@pytest.mark.parametrize("warehouse", ["", "example-warehouse/", "gs://example-warehouse/"])
def test_path_objects_need_an_s3_warehouse(warehouse: str) -> None:
    """A warehouse that is not an s3 location lists nothing and calls nothing."""
    s3 = _Client([{"Contents": [{"Key": "k"}]}])
    assert cleanup.path_object_keys(s3, warehouse, "testing_r12a1_acc_") == []
    assert s3.calls == []


def test_a_dry_run_lists_path_objects_but_deletes_none(capsys: pytest.CaptureFixture[str]) -> None:
    """Without the execute switch only the count is reported."""
    key = "testing_repark_acceptance/u12s3path_r4a1_u_aa/f"
    s3 = _Client([{"Contents": [{"Key": key}]}])
    cleanup.clean_path_objects(s3, _WAREHOUSE, "testing_r4a1_u_", execute=False)
    assert _deleted(s3, "delete_objects") == []
    assert "s3 path objects: 1 selected" in capsys.readouterr().out


def test_an_executed_cleanup_deletes_the_path_objects_in_batches() -> None:
    """2500 path objects go in three batches."""
    page = {
        "Contents": [
            {"Key": f"testing_repark_acceptance/u12s3path_r4a1_u_a/{n}"} for n in range(2500)
        ]
    }
    s3 = _Client([page])
    cleanup.clean_path_objects(s3, _WAREHOUSE, "testing_r4a1_u_", execute=True)
    sizes = [len(call["Delete"]["Objects"]) for call in _deleted(s3, "delete_objects")]
    assert sizes == [1000, 1000, 500]


@pytest.mark.parametrize(
    "warehouse",
    [
        "",
        "gs://bucket/",
        "bucket/",
        "s3://example-warehouse/",
        "s3://example-warehouse",
        "s3://example-warehouse/sub/dir/",
        "s3://example-warehouse-2/",
        "s3a://real-bucket/wh/",
        "s3n://real-bucket/wh/",
    ],
)
def test_main_refuses_an_unset_or_placeholder_warehouse_before_boto3(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], warehouse: str
) -> None:
    """The placeholder bucket is squattable, so no client is built against it."""
    monkeypatch.setenv("REPARK_ACCEPT_WAREHOUSE", warehouse)
    monkeypatch.setitem(sys.modules, "boto3", None)
    assert cleanup.main(["--older-than-hours", "24", "--execute"]) == 2
    assert "REPARK_ACCEPT_WAREHOUSE" in capsys.readouterr().err


def test_the_stand_in_assumptions_leg_prefix_is_accepted_and_selects_only_its_own_tables() -> None:
    prefix = "testing_r43100789993a1_si_"
    assert cleanup.validate_run_prefix(prefix) == prefix
    tables = [_table(f"{prefix}names_control"), _table("testing_r43100789993a1_sa_glue_t")]
    chosen = cleanup.select_by_prefix(tables, prefix)
    assert [table.name for table in chosen] == [f"{prefix}names_control"]


@pytest.mark.parametrize("lead", ["_", "0", "7", "9"])
def test_one_leading_underscore_or_digit_before_an_si_prefix_carries_that_prefix(
    lead: str,
) -> None:
    prefix = "testing_r12a1_si_"
    name = f"{lead}{prefix}names_lead"
    assert cleanup.run_prefix_of(name) == prefix
    cleanup.assert_deletable(name)
    assert [table.name for table in cleanup.select_by_prefix([_table(name)], prefix)] == [name]
    assert [t.name for t in cleanup.select_older_than([_table(name, 30)], 24, _NOW)] == [name]


@pytest.mark.parametrize(
    "name",
    [
        "_testing_r12a1_acc_names_lead",
        "7testing_r12a1_sa_names_lead",
        "_testing_r12a1_names_lead",
        "__testing_r12a1_si_names_lead",
        "07testing_r12a1_si_names_lead",
        "xtesting_r12a1_si_names_lead",
        "-testing_r12a1_si_names_lead",
        "_testing_r12a1_si",
        "_Testing_r12a1_si_names_lead",
    ],
)
def test_no_other_lead_or_leg_carries_a_run_prefix(name: str) -> None:
    assert cleanup.run_prefix_of(name) is None
    assert cleanup.select_by_prefix([_table(name)], "testing_r12a1_si_") == []
    assert cleanup.select_older_than([_table(name, 999)], 24, _NOW) == []
    with pytest.raises(ValueError, match="not a testing_r<digits>a<digits>_"):
        cleanup.assert_deletable(name)


def test_a_glue_entry_in_the_directory_it_was_created_with_before_the_fold_is_its_own() -> None:
    name = "testing_r9a1_si_capitals_mixed"
    table = _table(name, location=f"{_SCRATCH}/testing_r9a1_si_capitals_Mixed")
    glue = _Client()
    key = "testing_repark_acceptance/testing_r9a1_si_capitals_Mixed/metadata/m.json"
    s3 = _Client([{"Contents": [{"Key": key}]}])
    assert cleanup.clean_glue(glue, s3, _WAREHOUSE, [table], execute=True) == 0
    assert _deleted(glue, "batch_delete_table")[0]["TablesToDelete"] == [name]
    assert len(_deleted(s3, "delete_objects")) == 1
    assert cleanup.folded_own_directory("testing_r9a1_si_capitals_Mixed", name)
    assert not cleanup.folded_own_directory("Testing_r9a1_si_capitals_mixed", name)
    assert not cleanup.folded_own_directory("testing_r9a1_si_capitals_Other", name)
    assert not cleanup.folded_own_directory("Testing_legacy", "testing_legacy")
    assert not cleanup.folded_own_directory(None, name)
