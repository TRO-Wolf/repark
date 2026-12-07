from __future__ import annotations

import threading

import pytest
from cleanup_fake import (
    BASE,
    OBJECT_SIZE,
    TABLE_BUCKET_ARN,
    THROTTLED,
    WAREHOUSE,
    AwsError,
    FakeAws,
)
from cleanup_stubs import cleanup

RUN = "testing_r77a1_fm_"
STEM = "u12s3path_r77a1_fm_"
OTHER_PREFIXES = (
    "testing_r770a1_fm_",
    "testing_r77a2_fm_",
    "testing_r77a1_cf_",
    "testing_r7a1_fm_",
)
KEPT_NAMES = ("ice_read_perf_bench", "testing_legacy", "xtesting_r77a1_fm_a")
AGE = ("--older-than-hours", "24", "--execute")
AGE_DELETE = (*AGE, "--orphans", "delete")


@pytest.fixture(autouse=True)
def pauses(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    waited: list[float] = []
    monkeypatch.setattr(cleanup, "pause", waited.append)
    monkeypatch.setenv("REPARK_ACCEPT_WAREHOUSE", WAREHOUSE)
    monkeypatch.setenv("TABLE_BUCKET_ARN", TABLE_BUCKET_ARN)
    return waited


def _world(hours: float = 1.0) -> FakeAws:
    fake = FakeAws()
    fake.table(f"{RUN}spark_sql_delete_v2_cow_p01_t", hours)
    fake.table(f"{RUN}shared_j4b_v2_cow_t", hours)
    fake.files(f"{RUN}spark_sql_insert_v2_cow_p01_t2", hours)
    fake.files(f"{RUN}float_k1_group_by_double_u", hours)
    fake.files(f"{STEM}abc", hours)
    for prefix in OTHER_PREFIXES:
        fake.table(f"{prefix}spark_sql_delete_v2_cow_p01_t", hours)
        fake.files(f"{prefix}dropped_t2", hours)
        fake.s3tables[f"{prefix}s3t"] = fake.ago(hours)
    for name in KEPT_NAMES:
        fake.table(name, hours)
        fake.s3tables[name] = fake.ago(hours)
    fake.files("u12s3path_r770a1_fm_abc", hours)
    for index in range(40):
        fake.s3tables[f"{RUN}s3t_{index:02d}"] = fake.ago(hours)
    return fake


def _run(fake: FakeAws, *extra: str) -> int:
    return cleanup.main(["--run-prefix", RUN, *extra], fake.factory)


def _untouched(fake: FakeAws, before: FakeAws) -> None:
    for prefix in (*OTHER_PREFIXES, *KEPT_NAMES, "u12s3path_r770a1_fm_"):
        assert fake.keys_under(prefix) == before.keys_under(prefix), prefix
        assert sorted(n for n in fake.glue if n.startswith(prefix)) == sorted(
            n for n in before.glue if n.startswith(prefix)
        ), prefix
        assert sorted(n for n in fake.s3tables if n.startswith(prefix)) == sorted(
            n for n in before.s3tables if n.startswith(prefix)
        ), prefix


def test_objects_left_after_a_catalog_drop_are_found_by_the_one_prefix_listing() -> None:
    fake = _world()
    assert fake.keys_under(f"{RUN}spark_sql_insert_v2_cow_p01_t2")
    assert _run(fake, "--execute") == 0
    assert fake.keys_under(RUN) == []
    assert fake.keys_under(STEM) == []
    assert not [name for name in (*fake.glue, *fake.s3tables) if name.startswith(RUN)]
    assert fake.listings() == [f"{BASE}{RUN}", f"{BASE}{STEM}"]


def test_a_table_or_object_of_another_run_is_never_touched() -> None:
    fake, before = _world(), _world()
    assert _run(fake, "--execute") == 0
    _untouched(fake, before)
    for _, item in fake.log:
        assert item.startswith((RUN, f"{BASE}{RUN}", f"{BASE}{STEM}")), item


def test_the_entries_go_before_any_object_and_a_dry_run_deletes_nothing(
    capsys: pytest.CaptureFixture[str],
) -> None:
    dry = _world()
    assert _run(dry) == 0
    assert dry.log == []
    assert "glue: 2 tables, 8 objects selected" in capsys.readouterr().out
    fake = _world()
    assert _run(fake, "--execute") == 0
    services = [service for service, _ in fake.log]
    assert services.index("s3") > max(i for i, s in enumerate(services) if s == "glue")


def test_a_throttled_call_is_retried_until_it_succeeds(pauses: list[float]) -> None:
    fake = _world()
    for operation in ("get_tables", "list_objects_v2", "list_tables"):
        fake.fail(operation, 1)
    for operation in ("batch_delete_table", "delete_objects", "delete_table"):
        fake.fail(operation, 2, "SlowDown" if operation == "delete_objects" else THROTTLED)
    assert _run(fake, "--execute") == 0
    assert fake.keys_under(RUN) == []
    assert not [name for name in (*fake.glue, *fake.s3tables) if name.startswith(RUN)]
    assert len(pauses) == 9 and set(pauses) <= {0.5, 1.0}, pauses


def test_a_throttled_entry_inside_a_batch_is_sent_again(pauses: list[float]) -> None:
    fake = _world()
    fake.fail_item("batch_delete_table", f"{RUN}shared_j4b_v2_cow_t", 1)
    key = fake.keys_under(f"{RUN}spark_sql_insert_v2_cow_p01_t2")[0]
    fake.fail_item("delete_objects", key, 2, "SlowDown")
    assert _run(fake, "--execute") == 0
    assert fake.keys_under(RUN) == []
    assert pauses == [0.5, 0.5, 1.0]


def test_a_failure_exits_one_and_names_what_is_left(capsys: pytest.CaptureFixture[str]) -> None:
    fake = _world()
    table = f"{RUN}spark_sql_delete_v2_cow_p01_t"
    orphan = fake.keys_under(f"{RUN}float_k1_group_by_double_u")[0]
    fake.denied |= {table, orphan, f"{RUN}s3t_07"}
    assert _run(fake, "--execute") == 1
    err = capsys.readouterr().err
    for left in (table, orphan, f"{RUN}s3t_07"):
        assert left in err, left
    assert "deletes failed" in err
    assert fake.keys_under(table) and table in fake.glue
    assert fake.keys_under(RUN) == sorted([*fake.keys_under(table), orphan])
    assert [name for name in fake.s3tables if name.startswith(RUN)] == [f"{RUN}s3t_07"]


def test_throttling_past_the_last_attempt_is_a_named_failure(
    capsys: pytest.CaptureFixture[str], pauses: list[float]
) -> None:
    fake = _world()
    fake.fail_item("delete_table", f"{RUN}s3t_03", cleanup.RETRY_ATTEMPTS)
    assert _run(fake, "--execute") == 1
    assert f"{RUN}s3t_03" in capsys.readouterr().err
    assert len(pauses) == cleanup.RETRY_ATTEMPTS - 1


def test_an_anomalous_entry_keeps_its_own_and_its_location_directories() -> None:
    fake = _world()
    odd = f"{RUN}odd_t"
    fake.table(odd)
    fake.glue[odd] = (
        fake.ago(1),
        f"{WAREHOUSE}testing_repark_acceptance/{RUN}float_k1_group_by_double_u",
    )
    kept = fake.keys_under(odd) + fake.keys_under(f"{RUN}float_k1_group_by_double_u")
    assert _run(fake, "--execute") == 1
    assert odd in fake.glue
    assert fake.keys_under(RUN) == sorted(kept)


def test_a_twin_goes_with_one_object_delete_and_a_failed_twin_keeps_the_original_files() -> None:
    fake = _world()
    original = f"{RUN}v3_t"
    fake.table(original)
    fake.glue[f"{original}_adopted"] = (fake.ago(1), fake.glue[original][1])
    assert _run(fake, "--execute") == 0
    assert fake.keys_under(RUN) == []
    assert (
        sorted(item for service, item in fake.log if service == "s3").count(
            f"{BASE}{original}/data/f0.parquet"
        )
        == 1
    )
    failing = _world()
    failing.table(original)
    failing.glue[f"{original}_adopted"] = (failing.ago(1), failing.glue[original][1])
    failing.denied.add(f"{original}_adopted")
    assert _run(failing, "--execute") == 1
    assert original not in failing.glue
    assert failing.keys_under(RUN) == failing.keys_under(original)


def test_the_s3_tables_deletes_run_in_parallel() -> None:
    fake = _world()
    fake.barrier = threading.Barrier(4, timeout=10)
    assert _run(fake, "--execute") == 0
    assert not [name for name in fake.s3tables if name.startswith(RUN)]
    pair = [cleanup.ScratchTable(f"{RUN}s3t_0{n}", fake.now, None) for n in (0, 1)]
    for workers, failed in ((1, [table.name for table in pair]), (2, [])):
        probe = _world()
        probe.barrier = threading.Barrier(2, timeout=0.2)
        client = probe.factory("s3tables")
        names = cleanup.delete_s3tables(
            client, TABLE_BUCKET_ARN, cleanup.SCRATCH_NAMESPACE, pair, workers
        )
        assert names == failed, workers


def test_the_age_mode_removes_only_unclaimed_objects_of_wholly_old_prefixes() -> None:
    fake = FakeAws()
    fake.files("testing_r1a1_fm_dropped_t2", 48)
    fake.files("testing_r2a1_fm_dropped_t2", 2)
    fake.files("testing_r3a1_fm_dropped_t2", 48)
    fake.table("testing_r3a1_fm_live_t", 2)
    fake.files("testing_r4a1_fm_dropped_t2", 48)
    fake.files("testing_r4a1_fm_fresh_t3", 2)
    fake.files("testing_r5a1_fm_unstamped", None)
    fake.files("u12s3path_r1a1_fm_abc", 48)
    for name in KEPT_NAMES:
        fake.table(name, 48)
    fake.table("testing_r6a1_fm_odd_t", 48)
    fake.glue["testing_r6a1_fm_odd_t"] = (
        fake.ago(48),
        f"{WAREHOUSE}testing_repark_acceptance/testing_r9a1_fm_claimed",
    )
    fake.files("testing_r9a1_fm_claimed", 48)
    before = sorted(fake.objects)
    assert cleanup.main([*AGE_DELETE], fake.factory) == 1
    gone = sorted(set(before) - set(fake.objects))
    assert gone == fake_keys(before, "testing_r1a1_fm_dropped_t2")
    assert "testing_r6a1_fm_odd_t" in fake.glue
    assert f"{BASE}u12s3path_r1a1_fm_abc/metadata/m0.json" in fake.objects


def fake_keys(keys: list[str], top: str) -> list[str]:
    return [key for key in keys if key.startswith(f"{BASE}{top}/")]


def test_a_catalog_drop_takes_only_names_of_its_own_prefix() -> None:
    fake = _world()
    glue = fake.factory("glue")
    names = [f"{RUN}spark_sql_delete_v2_cow_p01_t", f"{RUN}never_created_t3"]
    assert cleanup.drop_run_tables("glue", RUN, names, glue) == []
    assert names[0] not in fake.glue
    assert fake.keys_under(names[0])
    s3t = fake.factory("s3tables")
    gone = [f"{RUN}s3t_00", f"{RUN}never_created_o3"]
    assert cleanup.drop_run_tables("s3tables", RUN, gone, s3t, TABLE_BUCKET_ARN) == []
    assert gone[0] not in fake.s3tables
    calls = len(fake.calls)
    for bad in (f"{OTHER_PREFIXES[0]}x_t", "ice_read_perf_bench", f"x{RUN}t"):
        with pytest.raises(ValueError, match="refusing"):
            cleanup.drop_run_tables("glue", RUN, [names[0], bad], glue)
    with pytest.raises(ValueError, match="glue or s3tables"):
        cleanup.drop_run_tables("hive", RUN, [names[0]], glue)
    assert len(fake.calls) == calls
    fake.denied.add(f"{RUN}shared_j4b_v2_cow_t")
    assert cleanup.drop_run_tables("glue", RUN, [f"{RUN}shared_j4b_v2_cow_t"], glue) == [
        f"{RUN}shared_j4b_v2_cow_t"
    ]


def _orphan_world() -> FakeAws:
    fake = FakeAws()
    fake.files("testing_r1a1_fm_dropped_t2", 48, 3)
    fake.files("testing_r1a1_fm_dropped_o2", 30, 2)
    fake.files("testing_r2a1_u_dropped_t", 50, 1)
    fake.files("testing_r3a1_fm_fresh_t2", 2)
    fake.s3tables["testing_r4a1_u_s3old"] = fake.ago(48)
    fake.table("testing_r4a1_u_old", 48, 1)
    return fake


def test_the_age_mode_sweep_only_reports_unless_told_to_delete(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = _orphan_world()
    before = sorted(fake.objects)
    assert cleanup.main([*AGE], fake.factory) == 0
    out = capsys.readouterr().out
    oldest, newest = fake.ago(48).isoformat(), fake.ago(30).isoformat()
    assert f"testing_r1a1_fm_: 5 objects, {5 * OBJECT_SIZE} bytes, oldest {oldest}" in out
    assert f"newest {newest}" in out
    assert f"testing_r2a1_u_: 1 objects, {OBJECT_SIZE} bytes" in out
    assert "s3 orphan objects: 6 selected in 2 run prefixes" in out
    assert "testing_r3a1_fm_" not in out.split("s3 orphan objects")[1]
    gone = set(before) - set(fake.objects)
    assert gone == {f"{BASE}testing_r4a1_u_old/data/f0.parquet"}
    assert cleanup.main([*AGE, "--orphans", "delete"], fake.factory) == 0
    assert fake.keys_under("testing_r1a1_fm_") == fake.keys_under("testing_r2a1_u_") == []
    assert fake.keys_under("testing_r3a1_fm_")


def test_an_orphan_backlog_over_the_limit_deletes_nothing_and_fails_the_step(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = _orphan_world()
    assert cleanup.main([*AGE_DELETE, "--orphan-limit", "5"], fake.factory) == 1
    err = capsys.readouterr().err
    assert "6 is over the limit of 5" in err and "s3 orphan objects: left 6:" in err
    assert len(fake.keys_under("testing_r1a1_fm_")) == 5
    assert "testing_r4a1_u_s3old" not in fake.s3tables
    assert cleanup.main([*AGE_DELETE, "--orphan-limit", "6"], fake.factory) == 0
    assert fake.keys_under("testing_r1a1_fm_") == []


def test_a_bad_orphan_mode_is_refused_before_any_client() -> None:
    fake = _orphan_world()
    with pytest.raises(SystemExit):
        cleanup.main([*AGE, "--orphans", "purge"], fake.factory)
    assert fake.built == []


def test_a_denied_orphan_listing_still_lets_the_s3_tables_step_run(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = _orphan_world()
    rows = fake.rows

    def deny_the_run_shape_listing(operation: str, kwargs: dict[str, object]) -> list[object]:
        if operation == "list_objects_v2" and str(kwargs["Prefix"]).endswith("/testing_r"):
            raise AwsError("AccessDenied")
        return rows(operation, kwargs)

    monkeypatch.setattr(fake, "rows", deny_the_run_shape_listing)
    assert cleanup.main([*AGE_DELETE], fake.factory) == 1
    err = capsys.readouterr().err
    assert "s3 orphan objects: left all: the step stopped on AccessDenied" in err
    assert "testing_r4a1_u_s3old" not in fake.s3tables
    assert "testing_r4a1_u_old" not in fake.glue
    assert fake.keys_under("testing_r1a1_fm_")


def test_a_zoneless_object_time_counts_as_new_without_an_exception(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = _orphan_world()
    naive = f"{BASE}testing_r2a1_u_dropped_t/metadata/naive.json"
    stamp = fake.ago(48)
    fake.objects[naive] = stamp.replace(tzinfo=None)
    assert cleanup.main([*AGE_DELETE], fake.factory) == 0
    assert "1 without a zoned time counted as new" in capsys.readouterr().out
    assert fake.keys_under("testing_r2a1_u_") == sorted(
        [naive, f"{BASE}testing_r2a1_u_dropped_t/metadata/m0.json"]
    )
    assert fake.keys_under("testing_r1a1_fm_") == []
    assert "testing_r4a1_u_s3old" not in fake.s3tables
    old = cleanup.ScratchTable("testing_r9a1_u_t", stamp.replace(tzinfo=None), None)
    assert cleanup.select_older_than([old], 24, fake.now) == []


def test_a_failed_glue_listing_still_runs_the_other_steps_and_skips_the_sweep(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = _orphan_world()
    fake.fail("get_tables", cleanup.RETRY_ATTEMPTS, "AccessDenied")
    assert cleanup.main([*AGE_DELETE], fake.factory) == 1
    err = capsys.readouterr().err
    assert "glue: left all: the listing stopped on AccessDenied" in err
    assert "s3 orphan objects: left all: skipped" in err
    assert "testing_r4a1_u_s3old" not in fake.s3tables
    assert fake.keys_under("testing_r1a1_fm_")
    run = _world()
    run.fail("get_tables", 1, "AccessDenied")
    assert _run(run, "--execute") == 1
    assert run.keys_under(STEM) == []
    assert run.keys_under(RUN)
    assert not [name for name in run.s3tables if name.startswith(RUN)]


def test_the_age_mode_names_the_entries_and_objects_it_left(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = _orphan_world()
    fake.table("testing_r4a1_u_old2", 48, 1)
    fake.denied |= {"testing_r4a1_u_old", f"{BASE}testing_r4a1_u_old2/data/f0.parquet"}
    assert cleanup.main([*AGE], fake.factory) == 1
    err = capsys.readouterr().err
    assert "glue: left 1: testing_r4a1_u_old" in err
    assert f"s3: left 1: {BASE}testing_r4a1_u_old2/data/f0.parquet" in err


def test_a_run_prefix_cleanup_keeps_objects_another_entry_points_at() -> None:
    fake = _world()
    claimed = f"{RUN}spark_sql_insert_v2_cow_p01_t2"
    fake.glue["precious"] = (fake.ago(1), f"{WAREHOUSE}testing_repark_acceptance/{claimed}/")
    kept = fake.keys_under(claimed)
    assert _run(fake, "--execute") == 0
    assert fake.keys_under(RUN) == kept and kept
    assert "precious" in fake.glue


@pytest.mark.parametrize(
    "warehouse",
    [
        "s3://wh-bucket/wh?x/",
        "s3://wh-bucket/wh#x/",
        "s3://wh-bucket/wh;x/",
        "s3:///wh/",
        "s3://Wh_Bucket/wh/",
        "s3://wh-bucket//wh/",
        "s3://wh-bucket/wh/../",
        "s3://wh-bucket/./wh/",
        "s3://wh-bucket/w h/",
        "s3://user@wh-bucket/wh/",
        "s3://wh-bucket:443/wh/",
    ],
)
def test_a_malformed_warehouse_is_refused_before_any_listing(
    monkeypatch: pytest.MonkeyPatch, warehouse: str, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("REPARK_ACCEPT_WAREHOUSE", warehouse)
    fake = _world()
    assert cleanup.main(["--run-prefix", RUN, "--execute"], fake.factory) == 2
    assert fake.built == [] and fake.calls == []
    assert "REPARK_ACCEPT_WAREHOUSE must be a real s3:// location" in capsys.readouterr().err


@pytest.mark.parametrize(
    "warehouse", ["s3://wh-bucket", "s3://wh-bucket/", WAREHOUSE, "s3://a.b-c/x/y"]
)
def test_a_bucket_root_or_a_plain_prefix_is_accepted(warehouse: str) -> None:
    assert cleanup.warehouse_problem(warehouse) is None
