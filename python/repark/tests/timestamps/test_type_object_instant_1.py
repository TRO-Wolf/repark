from __future__ import annotations

import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from repark import ReparkSession
from repark.spark import functions, types

_UTC = datetime.UTC
_INSTANTS = [
    datetime.datetime(2024, 3, 10, 6, 59, 59, tzinfo=_UTC),
    datetime.datetime(2024, 3, 10, 7, 30, tzinfo=_UTC),
    datetime.datetime(2024, 11, 3, 5, 30, tzinfo=_UTC),
    datetime.datetime(2024, 11, 3, 6, 30, tzinfo=_UTC),
    datetime.datetime(2024, 6, 1, 16, 0, 0, 123456, tzinfo=_UTC),
]


def _session(kind: str, zone: str) -> ReparkSession:
    builder = ReparkSession.builder.appName("type-object-instant-1").config(
        "spark.sql.session.timeZone", zone
    )
    if kind == "blt":
        builder = builder.config("spark.sql.timestampType", "TIMESTAMP_NTZ")
    return builder.getOrCreate()


def _instants(tmp_path: Path) -> str:
    table = pa.table(
        {
            "id": pa.array(range(len(_INSTANTS)), pa.int32()),
            "l": pa.array(_INSTANTS, pa.timestamp("us", tz="UTC")),
        }
    )
    pq.write_table(table, tmp_path / "instants.parquet")
    return str(tmp_path / "instants.parquet")


@pytest.mark.parametrize("zone", ["America/New_York", "America/St_Johns"])
@pytest.mark.parametrize("kind", ["def", "blt"])
def test_a_cast_to_the_timestamp_type_object_keeps_the_instant(
    kind: str, zone: str, tmp_path: Path
) -> None:
    session = _session(kind, zone)
    try:
        frame = session.read.parquet(_instants(tmp_path))
        cast = frame.select(
            "id",
            "l",
            functions.col("l").cast(types.TimestampType()).alias("t"),
            functions.col("l").try_cast(types.TimestampType()).alias("r"),
        )
        assert [name for name, _ in cast.dtypes] == ["id", "l", "t", "r"]
        assert dict(cast.dtypes)["t"] == "timestamp"
        assert dict(cast.dtypes)["r"] == "timestamp"
        rows = cast.select(
            "id",
            (functions.col("t") == functions.col("l")).alias("e"),
            (functions.col("r") == functions.col("l")).alias("q"),
            (functions.unix_timestamp("t") == functions.unix_timestamp("l")).alias("u"),
            (
                functions.coalesce(functions.col("t"), functions.col("l")) == functions.col("l")
            ).alias("c"),
        ).collect()
        assert len(rows) == len(_INSTANTS)
        for row in rows:
            assert (row["e"], row["q"], row["u"], row["c"]) == (True, True, True, True), row
    finally:
        session.stop()
