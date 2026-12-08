from __future__ import annotations

import datetime as dt
from collections.abc import Callable

from repark_parity.recorder.form import Request, line

RECORDER_VERSION = "1"
MACHINE_DEFAULTS = ("spark.sql.session.timeZone",)
PLACE_SETTINGS = ("spark.sql.warehouse.dir", "spark.sql.catalog.ice.warehouse")
PLACE = "<warehouse>"
CATALOG_NAME = "ice"
ICEBERG_SETTINGS = (
    ("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog"),
    ("spark.sql.catalog.ice.type", "hadoop"),
    ("spark.sql.catalog.ice.warehouse", PLACE),
    ("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"),
)


def effective_settings(
    asked: list[tuple[str, str]], default_of: Callable[[str], str | None]
) -> list[tuple[str, str]]:
    """Return the settings in effect that differ from Spark's default, sorted, places masked."""
    final: dict[str, str] = {}
    for key, value in asked:
        final[key] = PLACE if key in PLACE_SETTINGS else value
    kept = []
    for key, value in final.items():
        default = default_of(key)
        if key in MACHINE_DEFAULTS or default is None or value.strip() != default.strip():
            kept.append((key, value))
    return sorted(kept)


def recorded_now() -> str:
    """Return the current time in UTC as the stored form writes it."""
    return dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def provenance_lines(
    request: Request,
    spark_version: str,
    iceberg_version: str | None,
    settings: list[tuple[str, str]],
    recorded: str,
) -> list[str]:
    """Return an answer's head: its id, request digest, provenance and the request's facts."""
    lines = [line("cell", request["id"]), line("request", request["digest"])]
    lines.append(line("spark", spark_version))
    if request["catalog"] is not None:
        if iceberg_version is None:
            raise ValueError(f"cell {request['id']} asks for the catalog and no runtime is pinned")
        lines.append(line("iceberg", iceberg_version))
    lines.append(line("recorder", RECORDER_VERSION))
    lines.append(line("recorded", recorded))
    lines.extend(line("setting", key, value) for key, value in settings)
    if request["catalog"] is not None:
        lines.append(line("catalog", CATALOG_NAME, request["catalog"], "hadoop"))
    return lines
