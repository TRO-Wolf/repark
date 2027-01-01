"""The ``lit`` rendering helpers."""

from __future__ import annotations

import calendar
import datetime
import math
import time

from repark import _native
from repark.spark._idents import sql_string_literal
from repark.spark.column import Column, Scalar

_SPARK_REBASE_MICROS = -2_208_988_800_000_000


def _spark_micros(value: datetime.datetime) -> int:
    if value.tzinfo is None:
        seconds = time.mktime(value.timetuple())
    else:
        seconds = calendar.timegm(value.utctimetuple())
    return int(seconds) * 1_000_000 + value.microsecond


def _lit_datetime(value: datetime.datetime) -> Column:
    from repark.spark.session.timestamp_type import (
        is_built_timestamp_ntz,
        is_default_timestamp_ntz,
    )

    wall = value if value.tzinfo is None else value.astimezone(datetime.UTC).replace(tzinfo=None)
    text = wall.strftime("%Y-%m-%d %H:%M:%S.%f").rstrip("0").rstrip(".")
    micros = _spark_micros(value)
    if value.tzinfo is None and is_built_timestamp_ntz():
        since = wall - datetime.datetime(1970, 1, 1)
        wall_micros = (since.days * 86_400 + since.seconds) * 1_000_000 + since.microseconds
        parts = _native.PyColumnParts.lit_timestamp_ntz(wall_micros, text)
    elif micros < _SPARK_REBASE_MICROS or (value.tzinfo is None and is_default_timestamp_ntz()):
        parts = _native.PyColumnParts.lit_timestamp(text)
    else:
        parts = _native.PyColumnParts.lit_timestamp_micros(micros, text)
    return Column(
        parts[0],
        spark_display=text,
        projection_name=text,
        stable_name=False,
        sql_expr=parts[1],
        is_foldable=True,
    )


def _lit_sql_expr(value: Scalar) -> str:
    """SQL literal fragment for embedding a ``lit`` into generated SQL (MERGE, etc.).

    Non-finite floats must not use bare ``nan`` / ``inf`` tokens — those bind as
    identifiers in free-SQL (select-global-agg, cube/rollup, MERGE) rather than float
    constants. Use CAST string forms DataFusion accepts.
    """
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isnan(value):
            return "CAST('NaN' AS DOUBLE)"
        if value == math.inf:
            return "CAST('Infinity' AS DOUBLE)"
        if value == -math.inf:
            return "CAST('-Infinity' AS DOUBLE)"
        return repr(value)
    if isinstance(value, str):
        return sql_string_literal(value)
    return str(value)


def _lit_spark_display(value: Scalar) -> str:
    """PySpark-style literal fragment for display/agg names (not DataFusion's ``Int64(1)``).

    Live PySpark 4.1.2 renders string literals **without** surrounding quotes in both projection
    names (``df.select(F.lit("s")).columns == ['s']``) and aggregate embeds
    (``first(z)``, ``concat(s, z)``). Integer/float/bool/NULL follow Spark coercion.
    """
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, str):
        return value
    return str(value)
