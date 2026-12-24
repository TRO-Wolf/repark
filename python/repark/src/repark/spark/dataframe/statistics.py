"""DataFrame statistics bodies behind the public stat wrappers."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any

from repark.errors import AnalysisException, UnsupportedOperationException
from repark.spark._idents import quote_ident as _quote_ident_sql

if TYPE_CHECKING:
    from repark.spark.dataframe.core import DataFrame

_INT_MAX = 2147483647


def _describe(frame: DataFrame, *cols: str) -> DataFrame:
    """Basic stats (count/mean/stddev/min/max) as a DataFrame (PySpark ``describe``)."""
    return frame.summary("count", "mean", "stddev", "min", "max", _columns=cols or None)


def _summary(
    frame: DataFrame, *statistics: str, _columns: tuple[str, ...] | None = None
) -> DataFrame:
    """Summary statistics as a DataFrame (PySpark ``DataFrame.summary``).

    Supports count/mean/stddev/min/max. Percentile stats (``25%``/``50%``/``75%``) raise
    loud unsupported (engine gap — disclosed).
    """
    frame._ensure_alive()
    if not statistics:
        raise UnsupportedOperationException(
            "DataFrame.summary() without statistics is not Spark-shaped "
            "(engine lacks percentile rows); call summary('count','mean','stddev','min','max') "
            "or describe()"
        )
    stats = list(statistics)
    supported = {"count", "mean", "stddev", "min", "max"}
    bad = [item for item in stats if item not in supported]
    if bad:
        raise UnsupportedOperationException(
            f"summary statistics not supported yet: {bad} "
            f"(supported: {sorted(supported)}; percentiles are an engine gap)"
        )
    from repark import _native
    from repark.errors import PySparkValueError
    from repark.spark.types import (
        ByteType,
        DecimalType,
        DoubleType,
        FloatType,
        IntegerType,
        LongType,
        ShortType,
        StringType,
    )

    plan = frame._plan()
    target_pairs: list[tuple[str, str]]
    if _columns:
        if frame._display_names is not None and frame._engine_names is not None:
            target_pairs = _display_target_pairs(frame, plan, list(_columns), _case_sensitive(plan))
        else:
            target_pairs = _native.resolve_frame_names(plan, list(_columns))
    elif frame._display_names is not None and frame._engine_names is not None:
        from repark.spark.filter_quote import _refuse_ambiguous_free_names

        _refuse_ambiguous_free_names(frame, names=list(frame._display_names))
        target_pairs = list(zip(frame._display_names, frame._engine_names, strict=True))
    else:
        target_pairs = [(name, name) for name in frame.columns]
    numeric_types = (
        ByteType,
        ShortType,
        IntegerType,
        LongType,
        FloatType,
        DoubleType,
        DecimalType,
    )
    describable_types = (*numeric_types, StringType)
    fields = frame.schema.fields
    engine_order = (
        list(frame._engine_names)
        if frame._engine_names is not None
        else [field.name for field in fields]
    )
    kind_by_engine = dict(zip(engine_order, (field.dataType for field in fields), strict=True))
    if _columns:
        refused = [
            display
            for display, engine in target_pairs
            if not isinstance(kind_by_engine.get(engine), describable_types)
        ]
        if refused:
            raise PySparkValueError(
                f"describe/summary columns must be numeric or string; refused: {refused}"
            )
    else:
        target_pairs = [
            pair
            for pair in target_pairs
            if isinstance(kind_by_engine.get(pair[1]), describable_types)
        ]
    if not target_pairs:
        raise AnalysisException("summary/describe on a zero-column frame is undefined")
    from repark.spark import functions as spark_functions
    from repark.spark.column import Column

    stat_functions = {
        "count": spark_functions.count,
        "mean": spark_functions.avg,
        "stddev": spark_functions.stddev,
        "min": spark_functions.min,
        "max": spark_functions.max,
    }
    needed = list(dict.fromkeys(stats))
    cell_position: dict[tuple[int, str], int] = {}
    chunk_plans: list[Any] = []
    position = 0
    for chunk_start in range(0, len(target_pairs), 50):
        chunk_exprs: list[Any] = []
        for column_index in range(chunk_start, min(chunk_start + 50, len(target_pairs))):
            _display, engine = target_pairs[column_index]
            quoted_engine = _quote_ident_sql(engine)
            data_type = kind_by_engine.get(engine)
            base_column = Column(
                _native.PyColumn.column(quoted_engine),
                spark_display=engine,
                projection_name=engine,
                stable_name=True,
                sql_expr=quoted_engine,
            )
            for stat in needed:
                operand = (
                    base_column.try_cast("double")
                    if stat in ("mean", "stddev") and not isinstance(data_type, numeric_types)
                    else base_column
                )
                aggregated = stat_functions[stat](operand)._inner
                chunk_exprs.append(aggregated.alias(f"__repark_stat_{position}"))
                cell_position[(column_index, stat)] = position
                position += 1
        chunk_plans.append(plan.aggregate([], chunk_exprs))
    joined = chunk_plans[0]
    for extra in chunk_plans[1:]:
        joined = joined.join_on_condition(extra, _native.PyColumn.literal(True), "inner")
    field_names = ["summary"] + [f"f{index}" for index in range(len(target_pairs))]
    cell_order = [
        cell_position[(column_index, stat)]
        for stat in stats
        for column_index in range(len(target_pairs))
    ]
    stacked = _native.stack_dataframe(joined, len(stats), 0, field_names, list(stats), cell_order)
    child = frame._spawn(stacked)
    child._display_names = ["summary"] + [display for display, _engine in target_pairs]
    child._engine_names = field_names
    return child


def _case_sensitive(plan: Any) -> bool:
    """Read the live spark.sql.caseSensitive flag behind a native plan."""
    from repark import _native

    return bool(_native.frame_case_sensitive(plan))


def _display_target_pairs(
    frame: DataFrame, plan: Any, columns: list[str], exact: bool
) -> list[tuple[str, str]]:
    """Resolve explicit describe columns against display names (VC-4).

    Frames whose display names differ from engine names (transpose output,
    duplicate-display selects, condition joins) match each written name against
    the display list ignoring case: one hit binds its engine field, several hits
    refuse ambiguous like Spark, and no hit falls back to engine resolution so a
    genuinely missing column keeps the unresolved-column refusal. Under
    case-sensitive sessions the display match is exact (RC-4).
    """
    from repark import _native

    displays = list(frame._display_names or [])
    engines = list(frame._engine_names or [])
    pairs: list[tuple[str, str]] = []
    for written in columns:
        folded = written.casefold()
        if exact:
            hits: list[int] = [
                index for index, display in enumerate(displays) if display == written
            ]
        else:
            hits = [index for index, display in enumerate(displays) if display.casefold() == folded]
        if len(hits) > 1:
            candidates = ", ".join(f"`{displays[index]}`" for index in hits)
            raise AnalysisException(
                f"[AMBIGUOUS_REFERENCE] Reference `{written}` is ambiguous, "
                f"could be: [{candidates}]."
            )
        if hits:
            pairs.append((displays[hits[0]], engines[hits[0]]))
        else:
            pairs.extend(_native.resolve_frame_names(plan, [written]))
    return pairs


def _approx_quantile(
    frame: DataFrame,
    col: str | list[str] | tuple[str, ...],
    probabilities: list[float] | tuple[float, ...],
    relativeError: float,  # noqa: N803
) -> list[float] | list[list[float]]:
    """Approximate quantiles of numeric columns (PySpark ``DataFrame.approxQuantile``)."""
    from repark.errors import PySparkTypeError, PySparkValueError
    from repark.spark import functions as spark_functions

    if isinstance(relativeError, bool) or not isinstance(relativeError, (int, float)):
        raise PySparkTypeError(
            errorClass="NOT_FLOAT_OR_INT",
            messageParameters={
                "arg_name": "relativeError",
                "arg_type": type(relativeError).__name__,
            },
        )
    relative_error_value = float(relativeError)
    if relative_error_value != relative_error_value or relative_error_value < 0.0:
        raise PySparkValueError(
            errorClass="NEGATIVE_VALUE",
            messageParameters={
                "arg_name": "relativeError",
                "arg_value": str(relativeError),
            },
        )
    if not isinstance(col, (str, list, tuple)):
        raise PySparkTypeError(
            errorClass="NOT_LIST_OR_STR_OR_TUPLE",
            messageParameters={"arg_name": "col", "arg_type": type(col).__name__},
        )
    single = isinstance(col, str)
    columns: list[str] = [col] if single else list(col)
    for name in columns:
        if not isinstance(name, str):
            raise PySparkTypeError(
                errorClass="DISALLOWED_TYPE_FOR_CONTAINER",
                messageParameters={
                    "arg_name": "col",
                    "arg_type": type(col).__name__,
                    "allowed_types": "str",
                    "item_type": type(name).__name__,
                },
            )
    if not isinstance(probabilities, (list, tuple)):
        raise PySparkTypeError(
            errorClass="NOT_LIST_OR_TUPLE",
            messageParameters={
                "arg_name": "probabilities",
                "arg_type": type(probabilities).__name__,
            },
        )
    probs = list(probabilities)
    for probability in probs:
        if not isinstance(probability, (float, int)) or isinstance(probability, bool):
            raise PySparkTypeError(
                errorClass="NOT_LIST_OF_FLOAT_OR_INT",
                messageParameters={
                    "arg_name": "probabilities",
                    "arg_type": type(probability).__name__,
                },
            )
        probability_value = float(probability)
        if (
            probability_value != probability_value
            or probability_value < 0.0
            or probability_value > 1.0
        ):
            raise PySparkValueError(
                errorClass="VALUE_OUT_OF_BOUND",
                messageParameters={
                    "arg_name": "probabilities",
                    "arg_value": str(probability),
                },
            )

    if not columns or not probs:
        empty: list[list[float]] = [[] for _ in columns]
        return empty[0] if single else empty
    accuracy = (
        _INT_MAX
        if relative_error_value == 0.0
        else min(_INT_MAX, math.ceil(1.0 / relative_error_value))
    )
    fields = frame.select(*columns).schema.fields
    measures = []
    for index, (name, field) in enumerate(zip(columns, fields, strict=True)):
        if not _is_numeric(field.dataType):
            measures.append(spark_functions.percentile_approx(name, probs).alias(f"_q{index}"))
            continue
        value = spark_functions.col(name).cast("double")
        valid = spark_functions.when(~spark_functions.isnan(value), value)
        measures.append(
            spark_functions.percentile_approx(valid, probs, accuracy).alias(f"_q{index}")
        )
    cells = frame.agg(*measures).collect()
    row = list(cells[0]) if cells else [None] * len(columns)
    results: list[list[float]] = []
    for raw in row:
        values = raw if raw is not None else []
        results.append([float("nan") if value is None else float(value) for value in values])
    return results[0] if single else results


def _is_numeric(data_type: Any) -> bool:
    from repark.spark.types import (
        ByteType,
        DecimalType,
        DoubleType,
        FloatType,
        IntegerType,
        LongType,
        ShortType,
    )

    numeric = (ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType, DecimalType)
    return isinstance(data_type, numeric)


def _null_as_zero(name: str) -> Any:
    from repark.spark.functions import col, lit, when

    return when(col(name).isNull(), lit(0.0)).otherwise(col(name).cast("double"))


def _stat_pair(frame: DataFrame, col1: str, col2: str) -> tuple[Any, Any]:
    fields = frame.select(col1, col2).schema.fields
    if all(_is_numeric(field.dataType) for field in fields):
        return _null_as_zero(col1), _null_as_zero(col2)
    return col1, col2


def _corr(frame: DataFrame, col1: str, col2: str, method: str | None = None) -> float:
    """Pearson correlation of two columns (PySpark ``DataFrame.corr`` / ``stat.corr``)."""
    from repark.errors import PySparkTypeError, PySparkValueError
    from repark.spark.functions import corr as f_corr

    if not isinstance(col1, str):
        raise PySparkTypeError(
            errorClass="NOT_STR",
            messageParameters={"arg_name": "col1", "arg_type": type(col1).__name__},
        )
    if not isinstance(col2, str):
        raise PySparkTypeError(
            errorClass="NOT_STR",
            messageParameters={"arg_name": "col2", "arg_type": type(col2).__name__},
        )
    resolved_method = method if method else "pearson"
    if resolved_method != "pearson":
        raise PySparkValueError(
            errorClass="VALUE_NOT_PEARSON",
            messageParameters={"arg_name": "method", "arg_value": str(resolved_method)},
        )
    left, right = _stat_pair(frame, col1, col2)
    rows = frame.agg(f_corr(left, right).alias("_corr")).collect()
    value = rows[0][0] if rows else None
    return float("nan") if value is None else float(value)


def _cov(frame: DataFrame, col1: str, col2: str) -> float:
    """Sample covariance of two columns (PySpark ``DataFrame.cov`` / ``stat.cov``)."""
    from repark.errors import PySparkTypeError
    from repark.spark.functions import covar_samp

    if not isinstance(col1, str):
        raise PySparkTypeError(
            errorClass="NOT_STR",
            messageParameters={"arg_name": "col1", "arg_type": type(col1).__name__},
        )
    if not isinstance(col2, str):
        raise PySparkTypeError(
            errorClass="NOT_STR",
            messageParameters={"arg_name": "col2", "arg_type": type(col2).__name__},
        )
    left, right = _stat_pair(frame, col1, col2)
    rows = frame.agg(covar_samp(left, right).alias("_cov")).collect()
    value = rows[0][0] if rows else None
    return 0.0 if value is None else float(value)


def _crosstab(frame: DataFrame, col1: str, col2: str) -> DataFrame:
    """Pair-wise frequency table (PySpark ``DataFrame.crosstab`` / ``stat.crosstab``).

    First column is named ``{col1}_{col2}``; remaining columns are the distinct
    string forms of ``col2`` values with occurrence counts (missing pairs → 0).
    """
    from repark.errors import PySparkTypeError
    from repark.spark.functions import col, lit, regexp_replace, when

    if not isinstance(col1, str):
        raise PySparkTypeError(
            errorClass="NOT_STR",
            messageParameters={"arg_name": "col1", "arg_type": type(col1).__name__},
        )
    if not isinstance(col2, str):
        raise PySparkTypeError(
            errorClass="NOT_STR",
            messageParameters={"arg_name": "col2", "arg_type": type(col2).__name__},
        )
    left_name = f"{col1}_{col2}"
    left = when(col(col1).isNull(), lit("null")).otherwise(col(col1).cast("string"))
    right = when(col(col2).isNull(), lit("null")).otherwise(
        regexp_replace(col(col2).cast("string"), "`", "")
    )
    staged = frame.select(left.alias(left_name), right.alias(col2))
    pivoted = staged.groupBy(left_name).pivot(col2).count()
    return pivoted.na.fill(0)


def _java_double(value: float) -> str:
    """Render a float the way Java ``Double.toString`` would."""
    number = float(value)
    magnitude = abs(number)
    if number == 0.0 or (1e-3 <= magnitude < 1e7):
        text = repr(number)
        return text if "." in text else f"{text}.0"
    sign = "-" if number < 0 else ""
    mantissa, _, exponent = repr(number).partition("e")
    if exponent:
        mantissa = mantissa.lstrip("-")
        mantissa = mantissa if "." in mantissa else f"{mantissa}.0"
        return f"{sign}{mantissa}E{int(exponent)}"
    fraction = mantissa.split(".", 1)[1]
    zeros = len(fraction) - len(fraction.lstrip("0"))
    digits = mantissa.lstrip("-").replace(".", "").lstrip("0") or "0"
    if magnitude < 1.0:
        exponent_value = -(zeros + 1)
    else:
        exponent_value = len(mantissa.lstrip("-").split(".", 1)[0]) - 1
    tail = digits[1:] or "0"
    return f"{sign}{digits[0]}.{tail}E{exponent_value}"


def freqItems(  # noqa: N802
    frame: DataFrame, cols: list[str] | tuple[str, ...], support: float | None = None
) -> DataFrame:
    """Frequent items per column (PySpark ``DataFrame.freqItems``). pins: df-rust-3/C-001."""
    return _freq_items(frame, cols, support)


def _freq_items(
    frame: DataFrame,
    cols: list[str] | tuple[str, ...],
    support: float | None = None,
) -> DataFrame:
    """Frequent items per column (PySpark ``DataFrame.freqItems``). pins: df-rust-3/C-001."""
    from repark.errors import IllegalArgumentException, PySparkTypeError
    from repark.spark.dataframe.surface_a import _raise_unresolved_column

    frame._ensure_alive()
    if not isinstance(cols, (list, tuple)):
        raise PySparkTypeError(
            message="[NOT_LIST_OR_TUPLE] Argument `cols` should be a list or tuple, "
            f"got {type(cols).__name__}.",
            errorClass="NOT_LIST_OR_TUPLE",
            messageParameters={"arg_name": "cols", "arg_type": type(cols).__name__},
        )
    names = list(cols)
    for name in names:
        if not isinstance(name, str):
            raise PySparkTypeError(
                message=f"[NOT_ITERABLE] {type(name).__name__} is not iterable.",
                errorClass="NOT_ITERABLE",
                messageParameters={"objectName": type(name).__name__},
            )
    if support is None:
        support = 0.01
    if isinstance(support, bool) or not isinstance(support, (int, float)):
        raise PySparkTypeError(
            message="[NOT_FLOAT] Argument `support` should be a float, "
            f"got {type(support).__name__}.",
            errorClass="NOT_FLOAT",
            messageParameters={"arg_name": "support", "arg_type": type(support).__name__},
        )
    support_value = float(support)
    if not (1e-4 <= support_value <= 1.0):
        raise IllegalArgumentException(
            "requirement failed: Support must be in [1e-4, 1], "
            f"but got {_java_double(support_value)}."
        )
    if not names:
        return frame.select()
    available = frame.columns
    available_set = set(available)
    folded_first: dict[str, str] = {}
    for candidate in available:
        folded_first.setdefault(candidate.casefold(), candidate)
    by_display: dict[str, list[str]] = {}
    if frame._display_names is not None and frame._engine_names is not None:
        for display_name, engine_name in zip(
            frame._display_names, frame._engine_names, strict=True
        ):
            by_display.setdefault(display_name, []).append(engine_name)
    engines: list[str] = []
    for name in names:
        target = name
        if name not in available_set:
            hit = folded_first.get(name.casefold())
            if hit is None:
                _raise_unresolved_column(name, sorted(available))
            target = hit
        matches = by_display.get(target, [])
        engines.append(matches[0] if len(matches) == 1 else frame._engine_field_for_display(target))
    from repark import _native

    native = _native.freq_items(frame._plan(), engines, int(1.0 / support_value))
    child = frame._spawn(native)
    child._engine_names = [f"__repark_freq_items_{index}" for index in range(len(engines))]
    child._display_names = [f"{name}_freqItems" for name in names]
    return child
