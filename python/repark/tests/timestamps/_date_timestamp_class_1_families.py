from __future__ import annotations

FAMILIES: tuple[tuple[str, str, str, dict], ...] = (
    (
        "c-naive-ms-ts-setop-all-default",
        "c.ntz_ms.ts.exceptall.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ntz_ms AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-naive-s-ts-setop-all-default",
        "c.ntz_s.ts.exceptall.sql.def.off.Kolkata",
        "zs",
        {"sql": "SELECT CAST(ntz_s AS TIMESTAMP) AS v FROM zs EXCEPT ALL SELECT d AS v FROM zs"},
    ),
    (
        "s-string-ntz-fxlit-string-built",
        "s.r22.ntz.fxlit.blt.on.Kolkata",
        "strs",
        {
            "py": (
                "s.range(1).select(F.expr(\"CAST('2024-01-01t00:00:00' AS "
                "TIMESTAMP_NTZ)\").alias('v'))"
            ),
        },
    ),
    (
        "s-string-ts-fxlit-string-built",
        "s.r22.ts.fxlit.blt.on.Kolkata",
        "strs",
        {
            "py": (
                "s.range(1).select(F.expr(\"CAST('2024-01-01t00:00:00' AS TIMESTAMP)\").alias('v'))"
            ),
        },
    ),
    (
        "w-naive-ms-far-container-default",
        "w.ntz_ms.dfar.array.sql.def.on.Kolkata",
        "z",
        {"sql": "SELECT rid, array(ntz_ms, dfar) AS v FROM z"},
    ),
    (
        "w-naive-ms-far-container-ntz-rt",
        "w.ntz_ms.dfar.array.sql.rt.on.Kolkata",
        "z",
        {"sql": "SELECT rid, array(ntz_ms, dfar) AS v FROM z"},
    ),
    (
        "w-naive-ms-far-union-all-default",
        "w.ntz_ms.dfar.s_unionall.sql.def.on.Kolkata",
        "z",
        {"sql": "SELECT rid, ntz_ms AS v FROM z UNION ALL SELECT rid, dfar AS v FROM z"},
    ),
    (
        "w-naive-ms-far-union-all-ntz-rt",
        "w.ntz_ms.dfar.s_unionall.sql.rt.on.Kolkata",
        "z",
        {"sql": "SELECT rid, ntz_ms AS v FROM z UNION ALL SELECT rid, dfar AS v FROM z"},
    ),
    (
        "w-naive-ms-far-value-default",
        "w.ntz_ms.dfar.coalesce.sql.def.on.Kolkata",
        "z",
        {"sql": "SELECT rid, coalesce(ntz_ms, dfar) AS v FROM z"},
    ),
    (
        "w-naive-ms-far-value-ntz-rt",
        "w.ntz_ms.dfar.coalesce.sql.rt.on.Kolkata",
        "z",
        {"sql": "SELECT rid, coalesce(ntz_ms, dfar) AS v FROM z"},
    ),
    (
        "w-naive-ms-near-container-default",
        "w.ntz_ms.d.map.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT rid, map('k', ntz_ms, 'j', d) AS v FROM z"},
    ),
    (
        "w-naive-ms-near-container-ntz-rt",
        "w.ntz_ms.d.map.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, map('k', ntz_ms, 'j', d) AS v FROM z"},
    ),
    (
        "w-naive-ms-near-predicate-default",
        "w.ntz_ms.d.eq.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT rid, ntz_ms = d AS v FROM z"},
    ),
    (
        "w-naive-ms-near-predicate-ntz-rt",
        "w.ntz_ms.d.eq.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, ntz_ms = d AS v FROM z"},
    ),
    (
        "w-naive-ms-near-setop-all-default",
        "w.ntz_ms.d.s_exceptall.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT ntz_ms AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "w-naive-ms-near-setop-all-ntz-rt",
        "w.ntz_ms.d.s_exceptall.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT ntz_ms AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "w-naive-ms-near-setop-distinct-default",
        "w.ntz_ms.d.s_union.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT ntz_ms AS v FROM z UNION SELECT d AS v FROM z"},
    ),
    (
        "w-naive-ms-near-setop-distinct-ntz-rt",
        "w.ntz_ms.d.s_union.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT ntz_ms AS v FROM z UNION SELECT d AS v FROM z"},
    ),
    (
        "w-naive-ms-near-union-all-default",
        "w.ntz_ms.d.s_unionall.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT rid, ntz_ms AS v FROM z UNION ALL SELECT rid, d AS v FROM z"},
    ),
    (
        "w-naive-ms-near-union-all-ntz-rt",
        "w.ntz_ms.d.s_unionall.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, ntz_ms AS v FROM z UNION ALL SELECT rid, d AS v FROM z"},
    ),
    (
        "w-naive-ms-near-value-default",
        "w.ntz_ms.d.least.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT rid, least(ntz_ms, d) AS v FROM z"},
    ),
    (
        "w-naive-ms-near-value-ntz-rt",
        "w.ntz_ms.d.least.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, least(ntz_ms, d) AS v FROM z"},
    ),
    (
        "w-naive-s-far-container-default",
        "w.ntz_s.dfar.array.sql.def.on.Kolkata",
        "zs",
        {"sql": "SELECT rid, array(ntz_s, dfar) AS v FROM zs"},
    ),
    (
        "w-naive-s-far-container-ntz-rt",
        "w.ntz_s.dfar.array.sql.rt.on.Kolkata",
        "zs",
        {"sql": "SELECT rid, array(ntz_s, dfar) AS v FROM zs"},
    ),
    (
        "w-naive-s-far-union-all-default",
        "w.ntz_s.dfar.s_unionall.sql.def.on.Kolkata",
        "zs",
        {"sql": "SELECT rid, ntz_s AS v FROM zs UNION ALL SELECT rid, dfar AS v FROM zs"},
    ),
    (
        "w-naive-s-far-union-all-ntz-rt",
        "w.ntz_s.dfar.s_unionall.sql.rt.on.Kolkata",
        "zs",
        {"sql": "SELECT rid, ntz_s AS v FROM zs UNION ALL SELECT rid, dfar AS v FROM zs"},
    ),
    (
        "w-naive-s-far-value-default",
        "w.ntz_s.dfar.coalesce.sql.def.on.Kolkata",
        "zs",
        {"sql": "SELECT rid, coalesce(ntz_s, dfar) AS v FROM zs"},
    ),
    (
        "w-naive-s-far-value-ntz-rt",
        "w.ntz_s.dfar.coalesce.sql.rt.on.Kolkata",
        "zs",
        {"sql": "SELECT rid, coalesce(ntz_s, dfar) AS v FROM zs"},
    ),
    (
        "w-naive-s-near-setop-all-default",
        "w.ntz_s.d.s_exceptall.sql.def.off.Kolkata",
        "zs",
        {"sql": "SELECT ntz_s AS v FROM zs EXCEPT ALL SELECT d AS v FROM zs"},
    ),
    (
        "w-naive-s-near-setop-all-ntz-rt",
        "w.ntz_s.d.s_exceptall.sql.rt.off.Kolkata",
        "zs",
        {"sql": "SELECT ntz_s AS v FROM zs EXCEPT ALL SELECT d AS v FROM zs"},
    ),
    (
        "w-naive-s-near-setop-distinct-default",
        "w.ntz_s.d.s_union.sql.def.off.Kolkata",
        "zs",
        {"sql": "SELECT ntz_s AS v FROM zs UNION SELECT d AS v FROM zs"},
    ),
    (
        "w-naive-s-near-setop-distinct-ntz-rt",
        "w.ntz_s.d.s_union.sql.rt.off.Kolkata",
        "zs",
        {"sql": "SELECT ntz_s AS v FROM zs UNION SELECT d AS v FROM zs"},
    ),
    (
        "w-zoned-ms-utc-far-container-built",
        "w.ts_ms.dfar.struct.sql.blt.off.Kolkata",
        "z",
        {
            "sql": (
                "SELECT rid, CASE WHEN rid % 2 = 0 THEN named_struct('a', ts_ms) ELSE "
                "named_struct('a', dfar) END AS v FROM z"
            )
        },
    ),
    (
        "w-zoned-ms-utc-far-container-default",
        "w.ts_ms.dfar.struct.sql.def.off.Kolkata",
        "z",
        {
            "sql": (
                "SELECT rid, CASE WHEN rid % 2 = 0 THEN named_struct('a', ts_ms) ELSE "
                "named_struct('a', dfar) END AS v FROM z"
            )
        },
    ),
    (
        "w-zoned-ms-utc-far-container-ntz-rt",
        "w.ts_ms.dfar.struct.sql.rt.off.Kolkata",
        "z",
        {
            "sql": (
                "SELECT rid, CASE WHEN rid % 2 = 0 THEN named_struct('a', ts_ms) ELSE "
                "named_struct('a', dfar) END AS v FROM z"
            )
        },
    ),
    (
        "w-zoned-ms-utc-near-container-built",
        "w.ts_ms.d.concat.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, concat(array(ts_ms), array(d)) AS v FROM z"},
    ),
    (
        "w-zoned-ms-utc-near-container-default",
        "w.ts_ms.d.concat.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT rid, concat(array(ts_ms), array(d)) AS v FROM z"},
    ),
    (
        "w-zoned-ms-utc-near-container-ntz-rt",
        "w.ts_ms.d.concat.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, concat(array(ts_ms), array(d)) AS v FROM z"},
    ),
    (
        "w-zoned-ms-utc-near-setop-all-built",
        "w.ts_ms.d.s_exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT ts_ms AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "w-zoned-ms-utc-near-setop-distinct-built",
        "w.ts_ms.d.s_except.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT ts_ms AS v FROM z EXCEPT SELECT d AS v FROM z"},
    ),
    (
        "w-zoned-s-utc-far-container-built",
        "w.ts_s.dfar.struct.sql.blt.off.Kolkata",
        "zs",
        {
            "sql": (
                "SELECT rid, CASE WHEN rid % 2 = 0 THEN named_struct('a', ts_s) ELSE "
                "named_struct('a', dfar) END AS v FROM zs"
            )
        },
    ),
    (
        "w-zoned-s-utc-far-container-default",
        "w.ts_s.dfar.struct.sql.def.off.Kolkata",
        "zs",
        {
            "sql": (
                "SELECT rid, CASE WHEN rid % 2 = 0 THEN named_struct('a', ts_s) ELSE "
                "named_struct('a', dfar) END AS v FROM zs"
            )
        },
    ),
    (
        "w-zoned-s-utc-far-container-ntz-rt",
        "w.ts_s.dfar.struct.sql.rt.off.Kolkata",
        "zs",
        {
            "sql": (
                "SELECT rid, CASE WHEN rid % 2 = 0 THEN named_struct('a', ts_s) ELSE "
                "named_struct('a', dfar) END AS v FROM zs"
            )
        },
    ),
    (
        "w-zoned-s-utc-near-container-built",
        "w.ts_s.d.concat.sql.blt.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, concat(array(ts_s), array(d)) AS v FROM zs"},
    ),
    (
        "w-zoned-s-utc-near-container-default",
        "w.ts_s.d.concat.sql.def.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, concat(array(ts_s), array(d)) AS v FROM zs"},
    ),
    (
        "w-zoned-s-utc-near-container-ntz-rt",
        "w.ts_s.d.concat.sql.rt.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, concat(array(ts_s), array(d)) AS v FROM zs"},
    ),
    (
        "w-zoned-s-utc-near-setop-all-built",
        "w.ts_s.d.s_exceptall.sql.blt.off.Kolkata",
        "zs",
        {"sql": "SELECT ts_s AS v FROM zs EXCEPT ALL SELECT d AS v FROM zs"},
    ),
    (
        "w-zoned-s-utc-near-setop-distinct-built",
        "w.ts_s.d.s_except.sql.blt.off.Kolkata",
        "zs",
        {"sql": "SELECT ts_s AS v FROM zs EXCEPT SELECT d AS v FROM zs"},
    ),
    (
        "w-zoned-us-ny-near-setop-all-built",
        "w.ts_ny.d.s_exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT ts_ny AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "w-zoned-us-ny-near-setop-distinct-built",
        "w.ts_ny.d.s_except.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT ts_ny AS v FROM z EXCEPT SELECT d AS v FROM z"},
    ),
    (
        "w-zoned-us-utc-date-trunc-far-container-built",
        "w.f_trunc_ms.dfar.array.sql.blt.on.Kolkata",
        "z",
        {"sql": "SELECT rid, array(date_trunc('HOUR', ntz_ms), dfar) AS v FROM z"},
    ),
    (
        "w-zoned-us-utc-date-trunc-far-union-all-built",
        "w.f_trunc_ms.dfar.s_unionall.sql.blt.on.Kolkata",
        "z",
        {
            "sql": (
                "SELECT rid, date_trunc('HOUR', ntz_ms) AS v FROM z UNION ALL SELECT rid, "
                "dfar AS v FROM z"
            )
        },
    ),
    (
        "w-zoned-us-utc-date-trunc-far-value-built",
        "w.f_trunc_ms.dfar.coalesce.sql.blt.on.Kolkata",
        "z",
        {"sql": "SELECT rid, coalesce(date_trunc('HOUR', ntz_ms), dfar) AS v FROM z"},
    ),
    (
        "w-zoned-us-utc-date-trunc-near-predicate-built",
        "w.f_trunc_ms.d.eq.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, date_trunc('HOUR', ntz_ms) = d AS v FROM z"},
    ),
    (
        "w-zoned-us-utc-date-trunc-near-setop-all-built",
        "w.f_trunc_ms.d.s_exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT date_trunc('HOUR', ntz_ms) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "w-zoned-us-utc-date-trunc-near-setop-distinct-built",
        "w.f_trunc_ms.d.s_except.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT date_trunc('HOUR', ntz_ms) AS v FROM z EXCEPT SELECT d AS v FROM z"},
    ),
)

FAMILIES_B: tuple[tuple[str, str, str, dict], ...] = (
    (
        "c-d-ts-setop-all-built",
        "c.d.ts.exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(d AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-dlit-ts-setop-all-built",
        "c.dlit.ts.exceptall.sql.blt.off.Kolkata",
        "z",
        {
            "sql": (
                "SELECT CAST(DATE '2024-03-10' AS TIMESTAMP) AS v FROM z EXCEPT ALL "
                "SELECT d AS v FROM z"
            )
        },
    ),
    (
        "c-naive-ms-ts-setop-all-built",
        "c.ntz_ms.ts.exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ntz_ms AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-naive-s-ts-setop-all-built",
        "c.ntz_s.ts.exceptall.sql.blt.off.Kolkata",
        "zs",
        {"sql": "SELECT CAST(ntz_s AS TIMESTAMP) AS v FROM zs EXCEPT ALL SELECT d AS v FROM zs"},
    ),
    (
        "c-naive-us-ts-setop-all-built",
        "c.ntz_us.ts.exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ntz_us AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-s-ts-setop-all-built",
        "c.s.ts.exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(s AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "s-string-ntz-fx-string-default",
        "s.r05.ntz.fx.def.off.Kolkata",
        "strs",
        {
            "py": "df.select(F.expr('CAST(s AS TIMESTAMP_NTZ)').alias('v'))",
            "setup": ("df = s.table('strs').filter(F.col('rid') == 5)",),
        },
    ),
    (
        "s-string-ntz-fx-string-ntz-rt",
        "s.r05.ntz.fx.rt.off.Kolkata",
        "strs",
        {
            "py": "df.select(F.expr('CAST(s AS TIMESTAMP_NTZ)').alias('v'))",
            "setup": ("df = s.table('strs').filter(F.col('rid') == 5)",),
        },
    ),
    (
        "s-string-ntz-fxlit-string-default",
        "s.r05.ntz.fxlit.def.off.Kolkata",
        "strs",
        {
            "py": (
                "s.range(1).select(F.expr(\"CAST('2024-03-10 12:30:00Z' AS "
                "TIMESTAMP_NTZ)\").alias('v'))"
            ),
        },
    ),
    (
        "s-string-ntz-fxlit-string-ntz-rt",
        "s.r05.ntz.fxlit.rt.off.Kolkata",
        "strs",
        {
            "py": (
                "s.range(1).select(F.expr(\"CAST('2024-03-10 12:30:00Z' AS "
                "TIMESTAMP_NTZ)\").alias('v'))"
            ),
        },
    ),
    (
        "s-string-ts-fx-string-ntz-rt",
        "s.r05.ts.fx.rt.off.Kolkata",
        "strs",
        {
            "py": "df.select(F.expr('CAST(s AS TIMESTAMP)').alias('v'))",
            "setup": ("df = s.table('strs').filter(F.col('rid') == 5)",),
        },
    ),
    (
        "s-string-ts-fxlit-string-ntz-rt",
        "s.r05.ts.fxlit.rt.off.Kolkata",
        "strs",
        {
            "py": (
                "s.range(1).select(F.expr(\"CAST('2024-03-10 12:30:00Z' AS "
                "TIMESTAMP)\").alias('v'))"
            ),
        },
    ),
)

ROWS_FAMILIES: tuple[tuple[str, str, str, dict], ...] = (
    (
        "rows-s-string-ntz-fx-string-default",
        "s.r05.ntz.fx.def.off.Kolkata",
        "strs",
        {
            "py": "df.select(F.expr('CAST(s AS TIMESTAMP_NTZ)').alias('v'))",
            "setup": ("df = s.table('strs').filter(F.col('rid') == 5)",),
        },
    ),
    (
        "rows-s-string-ntz-fx-string-ntz-rt",
        "s.r05.ntz.fx.rt.off.Kolkata",
        "strs",
        {
            "py": "df.select(F.expr('CAST(s AS TIMESTAMP_NTZ)').alias('v'))",
            "setup": ("df = s.table('strs').filter(F.col('rid') == 5)",),
        },
    ),
    (
        "rows-s-string-ntz-fxlit-string-built",
        "s.r18.ntz.fxlit.blt.off.UTC",
        "strs",
        {
            "py": "s.range(1).select(F.expr(\"CAST('2024-03' AS TIMESTAMP_NTZ)\").alias('v'))",
        },
    ),
    (
        "rows-s-string-ntz-fxlit-string-default",
        "s.r05.ntz.fxlit.def.off.Kolkata",
        "strs",
        {
            "py": (
                "s.range(1).select(F.expr(\"CAST('2024-03-10 12:30:00Z' AS "
                "TIMESTAMP_NTZ)\").alias('v'))"
            ),
        },
    ),
    (
        "rows-s-string-ntz-fxlit-string-ntz-rt",
        "s.r05.ntz.fxlit.rt.off.Kolkata",
        "strs",
        {
            "py": (
                "s.range(1).select(F.expr(\"CAST('2024-03-10 12:30:00Z' AS "
                "TIMESTAMP_NTZ)\").alias('v'))"
            ),
        },
    ),
    (
        "rows-s-string-ts-fx-string-ntz-rt",
        "s.r05.ts.fx.rt.off.Kolkata",
        "strs",
        {
            "py": "df.select(F.expr('CAST(s AS TIMESTAMP)').alias('v'))",
            "setup": ("df = s.table('strs').filter(F.col('rid') == 5)",),
        },
    ),
    (
        "rows-s-string-ts-fxlit-string-built",
        "s.r18.ts.fxlit.blt.off.UTC",
        "strs",
        {
            "py": "s.range(1).select(F.expr(\"CAST('2024-03' AS TIMESTAMP)\").alias('v'))",
        },
    ),
    (
        "rows-s-string-ts-fxlit-string-ntz-rt",
        "s.r05.ts.fxlit.rt.off.Kolkata",
        "strs",
        {
            "py": (
                "s.range(1).select(F.expr(\"CAST('2024-03-10 12:30:00Z' AS "
                "TIMESTAMP)\").alias('v'))"
            ),
        },
    ),
    (
        "rows-w-naive-ms-near-container-default",
        "w.ntz_ms.d.array.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT rid, array(ntz_ms, d) AS v FROM z"},
    ),
    (
        "rows-w-naive-ms-near-container-ntz-rt",
        "w.ntz_ms.d.array.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, array(ntz_ms, d) AS v FROM z"},
    ),
    (
        "rows-w-naive-ms-near-value-default",
        "w.ntz_ms.dlit.coalesce.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT rid, coalesce(ntz_ms, DATE '2024-03-10') AS v FROM z"},
    ),
    (
        "rows-w-naive-ms-near-value-ntz-rt",
        "w.ntz_ms.dlit.coalesce.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, coalesce(ntz_ms, DATE '2024-03-10') AS v FROM z"},
    ),
    (
        "rows-w-naive-s-near-container-default",
        "w.ntz_s.d.array.sql.def.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, array(ntz_s, d) AS v FROM zs"},
    ),
    (
        "rows-w-naive-s-near-container-ntz-rt",
        "w.ntz_s.d.array.sql.rt.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, array(ntz_s, d) AS v FROM zs"},
    ),
    (
        "rows-w-naive-s-near-predicate-default",
        "w.ntz_s.d.eq.sql.def.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, ntz_s = d AS v FROM zs"},
    ),
    (
        "rows-w-naive-s-near-predicate-ntz-rt",
        "w.ntz_s.d.eq.sql.rt.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, ntz_s = d AS v FROM zs"},
    ),
    (
        "rows-w-naive-s-near-union-all-default",
        "w.ntz_s.d.s_unionall.sql.def.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, ntz_s AS v FROM zs UNION ALL SELECT rid, d AS v FROM zs"},
    ),
    (
        "rows-w-naive-s-near-union-all-ntz-rt",
        "w.ntz_s.d.s_unionall.sql.rt.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, ntz_s AS v FROM zs UNION ALL SELECT rid, d AS v FROM zs"},
    ),
    (
        "rows-w-naive-s-near-value-default",
        "w.ntz_s.d.least.sql.def.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, least(ntz_s, d) AS v FROM zs"},
    ),
    (
        "rows-w-naive-s-near-value-ntz-rt",
        "w.ntz_s.d.least.sql.rt.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, least(ntz_s, d) AS v FROM zs"},
    ),
    (
        "rows-w-zoned-ms-utc-near-container-built",
        "w.ts_ms.d.append.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, array_append(array(d), ts_ms) AS v FROM z"},
    ),
    (
        "rows-w-zoned-ms-utc-near-container-default",
        "w.ts_ms.d.append.sql.def.off.Kolkata",
        "z",
        {"sql": "SELECT rid, array_append(array(d), ts_ms) AS v FROM z"},
    ),
    (
        "rows-w-zoned-ms-utc-near-container-ntz-rt",
        "w.ts_ms.d.append.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT rid, array_append(array(d), ts_ms) AS v FROM z"},
    ),
    (
        "rows-w-zoned-s-utc-near-container-built",
        "w.ts_s.d.append.sql.blt.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, array_append(array(d), ts_s) AS v FROM zs"},
    ),
    (
        "rows-w-zoned-s-utc-near-container-default",
        "w.ts_s.d.append.sql.def.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, array_append(array(d), ts_s) AS v FROM zs"},
    ),
    (
        "rows-w-zoned-s-utc-near-container-ntz-rt",
        "w.ts_s.d.append.sql.rt.off.Kolkata",
        "zs",
        {"sql": "SELECT rid, array_append(array(d), ts_s) AS v FROM zs"},
    ),
    (
        "rows-w-zoned-us-ny-near-container-built",
        "w.ts_ny.d.map.col.blt.off.UTC",
        "z",
        {
            "py": (
                "df.select('rid', (F.create_map(F.lit('k'), F.col('ts_ny'), F.lit('j'), "
                "F.col('d'))).alias('v'))"
            ),
            "setup": ("df = s.table('z')",),
        },
    ),
)
