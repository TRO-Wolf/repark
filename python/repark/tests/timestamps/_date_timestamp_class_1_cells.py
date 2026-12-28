from __future__ import annotations

import datetime as dt

from _date_timestamp_class_1_families import FAMILIES, FAMILIES_B, ROWS_FAMILIES

NTZ_TYPE = {"spark.sql.timestampType": "TIMESTAMP_NTZ"}
ZONE_NAMES = {
    "UTC": "UTC",
    "New_York": "America/New_York",
    "Kolkata": "Asia/Kolkata",
    "Sao_Paulo": "America/Sao_Paulo",
    "St_Johns": "America/St_Johns",
}
MS_ROWS = (
    (1, (2024, 3, 10, 1, 59, 59), (2024, 3, 10)),
    (2, (2024, 3, 10, 3, 0, 0), (2024, 11, 3)),
    (7, (2024, 11, 3, 1, 0, 0), (1900, 1, 1)),
    (8, (2024, 3, 10, 2, 30, 0), (1969, 12, 31)),
    (11, None, None),
    (12, (2024, 10, 6, 0, 0, 0), (2024, 4, 7)),
    (13, (2024, 4, 7, 0, 0, 0), (1970, 1, 1)),
    (15, (2024, 11, 3, 1, 59, 0), (2024, 3, 10)),
    (16, (2024, 11, 3, 1, 1, 0), (2024, 11, 3)),
)
SETOP_ROWS = (
    (1, "2024-03-10 12:30:00", (2024, 3, 10)),
    (2, "2024-11-03 06:30:00", (2024, 11, 3)),
    (3, "2018-11-04 00:30:00", (2018, 11, 4)),
    (4, "1970-01-01 00:00:00", (1970, 1, 1)),
    (5, None, None),
    (6, "2000-02-29 23:59:59.999999", (2000, 2, 29)),
)
LITERALS = (
    "2024-03",
    " 2024-03-10 12:30:00 ",
    "2024-03-10 12:30",
    "not-a-timestamp",
    "2024-02-30 00:00:00",
    "2024-01-01t00:00:00",
)
CLASS_WALLS = (
    (2024, 3, 10, 1, 59, 59, 250000),
    (2024, 3, 10, 3, 0, 0, 0),
    (2024, 11, 3, 1, 30, 0, 500000),
    (2024, 3, 10, 2, 30, 0, 0),
    (1970, 1, 1, 0, 0, 0, 0),
    (2024, 11, 3, 0, 0, 0, 0),
    (1969, 12, 31, 23, 59, 59, 123000),
    None,
)

CLASS_INSTANTS = (
    (2024, 3, 10, 6, 59, 59, 250000),
    (2024, 3, 10, 7, 0, 0, 0),
    (2024, 11, 3, 5, 30, 0, 500000),
    (2024, 11, 3, 6, 30, 0, 0),
    (1970, 1, 1, 0, 0, 0, 0),
    (2024, 3, 10, 5, 0, 0, 0),
    (1969, 12, 31, 23, 59, 59, 123000),
    None,
)

CLASS_NEAR = (
    (2024, 3, 10),
    (2024, 3, 10),
    (2024, 11, 3),
    (2024, 3, 10),
    (1970, 1, 1),
    (2024, 11, 3),
    None,
    (2018, 11, 4),
)

CLASS_FAR = (
    (9999, 12, 31),
    (1, 1, 1),
    (1582, 10, 4),
    (2262, 4, 12),
    (1677, 9, 21),
    (9999, 12, 31),
    None,
    (1, 1, 1),
)

CLASS_STRINGS = (
    "2024-03-10 12:30:00",
    "2024-03-10 02:30:00",
    "2024-11-03 01:30:00",
    "2024-03-10 12:30:00+05:00",
    "2024-03-10 12:30:00Z",
    "2024-03-10 12:30:00 America/New_York",
    "2024-03-10T12:30:00.1",
    "2024-03-10 12:30:00.12",
    "2024-03-10 12:30:00.123",
    "2024-03-10 12:30:00.1234",
    "2024-03-10 12:30:00.12345",
    "2024-03-10 12:30:00.123456",
    "2024-03-10 12:30:00.1234567",
    "2024-03-10 12:30:00.12345678",
    "2024-03-10 12:30:00.123456789",
    "1969-12-31 23:59:59.9999999",
    "2024-03-10",
    "2024-03",
    "not-a-timestamp",
    None,
    "2024-02-30 00:00:00",
    "2024-01-01t00:00:00",
    "2018-11-04 00:30:00",
    " 2024-03-10 12:30:00 ",
    "0001-01-01 00:00:00",
    "9999-12-31 23:59:59.999999",
    "2024-03-10 12:30:00-03:30",
    "2024-03-10 12:30",
    "1942-09-01 00:30:00",
    "1945-10-14 23:30:00",
)

B1 = {
    "case": ("sql", "SELECT rid, CASE WHEN rid % 2 = 0 THEN ntz_ms ELSE d END AS v FROM class_ms"),
    "caselit": (
        "sql",
        "SELECT rid, CASE WHEN rid % 2 = 0 THEN ntz_ms ELSE DATE '2024-03-10' END AS v "
        "FROM class_ms",
    ),
    "coalesce": ("sql", "SELECT rid, coalesce(ntz_ms, d) AS v FROM class_ms"),
    "if": ("sql", "SELECT rid, if(rid % 2 = 0, ntz_ms, d) AS v FROM class_ms"),
    "greatest": ("sql", "SELECT rid, greatest(ntz_ms, d) AS v FROM class_ms"),
    "union": (
        "sql",
        "SELECT rid, ntz_ms AS v FROM class_ms UNION ALL SELECT rid + 100 AS rid, d AS v "
        "FROM class_ms",
    ),
    "cmp": ("sql", "SELECT rid, ntz_ms >= d AS v FROM class_ms"),
    "df-union": (
        "py",
        "z.select('rid', F.col('ntz_ms').alias('v')).unionByName("
        "z.select((F.col('rid') + 100).alias('rid'), F.col('d').alias('v')))",
    ),
    "se-case": ("py", "z.selectExpr('rid', 'CASE WHEN rid % 2 = 0 THEN ntz_ms ELSE d END AS v')"),
}
B1_MODES = {
    "case": (("off", "UTC"), ("off", "New_York"), ("off", "Kolkata")),
    "caselit": tuple((a, z) for a in ("on", "off") for z in ("UTC", "New_York", "Kolkata")),
    "coalesce": (("off", "UTC"), ("off", "New_York"), ("off", "Kolkata")),
    "if": (("off", "UTC"), ("off", "New_York"), ("off", "Kolkata")),
    "greatest": (("off", "UTC"), ("off", "New_York"), ("off", "Kolkata")),
    "union": tuple((a, z) for a in ("on", "off") for z in ("UTC", "New_York", "Kolkata")),
    "cmp": (("off", "New_York"),),
    "df-union": tuple((a, z) for a in ("on", "off") for z in ("UTC", "New_York", "Kolkata")),
    "se-case": (("off", "UTC"), ("off", "New_York"), ("off", "Kolkata")),
}
B3 = {
    "except-all-col-cast": (
        "df.select(F.col('s').cast('timestamp').alias('v'))"
        ".exceptAll(df.select(F.col('d').alias('v')))"
    ),
    "intersect-all-col-cast": (
        "df.select(F.col('s').cast('timestamp').alias('v'))"
        ".intersectAll(df.select(F.col('d').alias('v')))"
    ),
}
O1 = {
    "cast-ms": ("z", {"sql": "SELECT rid, CAST(ntz_ms AS TIMESTAMP) AS v FROM z"}),
    "cast-s": ("zs", {"sql": "SELECT rid, CAST(ntz_s AS TIMESTAMP) AS v FROM zs"}),
    "eq-ms": (
        "z",
        {
            "sql": (
                "SELECT rid, CAST(ntz_ms AS TIMESTAMP) = TIMESTAMP '2024-03-10 03:00:00' AS v "
                "FROM z"
            )
        },
    ),
    "col-ms": (
        "z",
        {
            "py": "df.select('rid', F.col('ntz_ms').cast('timestamp').alias('v'))",
            "setup": ["df = s.table('z')"],
        },
    ),
    "col-s": (
        "zs",
        {
            "py": "df.select('rid', F.col('ntz_s').cast('timestamp').alias('v'))",
            "setup": ["df = s.table('zs')"],
        },
    ),
    "try-ms": ("z", {"sql": "SELECT rid, TRY_CAST(ntz_ms AS TIMESTAMP) AS v FROM z"}),
    "try-s": ("zs", {"sql": "SELECT rid, TRY_CAST(ntz_s AS TIMESTAMP) AS v FROM zs"}),
    "tots-ms": ("z", {"sql": "SELECT rid, to_timestamp(ntz_ms) AS v FROM z"}),
    "tots-s": ("zs", {"sql": "SELECT rid, to_timestamp(ntz_s) AS v FROM zs"}),
}
O1_BUILT = ("cast-ms", "cast-s", "eq-ms", "col-ms", "col-s")
EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)


def _stamp(value: tuple | None, zone: str = "") -> str:
    if value is None:
        return "None"
    tail = ", tzinfo=dt.timezone.utc" if zone else ""
    return "dt.datetime(" + ", ".join(str(part) for part in value) + tail + ")"


def _stamps(values: tuple, zone: str = "", whole: bool = False) -> str:
    chosen = [None if v is None else ((*v[:6], 0) if whole else v) for v in values]
    return "[" + ",".join(_stamp(v, zone) for v in chosen) + "]"


def _walls(walls: list) -> str:
    return "[" + ",".join("None" if w is None else f"dt.datetime{w!r}" for w in walls) + "]"


def _dates(days: list | tuple) -> str:
    return "[" + ",".join("None" if day is None else f"dt.date{day!r}" for day in days) + "]"


def _texts() -> list:
    return [None if w is None else dt.datetime(*w).isoformat(sep=" ") for w in CLASS_WALLS]


def _epoch_ms() -> list:
    return [
        None
        if w is None
        else (dt.datetime(*w, tzinfo=dt.UTC) - EPOCH) // dt.timedelta(milliseconds=1)
        for w in CLASS_INSTANTS
    ]


def _seed_ms() -> str:
    rids = [rid for rid, _, _ in MS_ROWS]
    return (
        f"pa.table({{'rid':pa.array({rids!r},pa.int32()),"
        f"'ntz_ms':pa.array({_walls([w for _, w, _ in MS_ROWS])},pa.timestamp('ms')),"
        f"'d':pa.array({_dates([d for _, _, d in MS_ROWS])},pa.date32())}})"
    )


def _seed_setop() -> str:
    rids = [rid for rid, _, _ in SETOP_ROWS]
    texts = [text for _, text, _ in SETOP_ROWS]
    return (
        f"pa.table({{'rid':pa.array({rids!r},pa.int32()),"
        f"'s':pa.array({texts!r},pa.string()),"
        f"'d':pa.array({_dates([d for _, _, d in SETOP_ROWS])},pa.date32())}})"
    )


def _seed_z() -> str:
    rids = list(range(1, len(CLASS_WALLS) + 1))
    return (
        f"pa.table({{'rid':pa.array({rids!r},pa.int32()),"
        f"'ntz_ms':pa.array({_stamps(CLASS_WALLS)},pa.timestamp('ms')),"
        f"'ntz_us':pa.array({_stamps(CLASS_WALLS)},pa.timestamp('us')),"
        f"'ts_ms':pa.array({_stamps(CLASS_INSTANTS, 'UTC')},pa.timestamp('ms',tz='UTC')),"
        f"'ts_us':pa.array({_stamps(CLASS_INSTANTS, 'UTC')},pa.timestamp('us',tz='UTC')),"
        f"'ts_ny':pa.array({_stamps(CLASS_INSTANTS, 'UTC')},"
        "pa.timestamp('us',tz='America/New_York')),"
        f"'d':pa.array({_dates(CLASS_NEAR)},pa.date32()),"
        f"'dfar':pa.array({_dates(CLASS_FAR)},pa.date32()),"
        f"'s':pa.array({_texts()!r},pa.string()),"
        f"'ms_epoch':pa.array({_epoch_ms()!r},pa.int64())}})"
    )


def _seed_seconds() -> str:
    rids = list(range(1, len(CLASS_WALLS) + 1))
    return (
        f"_t = pa.table({{'rid':pa.array({rids!r},pa.int32()),"
        f"'ntz_s':pa.array({_stamps(CLASS_WALLS, whole=True)},pa.timestamp('s')),"
        f"'ts_s':pa.array({_stamps(CLASS_INSTANTS, 'UTC', True)},pa.timestamp('s',tz='UTC')),"
        f"'d':pa.array({_dates(CLASS_NEAR)},pa.date32()),"
        f"'dfar':pa.array({_dates(CLASS_FAR)},pa.date32())}})\n"
        "(s.createDataFrame(_t.to_pandas()).withColumn('rid', F.col('rid').cast('int')) "
        "if type(s).__module__.startswith('repark') else fixture(_t)).createOrReplaceTempView('zs')"
    )


def _seed_strings() -> str:
    rids = list(range(1, len(CLASS_STRINGS) + 1))
    days = [(2024, 3, 10)] * len(CLASS_STRINGS)
    return (
        f"fixture(pa.table({{'rid':pa.array({rids!r},pa.int32()),"
        f"'s':pa.array({list(CLASS_STRINGS)!r},pa.string()),"
        f"'d':pa.array({_dates(days)},pa.date32())}})).createOrReplaceTempView('strs')"
    )


ONCE = [
    f"fixture({_seed_ms()}).createOrReplaceTempView('class_ms')",
    f"fixture({_seed_setop()}).createOrReplaceTempView('class_setop')",
]
VIEWS = {
    "z": f"fixture({_seed_z()}).createOrReplaceTempView('z')",
    "zs": _seed_seconds(),
    "strs": _seed_strings(),
}
MS_SETUP = ["z = s.table('class_ms')", "even = F.col('rid') % 2 == 0"]
SETOP_SETUP = ["df = s.table('class_setop')"]
ROWS_RULE = ("b2-", "b3-", "famb-", "rows-")
B2_MODES = {4: ("off",), 5: ("off",)}
SESSIONS = {
    "def": {},
    "rt": {"settings": NTZ_TYPE},
    "blt": {"settings": NTZ_TYPE, "built": NTZ_TYPE},
}


def _cell(key: str, ansi: str, zone: str, seat: dict, once: list | None = None) -> dict:
    return {
        **seat,
        "id": f"dtclass.{key}.{ansi}.{zone}",
        "ansi": ansi == "on",
        "zone": ZONE_NAMES[zone],
        "names": [key.split("-")[0]],
        "surface": "J1",
        "seat": "py" if "py" in seat else "sql",
        "once": once or ONCE,
    }


def _modes(zones: tuple) -> tuple:
    return tuple((ansi, zone) for ansi in ("on", "off") for zone in zones)


def _measured(prefix: str, chosen: tuple) -> list:
    found = []
    for family, grid, view, seat in chosen:
        session, ansi, zone = grid.split(".")[-3:]
        body = {key: list(value) if key == "setup" else value for key, value in seat.items()}
        found.append(
            _cell(f"{prefix}-{family}", ansi, zone, {**body, **SESSIONS[session]}, [VIEWS[view]])
        )
    return found


def cells() -> list[dict]:
    chosen = []
    for key, (kind, text) in B1.items():
        seat = {"sql": text} if kind == "sql" else {"py": text, "setup": MS_SETUP}
        for ansi, zone in B1_MODES[key]:
            chosen.append(_cell(f"b1-{key}", ansi, zone, seat))
    for index, text in enumerate(LITERALS, start=1):
        for target in ("TIMESTAMP", "TIMESTAMP_NTZ"):
            fragment = f"CAST('{text}' AS {target})"
            seat = {
                "py": f"s.range(1).select(F.expr({fragment!r}).alias('v'))",
                "settings": NTZ_TYPE,
                "built": NTZ_TYPE,
            }
            for ansi, zone in _modes(("UTC", "New_York")):
                if ansi in B2_MODES.get(index, ("on", "off")):
                    chosen.append(_cell(f"b2-l{index}-{target.lower()}", ansi, zone, seat))
    for key, py in B3.items():
        seat = {"py": py, "setup": SETOP_SETUP, "settings": NTZ_TYPE, "built": NTZ_TYPE}
        for ansi, zone in _modes(("UTC", "New_York", "Kolkata", "Sao_Paulo")):
            chosen.append(_cell(f"b3-{key}", ansi, zone, seat))
    chosen.extend(_measured("fam", FAMILIES))
    chosen.extend(_measured("famb", FAMILIES_B))
    chosen.extend(_measured("rows", ROWS_FAMILIES))
    for key, (view, seat) in O1.items():
        for session in ("def", "blt") if key in O1_BUILT else ("def",):
            for ansi, zone in _modes(("New_York", "Kolkata")):
                body = {**seat, **SESSIONS[session]}
                chosen.append(_cell(f"o1{session[0]}-{key}", ansi, zone, body, [VIEWS[view]]))
    return chosen
