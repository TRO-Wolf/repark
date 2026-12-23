from __future__ import annotations

import contextlib
import datetime
import decimal
import getpass
import json
import logging
import os
import re
import shutil
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any

from repark_parity.icematrix.cells import Cell, load_cells, source_digest

LOGGER = logging.getLogger(__name__)
ENGINES = ("spark", "repark")
VOLATILE_PROPERTIES = frozenset({"write.parquet.compression-codec", "created-at", "owner"})
LOGICAL_SUMMARY = (
    "operation",
    "added-records",
    "deleted-records",
    "total-records",
    "added-position-deletes",
    "total-position-deletes",
    "added-equality-deletes",
    "changed-partition-count",
)
LAYOUT_SUMMARY = (
    "added-data-files",
    "deleted-data-files",
    "total-data-files",
    "added-delete-files",
    "removed-delete-files",
    "total-delete-files",
    "added-dvs",
    "removed-dvs",
)
TRACE = re.compile(r"\n\s*(JVM stacktrace|at |\tat ).*", re.S)
DECIMAL_TYPE = re.compile(r"decimal\((\d+),\s*(\d+)\)")
SNAPSHOT_QUERY = (
    "SELECT snapshot_id, committed_at FROM {t}.snapshots ORDER BY committed_at, snapshot_id"
)


def spark_session(wh: Path, jar: str) -> Any:
    """Return a Spark session with the in-memory catalog `sc` and the Hadoop catalog `hc`."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[1]")
        .appName("nc-inventory")
        .config("spark.driver.memory", "3g")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", jar)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.sc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.sc.catalog-impl", "org.apache.iceberg.inmemory.InMemoryCatalog")
        .config("spark.sql.catalog.sc.warehouse", str(wh))
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(wh) + "/hc")
        .config("spark.sql.warehouse.dir", str(wh) + "/spark-warehouse")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
    )
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session


def repark_session(wh: Path) -> Any:
    """Return a RePark session with the same two catalogs."""
    from repark import ReparkSession

    session = (
        ReparkSession.builder.appName("nc-inventory")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(wh) + "/hc")
        .getOrCreate()
    )
    session.register_memory_catalog("sc", str(wh))
    (wh / "hc").mkdir(parents=True, exist_ok=True)
    return session


def norm(value: Any, ctx: Ctx | None = None) -> Any:
    """Return an observed value in the form both engines' answers compare in."""
    if isinstance(value, float):
        return "NaN" if value != value else round(value, 9)
    if isinstance(value, decimal.Decimal):
        return str(value.normalize()) if value == value else "NaN"
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "0x" + bytes(value).hex()
    if isinstance(value, dict):
        return sorted(([norm(k, ctx), norm(x, ctx)] for k, x in value.items()), key=repr)
    if hasattr(value, "asDict") and callable(value.asDict):
        with contextlib.suppress(Exception):
            return {k: norm(x, ctx) for k, x in value.asDict(recursive=False).items()}
    if isinstance(value, (list, tuple)):
        return [norm(x, ctx) for x in value]
    if isinstance(value, int) and ctx is not None and value in ctx.snapmap:
        return ctx.snapmap[value]
    if isinstance(value, str) and ctx is not None:
        text = value.replace(str(ctx.wh), "<wh>")
        return "<user>" if ctx.user and text == ctx.user else text
    if value is None or isinstance(value, (int, bool, str)):
        return value
    return repr(value)


def err_info(exc: BaseException) -> dict[str, Any]:
    """Return an error's type, condition, SQLSTATE and first message lines."""
    info: dict[str, Any] = {"type": type(exc).__name__}
    for attr in ("getCondition", "getErrorClass", "getSqlState"):
        getter = getattr(exc, attr, None)
        if callable(getter):
            with contextlib.suppress(Exception):
                info[attr] = getter()
    for attr in ("error_class", "sqlstate", "condition"):
        if hasattr(exc, attr):
            with contextlib.suppress(Exception):
                info[attr] = str(getattr(exc, attr))
    info["msg"] = TRACE.sub("", str(exc).strip())[:700]
    return info


def _nested_text(kind: str | dict[str, Any]) -> str:
    return kind if isinstance(kind, str) else _type_text(kind)


def _type_text(kind: dict[str, Any]) -> str:
    name = kind.get("type")
    if name == "struct":
        inner = ",".join(f"{f['name']}:{_nested_text(f['type'])}" for f in kind["fields"])
        return f"struct<{inner}>"
    if name == "list":
        return f"list<{_nested_text(kind['element'])}>"
    if name == "map":
        return f"map<{_nested_text(kind['key'])},{_nested_text(kind['value'])}>"
    return str(kind)


def _schema_rows(fields: list[dict[str, Any]], prefix: str, by_id: dict[Any, str]) -> list[Any]:
    out: list[Any] = []
    for field in fields:
        by_id[field["id"]] = prefix + field["name"]
        kind = field["type"]
        entry = [
            prefix + field["name"],
            _nested_text(kind),
            field.get("required"),
            field.get("doc"),
        ]
        if "initial-default" in field or "write-default" in field:
            entry.append(
                {
                    "initial-default": field.get("initial-default"),
                    "write-default": field.get("write-default"),
                }
            )
        out.append(entry)
        if isinstance(kind, dict) and kind.get("type") == "struct":
            out += _schema_rows(kind["fields"], prefix + field["name"] + ".", by_id)
    return out


class Ctx:
    """The handle a cell body receives: one engine's session, its table names, its observations."""

    def __init__(self, session: Any, engine: str, wh: Path, cid: str, cat: str = "sc") -> None:
        """Name the cell's tables and start with no observations."""
        self.S = session
        self.engine = engine
        self.wh = Path(wh)
        self.C = cat
        safe = re.sub(r"[^a-z0-9]", "_", cid.lower())
        self.T = f"{cat}.ns.t_{safe}"
        self.T2 = f"{cat}.ns.u_{safe}"
        self.short = f"ns.t_{safe}"
        self.V = f"v_{safe}"
        self.tname = f"t_{safe}"
        self.obs: dict[str, Any] = {}
        self.step = "start"
        self.snapmap: dict[Any, str] = {}
        self.notes: list[Any] = []
        self.fmod = "repark.spark.functions"
        self.user = _user_name()

    def _mark(self, step: str | None, q: Any) -> None:
        if step:
            self.step = step
        elif isinstance(q, str):
            self.step = q.replace(str(self.wh), "<wh>")[:160]
        else:
            self.step = q[:160]

    def sql(self, q: str, step: str | None = None) -> list[Any]:
        """Run one statement and return its collected rows."""
        self._mark(step, q)
        return self.S.sql(q).collect()

    def rows(self, q: Any, step: str | None = None, order: bool = False) -> list[Any]:
        """Return a query's or frame's rows, normalised, sorted unless order counts."""
        self._mark(step, q)
        frame = self.S.sql(q) if isinstance(q, str) else q
        out = [norm(list(r), self) for r in frame.collect()]
        return out if order else sorted(out, key=repr)

    def df_rows(self, df: Any, order: bool = False) -> list[Any]:
        """Return a frame's rows, normalised, sorted unless order counts."""
        out = [norm(list(r), self) for r in df.collect()]
        return out if order else sorted(out, key=repr)

    def cols(self, q: Any) -> list[tuple[str, str]]:
        """Return a query's or frame's column names and simple type strings."""
        frame = self.S.sql(q) if isinstance(q, str) else q
        return [(f.name, f.dataType.simpleString()) for f in frame.schema.fields]

    def o(self, name: str, value: Any) -> None:
        """Record one observation."""
        self.obs[name] = norm(value, self)

    def snaps(self, t: str | None = None) -> list[Any]:
        """Return the table's snapshot ids in commit order and label each `S<n>`."""
        self.step = "snapshots"
        ids = [r[0] for r in self.S.sql(SNAPSHOT_QUERY.format(t=t or self.T)).collect()]
        for sid in ids:
            self.snapmap.setdefault(sid, f"S{len(self.snapmap)}")
        return ids

    def snapts(self, t: str | None = None) -> list[tuple[Any, Any]]:
        """Return each snapshot id with its commit time, in commit order."""
        rows = self.S.sql(SNAPSHOT_QUERY.format(t=t or self.T)).collect()
        return [(r[0], r[1]) for r in rows]

    def table_dir(self, name: str | None = None) -> Path:
        """Return the newest directory under the warehouse that holds the table's metadata."""
        name = name or self.tname
        hits = [
            p.parent
            for p in self.wh.rglob("metadata")
            if p.is_dir() and p.parent.name.split("-")[0] == name
        ]
        hits = [h for h in hits if h.name == name or h.name.startswith(name + "-")]
        if not hits:
            raise FileNotFoundError(f"no table dir for {name} under {self.wh}")
        return max(hits, key=_newest_metadata_ns)

    def jtable(self, name: str | None = None) -> Any:
        """Return Spark's Java Iceberg table."""
        jvm = self.S._jvm
        return jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            self.S._jsparkSession, name or self.T
        )

    def md(self, name: str | None = None) -> dict[str, Any]:
        """Return the table's current metadata JSON."""
        if self.engine == "spark":
            current = self.jtable(name).operations().current()
            parser = self.S._jvm.org.apache.iceberg.TableMetadataParser
            return json.loads(parser.toJson(current))
        directory = self.table_dir(name.split(".")[-1] if name else None)
        files = list((directory / "metadata").glob("*.metadata.json"))
        newest = max(files, key=lambda p: (p.stat().st_mtime_ns, p.name))
        return json.loads(newest.read_text())

    def meta(
        self, name: str | None = None, props: bool = True, snaps: bool = True
    ) -> dict[str, Any]:
        """Record the metadata observations: schema, spec, sort order, refs, snapshots."""
        self.step = "metadata.json"
        m = self.md(name)
        current = [s for s in m["schemas"] if s["schema-id"] == m["current-schema-id"]]
        schema = current[0]
        by_id: dict[Any, str] = {}
        rows = _schema_rows(schema["fields"], "", by_id)
        cols = json.loads(DECIMAL_TYPE.sub(r"decimal(\1,\2)", json.dumps(rows)))
        self.o("md.format-version", m.get("format-version"))
        self.o("md.schema", cols)
        identifiers = schema.get("identifier-field-ids", [])
        self.o("md.identifier-fields", sorted(by_id.get(i, i) for i in identifiers))
        spec = [s for s in m.get("partition-specs", []) if s["spec-id"] == m.get("default-spec-id")]
        spec_fields = spec[0]["fields"] if spec else []
        self.o(
            "md.spec",
            [
                [f["name"], f["transform"], by_id.get(f["source-id"], f["source-id"])]
                for f in spec_fields
            ],
        )
        self.o("md.spec-count", len(m.get("partition-specs", [])))
        default_order = m.get("default-sort-order-id")
        orders = [s for s in m.get("sort-orders", []) if s["order-id"] == default_order]
        self.o(
            "md.sort-order",
            [
                [
                    f["transform"],
                    by_id.get(f["source-id"], f["source-id"]),
                    f["direction"],
                    f["null-order"],
                ]
                for f in (orders[0]["fields"] if orders else [])
            ],
        )
        if props:
            properties = m.get("properties", {}).items()
            self.o(
                "md.properties",
                sorted([k, v] for k, v in properties if k not in VOLATILE_PROPERTIES),
            )
        ordered = sorted(
            m.get("snapshots", []), key=lambda s: (s["timestamp-ms"], s["snapshot-id"])
        )
        for snapshot in ordered:
            self.snapmap.setdefault(snapshot["snapshot-id"], f"S{len(self.snapmap)}")
        self.o(
            "md.refs", sorted(_ref_row(k, v, self.snapmap) for k, v in m.get("refs", {}).items())
        )
        if snaps:
            self.o("md.snapshots", [_summary_part(s, LOGICAL_SUMMARY) for s in ordered])
            self.o("layout.snapshots", [_summary_part(s, LAYOUT_SUMMARY) for s in ordered])
        return m

    def data_paths(self, name: str | None = None) -> list[str]:
        """Return every data file path of the table."""
        rows = self.S.sql(f"SELECT file_path FROM {name or self.T}.all_files").collect()
        return [r[0] for r in rows]

    def paths_exist(self, paths: Sequence[str], io: Any = None) -> list[bool]:
        """Return whether each path exists, through Spark's FileIO or the local file system."""
        if self.engine == "spark":
            return [_input_exists(io, p) for p in paths]
        return [Path(p.replace("file://", "")).exists() for p in paths]

    def io(self, name: str | None = None) -> Any:
        """Return Spark's FileIO for the table, or None on RePark."""
        return self.jtable(name).io() if self.engine == "spark" else None

    def proc(self, q: str, step: str | None = None) -> tuple[list[str], list[Any]]:
        """Run a procedure call; return its column names and sorted rows, sizes as 0 or >0."""
        self._mark(step, q)
        frame = self.S.sql(q)
        names = [f.name for f in frame.schema.fields]
        out = [
            [norm(_size_class(n, v), self) for n, v in zip(names, list(r), strict=False)]
            for r in frame.collect()
        ]
        return names, sorted(out, key=repr)

    def po(self, name: str, q: str) -> None:
        """Record a procedure call's columns and rows."""
        cols, rows = self.proc(q)
        self.o(name + ".cols", cols)
        self.o(name + ".rows", rows)

    def loc(self, name: str | None = None) -> str:
        """Return the table location without its `file:` scheme."""
        return self.md(name)["location"].replace("file:", "")

    def data(self, q: str | None = None, order: bool = False) -> None:
        """Record the table's rows, or a query's, as the `data` observation."""
        self.o("data", self.rows(q or f"SELECT * FROM {self.T}", order=order))


def _user_name() -> str:
    try:
        return getpass.getuser()
    except Exception:
        return ""


def _newest_metadata_ns(directory: Path) -> int:
    stamps = (q.stat().st_mtime_ns for q in (directory / "metadata").glob("*.metadata.json"))
    return max(stamps, default=0)


def _ref_row(name: str, ref: dict[str, Any], snapmap: dict[Any, str]) -> list[Any]:
    sid = ref.get("snapshot-id")
    return [
        name,
        ref.get("type"),
        snapmap.get(sid, sid),
        ref.get("max-ref-age-ms"),
        ref.get("max-snapshot-age-ms"),
        ref.get("min-snapshots-to-keep"),
    ]


def _summary_part(snapshot: dict[str, Any], keys: Sequence[str]) -> dict[str, Any]:
    summary = snapshot.get("summary", {})
    return {k: summary.get(k) for k in keys if summary.get(k) is not None}


def _input_exists(io: Any, path: str) -> bool:
    try:
        return bool(io.newInputFile(path).exists())
    except Exception:
        return False


def _size_class(name: str, value: Any) -> Any:
    if "bytes" in name.lower() or "size" in name.lower():
        return None if value is None else ("0" if value == 0 else ">0")
    return value


def run_cell(
    session: Any, engine: str, wh: Path, cell: Cell, handle: Callable[..., Ctx] = Ctx
) -> dict[str, Any]:
    """Run one cell on one engine and return its answer record."""
    ctx = handle(session, engine, wh, cell["id"], cell.get("cat", "sc"))
    record: dict[str, Any] = {
        "id": cell["id"],
        "family": cell["family"],
        "group": cell["group"],
        "title": cell["title"],
        "engine": engine,
    }
    applied: list[str] = []
    try:
        for key, value in cell["spark_conf"].items():
            session.conf.set(key, value)
            applied.append(key)
        cell["fn"](ctx)
        record["status"] = "ok"
    except Exception as exc:
        record["status"] = "error"
        record["error"] = err_info(exc)
        record["error_step"] = ctx.step
    finally:
        for key in applied:
            with contextlib.suppress(Exception):
                session.conf.unset(key)
    record["obs"] = ctx.obs
    record["notes"] = ctx.notes
    for table in (ctx.T, ctx.T2):
        with contextlib.suppress(Exception):
            session.sql(f"DROP TABLE IF EXISTS {table}")
    return record


def encode_answer(record: dict[str, Any], wh: Path) -> str:
    """Return one answer as a sorted-key ASCII JSON line with the warehouse root as `<wh>`."""
    text = json.dumps(record, sort_keys=True, ensure_ascii=True, default=str)
    return text.replace(str(wh), "<wh>")


def run_families(
    engine: str,
    families: Sequence[str],
    out: Path,
    root: Path,
    jar: str | None,
    only: Sequence[str] = (),
) -> int:
    """Run the given families' cells in one session of one engine and write their answers."""
    if engine not in ENGINES:
        raise ValueError(f"unknown engine {engine!r}; known: {', '.join(ENGINES)}")
    if out.exists():
        raise FileExistsError(f"{out} exists; answers are never overwritten")
    if engine == "spark" and not jar:
        raise ValueError(
            "the Spark half needs the Iceberg runtime jar: --iceberg-jar or SPARK_ICEBERG_JAR"
        )
    os.environ["TZ"] = "UTC"
    time.tzset()
    wh = root.resolve() / "wh" / f"{engine}-{out.name.split('.')[0]}"
    shutil.rmtree(wh, ignore_errors=True)
    wh.mkdir(parents=True)
    session = spark_session(wh, jar or "") if engine == "spark" else repark_session(wh)
    todo = chosen_cells(families, only)
    write_answers(out, local_answers(session, engine, wh, todo), len(todo))
    return len(todo)


def chosen_cells(families: Sequence[str], only: Sequence[str] = ()) -> list[Cell]:
    """Return the families' cells, or those whose id or group is named."""
    wanted = set(only)
    cells = load_cells(families)
    return [c for c in cells if not wanted or c["id"] in wanted or c["group"] in wanted]


def local_answers(session: Any, engine: str, wh: Path, cells: Sequence[Cell]) -> Iterator[str]:
    """Run cells on the session's local catalogs and yield each answer as a JSON line."""
    session.sql("CREATE NAMESPACE IF NOT EXISTS sc.ns")
    session.sql("CREATE NAMESPACE IF NOT EXISTS hc.ns")
    for cell in cells:
        record = run_cell(session, engine, wh, cell)
        record["source_sha256"] = source_digest(cell["family"])
        yield encode_answer(record, wh)


def write_answers(out: Path, answers: Iterable[str], total: int) -> None:
    """Write answers as they come, log each, and rename the file when it is whole."""
    partial = out.with_name(out.name + ".partial")
    with partial.open("w", encoding="utf-8") as handle:
        for index, line in enumerate(answers, 1):
            handle.write(line + "\n")
            handle.flush()
            record = json.loads(line)
            message = record.get("error", {}).get("msg", "")[:160]
            LOGGER.info("%d/%d %s %s %s", index, total, record["id"], record["status"], message)
    partial.rename(out)
