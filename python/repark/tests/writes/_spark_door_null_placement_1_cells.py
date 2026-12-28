from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pyarrow.parquet as pq

CATALOG = "npl"
SOURCE = f"{CATALOG}.db.keyed"
SOURCE_SEED = "(1, NULL, 10.0), (2, 10, 20.0), (3, 20, 30.0), (4, 30, 40.0)"
DDL = "CREATE TABLE {t} (id INT, k INT, s STRING) USING iceberg"
SEED = (
    "INSERT INTO {t} VALUES (1, 30, 'a'), (2, NULL, 'b'), (3, 10, NULL), (4, 20, 'd'), "
    "(5, NULL, 'e')"
)
AFTER = "INSERT INTO {t} VALUES (6, NULL, 'f'), (7, 15, 'g'), (8, 5, NULL), (9, 25, 'i')"
RDF = (
    "CALL {c}.system.rewrite_data_files(table => '{n}', strategy => 'sort'{order}, "
    "options => map('rewrite-all', 'true'))"
)
STORED_CELLS: dict[str, list[str]] = {
    "wo_bare": [DDL, SEED, "ALTER TABLE {t} WRITE ORDERED BY k", AFTER],
    "wo_asc": [DDL, SEED, "ALTER TABLE {t} WRITE ORDERED BY k ASC", AFTER],
    "wo_desc": [DDL, SEED, "ALTER TABLE {t} WRITE ORDERED BY k DESC", AFTER],
    "wo_asc_nl": [DDL, SEED, "ALTER TABLE {t} WRITE ORDERED BY k ASC NULLS LAST", AFTER],
    "wo_desc_nf": [DDL, SEED, "ALTER TABLE {t} WRITE ORDERED BY k DESC NULLS FIRST", AFTER],
    "wo_two": [DDL, SEED, "ALTER TABLE {t} WRITE ORDERED BY k, s DESC", AFTER],
    "wo_local": [DDL, SEED, "ALTER TABLE {t} WRITE LOCALLY ORDERED BY k", AFTER],
    "wo_transform": [DDL, SEED, "ALTER TABLE {t} WRITE ORDERED BY bucket(4, id), k DESC", AFTER],
    "rdf_bare": [DDL, SEED, AFTER, RDF.replace("{order}", ", sort_order => 'k'")],
    "rdf_desc": [DDL, SEED, AFTER, RDF.replace("{order}", ", sort_order => 'k DESC'")],
    "rdf_asc_nl": [DDL, SEED, AFTER, RDF.replace("{order}", ", sort_order => 'k ASC NULLS LAST'")],
    "rdf_desc_nf": [
        DDL,
        SEED,
        AFTER,
        RDF.replace("{order}", ", sort_order => 'k DESC NULLS FIRST'"),
    ],
    "rdf_table": [
        DDL,
        SEED,
        AFTER,
        "ALTER TABLE {t} WRITE ORDERED BY k",
        RDF.replace("{order}", ""),
    ],
    "create_sorted_by": [
        "CREATE TABLE {t} (id INT, k INT, s STRING) USING iceberg "
        "CLUSTERED BY (id) SORTED BY (k) INTO 4 BUCKETS",
        SEED,
    ],
    "create_cluster_by": [
        "CREATE TABLE {t} (id INT, k INT, s STRING) USING iceberg CLUSTER BY (k)",
        SEED,
    ],
    "ctas_order_by": [
        "CREATE TABLE {t} USING iceberg AS SELECT * FROM VALUES (1, 30, 'a'), "
        "(2, CAST(NULL AS INT), 'b'), (3, 10, NULL), (4, 20, 'd'), (5, NULL, 'e') AS v(id, k, s) "
        "ORDER BY k"
    ],
}
VIEW_CELLS: dict[str, tuple[list[str], str]] = {
    "view.top-n": (
        [f"CREATE OR REPLACE VIEW npl_view AS SELECT id FROM {SOURCE} ORDER BY k LIMIT 2"],
        "SELECT id FROM npl_view ORDER BY id",
    ),
    "temp-view.top-n-desc": (
        [
            "CREATE OR REPLACE TEMPORARY VIEW npl_temp_view AS "
            f"SELECT id FROM {SOURCE} ORDER BY k DESC LIMIT 2"
        ],
        "SELECT id FROM npl_temp_view ORDER BY id",
    ),
    "alter-view.window": (
        [
            f"CREATE OR REPLACE VIEW npl_altered AS SELECT id FROM {SOURCE}",
            "ALTER VIEW npl_altered AS SELECT id, "
            f"CAST(row_number() OVER (ORDER BY k) AS BIGINT) AS r FROM {SOURCE}",
        ],
        "SELECT id, r FROM npl_altered ORDER BY id",
    ),
    "cache-table.top-n": (
        [f"CACHE TABLE npl_cached AS SELECT id FROM {SOURCE} ORDER BY k LIMIT 2"],
        "SELECT id FROM npl_cached ORDER BY id",
    ),
}
ANSWERED_VIEW_CELLS = {"view.top-n", "temp-view.top-n-desc"}


def seed_source(session: Any) -> None:
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.db").collect()
    session.sql(f"CREATE TABLE {SOURCE} (id INT, k INT, x DOUBLE) USING iceberg").collect()
    session.sql(f"INSERT INTO {SOURCE} VALUES {SOURCE_SEED}").collect()


def _latest_metadata(table_dir: Path) -> dict[str, Any] | None:
    metadata = table_dir / "metadata"
    hint = metadata / "version-hint.text"
    if hint.exists():
        candidate = metadata / f"v{hint.read_text(encoding='utf-8').strip()}.metadata.json"
        if candidate.exists():
            return json.loads(candidate.read_text(encoding="utf-8"))
    files = sorted(metadata.glob("*.metadata.json"), key=lambda path: path.stat().st_mtime)
    return json.loads(files[-1].read_text(encoding="utf-8")) if files else None


def _sort_orders(table_dir: Path) -> dict[str, Any] | None:
    meta = _latest_metadata(table_dir)
    if meta is None:
        return None
    names = {f["id"]: f["name"] for s in meta.get("schemas", []) for f in s.get("fields", [])}
    orders = [
        {
            "order-id": order.get("order-id"),
            "fields": [
                [
                    names.get(field.get("source-id"), field.get("source-id")),
                    field.get("transform"),
                    field.get("direction"),
                    field.get("null-order"),
                ]
                for field in order.get("fields", [])
            ],
        }
        for order in meta.get("sort-orders", [])
    ]
    return {"default-sort-order-id": meta.get("default-sort-order-id"), "sort-orders": orders}


def _local_path(location: str) -> str:
    return urlparse(location).path if location.startswith("file:") else location


def _keys_of(location: str) -> list[int | None]:
    return pq.read_table(_local_path(location), columns=["k"]).column("k").to_pylist()


def _files(session: Any, table: str) -> dict[str, Any] | None:
    try:
        listed = session.sql(f"SELECT file_path, sort_order_id FROM {table}.files").collect()
    except Exception:
        return None
    ordered = []
    unordered: list[int | None] = []
    for path, sort_order_id in listed:
        keys = _keys_of(str(path))
        if sort_order_id in (None, 0):
            unordered.extend(keys)
        else:
            ordered.append([int(sort_order_id), keys])
    return {
        "ordered": sorted(ordered, key=json.dumps),
        "unordered": sorted(unordered, key=lambda key: (key is not None, key or 0)),
    }


def _rows(session: Any, sql: str) -> list[list[str | None]] | None:
    try:
        return [
            [None if value is None else str(value) for value in row]
            for row in session.sql(sql).collect()
        ]
    except Exception:
        return None


def run_stored_cell(session: Any, warehouse: Path, name: str) -> dict[str, Any]:
    table = f"{CATALOG}.db.{name}"
    steps = []
    for step in STORED_CELLS[name]:
        text = step.replace("{t}", table).replace("{n}", f"db.{name}").replace("{c}", CATALOG)
        try:
            session.sql(text).collect()
            steps.append("ok")
        except Exception:
            steps.append("refused")
    return {
        "steps": steps,
        "sort": _sort_orders(warehouse / "db" / name),
        "files": _files(session, table),
        "rows": _rows(session, f"SELECT id, k, s FROM {table} ORDER BY id"),
    }


def run_view_cell(session: Any, name: str) -> dict[str, Any]:
    steps, read = VIEW_CELLS[name]
    try:
        for step in steps:
            session.sql(step).collect()
        rows = session.sql(read).collect()
    except Exception as error:
        return {"refused": " ".join(str(error).split())}
    return {"answer": [[None if value is None else str(value) for value in row] for row in rows]}


def all_cells(session: Any, warehouse: Path) -> dict[str, Any]:
    seed_source(session)
    answers: dict[str, Any] = {}
    for name in STORED_CELLS:
        answers[f"stored.{name}"] = run_stored_cell(session, warehouse, name)
    for name in VIEW_CELLS:
        answers[f"view-road.{name}"] = run_view_cell(session, name)
    return answers
