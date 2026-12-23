from __future__ import annotations

import random
from typing import Any

SEED = 20261223
SEQUENCES = 40
COPIED_FROM = 1000
COLUMNS = "id, v, p, _row_id, _last_updated_sequence_number, _file, _pos"
USER_COLUMNS = "id, v, p"
PARTS = ("a", "b", "c")


def _values(rows: list[tuple[int, str, str]]) -> str:
    return ", ".join(f"({row_id}, '{v}', '{p}')" for row_id, v, p in rows)


def _create(name: str, version: int, mode: str, partitioned: bool) -> str:
    part = "PARTITIONED BY (p) " if partitioned else ""
    return (
        f"CREATE TABLE {name} (id BIGINT, v STRING, p STRING) USING iceberg {part}"
        f"TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='{mode}', "
        f"'write.update.mode'='{mode}', 'write.merge.mode'='{mode}')"
    )


class _Ids:
    def __init__(self, rng: random.Random) -> None:
        self.rng = rng
        self.live: list[int] = []
        self.next = 1

    def fresh(self, count: int) -> list[tuple[int, str, str]]:
        rows = []
        for _ in range(count):
            rows.append((self.next, f"n{self.next}", self.rng.choice(PARTS)))
            self.live.append(self.next)
            self.next += self.rng.choice((1, 1, 2))
        return rows

    def some(self) -> int:
        return self.rng.choice(self.live) if self.live else 0


def _step(rng: random.Random, ids: _Ids, step: int, copied: bool) -> tuple[str, bool]:
    kinds = ["insert", "update", "update_mod", "delete", "merge", "merge_delete"]
    if not copied:
        kinds.append("copy")
    kind = rng.choice(kinds)
    if kind == "insert":
        return f"INSERT INTO {{T}} VALUES {_values(ids.fresh(rng.randint(1, 3)))}", False
    if kind == "update":
        return f"UPDATE {{T}} SET v = 'u{step}' WHERE id = {ids.some()}", False
    if kind == "update_mod":
        return f"UPDATE {{T}} SET v = 'w{step}' WHERE id % 3 = {rng.randint(0, 2)}", False
    if kind == "delete":
        return f"DELETE FROM {{T}} WHERE id = {ids.some()}", False
    if kind == "merge":
        source = [(ids.some(), f"m{step}", rng.choice(PARTS)), *ids.fresh(1)]
        return (
            f"MERGE INTO {{T}} t USING (SELECT * FROM VALUES {_values(source)} AS s(id, v, p)) s "
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v "
            "WHEN NOT MATCHED THEN INSERT *"
        ), False
    if kind == "merge_delete":
        return (
            f"MERGE INTO {{T}} t USING (SELECT {ids.some()} AS id) s ON t.id = s.id "
            "WHEN MATCHED THEN DELETE"
        ), False
    return (
        f"INSERT INTO {{T}} SELECT id + {COPIED_FROM}, v, p FROM {{T}} WHERE id % 2 = {step % 2}",
        True,
    )


def sequences(seed: int = SEED, count: int = SEQUENCES) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    made = []
    for number in range(count):
        mode = ("copy-on-write", "merge-on-read")[number % 2]
        partitioned = number % 4 >= 2
        upgrade = number % 8 >= 4
        ids = _Ids(rng)
        setup = [
            _create("{T}", 2 if upgrade else 3, mode, partitioned),
            f"INSERT INTO {{T}} VALUES {_values(ids.fresh(rng.randint(3, 6)))}",
        ]
        if upgrade:
            if rng.random() < 0.5:
                setup.append(f"UPDATE {{T}} SET v = 'v2' WHERE id = {ids.some()}")
            if rng.random() < 0.5:
                setup.append(f"INSERT INTO {{T}} VALUES {_values(ids.fresh(2))}")
            setup.append("ALTER TABLE {T} SET TBLPROPERTIES ('format-version'='3')")
        steps = []
        copied = False
        for step in range(rng.randint(4, 7)):
            statement, copies = _step(rng, ids, step, copied)
            copied = copied or copies
            steps.append(statement)
        made.append(
            {
                "name": f"s{number:02d}",
                "mode": mode,
                "partitioned": partitioned,
                "upgrade": upgrade,
                "setup": setup,
                "steps": steps,
            }
        )
    return made


def _rows(session: Any, sql: str) -> list[list[Any]]:
    rows = sorted((list(row) for row in session.sql(sql).collect()), key=lambda row: row[0])
    files: dict[str, int] = {}
    for row in rows:
        row[5] = files.setdefault(row[5], len(files))
    return rows


def run(session: Any, namespace: str, sequence: dict[str, Any]) -> dict[str, Any]:
    table = f"{namespace}.{sequence['name']}"
    for statement in sequence["setup"]:
        session.sql(statement.replace("{T}", table)).collect()
    states = [_rows(session, f"SELECT {COLUMNS} FROM {table}")]
    errors: list[str | None] = []
    for statement in sequence["steps"]:
        try:
            session.sql(statement.replace("{T}", table)).collect()
            errors.append(None)
        except Exception as error:
            errors.append(type(error).__name__)
        states.append(_rows(session, f"SELECT {COLUMNS} FROM {table}"))
    return {"states": states, "errors": errors}
