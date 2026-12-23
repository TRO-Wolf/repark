from __future__ import annotations

import argparse
from pathlib import Path

from repark import ReparkSession

HASH = "CAST((id * 2654435761 + 104729) % 4294967291 AS BIGINT)"
QUERY = f"""
SELECT id AS o_orderkey,
       {HASH} % 1500000 AS o_custkey,
       substr('FOP', CAST({HASH} % 3 AS INT) + 1, 1) AS o_orderstatus,
       CAST(CAST({HASH} % 50000000 AS DECIMAL(15,2)) / 100 AS DECIMAL(15,2)) AS o_totalprice,
       date_add(DATE'1992-01-01', CAST({HASH} % 2406 AS INT)) AS o_orderdate,
       concat(CAST({HASH} % 5 + 1 AS STRING), '-PRIORITY') AS o_orderpriority,
       concat('Clerk#', lpad(CAST({HASH} % 10000 AS STRING), 9, '0')) AS o_clerk,
       CAST(0 AS INT) AS o_shippriority,
       concat(md5(CAST(id AS STRING)), ' ', md5(CAST(id + 1 AS STRING))) AS o_comment
FROM range({{rows}})
"""


def main() -> int:
    """Write the orders-shaped source that both engines of the DML cells read."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=15_000_000)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    session = ReparkSession.builder.appName("gen-orders").getOrCreate()
    frame = session.sql(QUERY.format(rows=args.rows))
    frame.write.parquet(str(args.out), mode="error", compression="zstd")
    count = session.read.parquet(str(args.out)).count()
    session.stop()
    print(args.out.name, count)
    return 0 if count == args.rows else 1


if __name__ == "__main__":
    raise SystemExit(main())
