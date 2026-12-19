from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

REFUSED = "is refused: RePark plans only one WITH ROLLUP"
UNORDERED = "where no order of its grouping sets numbers grouping_id by the keys as written"
MISMATCH = "GROUPING_ID_COLUMN_MISMATCH"
S2 = "SELECT k, v, grouping_id() AS x, count(*) AS y FROM u GROUP BY "
S3 = "SELECT k, v, b, grouping_id() AS x, count(*) AS y FROM t3 GROUP BY "
S4 = "SELECT k, v, b, x, grouping_id() AS a, count(*) AS y FROM t GROUP BY "

READS = {
    "cube_then_rollup": (
        (S2 + "CUBE (k), ROLLUP (v)"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "rollup_then_cube": (
        (S2 + "ROLLUP (k), CUBE (v)"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "rollup_then_rollup": (
        (S2 + "ROLLUP (k), ROLLUP (v)"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "rollup_then_plain": (
        (S2 + "ROLLUP (v), k"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 2, 2),
            (2, 20, 0, 1),
            (2, None, 2, 1),
            (3, None, 0, 1),
            (3, None, 2, 1),
            (None, 10, 0, 1),
            (None, None, 2, 1),
        ],
    ),
    "rollup_k_then_plain": (
        (S2 + "ROLLUP (k), v"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "cube_then_plain": (
        (S2 + "CUBE (k), v"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "rollup_v_then_cube_k": (
        (S2 + "ROLLUP (v), CUBE (k)"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 2, 2),
            (2, 20, 0, 1),
            (2, None, 2, 1),
            (3, None, 0, 1),
            (3, None, 2, 1),
            (None, 10, 0, 1),
            (None, 10, 1, 2),
            (None, 20, 1, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "cube_then_sets": (
        (S2 + "CUBE (k), GROUPING SETS ((v), ())"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "rollup_then_sets": (
        (S2 + "ROLLUP (k), GROUPING SETS ((v), ())"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "sets_then_rollup": (
        (S2 + "GROUPING SETS ((k), ()), ROLLUP (v)"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "plain_then_rollup": (
        (S2 + "k, ROLLUP (v)"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, None, 1, 1),
        ],
    ),
    "three_cube_rollup_plain": (
        (S3 + "CUBE (k), ROLLUP (v), b"),
        [
            (1, 10, 100, 0, 1),
            (1, 20, None, 0, 1),
            (1, None, 100, 2, 1),
            (1, None, None, 2, 1),
            (2, 20, 200, 0, 1),
            (2, None, 200, 2, 1),
            (3, None, 300, 0, 1),
            (3, None, 300, 2, 1),
            (None, 10, 100, 0, 1),
            (None, 10, 100, 4, 2),
            (None, 20, 200, 4, 1),
            (None, 20, None, 4, 1),
            (None, None, 100, 2, 1),
            (None, None, 100, 6, 2),
            (None, None, 200, 6, 1),
            (None, None, 300, 4, 1),
            (None, None, 300, 6, 1),
            (None, None, None, 6, 1),
        ],
    ),
    "three_rollup_plain_cube": (
        (S3 + "ROLLUP (v), k, CUBE (b)"),
        [
            (1, 10, 100, 0, 1),
            (1, 10, None, 1, 1),
            (1, 20, None, 0, 1),
            (1, 20, None, 1, 1),
            (1, None, 100, 4, 1),
            (1, None, None, 4, 1),
            (1, None, None, 5, 2),
            (2, 20, 200, 0, 1),
            (2, 20, None, 1, 1),
            (2, None, 200, 4, 1),
            (2, None, None, 5, 1),
            (3, None, 300, 0, 1),
            (3, None, 300, 4, 1),
            (3, None, None, 1, 1),
            (3, None, None, 5, 1),
            (None, 10, 100, 0, 1),
            (None, 10, None, 1, 1),
            (None, None, 100, 4, 1),
            (None, None, None, 5, 1),
        ],
    ),
    "three_plain_rollup_cube": (
        (S3 + "k, ROLLUP (v), CUBE (b)"),
        [
            (1, 10, 100, 0, 1),
            (1, 10, None, 1, 1),
            (1, 20, None, 0, 1),
            (1, 20, None, 1, 1),
            (1, None, 100, 2, 1),
            (1, None, None, 2, 1),
            (1, None, None, 3, 2),
            (2, 20, 200, 0, 1),
            (2, 20, None, 1, 1),
            (2, None, 200, 2, 1),
            (2, None, None, 3, 1),
            (3, None, 300, 0, 1),
            (3, None, 300, 2, 1),
            (3, None, None, 1, 1),
            (3, None, None, 3, 1),
            (None, 10, 100, 0, 1),
            (None, 10, None, 1, 1),
            (None, None, 100, 2, 1),
            (None, None, None, 3, 1),
        ],
    ),
    "three_sets_plain_rollup": (
        (S3 + "GROUPING SETS ((k), ()), v, ROLLUP (b)"),
        [
            (1, 10, 100, 0, 1),
            (1, 10, None, 1, 1),
            (1, 20, None, 0, 1),
            (1, 20, None, 1, 1),
            (2, 20, 200, 0, 1),
            (2, 20, None, 1, 1),
            (3, None, 300, 0, 1),
            (3, None, None, 1, 1),
            (None, 10, 100, 0, 1),
            (None, 10, 100, 4, 2),
            (None, 10, None, 1, 1),
            (None, 10, None, 5, 2),
            (None, 20, 200, 4, 1),
            (None, 20, None, 4, 1),
            (None, 20, None, 5, 2),
            (None, None, 300, 4, 1),
            (None, None, None, 5, 1),
        ],
    ),
    "three_plain_then_sets": (
        (S3 + "b, GROUPING SETS ((k), (v))"),
        [
            (1, None, 100, 1, 1),
            (1, None, None, 1, 1),
            (2, None, 200, 1, 1),
            (3, None, 300, 1, 1),
            (None, 10, 100, 2, 2),
            (None, 20, 200, 2, 1),
            (None, 20, None, 2, 1),
            (None, None, 100, 1, 1),
            (None, None, 300, 2, 1),
        ],
    ),
    "three_wide_cube_then_rollup": (
        (S3 + "CUBE (k), ROLLUP (v, b)"),
        [
            (1, 10, 100, 0, 1),
            (1, 10, None, 1, 1),
            (1, 20, None, 0, 1),
            (1, 20, None, 1, 1),
            (1, None, None, 3, 2),
            (2, 20, 200, 0, 1),
            (2, 20, None, 1, 1),
            (2, None, None, 3, 1),
            (3, None, 300, 0, 1),
            (3, None, None, 1, 1),
            (3, None, None, 3, 1),
            (None, 10, 100, 0, 1),
            (None, 10, 100, 4, 2),
            (None, 10, None, 1, 1),
            (None, 10, None, 5, 2),
            (None, 20, 200, 4, 1),
            (None, 20, None, 4, 1),
            (None, 20, None, 5, 2),
            (None, None, 300, 4, 1),
            (None, None, None, 3, 1),
            (None, None, None, 5, 1),
            (None, None, None, 7, 5),
        ],
    ),
    "three_wide_rollup_then_cube": (
        (S3 + "ROLLUP (k, v), CUBE (b)"),
        [
            (1, 10, 100, 0, 1),
            (1, 10, None, 1, 1),
            (1, 20, None, 0, 1),
            (1, 20, None, 1, 1),
            (1, None, 100, 2, 1),
            (1, None, None, 2, 1),
            (1, None, None, 3, 2),
            (2, 20, 200, 0, 1),
            (2, 20, None, 1, 1),
            (2, None, 200, 2, 1),
            (2, None, None, 3, 1),
            (3, None, 300, 0, 1),
            (3, None, 300, 2, 1),
            (3, None, None, 1, 1),
            (3, None, None, 3, 1),
            (None, 10, 100, 0, 1),
            (None, 10, None, 1, 1),
            (None, None, 100, 2, 1),
            (None, None, 100, 6, 2),
            (None, None, 200, 6, 1),
            (None, None, 300, 6, 1),
            (None, None, None, 3, 1),
            (None, None, None, 6, 1),
            (None, None, None, 7, 5),
        ],
    ),
    "composite_rollup_unit": (
        (S3 + "ROLLUP ((k, v)), b"),
        [
            (1, 10, 100, 0, 1),
            (1, 20, None, 0, 1),
            (2, 20, 200, 0, 1),
            (3, None, 300, 0, 1),
            (None, 10, 100, 0, 1),
            (None, None, 100, 6, 2),
            (None, None, 200, 6, 1),
            (None, None, 300, 6, 1),
            (None, None, None, 6, 1),
        ],
    ),
    "composite_cube_unit": (
        (S3 + "CUBE ((k, v), b), ROLLUP (b)"),
        [
            (1, 10, 100, 0, 1),
            (1, 10, 100, 0, 1),
            (1, 10, 100, 0, 1),
            (1, 10, None, 1, 1),
            (1, 20, None, 0, 1),
            (1, 20, None, 0, 1),
            (1, 20, None, 0, 1),
            (1, 20, None, 1, 1),
            (2, 20, 200, 0, 1),
            (2, 20, 200, 0, 1),
            (2, 20, 200, 0, 1),
            (2, 20, None, 1, 1),
            (3, None, 300, 0, 1),
            (3, None, 300, 0, 1),
            (3, None, 300, 0, 1),
            (3, None, None, 1, 1),
            (None, 10, 100, 0, 1),
            (None, 10, 100, 0, 1),
            (None, 10, 100, 0, 1),
            (None, 10, None, 1, 1),
            (None, None, 100, 6, 2),
            (None, None, 100, 6, 2),
            (None, None, 100, 6, 2),
            (None, None, 200, 6, 1),
            (None, None, 200, 6, 1),
            (None, None, 200, 6, 1),
            (None, None, 300, 6, 1),
            (None, None, 300, 6, 1),
            (None, None, 300, 6, 1),
            (None, None, None, 6, 1),
            (None, None, None, 6, 1),
            (None, None, None, 6, 1),
            (None, None, None, 7, 5),
        ],
    ),
    "four_cube_plain_rollup": (
        (S4 + "CUBE (k), v, ROLLUP (b, x)"),
        [
            (1, 10, 100, 7, 0, 1),
            (1, 10, 100, None, 1, 1),
            (1, 10, None, None, 3, 1),
            (1, 20, None, 7, 0, 1),
            (1, 20, None, None, 1, 1),
            (1, 20, None, None, 3, 1),
            (2, 20, 200, None, 0, 1),
            (2, 20, 200, None, 1, 1),
            (2, 20, None, None, 3, 1),
            (3, None, 300, 8, 0, 1),
            (3, None, 300, None, 1, 1),
            (3, None, None, None, 3, 1),
            (None, 10, 100, 7, 8, 1),
            (None, 10, 100, 8, 0, 1),
            (None, 10, 100, 8, 8, 1),
            (None, 10, 100, None, 1, 1),
            (None, 10, 100, None, 9, 2),
            (None, 10, None, None, 11, 2),
            (None, 10, None, None, 3, 1),
            (None, 20, 200, None, 8, 1),
            (None, 20, 200, None, 9, 1),
            (None, 20, None, 7, 8, 1),
            (None, 20, None, None, 11, 2),
            (None, 20, None, None, 9, 1),
            (None, None, 300, 8, 8, 1),
            (None, None, 300, None, 9, 1),
            (None, None, None, None, 11, 1),
        ],
    ),
    "four_plain_then_sets": (
        (S4 + "x, GROUPING SETS ((k, b), (v))"),
        [
            (1, None, 100, 7, 1, 1),
            (1, None, None, 7, 1, 1),
            (2, None, 200, None, 1, 1),
            (3, None, 300, 8, 1, 1),
            (None, 10, None, 7, 6, 1),
            (None, 10, None, 8, 6, 1),
            (None, 20, None, 7, 6, 1),
            (None, 20, None, None, 6, 1),
            (None, None, 100, 8, 1, 1),
            (None, None, None, 8, 6, 1),
        ],
    ),
    "expression_key_in_rollup": (
        (
            "SELECT k % 2 AS a, v, grouping_id() AS x, count(*) AS y FROM "
            "u GROUP BY ROLLUP (k % 2), v"
        ),
        [
            (0, 20, 0, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "expression_key_plain": (
        ("SELECT k % 2 AS a, v, grouping_id() AS x, count(*) AS y FROM u GROUP BY CUBE (v), k % 2"),
        [
            (0, 20, 0, 1),
            (0, None, 2, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 0, 1),
            (1, None, 2, 3),
            (None, 10, 0, 1),
            (None, None, 2, 1),
        ],
    ),
    "qualified_key": (
        ("SELECT u.k, v, grouping_id() AS x, count(*) AS y FROM u GROUP BY ROLLUP (u.k), v"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "plain_key_in_rollup": (
        (S2 + "k, ROLLUP (k, v)"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, None, 1, 1),
            (None, None, 1, 1),
        ],
    ),
    "key_in_rollup_and_cube": (
        (S2 + "ROLLUP (k, v), CUBE (v)"),
        [
            (1, 10, 0, 1),
            (1, 10, 0, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, 20, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, 20, 0, 1),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 0, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "key_in_cube_and_rollup": (
        (S2 + "ROLLUP (v), CUBE (k, v)"),
        [
            (1, 10, 0, 1),
            (1, 10, 0, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, 20, 0, 1),
            (1, 20, 0, 1),
            (1, None, 2, 2),
            (2, 20, 0, 1),
            (2, 20, 0, 1),
            (2, 20, 0, 1),
            (2, None, 2, 1),
            (3, None, 0, 1),
            (3, None, 0, 1),
            (3, None, 0, 1),
            (3, None, 2, 1),
            (None, 10, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 1, 2),
            (None, 10, 1, 2),
            (None, 10, 1, 2),
            (None, 20, 1, 2),
            (None, 20, 1, 2),
            (None, 20, 1, 2),
            (None, None, 1, 1),
            (None, None, 1, 1),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "position_key": (
        (S2 + "1, ROLLUP (v)"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, None, 1, 1),
        ],
    ),
    "positions_inside_and_out": (
        (S2 + "ROLLUP (2), 1"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 2, 2),
            (2, 20, 0, 1),
            (2, None, 2, 1),
            (3, None, 0, 1),
            (3, None, 2, 1),
            (None, 10, 0, 1),
            (None, None, 2, 1),
        ],
    ),
    "alias_spelled_hive_grouping_id": (
        "SELECT k, v, count(*) AS grouping__id FROM u GROUP BY ROLLUP (k), v",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "alias_spelled_grouping_id": (
        "SELECT k, v, count(*) AS grouping_id FROM u GROUP BY ROLLUP (k), v",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "alias_spelled_upper_beside_sets": (
        "SELECT k, v, count(*) AS GROUPING_ID FROM u GROUP BY GROUPING SETS ((k), (v)), k",
        [
            (1, 10, 1),
            (1, 20, 1),
            (1, None, 2),
            (2, 20, 1),
            (2, None, 1),
            (3, None, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, None, 1),
        ],
    ),
    "alias_spelled_grouping_id_in_a_cte": (
        (
            "WITH c AS (SELECT k, v, count(*) AS grouping_id FROM u GROUP BY ROLLUP (k), v) "
            "SELECT * FROM c"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "alias_spelled_grouping_id_over_cube_and_rollup": (
        "SELECT k, v, count(*) AS grouping_id FROM u GROUP BY CUBE (k), ROLLUP (v)",
        [
            (1, 10, 1),
            (1, 20, 1),
            (1, None, 2),
            (2, 20, 1),
            (2, None, 1),
            (3, None, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
            (None, None, 1),
            (None, None, 5),
        ],
    ),
}


REFUSED_READS = {
    "sets_without_an_order": (S3 + "GROUPING SETS ((k), (v)), b", UNORDERED),
    "wide_sets_without_an_order": (S4 + "GROUPING SETS ((k, b), (v)), x", UNORDERED),
    "select_alias_key": (
        "SELECT k AS a, v, grouping_id() AS x, count(*) AS y FROM u GROUP BY ROLLUP (a), v",
        "names a select-list alias",
    ),
    "two_spellings_of_one_key": (S2 + "ROLLUP (k), v, CAST(k AS INT)", "written differently"),
    "hive_select_alias_key": (
        "SELECT k AS a, v, grouping_id() AS x, count(*) AS y FROM u "
        "GROUP BY a, v GROUPING SETS ((a), (a, v))",
        "names a select-list alias",
    ),
    "hive_two_spellings_of_one_key": (
        S2 + "k, v GROUPING SETS ((k, v), (CAST(k AS INT)))",
        "written differently",
    ),
}

SPARK_REFUSES = {
    "keys_in_another_order": (
        "SELECT k, v, grouping_id(v, k) AS x, count(*) AS y FROM u GROUP BY ROLLUP (k), v",
        MISMATCH,
    ),
    "keys_in_another_order_cube": (
        "SELECT k, v, grouping_id(v, k) AS x, count(*) AS y FROM u GROUP BY CUBE (k), ROLLUP (v)",
        MISMATCH,
    ),
    "one_key_of_two": (
        "SELECT k, v, grouping_id(k) AS x, count(*) AS y FROM u GROUP BY ROLLUP (k), v",
        MISMATCH,
    ),
    "a_list_beside_with_rollup": (S2 + "CUBE (k), v WITH ROLLUP", REFUSED),
    "a_hive_grouping_id_called_as_a_function": (
        "SELECT k, v, grouping__id() AS g, count(*) AS y FROM u GROUP BY ROLLUP (k), v",
        "UNRESOLVED_ROUTINE",
    ),
    "a_qualified_hive_grouping_id": (
        "SELECT k, v, u.grouping__id AS g, count(*) AS y FROM u GROUP BY ROLLUP (k), v",
        "UNRESOLVED_COLUMN",
    ),
}


WORD_TABLES = (
    "CREATE TABLE u (k INT, v INT) USING iceberg",
    "INSERT INTO u VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
    "CREATE TABLE t2 (k INT, grouping_id INT) USING iceberg",
    "INSERT INTO t2 VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
    "CREATE TABLE t3 (k INT, grouping__id INT) USING iceberg",
    "INSERT INTO t3 VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
    "CREATE TABLE s (k INT, x STRUCT<grouping_id: INT, grouping__id: INT>) USING iceberg",
    "INSERT INTO s VALUES "
    "(1, named_struct('grouping_id', 10, 'grouping__id', 10)), "
    "(1, named_struct('grouping_id', 20, 'grouping__id', 20)), "
    "(NULL, named_struct('grouping_id', 10, 'grouping__id', 10)), "
    "(2, named_struct('grouping_id', 20, 'grouping__id', 20)), "
    "(3, named_struct('grouping_id', CAST(NULL AS INT), 'grouping__id', CAST(NULL AS INT)))",
)


WORDS = {
    "no_call_grouping_id_as_an_implicit_select_alias": (
        "SELECT k, v, count(*) grouping_id FROM u GROUP BY CUBE (k), ROLLUP (v)",
        [
            (1, 10, 1),
            (1, 20, 1),
            (1, None, 2),
            (2, 20, 1),
            (2, None, 1),
            (3, None, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
            (None, None, 1),
            (None, None, 5),
        ],
    ),
    "no_call_grouping_id_as_a_table_alias": (
        (
            "SELECT grouping_id.k, v, count(*) AS y FROM u AS grouping_id GROUP BY ROLLUP "
            "(grouping_id.k), v"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping_id_as_a_table_alias_with_columns": (
        "SELECT a, b, count(*) AS y FROM u AS grouping_id (a, b) GROUP BY ROLLUP (a), b",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping_id_as_a_cte_name": (
        (
            "WITH grouping_id AS (SELECT k, v FROM u) SELECT k, v, count(*) AS y FROM grouping_id "
            "GROUP BY ROLLUP (k), v"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping_id_as_a_table_column": (
        "SELECT k, grouping_id, count(*) AS y FROM t2 GROUP BY ROLLUP (k), grouping_id",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping_id_as_a_struct_field": (
        "SELECT k, x.grouping_id, count(*) AS y FROM s GROUP BY ROLLUP (k), x.grouping_id",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping_id_as_a_string_literal": (
        "SELECT k, v, 'grouping_id' AS a, count(*) AS y FROM u GROUP BY ROLLUP (k), v",
        [
            (1, 10, 'grouping_id', 1),
            (1, 20, 'grouping_id', 1),
            (2, 20, 'grouping_id', 1),
            (3, None, 'grouping_id', 1),
            (None, 10, 'grouping_id', 1),
            (None, 10, 'grouping_id', 2),
            (None, 20, 'grouping_id', 2),
            (None, None, 'grouping_id', 1),
        ],
    ),
    "no_call_grouping_id_as_a_comment": (
        (
            "SELECT k, v, count(*) AS y /* grouping_id() */ FROM u GROUP BY ROLLUP (k), v -- "
            "grouping_id"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_select_alias": (
        "SELECT k, v, grouping_id() AS g, count(*) AS grouping_id FROM u GROUP BY ROLLUP (k), v",
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_table_alias": (
        (
            "SELECT grouping_id.k, v, grouping_id() AS g, count(*) AS y FROM u AS grouping_id "
            "GROUP BY ROLLUP (grouping_id.k), v"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_table_alias_with_columns": (
        (
            "SELECT a, b, grouping_id() AS g, count(*) AS y FROM u AS grouping_id (a, b) GROUP BY "
            "ROLLUP (a), b"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_cte_name": (
        (
            "WITH grouping_id AS (SELECT k, v FROM u) SELECT k, v, grouping_id() AS g, count(*) "
            "AS y FROM grouping_id GROUP BY ROLLUP (k), v"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_table_column": (
        (
            "SELECT k, grouping_id, grouping_id() AS g, count(*) AS y FROM t2 GROUP BY ROLLUP "
            "(k), grouping_id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_struct_field": (
        (
            "SELECT k, x.grouping_id, grouping_id() AS g, count(*) AS y FROM s GROUP BY ROLLUP "
            "(k), x.grouping_id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_string_literal": (
        (
            "SELECT k, v, 'grouping_id' AS a, grouping_id() AS g, count(*) AS y FROM u GROUP BY "
            "ROLLUP (k), v"
        ),
        [
            (1, 10, 'grouping_id', 0, 1),
            (1, 20, 'grouping_id', 0, 1),
            (2, 20, 'grouping_id', 0, 1),
            (3, None, 'grouping_id', 0, 1),
            (None, 10, 'grouping_id', 0, 1),
            (None, 10, 'grouping_id', 2, 2),
            (None, 20, 'grouping_id', 2, 2),
            (None, None, 'grouping_id', 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_comment": (
        (
            "SELECT k, v, grouping_id() AS g, count(*) AS y /* grouping_id() */ FROM u GROUP BY "
            "ROLLUP (k), v -- grouping_id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "no_call_grouping__id_as_an_implicit_select_alias": (
        "SELECT k, v, count(*) grouping__id FROM u GROUP BY CUBE (k), ROLLUP (v)",
        [
            (1, 10, 1),
            (1, 20, 1),
            (1, None, 2),
            (2, 20, 1),
            (2, None, 1),
            (3, None, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
            (None, None, 1),
            (None, None, 5),
        ],
    ),
    "no_call_grouping__id_as_a_table_alias": (
        (
            "SELECT grouping__id.k, v, count(*) AS y FROM u AS grouping__id GROUP BY ROLLUP "
            "(grouping__id.k), v"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping__id_as_a_table_alias_with_columns": (
        "SELECT a, b, count(*) AS y FROM u AS grouping__id (a, b) GROUP BY ROLLUP (a), b",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping__id_as_a_cte_name": (
        (
            "WITH grouping__id AS (SELECT k, v FROM u) SELECT k, v, count(*) AS y FROM "
            "grouping__id GROUP BY ROLLUP (k), v"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping__id_as_a_table_column": (
        "SELECT k, grouping__id, count(*) AS y FROM t3 GROUP BY ROLLUP (k), grouping__id",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping__id_as_a_struct_field": (
        "SELECT k, x.grouping__id, count(*) AS y FROM s GROUP BY ROLLUP (k), x.grouping__id",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping__id_as_a_string_literal": (
        "SELECT k, v, 'grouping__id' AS a, count(*) AS y FROM u GROUP BY ROLLUP (k), v",
        [
            (1, 10, 'grouping__id', 1),
            (1, 20, 'grouping__id', 1),
            (2, 20, 'grouping__id', 1),
            (3, None, 'grouping__id', 1),
            (None, 10, 'grouping__id', 1),
            (None, 10, 'grouping__id', 2),
            (None, 20, 'grouping__id', 2),
            (None, None, 'grouping__id', 1),
        ],
    ),
    "no_call_grouping__id_as_a_comment": (
        (
            "SELECT k, v, count(*) AS y /* grouping__id() */ FROM u GROUP BY ROLLUP (k), v -- "
            "grouping__id"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_select_alias": (
        "SELECT k, v, grouping_id() AS g, count(*) AS grouping__id FROM u GROUP BY ROLLUP (k), v",
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_table_alias": (
        (
            "SELECT grouping__id.k, v, grouping_id() AS g, count(*) AS y FROM u AS grouping__id "
            "GROUP BY ROLLUP (grouping__id.k), v"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_table_alias_with_columns": (
        (
            "SELECT a, b, grouping_id() AS g, count(*) AS y FROM u AS grouping__id (a, b) GROUP "
            "BY ROLLUP (a), b"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_cte_name": (
        (
            "WITH grouping__id AS (SELECT k, v FROM u) SELECT k, v, grouping_id() AS g, count(*) "
            "AS y FROM grouping__id GROUP BY ROLLUP (k), v"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_table_column": (
        (
            "SELECT k, grouping__id, grouping_id() AS g, count(*) AS y FROM t3 GROUP BY ROLLUP "
            "(k), grouping__id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_struct_field": (
        (
            "SELECT k, x.grouping__id, grouping_id() AS g, count(*) AS y FROM s GROUP BY ROLLUP "
            "(k), x.grouping__id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_string_literal": (
        (
            "SELECT k, v, 'grouping__id' AS a, grouping_id() AS g, count(*) AS y FROM u GROUP BY "
            "ROLLUP (k), v"
        ),
        [
            (1, 10, 'grouping__id', 0, 1),
            (1, 20, 'grouping__id', 0, 1),
            (2, 20, 'grouping__id', 0, 1),
            (3, None, 'grouping__id', 0, 1),
            (None, 10, 'grouping__id', 0, 1),
            (None, 10, 'grouping__id', 2, 2),
            (None, 20, 'grouping__id', 2, 2),
            (None, None, 'grouping__id', 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_comment": (
        (
            "SELECT k, v, grouping_id() AS g, count(*) AS y /* grouping__id() */ FROM u GROUP BY "
            "ROLLUP (k), v -- grouping__id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("grouping-id-mixed-list")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.ns").collect()
    spark.sql("USE hc.ns").collect()
    yield spark
    spark.stop()


def seed(spark: Any, mode: str = "copy-on-write") -> None:
    props = (
        " TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    for statement in (
        "CREATE TABLE u (k INT, v INT) USING iceberg",
        "INSERT INTO u VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
        "CREATE TABLE t3 (k INT, v INT, b INT) USING iceberg",
        "INSERT INTO t3 VALUES (1, 10, 100), (1, 20, NULL), (NULL, 10, 100), (2, 20, 200), "
        "(3, NULL, 300)",
        "CREATE TABLE t (k INT, v INT, b INT, x INT) USING iceberg",
        "INSERT INTO t VALUES (1, 10, 100, 7), (1, 20, NULL, 7), (NULL, 10, 100, 8), "
        "(2, 20, 200, NULL), (3, NULL, 300, 8)",
        f"CREATE TABLE tgt (k INT, v INT, x BIGINT, y BIGINT) USING iceberg{props}",
        "INSERT INTO tgt VALUES (1, 1, 1, 1), (2, 2, 2, 2)",
    ):
        spark.sql(statement).collect()


def seed_words(spark: Any) -> None:
    for statement in WORD_TABLES:
        spark.sql(statement).collect()


def ordered(rows: Any) -> list[tuple[Any, ...]]:
    return sorted((tuple(row) for row in rows), key=repr)


@pytest.mark.parametrize("key", sorted(READS))
def test_grouping_id_over_a_mixed_list_numbers_its_keys_as_written(session: Any, key: str) -> None:
    sql, spark_rows = READS[key]
    seed(session)
    assert ordered(session.sql(sql).collect()) == spark_rows


@pytest.mark.parametrize("key", sorted(REFUSED_READS))
def test_a_mixed_list_it_cannot_number_as_written_is_refused(session: Any, key: str) -> None:
    sql, shape = REFUSED_READS[key]
    seed(session)
    with pytest.raises(Exception, match=shape):
        session.sql(sql).collect()


@pytest.mark.parametrize("key", sorted(SPARK_REFUSES))
def test_what_spark_refuses_stays_refused(session: Any, key: str) -> None:
    sql, error = SPARK_REFUSES[key]
    seed(session)
    with pytest.raises(Exception, match=error):
        session.sql(sql).collect()


@pytest.mark.parametrize("key", sorted(WORDS))
def test_a_word_spelled_grouping_id_answers_as_spark_with_or_without_a_call(
    session: Any, key: str
) -> None:
    sql, spark_rows = WORDS[key]
    seed_words(session)
    assert ordered(session.sql(sql).collect()) == spark_rows
