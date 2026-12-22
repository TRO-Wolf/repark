from __future__ import annotations

import pytest
from _catalog_matrix import PARTS, cells_of, unexplained

from repark_parity.icematrix.cells import load_cells


@pytest.mark.parametrize("part", PARTS["ddl"])
def test_every_cell_answers_as_on_the_local_catalog_or_as_registered(part: str) -> None:
    assert unexplained(part) == []


def test_every_cell_of_every_family_is_in_exactly_one_part() -> None:
    planned = [cell["id"] for parts in PARTS.values() for part in parts for cell in cells_of(part)]
    assert sorted(planned) == sorted(cell["id"] for cell in load_cells())
