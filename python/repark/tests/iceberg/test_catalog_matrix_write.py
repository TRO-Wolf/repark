from __future__ import annotations

import pytest
from _catalog_matrix import unexplained

PARTS = (*(f"write#{share}/3" for share in range(3)), "deep dfmerge", "edge extra misc codec")


@pytest.mark.parametrize("part", PARTS)
def test_every_cell_answers_as_on_the_local_catalog_or_as_registered(part: str) -> None:
    assert unexplained(part) == []
