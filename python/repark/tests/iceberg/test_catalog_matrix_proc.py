from __future__ import annotations

import pytest
from _catalog_matrix import unexplained

PARTS = (*(f"proc#{share}/5" for share in range(5)), "local")


@pytest.mark.parametrize("part", PARTS)
def test_every_cell_answers_as_on_the_local_catalog_or_as_registered(part: str) -> None:
    assert unexplained(part) == []
