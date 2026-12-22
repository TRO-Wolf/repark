from __future__ import annotations

import pytest
from _catalog_matrix import PARTS, unexplained


@pytest.mark.parametrize("part", PARTS["read_2"])
def test_every_cell_answers_as_on_the_local_catalog_or_as_registered(part: str) -> None:
    assert unexplained(part) == []
