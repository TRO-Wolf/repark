from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import _stand_in

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests
from repark_parity.icematrix.services import offline, service_session

KINDS = ("glue", "s3tables")


@contextmanager
def opened(
    service: _stand_in.StandIn, kind: str
) -> Iterator[tuple[ReparkSession, _stand_in.StandIn]]:
    try:
        with offline(service):
            yield service_session(_stand_in, service, kind), service
        assert service.unknown == []
    finally:
        _reset_active_session_for_tests()
        service.close()


@contextmanager
def stand_in(root: Path, kind: str) -> Iterator[tuple[ReparkSession, _stand_in.StandIn]]:
    with opened(_stand_in.StandIn(root), kind) as pair:
        yield pair


def numbers(session: ReparkSession, table: str = "sc.ns.t") -> list[int]:
    return sorted(row[0] for row in session.sql(f"SELECT id FROM {table}").collect())
