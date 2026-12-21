"""Exercise the pinned Spark Iceberg runtime setup offline."""

import hashlib
import http.client
import io
import urllib.error
from pathlib import Path
from unittest.mock import Mock

import pytest

from repark_parity.safety import prepare

_RUNTIME = b"pinned Iceberg test fixture"


@pytest.fixture
def fetch(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Replace network calls and use a fixture-specific digest."""
    fake = Mock()
    monkeypatch.setattr(prepare.urllib.request, "urlopen", fake)
    monkeypatch.setattr(prepare, "JAR_DIGEST", hashlib.sha256(_RUNTIME).hexdigest())
    return fake


@pytest.mark.parametrize(
    "failure",
    [
        urllib.error.HTTPError("https://example.org", 429, "rate limited", {}, None),
        TimeoutError(),
        http.client.IncompleteRead(b"short"),
    ],
)
def test_recover_from_download_failure(tmp_path: Path, fetch: Mock, failure: Exception) -> None:
    """Recover a pinned jar from the mirror once and reuse the verified result offline."""
    fetch.side_effect = [failure, io.BytesIO(_RUNTIME)]
    path = tmp_path / "new" / "test.jar"
    prepare.prepare(path)
    prepare.prepare(path)
    assert path.read_bytes() == _RUNTIME
    first, second = fetch.call_args_list
    assert first.args[0].startswith("https://repo.maven.apache.org/maven2/")
    assert second.args[0].startswith(
        "https://maven-central.storage-download.googleapis.com/maven2/"
    )
    assert first.args[0].split("/maven2/")[1] == second.args[0].split("/maven2/")[1]
    assert 0 < first.kwargs["timeout"] == second.kwargs["timeout"] <= 60


@pytest.mark.parametrize("existing", [True, False])
def test_do_not_replace_untrusted_runtime(tmp_path: Path, fetch: Mock, existing: bool) -> None:
    """Do not retry or install an artifact with the wrong digest."""
    path = tmp_path / "test.jar"
    if existing:
        path.write_bytes(b"old")
    fetch.side_effect = [io.BytesIO(b"wrong"), io.BytesIO(_RUNTIME)]
    with pytest.raises(ValueError, match="digest"):
        prepare.prepare(path)
    assert fetch.call_count == int(not existing)
    if existing:
        assert path.read_bytes() == b"old"
    else:
        assert not path.exists()


def test_unavailable_repositories(tmp_path: Path, fetch: Mock) -> None:
    """Stop on exhaustion without leaving a partial file."""
    fetch.side_effect = TimeoutError()
    with pytest.raises(RuntimeError, match="pinned Iceberg"):
        prepare.prepare(tmp_path / "test.jar")
    assert fetch.call_count == 2
    assert not list(tmp_path.iterdir())
