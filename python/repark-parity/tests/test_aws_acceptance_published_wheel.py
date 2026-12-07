from __future__ import annotations

import hashlib
import importlib.util
import io
import sys
import zipfile
from pathlib import Path
from types import ModuleType

import pytest

REPO = Path(__file__).resolve().parents[3]
SCRIPT = REPO / "scripts" / "aws_acceptance_published_wheel.py"
RUNNER = ((3, 12), "x86_64")


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("aws_acceptance_published_wheel", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


published = _load()
WORKSPACE = published.workspace_version(REPO / "Cargo.toml")


def _wheel_bytes(version: str, name: str = "repark") -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        info = zipfile.ZipInfo(f"{name}-{version}.dist-info/METADATA", (2026, 1, 1, 0, 0, 0))
        archive.writestr(info, f"Metadata-Version: 2.4\nName: {name}\nVersion: {version}\n")
    return buffer.getvalue()


def _filename(version: str, tags: str = "cp312-abi3-manylinux_2_28_x86_64") -> str:
    return f"repark-{version}-{tags}.whl"


GOOD = _wheel_bytes("1.5.10")
GOOD_SHA = hashlib.sha256(GOOD).hexdigest()


class Index:
    def __init__(self, files: dict[str, bytes], status: int = 0) -> None:
        self.files = files
        self.status = status
        self.commands: list[list[str]] = []

    def __call__(self, command: list[str]) -> int:
        self.commands.append(command)
        dest = Path(command[command.index("--dest") + 1])
        for filename, content in self.files.items():
            (dest / filename).write_bytes(content)
        return self.status


def _cargo(tmp_path: Path, version: str = "1.5.10") -> Path:
    path = tmp_path / "Cargo.toml"
    path.write_text(f'[workspace.package]\nversion = "{version}"\n', encoding="utf-8")
    return path


def _fetch(tmp_path: Path, index: Index, version: str = "1.5.10", sha: str = GOOD_SHA) -> Path:
    return published.fetch(version, sha, tmp_path / "wheel", _cargo(tmp_path), index, RUNNER)


def test_the_workspace_version_is_read_from_the_root_manifest() -> None:
    assert published.RELEASE.fullmatch(WORKSPACE), WORKSPACE


def test_the_pinned_wheel_of_the_workspace_version_is_accepted(tmp_path: Path) -> None:
    index = Index({_filename("1.5.10"): GOOD})
    assert _fetch(tmp_path, index) == tmp_path / "wheel" / _filename("1.5.10")
    (command,) = index.commands
    assert command[1:5] == ["-m", "pip", "download", "--no-deps"]
    assert command[command.index("--only-binary") + 1] == ":all:"
    assert command[command.index("--index-url") + 1] == "https://pypi.org/simple/"
    assert command[-1] == "repark==1.5.10"


@pytest.mark.parametrize(
    ("version", "sha", "message"),
    [
        ("", GOOD_SHA, r"must be X\.Y\.Z"),
        ("1.5", GOOD_SHA, r"must be X\.Y\.Z"),
        ("1.5.10rc1", GOOD_SHA, r"must be X\.Y\.Z"),
        ("1.5.10 ", GOOD_SHA, r"must be X\.Y\.Z"),
        ("1.5.10;true", GOOD_SHA, r"must be X\.Y\.Z"),
        ("1.5.10", "", "SHA-256 must be 64"),
        ("1.5.10", GOOD_SHA[:63], "SHA-256 must be 64"),
        ("1.5.10", GOOD_SHA.upper(), "SHA-256 must be 64"),
        ("1.5.10", f"{GOOD_SHA} ", "SHA-256 must be 64"),
        ("1.5.9", GOOD_SHA, r"not the workspace version 1\.5\.10"),
    ],
)
def test_a_bad_version_or_hash_is_refused_before_the_index(
    tmp_path: Path, version: str, sha: str, message: str
) -> None:
    index = Index({_filename("1.5.10"): GOOD})
    with pytest.raises(RuntimeError, match=message):
        _fetch(tmp_path, index, version, sha)
    assert index.commands == []


@pytest.mark.parametrize(
    ("files", "status", "message"),
    [
        ({}, 1, "could not download"),
        ({}, 0, "found 0"),
        ({_filename("1.5.10"): GOOD, _filename("1.5.10", "py3-none-any"): GOOD}, 0, "found 2"),
        ({_filename("1.5.10"): _wheel_bytes("1.5.10", "evilpkg")}, 0, "SHA-256"),
        ({_filename("1.5.10"): _wheel_bytes("1.5.9")}, 0, "SHA-256"),
        ({_filename("1.5.10", "cp312-abi3-macosx_11_0_arm64"): GOOD}, 0, "not a wheel for"),
        ({_filename("1.5.10", "cp312-abi3-musllinux_1_2_x86_64"): GOOD}, 0, "not a wheel for"),
        ({_filename("1.5.10", "cp313-abi3-manylinux_2_28_x86_64"): GOOD}, 0, "not a wheel for"),
        ({_filename("1.5.10", "cp312-abi3-manylinux_2_28_aarch64"): GOOD}, 0, "not a wheel for"),
        ({"repark-1.5.10.tar.gz.whl": GOOD}, 0, "not a wheel for"),
    ],
)
def test_a_download_that_is_not_the_one_pinned_wheel_for_this_runner_fails(
    tmp_path: Path, files: dict[str, bytes], status: int, message: str
) -> None:
    with pytest.raises(RuntimeError, match=message):
        _fetch(tmp_path, Index(files, status))


@pytest.mark.parametrize(
    ("name", "version", "message"),
    [("evilpkg", "1.5.10", "the project 'evilpkg'"), ("repark", "1.5.10.post1", "carries")],
)
def test_a_pinned_file_with_another_name_or_version_inside_fails(
    tmp_path: Path, name: str, version: str, message: str
) -> None:
    content = _wheel_bytes(version, name)
    index = Index({_filename("1.5.10"): content})
    with pytest.raises(RuntimeError, match=message):
        _fetch(tmp_path, index, sha=hashlib.sha256(content).hexdigest())


@pytest.mark.parametrize(
    ("tags", "fits"),
    [
        ("cp312-abi3-manylinux_2_28_x86_64", True),
        ("cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64", True),
        ("cp312-cp312-manylinux_2_39_x86_64", True),
        ("cp311-cp311-manylinux_2_28_x86_64", False),
        ("cp312-none-manylinux_2_28_x86_64", False),
        ("cp312-abi3-linux_x86_64", False),
        ("cp312-abi3-win_amd64", False),
    ],
)
def test_the_tag_check_follows_the_runner(tags: str, fits: bool) -> None:
    assert published.fits_interpreter(_filename("1.5.10", tags), RUNNER) is fits


def test_main_needs_the_hash_and_writes_the_file_and_hash_to_the_summary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    monkeypatch.setattr(published, "running_interpreter", lambda: RUNNER)
    args = ["--dest", str(tmp_path / "wheel"), "--cargo-toml", str(_cargo(tmp_path))]
    index = Index({_filename("1.5.10"): GOOD})
    assert published.main(["1.5.10", *args], index) == 1
    assert "SHA-256 must be 64" in capsys.readouterr().err
    assert index.commands == [] and not summary.exists()
    assert published.main(["1.5.10", "--sha256", GOOD_SHA, *args], index) == 0
    line = f"published wheel: {_filename('1.5.10')} sha256 {GOOD_SHA}"
    assert line in capsys.readouterr().out
    assert summary.read_text(encoding="utf-8") == f"{line}\n"
