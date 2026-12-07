from __future__ import annotations

import importlib.util
import sys
import zipfile
from pathlib import Path
from types import ModuleType

import pytest

REPO = Path(__file__).resolve().parents[3]
SCRIPT = REPO / "scripts" / "aws_acceptance_published_wheel.py"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("aws_acceptance_published_wheel", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


published = _load()
WORKSPACE = published.workspace_version(REPO / "Cargo.toml")


class Index:
    def __init__(self, wheels: dict[str, str], status: int = 0) -> None:
        self.wheels = wheels
        self.status = status
        self.commands: list[list[str]] = []

    def __call__(self, command: list[str]) -> int:
        self.commands.append(command)
        dest = Path(command[command.index("--dest") + 1])
        for filename, version in self.wheels.items():
            with zipfile.ZipFile(dest / filename, "w") as archive:
                archive.writestr(
                    f"repark-{version}.dist-info/METADATA",
                    f"Metadata-Version: 2.4\nName: repark\nVersion: {version}\n",
                )
        return self.status


def _wheel(version: str) -> str:
    return f"repark-{version}-cp312-abi3-manylinux_2_28_x86_64.whl"


def _cargo(tmp_path: Path, version: str) -> Path:
    path = tmp_path / "Cargo.toml"
    path.write_text(f'[workspace.package]\nversion = "{version}"\n', encoding="utf-8")
    return path


def test_the_workspace_version_is_read_from_the_root_manifest() -> None:
    assert published.RELEASE.fullmatch(WORKSPACE), WORKSPACE


def test_the_workspace_version_fetches_exactly_that_wheel_from_the_index(tmp_path: Path) -> None:
    index = Index({_wheel("1.5.10"): "1.5.10"})
    dest = tmp_path / "wheel"
    found = published.fetch("1.5.10", dest, _cargo(tmp_path, "1.5.10"), index)
    assert found == dest / _wheel("1.5.10")
    (command,) = index.commands
    assert command[1:5] == ["-m", "pip", "download", "--no-deps"]
    assert command[command.index("--only-binary") + 1] == ":all:"
    assert command[command.index("--index-url") + 1] == "https://pypi.org/simple/"
    assert command[-1] == "repark==1.5.10"


@pytest.mark.parametrize(
    "version", ["", "1.5", "1.5.10rc1", "v1.5.10", "1.5.10 ", "1.5.10;true", "1.5.*"]
)
def test_a_version_that_is_not_x_y_z_is_refused_before_the_index(
    tmp_path: Path, version: str
) -> None:
    index = Index({})
    with pytest.raises(RuntimeError, match=r"must be X\.Y\.Z"):
        published.fetch(version, tmp_path / "wheel", _cargo(tmp_path, "1.5.10"), index)
    assert index.commands == []


def test_a_version_other_than_the_workspace_version_is_refused_before_the_index(
    tmp_path: Path,
) -> None:
    index = Index({_wheel("1.5.9"): "1.5.9"})
    with pytest.raises(RuntimeError, match=r"not the workspace version 1\.5\.10"):
        published.fetch("1.5.9", tmp_path / "wheel", _cargo(tmp_path, "1.5.10"), index)
    assert index.commands == []


@pytest.mark.parametrize(
    ("wheels", "status", "message"),
    [
        ({}, 1, "could not download"),
        ({}, 0, "found 0"),
        ({_wheel("1.5.10"): "1.5.10", "repark-1.5.10-py3-none-any.whl": "1.5.10"}, 0, "found 2"),
        ({_wheel("1.5.10"): "1.5.9"}, 0, r"carries version 1\.5\.9"),
    ],
)
def test_a_download_that_is_not_one_wheel_of_that_version_fails(
    tmp_path: Path, wheels: dict[str, str], status: int, message: str
) -> None:
    index = Index(wheels, status)
    with pytest.raises(RuntimeError, match=message):
        published.fetch("1.5.10", tmp_path / "wheel", _cargo(tmp_path, "1.5.10"), index)


def test_main_exits_one_and_says_why_or_zero_and_names_the_wheel(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cargo = str(_cargo(tmp_path, "1.5.10"))
    dest = str(tmp_path / "wheel")
    args = ["--dest", dest, "--cargo-toml", cargo]
    assert published.main(["1.5.9", *args], Index({})) == 1
    assert "not the workspace version" in capsys.readouterr().err
    assert published.main(["1.5.10", *args], Index({_wheel("1.5.10"): "1.5.10"})) == 0
    assert _wheel("1.5.10") in capsys.readouterr().out
