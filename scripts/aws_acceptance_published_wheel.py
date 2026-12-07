from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tomllib
import zipfile
from collections.abc import Callable, Sequence
from pathlib import Path

RELEASE = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+")
INDEX_URL = "https://pypi.org/simple/"
PACKAGE = "repark"
DESCRIPTION = (
    "Fetch the published repark wheel of one X.Y.Z version from the package index for a"
    " release-qualification run, after checking that it is the workspace version."
)
Runner = Callable[[list[str]], int]


def workspace_version(cargo_toml: Path) -> str:
    """The ``[workspace.package] version`` of the Cargo manifest."""
    with cargo_toml.open("rb") as handle:
        return str(tomllib.load(handle)["workspace"]["package"]["version"])


def download_command(version: str, dest: Path) -> list[str]:
    """The pip command that fetches the one binary wheel of ``version``, without dependencies."""
    return [
        sys.executable,
        "-m",
        "pip",
        "download",
        "--no-deps",
        "--only-binary",
        ":all:",
        "--index-url",
        INDEX_URL,
        "--dest",
        str(dest),
        f"{PACKAGE}=={version}",
    ]


def wheel_version(wheel: Path) -> str:
    """The ``Version`` field of the wheel's METADATA."""
    with zipfile.ZipFile(wheel) as archive:
        names = [name for name in archive.namelist() if name.endswith(".dist-info/METADATA")]
        if len(names) != 1:
            raise RuntimeError(f"{wheel.name} has {len(names)} METADATA files, not one")
        for line in archive.read(names[0]).decode("utf-8").splitlines():
            if line.startswith("Version:"):
                return line.split(":", 1)[1].strip()
    raise RuntimeError(f"{wheel.name} has no Version in its METADATA")


def fetch(version: str, dest: Path, cargo_toml: Path, run: Runner) -> Path:
    """Check ``version`` against the workspace, download its wheel into ``dest``, check it."""
    if RELEASE.fullmatch(version) is None:
        raise RuntimeError(f"the published version must be X.Y.Z, got {version!r}")
    workspace = workspace_version(cargo_toml)
    if version != workspace:
        raise RuntimeError(
            f"the published version {version} is not the workspace version {workspace}"
            " of the dispatched commit"
        )
    dest.mkdir(parents=True, exist_ok=True)
    if run(download_command(version, dest)) != 0:
        raise RuntimeError(f"pip could not download {PACKAGE}=={version}")
    wheels = sorted(dest.glob(f"{PACKAGE}-*.whl"))
    if len(wheels) != 1:
        raise RuntimeError(f"expected one {PACKAGE} wheel in {dest}, found {len(wheels)}")
    found = wheel_version(wheels[0])
    if found != version:
        raise RuntimeError(f"{wheels[0].name} carries version {found}, not {version}")
    return wheels[0]


def run_command(command: list[str]) -> int:
    """Run ``command`` and return its exit status."""
    return subprocess.run(command, check=False).returncode


def main(argv: Sequence[str] | None = None, run: Runner = run_command) -> int:
    """Fetch and check the published wheel; return the exit status."""
    parser = argparse.ArgumentParser(description=DESCRIPTION)
    parser.add_argument("version", help="the released version, X.Y.Z")
    parser.add_argument("--dest", type=Path, default=Path("wheel"))
    parser.add_argument("--cargo-toml", type=Path, default=Path("Cargo.toml"))
    arguments = parser.parse_args(argv)
    try:
        wheel = fetch(arguments.version, arguments.dest, arguments.cargo_toml, run)
    except RuntimeError as error:
        print(str(error), file=sys.stderr)
        return 1
    print(f"published wheel: {wheel.name}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
