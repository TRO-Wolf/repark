from __future__ import annotations

import argparse
import hashlib
import os
import platform
import re
import subprocess
import sys
import tomllib
import zipfile
from collections.abc import Callable, Sequence
from pathlib import Path

RELEASE = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+")
SHA256 = re.compile(r"[0-9a-f]{64}")
WHEEL_FILE = re.compile(
    r"(?P<name>[^-]+)-(?P<version>[^-]+)(?:-[0-9][^-]*)?"
    r"-(?P<python>[^-]+)-(?P<abi>[^-]+)-(?P<platform>[^-]+)\.whl"
)
MANYLINUX = r"(?:manylinux_[0-9]+_[0-9]+|manylinux1|manylinux2010|manylinux2014)_{machine}"
INDEX_URL = "https://pypi.org/simple/"
PACKAGE = "repark"
DESCRIPTION = (
    "Fetch the published repark wheel of one X.Y.Z version from the package index for a"
    " release-qualification run, after checking that it is the workspace version, and accept"
    " it only when its SHA-256, project name, version and tags are the expected ones."
)
Runner = Callable[[list[str]], int]
Interpreter = tuple[tuple[int, int], str]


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


def normalized_name(name: str) -> str:
    """The PEP 503 form of a project name."""
    return re.sub(r"[-_.]+", "-", name).lower()


def wheel_metadata(wheel: Path) -> dict[str, str]:
    """The ``Name`` and ``Version`` fields of the wheel's one METADATA file."""
    with zipfile.ZipFile(wheel) as archive:
        names = [name for name in archive.namelist() if name.endswith(".dist-info/METADATA")]
        if len(names) != 1:
            raise RuntimeError(f"{wheel.name} has {len(names)} METADATA files, not one")
        fields: dict[str, str] = {}
        for line in archive.read(names[0]).decode("utf-8").splitlines():
            key, _, value = line.partition(":")
            if key in ("Name", "Version") and key not in fields:
                fields[key] = value.strip()
    return fields


def wheel_version(wheel: Path) -> str:
    """The ``Version`` field of the wheel's METADATA."""
    version = wheel_metadata(wheel).get("Version")
    if version is None:
        raise RuntimeError(f"{wheel.name} has no Version in its METADATA")
    return version


def running_interpreter() -> Interpreter:
    """The running Python's major and minor version and the machine it runs on."""
    return (sys.version_info.major, sys.version_info.minor), platform.machine()


def fits_interpreter(filename: str, interpreter: Interpreter) -> bool:
    """True when the wheel's Python, ABI and platform tags install on ``interpreter``."""
    match = WHEEL_FILE.fullmatch(filename)
    if match is None:
        return False
    (major, minor), machine = interpreter
    pythons, abis = match["python"].split("."), match["abi"].split(".")
    own = f"cp{major}{minor}"
    stable = [tag for tag in pythons if re.fullmatch(rf"cp{major}([0-9]+)", tag)]
    python_fits = (own in pythons and own in abis) or (
        "abi3" in abis and any(int(tag[len(f"cp{major}") :]) <= minor for tag in stable)
    )
    shape = MANYLINUX.format(machine=re.escape(machine))
    platform_fits = any(re.fullmatch(shape, tag) for tag in match["platform"].split("."))
    return python_fits and platform_fits


def file_sha256(path: Path) -> str:
    """The hexadecimal SHA-256 of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def fetch(
    version: str,
    sha256: str,
    dest: Path,
    cargo_toml: Path,
    run: Runner,
    interpreter: Interpreter | None = None,
) -> Path:
    """Check the inputs, download the wheel of ``version`` into ``dest`` and check the file."""
    if RELEASE.fullmatch(version) is None:
        raise RuntimeError(f"the published version must be X.Y.Z, got {version!r}")
    if SHA256.fullmatch(sha256) is None:
        raise RuntimeError("the published wheel's SHA-256 must be 64 lowercase hex digits")
    workspace = workspace_version(cargo_toml)
    if version != workspace:
        raise RuntimeError(
            f"the published version {version} is not the workspace version {workspace}"
            " of the dispatched commit"
        )
    dest.mkdir(parents=True, exist_ok=True)
    if run(download_command(version, dest)) != 0:
        raise RuntimeError(f"pip could not download {PACKAGE}=={version}")
    wheels = sorted(dest.glob("*.whl"))
    if len(wheels) != 1:
        raise RuntimeError(f"expected one wheel in {dest}, found {len(wheels)}")
    wheel = wheels[0]
    if not fits_interpreter(wheel.name, interpreter or running_interpreter()):
        raise RuntimeError(f"{wheel.name} is not a wheel for this runner's Python and platform")
    found = file_sha256(wheel)
    if found != sha256:
        raise RuntimeError(f"{wheel.name} has SHA-256 {found}, not the expected {sha256}")
    metadata = wheel_metadata(wheel)
    if normalized_name(metadata.get("Name", "")) != PACKAGE:
        raise RuntimeError(f"{wheel.name} is the project {metadata.get('Name')!r}, not {PACKAGE}")
    if metadata.get("Version") != version:
        raise RuntimeError(f"{wheel.name} carries version {metadata.get('Version')}, not {version}")
    return wheel


def run_command(command: list[str]) -> int:
    """Run ``command`` and return its exit status."""
    return subprocess.run(command, check=False).returncode


def main(argv: Sequence[str] | None = None, run: Runner = run_command) -> int:
    """Fetch and check the published wheel; return the exit status."""
    parser = argparse.ArgumentParser(description=DESCRIPTION)
    parser.add_argument("version", help="the released version, X.Y.Z")
    parser.add_argument("--sha256", default="", help="the expected SHA-256 of the wheel file")
    parser.add_argument("--dest", type=Path, default=Path("wheel"))
    parser.add_argument("--cargo-toml", type=Path, default=Path("Cargo.toml"))
    arguments = parser.parse_args(argv)
    try:
        wheel = fetch(
            arguments.version, arguments.sha256, arguments.dest, arguments.cargo_toml, run
        )
    except RuntimeError as error:
        print(str(error), file=sys.stderr)
        return 1
    line = f"published wheel: {wheel.name} sha256 {arguments.sha256}"
    print(line, flush=True)
    summary = os.environ.get("GITHUB_STEP_SUMMARY", "")
    if summary:
        with Path(summary).open("a", encoding="utf-8") as handle:
            handle.write(f"{line}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
