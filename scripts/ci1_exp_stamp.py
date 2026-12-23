import os
import subprocess
import sys
from pathlib import Path

OLD = 1_000_000_000


def _main() -> int:
    manifest = Path(sys.argv[1])
    if not manifest.is_file():
        print("no source manifest in the cache: every path crate is rebuilt")
        return 0
    recorded = {}
    for entry in manifest.read_bytes().split(b"\0"):
        if entry:
            meta, path = entry.split(b"\t", 1)
            recorded[path] = meta
    listed = subprocess.run(["git", "ls-files", "-s", "-z"], capture_output=True, check=True)
    same = 0
    changed = []
    for entry in listed.stdout.split(b"\0"):
        if not entry:
            continue
        meta, path = entry.split(b"\t", 1)
        if recorded.get(path) == meta:
            os.utime(path, (OLD, OLD), follow_symlinks=False)
            same += 1
        else:
            changed.append(path.decode())
    print(f"{same} files as built, {len(changed)} changed or new")
    for path in changed[:40]:
        print(f"  {path}")
    return 0


if __name__ == "__main__":
    sys.exit(_main())
