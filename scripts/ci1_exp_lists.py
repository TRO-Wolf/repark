import json
import sys
from pathlib import Path


def _load(path: Path) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    run: set[tuple[str, str]] = set()
    ignored: set[tuple[str, str]] = set()
    for binary, suite in data["rust-suites"].items():
        for name, case in suite["testcases"].items():
            key = (binary, name)
            if case["ignored"]:
                ignored.add(key)
            if case["filter-match"]["status"] == "matches":
                run.add(key)
    return run, ignored


def _main() -> int:
    folder = Path(sys.argv[1])
    source_run, source_ignored = _load(folder / "source.json")
    archive_run, archive_ignored = _load(folder / "archive.json")
    print(f"source list: {len(source_run)} run, {len(source_ignored)} ignored")
    print(f"archive list: {len(archive_run)} run, {len(archive_ignored)} ignored")
    ok = source_run == archive_run and source_ignored == archive_ignored
    for count in (2, 3, 4):
        parts = [_load(folder / f"part-{index}-{count}.json")[0] for index in range(1, count + 1)]
        union: set[tuple[str, str]] = set().union(*parts)
        total = sum(len(part) for part in parts)
        missing = source_run - union
        extra = union - source_run
        sizes = ", ".join(str(len(part)) for part in parts)
        print(
            f"{count} partitions: sizes {sizes}; together {total}, distinct {len(union)}, "
            f"missing {len(missing)}, not in the source list {len(extra)}, twice {total - len(union)}"
        )
        ok = ok and not missing and not extra and total == len(union)
    print("EQUAL" if ok else "DIFFERENT")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(_main())
