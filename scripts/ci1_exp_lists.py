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
    count = int(sys.argv[2])
    source_run, source_ignored = _load(folder / "source.json")
    archive_run, archive_ignored = _load(folder / "archive.json")
    print(f"source list: {len(source_run)} run, {len(source_ignored)} ignored")
    print(f"archive list: {len(archive_run)} run, {len(archive_ignored)} ignored")
    ok = source_run == archive_run and source_ignored == archive_ignored
    parts = [_load(folder / f"part-{index}-{count}.json") for index in range(1, count + 1)]
    runs = [part[0] for part in parts]
    union: set[tuple[str, str]] = set().union(*runs)
    total = sum(len(part) for part in runs)
    missing = source_run - union
    extra = union - source_run
    sizes = ", ".join(str(len(part)) for part in runs)
    same_ignored = all(part[1] == source_ignored for part in parts)
    print(
        f"{count} partitions: sizes {sizes}; together {total}, distinct {len(union)}, "
        f"missing {len(missing)}, not in the source list {len(extra)}, "
        f"twice {total - len(union)}, ignored the same in every partition: {same_ignored}"
    )
    ok = ok and not missing and not extra and total == len(union) and same_ignored
    print("EQUAL" if ok else "DIFFERENT")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(_main())
