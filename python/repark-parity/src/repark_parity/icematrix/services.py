from __future__ import annotations

import contextlib
import importlib
import json
import os
import shutil
import sys
import time
from collections.abc import Iterator, Sequence
from functools import partial
from pathlib import Path, PosixPath
from typing import Any, Self

from repark_parity.icematrix.cells import Cell, source_digest
from repark_parity.icematrix.runner import (
    Ctx,
    chosen_cells,
    encode_answer,
    run_cell,
    write_answers,
)
from repark_parity.icematrix.service_verdict import NOT_APPLICABLE, read_book
from repark_parity.icematrix.verdict import REPO_ROOT

STAND_IN = REPO_ROOT / "python" / "repark" / "tests" / "iceberg"
KINDS: dict[str, str] = {"stand-in-glue": "glue", "stand-in-s3tables": "s3tables"}
SERVICE_CATALOGS = ("sc", "hc")
SCHEME = "s3://"
OPENS_FILES = "t_c_codec_"
OFFLINE = {
    "AWS_EC2_METADATA_DISABLED": "true",
    "AWS_CONFIG_FILE": os.devnull,
    "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
    "AWS_REGION": "us-east-1",
    "AWS_ACCESS_KEY_ID": "key",
    "AWS_SECRET_ACCESS_KEY": "secret",
}
CONFIG_FILE_ENV = "REPARK_CONFIG"


class BucketPath(PosixPath):
    """A path in a stand-in bucket: its text is the `s3://` address, its file is on disk."""

    def __init__(self, *segments: str | os.PathLike[str], buckets: Path) -> None:
        """Hold the directory whose children are the buckets."""
        super().__init__(*segments)
        self.buckets = buckets

    def with_segments(self, *segments: str | os.PathLike[str]) -> Self:
        """Return a derived path in the same buckets."""
        return type(self)(*segments, buckets=self.buckets)

    def __fspath__(self) -> str:
        """Return the file on disk."""
        return super().__str__()

    def __str__(self) -> str:
        """Return the `s3://` address."""
        return SCHEME + super().__str__().removeprefix(f"{self.buckets}/")

    def __add__(self, text: str) -> str:
        """Return the address with a suffix, as for the text a local cell gets."""
        return str(self) + text


def object_key(address: str) -> str:
    """Return the stand-in's object key of an `s3://` address."""
    return "/" + address.removeprefix(SCHEME)


class ServiceCtx(Ctx):
    """The cell handle on a catalog service: metadata and files come from the stand-in."""

    def __init__(self, service: Any, *args: Any) -> None:
        """Keep the stand-in beside the session."""
        super().__init__(*args)
        self.wh = args[2]
        self.service = service

    def md(self, name: str | None = None) -> dict[str, Any]:
        """Return the metadata JSON that the service's table entry points at."""
        catalog, namespace, table = (name or self.T).split(".")
        if catalog not in SERVICE_CATALOGS:
            return super().md(name)
        location = self.service.namespaces[namespace][table]["metadataLocation"]
        return json.loads(self.service.objects[object_key(location)])

    def paths_exist(self, paths: Sequence[str], io: Any = None) -> list[bool]:
        """Return whether the stand-in holds each object."""
        return [object_key(p) in self.service.objects for p in paths]

    def data_paths(self, name: str | None = None) -> list[str]:
        """Return the data file paths: files on disk where the cell opens them itself."""
        paths = super().data_paths(name)
        if not self.tname.startswith(OPENS_FILES):
            return paths
        return [f"{self.wh.buckets}{object_key(p)}" for p in paths]

    def loc(self, name: str | None = None) -> BucketPath:
        """Return the table location as a path in its bucket."""
        buckets = self.wh.buckets
        key = object_key(self.md(name)["location"])
        return BucketPath(f"{buckets}{key}", buckets=buckets)


def stand_in_module(directory: Path = STAND_IN) -> Any:
    """Import the stand-in service from the facade tests' directory."""
    if str(directory) not in sys.path:
        sys.path.append(str(directory))
    return importlib.import_module("_stand_in")


def service_session(module: Any, service: Any, kind: str) -> Any:
    """Return a RePark session whose two matrix catalogs are catalogs of the stand-in."""
    from repark import ReparkSession

    builder = (
        ReparkSession.builder.appName("nc-inventory")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", service.url)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", OFFLINE["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", OFFLINE["AWS_SECRET_ACCESS_KEY"])
    )
    for name in SERVICE_CATALOGS:
        for key, value in module.catalog_settings(service, kind, name).items():
            builder = builder.config(key, value)
    session = builder.getOrCreate()
    home = f" LOCATION '{SCHEME}{module.BUCKET}/ns'" if kind == "glue" else ""
    session.sql(f"CREATE NAMESPACE {SERVICE_CATALOGS[0]}.ns{home}")
    return session


def spark_service_session(module: Any, service: Any, jars: str) -> Any:
    """Return a Spark session whose two matrix catalogs are Glue catalogs of the stand-in."""
    from pyspark.sql import SparkSession

    extensions = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    settings = {
        "spark.driver.memory": "3g",
        "spark.ui.enabled": "false",
        "spark.jars": jars,
        "spark.sql.extensions": extensions,
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "4",
        "spark.sql.warehouse.dir": f"{service.objects.root}/spark-warehouse",
    }
    for name in SERVICE_CATALOGS:
        prefix = f"spark.sql.catalog.{name}"
        settings |= {
            prefix: "org.apache.iceberg.spark.SparkCatalog",
            f"{prefix}.type": "glue",
            f"{prefix}.warehouse": f"{SCHEME}{module.BUCKET}",
            f"{prefix}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            f"{prefix}.glue.endpoint": service.url,
            f"{prefix}.s3.endpoint": service.url,
            f"{prefix}.s3.path-style-access": "true",
            f"{prefix}.s3.access-key-id": OFFLINE["AWS_ACCESS_KEY_ID"],
            f"{prefix}.s3.secret-access-key": OFFLINE["AWS_SECRET_ACCESS_KEY"],
            f"{prefix}.client.region": OFFLINE["AWS_REGION"],
        }
    builder = SparkSession.builder.master("local[1]").appName("nc-inventory")
    session = builder.config(map=settings).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    session.sql(f"CREATE NAMESPACE {SERVICE_CATALOGS[0]}.ns LOCATION '{SCHEME}{module.BUCKET}/ns'")
    return session


def _offline_name(name: str) -> bool:
    return name.startswith("AWS_") or name == CONFIG_FILE_ENV


@contextlib.contextmanager
def offline(service: Any) -> Iterator[None]:
    """Give AWS clients fake credentials and the stand-in as fallback; read no repark.toml."""
    kept = {name: value for name, value in os.environ.items() if _offline_name(name)}
    for name in kept:
        del os.environ[name]
    os.environ.update(OFFLINE, AWS_ENDPOINT_URL=service.fallback_url)
    os.environ[CONFIG_FILE_ENV] = ""
    try:
        yield
    finally:
        for name in [name for name in os.environ if _offline_name(name)]:
            del os.environ[name]
        os.environ.update(kept)


def service_answers(
    module: Any, kind: str, buckets: Path, cells: Sequence[Cell], spark_jars: str = ""
) -> Iterator[str]:
    """Run cells on a new stand-in and yield each answer with what the stand-in noted of it."""
    engine = "spark" if spark_jars else "repark"
    skipped = {i for i, e in read_book().get(kind, {}).items() if e["verdict"] == NOT_APPLICABLE}
    service = module.StandIn(buckets)
    wh = BucketPath(buckets / module.BUCKET, buckets=buckets)
    try:
        with offline(service):
            if spark_jars:
                session = spark_service_session(module, service, spark_jars)
            else:
                session = service_session(module, service, kind)
            for cell in cells:
                if cell["id"] in skipped:
                    continue
                record = run_cell(session, engine, wh, cell, partial(ServiceCtx, service))
                record["source_sha256"] = source_digest(cell["family"])
                record["unanswered"] = sorted(set(service.unknown))
                record["unconfigured"] = len(service.unconfigured)
                service.unknown.clear()
                service.unconfigured.clear()
                yield encode_answer(record, wh)
    finally:
        service.close()


def run_service_families(
    catalog: str,
    families: Sequence[str],
    out: Path,
    root: Path,
    only: Sequence[str] = (),
    spark_jars: str = "",
) -> int:
    """Run the given families' cells through one service's client and write their answers."""
    if out.exists():
        raise FileExistsError(f"{out} exists; answers are never overwritten")
    os.environ["TZ"] = "UTC"
    time.tzset()
    buckets = root.resolve() / "wh" / f"{catalog}-{out.name.split('.')[0]}"
    shutil.rmtree(buckets, ignore_errors=True)
    cells = chosen_cells(families, only)
    answers = service_answers(stand_in_module(), KINDS[catalog], buckets, cells, spark_jars)
    write_answers(out, answers, len(cells))
    return len(cells)
