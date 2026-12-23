# RePark

[![PyPI version](https://img.shields.io/pypi/v/repark.svg)](https://pypi.org/project/repark/)

RePark runs SQL and DataFrame pipelines in a Python process using Rust and Arrow.
It reads and writes Apache Iceberg tables and exposes both native Trino-style SQL
and a Spark-compatible API. The embedded engine runs without a JVM or cluster.

## Try it locally

Install the wheel with Python 3.12 or newer. This example needs no catalog or credentials.

```sh
python -m pip install repark
```

```python
import repark

print(repark.sql("SELECT 40 + 2 AS answer").collect())
```

Expected output is `[Row(answer=42)]`. Explore the [user guide](docs/guide/map.md)
or run the [examples](examples/map.md).

**Before migrating a job**, check [known write risks and release scope](STATUS.md)
and the [Spark compatibility registry](docs/spark-sql-iceberg-parity.md).
Compatibility depends on the statement, table format and catalog. A published
wheel alone gives no production guarantee.

## Find your way

| Question | Start here |
|---|---|
| Why build RePark and what takes priority? | [Project goals](PROJECT.md) |
| What outcomes must we prove, in what order? | [Roadmap](ROADMAP.md) |
| What shipped, what is blocked and what should change next? | [Current status](STATUS.md) |
| Where does a query or write run? | [Architecture](ARCHITECTURE.md) |

For engineering work start with the [contributor contract](AGENTS.md),
then see [development](DEVELOPMENT.md), [testing](docs/testing.md)
and [release policy](docs/release.md). Issues and bug reports are welcome.
See [contributing](CONTRIBUTING.md) for the current policy on external patches.

## License

[Apache-2.0](LICENSE)
