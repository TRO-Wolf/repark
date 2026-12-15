#!/usr/bin/env python3
"""Enforce the internal crate dependency policy over `cargo metadata` on stdin (BH4).

This module is the SSOT for RePark's crate structure: `TIERS` is the tier map, `ROLES` names
what each crate IS architecturally, and `ALLOWED_EDGES` is the explicit table of every internal
dependency edge with the dependency KINDS it may take. Prose points here rather than restating
any of the three.

Dependency kinds: `normal` — a product edge; `optional` — a product edge behind a cargo
feature; `dev` — a test/bench-only edge, invisible to the product graph; `build` — a
build-script edge.

Four rules, checked in this order:

1. Declaration audit. The policy table itself must obey the structural rules below — a
   forbidden edge cannot be legalized by writing it down.
2. Explicit allowed edges. Every observed internal edge must appear in `ALLOWED_EDGES` with its
   kind permitted for that pair; a new edge, including a SAME-TIER one, fails until declared
   with a reason.
3. Structural rules (over `ROLES`, applied to declared AND observed edges): no door -> door
   edge outside `dev`; nothing may depend on the bindings adapter; the foundation crate depends
   on nothing internal; a capability (kernel/function) crate never depends on a user-facing
   door.
4. Layering (the original BH4 rule, unchanged): no `repark-*` crate may depend on a STRICTLY
   HIGHER tier over a PRODUCT edge (`normal` / `optional`); same-tier edges are allowed.

Rule 4 stays an intent rule (what each crate is FOR, not measured depth): what it catches is
the acyclic-but-INVERTED edge Cargo accepts and no prose invariant can prevent. Scope:
INTERNAL means any Cargo workspace member — membership, not the `repark-` name, is the test.
All four kinds are in scope for the edge table; only PRODUCT kinds are subject to the tier
rule; third-party crates are out of scope.
"""

from __future__ import annotations

import json
import sys

# Internal = any Cargo workspace member: membership, not the name, makes a crate internal. The
# prefix is belt-and-braces on the TARGET side only: a third-party dep carrying the family name
# is inspected (and reds as unclassified), never silently skipped.
INTERNAL_PREFIX = "repark-"

# The dependency-kind vocabulary. `normal` / `optional` are PRODUCT kinds: they ship.
KINDS: frozenset[str] = frozenset({"normal", "optional", "dev", "build"})
PRODUCT_KINDS: frozenset[str] = frozenset({"normal", "optional"})

# tier number -> human-readable role of that layer.
TIER_NAMES: dict[int, str] = {
    0: "foundation",
    1: "table service",
    2: "engine session",
    3: "surface crates",
    # Tier 4 states the real rule: nothing may ever depend on the bindings adapter.
    4: "bindings",
}

TIERS: dict[str, int] = {
    "repark-common": 0,
    "repark-iceberg": 1,
    "repark-core": 2,
    "repark-functions": 3,
    "repark-ta": 3,
    "repark-spark": 3,
    "repark-sql": 3,
    "repark-ml": 3,
    "repark-python": 4,
    "repark-distributed": 3,
    "repark-connect": 1,
    "repark-cdc": 1,
    "repark-io": 1,
    "repark-spark-dialect": 3,
    "repark-crawler": 3,
}

# The role vocabulary. The structural rules quantify over exactly these; `audit_policy`
# rejects any ROLES value outside this set, because an unrecognized role matches no rule and
# must fail loudly, never pass quietly.
ROLE_NAMES: frozenset[str] = frozenset(
    {"foundation", "table service", "engine", "capability", "door", "bindings", "runtime"}
)

# What each crate IS, architecturally — the vocabulary the structural rules quantify over. A
# tier says how deep a crate sits; a role says what it is FOR. Every crate in `TIERS` needs a
# row here (and vice versa) or the declaration audit fails.
#
#   foundation     the bottom: shared seed types, no internal deps
#   table service  the Iceberg surface (catalogs + the write adapter over the owned fork)
#   engine         the session/engine API the doors and bindings plug into
#   capability     a kernel / function leaf (Spark fns, TA kernels, ML estimators)
#   door           a USER-FACING SQL dialect surface; each keeps its own grammar
#   bindings       the FFI adapter; reaches down, is never depended upon
ROLES: dict[str, str] = {
    "repark-common": "foundation",
    "repark-iceberg": "table service",
    "repark-core": "engine",
    "repark-functions": "capability",
    "repark-ta": "capability",
    "repark-ml": "capability",
    "repark-spark": "door",
    "repark-sql": "door",
    "repark-python": "bindings",
    "repark-distributed": "runtime",
    "repark-connect": "table service",
    "repark-cdc": "table service",
    "repark-io": "table service",
    "repark-spark-dialect": "capability",
    "repark-crawler": "capability",
}

SUPPORT = "support"

ENGINE_RING_NAMES: dict[int | str, str] = {
    0: "foundation",
    1: "contracts",
    2: "front ends",
    3: "analysis",
    4: "planning",
    5: "execution",
    6: "storage",
    7: "assembly",
    8: "cluster",
    9: "doors and bindings",
    SUPPORT: "support",
}

ENGINE_RINGS: dict[str, int | str] = {
    "repark-error": 0,
    "repark-types": 0,
    "repark-conf": 0,
    "repark-plan-spec": 1,
    "repark-plan-logical": 1,
    "repark-function-api": 1,
    "repark-connector-api": 1,
    "repark-parser-spark": 2,
    "repark-analyzer": 3,
    "repark-semantics-spark": 3,
    "repark-testkit": SUPPORT,
    "repark-bridge-datafusion": SUPPORT,
    "repark-fn-numeric": 5,
    "repark-fn-string": 5,
    "repark-fn-datetime": 5,
    "repark-fn-nested": 5,
    "repark-fn-semi": 5,
    "repark-fn-cast": 5,
    "repark-fn-aggregate": 5,
}

PLAN_SPEC = "repark-plan-spec"
TESTKIT = "repark-testkit"
BRIDGE = "repark-bridge-datafusion"
PLAN_SPEC_RINGS: frozenset[int | str] = frozenset({2, 3})
MAX_ENGINE_CHAIN = 10
BANNED_NAME_PARTS: frozenset[str] = frozenset(
    {"common", "core", "utils", "util", "shared", "misc", "helpers"}
)

NORMAL: frozenset[str] = frozenset({"normal"})
RAISES = "raises every error as repark-error data: Spark's class, SQLSTATE, message, position"
TYPED = "names logical types, schemas with field ids and scalar values from repark-types"
SETTINGS = "reads Spark settings from the immutable repark-conf snapshot a query carries"
SPEC = "reads or builds the unresolved plan, the only plan that holds names (rule 1)"
BOUND = "builds or reads the bound plan, where every column is an id"
FUNCTIONS = "reads what a function declares: type rule, nulls, determinism, can-fail"
CONNECTORS = "reads catalogs and tables through the connector contract"
BRIDGED = "the bridge translates this crate's values for DataFusion during the migration"
SHADOWED = (
    "the Spark door binds each user statement on the new front beside the old route (engine "
    "unit B1b-1)"
)
KIT = "the test kit's plan builders, matchers and Spark recorder speak this crate's types"
DECLARES = "declares its functions in the shape repark-function-api defines"
ASSEMBLED = (
    "DEV-ONLY: the test kit assembles the lookup of every built-in from the family tables and "
    "compares each declaration with its cells recorded from Spark"
)
DIALECT_ASSEMBLED = (
    "DEV-ONLY: the dialect's statement tests bind against the lookup of every built-in, "
    "assembled from the family tables as the test kit assembles it"
)

# The explicit edge table: (source, target) -> (permitted kinds, why the edge exists). EVERY
# internal edge must appear here, so adding a dependency is a two-file change — the manifest
# and this table. Rows whose endpoints both exist but whose edge is gone are reported as stale.
ALLOWED_EDGES: dict[tuple[str, str], tuple[frozenset[str], str]] = {
    ("repark-distributed", "repark-core"): (
        frozenset({"normal"}),
        "the engine session and its Iceberg table providers: a distributed executor runs the "
        "same physical plans the coordinator session builds, so the runtime crate reaches the "
        "engine directly and nothing below tier 3 reaches back",
    ),
    ("repark-core", "repark-common"): (
        frozenset({"normal"}),
        "the error seed (Error / ErrorClass / Result), re-exported at the engine root so doors "
        "and bindings import one crate",
    ),
    ("repark-core", "repark-iceberg"): (
        frozenset({"normal"}),
        "catalog builders + provider registration and the write-knob ConfigExtension installers "
        "that `build()` threads",
    ),
    ("repark-iceberg", "repark-common"): (
        frozenset({"normal"}),
        "the write half re-exports `repark_common::{Error, Result}`; the catalog half stays "
        "DataFusion/iceberg-native and folds one layer up",
    ),
    ("repark-functions", "repark-common"): (
        frozenset({"normal"}),
        "the zone horizon (`zone_horizon::proxy_year`): the string -> TIMESTAMP literal and the "
        "engine's Postgres wall-clock placement read a post-2099 offset from one proxy year",
    ),
    ("repark-ta", "repark-core"): (
        frozenset({"optional"}),
        "`TaExtension` implements the `SessionExtension` seam — OPTIONAL and feature-tied "
        "(`datafusion`) so the kernel core stays dependency-light and independently publishable",
    ),
    ("repark-spark", "repark-core"): (
        frozenset({"normal"}),
        "the phase-1 seams this door plugs into: SqlDialect/EngineContext, SessionExtension, the "
        "CatalogRegistry and the time-travel pin half",
    ),
    ("repark-spark", "repark-iceberg"): (
        frozenset({"normal"}),
        "the catalog wiring + the table-mutating primitives (ALTER, MERGE, namespace "
        "invalidation) the statement router delegates to",
    ),
    ("repark-spark", "repark-functions"): (
        frozenset({"normal"}),
        "`analyze_eagerly` — the one blessed way to analyze a plan before its schema crosses a "
        "boundary — plus the SEC-02 `repark.sql.*` settings reader. Same-tier, DAG-legal",
    ),
    ("repark-spark", "repark-ta"): (
        frozenset({"normal"}),
        "`SparkExtension` composes `TaExtension` at v1's registration position so a Spark session "
        "keeps the TA window UDFs callable. The TA set is door-neutral; this door is a consumer",
    ),
    ("repark-spark", "repark-common"): (
        frozenset({"normal"}),
        "`repark_common::spark_error`, the Spark condition catalogue the partition-spec "
        "raise sites render through, plus `repark_common::surfaces`, the dialect-neutral "
        "registry this door's `matrix.rs` audit compiles against",
    ),
    ("repark-spark", "repark-parser-spark"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-analyzer"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-bridge-datafusion"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-semantics-spark"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-connector-api"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-conf"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-types"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-error"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-function-api"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-fn-numeric"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-fn-string"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-fn-datetime"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-fn-nested"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-fn-semi"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-fn-cast"): (NORMAL, SHADOWED),
    ("repark-spark", "repark-fn-aggregate"): (NORMAL, SHADOWED),
    ("repark-sql", "repark-core"): (
        frozenset({"normal"}),
        "the frozen `SqlDialect` / `EngineContext` seam this door implements, plus "
        "CatalogRegistry + LocationPolicy routing and the error fold",
    ),
    ("repark-sql", "repark-iceberg"): (
        frozenset({"normal"}),
        "the tier-1 Iceberg surface the handlers delegate to: provider invalidation, namespace "
        "location resolution, scheme-selected FileIO, the staged-write helpers",
    ),
    ("repark-sql", "repark-common"): (
        frozenset({"normal"}),
        "kept explicit so a handler can name `repark_common::Error` at a seam",
    ),
    ("repark-sql", "repark-functions"): (
        frozenset({"normal"}),
        "F-Y10-1 C-003: AnsiDialect.on_session_built installs checked integer overflow "
        "so a bare ReparkSession + AnsiDialect raises without Python. Same-tier door → "
        "capability; SparkExprSemantics stays session-scoped on SparkExtension",
    ),
    ("repark-sql", "repark-spark"): (
        frozenset({"dev"}),
        "DEV-ONLY, and the reason this table carries kinds at all: the cross-door two-session "
        "protocol needs the OTHER door's dialect and extension in one TEST binary. A `normal` "
        "edge here is the forbidden door -> door product edge — nothing in `src/` may name it",
    ),
    ("repark-sql", "repark-ta"): (
        frozenset({"dev"}),
        "DEV-ONLY: the ANSI TA toll — `TaExtension` on a NATIVE session, one kernel driven "
        "through THIS door's SQL and compared bit-exact against the golden-gated kernel",
    ),
    ("repark-python", "repark-core"): (
        frozenset({"normal"}),
        "the engine API the binding adapts; v1's error-seed and session crates collapse into "
        "this one entry because `repark-core` re-exports the taxonomy (EC-1)",
    ),
    ("repark-python", "repark-functions"): (
        frozenset({"normal"}),
        "the Spark date-function `Expr` builders `PyColumn` composes, so a standalone column "
        "expression carries the exact UDF the session registers for the SQL path",
    ),
    ("repark-python", "repark-ta"): (
        frozenset({"normal"}),
        "the TA window UDFs `PyColumn.ta_window` builds (feature `datafusion`)",
    ),
    ("repark-python", "repark-ml"): (
        frozenset({"normal"}),
        "the native estimator kernels the fit binder streams Arrow batches into",
    ),
    ("repark-python", "repark-spark"): (
        frozenset({"normal"}),
        "the Spark DOOR the constructor installs (EC-2). Deliberate NON-edges, enforced by "
        "review because this guard bans edges and never requires one: `repark-sql` (no ANSI "
        "surface from Python) and `repark-iceberg` (reached only through the session + SQL text)",
    ),
    ("repark-python", "repark-common"): (
        frozenset({"dev"}),
        "DEV-ONLY: the EC-1 type-identity guard names `repark_common::Error` alongside "
        "`repark_core::Error`, which is what makes 'the same type, re-exported' a compile error "
        "to break. The binding's product dep list stays the five crates the design names",
    ),
    ("repark-connect", "repark-common"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.6 (task/roadmap/epic-term/crate-layout-1-8-2026-10-01.md): "
        "the error seed and the shared source identity the Postgres and SQL Server providers "
        "render through. A tier-1 service never reaches the engine; repark-core reaches down",
    ),
    ("repark-cdc", "repark-common"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.7 (crate-layout-1-8-2026-10-01.md): the error seed the "
        "capture runtime and its checkpoints speak",
    ),
    ("repark-cdc", "repark-iceberg"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.7 (crate-layout-1-8-2026-10-01.md): the Bronze append "
        "path — captured events land through the owned write adapter, same tier",
    ),
    ("repark-io", "repark-common"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.8 (crate-layout-1-8-2026-10-01.md): the error seed the "
        "inference readers raise through; the readers are DataFusion-native TableProviders",
    ),
    ("repark-core", "repark-connect"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.6 (crate-layout-1-8-2026-10-01.md): Session registers the "
        "configured database sources in the one federated namespace, the way it registers "
        "Iceberg catalogs today",
    ),
    ("repark-core", "repark-cdc"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.7 (crate-layout-1-8-2026-10-01.md): in embedded mode "
        "Session owns the enabled capture jobs and their shutdown-to-checkpoint lifecycle "
        "(unified-database-query-cdc-silver-plan-2026-09-13.md)",
    ),
    ("repark-core", "repark-io"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.8 (crate-layout-1-8-2026-10-01.md): the session-level "
        "reader entry points install the inference readers as table providers",
    ),
    ("repark-spark-dialect", "repark-common"): (
        frozenset({"normal"}),
        "PRE-DECLARED for the tidy window (crate-layout-1-8-2026-10-01.md T-5): "
        "repark_common::spark_error, the condition catalogue the grammar raises through",
    ),
    ("repark-spark-dialect", "repark-core"): (
        frozenset({"normal"}),
        "PRE-DECLARED for the tidy window (T-5): the SqlDialect seam and the plan types "
        "the rewrites produce",
    ),
    ("repark-spark-dialect", "repark-functions"): (
        frozenset({"normal"}),
        "PRE-DECLARED for the tidy window (T-5): literal typing and the cast tables; "
        "same tier, and nothing in functions ever imports the dialect",
    ),
    ("repark-spark", "repark-spark-dialect"): (
        frozenset({"normal"}),
        "PRE-DECLARED for the tidy window (T-5): the router and the four command families "
        "consume the grammar extracted below them; door -> capability, same tier",
    ),
    ("repark-crawler", "repark-common"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.7 (crate-layout-1-8-2026-10-01.md): the error seed "
        "and the shared source identity a discovery run records",
    ),
    ("repark-crawler", "repark-core"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.7 (crate-layout-1-8-2026-10-01.md): profiling under a "
        "budget runs through a Session; a crawler run proposes and never publishes",
    ),
    ("repark-crawler", "repark-connect"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.7 (crate-layout-1-8-2026-10-01.md): discovery reads "
        "source catalogs through the connector's read surface, without side effects",
    ),
    ("repark-python", "repark-crawler"): (
        frozenset({"normal"}),
        "PRE-DECLARED for release 1.7 (crate-layout-1-8-2026-10-01.md): a discovery run "
        "is started from Python; the bindings reach down, nothing reaches them",
    ),
    ("repark-types", "repark-error"): (
        NORMAL,
        "same ring 0: a type text or value that cannot be read raises a repark-error condition",
    ),
    ("repark-conf", "repark-error"): (
        NORMAL,
        "same ring 0: a setting with a value it cannot take raises a repark-error condition",
    ),
    ("repark-plan-spec", "repark-types"): (NORMAL, TYPED),
    ("repark-plan-spec", "repark-error"): (NORMAL, RAISES),
    ("repark-function-api", "repark-types"): (NORMAL, TYPED),
    ("repark-function-api", "repark-error"): (NORMAL, RAISES),
    ("repark-plan-logical", "repark-function-api"): (
        NORMAL,
        "same ring 1: a resolved function in the bound plan points at its declaration",
    ),
    ("repark-plan-logical", "repark-types"): (NORMAL, TYPED),
    ("repark-plan-logical", "repark-error"): (NORMAL, RAISES),
    ("repark-connector-api", "repark-plan-logical"): (
        NORMAL,
        "same ring 1: a scan's pushdown takes bound filters and returns the filter that remains",
    ),
    ("repark-connector-api", "repark-types"): (NORMAL, TYPED),
    ("repark-connector-api", "repark-error"): (NORMAL, RAISES),
    ("repark-parser-spark", "repark-plan-spec"): (NORMAL, SPEC),
    ("repark-parser-spark", "repark-types"): (NORMAL, TYPED),
    ("repark-parser-spark", "repark-conf"): (NORMAL, SETTINGS),
    ("repark-parser-spark", "repark-error"): (NORMAL, RAISES),
    ("repark-analyzer", "repark-plan-spec"): (NORMAL, SPEC),
    ("repark-analyzer", "repark-plan-logical"): (NORMAL, BOUND),
    ("repark-analyzer", "repark-function-api"): (NORMAL, FUNCTIONS),
    ("repark-analyzer", "repark-connector-api"): (NORMAL, CONNECTORS),
    ("repark-analyzer", "repark-types"): (NORMAL, TYPED),
    ("repark-analyzer", "repark-conf"): (NORMAL, SETTINGS),
    ("repark-analyzer", "repark-error"): (NORMAL, RAISES),
    ("repark-semantics-spark", "repark-analyzer"): (
        NORMAL,
        "same ring 3: Spark's rule tables plug into the analyzer's binding machinery",
    ),
    ("repark-semantics-spark", "repark-plan-spec"): (NORMAL, SPEC),
    ("repark-semantics-spark", "repark-function-api"): (NORMAL, FUNCTIONS),
    ("repark-semantics-spark", "repark-types"): (NORMAL, TYPED),
    ("repark-semantics-spark", "repark-conf"): (NORMAL, SETTINGS),
    ("repark-semantics-spark", "repark-error"): (NORMAL, RAISES),
    ("repark-analyzer", "repark-testkit"): (
        frozenset({"dev"}),
        "DEV-ONLY: the analyzer's tests build catalogs and function lookups with the kit",
    ),
    ("repark-analyzer", "repark-parser-spark"): (
        frozenset({"dev"}),
        "DEV-ONLY: the analyzer's tests write statements as Spark SQL text",
    ),
    ("repark-semantics-spark", "repark-testkit"): (
        frozenset({"dev"}),
        "DEV-ONLY: Spark's rule rows are checked against the answers the kit's recorder stored",
    ),
    ("repark-semantics-spark", "repark-parser-spark"): (
        frozenset({"dev"}),
        "DEV-ONLY: the grid's statements are parsed by the Spark SQL parser in the tests",
    ),
    ("repark-semantics-spark", "repark-plan-logical"): (
        frozenset({"dev"}),
        "DEV-ONLY: the tests validate and read the bound plans the analyzer returns",
    ),
    ("repark-semantics-spark", "repark-connector-api"): (
        frozenset({"dev"}),
        "DEV-ONLY: the tests describe the grid's tables and views to the analyzer",
    ),
    ("repark-semantics-spark", "repark-fn-numeric"): (frozenset({"dev"}), DIALECT_ASSEMBLED),
    ("repark-semantics-spark", "repark-fn-string"): (frozenset({"dev"}), DIALECT_ASSEMBLED),
    ("repark-semantics-spark", "repark-fn-datetime"): (frozenset({"dev"}), DIALECT_ASSEMBLED),
    ("repark-semantics-spark", "repark-fn-nested"): (frozenset({"dev"}), DIALECT_ASSEMBLED),
    ("repark-semantics-spark", "repark-fn-semi"): (frozenset({"dev"}), DIALECT_ASSEMBLED),
    ("repark-semantics-spark", "repark-fn-cast"): (frozenset({"dev"}), DIALECT_ASSEMBLED),
    ("repark-semantics-spark", "repark-fn-aggregate"): (frozenset({"dev"}), DIALECT_ASSEMBLED),
    ("repark-function-api", "repark-parser-spark"): (
        frozenset({"dev"}),
        "DEV-ONLY: the measured cells name types as Spark writes them, and the parser is the one "
        "reader of a type text",
    ),
    ("repark-testkit", "repark-plan-spec"): (NORMAL, KIT),
    ("repark-testkit", "repark-plan-logical"): (NORMAL, KIT),
    ("repark-testkit", "repark-function-api"): (NORMAL, KIT),
    ("repark-testkit", "repark-connector-api"): (NORMAL, KIT),
    ("repark-testkit", "repark-types"): (NORMAL, KIT),
    ("repark-testkit", "repark-conf"): (NORMAL, KIT),
    ("repark-testkit", "repark-error"): (NORMAL, KIT),
    ("repark-bridge-datafusion", "repark-plan-logical"): (NORMAL, BRIDGED),
    ("repark-bridge-datafusion", "repark-function-api"): (NORMAL, BRIDGED),
    ("repark-bridge-datafusion", "repark-connector-api"): (NORMAL, BRIDGED),
    ("repark-bridge-datafusion", "repark-types"): (NORMAL, BRIDGED),
    ("repark-bridge-datafusion", "repark-conf"): (NORMAL, BRIDGED),
    ("repark-bridge-datafusion", "repark-error"): (NORMAL, BRIDGED),
    ("repark-fn-numeric", "repark-function-api"): (NORMAL, DECLARES),
    ("repark-fn-numeric", "repark-types"): (NORMAL, TYPED),
    ("repark-fn-numeric", "repark-error"): (NORMAL, RAISES),
    ("repark-fn-string", "repark-function-api"): (NORMAL, DECLARES),
    ("repark-fn-string", "repark-types"): (NORMAL, TYPED),
    ("repark-fn-string", "repark-error"): (NORMAL, RAISES),
    ("repark-fn-datetime", "repark-function-api"): (NORMAL, DECLARES),
    ("repark-fn-datetime", "repark-types"): (NORMAL, TYPED),
    ("repark-fn-datetime", "repark-error"): (NORMAL, RAISES),
    ("repark-fn-nested", "repark-function-api"): (NORMAL, DECLARES),
    ("repark-fn-nested", "repark-types"): (NORMAL, TYPED),
    ("repark-fn-nested", "repark-error"): (NORMAL, RAISES),
    ("repark-fn-semi", "repark-function-api"): (NORMAL, DECLARES),
    ("repark-fn-semi", "repark-types"): (NORMAL, TYPED),
    ("repark-fn-semi", "repark-error"): (NORMAL, RAISES),
    ("repark-fn-cast", "repark-function-api"): (NORMAL, DECLARES),
    ("repark-fn-cast", "repark-types"): (NORMAL, TYPED),
    ("repark-fn-cast", "repark-error"): (NORMAL, RAISES),
    ("repark-fn-aggregate", "repark-function-api"): (NORMAL, DECLARES),
    ("repark-fn-aggregate", "repark-types"): (NORMAL, TYPED),
    ("repark-fn-aggregate", "repark-error"): (NORMAL, RAISES),
    ("repark-testkit", "repark-fn-numeric"): (frozenset({"dev"}), ASSEMBLED),
    ("repark-testkit", "repark-fn-string"): (frozenset({"dev"}), ASSEMBLED),
    ("repark-testkit", "repark-fn-datetime"): (frozenset({"dev"}), ASSEMBLED),
    ("repark-testkit", "repark-fn-nested"): (frozenset({"dev"}), ASSEMBLED),
    ("repark-testkit", "repark-fn-semi"): (frozenset({"dev"}), ASSEMBLED),
    ("repark-testkit", "repark-fn-cast"): (frozenset({"dev"}), ASSEMBLED),
    ("repark-testkit", "repark-fn-aggregate"): (frozenset({"dev"}), ASSEMBLED),
    ("repark-testkit", "repark-analyzer"): (
        frozenset({"dev"}),
        "DEV-ONLY: the family cells pass through the analyzer's collation and chained-cast steps "
        "before a declaration binds, as a call does",
    ),
    ("repark-testkit", "repark-semantics-spark"): (
        frozenset({"dev"}),
        "DEV-ONLY: the family cells are compared through the dialect's coercion, the one the "
        "analyzer asks when it binds a call",
    ),
}


def describe_tier(tier: int) -> str:
    """Render a tier as `N (role)` for use in an error message."""
    return f"tier {tier} ({TIER_NAMES.get(tier, 'unnamed')})"


def describe_kinds(kinds: frozenset[str]) -> str:
    """Render a permitted-kind set in a stable order for an error message."""
    return ", ".join(sorted(kinds))


def describe_ring(crate: str) -> str:
    """Render an engine crate's ring as `ring N (name)` for an error message."""
    ring = ENGINE_RINGS[crate]
    label = "beside the rings" if ring == SUPPORT else f"ring {ring}"
    return f"{label} ({ENGINE_RING_NAMES.get(ring, 'unnamed')})"


def layer_name(crate: str) -> str | None:
    """Return the layer name the manifest mirrors for a crate: its tier's or its ring's."""
    if crate in TIERS:
        return TIER_NAMES.get(TIERS[crate])
    if crate in ENGINE_RINGS:
        return ENGINE_RING_NAMES.get(ENGINE_RINGS[crate])
    return None


def engine_packages() -> list[str]:
    """Return the engine crates in name order; every other script reads the list from here."""
    return sorted(ENGINE_RINGS)


def engine_exclude_arguments() -> list[str]:
    """Return `--exclude <crate>` for every engine crate, for the workspace-wide cargo commands."""
    return [argument for name in engine_packages() for argument in ("--exclude", name)]


def is_mapped(crate: str) -> bool:
    """Return True when the crate has a tier or an engine ring."""
    return crate in TIERS or crate in ENGINE_RINGS


def engine_forbidden_reason(source: str, target: str, kind: str) -> str | None:
    """Return why an edge between two engine crates is forbidden, or None if it is permitted."""
    source_ring = ENGINE_RINGS[source]
    target_ring = ENGINE_RINGS[target]
    if target == PLAN_SPEC and source != TESTKIT and source_ring not in PLAN_SPEC_RINGS:
        return (
            "a name is bound once (rule 1): only the front ends (ring 2), analysis (ring 3) and "
            "the test kit may depend on repark-plan-spec (no kind is permitted)"
        )
    if target == TESTKIT and kind != "dev":
        return (
            "the test kit is a dev dependency of any engine crate and a product dependency of none"
        )
    if (
        kind in PRODUCT_KINDS
        and isinstance(source_ring, int)
        and isinstance(target_ring, int)
        and target_ring > source_ring
    ):
        return (
            f"an engine crate depends over a product edge only on a lower ring, or on its own "
            f"ring when declared; {source} is {describe_ring(source)} and {target} is "
            f"{describe_ring(target)}"
        )
    return None


def audit_engine_rings() -> list[str]:
    """Audit the ring map: known rings, one world per crate, and rule 12's names."""
    errors: list[str] = []
    banned = ", ".join(sorted(BANNED_NAME_PARTS))
    for crate in sorted(ENGINE_RINGS):
        ring = ENGINE_RINGS[crate]
        if ring not in ENGINE_RING_NAMES:
            errors.append(
                f"ERROR: engine crate {crate} has unrecognized ring {ring!r} "
                f"(scripts/check_crate_dag.py ENGINE_RINGS) — rings are 0 to 9 and {SUPPORT!r}."
            )
        if crate in TIERS:
            errors.append(
                f"ERROR: {crate} is in both TIERS and ENGINE_RINGS — a crate is an engine crate "
                f"or a crate that exists today, never both."
            )
        parts = crate.removeprefix(INTERNAL_PREFIX).split("-")
        found = sorted(BANNED_NAME_PARTS.intersection(parts))
        if not crate.startswith(INTERNAL_PREFIX) or found:
            errors.append(
                f"ERROR: engine crate {crate} breaks rule 12 — an engine crate is named "
                f"`repark-<its job>`, and no part of the name after the prefix is one of: "
                f"{banned} (found {', '.join(found) or 'no repark- prefix'})."
            )
    return errors


def observed_engine_edges(metadata: dict) -> set[tuple[str, str]]:
    """Return every non-dev edge between two engine crates in the workspace metadata."""
    edges: set[tuple[str, str]] = set()
    for package in metadata.get("packages", []):
        source = package["name"]
        for dependency in package.get("dependencies", []):
            target = dependency["name"]
            if source in ENGINE_RINGS and target in ENGINE_RINGS and edge_kind(dependency) != "dev":
                edges.add((source, target))
    return edges


def longest_engine_chain(edges: set[tuple[str, str]]) -> list[str]:
    """Return the longest dependency chain over the edges, top crate first (rule 12)."""
    nodes = sorted({crate for edge in edges for crate in edge})
    users: dict[str, list[str]] = {node: [] for node in nodes}
    waiting: dict[str, int] = dict.fromkeys(nodes, 0)
    for source, target in sorted(edges):
        users[target].append(source)
        waiting[source] += 1
    best: dict[str, list[str]] = {}
    ready = [node for node in nodes if waiting[node] == 0]
    while ready:
        node = ready.pop()
        below = [best[target] for source, target in sorted(edges) if source == node]
        best[node] = [node, *max(below, key=len, default=[])]
        for user in users[node]:
            waiting[user] -= 1
            if waiting[user] == 0:
                ready.append(user)
    return max(best.values(), key=len, default=[])


def edge_kind(dependency: dict) -> str:
    """Map a `cargo metadata` dependency entry onto this policy's kind vocabulary."""
    # `kind` is null for a normal dependency, "dev" / "build" otherwise; `optional` splits a
    # feature-gated product edge out of `normal` so the two can be permitted separately.
    kind = dependency.get("kind")
    if kind in ("dev", "build"):
        return str(kind)
    return "optional" if dependency.get("optional") else "normal"


def forbidden_reason(source: str, target: str, kind: str) -> str | None:
    """Return why this edge SHAPE is structurally forbidden, or None if it is permitted.

    Role-based, so it holds for edges that do not exist yet: it is applied to the declared
    policy table as well as to the observed workspace.
    """
    source_role = ROLES.get(source, "unclassified")
    target_role = ROLES.get(target, "unclassified")
    if target_role == "bindings":
        return (
            "nothing may depend on the bindings adapter — it reaches DOWN into the engine and is "
            "never depended upon (no kind is permitted)"
        )
    if source_role == "foundation":
        return (
            "the foundation crate depends on nothing internal — it is the bottom that keeps the "
            "DAG acyclic (no kind is permitted)"
        )
    if source_role == "door" and target_role == "door" and kind in PRODUCT_KINDS:
        return (
            "no door -> door product edge, ever: each door keeps its own grammar and they meet "
            "only at tiers 0-1. A `dev` edge for the cross-door test protocol is the only "
            "permitted form"
        )
    if source_role == "capability" and target_role == "door":
        return (
            "a capability crate (kernel / function leaf) may not depend on a user-facing door — "
            "kernels are door-neutral and doors consume them, never the reverse (no kind is "
            "permitted)"
        )
    return None


def audit_policy() -> list[str]:
    """Audit the policy tables themselves, before any workspace edge is inspected."""
    errors: list[str] = []
    for crate, role in sorted(ROLES.items()):
        if role not in ROLE_NAMES:
            errors.append(
                f"ERROR: {crate} has unrecognized role {role!r} (scripts/check_crate_dag.py "
                f"ROLES) — roles are: {', '.join(sorted(ROLE_NAMES))}. An unknown role matches "
                f"no structural rule and would silently disable them all."
            )
    for crate, tier in sorted(TIERS.items()):
        if tier not in TIER_NAMES:
            errors.append(
                f"ERROR: {crate} has unrecognized tier {tier} (scripts/check_crate_dag.py "
                f"TIERS) — tiers are: {', '.join(str(t) for t in sorted(TIER_NAMES))}."
            )
    for crate in sorted(set(TIERS) | set(ROLES)):
        if crate not in TIERS:
            errors.append(
                f"ERROR: {crate} has a ROLES entry but no TIERS entry "
                f"(scripts/check_crate_dag.py) — every crate needs both."
            )
        if crate not in ROLES:
            errors.append(
                f"ERROR: {crate} has a TIERS entry but no ROLES entry "
                f"(scripts/check_crate_dag.py) — every crate needs both."
            )

    errors.extend(audit_engine_rings())
    for (source, target), (kinds, _reason) in sorted(ALLOWED_EDGES.items()):
        for endpoint in (source, target):
            if not is_mapped(endpoint):
                errors.append(
                    f"ERROR: ALLOWED_EDGES names {endpoint} ({source} -> {target}), which is not "
                    f"in the tier map or the ring map (scripts/check_crate_dag.py TIERS, "
                    f"ENGINE_RINGS)."
                )
        if not kinds:
            errors.append(
                f"ERROR: ALLOWED_EDGES row {source} -> {target} permits no kinds — "
                f"delete the row instead."
            )
        for kind in sorted(kinds):
            if kind not in KINDS:
                errors.append(
                    f"ERROR: ALLOWED_EDGES row {source} -> {target} names unknown kind "
                    f"'{kind}' — kinds are: {describe_kinds(KINDS)}."
                )
                continue
            reason = forbidden_reason(source, target, kind)
            if reason is None and source in ENGINE_RINGS and target in ENGINE_RINGS:
                reason = engine_forbidden_reason(source, target, kind)
            if reason is not None:
                errors.append(
                    f"ERROR: the policy DECLARES a forbidden edge — {source} -> {target} "
                    f"(kind: {kind}): {reason}."
                )
            if (
                kind in PRODUCT_KINDS
                and source in TIERS
                and target in TIERS
                and TIERS[target] > TIERS[source]
            ):
                errors.append(
                    f"ERROR: the policy DECLARES a layering inversion — {source} "
                    f"[{describe_tier(TIERS[source])}] -> {target} "
                    f"[{describe_tier(TIERS[target])}] (kind: {kind})."
                )
    return errors


def check_edge(source: str, target: str, kind: str) -> list[str]:
    """Check one observed edge against the structural rules, the edge table, and the tiers."""
    errors: list[str] = []
    reason = forbidden_reason(source, target, kind)
    if reason is None and source in ENGINE_RINGS and target in ENGINE_RINGS:
        reason = engine_forbidden_reason(source, target, kind)
    if reason is not None:
        errors.append(f"ERROR: forbidden edge — {source} -> {target} (kind: {kind}): {reason}.")

    policy = ALLOWED_EDGES.get((source, target))
    crosses = (source in ENGINE_RINGS) != (target in ENGINE_RINGS)
    same_ring = (
        source in ENGINE_RINGS
        and target in ENGINE_RINGS
        and ENGINE_RINGS[source] == ENGINE_RINGS[target]
    )
    if policy is None and crosses:
        errors.append(
            f"ERROR: undeclared edge between the two worlds — {source} -> {target} (kind: "
            f"{kind}). An engine crate and a crate that exists today meet only through a "
            f"declared edge (the bridge's own unit declares the first); add it to ALLOWED_EDGES "
            f"with the kind and a reason, or drop the dependency."
        )
    elif policy is None and same_ring:
        errors.append(
            f"ERROR: undeclared same-ring edge — {source} -> {target} (kind: {kind}), both "
            f"{describe_ring(source)}. Crates in one ring depend on each other only through a "
            f"declared edge: add it to ALLOWED_EDGES in scripts/check_crate_dag.py with the kind "
            f"and a reason, or drop the dependency."
        )
    elif policy is None:
        errors.append(
            f"ERROR: undeclared dependency edge — {source} -> {target} (kind: {kind}). Every "
            f"internal edge must be declared: add it to ALLOWED_EDGES in "
            f"scripts/check_crate_dag.py with the kind and a reason, or drop the dependency."
        )
    elif kind not in policy[0]:
        errors.append(
            f"ERROR: dependency kind not permitted — {source} -> {target} (kind: {kind}); the "
            f"policy allows this edge only as: {describe_kinds(policy[0])}. Reason on file: "
            f"{policy[1]}."
        )

    if (
        kind in PRODUCT_KINDS
        and source in TIERS
        and target in TIERS
        and TIERS[target] > TIERS[source]
    ):
        errors.append(
            f"ERROR: layering inversion — {source} [{describe_tier(TIERS[source])}] depends on "
            f"{target} [{describe_tier(TIERS[target])}] (kind: {kind}). A crate may not depend "
            f"on a strictly higher tier over a product edge; same-tier and downward are allowed."
        )
    return errors


def collect_violations(metadata: dict) -> tuple[list[str], dict[str, int]]:
    """Return (error messages, edge counts by kind).

    Counts are reported on success so a silently-empty run (wrong metadata, wrong cwd) is
    visible.
    """
    errors: list[str] = []
    counts: dict[str, int] = dict.fromkeys(sorted(KINDS), 0)
    # With `--no-deps`, `packages` IS the workspace-member set: every member is internal and
    # policed, whatever it is named.
    packages = list(metadata.get("packages", []))
    present = {p["name"] for p in packages}

    for package in sorted(packages, key=lambda p: p["name"]):
        if not is_mapped(package["name"]):
            errors.append(
                f"ERROR: {package['name']} is not in the tier map or the ring map "
                f"(scripts/check_crate_dag.py TIERS, ENGINE_RINGS) — classify it before it can "
                f"be depended on."
            )
    for crate in engine_packages():
        if crate not in present:
            errors.append(
                f"ERROR: ENGINE_RINGS names {crate}, which is not a workspace member — the ring "
                f"map lists the engine crates that exist, so remove the row or add the crate."
            )
    if errors:
        return errors, counts

    observed: set[tuple[str, str]] = set()
    for package in sorted(packages, key=lambda p: p["name"]):
        source = package["name"]
        for dependency in package.get("dependencies", []):
            target = dependency["name"]
            if target not in present and not target.startswith(INTERNAL_PREFIX):
                continue
            if not is_mapped(target):
                errors.append(
                    f"ERROR: {source} depends on {target}, which is not in the tier map or the "
                    f"ring map (scripts/check_crate_dag.py TIERS, ENGINE_RINGS)."
                )
                continue
            kind = edge_kind(dependency)
            counts[kind] += 1
            observed.add((source, target))
            errors.extend(check_edge(source, target, kind))

    # Drift: a declared edge that no longer exists. Only reported when BOTH endpoints are
    # present in the workspace, so rows for pre-declared crates stay legal.
    for source, target in sorted(ALLOWED_EDGES):
        if source in present and target in present and (source, target) not in observed:
            errors.append(
                f"ERROR: stale policy row — ALLOWED_EDGES declares {source} -> {target} but no "
                f"such dependency exists; remove the row (the table describes the workspace)."
            )

    chain = longest_engine_chain(observed_engine_edges(metadata))
    if len(chain) > MAX_ENGINE_CHAIN:
        errors.append(
            f"ERROR: rule 12 — the longest dependency chain among engine crates is {len(chain)} "
            f"crates (limit {MAX_ENGINE_CHAIN}): {' -> '.join(chain)}."
        )
    return errors, counts


def print_engine_arguments(flag: str, chosen: list[str]) -> int:
    """Print `<flag> <crate>` for the chosen engine crates, or for all when none is chosen."""
    unknown = sorted(set(chosen) - set(ENGINE_RINGS))
    if unknown:
        print(
            f"ERROR: not an engine crate: {', '.join(unknown)} (engine crates: "
            f"{', '.join(engine_packages())})",
            file=sys.stderr,
        )
        return 2
    names = sorted(set(chosen)) or engine_packages()
    print(" ".join(f"{flag} {name}" for name in names))
    return 0


def main(argv: list[str] | None = None) -> int:
    """Apply the rules to `cargo metadata` JSON on stdin, or print the engine crate arguments."""
    arguments = sys.argv[1:] if argv is None else argv
    if arguments == ["--engine-packages", "--bridge"]:
        return print_engine_arguments("-p", [BRIDGE])
    if arguments == ["--engine-packages", "--without-bridge"]:
        return print_engine_arguments("-p", [name for name in engine_packages() if name != BRIDGE])
    if arguments[:1] == ["--engine-packages"]:
        return print_engine_arguments("-p", arguments[1:])
    if arguments == ["--engine-excludes"]:
        return print_engine_arguments("--exclude", [])
    if arguments:
        print(
            "usage: check_crate_dag.py < metadata.json | --engine-packages [crate ...] | "
            "--engine-packages --bridge | --engine-packages --without-bridge | --engine-excludes",
            file=sys.stderr,
        )
        return 2
    try:
        metadata = json.load(sys.stdin)
    except json.JSONDecodeError as error:
        print(f"ERROR: could not parse cargo metadata JSON — {error}", file=sys.stderr)
        return 1

    errors = audit_policy()
    counts: dict[str, int] = dict.fromkeys(sorted(KINDS), 0)
    if not errors:
        errors, counts = collect_violations(metadata)
    if errors:
        for message in errors:
            print(message, file=sys.stderr)
        print(
            "crate-dag: dependency policy violated (see scripts/check_crate_dag.py for the "
            "tier map, the roles, and the allowed-edge table).",
            file=sys.stderr,
        )
        return 1
    internal_count = len(metadata.get("packages", []))
    if internal_count == 0:
        print(
            "ERROR: crate-dag inspected zero internal crates — metadata looks wrong.",
            file=sys.stderr,
        )
        return 1
    edge_count = sum(counts.values())
    if edge_count == 0 and internal_count > 1:
        # With 2+ internal crates the workspace must have at least one internal edge; a
        # single-crate workspace legitimately has zero, so it is not an error.
        print(
            "ERROR: crate-dag inspected zero internal edges — metadata looks wrong.",
            file=sys.stderr,
        )
        return 1
    breakdown = ", ".join(f"{counts[kind]} {kind}" for kind in sorted(KINDS) if counts[kind])
    chain = longest_engine_chain(observed_engine_edges(metadata))
    print(
        f"crate-dag: {edge_count} internal edges clean ({breakdown}) across "
        f"{internal_count} of {len(TIERS) + len(ENGINE_RINGS)} mapped crates; "
        f"{len(ENGINE_RINGS)} engine crates in rings, longest engine chain {len(chain)} "
        f"(limit {MAX_ENGINE_CHAIN})"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
