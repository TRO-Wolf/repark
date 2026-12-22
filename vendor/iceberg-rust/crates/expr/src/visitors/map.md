<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# map.md — crates/expr/src/visitors/

## Purpose

Predicate visitors and evaluators over bound expressions (Java `api/.../expressions/`): the pruning
and projection machinery used by scan planning, conflict validation, and residual evaluation. The
predicate types are in `crates/format/src/expr/`.

## Contents

| File | Java analogue | Used for |
|---|---|---|
| `bound_predicate_visitor.rs` | `ExpressionVisitors` | the bound visitor trait + the recursive post-order `visit`; depth-capped by `MAX_PREDICATE_DEPTH` (defined in `crates/format/src/expr/predicate.rs`, derived from a measured per-level stack cost) |
| `predicate_visitor.rs` | `ExpressionVisitors` | the UNBOUND visitor trait + `visit`. **`#[cfg(test)]` only** — `RewriteNotVisitor` was its last implementor; retained as the differential oracle for the iterative `Predicate::rewrite_not` |
| `manifest_evaluator.rs` | `ManifestEvaluator` | prune whole manifests via partition-summary bounds |
| `expression_evaluator.rs` | `Evaluators` | evaluate a bound predicate against a concrete struct (e.g. a partition value) |
| `inclusive_metrics_evaluator.rs` | `InclusiveMetricsEvaluator` | "might this FILE contain matching rows?" — file pruning AND write-side conflict detection (`first_conflicting_file`) |
| `strict_metrics_evaluator.rs` | `StrictMetricsEvaluator` | "do ALL rows match?" |
| `aggregate_evaluator.rs` | `UnboundAggregate`/`BoundAggregate`/`AggregateEvaluator` (`CountStar`/`CountNonNull`/`MinAggregate`/`MaxAggregate`) | compute `count(*)`/`count(col)`/`min`/`max` from `DataFile` metrics with no data scan; a missing required metric invalidates the aggregate (not pushable → engine scans). `Extract` (variant shredding) is CUT. Not yet wired to a scan consumer. |
| `inclusive_projection.rs` / `strict_projection.rs` | `Projections` | row filter → partition-space predicate via `Transform::project`/`strict_project` |
| `residual_evaluator.rs` | `ResidualEvaluator` | partial-evaluate a row filter against partition values → residual (strict-true ⇒ `AlwaysTrue`, inclusive-false ⇒ `AlwaysFalse`, else keep); `residual_bound_for` binds to the snapshot schema and memoizes by partition only (`RwLock` map, poison-recovered, soft-cap 8192 inserts; bind case must match evaluator `case_sensitive`) for scan planning |
| `rewrite_not.rs` | `RewriteNot` | **`#[cfg(test)]` only.** The production NOT-elimination pre-pass now lives in `crates/format/src/expr/predicate.rs` as the explicit-stack `Predicate::rewrite_not` / `BoundPredicate::rewrite_not`; this visitor is kept solely as their differential oracle |
| `predicate_walk_tests.rs` | | **test-only**: the predicate tests that need a visitor (depth limit, `rewrite_not` oracle, container null tests) |
| `page_index_evaluator.rs` / `row_group_metrics_evaluator.rs` | (parquet) | Parquet-level pruning in the arrow reader. The page-index evaluator treats a predicate id absent from the snapshot schema (an equality delete on a dropped key) as unevaluable and selects all rows; the row-group evaluator never consults the schema for the survival-predicate shapes (`!=` / null arms) and is unchanged |

## I want to...

| I want to... | go to |
|---|---|
| Prune at the right granularity | manifest → `manifest_evaluator`; file → `inclusive_metrics_evaluator`; row-group/page → the two parquet evaluators |
| Add a write-side conflict check | reuse `inclusive_metrics_evaluator` via `transaction/snapshot.rs::first_conflicting_file` — do not re-implement the metrics decision |
| Understand residuals | `residual_evaluator.rs` (the Javadoc `day(ts)` 4-case example is a test) |

## Pointers

- **Predicate trees and binding:** [crates/format/src/expr/map.md](../../../format/src/expr/map.md) · **Related:**
  [scan/map.md](../../../iceberg/src/scan/map.md) (consumer), `crates/format/src/transform/` (`project`/`strict_project`),
  [transaction/map.md](../../../iceberg/src/transaction/map.md) (conflict validation consumer)

## Debug

### Known failure modes

| Symptom | Likely cause |
|---|---|
| Over- or under-pruning files | Inclusive vs strict confusion — inclusive answers "might match" (prune only on definite NO), strict answers "all match"; swapping them is a known mutation target |
| Missing-metrics file behavior wrong | A file with absent counts/bounds must be treated as "might match" (cannot prune) — check the `None` arms |
| Residual keeps/drops the wrong branch | The strict-projection-true / inclusive-projection-false short-circuits are order-sensitive; the partition-value substitution must use the file's own spec |
| Evaluator panics on NOT | Run `BoundPredicate::rewrite_not` first — evaluators assume NOT-free bound predicates |
| `DataInvalid: ... exceeds maximum depth` from a scan | The filter nests deeper than `MAX_PREDICATE_DEPTH` (`crates/format/src/expr/predicate.rs`). Java has no such limit, so treat it as OURS: check whether a caller is LEFT-folding conjuncts (one per equality-delete file, one per pushed-down filter) where a balanced fold would keep the tree shallow. The limit is a measured stack budget — raising it needs the measurement redone, not a bigger guess |
| Aggregate returns a wrong number | A missing required metric must INVALIDATE the aggregate (`all_valid()`→false, `results()`→`None`), never produce a partial count/min/max. Check `aggregate_evaluator.rs::has_value` — `count(col)` needs both value+null counts; `min`/`max` need the bound or an all-null column |

### First checks

- Write a single-file reproduction pinning the exact bound predicate + metrics map; the unit-test
  fixtures in each module show the shape.
- Cross-check the truth table against the Java class named in Contents — line-level parity is the
  contract here.

### Escalate to

- Binding/term issues → `crates/format/src/expr/`. Transform projection bugs → `crates/format/src/transform/`.
