use std::any::Any;
use std::collections::HashSet;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{Int32Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::session_state::SessionState;
use datafusion::logical_expr::{Expr, LogicalPlan};
use futures::FutureExt;
use repark_bridge_datafusion::{
    Functions, NAMINGS, Naming, Outcome, Planned, Report, Statement, rename_batch,
};
use repark_conf::Snapshot;
use repark_core::{ReparkSession, SqlDialect, StatementOrigin, TempViewSession};
use tempfile::TempDir;

use crate::router::shadow::Said;
use crate::router::shadow::bind::{Parsed, Seen, World, gather, parsed};
use crate::router::shadow::bridge::{self, Sources};
use crate::write_options::StatementWriteOptions;
use crate::{SparkDialect, SparkExtension};

pub(super) struct Fixture {
    pub(super) session: ReparkSession,
    _warehouse: TempDir,
}

pub(super) struct Bridged {
    pub(super) outcome: Outcome,
    pub(super) rows: Vec<String>,
    pub(super) names: Vec<String>,
    pub(super) foreign: Vec<String>,
    pub(super) plan: Option<LogicalPlan>,
}

fn batch(k: Vec<Option<i32>>, v: Vec<Option<&str>>) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("v", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int32Array::from(k)),
            Arc::new(StringArray::from(v)),
        ],
    )
    .expect("batch")
}

pub(super) fn named_like_ids(first: &str, second: &str) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new(first, DataType::Int32, false),
            Field::new(second, DataType::Int32, false),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![10])),
            Arc::new(Int32Array::from(vec![20])),
        ],
    )
    .expect("batch")
}

pub(super) const T_ROWS: &str = "(1, 1, named_struct('x', 1, 'y', 7)), (2, 2, named_struct('x', 2, 'y', 7)), (3, NULL, named_struct('x', CAST(NULL AS INT), 'y', 7)), (4, 4, named_struct('x', 4, 'y', 7)), (5, 5, named_struct('x', 5, 'y', 7)), (6, -1, named_struct('x', -1, 'y', 7))";

pub(super) async fn fixture() -> Fixture {
    fixture_with(&[]).await
}

pub(super) async fn fixture_with(settings: &[(&str, &str)]) -> Fixture {
    let warehouse = TempDir::new().expect("warehouse");
    let mut builder = ReparkSession::builder()
        .with_extension(Arc::new(SparkExtension))
        .with_sql_dialect(Arc::new(SparkDialect) as Arc<dyn SqlDialect>)
        .config("spark.sql.catalog.ice.type", "hadoop")
        .config(
            "spark.sql.catalog.ice.warehouse",
            warehouse.path().to_str().expect("utf-8 warehouse"),
        );
    for (key, value) in settings {
        builder = builder.config(*key, *value);
    }
    let session = builder.build().expect("spark session");
    session
        .register_configured_catalogs()
        .await
        .expect("configured catalogs");
    for sql in [
        "CREATE NAMESPACE IF NOT EXISTS ice.ns".to_string(),
        "CREATE TABLE ice.ns.t (id INT, k INT, st STRUCT<x: INT, y: INT>) USING iceberg"
            .to_string(),
        format!("INSERT INTO ice.ns.t VALUES {T_ROWS}"),
        "CREATE TABLE ice.ns.sx (x INT, y INT) USING iceberg".to_string(),
        "INSERT INTO ice.ns.sx VALUES (1, 10), (2, 25), (5, 60)".to_string(),
    ] {
        session
            .sql(&sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    let l = batch(
        vec![Some(1), Some(2), Some(2), Some(3), None],
        vec![Some("a"), Some("b"), Some("c"), None, Some("e")],
    );
    let r = batch(
        vec![Some(2), Some(3), Some(4), None],
        vec![Some("b"), Some("x"), Some("y"), Some("e")],
    );
    session
        .create_or_replace_temp_view("l", vec![l])
        .expect("l");
    session
        .create_or_replace_temp_view("r", vec![r])
        .expect("r");
    Fixture {
        session,
        _warehouse: warehouse,
    }
}

pub(super) async fn bound(fx: &Fixture, sql: &str) -> (World, Statement) {
    let ctx = fx.session.context();
    let catalogs = fx.session.catalogs_snapshot();
    let temp_views: &dyn TempViewSession = &fx.session;
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    let result = Box::pin(crate::router::execute_on_old_route(
        ctx,
        &catalogs,
        sql,
        &read_only,
        &options,
        Some(temp_views),
    ))
    .await;
    assert!(
        result.is_ok(),
        "the old route answers {sql}: {:?}",
        result.err()
    );
    let seen = Seen {
        ctx,
        catalogs: &catalogs,
        temp_views: Some(temp_views),
        said: Said {
            origin: StatementOrigin::User,
            original: Some(sql),
        },
        sql,
        result: &result,
        old: Duration::ZERO,
        rows: false,
    };
    let (settings, measured) = read(&seen, sql);
    let measured = parses(sql, measured);
    let world = gather(&seen, &measured, settings).await;
    let statement = world
        .bind(&measured, sql, &result, "Query")
        .and_then(|(_, held)| held)
        .unwrap_or_else(|error| panic!("{sql} binds: {error}"));
    (world, statement.expect("a bound query"))
}

pub(super) async fn binding(fx: &Fixture, sql: &str) -> Result<(), String> {
    let ctx = fx.session.context();
    let catalogs = fx.session.catalogs_snapshot();
    let temp_views: &dyn TempViewSession = &fx.session;
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    let result = Box::pin(crate::router::execute_on_old_route(
        ctx,
        &catalogs,
        sql,
        &read_only,
        &options,
        Some(temp_views),
    ))
    .await;
    let seen = Seen {
        ctx,
        catalogs: &catalogs,
        temp_views: Some(temp_views),
        said: Said {
            origin: StatementOrigin::User,
            original: Some(sql),
        },
        sql,
        result: &result,
        old: Duration::ZERO,
        rows: false,
    };
    let (settings, measured) = read(&seen, sql);
    let measured = parses(sql, measured);
    let world = gather(&seen, &measured, settings).await;
    world
        .bind(&measured, sql, &result, "Query")
        .and_then(|(_, held)| held)
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn read(seen: &Seen<'_>, sql: &str) -> (Snapshot, Parsed) {
    parsed(seen, sql).unwrap_or_else(|unread| panic!("{sql}: {}", unread.outcome()))
}

fn parses(sql: &str, parsed: Parsed) -> repark_parser_spark::Measured {
    match parsed {
        Ok(Some(Ok(measured))) => measured,
        Ok(Some(Err(error))) | Err(error) => panic!("{sql} parses: {error}"),
        Ok(None) => panic!("{sql} parses without a panic"),
    }
}

pub(super) struct Refused {
    pub(super) old: String,
    pub(super) outcome: String,
    pub(super) answer: Option<Ran>,
}

pub(super) async fn refused(fx: &Fixture, sql: &str) -> Refused {
    let ctx = fx.session.context();
    let catalogs = fx.session.catalogs_snapshot();
    let temp_views: &dyn TempViewSession = &fx.session;
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    let old = |text: &'static str| {
        Box::pin(crate::router::execute_on_old_route(
            ctx,
            &catalogs,
            text,
            &read_only,
            &options,
            Some(temp_views),
        ))
    };
    let result = Box::pin(crate::router::execute_on_old_route(
        ctx,
        &catalogs,
        sql,
        &read_only,
        &options,
        Some(temp_views),
    ))
    .await;
    let Err(error) = &result else {
        panic!("the old route answers {sql}");
    };
    let stand_in = old("SELECT 1").await;
    let seen = Seen {
        ctx,
        catalogs: &catalogs,
        temp_views: Some(temp_views),
        said: Said {
            origin: StatementOrigin::User,
            original: Some(sql),
        },
        sql,
        result: &result,
        old: Duration::ZERO,
        rows: false,
    };
    let (settings, measured) = read(&seen, sql);
    let measured = parses(sql, measured);
    let world = gather(&seen, &measured, settings).await;
    let statement = world
        .bind(&measured, sql, &stand_in, "Query")
        .and_then(|(_, held)| held)
        .unwrap_or_else(|error| panic!("{sql} binds: {error}"));
    let statement = statement.expect("a bound query");
    let state = ctx.state();
    let functions = Functions::of(&state);
    let sources = Sources {
        scans: &world.scans,
        session: &world.session,
        temp_views: Some(temp_views),
    };
    let report = bridge::report(
        &sources,
        &statement,
        &state,
        &functions,
        Naming::Hash,
        |report| report,
    );
    let answer = match &report.planned {
        Some(planned) => Some(ran(&state, planned).await),
        None => None,
    };
    Refused {
        old: error.to_string(),
        outcome: summary(&report.outcome),
        answer,
    }
}

pub(super) async fn reported(
    fx: &Fixture,
    sql: &str,
    naming: Naming,
    state: &SessionState,
    functions: &Functions,
) -> Report {
    let (world, statement) = bound(fx, sql).await;
    let temp_views: &dyn TempViewSession = &fx.session;
    let sources = Sources {
        scans: &world.scans,
        session: &world.session,
        temp_views: Some(temp_views),
    };
    bridge::report(&sources, &statement, state, functions, naming, |report| {
        report
    })
}

pub(super) type Ran = Result<(Vec<String>, Vec<String>), String>;

pub(super) struct Attempt {
    pub(super) outcome: String,
    pub(super) answer: Option<Ran>,
    pub(super) foreign: Vec<String>,
}

fn panicked(payload: &(dyn Any + Send)) -> String {
    let text = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|text| (*text).to_string())
        })
        .unwrap_or_default();
    format!("panic: {text}")
}

pub(super) async fn attempt(fx: &Fixture, sql: &str, naming: Naming) -> Attempt {
    let state = fx.session.context().state();
    let functions = Functions::of(&state);
    let report = match AssertUnwindSafe(reported(fx, sql, naming, &state, &functions))
        .catch_unwind()
        .await
    {
        Ok(report) => report,
        Err(payload) => {
            return Attempt {
                outcome: panicked(payload.as_ref()),
                answer: None,
                foreign: Vec::new(),
            };
        }
    };
    let Some(planned) = &report.planned else {
        return Attempt {
            outcome: summary(&report.outcome),
            answer: None,
            foreign: Vec::new(),
        };
    };
    let answer = AssertUnwindSafe(ran(&state, planned))
        .catch_unwind()
        .await
        .unwrap_or_else(|payload| Err(panicked(payload.as_ref())));
    Attempt {
        outcome: summary(&report.outcome),
        answer: Some(answer),
        foreign: foreign(naming, &planned.plan),
    }
}

pub(super) async fn bridged_with(
    fx: &Fixture,
    sql: &str,
    naming: Naming,
    state: &SessionState,
    functions: &Functions,
) -> Bridged {
    let report = reported(fx, sql, naming, state, functions).await;
    let Some(planned) = report.planned else {
        return Bridged {
            outcome: report.outcome,
            rows: Vec::new(),
            names: Vec::new(),
            foreign: Vec::new(),
            plan: None,
        };
    };
    let (rows, names) = ran(state, &planned)
        .await
        .unwrap_or_else(|error| panic!("{sql} {error}"));
    Bridged {
        outcome: report.outcome,
        rows,
        names,
        foreign: foreign(naming, &planned.plan),
        plan: Some(planned.plan),
    }
}

pub(super) async fn ran(state: &SessionState, planned: &Planned) -> Ran {
    let physical = state
        .query_planner()
        .create_physical_plan(&planned.plan, state)
        .await
        .map_err(|error| format!("plans: {error}"))?;
    let batches = datafusion::physical_plan::collect(physical, state.task_ctx())
        .await
        .map_err(|error| format!("runs: {error}"))?;
    let batches: Vec<RecordBatch> = batches
        .iter()
        .map(|batch| rename_batch(batch, &planned.rename).expect("renamed"))
        .collect();
    let names = batches.first().map_or_else(Vec::new, |batch| {
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect()
    });
    Ok((rows(&batches), names))
}

pub(super) async fn bridged(fx: &Fixture, sql: &str, naming: Naming) -> Bridged {
    let state = fx.session.context().state();
    let functions = Functions::of(&state);
    bridged_with(fx, sql, naming, &state, &functions).await
}

pub(super) fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut out = Vec::new();
    for batch in batches {
        let formatters: Vec<ArrayFormatter<'_>> = batch
            .columns()
            .iter()
            .map(|array| ArrayFormatter::try_new(array.as_ref(), &options).expect("formatter"))
            .collect();
        for row in 0..batch.num_rows() {
            out.push(
                formatters
                    .iter()
                    .map(|formatter| formatter.value(row).to_string())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    out.sort();
    out
}

pub(super) fn foreign(naming: Naming, plan: &LogicalPlan) -> Vec<String> {
    let mut found = Vec::new();
    let _ = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|part| {
                if let Expr::Column(column) = part {
                    let by_relation = column
                        .relation
                        .as_ref()
                        .is_some_and(|relation| naming.parse_relation(relation.table()).is_some());
                    if naming.parse(&column.name).is_none()
                        && !by_relation
                        && !column.name.starts_with("__")
                    {
                        found.push(column.flat_name());
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    });
    found.sort();
    found.dedup();
    found
}

pub(super) struct Answer {
    pub(super) sql: &'static str,
    pub(super) outcome: &'static str,
    pub(super) names: &'static [&'static str],
    pub(super) types: &'static [&'static str],
    pub(super) spark: &'static [&'static str],
}

pub(super) fn summary(outcome: &Outcome) -> String {
    let Outcome::Drift(found) = outcome else {
        return outcome.text();
    };
    let classes: Vec<String> = found
        .iter()
        .map(|one| {
            format!(
                "{}/{}/{}",
                one.class.name(),
                one.stage.name(),
                one.rule.as_deref().unwrap_or("-")
            )
        })
        .collect();
    format!("drift {}", classes.join(" "))
}

pub(super) async fn shown_types(fx: &Fixture, sql: &str) -> Vec<String> {
    let (_, statement) = bound(fx, sql).await;
    let Statement::Query(query) = &statement else {
        panic!("{sql} is not a query");
    };
    query
        .input
        .shows()
        .iter()
        .map(|shown| shown.data_type.simple_string())
        .collect()
}

pub(super) async fn answers_as_spark(fx: &Fixture, answers: &[Answer]) {
    let mut found = Vec::new();
    for answer in answers {
        assert_eq!(
            shown_types(fx, answer.sql).await,
            answer.types,
            "{}",
            answer.sql
        );
        for naming in NAMINGS {
            let seen = bridged(fx, answer.sql, naming).await;
            let outcome = summary(&seen.outcome);
            if outcome != answer.outcome {
                found.push(format!("{naming:?} {}: outcome {outcome}", answer.sql));
                continue;
            }
            if seen.plan.is_none() {
                continue;
            }
            assert_eq!(seen.rows, expect(answer.spark), "{naming:?} {}", answer.sql);
            assert_eq!(seen.names, answer.names, "{naming:?} {}", answer.sql);
            assert!(
                seen.foreign.is_empty(),
                "{naming:?} {}: {:?}",
                answer.sql,
                seen.foreign
            );
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

pub(super) async fn mismatches(fx: &Fixture, answers: &[Answer]) -> Vec<String> {
    let mut found = Vec::new();
    for answer in answers {
        let types = shown_types(fx, answer.sql).await;
        if types != answer.types {
            found.push(format!("{}: types {types:?}", answer.sql));
        }
        for naming in NAMINGS {
            let seen = attempt(fx, answer.sql, naming).await;
            if seen.outcome != answer.outcome {
                found.push(format!(
                    "{naming:?} {}: outcome {}",
                    answer.sql, seen.outcome
                ));
            }
            match seen.answer {
                None => {}
                Some(Err(error)) => found.push(format!("{naming:?} {}: {error}", answer.sql)),
                Some(Ok((rows, names))) => {
                    if rows != expect(answer.spark) {
                        found.push(format!("{naming:?} {}: rows {rows:?}", answer.sql));
                    }
                    if names != answer.names {
                        found.push(format!("{naming:?} {}: names {names:?}", answer.sql));
                    }
                }
            }
            if !seen.foreign.is_empty() {
                found.push(format!(
                    "{naming:?} {}: foreign {:?}",
                    answer.sql, seen.foreign
                ));
            }
        }
    }
    found
}

pub(super) fn expect(rows: &[&str]) -> Vec<String> {
    let mut out: Vec<String> = rows.iter().map(|row| (*row).to_string()).collect();
    out.sort();
    out
}
