use datafusion::common::Column;
use datafusion::execution::FunctionRegistry;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{JoinType, LogicalPlanBuilder};
use datafusion::prelude::SessionContext;
use repark_bridge_datafusion::{
    Class, ColumnId, Functions, NAMINGS, Naming, Outcome, REMOVED_ANALYZER_RULES, Stage, analyzer,
    joins_by_name, kept_analyzer_rules,
};

mod call_cast_answers;
mod call_casts;
mod cases;
mod chains;
mod combine;
mod deep;
mod elements;
mod fixture;
mod folded_nulls;
mod function_flags;
mod functions;
mod generator_answers;
mod generators;
mod grouping_answers;
mod grouping_sets;
mod maps;
mod nanos;
mod nanos_steps;
mod nanos_unlike;
mod nested;
mod nested_answers;
mod nested_nanos;
mod relations;
mod rules;
mod shapes;
mod struct_keys;
mod subqueries;
mod subquery_answers;
mod unions;
mod window_answers;
mod windows;
mod zones;

use fixture::{bridged, bridged_with, expect, fixture, named_like_ids};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_user_name_never_reaches_datafusion_above_its_scan() {
    let fx = fixture().await;
    for naming in NAMINGS {
        let first = naming.id(ColumnId::new(1));
        let second = naming.id(ColumnId::new(2));
        fx.session
            .create_or_replace_temp_view("w", vec![named_like_ids(&first, &second)])
            .expect("w");
        let sql = format!(
            "SELECT `{}` AS a, `{}` AS b FROM w",
            second.replace('`', "``"),
            first.replace('`', "``")
        );
        let seen = bridged(&fx, &sql, naming).await;
        assert_eq!(seen.outcome, Outcome::Bridged, "{naming:?}");
        assert_eq!(seen.rows, expect(&["20|10"]), "{naming:?}");
        assert_eq!(seen.names, ["a", "b"], "{naming:?}");
        assert!(seen.foreign.is_empty(), "{naming:?}: {:?}", seen.foreign);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeated_output_name_keeps_every_column() {
    let fx = fixture().await;
    for (sql, names, rows) in [
        (
            "SELECT l.k, r.k FROM l JOIN r ON l.k = r.k",
            ["k", "k"],
            vec!["2|2", "2|2", "3|3"],
        ),
        (
            "SELECT l.v, r.v FROM l JOIN r ON l.k = r.k",
            ["v", "v"],
            vec!["b|b", "c|b", "NULL|x"],
        ),
    ] {
        let seen = bridged(&fx, sql, Naming::Hash).await;
        assert_eq!(seen.outcome, Outcome::Bridged, "{sql}");
        assert_eq!(seen.names, names, "{sql}");
        assert_eq!(seen.rows, expect(&rows), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_set_operation_gives_fresh_output_ids() {
    let fx = fixture().await;
    for sql in [
        "SELECT k FROM l WHERE k = 1 UNION ALL SELECT k FROM r WHERE k = 4",
        "SELECT k FROM l INTERSECT SELECT k FROM r",
        "SELECT k FROM l EXCEPT SELECT k FROM r",
    ] {
        let (_, statement) = fixture::bound(&fx, sql).await;
        let (fresh, left) = shapes::set_ids(&statement).expect("a set operation");
        assert!(fresh.iter().all(|id| !left.contains(id)), "{sql}");
        let seen = bridged(&fx, sql, Naming::Hash).await;
        assert_eq!(seen.outcome, Outcome::Bridged, "{sql}");
        assert_eq!(seen.names, ["k"], "{sql}");
    }
    let seen = bridged(
        &fx,
        "SELECT k FROM l WHERE k = 1 UNION ALL SELECT k FROM r WHERE k = 4",
        Naming::Hash,
    )
    .await;
    assert_eq!(seen.rows, expect(&["1", "4"]));
    let seen = bridged(
        &fx,
        "SELECT k FROM l INTERSECT SELECT k FROM r",
        Naming::Hash,
    )
    .await;
    assert_eq!(seen.rows, expect(&["2", "3", "NULL"]));
    let seen = bridged(&fx, "SELECT k FROM l EXCEPT SELECT k FROM r", Naming::Hash).await;
    assert_eq!(seen.rows, expect(&["1"]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_by_name_is_refused() {
    let ctx = SessionContext::new();
    let state = ctx.state();
    let side = |name: &str| {
        LogicalPlanBuilder::from(
            state
                .optimizer()
                .optimize(
                    LogicalPlanBuilder::empty(true)
                        .project(vec![datafusion::logical_expr::lit(1).alias("k")])
                        .expect("project")
                        .build()
                        .expect("plan"),
                    &state,
                    |_, _| {},
                )
                .expect("side"),
        )
        .alias(name)
        .expect("alias")
        .build()
        .expect("aliased")
    };
    let using = LogicalPlanBuilder::from(side("a"))
        .join_using(side("b"), JoinType::Inner, vec![Column::from_name("k")])
        .expect("using")
        .build()
        .expect("plan");
    assert!(joins_by_name(&using));
    let plain = state.create_logical_plan("SELECT 1").await.expect("plan");
    assert!(!joins_by_name(&plain));
    let fx = fixture().await;
    let seen = bridged(&fx, "SELECT * FROM l JOIN r USING (k)", Naming::Hash).await;
    assert_eq!(seen.outcome, Outcome::Bridged);
    assert_eq!(seen.names, ["k", "v", "v"]);
    assert_eq!(seen.rows, expect(&["2|b|b", "2|c|b", "3|NULL|x"]));
    assert!(!joins_by_name(&seen.plan.expect("planned")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_type_datafusion_changes_is_recorded_as_drift() {
    let fx = fixture().await;
    let seen = bridged(&fx, "SELECT CAST(' 7' AS BIGINT) AS b", Naming::Hash).await;
    let Outcome::Drift(found) = &seen.outcome else {
        panic!("no drift recorded: {:?}", seen.outcome);
    };
    assert_eq!(
        found
            .iter()
            .map(|drift| (
                drift.stage,
                drift.class,
                drift.name.as_str(),
                drift.expected.clone(),
                drift.found.clone()
            ))
            .collect::<Vec<_>>(),
        [(
            Stage::Optimize,
            Class::Narrowed,
            "b",
            ("bigint".to_string(), true),
            ("bigint".to_string(), false)
        )]
    );
    assert_eq!(seen.rows, expect(&["7"]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drift_of_each_class_is_recorded_with_its_class_and_stage() {
    let fx = fixture().await;
    for (sql, class, stage, rule, expected, found) in [
        (
            "SELECT CAST(' 7' AS BIGINT) AS b",
            Class::Narrowed,
            Stage::Optimize,
            "optimize_projections",
            ("bigint", true),
            ("bigint", false),
        ),
        (
            "SELECT CAST(TIMESTAMP_NTZ '2000-01-01 00:00:00' AS TIMESTAMP) AS b",
            Class::Widened,
            Stage::Analyze,
            "spark_ltz_timestamp_cast",
            ("timestamp", false),
            ("timestamp", true),
        ),
        (
            "SELECT make_timestamp_ntz(2000, 1, 1, 0, 0, 0) AS b",
            Class::Widened,
            Stage::Analyze,
            repark_bridge_datafusion::TRANSLATION,
            ("timestamp_ntz", false),
            ("timestamp_ntz", true),
        ),
        (
            "SELECT named_struct('a', 1, 'b', 2) AS b UNION ALL SELECT CAST(NULL AS STRUCT<b: INT, a: INT>) AS b",
            Class::Retyped,
            Stage::Analyze,
            "spark_nullability",
            ("struct<a:int,b:int>", false),
            ("struct<a:int,b:int>", false),
        ),
    ] {
        let seen = bridged(&fx, sql, Naming::Hash).await;
        let Outcome::Drift(drift) = &seen.outcome else {
            panic!("{sql}: no drift recorded: {:?}", seen.outcome);
        };
        assert_eq!(
            drift
                .iter()
                .map(|one| (
                    one.class,
                    one.stage,
                    one.rule.as_deref(),
                    one.name.as_str(),
                    (one.expected.0.as_str(), one.expected.1),
                    (one.found.0.as_str(), one.found.1),
                ))
                .collect::<Vec<_>>(),
            [(class, stage, Some(rule), "b", expected, found)],
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn functions_are_called_by_handle_not_by_name() {
    let fx = fixture().await;
    let state = fx.session.context().state();
    let functions = Functions::of(&state);
    let mut without = SessionStateBuilder::new_from_existing(state.clone()).build();
    for name in ["upper", "max", "count"] {
        let _ = without.deregister_udf(name);
        let _ = without.deregister_udaf(name);
    }
    let sql = "SELECT upper(v) AS u, count(k) AS n, max(k) AS m FROM l GROUP BY upper(v)";
    let seen = bridged_with(&fx, sql, Naming::Hash, &without, &functions).await;
    assert_eq!(seen.outcome, Outcome::Bridged);
    assert_eq!(
        seen.rows,
        expect(&["A|1|1", "B|1|2", "C|1|2", "E|0|NULL", "NULL|1|3"])
    );
    let empty = Functions::default();
    let missing = bridged_with(&fx, sql, Naming::Hash, &state, &empty).await;
    assert_eq!(
        missing.outcome,
        Outcome::NotBridged("function upper".to_string())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rule_list_is_todays_analyzer_without_three_entries() {
    let fx = fixture().await;
    let state = fx.session.context().state();
    let today: Vec<&str> = state
        .analyzer()
        .rules
        .iter()
        .map(|rule| rule.name())
        .collect();
    let kept: Vec<String> = kept_analyzer_rules(&state)
        .iter()
        .map(|rule| rule.name().to_string())
        .collect();
    assert_eq!(
        REMOVED_ANALYZER_RULES,
        ["type_coercion", "spark_integral_literal"]
    );
    assert_eq!(today.len(), 63, "{today:?}");
    assert_eq!(
        today
            .iter()
            .filter(|name| REMOVED_ANALYZER_RULES.contains(name))
            .count(),
        3
    );
    assert_eq!(kept, rules::KEPT, "{kept:?}");
    let planning = analyzer(&state);
    let planned: Vec<&str> = planning.rules.iter().map(|rule| rule.name()).collect();
    assert_eq!(planned, rules::KEPT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_shadow_bridge_changes_no_answer_and_no_error() {
    let dir = tempfile::tempdir().expect("dir");
    shapes::changes_nothing(dir.path()).await;
}
