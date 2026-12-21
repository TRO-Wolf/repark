use repark_bridge_datafusion::{NAMINGS, Naming};
use repark_functions::ansi::SparkAnsiConfig;

use super::fixture::{Fixture, answers_as_spark, attempt, expect, fixture, refused};
use super::subquery_answers::{
    BELOW_SET, BELOW_SET_FAILS, HAVING_ZERO, HELD, ORDERED, SCALAR, SPARK_TOO_MANY, STAMP, STAMPS,
    TOO_MANY, UNAGGREGATED, in_list_rows,
};
use super::windows::{Pinned, pinned};
use crate::router::shadow::settings::tests::set_zone;

const SETTINGS: [(&str, bool); 5] = [
    ("UTC", true),
    ("America/New_York", true),
    ("America/New_York", false),
    ("Asia/Kolkata", true),
    ("Asia/Kolkata", false),
];

fn set(fx: &Fixture, zone: &str, ansi: bool) {
    set_zone(&fx.session, zone);
    let state = fx.session.context().state_ref();
    let mut state = state.write();
    *state.config_mut() =
        repark_core::spark_nullable::with_partition_pruning_ansi(state.config().clone(), ansi);
    state
        .config_mut()
        .options_mut()
        .extensions
        .get_mut::<SparkAnsiConfig>()
        .expect("the session's ansi carrier")
        .enabled = ansi;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scalar_subqueries_answer_as_spark_in_two_zones_with_ansi_on_and_off() {
    let fx = fixture().await;
    for (zone, ansi) in SETTINGS {
        set(&fx, zone, ansi);
        answers_as_spark(&fx, &SCALAR).await;
        let single = &super::subquery_answers::IN_LIST_SINGLE;
        if ansi {
            answers_as_spark(&fx, std::slice::from_ref(single)).await;
        } else {
            let seen = refused(&fx, single.sql).await;
            assert!(
                seen.old.contains("IN-LIST-SCALAR-SUBQUERY-ROWS-1"),
                "{}",
                seen.old
            );
            assert_eq!(seen.outcome, single.outcome);
            assert_eq!(
                seen.answer,
                Some(Ok((
                    expect(single.spark),
                    single.names.iter().map(|name| name.to_string()).collect()
                )))
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scalar_subquery_of_two_rows_raises_as_spark() {
    let fx = fixture().await;
    for (zone, ansi) in SETTINGS {
        set(&fx, zone, ansi);
        for (sql, outcome) in TOO_MANY {
            for naming in NAMINGS {
                let seen = attempt(&fx, sql, naming).await;
                assert_eq!(seen.outcome, outcome, "{zone} {ansi} {sql}");
                let Some(Err(error)) = seen.answer else {
                    panic!("{sql} answers {:?}", seen.answer);
                };
                assert!(error.contains(SPARK_TOO_MANY), "{sql}: {error}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scalar_subquery_over_a_timestamp_answers_as_spark_in_three_zones() {
    let fx = fixture().await;
    for (zone, shown) in STAMPS {
        for ansi in [true, false] {
            set(&fx, zone, ansi);
            for naming in NAMINGS {
                let seen = attempt(&fx, STAMP, naming).await;
                assert_eq!(seen.outcome, "bridged", "{zone} {ansi}");
                assert_eq!(
                    seen.answer,
                    Some(Ok((expect(&[shown]), vec!["r".to_string()]))),
                    "{zone} {ansi}"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subqueries_this_unit_does_not_bridge_name_their_kind() {
    let fx = fixture().await;
    for (sql, outcome) in HELD {
        let seen = attempt(&fx, sql, Naming::Hash).await;
        assert_eq!(seen.outcome, outcome, "{sql}");
        assert!(seen.answer.is_none(), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unaggregated_correlated_scalar_subquery_is_held_where_today_raises() {
    let fx = fixture().await;
    let seen = refused(&fx, UNAGGREGATED).await;
    assert!(
        seen.old
            .contains("Correlated scalar subquery must be aggregated"),
        "{}",
        seen.old
    );
    assert_eq!(
        seen.outcome,
        "not bridged Subquery scalar correlated without an aggregate"
    );
    assert!(seen.answer.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scalar_subquery_left_in_a_sort_after_optimize_is_not_bridged() {
    let fx = fixture().await;
    for naming in NAMINGS {
        let seen = attempt(&fx, ORDERED, naming).await;
        assert_eq!(
            seen.outcome,
            "not bridged ScalarSubquery left after optimize"
        );
        assert!(seen.answer.is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_bridge_optimizer_runs_todays_three_subquery_rules_unchanged() {
    let fx = fixture().await;
    let state = fx.session.context().state();
    let names: Vec<&str> = state
        .optimizer()
        .rules
        .iter()
        .map(|rule| rule.name())
        .collect();
    let at = |name: &str| {
        names
            .iter()
            .position(|found| *found == name)
            .unwrap_or_else(|| panic!("{name} missing from {names:?}"))
    };
    assert_eq!(
        at("repark_projection_exists") + 1,
        at("repark_scalar_subquery_guard")
    );
    assert_eq!(
        at("repark_scalar_subquery_guard") + 1,
        at("scalar_subquery_to_join")
    );
    assert_eq!(
        at("repark_lateral_projection_hoist") + 1,
        at("decorrelate_lateral_join")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scalar_subquery_correlated_below_a_set_operation_fails_in_datafusion_as_today() {
    let fx = fixture().await;
    for naming in NAMINGS {
        let seen = attempt(&fx, BELOW_SET, naming).await;
        assert_eq!(seen.outcome, BELOW_SET_FAILS, "{naming:?}");
        assert!(seen.answer.is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_shadow_answers_multirow_in_list_subqueries_refused_by_spark_and_the_serving_route() {
    let fx = fixture().await;
    for zone in ["UTC", "America/New_York", "Asia/Kolkata"] {
        for ansi in [true, false] {
            set(&fx, zone, ansi);
            let found = pinned(&fx, &in_list_rows(ansi)).await;
            assert!(found.is_empty(), "{zone} {ansi}\n{}", found.join("\n"));
        }
    }
}

async fn in_six_settings(fx: &Fixture, pins: &[Pinned]) {
    for zone in ["UTC", "America/New_York", "Asia/Kolkata"] {
        for ansi in [true, false] {
            set(fx, zone, ansi);
            let found = pinned(fx, pins).await;
            assert!(found.is_empty(), "{zone} {ansi}\n{}", found.join("\n"));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_count_subquery_whose_having_keeps_zero_is_a_bridge_error_where_today_answers() {
    let fx = fixture().await;
    in_six_settings(&fx, &HAVING_ZERO).await;
}

use std::panic::AssertUnwindSafe;

use futures::FutureExt;

use super::subquery_answers::{
    CAST_OF_CAST, DEEP_SIDES, Depth, IN_WINDOW, IN_WINDOW_UNBOUND, INNER_FIELD, NESTED_AND,
    OUTER_FIELD, OUTER_FIELD_SPARK, OUTER_FIELD_TODAY,
};

async fn depths(cases: &[Depth]) {
    let fx = fixture().await;
    for (sql, outcome, spark) in cases {
        let seen = attempt(&fx, sql, Naming::Hash).await;
        assert_eq!(seen.outcome, *outcome, "{sql}");
        let rows = seen.answer.and_then(Result::ok).map(|(rows, _)| rows);
        assert_eq!(rows, (!spark.is_empty()).then(|| expect(spark)), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn equalities_nested_in_and_at_any_depth_bridge_and_an_innermost_unequal_term_is_held() {
    depths(&NESTED_AND).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inner_column_two_or_three_calls_deep_on_either_side_of_a_correlation_is_held() {
    depths(&DEEP_SIDES).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cast_of_a_cast_of_an_inner_column_on_either_side_of_a_correlation_is_held() {
    depths(&CAST_OF_CAST).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_field_access_on_either_side_of_a_correlation_equality_is_held_inner_and_bridged_outer() {
    depths(&INNER_FIELD).await;
    let fx = fixture().await;
    for sql in OUTER_FIELD {
        let seen = refused(&fx, sql).await;
        assert!(seen.old.contains(OUTER_FIELD_TODAY), "{sql}: {}", seen.old);
        assert_eq!(seen.outcome, "bridged", "{sql}");
        assert_eq!(
            seen.answer,
            Some(Ok((
                expect(&OUTER_FIELD_SPARK),
                vec!["i".to_string(), "m".to_string()]
            ))),
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_correlated_scalar_subquery_in_a_window_partition_or_order_is_refused_by_the_binder() {
    let fx = fixture().await;
    for sql in IN_WINDOW {
        let Err(payload) = AssertUnwindSafe(refused(&fx, sql)).catch_unwind().await else {
            panic!("{sql} binds");
        };
        let said = payload
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(said.contains(IN_WINDOW_UNBOUND), "{sql}: {said}");
    }
}
