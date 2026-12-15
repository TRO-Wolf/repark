use repark_bridge_datafusion::{Functions, Naming, Outcome};

use super::call_cast_answers::{
    AVGS, DISTINCT_BIGINT, FLOAT_SUMS, GROUPED, LISTS, MIXED_ARROW_TYPES, ONE_ARROW_TYPE, REGRS,
    SUMS,
};
use super::fixture::{
    Fixture, answers_as_spark, attempt, bridged, expect, fixture, refused, reported, summary,
};

fn records(outcome: &Outcome) -> Vec<String> {
    let Outcome::Drift(found) = outcome else {
        return vec![outcome.text()];
    };
    found
        .iter()
        .map(|one| {
            format!(
                "{}|{}|{}|{}|{} {}|{} {}",
                one.class.name(),
                one.stage.name(),
                one.rule.as_deref().unwrap_or("-"),
                one.name,
                one.expected.0,
                one.expected.1,
                one.found.0,
                one.found.1
            )
        })
        .collect()
}

async fn planned(fx: &Fixture, sql: &str) -> (String, String) {
    let state = fx.session.context().state();
    let functions = Functions::of(&state);
    let report = reported(fx, sql, Naming::Hash, &state, &functions).await;
    let plan = report
        .planned
        .map(|planned| planned.plan.display_indent().to_string())
        .unwrap_or_default();
    (summary(&report.outcome), plan)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sum_over_float_answers_as_spark() {
    answers_as_spark(&fixture().await, &FLOAT_SUMS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_distinct_call_over_bigint_is_built_uncast_and_keeps_its_record() {
    let fx = fixture().await;
    for sql in DISTINCT_BIGINT {
        let (outcome, plan) = planned(&fx, sql).await;
        assert_eq!(outcome, "bridged", "{sql}");
        assert!(plan.contains("(DISTINCT "), "{sql} {plan}");
        assert!(!plan.contains("AS Float64)"), "{sql} {plan}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_distinct_avg_over_int_keeps_its_cast() {
    let fx = fixture().await;
    let sql = "SELECT avg(DISTINCT b) AS a FROM VALUES (1), (1), (4) AS t(b)";
    let (outcome, plan) = planned(&fx, sql).await;
    assert_eq!(outcome, "bridged", "{sql}");
    assert!(
        plan.contains("avg(DISTINCT ") && plan.contains("CAST(#1 AS Float64)"),
        "{plan}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sum_over_each_narrow_integer_type_answers_as_spark() {
    answers_as_spark(&fixture().await, &SUMS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_grouped_and_a_windowed_call_over_int_answer_as_spark() {
    answers_as_spark(&fixture().await, &GROUPED).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn avg_over_each_integer_type_and_float_answers_as_spark() {
    answers_as_spark(&fixture().await, &AVGS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regr_count_avgx_and_avgy_over_integers_and_float_answer_as_spark() {
    answers_as_spark(&fixture().await, &REGRS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn values_and_array_calls_of_lists_answer_as_spark() {
    answers_as_spark(&fixture().await, &LISTS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regr_calls_spark_casts_reach_the_bridge_already_cast_by_the_analyzer() {
    let fx = fixture().await;
    for (sql, call, spark) in [
        (
            "SELECT regr_sxx(y, x) AS v FROM VALUES (1.0D, 1), (2.0D, 3) AS t(y, x)",
            "regr_sxx(",
            "2.0",
        ),
        (
            "SELECT regr_slope(y, x) AS v FROM VALUES (1, 1), (2, 3) AS t(y, x)",
            "regr_slope(CAST(",
            "0.5",
        ),
    ] {
        let seen = bridged(&fx, sql, Naming::Hash).await;
        assert_eq!(seen.rows, [spark], "{sql}");
        let plan = seen.plan.expect("bridged").display_indent().to_string();
        assert!(
            plan.contains(call) && plan.contains("AS Float64)"),
            "{plan}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_sum_past_the_long_limit_raises_as_spark_does_under_ansi() {
    let fx = fixture().await;
    let sql = "SELECT sum(b) AS s FROM VALUES (9223372036854775807L), (1L) AS t(b)";
    let seen = attempt(&fx, sql, Naming::Hash).await;
    assert_eq!(seen.outcome, "bridged");
    let Some(Err(error)) = seen.answer else {
        panic!("{sql} answers");
    };
    assert!(
        error.contains("[ARITHMETIC_OVERFLOW] long overflow"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn values_of_maps_today_refuses_answer_as_spark() {
    let fx = fixture().await;
    let sql = "SELECT * FROM VALUES (map('a', 1)), (map('b', NULL)), (NULL) AS t(m)";
    let seen = refused(&fx, sql).await;
    assert!(seen.old.contains("Inconsistent data type"), "{}", seen.old);
    assert_eq!(seen.outcome, "bridged");
    let Some(Ok((rows, names))) = seen.answer else {
        panic!("{sql} answers");
    };
    assert_eq!(rows, ["NULL", "{a: 1}", "{b: NULL}"]);
    assert_eq!(names, ["m"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_struct_whose_field_today_marks_nullable_keeps_its_outcome() {
    let fx = fixture().await;
    let sql = "SELECT * FROM VALUES (named_struct('a', array(1))), (named_struct('a', array(CAST(NULL AS INT)))) AS t(s)";
    let seen = attempt(&fx, sql, Naming::Hash).await;
    assert_eq!(seen.outcome, "bridged");
    let Some(Err(error)) = seen.answer else {
        panic!("{sql} answers");
    };
    assert!(
        error.contains("column types must match schema types"),
        "{error}"
    );
    let sql = "SELECT inline(array(named_struct('x', 1), NULL))";
    let seen = attempt(&fx, sql, Naming::Hash).await;
    assert!(
        seen.outcome
            .starts_with("panic: assertion `left == right` failed: Arrays with inconsistent types"),
        "{}",
        seen.outcome
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_array_of_lists_of_one_arrow_type_keeps_the_record_it_had_uncast() {
    let fx = fixture().await;
    for (sql, record, rows) in ONE_ARROW_TYPE {
        let seen = bridged(&fx, sql, Naming::Hash).await;
        assert_eq!(records(&seen.outcome), [record], "{sql}");
        assert_eq!(seen.rows, expect(rows), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_array_of_lists_of_mixed_arrow_types_is_cast_and_answers_as_spark() {
    let fx = fixture().await;
    for (sql, outcome, rows, name) in MIXED_ARROW_TYPES {
        let seen = attempt(&fx, sql, Naming::Hash).await;
        assert_eq!(seen.outcome, outcome, "{sql}");
        assert_eq!(
            seen.answer,
            Some(Ok((expect(rows), vec![name.to_string()]))),
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_array_of_lists_over_a_column_is_built_uncast_and_keeps_its_run_failure() {
    let fx = fixture().await;
    let sql = "SELECT explode(array(array(k), NULL, array())) FROM l";
    let seen = attempt(&fx, sql, Naming::Hash).await;
    assert_eq!(seen.outcome, "bridged");
    let Some(Err(error)) = seen.answer else {
        panic!("{sql} answers");
    };
    assert!(
        error.contains("Arrays with inconsistent types passed to MutableArrayData"),
        "{error}"
    );
}
