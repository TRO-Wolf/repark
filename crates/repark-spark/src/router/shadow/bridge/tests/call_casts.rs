use repark_bridge_datafusion::Naming;

use super::call_cast_answers::{AVGS, GROUPED, LISTS, REGRS, SUMS};
use super::fixture::{answers_as_spark, attempt, bridged, fixture, refused};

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
