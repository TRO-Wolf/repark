use std::collections::HashSet;

use repark_bridge_datafusion::NAMINGS;
use repark_core::TempViewSession;

use super::fixture::{Fixture, attempt, expect, fixture, mismatches, refused, rows};
use super::window_answers::{AGGREGATES, FRAMES, OFFSETS, PLACES, RANKING, VALUES, w};
use crate::write_options::StatementWriteOptions;

type Pin = Result<&'static [&'static str], &'static str>;

struct Pinned {
    sql: &'static str,
    outcome: &'static str,
    spark: Pin,
    today: Pin,
    bridged: Pin,
}

const DEPARTURES: [Pinned; 1] = [Pinned {
    sql: concat!(
        "SELECT i, sum(d) OVER (ORDER BY o DESC NULLS FIRST RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) AS r1, sum(d) OVER (ORDER BY o RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) AS r2 FROM ",
        w!()
    ),
    outcome: "bridged",
    spark: Ok(&[
        "1|2.5|11.5",
        "2|4.0|11.5",
        "3|4.0|11.5",
        "4|9.0|24.5",
        "5|2.5|11.5",
        "6|7.0|7.0",
        "7|13.0|15.5",
        "8|NULL|24.5",
    ]),
    today: Ok(&[
        "1|9.5|11.5",
        "2|11.0|11.5",
        "3|11.0|11.5",
        "4|16.0|24.5",
        "5|9.5|11.5",
        "6|7.0|7.0",
        "7|20.0|15.5",
        "8|NULL|24.5",
    ]),
    bridged: Ok(&[
        "1|9.5|11.5",
        "2|11.0|11.5",
        "3|11.0|11.5",
        "4|16.0|24.5",
        "5|9.5|11.5",
        "6|7.0|7.0",
        "7|20.0|15.5",
        "8|NULL|24.5",
    ]),
}];

const SPELLINGS: [Pinned; 3] = [
    Pinned {
        sql: concat!(
            "SELECT i, first(d, true) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS f FROM ",
            w!()
        ),
        outcome: "bridged",
        spark: Ok(&[
            "1|1.5", "2|1.5", "3|2.5", "4|4.0", "5|4.0", "6|0.5", "7|7.0", "8|9.0",
        ]),
        today: Err("Invalid function 'first'"),
        bridged: Ok(&[
            "1|1.5", "2|1.5", "3|2.5", "4|4.0", "5|4.0", "6|0.5", "7|7.0", "8|9.0",
        ]),
    },
    Pinned {
        sql: concat!("SELECT i, last(d) OVER (PARTITION BY g) AS l FROM ", w!()),
        outcome: "bridged",
        spark: Ok(&[
            "1|4.0", "2|4.0", "3|4.0", "4|4.0", "5|NULL", "6|NULL", "7|NULL", "8|9.0",
        ]),
        today: Err("Invalid function 'last'"),
        bridged: Ok(&[
            "1|4.0", "2|4.0", "3|4.0", "4|4.0", "5|NULL", "6|NULL", "7|NULL", "8|9.0",
        ]),
    },
    Pinned {
        sql: concat!(
            "SELECT i, last_value(b, true) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS l FROM ",
            w!()
        ),
        outcome: "bridged",
        spark: Ok(&[
            "1|NULL", "2|10", "3|10", "4|30", "5|40", "6|5", "7|7", "8|7",
        ]),
        today: Ok(&[
            "1|NULL", "2|10", "3|NULL", "4|30", "5|40", "6|5", "7|7", "8|NULL",
        ]),
        bridged: Ok(&[
            "1|NULL", "2|10", "3|10", "4|30", "5|40", "6|5", "7|7", "8|7",
        ]),
    },
];

const COERCION: [Pinned; 3] = [
    Pinned {
        sql: concat!("SELECT i, sum(o) OVER (PARTITION BY g) AS s FROM ", w!()),
        outcome: "bridged",
        spark: Ok(&["1|9", "2|9", "3|9", "4|9", "5|4", "6|4", "7|4", "8|5"]),
        today: Ok(&["1|9", "2|9", "3|9", "4|9", "5|4", "6|4", "7|4", "8|5"]),
        bridged: Err("SUM not supported for Int32"),
    },
    Pinned {
        sql: concat!("SELECT i, avg(o) OVER () AS av FROM ", w!()),
        outcome: "bridged",
        spark: Ok(&[
            "1|2.5714285714285716",
            "2|2.5714285714285716",
            "3|2.5714285714285716",
            "4|2.5714285714285716",
            "5|2.5714285714285716",
            "6|2.5714285714285716",
            "7|2.5714285714285716",
            "8|2.5714285714285716",
        ]),
        today: Ok(&[
            "1|2.5714285714285716",
            "2|2.5714285714285716",
            "3|2.5714285714285716",
            "4|2.5714285714285716",
            "5|2.5714285714285716",
            "6|2.5714285714285716",
            "7|2.5714285714285716",
            "8|2.5714285714285716",
        ]),
        bridged: Err("AvgAccumulator for (Int32 --> Float64)"),
    },
    Pinned {
        sql: concat!("SELECT i, avg(b) OVER (PARTITION BY g) AS av FROM ", w!()),
        outcome: "bridged",
        spark: Ok(&[
            "1|26.666666666666668",
            "2|26.666666666666668",
            "3|26.666666666666668",
            "4|26.666666666666668",
            "5|6.0",
            "6|6.0",
            "7|6.0",
            "8|9.0",
        ]),
        today: Ok(&[
            "1|26.666666666666668",
            "2|26.666666666666668",
            "3|26.666666666666668",
            "4|26.666666666666668",
            "5|6.0",
            "6|6.0",
            "7|6.0",
            "8|9.0",
        ]),
        bridged: Err("AvgAccumulator for (Int64 --> Float64)"),
    },
];

const KINDS: [Pinned; 3] = [
    Pinned {
        sql: "SELECT i, count(*) OVER (ORDER BY dt RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS c FROM VALUES (1, DATE '2024-01-01'), (2, DATE '2024-01-02'), (3, DATE '2024-01-04') AS t(i, dt)",
        outcome: "not bridged Window range frame over date",
        spark: Ok(&["1|1", "2|2", "3|1"]),
        today: Ok(&["1|1", "2|2", "3|1"]),
        bridged: Err("not bridged Window range frame over date"),
    },
    Pinned {
        sql: concat!(
            "SELECT i, rank() OVER (ORDER BY o) AS r FROM ",
            w!(),
            " WHERE i IN (SELECT k FROM l)"
        ),
        outcome: "not bridged Subquery",
        spark: Ok(&["1|1", "2|2", "3|2"]),
        today: Ok(&["1|1", "2|2", "3|2"]),
        bridged: Err("not bridged Subquery"),
    },
    Pinned {
        sql: concat!(
            "SELECT i, e, rank() OVER (ORDER BY i) AS r FROM ",
            w!(),
            " LATERAL VIEW explode(array(1, 2)) x AS e"
        ),
        outcome: "not bridged Generate",
        spark: Ok(&[
            "1|1|1", "1|2|1", "2|1|3", "2|2|3", "3|1|5", "3|2|5", "4|1|7", "4|2|7", "5|1|9",
            "5|2|9", "6|1|11", "6|2|11", "7|1|13", "7|2|13", "8|1|15", "8|2|15",
        ]),
        today: Err("LATERAL VIEWS"),
        bridged: Err("not bridged Generate"),
    },
];

async fn today(fx: &Fixture, sql: &str) -> Result<Vec<String>, String> {
    let ctx = fx.session.context();
    let catalogs = fx.session.catalogs_snapshot();
    let temp_views: &dyn TempViewSession = &fx.session;
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    let frame = Box::pin(crate::router::execute_on_old_route(
        ctx,
        &catalogs,
        sql,
        &read_only,
        &options,
        Some(temp_views),
    ))
    .await
    .map_err(|error| error.to_string())?;
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    Ok(rows(&batches))
}

fn held(found: &Result<Vec<String>, String>, pinned: Pin) -> bool {
    match (found, pinned) {
        (Ok(rows), Ok(pinned)) => *rows == expect(pinned),
        (Err(error), Err(pinned)) => error.contains(pinned),
        (Ok(_), Err(_)) | (Err(_), Ok(_)) => false,
    }
}

async fn pinned(fx: &Fixture, pins: &[Pinned]) -> Vec<String> {
    let mut found = Vec::new();
    for pin in pins {
        if pin.spark == pin.today && pin.today == pin.bridged {
            found.push(format!("{}: pinned as no departure", pin.sql));
        }
        let now = today(fx, pin.sql).await;
        if !held(&now, pin.today) {
            found.push(format!("{}: today {now:?}", pin.sql));
        }
        let mut seen = Vec::new();
        if now.is_ok() {
            for naming in NAMINGS {
                let tried = attempt(fx, pin.sql, naming).await;
                seen.push((tried.outcome, tried.answer));
            }
        } else {
            let tried = refused(fx, pin.sql).await;
            seen.push((tried.outcome, tried.answer));
        }
        for (outcome, answer) in seen {
            if outcome != pin.outcome {
                found.push(format!("{}: outcome {outcome}", pin.sql));
            }
            let answer =
                answer.map_or_else(|| Err(outcome.clone()), |ran| ran.map(|(rows, _)| rows));
            if !held(&answer, pin.bridged) {
                found.push(format!("{}: bridged {answer:?}", pin.sql));
            }
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ranking_functions_reach_todays_window_handles_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &RANKING).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lag_and_lead_reach_todays_shift_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &OFFSETS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_last_and_nth_value_reach_todays_window_values_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &VALUES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregates_over_a_window_reach_todays_aggregates_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &AGGREGATES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_and_range_frames_pass_as_bound_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &FRAMES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn windows_over_aggregates_in_expressions_and_under_a_sort_answer_as_spark() {
    let fx = fixture().await;
    let found = mismatches(&fx, &PLACES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_frame_where_todays_route_departs_from_spark_keeps_todays_answer() {
    let fx = fixture().await;
    let found = pinned(&fx, &DEPARTURES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spelling_todays_route_refuses_or_reads_apart_reaches_the_handle_of_the_spelling_it_answers()
 {
    let fx = fixture().await;
    let found = pinned(&fx, &SPELLINGS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aggregate_over_an_int_or_bigint_input_fails_where_the_bridge_skips_type_coercion() {
    let fx = fixture().await;
    let found = pinned(&fx, &COERCION).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_the_bridge_cannot_state_or_beside_a_later_kind_stays_not_bridged() {
    let fx = fixture().await;
    let found = pinned(&fx, &KINDS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}
