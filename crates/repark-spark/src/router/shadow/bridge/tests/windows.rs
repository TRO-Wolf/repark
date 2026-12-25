use std::collections::HashSet;

use repark_bridge_datafusion::NAMINGS;
use repark_core::TempViewSession;

use super::fixture::{
    Answer, Fixture, attempt, expect, fixture, fixture_with, mismatches, refused, rows,
};
use super::window_answers::{
    AGGREGATES, EMPTY_BETWEEN, FRAMES, OFFSETS, PLACES, RANKING, VALUES, w,
};
use crate::write_options::StatementWriteOptions;

pub(super) type Pin = Result<&'static [&'static str], &'static str>;

pub(super) struct Pinned {
    pub(super) sql: &'static str,
    pub(super) outcome: &'static str,
    pub(super) spark: Pin,
    pub(super) today: Pin,
    pub(super) bridged: Pin,
}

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

const WIDENED: [Answer; 3] = [
    Answer {
        sql: concat!("SELECT i, sum(o) OVER (PARTITION BY g) AS s FROM ", w!()),
        outcome: "bridged",
        names: &["i", "s"],
        types: &["int", "bigint"],
        spark: &["1|9", "2|9", "3|9", "4|9", "5|4", "6|4", "7|4", "8|5"],
    },
    Answer {
        sql: concat!("SELECT i, avg(o) OVER () AS av FROM ", w!()),
        outcome: "bridged",
        names: &["i", "av"],
        types: &["int", "double"],
        spark: &[
            "1|2.5714285714285716",
            "2|2.5714285714285716",
            "3|2.5714285714285716",
            "4|2.5714285714285716",
            "5|2.5714285714285716",
            "6|2.5714285714285716",
            "7|2.5714285714285716",
            "8|2.5714285714285716",
        ],
    },
    Answer {
        sql: concat!("SELECT i, avg(b) OVER (PARTITION BY g) AS av FROM ", w!()),
        outcome: "bridged",
        names: &["i", "av"],
        types: &["int", "double"],
        spark: &[
            "1|26.666666666666668",
            "2|26.666666666666668",
            "3|26.666666666666668",
            "4|26.666666666666668",
            "5|6.0",
            "6|6.0",
            "7|6.0",
            "8|9.0",
        ],
    },
];

const KINDS: [Pinned; 2] = [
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
        outcome: "not bridged Subquery IN",
        spark: Ok(&["1|1", "2|2", "3|2"]),
        today: Ok(&["1|1", "2|2", "3|2"]),
        bridged: Err("not bridged Subquery IN"),
    },
];

async fn today(fx: &Fixture, sql: &str) -> (bool, Result<Vec<String>, String>) {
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
    .await;
    let frame = match frame {
        Ok(frame) => frame,
        Err(error) => return (false, Err(error.to_string())),
    };
    let result = frame
        .collect()
        .await
        .map(|batches| rows(&batches))
        .map_err(|error| error.to_string());
    (true, result)
}

fn held(found: &Result<Vec<String>, String>, pinned: Pin) -> bool {
    match (found, pinned) {
        (Ok(rows), Ok(pinned)) => *rows == expect(pinned),
        (Err(error), Err(pinned)) => error.contains(pinned),
        (Ok(_), Err(_)) | (Err(_), Ok(_)) => false,
    }
}

pub(super) async fn pinned(fx: &Fixture, pins: &[Pinned]) -> Vec<String> {
    let mut found = Vec::new();
    for pin in pins {
        if pin.spark == pin.today && pin.today == pin.bridged {
            found.push(format!("{}: pinned as no departure", pin.sql));
        }
        let (planned, now) = today(fx, pin.sql).await;
        if !held(&now, pin.today) {
            found.push(format!("{}: today {now:?}", pin.sql));
        }
        let mut seen = Vec::new();
        if planned {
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
async fn a_range_frame_that_holds_no_row_between_two_that_do_answers_as_spark_on_todays_route() {
    let fx = fixture().await;
    let (planned, now) = today(&fx, EMPTY_BETWEEN.sql).await;
    assert!(planned, "{now:?}");
    assert!(held(&now, Ok(EMPTY_BETWEEN.spark)), "{now:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spelling_todays_route_refuses_or_reads_apart_reaches_the_handle_of_the_spelling_it_answers()
 {
    let fx = fixture().await;
    let found = pinned(&fx, &SPELLINGS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_int_or_bigint_sum_or_avg_over_a_window_widens_its_argument_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &WIDENED).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_the_bridge_cannot_state_or_beside_a_later_kind_stays_not_bridged() {
    let fx = fixture().await;
    let found = pinned(&fx, &KINDS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

const BIG_DECIMALS: &str = "FROM VALUES (1, CAST('60000000000000000000000000000000000000' AS DECIMAL(38,0))), (2, CAST('60000000000000000000000000000000000000' AS DECIMAL(38,0))), (3, CAST('60000000000000000000000000000000000000' AS DECIMAL(38,0))), (10, CAST(5 AS DECIMAL(38,0))) AS t(v, z)";

const BIG_LONGS: &str = "FROM VALUES (1, 9000000000000000000L), (2, 9000000000000000000L), (3, 9000000000000000000L), (10, 5L) AS t(v, z)";

const BEFORE: &str = "OVER (ORDER BY v RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)";

fn overflowing() -> [(String, &'static [&'static str]); 3] {
    [
        (
            format!("SELECT v, sum(z) {BEFORE} AS s {BIG_DECIMALS}"),
            &[
                "1|NULL",
                "2|60000000000000000000000000000000000000",
                "3|NULL",
                "10|NULL",
            ],
        ),
        (
            format!("SELECT v, avg(z) {BEFORE} AS s {BIG_DECIMALS}"),
            &["1|NULL", "2|NULL", "3|NULL", "10|NULL"],
        ),
        (
            format!("SELECT v, sum(z) {BEFORE} AS s {BIG_LONGS}"),
            &[
                "1|NULL",
                "2|9000000000000000000",
                "3|-446744073709551616",
                "10|NULL",
            ],
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_ansi_off_a_sum_or_avg_over_a_frame_beside_the_current_row_overflows_as_spark_and_stores_it()
 {
    let fx = fixture_with(&[("spark.sql.ansi.enabled", "false")]).await;
    let mut found = Vec::new();
    for (sql, spark) in overflowing() {
        let (planned, now) = today(&fx, &sql).await;
        if !planned || !held(&now, Ok(spark)) {
            found.push(format!("{sql}: today {now:?}"));
        }
        for naming in NAMINGS {
            let tried = attempt(&fx, &sql, naming).await;
            if let Some(answer) = tried.answer {
                let answer = answer.map(|(rows, _)| rows);
                if !held(&answer, Ok(spark)) {
                    found.push(format!("{sql}: {naming:?} {} {answer:?}", tried.outcome));
                }
            } else {
                found.push(format!("{sql}: {naming:?} {}", tried.outcome));
            }
        }
    }
    let target = "ice.ns.overflowing";
    for sql in [
        format!("CREATE TABLE {target} (v INT, s DECIMAL(38,0)) USING iceberg"),
        format!("INSERT INTO {target} SELECT v, sum(z) {BEFORE} {BIG_DECIMALS}"),
    ] {
        let collected = match fx.session.sql(&sql).await {
            Ok(frame) => frame.collect().await.map_err(|error| error.to_string()),
            Err(error) => Err(error.to_string()),
        };
        if let Err(error) = collected {
            found.push(format!("{sql}: {error}"));
        }
    }
    let stored = match fx.session.sql(&format!("SELECT * FROM {target}")).await {
        Ok(frame) => frame
            .collect()
            .await
            .map(|batches| rows(&batches))
            .map_err(|error| error.to_string()),
        Err(error) => Err(error.to_string()),
    };
    match stored {
        Ok(stored) if stored == expect(overflowing()[0].1) => {}
        other => found.push(format!("{target}: stored {other:?}")),
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}
