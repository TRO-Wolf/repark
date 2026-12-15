use std::collections::HashSet;

use repark_bridge_datafusion::Naming;
use repark_core::TempViewSession;
use repark_functions::ansi::SparkAnsiConfig;
use repark_functions::case_sensitive::SparkCaseSensitiveConfig;

use super::fixture::{Fixture, attempt, binding, expect, fixture, refused, rows};
use crate::router::shadow::settings::tests::set_zone;
use crate::write_options::StatementWriteOptions;

const ZONES: [&str; 5] = [
    "UTC",
    "Asia/Tokyo",
    "America/Los_Angeles",
    "GMT+8",
    "+05:30",
];

const NEW_YEAR: [&str; 5] = [
    "1577836800",
    "1577804400",
    "1577865600",
    "1577808000",
    "1577817000",
];

const SPARK: [(&str, [&str; 5]); 15] = [
    (
        "SELECT TIMESTAMP'2020-01-01 00:00:00' AS t",
        [
            "2020-01-01T00:00:00Z",
            "2019-12-31T15:00:00Z",
            "2020-01-01T08:00:00Z",
            "2019-12-31T16:00:00Z",
            "2019-12-31T18:30:00Z",
        ],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2020-01-01 00:00:00') AS u",
        NEW_YEAR,
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2020-01-01') AS u",
        NEW_YEAR,
    ),
    (
        "SELECT unix_timestamp(CAST('2020-01-01 00:00:00' AS TIMESTAMP)) AS c",
        NEW_YEAR,
    ),
    (
        "SELECT unix_timestamp(CAST(DATE'2020-01-01' AS TIMESTAMP)) AS d",
        NEW_YEAR,
    ),
    (
        "SELECT unix_timestamp(from_utc_timestamp(TIMESTAMP'2020-01-01 00:00:00', 'Asia/Seoul')) AS f",
        [
            "1577869200",
            "1577836800",
            "1577898000",
            "1577840400",
            "1577849400",
        ],
    ),
    (
        "SELECT unix_timestamp(to_utc_timestamp(TIMESTAMP'2020-01-01 00:00:00', 'Asia/Seoul')) AS f",
        [
            "1577804400",
            "1577772000",
            "1577833200",
            "1577775600",
            "1577784600",
        ],
    ),
    (
        "SELECT current_timezone() AS z",
        [
            "UTC",
            "Asia/Tokyo",
            "America/Los_Angeles",
            "GMT+8",
            "+05:30",
        ],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2020-01-01 00:00:00') AS u, current_timezone() AS z",
        [
            "1577836800|UTC",
            "1577804400|Asia/Tokyo",
            "1577865600|America/Los_Angeles",
            "1577808000|GMT+8",
            "1577817000|+05:30",
        ],
    ),
    (
        "SELECT unix_timestamp(CAST('2020-07-01 12:00:00' AS TIMESTAMP)) AS c",
        [
            "1593604800",
            "1593572400",
            "1593630000",
            "1593576000",
            "1593585000",
        ],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2020-03-08 02:30:00') AS u",
        [
            "1583634600",
            "1583602200",
            "1583663400",
            "1583605800",
            "1583614800",
        ],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2020-11-01 01:30:00') AS u",
        [
            "1604194200",
            "1604161800",
            "1604219400",
            "1604165400",
            "1604174400",
        ],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2020-01-01 00:00:00 Europe/Paris') AS u",
        ["1577833200"; 5],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2050-07-01 12:00:00') AS u",
        [
            "2540289600",
            "2540257200",
            "2540314800",
            "2540260800",
            "2540269800",
        ],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'1900-01-01 00:00:00') AS u",
        [
            "-2208988800",
            "-2209021200",
            "-2208960000",
            "-2209017600",
            "-2209008600",
        ],
    ),
];

const FAR_ZONES: [&str; 4] = [
    "America/New_York",
    "Australia/Lord_Howe",
    "Europe/Paris",
    "Africa/Cairo",
];

const FAR: [(&str, [&str; 4]); 8] = [
    (
        "SELECT unix_timestamp(TIMESTAMP'2095-07-15 12:00:00') AS u",
        ["3961584000", "3961531800", "3961562400", "3961558800"],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2100-07-01 12:00:00') AS u",
        ["4118140800", "4118088600", "4118119200", "4118115600"],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2100-07-15 12:00:00') AS u",
        ["4119350400", "4119298200", "4119328800", "4119325200"],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2100-01-15 12:00:00') AS u",
        ["4103715600", "4103658000", "4103694000", "4103690400"],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2100-03-14 02:30:00') AS u",
        ["4108692600", "4108635000", "4108671000", "4108667400"],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2100-11-07 01:30:00') AS u",
        ["4129248600", "4129194600", "4129230600", "4129227000"],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2150-07-15 12:00:00') AS u",
        ["5697187200", "5697135000", "5697165600", "5697162000"],
    ),
    (
        "SELECT unix_timestamp(TIMESTAMP'2800-07-15 12:00:00') AS u",
        ["26209238400", "26209186200", "26209216800", "26209213200"],
    ),
];

async fn today(fx: &Fixture, sql: &str) -> Result<Vec<String>, String> {
    let catalogs = fx.session.catalogs_snapshot();
    let temp_views: &dyn TempViewSession = &fx.session;
    let frame = Box::pin(crate::router::execute_on_old_route(
        fx.session.context(),
        &catalogs,
        sql,
        &HashSet::new(),
        &StatementWriteOptions::empty(),
        Some(temp_views),
    ))
    .await
    .map_err(|error| error.to_string())?;
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    Ok(rows(&batches))
}

async fn answer(fx: &Fixture, sql: &str) -> Result<Vec<String>, String> {
    let seen = attempt(fx, sql, Naming::Hash).await;
    match seen.answer {
        Some(Ok((rows, _))) => Ok(rows),
        Some(Err(error)) => Err(error),
        None => Err(format!("not planned: {}", seen.outcome)),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bridged_plan_reads_the_session_zone_as_spark_does() {
    let fx = fixture().await;
    let mut wrong = Vec::new();
    for (at, zone) in ZONES.iter().enumerate() {
        set_zone(&fx.session, zone);
        for (sql, spark) in SPARK {
            let found = answer(&fx, sql).await;
            if found != Ok(expect(&[spark[at]])) {
                wrong.push(format!(
                    "{zone} {sql}: {found:?} against Spark {}",
                    spark[at]
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_zone_changed_between_statements_reaches_the_next_statement() {
    let fx = fixture().await;
    let sql = "SELECT unix_timestamp(TIMESTAMP'2020-01-01 00:00:00') AS u, current_timezone() AS z";
    for (at, zone) in [
        (1, "Asia/Tokyo"),
        (2, "America/Los_Angeles"),
        (0, "UTC"),
        (1, "Asia/Tokyo"),
    ] {
        set_zone(&fx.session, zone);
        assert_eq!(
            answer(&fx, sql).await,
            Ok(expect(&[&format!("{}|{zone}", NEW_YEAR[at])])),
            "{zone}"
        );
    }
}

fn set_flags(fx: &Fixture, ansi: bool, case_sensitive: bool) {
    let state = fx.session.context().state_ref();
    let mut state = state.write();
    let extensions = &mut state.config_mut().options_mut().extensions;
    extensions
        .get_mut::<SparkAnsiConfig>()
        .expect("the session's ansi carrier")
        .enabled = ansi;
    extensions
        .get_mut::<SparkCaseSensitiveConfig>()
        .expect("the session's case carrier")
        .enabled = case_sensitive;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ansi_and_case_are_read_at_each_statement_as_spark_reads_them() {
    let fx = fixture().await;
    let add = "SELECT 2147483647 + 1 AS v";
    let field = "SELECT named_struct('a', 1).A AS v";
    let column = "SELECT K FROM VALUES (1) AS t(k)";
    set_flags(&fx, false, false);
    assert_eq!(answer(&fx, add).await, Ok(expect(&["-2147483648"])));
    let departs = refused(&fx, field).await;
    assert!(departs.old.contains("Field A not found"), "{}", departs.old);
    assert_eq!(departs.outcome, "drift widened/analyze/translation");
    assert_eq!(
        departs.answer.map(|ran| ran.map(|(rows, _)| rows)),
        Some(Ok(expect(&["1"])))
    );
    assert_eq!(answer(&fx, column).await, Ok(expect(&["1"])));
    set_flags(&fx, true, false);
    let overflow = answer(&fx, add).await;
    assert!(
        overflow
            .as_ref()
            .is_err_and(|error| error.contains("overflow")),
        "{overflow:?}"
    );
    set_flags(&fx, false, true);
    for sql in [field, column] {
        let bound = binding(&fx, sql).await;
        assert!(bound.is_err(), "{sql}: {bound:?}");
    }
    set_flags(&fx, false, false);
    for sql in [field, column] {
        assert_eq!(binding(&fx, sql).await, Ok(()), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_far_future_instant_keeps_daylight_time_as_spark_and_today_do() {
    let fx = fixture().await;
    let mut wrong = Vec::new();
    for (at, zone) in FAR_ZONES.iter().enumerate() {
        set_zone(&fx.session, zone);
        for (sql, spark) in FAR {
            let want = Ok(expect(&[spark[at]]));
            let old = today(&fx, sql).await;
            let bridged = answer(&fx, sql).await;
            if old != want || bridged != want {
                wrong.push(format!(
                    "{zone} {sql}: bridged {bridged:?}, today {old:?}, Spark {}",
                    spark[at]
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
