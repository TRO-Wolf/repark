use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::TimestampMicrosecondType;
use datafusion::prelude::{SessionConfig, SessionContext};

use super::*;

fn array_ticks(array: &ArrayRef) -> Vec<Option<i64>> {
    let micros = array.as_primitive::<TimestampMicrosecondType>();
    (0..micros.len())
        .map(|row| micros.is_valid(row).then(|| micros.value(row)))
        .collect()
}

fn ctx_at(zone: &str) -> SessionContext {
    let config = crate::session_time_zone::with_session_time_zone(SessionConfig::new(), zone);
    let ctx = crate::spark_type_planner::planned_context(config);
    crate::register_all(&ctx);
    for rule in crate::analyzer_rules() {
        ctx.add_analyzer_rule(rule);
    }
    ctx
}

#[test]
fn the_parse_table_answers_the_measured_literal_walls() {
    assert_eq!(
        parse_timestamp_ntz_wall("2024-01-01 12:34:56.123456"),
        Some(1_704_112_496_123_456)
    );
    assert_eq!(
        parse_timestamp_ntz_wall("2024-01-01 12:00:00+05:00"),
        Some(1_704_110_400_000_000)
    );
    assert_eq!(
        parse_timestamp_ntz_wall("2024-01-01"),
        Some(1_704_067_200_000_000)
    );
    assert_eq!(
        parse_timestamp_ntz_wall("2024-01-01 12:34:56.1234567"),
        Some(1_704_112_496_123_456)
    );
    assert_eq!(
        parse_timestamp_ntz_wall("2024-01-01T12:00:00"),
        Some(1_704_110_400_000_000)
    );
    assert_eq!(parse_timestamp_ntz_wall("x"), None);
    assert_eq!(parse_timestamp_ntz_wall(""), None);
    assert_eq!(parse_timestamp_ntz_wall("2024-13-01"), None);
}

#[tokio::test]
async fn the_cast_answers_strings_dates_and_nulls() {
    let ctx = ctx_at("UTC");
    let batches = ctx
        .sql(
            "SELECT __repark_cast_timestamp_ntz__('2024-01-01 12:00:00+05:00') AS a, \
             __repark_cast_timestamp_ntz__(DATE '2024-01-02') AS b, \
             __repark_cast_timestamp_ntz__(NULL) AS c",
        )
        .await
        .expect("plan")
        .collect()
        .await
        .expect("collect");
    assert_eq!(
        batches[0].schema().field(0).data_type(),
        &ntz_timestamp_type()
    );
    assert_eq!(
        array_ticks(batches[0].column(0)),
        vec![Some(1_704_110_400_000_000)]
    );
    assert_eq!(
        array_ticks(batches[0].column(1)),
        vec![Some(1_704_153_600_000_000)]
    );
    assert!(batches[0].column(2).is_null(0));
}

#[tokio::test]
async fn an_instant_cast_is_its_session_zone_wall() {
    for (zone, expected) in [
        ("UTC", 1_704_110_400_000_000),
        ("America/New_York", 1_704_092_400_000_000),
    ] {
        let ctx = ctx_at(zone);
        let batches = ctx
            .sql("SELECT __repark_cast_timestamp_ntz__(TIMESTAMP '2024-01-01 12:00:00Z') AS v")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("collect");
        assert_eq!(
            array_ticks(batches[0].column(0)),
            vec![Some(expected)],
            "{zone}"
        );
    }
}

#[tokio::test]
async fn malformed_strings_raise_under_ansi_and_null_under_try_cast() {
    let ctx = ctx_at("UTC");
    let failure = ctx
        .sql("SELECT __repark_cast_timestamp_ntz__('x') AS v")
        .await
        .expect("plan")
        .collect()
        .await
        .expect_err("ansi garbage raises");
    let text = failure.to_string();
    assert!(text.contains("[CAST_INVALID_INPUT]"), "{text}");
    assert!(text.contains("\"TIMESTAMP_NTZ\""), "{text}");
    let batches = ctx
        .sql("SELECT __repark_try_cast_timestamp_ntz__('x') AS v")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("collect");
    assert!(batches[0].column(0).is_null(0));
}

#[tokio::test]
async fn numeric_sources_refuse_with_sparks_class_and_names() {
    let ctx = ctx_at("UTC");
    let failure = ctx
        .sql("SELECT __repark_cast_timestamp_ntz__(1) AS v")
        .await
        .expect_err("int source refuses")
        .to_string();
    assert!(
        failure.contains(
            "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \
             \"CAST(1 AS TIMESTAMP_NTZ)\" due to data type mismatch: cannot cast \"INT\" to \
             \"TIMESTAMP_NTZ\". SQLSTATE: 42K09"
        ),
        "{failure}"
    );
    let tried = ctx
        .sql("SELECT __repark_try_cast_timestamp_ntz__(1) AS v")
        .await
        .expect_err("try_cast int source refuses")
        .to_string();
    assert!(tried.contains("TRY_CAST(1 AS TIMESTAMP_NTZ)"), "{tried}");
}

#[tokio::test]
async fn the_literal_is_a_naive_wall_named_like_spark() {
    let ctx = ctx_at("UTC");
    let frame = ctx
        .sql("SELECT __repark_timestamp_ntz__(1704110400000000) AS v")
        .await
        .expect("plan");
    assert_eq!(
        frame.schema().field(0).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    let batches = frame.collect().await.expect("collect");
    assert_eq!(
        array_ticks(batches[0].column(0)),
        vec![Some(1_704_110_400_000_000)]
    );
    let named = ctx
        .sql("SELECT __repark_timestamp_ntz__(1704110400000000)")
        .await
        .expect("plan");
    assert_eq!(
        named.schema().field(0).name(),
        "TIMESTAMP_NTZ '2024-01-01 12:00:00'"
    );
}

#[test]
fn retargeting_an_already_wrapped_store_expr_keeps_a_single_wrap() {
    use datafusion::common::Column;
    let bare = Expr::Column(Column::from_name("c"));
    let schema = DFSchema::empty();
    let once = retarget_top(bare.clone(), &schema, true);
    assert!(is_ntz_cast_call(&once), "{once:?}");
    let twice = retarget_top(once.clone(), &schema, true);
    assert_eq!(twice, once);
    assert_eq!(retarget_top(bare, &schema, false).to_string(), "c");
}

async fn fragment_answer(zone: &str, sql: &str) -> (DataType, bool, Vec<Option<i64>>) {
    let frame = ctx_at(zone).sql(sql).await.expect("plan");
    let field = frame.schema().field(0).clone();
    let batches = frame.collect().await.expect("collect");
    (
        field.data_type().clone(),
        field.is_nullable(),
        array_ticks(batches[0].column(0)),
    )
}

#[tokio::test]
async fn the_fragment_cast_walls_dates_and_instants_and_keeps_naive_values() {
    for (zone, instant_wall) in [
        ("UTC", 1_710_088_200_000_000),
        ("America/New_York", 1_710_073_800_000_000),
    ] {
        for (sql, nullable, expected) in [
            (
                "SELECT __repark_fragment_cast_timestamp_ntz__(DATE '2024-03-10') AS v",
                true,
                1_710_028_800_000_000,
            ),
            (
                "SELECT __repark_fragment_cast_timestamp_ntz__(\
                 TIMESTAMP '2024-03-10 16:30:00Z') AS v",
                false,
                instant_wall,
            ),
            (
                "SELECT __repark_fragment_cast_timestamp_ntz__('2024-03-10 12:30:00') AS v",
                true,
                1_710_073_800_000_000,
            ),
            (
                "SELECT __repark_fragment_cast_timestamp_ntz__(\
                 __repark_timestamp_ntz__(1704110400000000)) AS v",
                false,
                1_704_110_400_000_000,
            ),
        ] {
            let (data_type, is_nullable, ticks) = fragment_answer(zone, sql).await;
            assert_eq!(data_type, ntz_timestamp_type(), "{zone} {sql}");
            assert_eq!(is_nullable, nullable, "{zone} {sql}");
            assert_eq!(ticks, vec![Some(expected)], "{zone} {sql}");
        }
    }
}

#[tokio::test]
async fn the_fragment_cast_refuses_a_number_and_raises_on_a_malformed_string() {
    let ctx = ctx_at("UTC");
    let refused = ctx
        .sql("SELECT __repark_fragment_cast_timestamp_ntz__(1) AS v")
        .await
        .expect_err("int source refuses")
        .to_string();
    assert!(
        refused.contains("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION]"),
        "{refused}"
    );
    let failure = ctx
        .sql("SELECT __repark_fragment_cast_timestamp_ntz__('x') AS v")
        .await
        .expect("plan")
        .collect()
        .await
        .expect_err("ansi garbage raises")
        .to_string();
    assert!(failure.contains("[CAST_INVALID_INPUT]"), "{failure}");
}

#[tokio::test]
async fn without_ansi_the_fragment_cast_parses_strings_as_spark_does() {
    let config = crate::ansi::with_spark_ansi_config(
        crate::session_time_zone::with_session_time_zone(SessionConfig::new(), "UTC"),
        false,
    );
    let ctx = crate::spark_type_planner::planned_context(config);
    crate::register_all(&ctx);
    for rule in crate::analyzer_rules() {
        ctx.add_analyzer_rule(rule);
    }
    let batches = ctx
        .sql(
            "SELECT __repark_fragment_cast_timestamp_ntz__(s) AS v FROM (VALUES \
             ('1969-12-31 23:59:59.1234567'), ('2024-01-01t00:00:00'), \
             ('2024-01-01 00:00:60')) AS t(s)",
        )
        .await
        .expect("plan")
        .collect()
        .await
        .expect("collect");
    assert_eq!(
        array_ticks(batches[0].column(0)),
        vec![Some(-876_544), None, None]
    );
}

#[tokio::test]
async fn in_a_session_built_with_timestamp_ntz_the_fragment_cast_keeps_a_gap_string_at_its_wall() {
    let config = crate::timestamp_type::with_spark_timestamp_type(
        crate::session_time_zone::with_session_time_zone(SessionConfig::new(), "America/Sao_Paulo"),
        crate::timestamp_type::SparkTimestampType::Ntz,
    );
    let ctx = crate::spark_type_planner::planned_context(config);
    crate::register_all(&ctx);
    for rule in crate::analyzer_rules() {
        ctx.add_analyzer_rule(rule);
    }
    let batches = ctx
        .sql(
            "SELECT __repark_fragment_cast_timestamp_ntz__(s) AS v FROM (VALUES \
             ('2018-11-04 00:30:00')) AS t(s)",
        )
        .await
        .expect("plan")
        .collect()
        .await
        .expect("collect");
    assert_eq!(
        array_ticks(batches[0].column(0)),
        vec![Some(1_541_291_400_000_000)]
    );
}

fn session_ctx(zone: &str, ansi: bool, ntz: bool) -> SessionContext {
    let session_type = if ntz {
        crate::timestamp_type::SparkTimestampType::Ntz
    } else {
        crate::timestamp_type::SparkTimestampType::Ltz
    };
    let config = crate::timestamp_type::with_spark_timestamp_type(
        crate::ansi::with_spark_ansi_config(
            crate::session_time_zone::with_session_time_zone(SessionConfig::new(), zone),
            ansi,
        ),
        session_type,
    );
    let ctx = crate::spark_type_planner::planned_context(config);
    crate::register_all(&ctx);
    for rule in crate::analyzer_rules() {
        ctx.add_analyzer_rule(rule);
    }
    ctx
}

async fn walls_of(ctx: &SessionContext, call: &str, texts: &[&str]) -> Vec<Option<i64>> {
    let rows = texts
        .iter()
        .map(|text| format!("('{text}')"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {call}(s) AS v FROM (VALUES {rows}) AS t(s)");
    let batches = ctx
        .sql(&sql)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("collect");
    batches
        .iter()
        .flat_map(|batch| array_ticks(batch.column(0)))
        .collect()
}

#[tokio::test]
async fn in_a_zoned_session_the_fragment_cast_keeps_a_gap_string_at_its_wall() {
    let ctx = session_ctx("America/New_York", false, false);
    assert_eq!(
        walls_of(
            &ctx,
            FRAGMENT_TIMESTAMP_NTZ_CAST_NAME,
            &["2024-03-10 02:30:00"]
        )
        .await,
        vec![Some(1_710_037_800_000_000)]
    );
}

#[tokio::test]
async fn in_a_session_built_with_timestamp_ntz_the_fragment_cast_reads_a_zone_part_with_sparks_grammar()
 {
    let texts = [
        "2024-03-10 12:30:00+19:00",
        "2024-03-10 12:30:00z",
        "2024-03-10 02:30:00 America/New_York",
        "2024-03-10 12:30:00 GMT+01:00",
    ];
    let ctx = session_ctx("America/New_York", false, true);
    assert_eq!(
        walls_of(&ctx, FRAGMENT_TIMESTAMP_NTZ_CAST_NAME, &texts).await,
        vec![
            None,
            None,
            Some(1_710_037_800_000_000),
            Some(1_710_073_800_000_000)
        ]
    );
    let strict = session_ctx("America/New_York", true, true);
    let failure = strict
        .sql(&format!(
            "SELECT {FRAGMENT_TIMESTAMP_NTZ_CAST_NAME}(s) AS v \
             FROM (VALUES ('2024-03-10 12:30:00+19:00')) AS t(s)"
        ))
        .await
        .expect("plan")
        .collect()
        .await
        .expect_err("ansi raises")
        .to_string();
    assert!(
        failure.contains("[CAST_INVALID_INPUT]") && failure.contains("\"TIMESTAMP_NTZ\""),
        "{failure}"
    );
}

#[test]
fn the_fragment_cast_is_stable_and_the_sql_door_casts_stay_volatile() {
    assert_eq!(
        fragment_timestamp_ntz_cast_udf().signature().volatility,
        Volatility::Stable
    );
    for try_cast in [false, true] {
        assert_eq!(
            timestamp_ntz_cast_udf(try_cast).signature().volatility,
            Volatility::Volatile
        );
    }
}
