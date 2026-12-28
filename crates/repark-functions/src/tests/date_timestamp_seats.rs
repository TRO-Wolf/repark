use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, Int32Array, RecordBatch, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampSecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit, TimestampMicrosecondType};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::{Cast, Expr};
use datafusion::optimizer::Analyzer;
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext, col};

use crate::instant_ts::{ltz_timestamp_type, ntz_timestamp_type};
use crate::timestamp_type::{SparkTimestampType, with_spark_timestamp_type};

const KOLKATA: &str = "Asia/Kolkata";
const NEW_YORK: &str = "America/New_York";
const MARCH_DAY: i32 = 19_792;
const JULY_DAY: i32 = 19_905;
const MARCH_MIDNIGHT_WALL: i64 = 1_710_028_800_000_000;
const JULY_MIDNIGHT_WALL: i64 = 1_719_792_000_000_000;
const JULY_NOON_WALL: i64 = 1_719_835_200_000_000;
const KOLKATA_MARCH_MIDNIGHT: i64 = 1_710_009_000_000_000;
const KOLKATA_JULY_MIDNIGHT: i64 = 1_719_772_200_000_000;
const KOLKATA_JULY_NOON: i64 = 1_719_815_400_000_000;
const NEW_YORK_MARCH_MIDNIGHT: i64 = 1_710_046_800_000_000;
const NEW_YORK_JULY_NOON: i64 = 1_719_849_600_000_000;

fn table() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("rid", DataType::Int32, false),
        Field::new("ntz_s", DataType::Timestamp(TimeUnit::Second, None), true),
        Field::new(
            "ntz_ms",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new("ts_us", ltz_timestamp_type(), true),
        Field::new("d", DataType::Date32, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![1, 2])),
        Arc::new(TimestampSecondArray::from(vec![
            MARCH_MIDNIGHT_WALL / 1_000_000,
            JULY_NOON_WALL / 1_000_000,
        ])),
        Arc::new(TimestampMillisecondArray::from(vec![
            MARCH_MIDNIGHT_WALL / 1_000,
            JULY_NOON_WALL / 1_000,
        ])),
        Arc::new(
            TimestampMicrosecondArray::from(vec![KOLKATA_MARCH_MIDNIGHT, JULY_NOON_WALL])
                .with_timezone("UTC"),
        ),
        Arc::new(Date32Array::from(vec![MARCH_DAY, JULY_DAY])),
    ];
    RecordBatch::try_new(schema, columns).unwrap_or_else(|error| panic!("table: {error}"))
}

fn context(zone: &str, session_type: SparkTimestampType) -> SessionContext {
    let config = crate::ansi::with_spark_ansi_config(
        crate::session_time_zone::with_session_time_zone(SessionConfig::new(), zone),
        false,
    );
    let rules = crate::analyzer_rules_with_higher_order_preparation(Analyzer::new().rules)
        .unwrap_or_else(|error| panic!("rules: {error}"));
    let state = SessionStateBuilder::new()
        .with_type_planner(crate::spark_type_planner())
        .with_config(with_spark_timestamp_type(config, session_type))
        .with_default_features()
        .with_analyzer_rules(rules)
        .build();
    let ctx = SessionContext::new_with_state(state);
    crate::register_all(&ctx);
    for rule in crate::analyzer_rules() {
        ctx.add_analyzer_rule(rule);
    }
    ctx.register_batch("t", table())
        .unwrap_or_else(|error| panic!("register: {error}"));
    ctx
}

async fn columns(frame: DataFrame, label: &str) -> Vec<ArrayRef> {
    let batches = frame
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run {label}: {error}"));
    let Some(first) = batches.first() else {
        panic!("{label}: no batch");
    };
    (0..first.num_columns())
        .map(|index| {
            let parts: Vec<&dyn Array> = batches
                .iter()
                .map(|batch| batch.column(index).as_ref())
                .collect();
            arrow::compute::concat(&parts).unwrap_or_else(|error| panic!("concat: {error}"))
        })
        .collect()
}

async fn sql_columns(ctx: &SessionContext, sql: &str) -> Vec<ArrayRef> {
    let frame = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"));
    columns(frame, sql).await
}

fn ticks(array: &ArrayRef) -> Vec<Option<i64>> {
    let micros = array.as_primitive::<TimestampMicrosecondType>();
    (0..micros.len())
        .map(|row| micros.is_valid(row).then(|| micros.value(row)))
        .collect()
}

fn flags(array: &ArrayRef) -> Vec<Option<bool>> {
    let flags = array.as_boolean();
    (0..flags.len())
        .map(|row| flags.is_valid(row).then(|| flags.value(row)))
        .collect()
}

fn instant_cast(column: &str) -> Expr {
    Expr::Cast(Cast::new(Box::new(col(column)), ltz_timestamp_type()))
}

#[tokio::test]
async fn a_coarse_wall_beside_a_date_is_a_microsecond_wall_in_a_zoned_session() {
    let ctx = context(NEW_YORK, SparkTimestampType::Ltz);
    for operand in ["ntz_s", "ntz_ms"] {
        let sql =
            format!("SELECT CASE WHEN rid = 1 THEN {operand} ELSE d END AS v FROM t ORDER BY rid");
        let answer = sql_columns(&ctx, &sql).await;
        assert_eq!(answer[0].data_type(), &ntz_timestamp_type(), "{sql}");
        assert_eq!(
            ticks(&answer[0]),
            vec![Some(MARCH_MIDNIGHT_WALL), Some(JULY_MIDNIGHT_WALL)],
            "{sql}"
        );
    }
}

fn wall_cast(value: Expr) -> Expr {
    Expr::Cast(Cast::new(Box::new(value), ntz_timestamp_type()))
}

#[tokio::test]
async fn a_microsecond_wall_cast_to_its_own_type_keeps_the_wall_in_a_zoned_session() {
    let ctx = context(NEW_YORK, SparkTimestampType::Ltz);
    let frame = ctx
        .table("t")
        .await
        .unwrap_or_else(|error| panic!("table: {error}"))
        .sort(vec![col("rid").sort(true, false)])
        .unwrap_or_else(|error| panic!("sort: {error}"))
        .select(vec![wall_cast(wall_cast(col("ntz_ms"))).alias("v")])
        .unwrap_or_else(|error| panic!("select: {error}"));
    let answer = columns(frame, "identity wall cast").await;
    assert_eq!(answer[0].data_type(), &ntz_timestamp_type());
    assert_eq!(
        ticks(&answer[0]),
        vec![Some(MARCH_MIDNIGHT_WALL), Some(JULY_NOON_WALL)]
    );
}

#[tokio::test]
async fn a_coarse_wall_cast_to_timestamp_is_read_in_the_session_zone() {
    let ctx = context(NEW_YORK, SparkTimestampType::Ltz);
    for call in [
        "CAST(ntz_s AS TIMESTAMP)",
        "CAST(ntz_ms AS TIMESTAMP)",
        "TRY_CAST(ntz_s AS TIMESTAMP)",
        "TRY_CAST(ntz_ms AS TIMESTAMP)",
        "to_timestamp(ntz_s)",
        "to_timestamp(ntz_ms)",
    ] {
        let sql = format!("SELECT {call} AS v FROM t ORDER BY rid");
        let answer = sql_columns(&ctx, &sql).await;
        assert_eq!(answer[0].data_type(), &ltz_timestamp_type(), "{sql}");
        assert_eq!(
            ticks(&answer[0]),
            vec![Some(NEW_YORK_MARCH_MIDNIGHT), Some(NEW_YORK_JULY_NOON)],
            "{sql}"
        );
    }
}

#[tokio::test]
async fn in_a_session_built_with_timestamp_ntz_a_coarse_wall_cast_to_timestamp_keeps_its_wall() {
    let ctx = context(KOLKATA, SparkTimestampType::Ntz);
    for operand in ["ntz_s", "ntz_ms"] {
        let sql = format!("SELECT CAST({operand} AS TIMESTAMP) AS v FROM t ORDER BY rid");
        let answer = sql_columns(&ctx, &sql).await;
        assert_eq!(answer[0].data_type(), &ntz_timestamp_type(), "{sql}");
        assert_eq!(
            ticks(&answer[0]),
            vec![Some(MARCH_MIDNIGHT_WALL), Some(JULY_NOON_WALL)],
            "{sql}"
        );
    }
}

#[tokio::test]
async fn in_a_session_built_with_timestamp_ntz_date_trunc_beside_a_date_compares_instants() {
    let ctx = context(KOLKATA, SparkTimestampType::Ntz);
    let answer = sql_columns(
        &ctx,
        "SELECT date_trunc('HOUR', ntz_ms) AS v, date_trunc('HOUR', ntz_ms) = d AS same \
         FROM t ORDER BY rid",
    )
    .await;
    assert_eq!(answer[0].data_type(), &ltz_timestamp_type());
    assert_eq!(
        ticks(&answer[0]),
        vec![Some(KOLKATA_MARCH_MIDNIGHT), Some(KOLKATA_JULY_NOON)]
    );
    assert_eq!(flags(&answer[1]), vec![Some(true), Some(false)]);
}

#[tokio::test]
async fn in_a_session_built_with_timestamp_ntz_a_coarse_wall_in_a_map_beside_an_instant_is_read_in_the_session_zone()
 {
    let ctx = context(KOLKATA, SparkTimestampType::Ntz);
    let sql = format!(
        "SELECT {}('w', ntz_ms, 'i', ts_us, 'd', d) AS v FROM t ORDER BY rid",
        crate::collection::SQL_MAP_NAME
    );
    let answer = sql_columns(&ctx, &sql).await;
    let values = answer[0].as_map().values();
    assert_eq!(values.data_type(), &ltz_timestamp_type());
    assert_eq!(
        ticks(values),
        vec![
            Some(KOLKATA_MARCH_MIDNIGHT),
            Some(KOLKATA_MARCH_MIDNIGHT),
            Some(KOLKATA_MARCH_MIDNIGHT),
            Some(KOLKATA_JULY_NOON),
            Some(JULY_NOON_WALL),
            Some(KOLKATA_JULY_MIDNIGHT),
        ]
    );
}

async fn excepts_every_row(cast_side: DataFrame, date_side: DataFrame) {
    let left = cast_side
        .except(date_side)
        .unwrap_or_else(|error| panic!("except: {error}"));
    let plan = left
        .clone()
        .into_optimized_plan()
        .unwrap_or_else(|error| panic!("optimize: {error}"));
    assert_eq!(plan.schema().field(0).data_type(), &ntz_timestamp_type());
    let batches = left
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run: {error}"));
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
}

#[tokio::test]
async fn in_a_session_built_with_timestamp_ntz_an_aliased_set_side_settles_its_cast_before_the_widen()
 {
    let ctx = context(KOLKATA, SparkTimestampType::Ntz);
    let table = ctx
        .table("t")
        .await
        .unwrap_or_else(|error| panic!("table: {error}"));
    let cast_side = table
        .clone()
        .select(vec![instant_cast("d").alias("v")])
        .and_then(|frame| frame.alias("l"))
        .unwrap_or_else(|error| panic!("cast side: {error}"));
    let date_side = table
        .select(vec![col("d").alias("v")])
        .unwrap_or_else(|error| panic!("date side: {error}"));
    excepts_every_row(cast_side, date_side).await;
}

#[tokio::test]
async fn in_a_session_built_with_timestamp_ntz_a_set_side_projected_over_an_alias_settles_its_cast()
{
    let ctx = context(KOLKATA, SparkTimestampType::Ntz);
    let table = ctx
        .table("t")
        .await
        .unwrap_or_else(|error| panic!("table: {error}"));
    let cast_side = table
        .clone()
        .select(vec![instant_cast("d").alias("v")])
        .and_then(|frame| frame.alias("l"))
        .and_then(|frame| frame.select(vec![col("v").alias("k")]))
        .unwrap_or_else(|error| panic!("cast side: {error}"));
    let date_side = table
        .select(vec![col("d").alias("k")])
        .unwrap_or_else(|error| panic!("date side: {error}"));
    excepts_every_row(cast_side, date_side).await;
}

#[tokio::test]
async fn in_a_session_built_with_timestamp_ntz_a_zoned_set_side_keeps_sparks_rows() {
    let ctx = context(KOLKATA, SparkTimestampType::Ntz);
    let table = ctx
        .table("t")
        .await
        .unwrap_or_else(|error| panic!("table: {error}"));
    let cast_side = table
        .clone()
        .select(vec![instant_cast("ts_us").alias("v")])
        .and_then(|frame| frame.alias("l"))
        .unwrap_or_else(|error| panic!("cast side: {error}"));
    let date_side = table
        .select(vec![col("d").alias("v")])
        .unwrap_or_else(|error| panic!("date side: {error}"));
    let shared = cast_side
        .intersect(date_side)
        .unwrap_or_else(|error| panic!("intersect: {error}"));
    let batches = shared
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run: {error}"));
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}
