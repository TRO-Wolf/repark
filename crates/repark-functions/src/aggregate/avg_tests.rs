use super::*;
use arrow::array::Float64Array;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use datafusion_spark;

#[tokio::test]
async fn sliding_avg_over_rows_succeeds_after_shim() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let batches = ctx
        .sql(
            "SELECT avg(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS a \
             FROM (VALUES (1, 1.0), (2, 2.0), (3, 3.0)) t(id, v) \
             ORDER BY id",
        )
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute sliding avg");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("f64");
    assert!((column.value(0) - 1.0).abs() < 1e-12);
    assert!((column.value(1) - 1.5).abs() < 1e-12);
    assert!((column.value(2) - 2.5).abs() < 1e-12);
}

#[tokio::test]
async fn plain_group_by_avg_still_works() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let batches = ctx
        .sql("SELECT avg(v) AS a FROM (VALUES (1.0), (3.0), (5.0)) t(v)")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("f64");
    assert!((column.value(0) - 3.0).abs() < 1e-12);
}

#[tokio::test]
async fn sum_and_count_sliding_still_work() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let batches = ctx
        .sql(
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s, \
                    count(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS c \
             FROM (VALUES (1, 1.0), (2, 2.0)) t(id, v) ORDER BY id",
        )
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute");
    assert_eq!(batches[0].num_rows(), 2);
}

#[test]
fn retract_batch_matches_core_semantics() {
    let mut acc = AvgAccumulatorWithRetract::default();
    let batch = Arc::new(Float64Array::from(vec![Some(1.0), Some(3.0), None])) as ArrayRef;
    acc.update_batch(&[Arc::clone(&batch)]).unwrap();
    assert_eq!(acc.count, 2);
    acc.retract_batch(&[batch]).unwrap();
    assert_eq!(acc.count, 0);
}

#[test]
fn spark_avg_is_overwritten_by_name() {
    let names: Vec<_> = datafusion_spark::all_default_aggregate_functions()
        .into_iter()
        .map(|function| function.name().to_string())
        .collect();
    assert!(names.iter().any(|name| name == "avg"));
}

#[tokio::test]
async fn group_avg_decimal128_stays_decimal_14_6_i128() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let batches = ctx
        .sql(
            "SELECT avg(v) AS a FROM (\
               SELECT CAST('1.10' AS DECIMAL(10,2)) AS v \
               UNION ALL SELECT CAST('2.20' AS DECIMAL(10,2))\
             ) t",
        )
        .await
        .expect("plan decimal avg")
        .collect()
        .await
        .expect("execute decimal avg");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Decimal128Array>()
        .expect("decimal128, not float64");
    assert_eq!(column.precision(), 14);
    assert_eq!(column.scale(), 6);
    assert!(
        batches[0].schema().field(0).is_nullable(),
        "avg is nullable"
    );
    assert_eq!(
        column.value(0),
        1_650_000,
        "i128 scaled 1.650000 at scale 6"
    );
}

#[tokio::test]
async fn empty_group_decimal_avg_is_null_at_14_6() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let batches = ctx
        .sql(
            "SELECT avg(v) AS a FROM (\
               SELECT CAST('1.10' AS DECIMAL(10,2)) AS v WHERE false\
             ) t",
        )
        .await
        .expect("plan empty decimal avg")
        .collect()
        .await
        .expect("execute empty decimal avg");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Decimal128Array>()
        .expect("decimal128 empty avg");
    assert_eq!(column.precision(), 14);
    assert_eq!(column.scale(), 6);
    assert!(column.is_null(0), "empty group avg is NULL");
}

#[tokio::test]
async fn sliding_avg_decimal128_retracts() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let batches = ctx
        .sql(
            "SELECT avg(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS a \
             FROM (VALUES \
               (1, CAST('1.00' AS DECIMAL(10,2))), \
               (2, CAST('3.00' AS DECIMAL(10,2))), \
               (3, CAST('5.00' AS DECIMAL(10,2)))\
             ) t(id, v) \
             ORDER BY id",
        )
        .await
        .expect("plan sliding decimal avg")
        .collect()
        .await
        .expect("execute sliding decimal avg");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Decimal128Array>()
        .expect("decimal128 sliding avg");
    assert_eq!(column.precision(), 14);
    assert_eq!(column.scale(), 6);
    assert_eq!(column.value(0), 1_000_000);
    assert_eq!(column.value(1), 2_000_000);
    assert_eq!(column.value(2), 4_000_000);
}

#[test]
fn decimal_retract_batch_returns_to_empty() {
    let mut acc = DecimalAvgAccumulator::<Decimal128Type>::try_new((10, 2), (14, 6), false)
        .expect("averager");
    let batch = Arc::new(
        arrow::array::Decimal128Array::from(vec![Some(110), Some(220), None])
            .with_precision_and_scale(10, 2)
            .expect("fixture scale"),
    ) as ArrayRef;
    acc.update_batch(&[Arc::clone(&batch)]).expect("update");
    assert_eq!(
        acc.evaluate().expect("two rows"),
        ScalarValue::Decimal128(Some(1_650_000), 14, 6)
    );
    acc.retract_batch(&[batch]).expect("retract");
    let evaluated = acc.evaluate().expect("empty frame is null");
    assert!(evaluated.is_null(), "empty retracted frame must be NULL");
}

fn register_decimal_column(ctx: &SessionContext, column: ArrayRef, data_type: DataType) {
    let schema = Arc::new(Schema::new(vec![Field::new("v", data_type, true)]));
    let batch = RecordBatch::try_new(schema, vec![column]).expect("decimal avg fixture");
    ctx.register_batch("t", batch)
        .expect("register decimal avg fixture");
}

/// Z-3 S3 residual: Decimal32 accumulator arm.
#[tokio::test]
async fn group_avg_decimal32_stays_decimal_9_6_i32() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let array = arrow::array::Decimal32Array::from(vec![Some(110), Some(220)])
        .with_precision_and_scale(5, 2)
        .expect("decimal32 fixture");
    register_decimal_column(&ctx, Arc::new(array), DataType::Decimal32(5, 2));
    let batches = ctx
        .sql("SELECT avg(v) AS a FROM t")
        .await
        .expect("plan decimal32 avg")
        .collect()
        .await
        .expect("execute decimal32 avg");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Decimal32Array>()
        .expect("decimal32, not float64");
    assert_eq!(column.precision(), 9);
    assert_eq!(column.scale(), 6);
    assert_eq!(column.value(0), 1_650_000, "i32 scaled 1.650000 at scale 6");
}

/// Z-3 S3 residual: Decimal64 accumulator arm.
#[tokio::test]
async fn group_avg_decimal64_stays_decimal_14_6_i64() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let array = arrow::array::Decimal64Array::from(vec![Some(110), Some(220)])
        .with_precision_and_scale(10, 2)
        .expect("decimal64 fixture");
    register_decimal_column(&ctx, Arc::new(array), DataType::Decimal64(10, 2));
    let batches = ctx
        .sql("SELECT avg(v) AS a FROM t")
        .await
        .expect("plan decimal64 avg")
        .collect()
        .await
        .expect("execute decimal64 avg");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Decimal64Array>()
        .expect("decimal64, not float64");
    assert_eq!(column.precision(), 14);
    assert_eq!(column.scale(), 6);
    assert_eq!(column.value(0), 1_650_000, "i64 scaled 1.650000 at scale 6");
}

/// Z-3 S3 residual: Decimal256 accumulator arm.
#[tokio::test]
async fn group_avg_decimal256_stays_decimal_14_6_i256() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let array = arrow::array::Decimal256Array::from(vec![
        Some(arrow::datatypes::i256::from_i128(110)),
        Some(arrow::datatypes::i256::from_i128(220)),
    ])
    .with_precision_and_scale(10, 2)
    .expect("decimal256 fixture");
    register_decimal_column(&ctx, Arc::new(array), DataType::Decimal256(10, 2));
    let batches = ctx
        .sql("SELECT avg(v) AS a FROM t")
        .await
        .expect("plan decimal256 avg")
        .collect()
        .await
        .expect("execute decimal256 avg");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Decimal256Array>()
        .expect("decimal256, not float64");
    assert_eq!(column.precision(), 14);
    assert_eq!(column.scale(), 6);
    assert_eq!(
        column.value(0),
        arrow::datatypes::i256::from_i128(1_650_000),
        "i256 scaled 1.650000 at scale 6"
    );
}

#[tokio::test]
async fn integer_avg_still_returns_float64() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let batches = ctx
        .sql("SELECT avg(v) AS a FROM (VALUES (1), (3), (5)) t(v)")
        .await
        .expect("plan int avg")
        .collect()
        .await
        .expect("execute int avg");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("integer avg stays Float64");
    assert!((column.value(0) - 3.0).abs() < 1e-12);
}

#[tokio::test]
async fn percentile_approx_sql_aliases_resolve() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    for name in [
        "percentile_approx",
        "approx_percentile",
        "approx_percentile_cont",
    ] {
        let batches = ctx
            .sql(&format!(
                "SELECT {name}(v, 0.5) AS p FROM (VALUES (1.0), (2.0), (3.0)) t(v)"
            ))
            .await
            .unwrap_or_else(|err| panic!("{name} plan: {err}"))
            .collect()
            .await
            .unwrap_or_else(|err| panic!("{name} exec: {err}"));
        let column = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64");
        let value = column.value(0);
        assert!(
            (1.0..=3.0).contains(&value),
            "{name}={value} outside exact-quantile neighbor window"
        );
    }
}

#[tokio::test]
async fn try_avg_decimal_overflow_is_null() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let sql = "SELECT try_avg(v) AS a FROM (\
         SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0)) AS v \
         UNION ALL \
         SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0))\
       ) t";
    let batches = ctx
        .sql(sql)
        .await
        .expect("plan try_avg decimal overflow")
        .collect()
        .await
        .expect("execute try_avg decimal overflow");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Decimal128Array>()
        .expect("decimal128 try_avg");
    assert!(column.is_null(0), "try_avg overflow is NULL");
    assert_eq!(column.precision(), 38);
    assert_eq!(column.scale(), 4);
}

#[tokio::test]
async fn avg_decimal_overflow_still_raises() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let sql = "SELECT avg(v) AS a FROM (\
         SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0)) AS v \
         UNION ALL \
         SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0))\
       ) t";
    let error = match ctx.sql(sql).await {
        Ok(frame) => match frame.collect().await {
            Ok(_) => "executed".to_string(),
            Err(error) => error.to_string(),
        },
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains("Arithmetic Overflow") || error.contains("ARITHMETIC_OVERFLOW"),
        "{error}"
    );
}

#[tokio::test]
async fn try_avg_interval_answers_spark_average() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let batches = ctx
        .sql("SELECT try_avg(v) AS a FROM (VALUES (INTERVAL 1 DAY), (INTERVAL 2 DAY)) AS x(v)")
        .await
        .expect("plan try_avg interval")
        .collect()
        .await
        .expect("execute try_avg interval");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::IntervalMonthDayNanoArray>()
        .expect("interval try_avg");
    assert!(!column.is_null(0));
    let value = column.value(0);
    assert_eq!(
        (value.months, value.days, value.nanoseconds),
        (0, 1, 43_200_000_000_000)
    );
}

#[tokio::test]
async fn try_avg_interval_overflow_is_null_and_avg_raises() {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let sql = "SELECT try_avg(v) AS a FROM (VALUES (INTERVAL '106751991' DAY), \
         (INTERVAL '106751991' DAY)) AS x(v)";
    let batches = ctx
        .sql(sql)
        .await
        .expect("plan try_avg interval overflow")
        .collect()
        .await
        .expect("execute try_avg interval overflow");
    assert!(batches[0].column(0).is_null(0));
    let error = match ctx.sql(sql.replace("try_avg", "avg").as_str()).await {
        Err(error) => error.to_string(),
        Ok(frame) => match frame.collect().await {
            Ok(_) => "executed".to_string(),
            Err(error) => error.to_string(),
        },
    };
    assert!(error.contains("[INTERVAL_ARITHMETIC_OVERFLOW"), "{error}");
}

fn ansi_ctx(ansi: bool) -> SessionContext {
    let config =
        crate::ansi::with_spark_ansi_config(datafusion::prelude::SessionConfig::new(), ansi);
    let ctx = SessionContext::new_with_config(config);
    crate::register_all(&ctx);
    ctx.add_analyzer_rule(Arc::new(SparkAvgAnsiMode));
    ctx
}

const NINES38: &str = "99999999999999999999999999999999999999";

async fn first_text(ctx: &SessionContext, sql: &str) -> std::result::Result<String, String> {
    let frame = ctx.sql(sql).await.map_err(|error| error.to_string())?;
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    let column = batches[0].column(0);
    Ok(arrow::util::display::array_value_to_string(column, 0).expect("display"))
}

#[tokio::test]
async fn avg_and_mean_overflow_is_null_with_ansi_off_and_raises_with_ansi_on() {
    let source = format!(
        "(SELECT CAST(x AS DECIMAL(38,0)) AS v, x AS w FROM (VALUES ('{NINES38}'), ('{NINES38}')) t(x))"
    );
    for function in ["avg", "mean"] {
        for shape in [
            format!("SELECT {function}(v) FROM {source} s"),
            format!("SELECT {function}(v) OVER () FROM {source} s"),
            format!("SELECT {function}(v), w FROM {source} s GROUP BY w"),
        ] {
            let off = first_text(&ansi_ctx(false), &shape).await;
            assert_eq!(off.as_deref(), Ok(""), "{shape}");
            let on = first_text(&ansi_ctx(true), &shape)
                .await
                .expect_err("ANSI raises");
            assert!(
                on.contains("[ARITHMETIC_OVERFLOW] Overflow in sum of decimals"),
                "{on}"
            );
        }
    }
    let try_avg = format!("SELECT try_avg(v) FROM {source} s");
    for ansi in [true, false] {
        assert_eq!(
            first_text(&ansi_ctx(ansi), &try_avg).await.as_deref(),
            Ok("")
        );
    }
}

#[tokio::test]
async fn mean_is_spark_avg_and_keeps_its_name() {
    let ctx = ansi_ctx(true);
    let source =
        "(SELECT CAST(x AS DECIMAL(10,2)) AS v FROM (VALUES ('2.51'), ('0.00'), ('0.00')) t(x))";
    let frame = ctx
        .sql(&format!("SELECT avg(v), mean(v) FROM {source} s"))
        .await
        .expect("plan avg beside mean");
    let names: Vec<String> = frame
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    assert_eq!(names, ["avg(s.v)", "mean(s.v)"]);
    let batches = frame.collect().await.expect("avg beside mean");
    for index in 0..2 {
        assert_eq!(
            arrow::util::display::array_value_to_string(batches[0].column(index), 0)
                .expect("display"),
            "0.836667"
        );
    }
    let floats = "SELECT mean(DISTINCT x), count(x) FROM (VALUES (1.5), (1.5), (2.5)) t(x)";
    let floats = ctx
        .sql(floats)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("float DISTINCT");
    assert_eq!(
        arrow::util::display::array_value_to_string(floats[0].column(0), 0).expect("display"),
        "2.0"
    );
    let mixed = format!("SELECT mean(DISTINCT v), count(v) FROM {source} s");
    let error = first_text(&ctx, &mixed)
        .await
        .expect_err("mixed DISTINCT refuses");
    assert!(error.contains("DistinctAvgAccumulator"), "{error}");
    let registered = datafusion::execution::FunctionRegistry::udaf(&ctx.state(), "mean")
        .expect("mean registered");
    assert!(
        registered
            .inner()
            .downcast_ref::<SparkAvgWithRetract>()
            .is_some()
    );
}
