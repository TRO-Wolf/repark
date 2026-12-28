use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Date32Array, RecordBatch, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit, TimestampMicrosecondType};
use datafusion::execution::SessionStateBuilder;
use datafusion::optimizer::Analyzer;
use datafusion::prelude::{SessionConfig, SessionContext};

const FAR_DAYS: i32 = 2_932_896;
const FAR_MICROS: i64 = 253_402_214_400_000_000;
const NEAR_DAYS: i32 = 19_724;
const NEAR_MICROS: i64 = 1_704_153_600_000_000;
const STAMP_MICROS: i64 = 1_704_164_645_000_000;

fn zoned() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
}

fn naive() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

fn batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("flag", DataType::Boolean, false),
        Field::new("ts", zoned(), true),
        Field::new("tz", naive(), true),
        Field::new("d", DataType::Date32, true),
    ]));
    let stamps = vec![Some(STAMP_MICROS), Some(STAMP_MICROS), None];
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![true, false, false])),
        Arc::new(TimestampMicrosecondArray::from(stamps.clone()).with_timezone("UTC")),
        Arc::new(TimestampMicrosecondArray::from(stamps)),
        Arc::new(Date32Array::from(vec![
            Some(NEAR_DAYS),
            Some(FAR_DAYS),
            None,
        ])),
    ];
    RecordBatch::try_new(schema, columns).unwrap_or_else(|error| panic!("batch: {error}"))
}

fn context(with_rule: bool, ansi: bool) -> SessionContext {
    context_in(
        with_rule,
        crate::ansi::with_spark_ansi_config(SessionConfig::new(), ansi),
    )
}

fn context_in(with_rule: bool, config: SessionConfig) -> SessionContext {
    let rules = Analyzer::new().rules;
    let rules = if with_rule {
        crate::analyzer_rules_with_higher_order_preparation(rules)
            .unwrap_or_else(|error| panic!("seat the rule: {error}"))
    } else {
        rules
    };
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_analyzer_rules(rules)
        .build();
    let context = SessionContext::new_with_state(state);
    for udf in crate::collection::functions() {
        context.register_udf(udf.as_ref().clone());
    }
    super::install_datetime_operands(&context);
    context
        .register_batch("t", batch())
        .unwrap_or_else(|error| panic!("register: {error}"));
    context
}

async fn first_column(context: &SessionContext, sql: &str) -> ArrayRef {
    let batches = context
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run `{sql}`: {error}"));
    let columns: Vec<ArrayRef> = batches
        .iter()
        .map(|batch| Arc::clone(batch.column(0)))
        .collect();
    let views: Vec<&dyn Array> = columns.iter().map(AsRef::as_ref).collect();
    datafusion::arrow::compute::concat(&views).unwrap_or_else(|error| panic!("concat: {error}"))
}

async fn selected(context: &SessionContext, call: datafusion::prelude::Expr) -> ArrayRef {
    let frame = context
        .table("t")
        .await
        .unwrap_or_else(|error| panic!("table: {error}"));
    let batches = frame
        .select(vec![call.alias("v")])
        .unwrap_or_else(|error| panic!("plan: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run: {error}"));
    let columns: Vec<ArrayRef> = batches
        .iter()
        .map(|batch| Arc::clone(batch.column(0)))
        .collect();
    let views: Vec<&dyn Array> = columns.iter().map(AsRef::as_ref).collect();
    datafusion::arrow::compute::concat(&views).unwrap_or_else(|error| panic!("concat: {error}"))
}

async fn refusal(context: &SessionContext, sql: &str) -> String {
    match context.sql(sql).await {
        Ok(frame) => match frame.collect().await {
            Ok(_) => panic!("`{sql}` answered"),
            Err(error) => error.to_string(),
        },
        Err(error) => error.to_string(),
    }
}

async fn optimized(context: &SessionContext, sql: &str) -> String {
    context
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .into_optimized_plan()
        .unwrap_or_else(|error| panic!("optimize `{sql}`: {error}"))
        .display_indent_schema()
        .to_string()
}

fn outline(data_type: &DataType) -> String {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) => {
            format!("[{}]", outline(field.data_type()))
        }
        DataType::Struct(fields) => {
            let inner: Vec<String> = fields
                .iter()
                .map(|field| format!("{}: {}", field.name(), outline(field.data_type())))
                .collect();
            format!("{{{}}}", inner.join(", "))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(pair) => {
                let inner: Vec<String> = pair
                    .iter()
                    .map(|field| outline(field.data_type()))
                    .collect();
                format!("map<{}>", inner.join(", "))
            }
            other => other.to_string(),
        },
        other => other.to_string(),
    }
}

fn leaves(array: &ArrayRef) -> Vec<Option<i64>> {
    match array.data_type() {
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            (0..list.len())
                .flat_map(|row| {
                    if list.is_null(row) {
                        vec![None]
                    } else {
                        leaves(&list.value(row))
                    }
                })
                .collect()
        }
        DataType::Struct(_) => {
            let structs = array.as_struct();
            leaves(structs.column(0))
                .into_iter()
                .enumerate()
                .map(|(row, value)| value.filter(|_| structs.is_valid(row)))
                .collect()
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => array
            .as_primitive::<TimestampMicrosecondType>()
            .iter()
            .collect(),
        other => panic!("unexpected leaf {other}"),
    }
}

const ZONED_SHAPES: [(&str, &str); 6] = [
    (
        "CASE WHEN flag THEN make_array(ts) ELSE make_array(d) END",
        "[Timestamp(µs, \"UTC\")]",
    ),
    (
        "CASE WHEN flag THEN make_array(d) ELSE make_array(ts) END",
        "[Timestamp(µs, \"UTC\")]",
    ),
    (
        "CASE WHEN flag THEN named_struct('a', ts) ELSE named_struct('a', d) END",
        "{a: Timestamp(µs, \"UTC\")}",
    ),
    (
        "coalesce(CASE WHEN flag THEN make_array(ts) END, make_array(d))",
        "[Timestamp(µs, \"UTC\")]",
    ),
    (
        "make_array(make_array(ts), make_array(d))",
        "[[Timestamp(µs, \"UTC\")]]",
    ),
    (
        "CASE WHEN flag THEN make_array(named_struct('a', ts)) \
         ELSE make_array(named_struct('a', d)) END",
        "[{a: Timestamp(µs, \"UTC\")}]",
    ),
];

#[tokio::test]
async fn a_date_beside_a_timestamp_in_a_container_takes_the_timestamp_type() {
    for ansi in [true, false] {
        let context = context(true, ansi);
        for (expr, expected) in ZONED_SHAPES {
            let got = first_column(&context, &format!("SELECT {expr} FROM t")).await;
            assert_eq!(outline(got.data_type()), expected, "`{expr}`");
            let naive_expr = expr.replace("ts", "tz");
            let got = first_column(&context, &format!("SELECT {naive_expr} FROM t")).await;
            assert_eq!(
                outline(got.data_type()),
                expected.replace(", \"UTC\"", ""),
                "`{naive_expr}`"
            );
        }
    }
}

#[tokio::test]
async fn without_the_rule_datafusion_widens_a_nested_date_to_nanoseconds() {
    let context = context(false, true);
    let plan = optimized(
        &context,
        "SELECT CASE WHEN flag THEN make_array(ts) ELSE make_array(d) END FROM t",
    )
    .await;
    assert!(plan.contains("List(Timestamp(ns)"), "{plan}");
}

#[tokio::test]
async fn the_far_date_keeps_its_value_at_every_depth() {
    let context = context(true, true);
    for expr in [
        "CASE WHEN flag THEN make_array(ts) ELSE make_array(d) END",
        "CASE WHEN flag THEN named_struct('a', ts) ELSE named_struct('a', d) END",
        "CASE WHEN flag THEN make_array(named_struct('a', tz)) \
         ELSE make_array(named_struct('a', d)) END",
    ] {
        let got = first_column(&context, &format!("SELECT {expr} FROM t")).await;
        assert_eq!(
            leaves(&got),
            vec![Some(STAMP_MICROS), Some(FAR_MICROS), None],
            "`{expr}`"
        );
    }
    let got = first_column(&context, "SELECT CASE WHEN flag THEN tz ELSE d END FROM t").await;
    assert_eq!(got.data_type(), &naive());
    assert_eq!(
        leaves(&got),
        vec![Some(STAMP_MICROS), Some(FAR_MICROS), None]
    );
}

#[tokio::test]
async fn a_date_widened_beside_a_naive_timestamp_is_nullable_in_its_container() {
    let context = context(true, true);
    let got = first_column(
        &context,
        "SELECT CASE WHEN flag THEN named_struct('a', tz) ELSE named_struct('a', d) END FROM t",
    )
    .await;
    let DataType::Struct(fields) = got.data_type() else {
        panic!("not a struct: {}", got.data_type());
    };
    assert!(fields.iter().all(|field| field.is_nullable()));
}

const NEW_YORK_MIDNIGHT_MICROS: i64 = 18_000_000_000;

#[tokio::test]
async fn a_date_widened_beside_a_zoned_timestamp_sits_at_the_session_midnight() {
    let config = crate::session_time_zone::with_session_time_zone(
        crate::ansi::with_spark_ansi_config(SessionConfig::new(), true),
        "America/New_York",
    );
    let context = context_in(true, config);
    let near = Some(NEAR_MICROS + NEW_YORK_MIDNIGHT_MICROS);
    let far = Some(FAR_MICROS + NEW_YORK_MIDNIGHT_MICROS);
    let stamp = Some(STAMP_MICROS);
    for (sql, expected) in [
        (
            "SELECT array_append(make_array(d), ts) FROM t",
            vec![near, stamp, far, stamp, None, None],
        ),
        (
            "SELECT array_append(make_array(ts), d) FROM t",
            vec![stamp, near, stamp, far, None, None],
        ),
        (
            "SELECT CASE WHEN flag THEN make_array(ts) ELSE make_array(d) END FROM t",
            vec![stamp, far, None],
        ),
    ] {
        let got = first_column(&context, sql).await;
        assert_eq!(
            outline(got.data_type()),
            "[Timestamp(µs, \"UTC\")]",
            "`{sql}`"
        );
        assert_eq!(leaves(&got), expected, "`{sql}`");
    }
}

#[tokio::test]
async fn a_date_widened_beside_a_naive_timestamp_is_a_nullable_wall_at_midnight() {
    let config = crate::session_time_zone::with_session_time_zone(
        crate::ansi::with_spark_ansi_config(SessionConfig::new(), true),
        "America/New_York",
    );
    let context = context_in(true, config);
    let sql = "SELECT CASE WHEN flag THEN arrow_cast('2024-01-02T03:04:05', \
               'Timestamp(Microsecond, None)') ELSE DATE '9999-12-31' END AS v FROM t";
    let state = context.state();
    let plan = state
        .create_logical_plan(sql)
        .await
        .unwrap_or_else(|error| panic!("plan: {error}"));
    let analyzed = state
        .analyzer()
        .execute_and_check(plan, state.config_options(), |_, _| {})
        .unwrap_or_else(|error| panic!("analyze: {error}"));
    let field = analyzed.schema().field(0);
    assert_eq!(field.data_type(), &naive());
    assert!(field.is_nullable(), "{field:?}");
    let got = first_column(&context, sql).await;
    assert_eq!(
        leaves(&got),
        vec![Some(STAMP_MICROS), Some(FAR_MICROS), Some(FAR_MICROS)]
    );
    let got = first_column(&context, "SELECT array_append(make_array(tz), d) FROM t").await;
    assert_eq!(
        leaves(&got),
        vec![
            Some(STAMP_MICROS),
            Some(NEAR_MICROS),
            Some(STAMP_MICROS),
            Some(FAR_MICROS),
            None,
            None,
        ]
    );
}

#[tokio::test]
async fn no_construct_unifies_a_date_with_a_timestamp_in_nanoseconds() {
    let context = context(true, true);
    for template in [
        "SELECT make_array(d) = make_array({x}) FROM t",
        "SELECT make_array(d) < make_array({x}) FROM t",
        "SELECT make_array(d) IS NOT DISTINCT FROM make_array({x}) FROM t",
        "SELECT make_array(d) IN (make_array({x})) FROM t",
        "SELECT make_array(d) BETWEEN make_array({x}) AND make_array({x}) FROM t",
        "SELECT CASE make_array(d) WHEN make_array({x}) THEN 1 ELSE 0 END FROM t",
        "SELECT {x} = d FROM t",
        "SELECT nvl(make_array({x}), make_array(d)) FROM t",
        "SELECT nvl2(flag, make_array({x}), make_array(d)) FROM t",
        "SELECT coalesce(CASE WHEN flag THEN map(make_array('k'), make_array({x})) END, \
         map(make_array('k'), make_array(d))) FROM t",
        "SELECT make_array(map(make_array('k'), make_array({x})), \
         map(make_array('k'), make_array(d))) FROM t",
        "SELECT array_remove(make_array(named_struct('a', {x})), named_struct('a', d)) FROM t",
        "SELECT nullif(make_array(d), make_array({x})) FROM t",
        "SELECT greatest(make_array({x}), make_array(d)) FROM t",
        "SELECT least(make_array(d), make_array({x})) FROM t",
        "SELECT array_concat(make_array({x}), make_array(d)) FROM t",
        "SELECT make_array({x}) || make_array(d) FROM t",
        "SELECT array_union(make_array({x}), make_array(d)) FROM t",
        "SELECT array_intersect(make_array({x}), make_array(d)) FROM t",
        "SELECT array_except(make_array(d), make_array({x})) FROM t",
        "SELECT array_has(make_array({x}), d) FROM t",
        "SELECT array_contains(make_array({x}), d) FROM t",
        "SELECT array_insert(make_array({x}), 1, d) FROM t",
        "SELECT array_position(make_array({x}), d) FROM t",
        "SELECT array_remove(make_array({x}), d) FROM t",
        "SELECT array_append(make_array({x}), d) FROM t",
        "SELECT make_array({x}) AS v FROM t UNION ALL SELECT make_array(d) FROM t",
        "SELECT make_array(d) AS v FROM t UNION SELECT make_array({x}) FROM t",
        "SELECT make_array(d) AS v FROM t EXCEPT SELECT make_array({x}) FROM t",
        "SELECT make_array(d) AS v FROM t INTERSECT SELECT make_array({x}) FROM t",
        "SELECT flag FROM t WHERE make_array(d) IN (SELECT make_array({x}) FROM t)",
        "SELECT a.flag FROM t a JOIN t b ON make_array(a.d) = make_array(b.{x})",
    ] {
        for column in ["ts", "tz"] {
            let sql = template.replace("{x}", column);
            let plan = optimized(&context, &sql).await;
            assert!(
                !plan.contains("Timestamp(ns"),
                "`{sql}` unifies in nanoseconds:\n{plan}"
            );
        }
    }
}

#[tokio::test]
async fn a_set_operation_answers_in_the_timestamp_type() {
    let context = context(true, true);
    for sql in [
        "SELECT make_array(d) AS v FROM t EXCEPT SELECT make_array(ts) FROM t",
        "SELECT make_array(d) AS v FROM t INTERSECT SELECT make_array(ts) FROM t",
        "SELECT make_array(d) AS v FROM t UNION ALL SELECT make_array(ts) FROM t",
    ] {
        let got = first_column(&context, sql).await;
        assert_eq!(
            outline(got.data_type()),
            "[Timestamp(µs, \"UTC\")]",
            "`{sql}`"
        );
    }
}

#[tokio::test]
async fn without_ansi_an_element_function_refuses_a_struct_that_differs_by_a_date() {
    let cells = [
        (
            "SELECT array_has(make_array(named_struct('a', ts)), named_struct('a', d)) FROM t",
            "ARRAY_FUNCTION_DIFF_TYPES",
        ),
        (
            "SELECT array_union(make_array(named_struct('a', ts)), \
             make_array(named_struct('a', d))) FROM t",
            "BINARY_ARRAY_DIFF_TYPES",
        ),
    ];
    let lenient = context(true, false);
    let ansi = context(true, true);
    for (sql, condition) in cells {
        let refused = refusal(&lenient, sql).await;
        assert!(refused.contains(condition), "`{sql}`: {refused}");
        let _ = first_column(&ansi, sql).await;
    }
}

#[tokio::test]
async fn a_map_keyed_by_a_date_and_by_a_naive_timestamp_has_no_common_type() {
    let context = context(true, true);
    let refused = refusal(
        &context,
        "SELECT CASE WHEN flag THEN map(make_array(tz), make_array(1)) \
         ELSE map(make_array(d), make_array(1)) END FROM t",
    )
    .await;
    assert!(refused.contains("DATA_DIFF_TYPES"), "{refused}");
}

#[tokio::test]
async fn values_rows_share_the_timestamp_type() {
    let context = context(true, true);
    let got = first_column(
        &context,
        "SELECT v FROM (VALUES \
         (make_array(arrow_cast('2024-01-02T03:04:05', 'Timestamp(Microsecond, None)'))), \
         (make_array(DATE '9999-12-31'))) AS s(v)",
    )
    .await;
    assert_eq!(outline(got.data_type()), "[Timestamp(µs)]");
    assert_eq!(leaves(&got), vec![Some(STAMP_MICROS), Some(FAR_MICROS)]);
}

async fn run(context: &SessionContext, sql: &str) {
    context
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run `{sql}`: {error}"));
}

async fn stored_days(context: &SessionContext, table: &str) -> Vec<Option<i32>> {
    let column = first_column(context, &format!("SELECT c FROM {table} ORDER BY id")).await;
    let days = match column.data_type() {
        DataType::List(_) => Arc::clone(column.as_list::<i32>().values()),
        _ => column,
    };
    days.as_primitive::<datafusion::arrow::datatypes::Date32Type>()
        .iter()
        .collect()
}

#[tokio::test]
async fn values_typed_by_an_insert_target_keep_the_target_type() {
    let with_rule = context(true, true);
    let without = context(false, true);
    let stamp = "arrow_cast('2024-01-02T03:04:05', 'Timestamp(Microsecond, Some(\"UTC\"))')";
    let inserts = [
        format!("INSERT INTO plain VALUES (9, NULL), (10, {stamp})"),
        format!(
            "INSERT INTO listed VALUES (9, make_array(DATE '9999-12-31')), (10, make_array({stamp}))"
        ),
    ];
    for context in [&with_rule, &without] {
        for ddl in [
            "CREATE TABLE plain (id INT, c DATE)",
            "CREATE TABLE listed (id INT, c DATE[])",
        ] {
            run(context, ddl).await;
        }
    }
    for sql in &inserts {
        let mut plans = Vec::new();
        for context in [&with_rule, &without] {
            plans.push(optimized(context, sql).await);
        }
        assert_eq!(plans[0], plans[1], "the rule moved `{sql}`");
        run(&with_rule, sql).await;
    }
    assert_eq!(
        stored_days(&with_rule, "plain").await,
        vec![None, Some(NEAR_DAYS)]
    );
    assert_eq!(
        stored_days(&with_rule, "listed").await,
        vec![Some(FAR_DAYS), Some(NEAR_DAYS)]
    );
    let moved = format!(
        "INSERT INTO listed VALUES (11, CASE WHEN rand() >= 0 \
         THEN make_array(DATE '9999-12-31') ELSE make_array({stamp}) END)"
    );
    run(&with_rule, &moved).await;
    assert_eq!(
        stored_days(&with_rule, "listed").await,
        vec![Some(FAR_DAYS), Some(NEAR_DAYS), Some(FAR_DAYS)]
    );
}

#[tokio::test]
async fn a_lone_date_or_equal_shapes_are_left_alone() {
    let with_rule = context(true, true);
    let without = context(false, true);
    for sql in [
        "SELECT CASE WHEN flag THEN make_array(d) ELSE make_array(d) END FROM t",
        "SELECT make_array(ts, ts) FROM t",
        "SELECT CASE WHEN flag THEN d ELSE NULL END FROM t",
        "SELECT make_array(d) AS v FROM t UNION ALL SELECT make_array(d) FROM t",
    ] {
        let mut plans = Vec::new();
        for context in [&with_rule, &without] {
            plans.push(optimized(context, sql).await);
        }
        assert_eq!(plans[0], plans[1], "the rule moved `{sql}`");
    }
    let got = first_column(&with_rule, "SELECT make_array(d) FROM t").await;
    assert_eq!(outline(got.data_type()), "[Date32]");
    let near = first_column(
        &with_rule,
        "SELECT CASE WHEN flag THEN make_array(d) ELSE make_array(ts) END FROM t",
    )
    .await;
    assert_eq!(leaves(&near).first(), Some(&Some(NEAR_MICROS)));
}

#[tokio::test]
async fn typed_array_and_coalesce_calls_give_a_date_the_timestamp_type() {
    use datafusion::functions_nested::expr_fn::make_array;
    use datafusion::prelude::{col, lit, when};
    let context = context(true, true);
    let picked = when(col("flag"), make_array(vec![col("ts")]))
        .end()
        .unwrap_or_else(|error| panic!("case: {error}"));
    let calls = [
        (
            super::spark_make_array(vec![
                make_array(vec![col("ts")]),
                make_array(vec![col("d")]),
            ]),
            "[[Timestamp(µs, \"UTC\")]]",
            vec![
                Some(STAMP_MICROS),
                Some(NEAR_MICROS),
                Some(STAMP_MICROS),
                Some(FAR_MICROS),
                None,
                None,
            ],
        ),
        (
            super::spark_coalesce(vec![picked, make_array(vec![col("d")])]),
            "[Timestamp(µs, \"UTC\")]",
            vec![Some(STAMP_MICROS), Some(FAR_MICROS), None],
        ),
    ];
    for (call, expected, values) in calls {
        let got = selected(&context, call).await;
        assert_eq!(outline(got.data_type()), expected);
        assert_eq!(leaves(&got), values, "{expected}");
    }
    let keyed = |value: &str| crate::expr_fn::create_map(vec![lit("k"), col(value)]);
    let got = selected(
        &context,
        super::spark_make_array(vec![keyed("ts"), keyed("d")]),
    )
    .await;
    assert_eq!(
        outline(got.data_type()),
        "[map<Utf8, Timestamp(µs, \"UTC\")>]"
    );
}

#[tokio::test]
async fn nullif_of_maps_that_differ_by_a_date_is_refused_with_spark_class() {
    for ansi in [true, false] {
        let context = context(true, ansi);
        for (sql, class, named) in [
            (
                "SELECT nullif(map('k', d), map('k', ts)) FROM t",
                "INVALID_ORDERING_TYPE",
                "\"MAP<STRING, TIMESTAMP>\"",
            ),
            (
                "SELECT nullif(make_array(map('k', ts)), make_array(map('k', d))) FROM t",
                "INVALID_ORDERING_TYPE",
                "\"ARRAY<MAP<STRING, TIMESTAMP>>\"",
            ),
            (
                "SELECT nullif(map(d, 1), map(tz, 1)) FROM t",
                "BINARY_OP_DIFF_TYPES",
                "\"MAP<DATE, BIGINT>\" and \"MAP<TIMESTAMP_NTZ, BIGINT>\"",
            ),
        ] {
            let error = refusal(&context, sql).await;
            assert!(
                error.contains(&format!("[DATATYPE_MISMATCH.{class}]")) && error.contains(named),
                "{sql}: {error}"
            );
        }
    }
}

#[test]
fn a_coarse_timestamp_beside_a_date_widens_to_a_microsecond_leaf() {
    for unit in [TimeUnit::Second, TimeUnit::Millisecond] {
        let wall = DataType::Timestamp(unit, None);
        let shape = super::Shape::of(&[wall.clone(), DataType::Date32]);
        assert_eq!(shape, super::Shape::Widen(naive()), "{unit:?}");
        assert_eq!(shape.apply(&wall), Some(naive()), "{unit:?}");
        assert_eq!(shape.apply(&DataType::Date32), Some(naive()), "{unit:?}");
        let instant = DataType::Timestamp(unit, Some(Arc::from("UTC")));
        let shape = super::Shape::of(&[instant.clone(), DataType::Date32]);
        assert_eq!(shape, super::Shape::Widen(zoned()), "{unit:?}");
        assert_eq!(shape.apply(&instant), Some(zoned()), "{unit:?}");
    }
    let shape = super::Shape::of(&[zoned(), DataType::Date32]);
    assert_eq!(shape.apply(&zoned()), None);
    assert_eq!(shape.apply(&DataType::Date32), Some(zoned()));
}
