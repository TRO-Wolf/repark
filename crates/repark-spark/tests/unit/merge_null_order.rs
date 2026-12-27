use super::super::*;
use super::common::*;

type Rows = &'static [(i32, Option<i64>)];

const KEYED: &str = "ice.sales.keyed";

const PLANNED: &[(&str, &[&str])] = &[
    ("SELECT id FROM t ORDER BY k", &["ASC NULLS FIRST"]),
    (
        "SELECT id FROM t ORDER BY k DESC, id",
        &["ASC NULLS FIRST", "DESC NULLS LAST"],
    ),
    (
        "SELECT id FROM t ORDER BY k ASC LIMIT 2",
        &["ASC NULLS FIRST"],
    ),
    (
        "SELECT id, row_number() OVER (PARTITION BY g ORDER BY k DESC) FROM t",
        &["DESC NULLS LAST"],
    ),
    (
        "SELECT id, sum(x) OVER w FROM t WINDOW w AS (ORDER BY k)",
        &["ASC NULLS FIRST"],
    ),
    (
        "SELECT id FROM (SELECT id FROM t ORDER BY k LIMIT 2) q",
        &["ASC NULLS FIRST"],
    ),
    (
        "WITH q AS (SELECT id FROM t ORDER BY k DESC LIMIT 2) SELECT id FROM q",
        &["DESC NULLS LAST"],
    ),
    (
        "SELECT (SELECT id FROM t ORDER BY k LIMIT 1)",
        &["ASC NULLS FIRST"],
    ),
    (
        "(SELECT id FROM t ORDER BY k LIMIT 3) EXCEPT (SELECT id FROM t ORDER BY k DESC LIMIT 1)",
        &["ASC NULLS FIRST", "DESC NULLS LAST"],
    ),
    (
        "SELECT array_agg(id ORDER BY k) FROM t",
        &["ASC NULLS FIRST"],
    ),
    (
        "SELECT string_agg(CAST(id AS STRING), ',' ORDER BY k DESC) FROM t",
        &["DESC NULLS LAST"],
    ),
    (
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY k) FROM t",
        &["ASC NULLS FIRST"],
    ),
    (
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY k DESC) FROM t",
        &["DESC NULLS LAST"],
    ),
    (
        "SELECT id FROM t ORDER BY k ASC NULLS LAST",
        &["ASC NULLS LAST"],
    ),
    (
        "SELECT id FROM t ORDER BY k DESC NULLS FIRST",
        &["DESC NULLS FIRST"],
    ),
    (
        "SELECT id, row_number() OVER (ORDER BY k DESC NULLS FIRST) FROM t",
        &["DESC NULLS FIRST"],
    ),
    (
        "SELECT array_agg(id ORDER BY k NULLS LAST) FROM t",
        &["ASC NULLS LAST"],
    ),
];

const STORED: &[(&str, &[&str], Rows)] = &[
    (
        "insert.top-n",
        &[
            "CREATE TABLE {t} (id INT, v BIGINT) USING iceberg",
            "INSERT INTO {t} SELECT id, CAST(1 AS BIGINT) FROM {s} ORDER BY k LIMIT 2",
        ],
        &[(1, Some(1)), (2, Some(1))],
    ),
    (
        "insert.window",
        &[
            "CREATE TABLE {t} (id INT, v BIGINT) USING iceberg",
            "INSERT INTO {t} SELECT id, CAST(row_number() OVER (ORDER BY k) AS BIGINT) FROM {s}",
        ],
        &[(1, Some(1)), (2, Some(2)), (3, Some(3)), (4, Some(4))],
    ),
    (
        "insert-overwrite.lag-desc",
        &[
            "CREATE TABLE {t} (id INT, v BIGINT) USING iceberg",
            "INSERT OVERWRITE {t} SELECT id, CAST(lag(id) OVER (ORDER BY k DESC) AS BIGINT) FROM {s}",
        ],
        &[(1, Some(2)), (2, Some(3)), (3, Some(4)), (4, None)],
    ),
    (
        "insert.in-subquery-desc",
        &[
            "CREATE TABLE {t} (id INT, v BIGINT) USING iceberg",
            "INSERT INTO {t} SELECT id, CAST(1 AS BIGINT) FROM {s} \
             WHERE id IN (SELECT id FROM {s} ORDER BY k DESC LIMIT 2)",
        ],
        &[(3, Some(1)), (4, Some(1))],
    ),
    (
        "ctas.top-n-desc",
        &["CREATE TABLE {t} USING iceberg AS \
             SELECT id, CAST(1 AS BIGINT) AS v FROM {s} ORDER BY k DESC LIMIT 2"],
        &[(3, Some(1)), (4, Some(1))],
    ),
    (
        "ctas.window",
        &["CREATE TABLE {t} USING iceberg AS \
             SELECT id, CAST(row_number() OVER (ORDER BY k) AS BIGINT) AS v FROM {s}"],
        &[(1, Some(1)), (2, Some(2)), (3, Some(3)), (4, Some(4))],
    ),
    (
        "rtas.rank",
        &[
            "CREATE TABLE {t} (id INT, v BIGINT) USING iceberg",
            "REPLACE TABLE {t} USING iceberg AS \
             SELECT id, CAST(rank() OVER (ORDER BY k) AS BIGINT) AS v FROM {s}",
        ],
        &[(1, Some(1)), (2, Some(2)), (3, Some(3)), (4, Some(4))],
    ),
    (
        "insert.dedup",
        &[
            "CREATE TABLE {t} (id INT, v BIGINT) USING iceberg",
            "INSERT INTO {t} SELECT g + 1, CAST(id AS BIGINT) FROM (SELECT id, id % 2 AS g, \
             row_number() OVER (PARTITION BY id % 2 ORDER BY k) AS rn FROM {s}) WHERE rn = 1",
        ],
        &[(1, Some(2)), (2, Some(1))],
    ),
];

const QUOTED: &[(&str, &str)] = &[
    (
        "CALL ice.system.rollback_to_snapshot(table => 'sales.keyed', \
         snapshot_id => (SELECT 1 FROM t ORDER BY k LIMIT 1))",
        "(SELECT 1 FROM t ORDER BY k LIMIT 1)",
    ),
    (
        "CALL ice.system.expire_snapshots(table => 'sales.keyed', \
         older_than => (SELECT id FROM t ORDER BY k DESC LIMIT 1))",
        "(SELECT id FROM t ORDER BY k DESC LIMIT 1)",
    ),
    (
        "ALTER TABLE ice.sales.keyed ADD COLUMN z INT DEFAULT (SELECT 1 FROM t ORDER BY k LIMIT 1)",
        "DEFAULT (SELECT 1 FROM t ORDER BY k LIMIT 1)",
    ),
    (
        "MERGE INTO ice.sales.keyed t USING ice.sales.keyed s ON t.id = s.id WHEN MATCHED AND \
         t.id IN (SELECT max(x.id) FROM ice.sales.keyed x WHERE x.id = t.id ORDER BY max(x.k) \
         LIMIT 1) THEN DELETE",
        "t.id IN (SELECT max(x.id) FROM ice.sales.keyed x WHERE x.id = t.id ORDER BY max(x.k) \
         LIMIT 1)",
    ),
    (
        "EXPLAIN CACHE TABLE ec AS SELECT id FROM t ORDER BY k",
        "CACHE TABLE ec AS SELECT id FROM t ORDER BY k",
    ),
];

const REFUSED_SETTINGS: &[&str] = &[
    "SET datafusion.sql_parser.default_null_ordering = 'nulls_max'",
    "SET datafusion.sql_parser.default_null_ordering = 'NULLS_MIN'",
    "SET datafusion.sql_parser.default_null_ordering = 'bogus-value'",
    "SET datafusion.sql_parser.default_null_ordering = nulls_first",
    "SET DATAFUSION.SQL_PARSER.DEFAULT_NULL_ORDERING = 'nulls_last'",
    "SET datafusion.sql_parser.default_null_ordering.x = 'nulls_max'",
    "SET DATAFUSION.SQL_PARSER.DEFAULT_NULL_ORDERING.VALUE = nulls_last",
    "SET datafusion.sql_parser.default_null_ordering.x.y = 'nulls_first'",
    "RESET datafusion.sql_parser.default_null_ordering",
];

const ACCEPTED_SETTINGS: &[&str] = &[
    "SET datafusion.sql_parser.default_null_ordering = 'nulls_min'",
    "SET datafusion.sql_parser.default_null_ordering = nulls_min",
    "SET datafusion.sql_parser.default_null_ordering.x = 'nulls_min'",
];

const FAILED_SETTINGS: &[(&str, &str)] = &[(
    "RESET datafusion.sql_parser.default_null_ordering.x",
    "does not have nested field \"x\"",
)];

const MERGES: &[(&str, &str, Rows)] = &[
    (
        "source.row-number",
        "MERGE INTO {t} t USING (SELECT id, row_number() OVER (ORDER BY k) AS v FROM {s}) s \
         ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v",
        &[(1, Some(1)), (2, Some(2)), (3, Some(3)), (4, Some(4))],
    ),
    (
        "source.row-number-desc.insert",
        "MERGE INTO {t} t USING (SELECT id + 100 AS id, row_number() OVER (ORDER BY k DESC) AS v \
         FROM {s}) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
        &[
            (1, Some(-1)),
            (2, Some(-1)),
            (3, Some(-1)),
            (4, Some(-1)),
            (101, Some(4)),
            (102, Some(3)),
            (103, Some(2)),
            (104, Some(1)),
        ],
    ),
    (
        "source.running-sum",
        "MERGE INTO {t} t USING (SELECT id, CAST(sum(x) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED \
         PRECEDING AND CURRENT ROW) AS BIGINT) AS v FROM {s}) s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET t.v = s.v",
        &[(1, Some(10)), (2, Some(30)), (3, Some(60)), (4, Some(100))],
    ),
    (
        "source.lag",
        "MERGE INTO {t} t USING (SELECT id, CAST(lag(id) OVER (ORDER BY k) AS BIGINT) AS v \
         FROM {s}) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v",
        &[(1, None), (2, Some(1)), (3, Some(2)), (4, Some(3))],
    ),
    (
        "source.named-window",
        "MERGE INTO {t} t USING (SELECT id, row_number() OVER w AS v FROM {s} \
         WINDOW w AS (ORDER BY k DESC)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v",
        &[(1, Some(4)), (2, Some(3)), (3, Some(2)), (4, Some(1))],
    ),
    (
        "source.dedup",
        "MERGE INTO {t} t USING (SELECT g + 1 AS id, pick FROM (SELECT id % 2 AS g, \
         CAST(id AS BIGINT) AS pick, row_number() OVER (PARTITION BY id % 2 ORDER BY k DESC) \
         AS rn FROM {s}) WHERE rn = 1) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.pick",
        &[(1, Some(4)), (2, Some(3)), (3, Some(-1)), (4, Some(-1))],
    ),
    (
        "source.top-n",
        "MERGE INTO {t} t USING (SELECT id FROM {s} ORDER BY k LIMIT 2) s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET t.v = 1",
        &[(1, Some(1)), (2, Some(1)), (3, Some(-1)), (4, Some(-1))],
    ),
    (
        "source.top-n-desc.delete",
        "MERGE INTO {t} t USING (SELECT id FROM {s} ORDER BY k DESC LIMIT 2) s ON t.id = s.id \
         WHEN MATCHED THEN DELETE",
        &[(1, Some(-1)), (2, Some(-1))],
    ),
    (
        "set.scalar",
        "MERGE INTO {t} t USING {s} s ON t.id = s.id WHEN MATCHED THEN UPDATE SET \
         t.v = (SELECT s2.id FROM {s} s2 ORDER BY s2.k LIMIT 1)",
        &[(1, Some(1)), (2, Some(1)), (3, Some(1)), (4, Some(1))],
    ),
    (
        "insert-values.scalar",
        "MERGE INTO {t} t USING {s} s ON t.id = s.id + 100 WHEN NOT MATCHED THEN INSERT (id, v) \
         VALUES (s.id + 100, (SELECT s2.id FROM {s} s2 ORDER BY s2.k DESC LIMIT 1))",
        &[
            (1, Some(-1)),
            (2, Some(-1)),
            (3, Some(-1)),
            (4, Some(-1)),
            (101, Some(4)),
            (102, Some(4)),
            (103, Some(4)),
            (104, Some(4)),
        ],
    ),
    (
        "nmbs-set.scalar",
        "MERGE INTO {t} t USING (SELECT id FROM {s} WHERE id > 100) s ON t.id = s.id \
         WHEN NOT MATCHED BY SOURCE THEN UPDATE SET \
         t.v = (SELECT s2.id FROM {s} s2 ORDER BY s2.k LIMIT 1)",
        &[(1, Some(1)), (2, Some(1)), (3, Some(1)), (4, Some(1))],
    ),
    (
        "control.explicit",
        "MERGE INTO {t} t USING (SELECT id, row_number() OVER (ORDER BY k ASC NULLS LAST) AS v \
         FROM {s}) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v",
        &[(1, Some(4)), (2, Some(1)), (3, Some(2)), (4, Some(3))],
    ),
    (
        "control.explicit-top-n",
        "MERGE INTO {t} t USING (SELECT id FROM {s} ORDER BY k DESC NULLS FIRST LIMIT 2) s \
         ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = 1",
        &[(1, Some(1)), (2, Some(-1)), (3, Some(-1)), (4, Some(1))],
    ),
    (
        "control.no-order",
        "MERGE INTO {t} t USING (SELECT id, CAST(x AS BIGINT) AS v FROM {s}) s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET t.v = s.v",
        &[(1, Some(10)), (2, Some(20)), (3, Some(30)), (4, Some(40))],
    ),
];

const PLACEMENTS: [&str; 4] = [
    "ASC NULLS FIRST",
    "ASC NULLS LAST",
    "DESC NULLS FIRST",
    "DESC NULLS LAST",
];

fn register_t(ctx: &SessionContext) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("g", DataType::Int32, false),
        Field::new("k", DataType::Int32, true),
        Field::new("x", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            Arc::new(Int32Array::from(vec![0, 1, 0, 1])),
            Arc::new(Int32Array::from(vec![None, Some(10), Some(20), Some(30)])),
            Arc::new(datafusion::arrow::array::Float64Array::from(vec![
                10.0, 20.0, 30.0, 40.0,
            ])),
        ],
    )
    .unwrap();
    ctx.register_batch("t", batch).unwrap();
}

fn register_cv(ctx: &SessionContext) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("y", DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(Int32Array::from(vec![
                Some(10),
                None,
                Some(30),
                Some(5),
                None,
            ])),
        ],
    )
    .unwrap();
    ctx.register_batch("cv", batch).unwrap();
}

fn placements_in(text: &str) -> Vec<&'static str> {
    PLACEMENTS
        .into_iter()
        .filter(|placement| text.contains(placement))
        .collect()
}

fn i32_values(batches: &[RecordBatch], column: &str) -> Vec<Option<i32>> {
    let mut values = Vec::new();
    for batch in batches {
        let array = batch
            .column_by_name(column)
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for index in 0..array.len() {
            values.push(array.is_valid(index).then(|| array.value(index)));
        }
    }
    values
}

async fn i32_column(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    sql: &str,
    column: &str,
) -> Vec<Option<i32>> {
    let batches = execute(ctx, catalogs, sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    i32_values(&batches, column)
}

async fn seed_keyed(ctx: &SessionContext, catalogs: &CatalogRegistry) {
    run(
        ctx,
        catalogs,
        &format!("CREATE TABLE {KEYED} (id INT, k INT, x DOUBLE) USING iceberg"),
    )
    .await;
    run(
        ctx,
        catalogs,
        &format!("INSERT INTO {KEYED} VALUES (1, NULL, 10.0), (2, 10, 20.0), (3, 20, 30.0), (4, 30, 40.0)"),
    )
    .await;
}

async fn refusal(ctx: &SessionContext, catalogs: &CatalogRegistry, sql: &str) -> String {
    let outcome = match execute(ctx, catalogs, sql).await {
        Ok(frame) => frame.collect().await.map(|_| ()),
        Err(error) => Err(error),
    };
    let message = outcome.expect_err(sql).to_string();
    message.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn door_session(keys: &[(&str, &str)]) -> repark_core::ReparkSession {
    let mut builder = repark_core::ReparkSession::builder()
        .with_sql_dialect(Arc::new(crate::SparkDialect))
        .with_extension(Arc::new(crate::SparkExtension));
    for &(key, value) in keys {
        builder = builder.config(key, value);
    }
    builder.build().unwrap()
}

fn null_ordering_of(session: &repark_core::ReparkSession) -> String {
    session
        .context()
        .state()
        .config()
        .options()
        .sql_parser
        .default_null_ordering
        .clone()
}

async fn ordered_file(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    root: &std::path::Path,
    name: &str,
    placement: &str,
) -> String {
    let location = root.join(name);
    std::fs::create_dir_all(&location).unwrap();
    let file = location.join("part-0.parquet");
    run(
        ctx,
        catalogs,
        &format!(
            "COPY (SELECT y AS k FROM cv UNION ALL SELECT CAST(1 AS INT) AS k ORDER BY k \
             {placement}) TO '{}' STORED AS PARQUET",
            file.display()
        ),
    )
    .await;
    format!("{}/", location.display())
}

#[tokio::test]
async fn every_read_kind_plans_a_bare_key_with_sparks_placement() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    register_t(&ctx);
    for &(sql, expected) in PLANNED {
        let frame = execute(&ctx, &catalogs, sql).await.unwrap();
        let plan = frame.logical_plan().display_indent().to_string();
        assert_eq!(placements_in(&plan), expected.to_vec(), "{sql}: {plan}");
    }
}

#[tokio::test]
async fn an_aggregate_order_by_answers_with_sparks_placement() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    register_t(&ctx);
    for (order, every_row, null_group) in [
        ("k", "[1, 2, 3, 4]", "[1, 3]"),
        ("k DESC", "[4, 3, 2, 1]", "[3, 1]"),
    ] {
        for (sql, expected) in [
            (
                format!("SELECT array_agg(id ORDER BY {order}) AS a FROM t"),
                every_row,
            ),
            (
                format!("SELECT g, array_agg(id ORDER BY {order}) AS a FROM t GROUP BY g"),
                null_group,
            ),
        ] {
            let batches = execute(&ctx, &catalogs, &sql)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
                .unwrap()
                .to_string();
            assert!(text.contains(expected), "{sql}: {text}");
        }
    }
}

#[tokio::test]
async fn a_prepared_statement_plans_a_bare_key_with_sparks_placement() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    register_t(&ctx);
    run(
        &ctx,
        &catalogs,
        "PREPARE up AS SELECT id FROM t ORDER BY k LIMIT 2",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "PREPARE down AS SELECT id FROM t ORDER BY k DESC LIMIT 2",
    )
    .await;
    assert_eq!(
        i32_column(&ctx, &catalogs, "EXECUTE up", "id").await,
        vec![Some(1), Some(2)]
    );
    assert_eq!(
        i32_column(&ctx, &catalogs, "EXECUTE down", "id").await,
        vec![Some(4), Some(3)]
    );
}

#[tokio::test]
async fn every_write_kind_stores_sparks_rows_for_a_bare_key() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    seed_keyed(&ctx, &catalogs).await;
    for (index, &(key, statements, rows)) in STORED.iter().enumerate() {
        let table = format!("ice.sales.w{index}");
        for statement in statements {
            let statement = statement.replace("{t}", &table).replace("{s}", KEYED);
            run(&ctx, &catalogs, &statement).await;
        }
        assert_eq!(
            read_id_v(&ctx, &catalogs, &table).await,
            rows.to_vec(),
            "{key}"
        );
    }
}

#[tokio::test]
async fn copy_stores_rows_in_sparks_order_for_a_bare_key() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_local_fs_ddl(&wh).await;
    register_cv(&ctx);
    let out = TempDir::new().unwrap();
    for (name, order, expected) in [
        ("asc", "y", vec![None, None, Some(5), Some(10), Some(30)]),
        (
            "desc",
            "y DESC",
            vec![Some(30), Some(10), Some(5), None, None],
        ),
    ] {
        let path = out.path().join(format!("{name}.parquet"));
        let path = path.to_str().unwrap();
        run(
            &ctx,
            &catalogs,
            &format!("COPY (SELECT id, y FROM cv ORDER BY {order}) TO '{path}' STORED AS PARQUET"),
        )
        .await;
        let stored = ctx
            .read_parquet(path, datafusion::prelude::ParquetReadOptions::default())
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(i32_values(&stored, "y"), expected, "{name}");
    }
}

#[tokio::test]
async fn with_order_plans_a_key_without_a_placement_as_datafusion_does() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_local_fs_ddl(&wh).await;
    register_t(&ctx);
    register_cv(&ctx);
    let files = TempDir::new().unwrap();
    for (index, (declared, held, descending, nulls_first)) in [
        ("k", "ASC NULLS LAST", false, false),
        ("k ASC", "ASC NULLS LAST", false, false),
        ("k DESC", "DESC NULLS FIRST", true, true),
        ("k ASC NULLS FIRST", "ASC NULLS FIRST", false, true),
        ("k DESC NULLS LAST", "DESC NULLS LAST", true, false),
    ]
    .into_iter()
    .enumerate()
    {
        let location =
            ordered_file(&ctx, &catalogs, files.path(), &format!("f{index}"), held).await;
        run(
            &ctx,
            &catalogs,
            &format!(
                "CREATE EXTERNAL TABLE e{index} (k INT) STORED AS PARQUET LOCATION '{location}' \
                 WITH ORDER ({declared})"
            ),
        )
        .await;
        let plan = execute(&ctx, &catalogs, &format!("SELECT k FROM e{index}"))
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let ordering = plan.properties().output_ordering().expect(declared);
        let options = ordering.first().options;
        assert_eq!(
            (options.descending, options.nulls_first),
            (descending, nulls_first),
            "{declared}"
        );
    }
    assert_eq!(
        ctx.state()
            .config()
            .options()
            .sql_parser
            .default_null_ordering,
        "nulls_min"
    );
    assert_eq!(
        i32_column(&ctx, &catalogs, "SELECT k FROM t ORDER BY k", "k").await,
        vec![None, Some(10), Some(20), Some(30)]
    );
}

#[tokio::test]
async fn a_bare_with_order_over_a_file_sorted_nulls_last_is_sorted_for_either_placement() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_local_fs_ddl(&wh).await;
    register_cv(&ctx);
    let files = TempDir::new().unwrap();
    let location = ordered_file(&ctx, &catalogs, files.path(), "nl", "ASC NULLS LAST").await;
    run(
        &ctx,
        &catalogs,
        &format!(
            "CREATE EXTERNAL TABLE e_nl (k INT) STORED AS PARQUET LOCATION '{location}' WITH ORDER (k)"
        ),
    )
    .await;
    assert_eq!(
        i32_column(&ctx, &catalogs, "SELECT k FROM e_nl ORDER BY k", "k").await,
        vec![None, None, Some(1), Some(5), Some(10), Some(30)]
    );
    assert_eq!(
        i32_column(
            &ctx,
            &catalogs,
            "SELECT k FROM e_nl ORDER BY k NULLS LAST",
            "k"
        )
        .await,
        vec![Some(1), Some(5), Some(10), Some(30), None, None]
    );
}

#[tokio::test]
async fn a_bare_with_order_over_a_file_sorted_nulls_first_is_sorted_for_a_bare_order_by() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_local_fs_ddl(&wh).await;
    register_cv(&ctx);
    let files = TempDir::new().unwrap();
    let location = ordered_file(&ctx, &catalogs, files.path(), "nf", "ASC NULLS FIRST").await;
    run(
        &ctx,
        &catalogs,
        &format!(
            "CREATE EXTERNAL TABLE e_nf (k INT) STORED AS PARQUET LOCATION '{location}' WITH ORDER (k)"
        ),
    )
    .await;
    assert_eq!(
        i32_column(&ctx, &catalogs, "SELECT k FROM e_nf ORDER BY k", "k").await,
        vec![None, None, Some(1), Some(5), Some(10), Some(30)]
    );
}

#[tokio::test]
async fn a_refused_statement_quotes_the_users_own_words() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    register_t(&ctx);
    seed_keyed(&ctx, &catalogs).await;
    for &(sql, quoted) in QUOTED {
        let message = refusal(&ctx, &catalogs, sql).await;
        assert!(message.contains(quoted), "{sql}: {message}");
        assert!(
            !message.contains("NULLS FIRST") && !message.contains("NULLS LAST"),
            "{sql}: {message}"
        );
    }
}

#[tokio::test]
async fn the_spark_door_session_places_null_as_spark_and_a_plain_session_does_not() {
    assert_eq!(null_ordering_of(&door_session(&[])), "nulls_min");
    let plain = repark_core::ReparkSession::builder().build().unwrap();
    assert_eq!(null_ordering_of(&plain), "nulls_max");
    for value in ["nulls_max", "nulls_last", "bogus-value"] {
        let session = door_session(&[(crate::extension::NULL_ORDERING_KEY, value)]);
        assert_eq!(null_ordering_of(&session), "nulls_min", "{value}");
    }
}

#[tokio::test]
async fn the_null_ordering_key_is_refused_by_name_on_the_spark_door() {
    let session = door_session(&[]);
    register_t(session.context());
    for &sql in REFUSED_SETTINGS {
        let message = session.sql(sql).await.expect_err(sql).to_string();
        let variable = sql.split_whitespace().nth(1).unwrap().to_lowercase();
        assert!(
            message.contains("[UNSUPPORTED_FEATURE]")
                && message.contains(&format!("\"{variable}\""))
                && message.contains(crate::extension::NULL_ORDERING_KEY),
            "{sql}: {message}"
        );
        assert_eq!(null_ordering_of(&session), "nulls_min", "{sql}");
    }
    for &(sql, reason) in FAILED_SETTINGS {
        let message = session.sql(sql).await.expect_err(sql).to_string();
        assert!(
            message.contains(reason) && !message.contains("[UNSUPPORTED_FEATURE]"),
            "{sql}: {message}"
        );
        assert_eq!(null_ordering_of(&session), "nulls_min", "{sql}");
    }
    for &sql in ACCEPTED_SETTINGS {
        session.sql(sql).await.unwrap().collect().await.unwrap();
        assert_eq!(null_ordering_of(&session), "nulls_min", "{sql}");
    }
    let batches = session
        .sql("SELECT k FROM t ORDER BY k")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        i32_values(&batches, "k"),
        vec![None, Some(10), Some(20), Some(30)]
    );
}

async fn shown_placements(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    sql: &str,
) -> Vec<&'static str> {
    let batches = execute(ctx, catalogs, sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string();
    PLACEMENTS
        .into_iter()
        .filter(|placement| text.contains(placement))
        .collect()
}

#[tokio::test]
async fn explain_shows_sparks_placement_for_a_bare_key() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    for (sql, shown) in [
        (
            "EXPLAIN SELECT id, CAST(1 AS BIGINT) AS v FROM src ORDER BY id LIMIT 2",
            "ASC NULLS FIRST",
        ),
        (
            "EXPLAIN SELECT id, CAST(1 AS BIGINT) AS v FROM src ORDER BY id DESC LIMIT 2",
            "DESC NULLS LAST",
        ),
        (
            "EXPLAIN SELECT id, CAST(row_number() OVER (ORDER BY id) AS BIGINT) AS v FROM src",
            "ASC NULLS FIRST",
        ),
        (
            "EXPLAIN SELECT id, CAST(row_number() OVER (ORDER BY id DESC) AS BIGINT) AS v FROM src",
            "DESC NULLS LAST",
        ),
    ] {
        assert_eq!(
            shown_placements(&ctx, &catalogs, sql).await,
            vec![shown],
            "{sql}"
        );
    }
}

async fn read_id_v(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    table: &str,
) -> Vec<(i32, Option<i64>)> {
    let batches = execute(
        ctx,
        catalogs,
        &format!("SELECT id, v FROM {table} ORDER BY id"),
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for index in 0..batch.num_rows() {
            rows.push((
                ids.value(index),
                values.is_valid(index).then(|| values.value(index)),
            ));
        }
    }
    rows
}

async fn merged_rows(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    table: &str,
    properties: &str,
    statement: &str,
) -> Vec<(i32, Option<i64>)> {
    run(
        ctx,
        catalogs,
        &format!(
            "CREATE TABLE {table} (id INT, v BIGINT) USING iceberg TBLPROPERTIES ({properties})"
        ),
    )
    .await;
    run(
        ctx,
        catalogs,
        &format!("INSERT INTO {table} VALUES (1, -1), (2, -1), (3, -1), (4, -1)"),
    )
    .await;
    let statement = statement.replace("{t}", table).replace("{s}", KEYED);
    run(ctx, catalogs, &statement).await;
    read_id_v(ctx, catalogs, table).await
}

async fn assert_merges_store_sparks_rows(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    version: u8,
) {
    seed_keyed(ctx, catalogs).await;
    for (mode, short) in [("copy-on-write", "cow"), ("merge-on-read", "mor")] {
        let properties = format!(
            "'format-version' = '{version}', 'write.delete.mode' = '{mode}', \
             'write.update.mode' = '{mode}', 'write.merge.mode' = '{mode}'"
        );
        for (index, &(key, statement, rows)) in MERGES.iter().enumerate() {
            let table = format!("ice.sales.m{index}_{short}");
            let stored = merged_rows(ctx, catalogs, &table, &properties, statement).await;
            assert_eq!(stored, rows.to_vec(), "{key} on v{version} {mode}");
        }
    }
}

#[tokio::test]
async fn merge_with_a_bare_sort_key_stores_sparks_rows_on_v2() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    assert_merges_store_sparks_rows(&ctx, &catalogs, 2).await;
}

#[tokio::test]
async fn merge_with_a_bare_sort_key_stores_sparks_rows_on_v2_with_ansi_off() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_with_ansi(&wh, false).await;
    assert_merges_store_sparks_rows(&ctx, &catalogs, 2).await;
}

#[tokio::test]
async fn merge_with_a_bare_sort_key_stores_sparks_rows_on_v3() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_v3_at(wh.path()).await;
    assert_merges_store_sparks_rows(&ctx, &catalogs, 3).await;
}
