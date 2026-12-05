use super::super::*;
use super::common::{run, setup};
use tempfile::TempDir;

async fn door() -> (TempDir, SessionContext, CatalogRegistry) {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.t (id BIGINT, data STRING) USING iceberg",
    )
    .await;
    (warehouse, ctx, catalogs)
}

async fn plan_err(ctx: &SessionContext, catalogs: &CatalogRegistry, sql: &str) -> String {
    match execute(ctx, catalogs, sql).await {
        Ok(_) => panic!("`{sql}` must refuse"),
        Err(DataFusionError::Plan(inner)) => inner,
        Err(err) => panic!("`{sql}` must fail as a plan error: {err}"),
    }
}

fn assert_cannot_safely_cast(err: &str) {
    assert!(
        err.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]"),
        "{err}"
    );
    assert!(err.contains("SQLSTATE: KD000"), "{err}");
    assert!(
        err.contains("Cannot safely cast `id` \"STRING\" to \"BIGINT\""),
        "{err}"
    );
}

#[tokio::test]
async fn update_string_literal_into_bigint_stamps_cannot_safely_cast() {
    let (_warehouse, ctx, catalogs) = door().await;
    let err = plan_err(&ctx, &catalogs, "UPDATE ice.sales.t SET id = 'notanumber'").await;
    assert_cannot_safely_cast(&err);
}

#[tokio::test]
async fn update_int_literal_into_bigint_succeeds() {
    let (_warehouse, ctx, catalogs) = door().await;
    run(&ctx, &catalogs, "UPDATE ice.sales.t SET id = 7").await;
}

#[tokio::test]
async fn update_string_literal_into_string_succeeds() {
    let (_warehouse, ctx, catalogs) = door().await;
    run(&ctx, &catalogs, "UPDATE ice.sales.t SET data = 'z'").await;
}

#[tokio::test]
async fn update_string_column_into_bigint_stamps_cannot_safely_cast() {
    let (_warehouse, ctx, catalogs) = door().await;
    let err = plan_err(&ctx, &catalogs, "UPDATE ice.sales.t SET id = data").await;
    assert_cannot_safely_cast(&err);
}

#[tokio::test]
async fn update_cast_to_bigint_succeeds() {
    let (_warehouse, ctx, catalogs) = door().await;
    run(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.t SET id = CAST('1' AS BIGINT)",
    )
    .await;
}

#[tokio::test]
async fn update_missing_table_keeps_its_own_error() {
    let (_warehouse, ctx, catalogs) = door().await;
    let err = execute(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.missing SET id = 'notanumber'",
    )
    .await
    .expect_err("missing table must still fail")
    .to_string();
    assert!(!err.contains("CANNOT_SAFELY_CAST"), "{err}");
}

#[tokio::test]
async fn update_stacked_sign_int_into_timestamp_stamps_cannot_safely_cast() {
    let (_warehouse, ctx, catalogs) = door().await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.l (id INT, c TIMESTAMP) USING iceberg",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.l VALUES (140, TIMESTAMP '2024-01-01 00:00:00')",
    )
    .await;
    let err = plan_err(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.l SET c = - -1 WHERE id = 140",
    )
    .await;
    assert!(
        err.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]"),
        "{err}"
    );
    assert!(
        err.contains("Cannot safely cast `c` \"INT\" to \"TIMESTAMP\""),
        "{err}"
    );
    assert!(err.contains("SQLSTATE: KD000"), "{err}");
    let walls = execute(
        &ctx,
        &catalogs,
        "SELECT CAST(c AS STRING) AS c FROM ice.sales.l WHERE id = 140",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    let rendered = walls[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert_eq!(rendered.value(0), "2024-01-01 00:00:00");
}

#[tokio::test]
async fn insert_string_into_bigint_keeps_the_insert_path() {
    let (_warehouse, ctx, catalogs) = door().await;
    let text = match execute(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.t VALUES ('notanumber', 'z')",
    )
    .await
    {
        Ok(frame) => match frame.collect().await {
            Ok(_) => panic!("INSERT string into BIGINT must fail on the insert path"),
            Err(err) => err.to_string(),
        },
        Err(err) => err.to_string(),
    };
    assert!(text.contains("Cannot cast string 'notanumber'"), "{text}");
    assert!(
        !text.contains("Cannot write incompatible data for the table"),
        "{text}"
    );
}

#[tokio::test]
async fn update_marks_user_casts_only_when_spark_cast_seam_is_installed() {
    use std::sync::Arc;

    use repark_core::ReparkSession;

    let warehouse = TempDir::new().unwrap();
    let session = ReparkSession::builder()
        .with_extension(Arc::new(crate::SparkExtension))
        .with_sql_dialect(Arc::new(crate::SparkDialect))
        .config("spark.sql.ansi.enabled", "false")
        .build()
        .unwrap();
    session
        .register_memory_catalog("ice", warehouse.path().to_str().unwrap())
        .await
        .unwrap();
    session
        .sql("CREATE NAMESPACE ice.sales")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    session
        .sql("CREATE TABLE ice.sales.narrow_u (id INT, n INT, v BIGINT) USING iceberg")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    session
        .sql("INSERT INTO ice.sales.narrow_u VALUES (1, 0, 0), (2, 0, 0)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    session
        .sql("UPDATE ice.sales.narrow_u SET n = CAST(4294967297 AS INT) WHERE id = 1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    session
        .sql("UPDATE ice.sales.narrow_u SET n = CAST(' 7 ' AS INT) WHERE id = 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batches = session
        .sql("SELECT id, n FROM ice.sales.narrow_u ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let values: Vec<(i32, i32)> = batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            let ns = batch
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            (0..batch.num_rows()).map(move |row| (ids.value(row), ns.value(row)))
        })
        .collect();
    assert_eq!(values, vec![(1, 1), (2, 7)]);
    let err = match session
        .sql("UPDATE ice.sales.narrow_u SET v = 1e19 WHERE id = 1")
        .await
    {
        Ok(frame) => frame.collect().await.unwrap_err().to_string(),
        Err(error) => error.to_string(),
    };
    assert!(err.contains("CAST_OVERFLOW_IN_TABLE_INSERT"), "{err}");
}

async fn decimal_door() -> (TempDir, SessionContext, CatalogRegistry) {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.d (id INT, s STRING, v DECIMAL(10,2), b BOOLEAN) USING iceberg",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.d VALUES (1, '1.555', 0.00, false), (2, 'true', 0.00, false)",
    )
    .await;
    (warehouse, ctx, catalogs)
}

async fn decimal_rows(ctx: &SessionContext, catalogs: &CatalogRegistry) -> String {
    let batches = execute(
        ctx,
        catalogs,
        "SELECT id, v, b FROM ice.sales.d ORDER BY id",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string()
}

const DECIMAL_ROWS_AS_INSERTED: &str = "+----+------+-------+\n\
                                        | id | v    | b     |\n\
                                        +----+------+-------+\n\
                                        | 1  | 0.00 | false |\n\
                                        | 2  | 0.00 | false |\n\
                                        +----+------+-------+";

#[tokio::test]
async fn update_text_into_decimal_refuses_and_leaves_the_table_unchanged() {
    let (_warehouse, ctx, catalogs) = decimal_door().await;
    for sql in [
        "UPDATE ice.sales.d SET v = '1.555' WHERE id = 1",
        "UPDATE ice.sales.d SET v = s WHERE id = 1",
        "UPDATE ice.sales.d SET v = upper(s) WHERE id IN (1, 2)",
        "UPDATE ice.sales.d SET v = CAST(NULL AS STRING)",
    ] {
        let err = plan_err(&ctx, &catalogs, sql).await;
        assert!(
            err.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]")
                && err.contains("Cannot safely cast `v` \"STRING\" to \"DECIMAL(10,2)\""),
            "{sql}: {err}"
        );
    }
    assert_eq!(
        decimal_rows(&ctx, &catalogs).await,
        DECIMAL_ROWS_AS_INSERTED
    );
}

#[tokio::test]
async fn update_alias_forms_judge_text_like_the_unaliased_form() {
    let (_warehouse, ctx, catalogs) = decimal_door().await;
    for (sql, column, to) in [
        (
            "UPDATE ice.sales.d AS x SET v = x.s WHERE x.id = 1",
            "v",
            "DECIMAL(10,2)",
        ),
        (
            "UPDATE ice.sales.d AS x SET x.v = '1.555' WHERE x.id = 1",
            "v",
            "DECIMAL(10,2)",
        ),
        (
            "UPDATE ice.sales.d AS x SET x.b = x.s WHERE x.id = 2",
            "b",
            "BOOLEAN",
        ),
        (
            "UPDATE ice.sales.d SET d.b = 'true' WHERE id = 2",
            "b",
            "BOOLEAN",
        ),
    ] {
        let err = plan_err(&ctx, &catalogs, sql).await;
        assert!(
            err.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]")
                && err.contains(&format!(
                    "Cannot safely cast `{column}` \"STRING\" to \"{to}\""
                )),
            "{sql}: {err}"
        );
    }
    assert_eq!(
        decimal_rows(&ctx, &catalogs).await,
        DECIMAL_ROWS_AS_INSERTED
    );
}

#[tokio::test]
async fn update_text_mixed_with_a_decimal_branch_or_cast_still_stores() {
    let (_warehouse, ctx, catalogs) = decimal_door().await;
    run(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.d SET v = CASE WHEN id = 1 THEN '1.555' ELSE 2.50 END WHERE id = 1",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.d AS x SET x.v = CAST(x.s AS DECIMAL(10,2)) WHERE x.id = 1",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.d SET v = NULL WHERE id = 2",
    )
    .await;
    assert!(
        decimal_rows(&ctx, &catalogs)
            .await
            .contains("| 1  | 1.56 | false |\n| 2  |      | false |"),
        "{}",
        decimal_rows(&ctx, &catalogs).await
    );
}

#[tokio::test]
async fn update_alias_and_table_name_forms_judge_typed_sources() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.n (id INT, i INT, d DATE, ts TIMESTAMP, b BIGINT, s STRING, \
         bin BINARY) USING iceberg",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.n VALUES (1, 7, DATE '2024-01-02', \
         TIMESTAMP '2024-01-02 03:04:05', 70, 'true', X'41')",
    )
    .await;
    for (sql, cast) in [
        (
            "UPDATE ice.sales.n AS x SET d = x.i WHERE x.id = 1",
            "`d` \"INT\" to \"DATE\"",
        ),
        (
            "UPDATE ice.sales.n AS x SET x.i = d WHERE x.id = 1",
            "`i` \"DATE\" to \"INT\"",
        ),
        (
            "UPDATE ice.sales.n SET n.b = ts WHERE id = 1",
            "`b` \"TIMESTAMP\" to \"BIGINT\"",
        ),
        (
            "UPDATE ice.sales.n SET ice.sales.n.bin = s WHERE id = 1",
            "`bin` \"STRING\" to \"BINARY\"",
        ),
    ] {
        let err = plan_err(&ctx, &catalogs, sql).await;
        assert!(
            err.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]")
                && err.contains(&format!("Cannot safely cast {cast}")),
            "{sql}: {err}"
        );
    }
}

async fn pretty_query(ctx: &SessionContext, catalogs: &CatalogRegistry, sql: &str) -> String {
    let batches = execute(ctx, catalogs, sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn update_mixed_case_source_columns_judge_casts_and_honor_case_sensitive() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.mc (id INT, Iv INT, Dt DATE, Sv STRING, Dc DECIMAL(10,2), \
         Bn BINARY, st STRUCT<dt: DATE>) USING iceberg",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.mc VALUES (1, 7, DATE '2024-01-02', '5', 1.25, X'41', \
         named_struct('dt', DATE '2024-01-02'))",
    )
    .await;
    let before = pretty_query(
        &ctx,
        &catalogs,
        "SELECT id, Iv, Dt, Dc, Bn, st.dt FROM ice.sales.mc ORDER BY id",
    )
    .await;
    for sql in [
        "UPDATE ice.sales.mc SET dt = Iv WHERE id = 1",
        "UPDATE ice.sales.mc SET dt = iv WHERE id = 1",
        "UPDATE ice.sales.mc AS a SET a.dt = a.iv WHERE id = 1",
        "UPDATE ice.sales.mc SET dc = Sv WHERE id = 1",
        "UPDATE ice.sales.mc AS a SET a.dc = upper(a.sv) WHERE id = 1",
        "UPDATE ice.sales.mc SET bn = Sv WHERE id = 1",
        "UPDATE ice.sales.mc SET st.dt = iv WHERE id = 1",
    ] {
        let err = plan_err(&ctx, &catalogs, sql).await;
        assert!(
            err.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]"),
            "{sql}: {err}"
        );
    }
    assert_eq!(
        pretty_query(
            &ctx,
            &catalogs,
            "SELECT id, Iv, Dt, Dc, Bn, st.dt FROM ice.sales.mc ORDER BY id",
        )
        .await,
        before
    );
    run(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.mc SET iv = iv + 1 WHERE id = 1",
    )
    .await;
    assert!(
        pretty_query(&ctx, &catalogs, "SELECT Iv FROM ice.sales.mc WHERE id = 1")
            .await
            .contains("| 8  |")
    );
    super::common::enable_case_sensitive(&ctx);
    for sql in [
        "UPDATE ice.sales.mc SET Dt = Iv WHERE id = 1",
        "UPDATE ice.sales.mc SET Dc = Sv WHERE id = 1",
    ] {
        let err = plan_err(&ctx, &catalogs, sql).await;
        assert!(
            err.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]"),
            "{sql}: {err}"
        );
    }
    for sql in [
        "UPDATE ice.sales.mc SET Dt = iv WHERE id = 1",
        "UPDATE ice.sales.mc SET dt = Iv WHERE id = 1",
    ] {
        let err = plan_err(&ctx, &catalogs, sql).await;
        assert!(err.contains("UNRESOLVED_COLUMN"), "{sql}: {err}");
    }
    run(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.mc SET Iv = Iv + 1 WHERE id = 1",
    )
    .await;
    assert!(
        ctx.state()
            .config()
            .options()
            .sql_parser
            .enable_ident_normalization
    );
    super::common::disable_case_sensitive(&ctx);
    assert!(
        pretty_query(&ctx, &catalogs, "SELECT Iv FROM ice.sales.mc WHERE id = 1")
            .await
            .contains("| 9  |")
    );
}

#[tokio::test]
async fn update_aliased_hidden_table_qualifiers_and_controls() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.q (id INT, p INT, i INT, d DATE, s STRING, dc DECIMAL(10,2)) \
         USING iceberg",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.q VALUES (1, 1, 7, DATE '2024-01-02', '5', 1.25)",
    )
    .await;
    let before = pretty_query(
        &ctx,
        &catalogs,
        "SELECT id, p, i, d, dc FROM ice.sales.q ORDER BY id",
    )
    .await;
    for sql in [
        "UPDATE ice.sales.q AS a SET q.d = a.i WHERE id = 1",
        "UPDATE ice.sales.q AS a SET q.dc = a.s WHERE id = 1",
        "UPDATE ice.sales.q AS a SET q.p = 9 WHERE id = 1",
        "UPDATE ice.sales.q AS a SET sales.q.dc = a.s WHERE id = 1",
        "UPDATE ice.sales.q AS a SET ice.sales.q.dc = a.s WHERE id = 1",
        "UPDATE ice.sales.q AS a SET d = ice.sales.q.i WHERE id = 1",
        "UPDATE ice.sales.q AS q SET sales.q.p = 9 WHERE id = 1",
        "UPDATE ice.sales.q SET zz.dc = s WHERE id = 1",
    ] {
        let err = plan_err(&ctx, &catalogs, sql).await;
        assert!(
            err.contains("[UNRESOLVED_COLUMN.WITH_SUGGESTION]"),
            "{sql}: {err}"
        );
    }
    let bad_alias_case = plan_err(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.q AS Q SET q.d = Q.i WHERE id = 1",
    )
    .await;
    assert!(
        bad_alias_case.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]"),
        "{bad_alias_case}"
    );
    super::common::enable_case_sensitive(&ctx);
    let cs_alias = plan_err(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.q AS Q SET q.p = 9 WHERE id = 1",
    )
    .await;
    assert!(
        cs_alias.contains("[UNRESOLVED_COLUMN.WITH_SUGGESTION]"),
        "{cs_alias}"
    );
    super::common::disable_case_sensitive(&ctx);
    assert_eq!(
        pretty_query(
            &ctx,
            &catalogs,
            "SELECT id, p, i, d, dc FROM ice.sales.q ORDER BY id",
        )
        .await,
        before
    );
    run(
        &ctx,
        &catalogs,
        "UPDATE ice.sales.q AS Q SET q.p = 9 WHERE id = 1",
    )
    .await;
    assert!(
        pretty_query(&ctx, &catalogs, "SELECT p FROM ice.sales.q WHERE id = 1")
            .await
            .contains("| 9 |")
    );
    assert_struct_named_after_table(&ctx, &catalogs).await;
}

async fn assert_struct_named_after_table(ctx: &SessionContext, catalogs: &CatalogRegistry) {
    run(
        ctx,
        catalogs,
        "CREATE TABLE ice.sales.sc (id INT, sc STRUCT<p: INT, d: DATE>, i INT) USING iceberg",
    )
    .await;
    run(
        ctx,
        catalogs,
        "INSERT INTO ice.sales.sc VALUES (1, named_struct('p', 1, 'd', DATE '2024-01-02'), 7)",
    )
    .await;
    let struct_bad = plan_err(
        ctx,
        catalogs,
        "UPDATE ice.sales.sc AS a SET sc.d = a.i WHERE id = 1",
    )
    .await;
    assert!(
        struct_bad.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]"),
        "{struct_bad}"
    );
    run(
        ctx,
        catalogs,
        "UPDATE ice.sales.sc AS a SET sc.p = 9 WHERE id = 1",
    )
    .await;
    assert!(
        pretty_query(ctx, catalogs, "SELECT sc.p FROM ice.sales.sc WHERE id = 1")
            .await
            .contains("| 9 |")
    );
}

const UNNAMED_UPDATE_REFUSALS: &[(&str, &str)] = &[
    (
        "UPDATE ice.sales.iv SET big = ts - TIMESTAMP '2024-01-01 00:00:00' WHERE id = 1",
        "\"INTERVAL DAY TO SECOND\" to \"BIGINT\"",
    ),
    (
        "UPDATE ice.sales.iv SET x = ts - TIMESTAMP '2024-01-01 00:00:00' WHERE id = 1",
        "\"INTERVAL DAY TO SECOND\" to \"DOUBLE\"",
    ),
    (
        "UPDATE ice.sales.iv SET i = ts - TIMESTAMP '2024-01-02 03:04:04' WHERE id = 1",
        "\"INTERVAL DAY TO SECOND\" to \"INT\"",
    ),
    (
        "UPDATE ice.sales.iv SET dc = ts - TIMESTAMP '2024-01-02 03:04:04' WHERE id = 1",
        "\"INTERVAL DAY TO SECOND\" to \"DECIMAL(10,2)\"",
    ),
    (
        "UPDATE ice.sales.iv AS a SET a.big = a.ts - TIMESTAMP '2024-01-01 00:00:00' \
         WHERE a.id = 1",
        "\"INTERVAL DAY TO SECOND\" to \"BIGINT\"",
    ),
    (
        "UPDATE ice.sales.iv SET dc = CASE WHEN id = 1 THEN \
         ts - TIMESTAMP '2024-01-02 03:04:04' END WHERE id = 1",
        "\"INTERVAL DAY TO SECOND\" to \"DECIMAL(10,2)\"",
    ),
    (
        "UPDATE ice.sales.iv SET big = INTERVAL '1' DAY WHERE id = 1",
        "\"INTERVAL\" to \"BIGINT\"",
    ),
    (
        "UPDATE ice.sales.iv SET big = make_dt_interval(0, 0, 0, 5) WHERE id = 1",
        "\"INTERVAL DAY TO SECOND\" to \"BIGINT\"",
    ),
    (
        "UPDATE ice.sales.iv SET s = make_interval(0, 0, 0, 0, 0, 0, 5) WHERE id = 1",
        "\"INTERVAL\" to \"STRING\"",
    ),
    (
        "UPDATE ice.sales.iv SET s = array(i, i) WHERE id = 1",
        "\"ARRAY<INT>\" to \"STRING\"",
    ),
    (
        "UPDATE ice.sales.iv SET s = array(1, 2) WHERE id = 1",
        "to \"STRING\"",
    ),
    (
        "UPDATE ice.sales.iv SET s = array('a', 'b') WHERE id = 1",
        "\"ARRAY<STRING>\" to \"STRING\"",
    ),
    (
        "UPDATE ice.sales.iv SET big = TIME '00:00:05' WHERE id = 1",
        "\"TIME(6)\" to \"BIGINT\"",
    ),
    (
        "UPDATE ice.sales.iv SET arrbig = array(ts - TIMESTAMP '2024-01-01 00:00:00') \
         WHERE id = 1",
        "`arrbig`.`element` \"INTERVAL DAY TO SECOND\" to \"BIGINT\"",
    ),
];

async fn session_pretty(session: &repark_core::ReparkSession, sql: &str) -> String {
    let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
    datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn update_refuses_intervals_arrays_and_time_into_numeric_and_stores_time_into_string() {
    use std::sync::Arc;

    let warehouse = TempDir::new().unwrap();
    let session = repark_core::ReparkSession::builder()
        .with_extension(Arc::new(crate::SparkExtension))
        .with_sql_dialect(Arc::new(crate::SparkDialect))
        .config("spark.sql.session.timeZone", "UTC")
        .build()
        .unwrap();
    session
        .register_memory_catalog("ice", warehouse.path().to_str().unwrap())
        .await
        .unwrap();
    for ddl in [
        "CREATE NAMESPACE ice.sales",
        "CREATE TABLE ice.sales.iv (id INT, s STRING, i INT, big BIGINT, x DOUBLE, ts TIMESTAMP, \
         dc DECIMAL(10,2), arrbig ARRAY<BIGINT>, arrs ARRAY<STRING>) USING iceberg \
         TBLPROPERTIES ('format-version'='2', 'write.update.mode'='copy-on-write')",
        "INSERT INTO ice.sales.iv VALUES (1, 'true', 7, CAST(70 AS BIGINT), 1.5, \
         TIMESTAMP '2024-01-02 03:04:05', 1.25, array(CAST(1 AS BIGINT)), array('x')), \
         (2, 'abc', 8, CAST(80 AS BIGINT), 2.5, TIMESTAMP '2024-02-03 04:05:06', 2.50, \
         array(CAST(2 AS BIGINT)), array('y'))",
    ] {
        session.sql(ddl).await.unwrap().collect().await.unwrap();
    }
    let read_sql = "SELECT id, s, i, big, x, dc FROM ice.sales.iv ORDER BY id";
    let before = session_pretty(&session, read_sql).await;
    for (sql, needle) in UNNAMED_UPDATE_REFUSALS {
        let err = match session.sql(sql).await {
            Ok(_) => panic!("`{sql}` must refuse at planning"),
            Err(error) => error.to_string(),
        };
        assert!(
            err.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]")
                && err.contains(needle),
            "{sql}: {err}"
        );
    }
    assert_eq!(session_pretty(&session, read_sql).await, before);
    for ok_sql in [
        "UPDATE ice.sales.iv SET s = TIME '00:00:05' WHERE id = 1",
        "UPDATE ice.sales.iv SET arrs = array(TIME '00:00:05') WHERE id = 1",
    ] {
        session.sql(ok_sql).await.unwrap().collect().await.unwrap();
    }
    let after = session_pretty(&session, "SELECT id, s FROM ice.sales.iv ORDER BY id").await;
    assert!(
        after.contains("| 1  | 00:00:05 |") && after.contains("| 2  | abc      |"),
        "{after}"
    );
}
