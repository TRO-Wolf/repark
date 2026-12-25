use super::super::*;
use super::common::*;

type Rows = &'static [(i32, Option<i64>)];

const KEYED: &str = "ice.sales.keyed";

const ROUTED: &[(&str, usize, usize)] = &[
    ("SELECT id FROM t ORDER BY k", 1, 0),
    ("SELECT id FROM t ORDER BY k DESC, id", 1, 1),
    ("SELECT id FROM t ORDER BY k ASC LIMIT 2", 1, 0),
    (
        "SELECT id, row_number() OVER (PARTITION BY g ORDER BY k DESC) FROM t",
        0,
        1,
    ),
    (
        "SELECT id, sum(x) OVER w FROM t WINDOW w AS (ORDER BY k)",
        1,
        0,
    ),
    (
        "SELECT id FROM (SELECT id FROM t ORDER BY k LIMIT 2) q",
        1,
        0,
    ),
    (
        "WITH q AS (SELECT id FROM t ORDER BY k DESC LIMIT 2) SELECT id FROM q",
        0,
        1,
    ),
    ("SELECT (SELECT id FROM t ORDER BY k LIMIT 1)", 1, 0),
    (
        "SELECT s1.id FROM t s1, LATERAL (SELECT id FROM t ORDER BY k LIMIT 1) l",
        1,
        0,
    ),
    (
        "(SELECT id FROM t ORDER BY k LIMIT 3) EXCEPT (SELECT id FROM t ORDER BY k DESC LIMIT 1)",
        1,
        1,
    ),
    (
        "CREATE TABLE ice.sales.c USING iceberg AS SELECT id FROM t ORDER BY k LIMIT 2",
        1,
        0,
    ),
    (
        "REPLACE TABLE ice.sales.c USING iceberg AS SELECT id, rank() OVER (ORDER BY k) AS r FROM t",
        1,
        0,
    ),
    (
        "CREATE OR REPLACE TABLE ice.sales.c USING iceberg AS \
         SELECT id FROM t ORDER BY k DESC LIMIT 2",
        0,
        1,
    ),
    (
        "INSERT INTO ice.sales.c SELECT id FROM t ORDER BY k LIMIT 2",
        1,
        0,
    ),
    (
        "INSERT OVERWRITE ice.sales.c SELECT id, lag(id) OVER (ORDER BY k) FROM t",
        1,
        0,
    ),
    (
        "INSERT INTO ice.sales.c VALUES ((SELECT id FROM t ORDER BY k LIMIT 1))",
        1,
        0,
    ),
    (
        "MERGE INTO ice.sales.c t USING (SELECT id FROM s ORDER BY k LIMIT 2) s \
         ON t.id = s.id WHEN MATCHED THEN DELETE",
        1,
        0,
    ),
    (
        "MERGE INTO ice.sales.c t USING (SELECT id, row_number() OVER w AS v FROM s \
         WINDOW w AS (ORDER BY k DESC)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v",
        0,
        1,
    ),
    (
        "MERGE INTO ice.sales.c t USING s ON t.id = (SELECT id FROM s ORDER BY k LIMIT 1) \
         WHEN MATCHED THEN DELETE",
        1,
        0,
    ),
    (
        "MERGE INTO ice.sales.c t USING s ON t.id = s.id \
         WHEN MATCHED AND t.v > (SELECT v FROM s ORDER BY k DESC LIMIT 1) THEN DELETE",
        0,
        1,
    ),
    (
        "MERGE INTO ice.sales.c t USING s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET t.v = (SELECT id FROM s ORDER BY k LIMIT 1)",
        1,
        0,
    ),
    (
        "MERGE INTO ice.sales.c t USING s ON t.id = s.id WHEN NOT MATCHED THEN \
         INSERT (id, v) VALUES (s.id, (SELECT id FROM s ORDER BY k DESC LIMIT 1))",
        0,
        1,
    ),
    (
        "MERGE INTO ice.sales.c t USING s ON t.id = s.id \
         WHEN NOT MATCHED BY SOURCE AND t.v < (SELECT v FROM s ORDER BY k LIMIT 1) \
         THEN UPDATE SET t.v = (SELECT id FROM s ORDER BY k DESC LIMIT 1)",
        1,
        1,
    ),
    (
        "DELETE FROM ice.sales.c WHERE id IN (SELECT id FROM s ORDER BY k LIMIT 2)",
        1,
        0,
    ),
    (
        "UPDATE ice.sales.c SET v = (SELECT id FROM s ORDER BY k LIMIT 1)",
        1,
        0,
    ),
    (
        "UPDATE ice.sales.c SET v = 1 WHERE id IN (SELECT id FROM s ORDER BY k DESC LIMIT 2)",
        0,
        1,
    ),
    ("EXPLAIN SELECT id FROM t ORDER BY k", 1, 0),
    (
        "EXPLAIN MERGE INTO ice.sales.c t USING (SELECT id FROM s ORDER BY k DESC LIMIT 2) s \
         ON t.id = s.id WHEN MATCHED THEN DELETE",
        0,
        1,
    ),
    ("PREPARE p AS SELECT id FROM t ORDER BY k DESC", 0, 1),
    (
        "CREATE VIEW ice.sales.v AS SELECT id FROM t ORDER BY k",
        1,
        0,
    ),
    (
        "CREATE TEMPORARY VIEW v AS SELECT id FROM t ORDER BY k DESC LIMIT 1",
        0,
        1,
    ),
    (
        "ALTER VIEW ice.sales.v AS SELECT id FROM t ORDER BY k",
        1,
        0,
    ),
    ("CACHE TABLE c AS SELECT id FROM t ORDER BY k", 1, 0),
];

const UNPLACED: &[&str] = &[
    "SELECT id FROM t",
    "SELECT id FROM t ORDER BY k ASC NULLS LAST",
    "SELECT id FROM t ORDER BY k DESC NULLS FIRST",
    "SELECT id, row_number() OVER (ORDER BY k DESC NULLS FIRST) FROM t",
    "MERGE INTO ice.sales.c t USING (SELECT id FROM s ORDER BY k NULLS LAST LIMIT 2) s \
     ON t.id = s.id WHEN MATCHED THEN DELETE",
    "MERGE INTO ice.sales.c t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v",
    "CREATE TABLE ice.sales.c (id INT, k INT) USING iceberg",
    "DROP TABLE ice.sales.c",
    "DROP VIEW ice.sales.v",
    "DROP NAMESPACE ice.sales",
    "ALTER TABLE ice.sales.c ADD COLUMN x INT",
    "CALL ice.system.rewrite_data_files(table => 'sales.c', sort_order => 'k')",
    "TRUNCATE TABLE ice.sales.c",
    "USE ice.sales",
    "SHOW TABLES IN ice.sales",
    "SHOW COLUMNS IN ice.sales.c",
];

const PASSTHROUGH: &[(&str, usize, usize)] = &[
    ("SELECT id FROM t ORDER BY k", 1, 0),
    ("EXPLAIN SELECT id FROM t ORDER BY k DESC", 0, 1),
    (
        "EXPLAIN VERBOSE SELECT id, row_number() OVER (ORDER BY k) FROM t",
        1,
        0,
    ),
    ("EXPLAIN ANALYZE SELECT id FROM t ORDER BY k LIMIT 1", 1, 0),
    (
        "COPY (SELECT id FROM t ORDER BY k) TO 'out.parquet' STORED AS PARQUET",
        1,
        0,
    ),
    (
        "EXPLAIN COPY (SELECT id FROM t ORDER BY k DESC) TO 'out.parquet' STORED AS PARQUET",
        0,
        1,
    ),
    ("INSERT INTO c SELECT id FROM t ORDER BY k LIMIT 2", 1, 0),
    ("CREATE TABLE c AS SELECT id FROM t ORDER BY k", 1, 0),
    ("PREPARE p AS SELECT id FROM t ORDER BY k", 1, 0),
    ("CREATE VIEW v AS SELECT id FROM t ORDER BY k DESC", 0, 1),
];

const PASSTHROUGH_UNPLACED: &[&str] = &[
    "COPY t TO 'out.parquet' STORED AS PARQUET",
    "CREATE EXTERNAL TABLE e STORED AS PARQUET LOCATION 'in.parquet'",
    "RESET datafusion.execution.batch_size",
    "EXPLAIN SELECT id FROM t ORDER BY k ASC NULLS LAST",
];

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

fn counted(text: &str) -> (usize, usize, usize) {
    (
        text.matches(" NULLS FIRST").count(),
        text.matches(" NULLS LAST").count(),
        text.matches(" DESC NULLS LAST").count(),
    )
}

fn routed_text(sql: &str) -> String {
    crate::spark_ast::parse_routed(sql)
        .unwrap()
        .unwrap_or_else(|| panic!("{sql}"))
        .0
        .to_string()
}

fn unrouted_text(sql: &str) -> String {
    crate::normalize::parse_single_normalized(sql)
        .unwrap()
        .unwrap_or_else(|| panic!("{sql}"))
        .0
        .to_string()
}

fn passthrough_text(sql: &str, placed: bool) -> String {
    let state = SessionContext::new().state();
    let dialect =
        crate::dialect_for_executing_parse(sql, state.config().options().sql_parser.dialect);
    let mut statement = state.sql_to_statement(sql, &dialect).unwrap();
    if placed {
        crate::spark_ast::apply_spark_order_by_defaults_to_parsed(&mut statement);
    }
    statement.to_string()
}

#[test]
fn every_routed_statement_kind_leaves_the_parse_with_a_placement_on_each_bare_key() {
    for &(sql, ascending, descending) in ROUTED {
        assert_eq!(counted(&unrouted_text(sql)), (0, 0, 0), "{sql}");
        let routed = routed_text(sql);
        assert_eq!(
            counted(&routed),
            (ascending, descending, descending),
            "{sql}: {routed}"
        );
    }
}

#[test]
fn the_routed_parse_leaves_explicit_placements_and_unsorted_statements_alone() {
    for &sql in UNPLACED {
        assert_eq!(routed_text(sql), unrouted_text(sql), "{sql}");
    }
}

#[test]
fn every_passthrough_statement_kind_leaves_the_parse_with_a_placement_on_each_bare_key() {
    for &(sql, ascending, descending) in PASSTHROUGH {
        assert_eq!(counted(&passthrough_text(sql, false)), (0, 0, 0), "{sql}");
        let placed = passthrough_text(sql, true);
        assert_eq!(
            counted(&placed),
            (ascending, descending, descending),
            "{sql}: {placed}"
        );
    }
    for &sql in PASSTHROUGH_UNPLACED {
        assert_eq!(
            passthrough_text(sql, true),
            passthrough_text(sql, false),
            "{sql}"
        );
    }
}

#[test]
fn the_router_parses_a_statement_only_through_the_placing_seat() {
    let router = include_str!("../../src/router.rs");
    assert_eq!(router.matches("spark_ast::parse_routed(sql)?").count(), 1);
    assert_eq!(router.matches("parse_single_normalized(").count(), 0);
    let passthrough = include_str!("../../src/spark_ast.rs");
    assert_eq!(
        passthrough
            .matches("apply_spark_order_by_defaults_to_parsed(statement.as_mut());")
            .count(),
        1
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
