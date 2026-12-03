use super::super::*;
use super::common::*;
use super::dml::{assert_g3e8_message, g3e8_seed, g3e8_setup};

fn owned(expected: &[(i32, &str)]) -> Vec<(i32, String)> {
    expected
        .iter()
        .map(|(id, name)| (*id, (*name).to_string()))
        .collect()
}

const DELETES: [(&str, &[(i32, &str)]); 11] = [
    (
        "DELETE FROM ice.sales.tgt WHERE NOT (id IN (SELECT id FROM ice.sales.keys))",
        &[(2, "b")],
    ),
    (
        "DELETE FROM ice.sales.tgt WHERE id = 1 OR id IN (SELECT id FROM ice.sales.keys)",
        &[(3, "c")],
    ),
    (
        "DELETE FROM ice.sales.tgt WHERE id > 1 AND id IN (SELECT id FROM ice.sales.keys)",
        &[(1, "a"), (3, "c")],
    ),
    (
        "DELETE FROM ice.sales.tgt WHERE id IN (SELECT id FROM (SELECT id FROM ice.sales.keys) \
         AS inner_alias)",
        &[(1, "a"), (3, "c")],
    ),
    (
        "DELETE FROM ice.sales.tgt WHERE id = (SELECT max(k.id) FROM ice.sales.keys k \
         WHERE k.name = ice.sales.tgt.name)",
        &[(1, "a"), (2, "b"), (3, "c")],
    ),
    (
        "DELETE FROM ice.sales.tgt WHERE id = (SELECT max(id) FROM ice.sales.keys)",
        &[(1, "a"), (3, "c")],
    ),
    (
        "DELETE FROM ice.sales.tgt WHERE (SELECT count(*) FROM ice.sales.keys) > 0",
        &[],
    ),
    (
        "DELETE FROM ice.sales.tgt WHERE id > (SELECT max(id) FROM ice.sales.keys)",
        &[(1, "a"), (2, "b")],
    ),
    (
        "DELETE FROM ice.sales.tgt WHERE id <> (SELECT max(id) FROM ice.sales.keys)",
        &[(2, "b")],
    ),
    (
        "DELETE FROM ice.sales.tgt WHERE (SELECT count(*) FROM ice.sales.keys) > 99",
        &[(1, "a"), (2, "b"), (3, "c")],
    ),
    (
        "DELETE FROM ice.sales.tgt WHERE id IN (SELECT max(id) FROM ice.sales.keys)",
        &[(1, "a"), (3, "c")],
    ),
];

const UPDATES: [(&str, &[(i32, &str)]); 6] = [
    (
        "UPDATE ice.sales.tgt SET name = 'z' WHERE id NOT IN (SELECT id FROM ice.sales.keys)",
        &[(1, "z"), (2, "b"), (3, "z")],
    ),
    (
        "UPDATE ice.sales.tgt SET name = 'z' WHERE EXISTS (SELECT 1 FROM ice.sales.keys k \
         WHERE k.id = ice.sales.tgt.id)",
        &[(1, "a"), (2, "z"), (3, "c")],
    ),
    (
        "UPDATE ice.sales.tgt SET name = 'z' WHERE id = (SELECT max(k.id) FROM ice.sales.keys k \
         WHERE k.name = ice.sales.tgt.name)",
        &[(1, "a"), (2, "b"), (3, "c")],
    ),
    (
        "UPDATE ice.sales.tgt SET name = 'z' WHERE id = (SELECT max(id) FROM ice.sales.keys)",
        &[(1, "a"), (2, "z"), (3, "c")],
    ),
    (
        "UPDATE ice.sales.tgt SET name = 'z' WHERE NOT EXISTS (SELECT 1 FROM ice.sales.keys)",
        &[(1, "a"), (2, "b"), (3, "c")],
    ),
    (
        "UPDATE ice.sales.tgt SET name = 'z' WHERE id IN (SELECT max(id) FROM ice.sales.keys)",
        &[(1, "a"), (2, "z"), (3, "c")],
    ),
];

#[tokio::test]
async fn every_widened_subquery_delete_and_update_answers_as_spark() {
    for (sql, expected) in DELETES.iter().chain(UPDATES.iter()) {
        let wh = TempDir::new().unwrap();
        let (ctx, catalogs) = g3e8_setup(&wh).await;
        run(&ctx, &catalogs, sql).await;
        assert_eq!(
            table_rows(&ctx, &catalogs, "ice.sales.tgt").await,
            owned(expected),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn the_identity_selection_orders_nulls_first_as_spark_does() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = g3e8_setup(&wh).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.nullkeys AS SELECT 2 AS id UNION ALL SELECT CAST(NULL AS INT)",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "DELETE FROM ice.sales.tgt WHERE id = (SELECT id FROM ice.sales.nullkeys ORDER BY id \
         LIMIT 1)",
    )
    .await;
    assert_eq!(
        table_rows(&ctx, &catalogs, "ice.sales.tgt").await,
        g3e8_seed()
    );
}

#[tokio::test]
async fn a_correlation_spark_needs_a_domain_join_for_keeps_the_g3e8_refusal() {
    for sql in [
        "UPDATE ice.sales.tgt SET name = 'z' WHERE EXISTS (SELECT max(k.id) FROM ice.sales.keys k \
         WHERE k.id = ice.sales.tgt.id)",
        "DELETE FROM ice.sales.tgt WHERE id = (SELECT max(k.id) FROM ice.sales.keys k \
         WHERE k.id < ice.sales.tgt.id)",
    ] {
        let wh = TempDir::new().unwrap();
        let (ctx, catalogs) = g3e8_setup(&wh).await;
        let err = execute(&ctx, &catalogs, sql)
            .await
            .expect_err(sql)
            .to_string();
        assert_g3e8_message(&err, &sql[..6], sql);
        assert_eq!(
            table_rows(&ctx, &catalogs, "ice.sales.tgt").await,
            g3e8_seed(),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_subquery_dml_the_identity_path_declines_never_reaches_the_dml_planner() {
    for sql in [
        "DELETE FROM ice.sales.nested WHERE st IS NOT NULL AND id IN \
         (SELECT id FROM ice.sales.keys)",
        "UPDATE ice.sales.nested SET name = 'z' WHERE st IS NOT NULL AND id IN \
         (SELECT id FROM ice.sales.keys)",
    ] {
        let wh = TempDir::new().unwrap();
        let (ctx, catalogs) = g3e8_setup(&wh).await;
        run(
            &ctx,
            &catalogs,
            "CREATE TABLE ice.sales.nested (id INT, name STRING, st STRUCT<a: INT>) USING iceberg",
        )
        .await;
        run(
            &ctx,
            &catalogs,
            "INSERT INTO ice.sales.nested VALUES (1, 'a', named_struct('a', 1)), \
             (2, 'b', named_struct('a', 2)), (3, 'c', named_struct('a', 3))",
        )
        .await;
        let err = execute(&ctx, &catalogs, sql)
            .await
            .expect_err(sql)
            .to_string();
        assert_g3e8_message(&err, &sql[..6], sql);
        assert_eq!(
            table_rows(&ctx, &catalogs, "ice.sales.nested").await,
            g3e8_seed(),
            "{sql}"
        );
    }
}
