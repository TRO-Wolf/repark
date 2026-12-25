use super::super::*;
use super::common::*;

use datafusion::arrow::array::Int32Array;

async fn like_ids(ctx: &SessionContext, catalogs: &CatalogRegistry, clause: &str) -> Vec<i32> {
    let sql = format!("SELECT id FROM ice.sales.t WHERE {clause} ORDER BY id");
    let batches = execute(ctx, catalogs, &sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut ids = Vec::new();
    for batch in &batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        ids.extend(column.iter().flatten());
    }
    ids
}

#[tokio::test]
async fn a_like_prefix_with_a_backslash_answers_the_rows_spark_answers() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.t (id INT, s STRING) USING iceberg",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.t VALUES (1, 'k1%'), (2, concat('k1', chr(92))), \
         (3, concat('k1', chr(92), 'z')), (4, 'k1x'), (5, 'k1'), \
         (6, concat('k1', chr(92), '%')), (7, NULL), (8, 'k1%y'), (9, 'k1_x')",
    )
    .await;
    for (clause, expected) in [
        (r"s LIKE 'k1\\%'", vec![1]),
        (r"s NOT LIKE 'k1\\%'", vec![2, 3, 4, 5, 6, 8, 9]),
        (r"s LIKE 'k1\\\\%'", vec![2, 3, 6]),
        (r"s NOT LIKE 'k1\\\\%'", vec![1, 4, 5, 8, 9]),
        (r"s LIKE 'k1\\_%'", vec![9]),
        ("s LIKE 'k1%'", vec![1, 2, 3, 4, 5, 6, 8, 9]),
        ("s NOT LIKE 'k1%'", vec![]),
    ] {
        assert_eq!(
            like_ids(&ctx, &catalogs, clause).await,
            expected,
            "{clause}"
        );
    }
}
