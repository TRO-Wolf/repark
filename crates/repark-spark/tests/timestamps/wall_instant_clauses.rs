use datafusion::arrow::array::{AsArray, BooleanArray};
use datafusion::arrow::datatypes::{Int32Type, TimestampMicrosecondType};

use super::wall_instant_shapes::{built, collected, ids};

const GAP_READ: i64 = 1_710_055_800_000_000;
const OVERLAP_READ: i64 = 1_730_611_800_000_000;
const SUMMER_READ: i64 = 1_717_257_600_000_000;
const GAP_DAY: i64 = 1_710_046_800_000_000;
const OVERLAP_DAY: i64 = 1_730_606_400_000_000;
const SUMMER_DAY: i64 = 1_717_214_400_000_000;

#[tokio::test]
async fn every_merge_insert_clause_reads_a_wall_a_date_or_text_in_the_session_zone() {
    let walls = [GAP_READ, GAP_READ, OVERLAP_READ, SUMMER_READ];
    let cases = [
        (
            "inserted",
            false,
            "SELECT id, n AS v FROM t",
            "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
            walls,
        ),
        (
            "gap",
            false,
            "SELECT id, TIMESTAMP_NTZ '2024-03-10 02:30:00' AS v FROM t",
            "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
            [GAP_READ; 4],
        ),
        (
            "starred",
            true,
            "SELECT id, n AS v FROM t",
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
            walls,
        ),
        (
            "text",
            true,
            "SELECT id, CAST(CAST(n AS STRING) AS TIMESTAMP_NTZ) AS v FROM t",
            "WHEN MATCHED THEN UPDATE SET v = src.v \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
            walls,
        ),
        (
            "dated",
            true,
            "SELECT id, CAST(n AS DATE) AS v FROM t",
            "WHEN MATCHED THEN UPDATE SET v = src.v \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
            [GAP_DAY, GAP_DAY, OVERLAP_DAY, SUMMER_DAY],
        ),
    ];
    for ansi in ["false", "true"] {
        let session = built(ansi);
        let warehouse = tempfile::TempDir::new().expect("warehouse");
        session
            .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
            .await
            .expect("catalog");
        collected(&session, "CREATE NAMESPACE ice.ns").await;
        for (name, matched, source, clauses, expected) in &cases {
            let table = format!("ice.ns.{name}");
            collected(
                &session,
                &format!("CREATE TABLE {table} (id INT, v TIMESTAMP_LTZ) USING iceberg"),
            )
            .await;
            if *matched {
                collected(
                    &session,
                    &format!(
                        "INSERT INTO {table} SELECT id, CAST(NULL AS TIMESTAMP_LTZ) FROM t WHERE id % 2 = 0"
                    ),
                )
                .await;
            }
            let merge = format!(
                "MERGE INTO {table} AS tgt USING ({source}) AS src ON tgt.id = src.id {clauses}"
            );
            collected(&session, &merge).await;
            let mut stored = Vec::new();
            for batch in
                collected(&session, &format!("SELECT id, v FROM {table} ORDER BY id")).await
            {
                let ids = batch.column(0).as_primitive::<Int32Type>();
                let values = batch.column(1).as_primitive::<TimestampMicrosecondType>();
                stored.extend(ids.iter().zip(values.iter()));
            }
            let wanted = (1..=4)
                .zip(expected.iter())
                .map(|(id, value)| (Some(id), Some(*value)))
                .collect::<Vec<_>>();
            assert_eq!(stored, wanted, "{ansi}: {merge}");
        }
    }
}

#[tokio::test]
async fn a_negated_list_of_instants_reads_as_its_list_does() {
    let one = "TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC'";
    let two = "TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC', TIMESTAMP_LTZ '2024-06-01 16:00:00 UTC'";
    for ansi in ["false", "true"] {
        let session = built(ansi);
        for (sql, expected) in [
            (
                format!("SELECT id FROM t WHERE n IN ({two})"),
                vec![1, 2, 4],
            ),
            (format!("SELECT id FROM t WHERE n NOT IN ({two})"), vec![3]),
            (
                format!("SELECT id FROM t WHERE NOT (n IN ({one}))"),
                vec![1, 3, 4],
            ),
        ] {
            assert_eq!(ids(&session, &sql).await, expected, "{sql}");
        }
        let sql = format!("SELECT n NOT IN ({one}) AS c FROM t ORDER BY id");
        let mut found = Vec::new();
        for batch in collected(&session, &sql).await {
            let column: &BooleanArray = batch.column(0).as_boolean();
            found.extend(column.iter());
        }
        assert_eq!(
            found,
            vec![Some(true), Some(false), Some(true), Some(true)],
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_constant_behind_a_sort_a_semi_join_or_a_grouped_count_meets_a_key_as_spark_reads_it() {
    let made = "(SELECT id AS x, CAST(n AS TIMESTAMP_LTZ) AS v FROM t) p";
    let wall = "TIMESTAMP_NTZ '2024-03-10 03:30:00'";
    for ansi in ["false", "true"] {
        let session = built(ansi);
        for (sql, expected) in [
            (
                format!("SELECT x FROM {made} JOIN (SELECT {wall} AS v, id FROM t ORDER BY id LIMIT 3) q ON p.v = q.v"),
                vec![2, 2, 2],
            ),
            (
                format!("WITH q AS (SELECT {wall} AS v FROM t LIMIT 3) SELECT x FROM {made} JOIN q ON p.v = q.v"),
                vec![2, 2, 2],
            ),
            (
                format!("SELECT x FROM {made} LEFT SEMI JOIN (SELECT {wall} AS v FROM t LIMIT 3) q ON p.v = q.v"),
                vec![2],
            ),
            (
                "SELECT x FROM (SELECT id AS x, n AS v FROM t) p JOIN \
                 (SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' AS v FROM t LIMIT 3) q ON p.v = q.v"
                    .to_string(),
                vec![2, 2, 2],
            ),
            (
                format!(
                    "SELECT x FROM {made} JOIN (SELECT v, count(*) AS c FROM \
                     (SELECT {wall} AS v, id FROM t) GROUP BY v) q ON p.v = q.v"
                ),
                vec![2],
            ),
            (
                format!(
                    "SELECT x FROM {made} JOIN (SELECT v FROM (SELECT {wall} AS v, id FROM t) \
                     GROUP BY ROLLUP (v)) q ON p.v = q.v"
                ),
                vec![1, 2],
            ),
            (
                format!(
                    "SELECT x FROM {made} JOIN (SELECT {wall} AS v FROM t UNION ALL \
                     SELECT {wall} AS v FROM t) q ON p.v = q.v"
                ),
                [vec![1; 8], vec![2; 8]].concat(),
            ),
        ] {
            assert_eq!(ids(&session, &sql).await, expected, "{sql}");
        }
    }
}
