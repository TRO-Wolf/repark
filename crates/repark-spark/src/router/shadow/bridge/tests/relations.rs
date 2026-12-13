use repark_bridge_datafusion::{Naming, Outcome};

use super::fixture::{bridged, expect, fixture};
use crate::router::shadow::bridge::SQL_TEMPORARY_VIEW;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_views_scan_is_recorded_as_the_construct_that_falls_back() {
    let fx = fixture().await;
    for sql in [
        "CREATE TEMPORARY VIEW p AS SELECT 0 AS a, 0 AS b",
        "CREATE TEMPORARY VIEW q AS SELECT k FROM ice.ns.t",
    ] {
        fx.session
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    for sql in [
        "SELECT sum(a) FROM p",
        "SELECT k FROM q WHERE k > 1",
        "SELECT q.k, l.v FROM q JOIN l ON q.k = l.k",
    ] {
        let seen = bridged(&fx, sql, Naming::Hash).await;
        assert_eq!(
            seen.outcome,
            Outcome::NotBridged(SQL_TEMPORARY_VIEW.to_string()),
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_catalog_relations_scan_bridges() {
    let fx = fixture().await;
    for (sql, rows) in [
        (
            "SELECT id, st.x FROM ice.ns.t WHERE k > 2",
            vec!["4|4", "5|5"],
        ),
        (
            "SELECT x, y FROM ice.ns.sx WHERE y > 20",
            vec!["2|25", "5|60"],
        ),
        ("SELECT k, v FROM l WHERE k = 2", vec!["2|b", "2|c"]),
        (
            "SELECT t.id, sx.y FROM ice.ns.t JOIN ice.ns.sx ON t.k = sx.x",
            vec!["1|10", "2|25", "5|60"],
        ),
    ] {
        let seen = bridged(&fx, sql, Naming::Hash).await;
        assert_eq!(seen.outcome, Outcome::Bridged, "{sql}");
        assert_eq!(seen.rows, expect(&rows), "{sql}");
    }
}
