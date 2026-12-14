use std::sync::Arc;

use datafusion::logical_expr::TableSource;
use repark_bridge_datafusion::{Functions, Naming, Outcome, Tables, bridge_then};
use repark_core::TempViewSession;

use super::fixture::{bound, bridged, expect, fixture};
use crate::router::shadow::bridge::{SQL_TEMPORARY_VIEW, Sources};

const NOT_GIVEN: &str = "Scan of a relation the caller did not give";

struct OnePartMore<'a>(&'a Sources<'a>);

impl Tables for OnePartMore<'_> {
    fn source(&self, catalog: Option<&str>, name: &[String]) -> Option<Arc<dyn TableSource>> {
        let longer: Vec<String> = std::iter::once("x".to_string())
            .chain(name.iter().cloned())
            .collect();
        self.0.source(catalog, &longer)
    }
}

fn names(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|part| (*part).to_string()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_metadata_tables_scan_bridges_and_a_name_of_five_parts_is_not_given() {
    let fx = fixture().await;
    for (sql, rows) in [
        ("SELECT operation FROM ice.ns.`t`.snapshots", vec!["append"]),
        (
            "SELECT is_current_ancestor FROM ice.ns.`t`.history",
            vec!["true"],
        ),
        (
            "SELECT h.is_current_ancestor, s.operation FROM ice.ns.`t`.history h JOIN ice.ns.`t`.snapshots s ON h.snapshot_id = s.snapshot_id",
            vec!["true|append"],
        ),
    ] {
        let seen = bridged(&fx, sql, Naming::Hash).await;
        assert_eq!(seen.outcome, Outcome::Bridged, "{sql}");
        assert_eq!(seen.rows, expect(&rows), "{sql}");
    }
    let sql = "SELECT operation FROM ice.ns.`t`.snapshots";
    let (world, statement) = bound(&fx, sql).await;
    let temp_views: &dyn TempViewSession = &fx.session;
    let sources = Sources {
        scans: &world.scans,
        session: &world.session,
        temp_views: Some(temp_views),
    };
    assert!(
        sources
            .source(Some("ice"), &names(&["ns", "t", "snapshots"]))
            .is_some()
    );
    for name in [
        names(&["x", "ns", "t", "snapshots"]),
        names(&["ns", "t", "snapshots", "x"]),
        names(&["ns", "t", "snapshots", "snapshots"]),
    ] {
        assert!(sources.source(Some("ice"), &name).is_none(), "{name:?}");
    }
    let state = fx.session.context().state();
    let functions = Functions::of(&state);
    let outcome = bridge_then(
        &statement,
        &state,
        &functions,
        &OnePartMore(&sources),
        Naming::Hash,
        |report| report.outcome,
    );
    assert_eq!(outcome, Outcome::NotBridged(NOT_GIVEN.to_string()));
}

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
