use std::path::Path;
use std::sync::Arc;

use repark_bridge_datafusion::{NAMINGS, Outcome, Statement};
use repark_core::{ReparkSession, SqlDialect};

use super::fixture::{bridged, expect, fixture};
use crate::dialect::engine_shadow::{SHADOW_DIR_KEY, SHADOW_KEY};
use crate::{SparkDialect, SparkExtension};

struct Shape {
    sql: &'static str,
    names: &'static [&'static str],
    spark: &'static [&'static str],
    later: Option<&'static str>,
}

const SHAPES: [Shape; 12] = [
    Shape {
        sql: "SELECT k + 1 AS k1, upper(v) AS v FROM l WHERE k > 1",
        names: &["k1", "v"],
        spark: &["3|B", "3|C", "4|NULL"],
        later: None,
    },
    Shape {
        sql: "SELECT l.k AS k, l.v AS lv, r.v AS rv FROM l JOIN r ON l.k = r.k",
        names: &["k", "lv", "rv"],
        spark: &["2|b|b", "2|c|b", "3|NULL|x"],
        later: None,
    },
    Shape {
        sql: "SELECT l.k AS k, l.v AS lv, r.v AS rv FROM l LEFT JOIN r ON l.k = r.k",
        names: &["k", "lv", "rv"],
        spark: &["1|a|NULL", "2|b|b", "2|c|b", "3|NULL|x", "NULL|e|NULL"],
        later: None,
    },
    Shape {
        sql: "SELECT a.id AS aid, b.id AS bid FROM ice.ns.t a JOIN ice.ns.t b ON a.id = b.id + 1",
        names: &["aid", "bid"],
        spark: &["2|1", "3|2", "4|3", "5|4", "6|5"],
        later: None,
    },
    Shape {
        sql: "SELECT k, count(*) AS n, max(v) AS mv FROM l GROUP BY k",
        names: &["k", "n", "mv"],
        spark: &["1|1|a", "2|2|c", "3|1|NULL", "NULL|1|e"],
        later: None,
    },
    Shape {
        sql: "SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM l",
        names: &["k", "v", "rn"],
        spark: &["1|a|1", "2|b|1", "2|c|2", "3|NULL|1", "NULL|e|1"],
        later: None,
    },
    Shape {
        sql: "SELECT k, v FROM l ORDER BY v DESC NULLS LAST LIMIT 3",
        names: &["k", "v"],
        spark: &["2|b", "2|c", "NULL|e"],
        later: None,
    },
    Shape {
        sql: "SELECT k, v FROM l UNION ALL SELECT k, v FROM r",
        names: &["k", "v"],
        spark: &[
            "1|a", "2|b", "2|b", "2|c", "3|x", "3|NULL", "4|y", "NULL|e", "NULL|e",
        ],
        later: None,
    },
    Shape {
        sql: "SELECT k, (SELECT max(r.v) FROM r WHERE r.k = l.k) AS m FROM l",
        names: &["k", "m"],
        spark: &["1|NULL", "2|b", "2|b", "3|x", "NULL|NULL"],
        later: Some("not bridged Subquery"),
    },
    Shape {
        sql: "SELECT k, v FROM l WHERE k IN (SELECT r.k FROM r WHERE r.v = l.v)",
        names: &["k", "v"],
        spark: &["2|b"],
        later: Some("not bridged Subquery"),
    },
    Shape {
        sql: "SELECT k, v FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
        names: &["k", "v"],
        spark: &["2|b", "2|c", "3|NULL"],
        later: Some("not bridged Subquery"),
    },
    Shape {
        sql: "SELECT id, st.x AS x FROM ice.ns.t",
        names: &["id", "x"],
        spark: &["1|1", "2|2", "3|NULL", "4|4", "5|5", "6|-1"],
        later: None,
    },
];

const REFUSED_TODAY: [Shape; 2] = [
    Shape {
        sql: "SELECT id FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.sx AS st WHERE st.x = t.st.x AND st.y > 20)",
        names: &["id"],
        spark: &["2", "5"],
        later: Some("not bridged Subquery"),
    },
    Shape {
        sql: "SELECT id FROM ice.ns.t WHERE NOT EXISTS (SELECT 1 FROM ice.ns.sx AS st WHERE st.x = t.st.x AND st.y > 20)",
        names: &["id"],
        spark: &["1", "3", "4", "6"],
        later: Some("not bridged Subquery"),
    },
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a0_shapes_bridge_to_sparks_answers_in_three_id_forms() {
    let fx = fixture().await;
    let mut answered = 0;
    let mut later = 0;
    for shape in &SHAPES {
        for naming in NAMINGS {
            let seen = bridged(&fx, shape.sql, naming).await;
            if let Some(kind) = shape.later {
                assert_eq!(seen.outcome.text(), kind, "{naming:?} {}", shape.sql);
                later += 1;
                continue;
            }
            assert_eq!(seen.outcome, Outcome::Bridged, "{naming:?} {}", shape.sql);
            assert_eq!(seen.rows, expect(shape.spark), "{naming:?} {}", shape.sql);
            assert_eq!(seen.names, shape.names, "{naming:?} {}", shape.sql);
            assert!(
                seen.foreign.is_empty(),
                "{naming:?} {}: {:?}",
                shape.sql,
                seen.foreign
            );
            answered += 1;
        }
    }
    assert_eq!((answered, later), (27, 9));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a0_nested_path_capture_shapes_are_refused_on_todays_route() {
    let today = session(None);
    for shape in &REFUSED_TODAY {
        let error = answer(&today, shape.sql).await.expect_err(shape.sql);
        assert!(
            error.contains("DML-NESTED-TARGET-PATH-CAPTURE-1"),
            "{}: {error}",
            shape.sql
        );
    }
}

pub(super) fn set_ids(statement: &Statement) -> Option<(Vec<u64>, Vec<u64>)> {
    let Statement::Query(query) = statement else {
        return None;
    };
    let mut pending = vec![&query.input];
    while let Some(plan) = pending.pop() {
        if plan.kind().name() == "SetOperation" {
            let fresh = plan
                .produced()
                .iter()
                .map(|column| column.id.get())
                .collect();
            let left = plan
                .inputs()
                .first()?
                .shows()
                .iter()
                .map(|shown| shown.id.get())
                .collect();
            return Some((fresh, left));
        }
        pending.extend(plan.inputs());
    }
    None
}

const QUIET: [&str; 6] = [
    "SELECT 1 AS a",
    "SELECT k, k FROM l",
    "SELECT CAST(' 7' AS BIGINT) AS b",
    "SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM l",
    "SELECT nope FROM l",
    "SELECT k FROM missing_table",
];

fn session(dir: Option<&Path>) -> ReparkSession {
    let mut builder = ReparkSession::builder()
        .with_extension(Arc::new(SparkExtension))
        .with_sql_dialect(Arc::new(SparkDialect) as Arc<dyn SqlDialect>);
    if let Some(dir) = dir {
        builder = builder
            .config(SHADOW_KEY, "bind")
            .config(SHADOW_DIR_KEY, dir.to_str().expect("utf-8 dir"));
    }
    builder.build().expect("session")
}

async fn answer(session: &ReparkSession, text: &str) -> Result<String, String> {
    let frame = session
        .sql_from_user(text, text)
        .await
        .map_err(|error| error.to_string())?;
    let schema = format!("{:?}", frame.schema().fields());
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    Ok(format!("{schema}\n{:?}", super::fixture::rows(&batches)))
}

pub(super) async fn changes_nothing(dir: &Path) {
    let on = session(Some(dir));
    let off = session(None);
    for session in [&on, &off] {
        session
            .sql_from_user(
                "CREATE TEMPORARY VIEW l AS SELECT * FROM VALUES (1, 'a'), (2, 'b') AS l(k, v)",
                "CREATE TEMPORARY VIEW l AS SELECT * FROM VALUES (1, 'a'), (2, 'b') AS l(k, v)",
            )
            .await
            .expect("view");
    }
    for text in QUIET {
        assert_eq!(answer(&on, text).await, answer(&off, text).await, "{text}");
    }
    let record = std::fs::read_dir(dir)
        .expect("dir")
        .filter_map(Result::ok)
        .map(|entry| std::fs::read_to_string(entry.path()).unwrap_or_default())
        .collect::<String>();
    let bridged: Vec<&str> = record
        .lines()
        .filter(|line| line.starts_with("B\t") || line.starts_with("D\t"))
        .map(|line| line.rsplit_once('\t').map_or(line, |(kept, _)| kept))
        .collect();
    assert_eq!(
        bridged,
        [
            "B\tbridged",
            "B\tdrift 1",
            "D\toptimize\tnarrowed\toptimize_projections\t#1\tb\tbigint\t1\tbigint",
            "B\tnot bridged SQL temporary view",
        ],
        "{record}"
    );
}
