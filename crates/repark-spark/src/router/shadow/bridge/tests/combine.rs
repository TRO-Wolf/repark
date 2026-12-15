use std::path::Path;
use std::sync::Arc;

use repark_bridge_datafusion::{NAMINGS, Naming};
use repark_core::{ReparkSession, SqlDialect};

use super::fixture::{Fixture, bridged, expect, fixture, refused, rows, summary};
use super::nested::{arrow_marked, recorded};
use crate::dialect::engine_shadow::{SHADOW_DIR_KEY, SHADOW_KEY};
use crate::{SparkDialect, SparkExtension};

struct Site {
    sql: &'static str,
    outcome: &'static str,
    spark: &'static [&'static str],
}

const SITES: [Site; 36] = [
    Site {
        sql: "SELECT named_struct('a', 1, 'b', 2) AS s UNION ALL SELECT CAST(NULL AS STRUCT<b: INT, a: INT>) AS s",
        outcome: "drift retyped/analyze/spark_nullability",
        spark: &["NULL", "{a: 1, b: 2}"],
    },
    Site {
        sql: "SELECT named_struct('a', k) AS s FROM l UNION ALL SELECT named_struct('a', 1) AS s",
        outcome: "drift retyped/analyze/translation widened/analyze/translation",
        spark: &[
            "{a: 1}",
            "{a: 1}",
            "{a: 2}",
            "{a: 2}",
            "{a: 3}",
            "{a: NULL}",
        ],
    },
    Site {
        sql: "SELECT named_struct('a', 1) AS s UNION SELECT named_struct('a', k) AS s FROM l",
        outcome: "drift retyped/analyze/spark_nullability widened/analyze/translation widened/analyze/translation",
        spark: &["{a: 1}", "{a: 2}", "{a: 3}", "{a: NULL}"],
    },
    Site {
        sql: "SELECT named_struct('a', k) AS s FROM l INTERSECT SELECT named_struct('a', 2) AS s",
        outcome: "drift retyped/analyze/translation retyped/optimize/optimize_projections",
        spark: &["{a: 2}"],
    },
    Site {
        sql: "SELECT named_struct('a', 2) AS s INTERSECT SELECT named_struct('a', k) AS s FROM l",
        outcome: "drift retyped/analyze/spark_integer_overflow widened/analyze/translation retyped/analyze/spark_integer_overflow",
        spark: &["{a: 2}"],
    },
    Site {
        sql: "SELECT named_struct('a', k) AS s FROM l EXCEPT SELECT named_struct('a', 2) AS s",
        outcome: "drift retyped/analyze/translation retyped/optimize/optimize_projections",
        spark: &["{a: 1}", "{a: 3}", "{a: NULL}"],
    },
    Site {
        sql: "SELECT named_struct('a', 2) AS s EXCEPT ALL SELECT named_struct('a', k) AS s FROM l",
        outcome: "drift retyped/analyze/spark_integer_overflow retyped/analyze/translation widened/analyze/translation retyped/analyze/translation",
        spark: &[],
    },
    Site {
        sql: "SELECT array(1, 2) AS a UNION ALL SELECT array(k) AS a FROM l",
        outcome: "drift retyped/analyze/translation",
        spark: &["[1, 2]", "[1]", "[2]", "[2]", "[3]", "[NULL]"],
    },
    Site {
        sql: "SELECT map('a', 1) AS m UNION ALL SELECT map('b', k) AS m FROM l",
        outcome: "drift retyped/analyze/spark_nullability widened/analyze/translation",
        spark: &[
            "{a: 1}",
            "{b: 1}",
            "{b: 2}",
            "{b: 2}",
            "{b: 3}",
            "{b: NULL}",
        ],
    },
    Site {
        sql: "SELECT array(named_struct('x', 1)) AS a UNION ALL SELECT array(named_struct('x', k)) AS a FROM l",
        outcome: "drift retyped/analyze/translation",
        spark: &[
            "[{x: 1}]",
            "[{x: 1}]",
            "[{x: 2}]",
            "[{x: 2}]",
            "[{x: 3}]",
            "[{x: NULL}]",
        ],
    },
    Site {
        sql: "SELECT CASE WHEN k > 1 THEN named_struct('a', 1) ELSE named_struct('a', k) END AS s FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["{a: 1}", "{a: 1}", "{a: 1}", "{a: 1}", "{a: NULL}"],
    },
    Site {
        sql: "SELECT CASE WHEN k > 1 THEN array(k) ELSE array(1) END AS a FROM l",
        outcome: "bridged",
        spark: &["[1]", "[1]", "[2]", "[2]", "[3]"],
    },
    Site {
        sql: "SELECT CASE WHEN k > 1 THEN map('a', 1) ELSE map('a', k) END AS m FROM l",
        outcome: "bridged",
        spark: &["{a: 1}", "{a: 1}", "{a: 1}", "{a: 1}", "{a: NULL}"],
    },
    Site {
        sql: "SELECT coalesce(named_struct('a', k), named_struct('a', 1)) AS s FROM l",
        outcome: "bridged",
        spark: &["{a: 1}", "{a: 2}", "{a: 2}", "{a: 3}", "{a: NULL}"],
    },
    Site {
        sql: "SELECT coalesce(CASE WHEN k > 1 THEN named_struct('a', 1) END, named_struct('a', k)) AS s FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["{a: 1}", "{a: 1}", "{a: 1}", "{a: 1}", "{a: NULL}"],
    },
    Site {
        sql: "SELECT if(k > 1, array(1), array(k)) AS a FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["[1]", "[1]", "[1]", "[1]", "[NULL]"],
    },
    Site {
        sql: "SELECT named_struct('a', k) = named_struct('a', 1) AS e FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["false", "false", "false", "false", "true"],
    },
    Site {
        sql: "SELECT named_struct('a', k) <=> named_struct('a', 1) AS e FROM l",
        outcome: "bridged",
        spark: &["false", "false", "false", "false", "true"],
    },
    Site {
        sql: "SELECT named_struct('a', k) IN (named_struct('a', 1), named_struct('a', 2)) AS e FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["false", "false", "true", "true", "true"],
    },
    Site {
        sql: "SELECT array(k) = array(1) AS e FROM l",
        outcome: "bridged",
        spark: &["false", "false", "false", "false", "true"],
    },
    Site {
        sql: "SELECT array(named_struct('x', k)) <=> array(named_struct('x', 1)) AS e FROM l",
        outcome: "bridged",
        spark: &["false", "false", "false", "false", "true"],
    },
    Site {
        sql: "SELECT k FROM l WHERE array(k, 2) IN (array(2, 2), array(3, 2))",
        outcome: "bridged",
        spark: &["2", "2", "3"],
    },
    Site {
        sql: "SELECT l.k FROM l JOIN r ON named_struct('a', l.k, 'b', 1) = named_struct('a', r.k, 'b', r.k)",
        outcome: "bridged",
        spark: &[],
    },
    Site {
        sql: "SELECT concat(array(1), array(k)) AS a FROM l",
        outcome: "bridged",
        spark: &["[1, 1]", "[1, 2]", "[1, 2]", "[1, 3]", "[1, NULL]"],
    },
    Site {
        sql: "SELECT array_union(array(1), array(k)) AS a FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["[1, 2]", "[1, 2]", "[1, 3]", "[1, NULL]", "[1]"],
    },
    Site {
        sql: "SELECT greatest(array(1), array(k)) AS a FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["[1]", "[1]", "[2]", "[2]", "[3]"],
    },
    Site {
        sql: "SELECT least(array(1), array(k)) AS a FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["[1]", "[1]", "[1]", "[1]", "[NULL]"],
    },
    Site {
        sql: "SELECT least(named_struct('a', 1), named_struct('a', k)) AS s FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["{a: 1}", "{a: 1}", "{a: 1}", "{a: 1}", "{a: NULL}"],
    },
    Site {
        sql: "SELECT array_intersect(array(1, 2), array(k)) AS a FROM l",
        outcome: "drift retyped/analyze/translation",
        spark: &["[1]", "[2]", "[2]", "[]", "[]"],
    },
    Site {
        sql: "SELECT array_except(array(1, 2), array(k)) AS a FROM l",
        outcome: "drift retyped/analyze/translation",
        spark: &["[1, 2]", "[1, 2]", "[1]", "[1]", "[2]"],
    },
    Site {
        sql: "SELECT greatest(named_struct('a', 1), named_struct('a', k)) AS s FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["{a: 1}", "{a: 1}", "{a: 2}", "{a: 2}", "{a: 3}"],
    },
    Site {
        sql: "SELECT if(k > 1, named_struct('a', 1), named_struct('a', k)) AS s FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["{a: 1}", "{a: 1}", "{a: 1}", "{a: 1}", "{a: NULL}"],
    },
    Site {
        sql: "SELECT array_union(array(named_struct('x', 1)), array(named_struct('x', k))) AS a FROM l",
        outcome: "drift retyped/analyze/translation",
        spark: &[
            "[{x: 1}, {x: 2}]",
            "[{x: 1}, {x: 2}]",
            "[{x: 1}, {x: 3}]",
            "[{x: 1}, {x: NULL}]",
            "[{x: 1}]",
        ],
    },
    Site {
        sql: "SELECT concat(array(array(1)), array(array(k))) AS a FROM l",
        outcome: "bridged",
        spark: &[
            "[[1], [1]]",
            "[[1], [2]]",
            "[[1], [2]]",
            "[[1], [3]]",
            "[[1], [NULL]]",
        ],
    },
    Site {
        sql: "SELECT named_struct('a', k) < named_struct('a', 2) AS e FROM l",
        outcome: "drift widened/analyze/translation",
        spark: &["false", "false", "false", "true", "true"],
    },
    Site {
        sql: "SELECT array(named_struct('x', k)) IN (array(named_struct('x', 1)), array(named_struct('x', 2))) AS e FROM l",
        outcome: "bridged",
        spark: &["false", "false", "true", "true", "true"],
    },
];

const TODAY_DEPARTS: [(&str, &[&str]); 2] = [
    (
        "SELECT least(array(1), array(k)) AS a FROM l",
        &["[1]", "[1]", "[1]", "[1]", "[1]"],
    ),
    (
        "SELECT least(named_struct('a', 1), named_struct('a', k)) AS s FROM l",
        &["{a: 1}", "{a: 1}", "{a: 1}", "{a: 1}", "{a: 1}"],
    ),
];

async fn today(fx: &Fixture, sql: &str) -> Vec<String> {
    let frame = fx
        .session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let batches = frame
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    rows(&batches)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn values_whose_nested_flags_differ_combine_and_run_with_todays_rows() {
    let fx = fixture().await;
    let mut found = Vec::new();
    for site in &SITES {
        let todays = today(&fx, site.sql).await;
        for naming in NAMINGS {
            let seen = bridged(&fx, site.sql, naming).await;
            let outcome = summary(&seen.outcome);
            if outcome != site.outcome {
                found.push(format!("{naming:?} {}: outcome {outcome}", site.sql));
            }
            let answered = TODAY_DEPARTS
                .iter()
                .find(|(sql, _)| *sql == site.sql)
                .map_or(site.spark, |(_, rows)| *rows);
            if seen.plan.is_none() {
                found.push(format!("{naming:?} {}: not planned", site.sql));
            } else if seen.rows != todays || seen.rows != expect(answered) {
                found.push(format!(
                    "{naming:?} {}: rows {:?} today {todays:?}",
                    site.sql, seen.rows
                ));
            }
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

const SWAPPED: &str =
    "SELECT named_struct('a', 1, 'b', 2) AS s UNION ALL SELECT named_struct('b', 3, 'a', 4) AS s";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_union_of_structs_whose_field_names_differ_keeps_mains_refusal_and_never_runs() {
    let fx = fixture().await;
    let seen = refused(&fx, SWAPPED).await;
    assert!(
        seen.outcome.starts_with(
            "bridge error Error during planning: [INCOMPATIBLE_COLUMN_TYPE] UNION can only be performed on tables with compatible column types."
        ),
        "{}",
        seen.outcome
    );
    assert!(seen.answer.is_none(), "{}", seen.outcome);
}

const MAINS_TOP_LEVEL: [(&str, bool); 2] = [
    (
        "SELECT CASE WHEN k > 1 THEN named_struct('a', 1) ELSE named_struct('a', k) END AS s FROM l",
        true,
    ),
    (
        "SELECT named_struct('a', 1) AS s UNION ALL SELECT named_struct('a', k) AS s FROM l",
        true,
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn constructors_combined_at_a_case_or_a_union_keep_mains_top_level_flag() {
    let fx = fixture().await;
    for (sql, nullable) in MAINS_TOP_LEVEL {
        for naming in NAMINGS {
            let seen = bridged(&fx, sql, naming).await;
            let plan = seen.plan.unwrap_or_else(|| panic!("{sql}: not planned"));
            assert_eq!(
                plan.schema().field(0).is_nullable(),
                nullable,
                "{naming:?} {sql}"
            );
        }
    }
}

const OUTSIDE: [&str; 3] = [
    "SELECT arrays_zip(array(coalesce(k, 0)), array(k)) AS z FROM l",
    "SELECT map_from_arrays(array(coalesce(k, 0)), array(k)) AS m FROM l",
    "SELECT arrays_overlap(array(coalesce(k, 0)), array(k)) AS e FROM l",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_outside_the_combined_table_keeps_its_arguments_uncast() {
    let fx = fixture().await;
    for sql in OUTSIDE {
        let seen = bridged(&fx, sql, Naming::Hash).await;
        assert_eq!(summary(&seen.outcome), "bridged", "{sql}");
        let plan = seen.plan.unwrap_or_else(|| panic!("{sql}: not planned"));
        let shown = plan.display_indent().to_string();
        assert!(!shown.contains("CAST("), "{sql}\n{shown}");
    }
}

const UNCHANGED: [(&str, &str); 3] = [
    (
        "SELECT m[NULL] AS x FROM (SELECT map('a', 1) AS m)",
        "B\tbridge error a panic in the bridge\t",
    ),
    (
        "SELECT m[CAST(NULL AS STRING)] AS x FROM (SELECT map('a', 1) AS m)",
        "B\tbridge error a panic in the bridge\t",
    ),
    (
        "SELECT CASE WHEN k > 1 THEN named_struct('a', 1) ELSE named_struct('a', k) END AS s FROM VALUES (1), (2), (NULL) AS t(k)",
        "B\tdrift ",
    ),
];

fn session(shadow: &str, dir: &Path) -> ReparkSession {
    ReparkSession::builder()
        .with_extension(Arc::new(SparkExtension))
        .with_sql_dialect(Arc::new(SparkDialect) as Arc<dyn SqlDialect>)
        .config(SHADOW_KEY, shadow)
        .config(SHADOW_DIR_KEY, dir.to_str().expect("utf-8 dir"))
        .build()
        .expect("session")
}

async fn answer(session: &ReparkSession, sql: &str) -> String {
    let frame = match session.sql_from_user(sql, sql).await {
        Ok(frame) => frame,
        Err(error) => return format!("error {error}"),
    };
    let schema: Vec<String> = frame
        .schema()
        .fields()
        .iter()
        .map(|field| arrow_marked(field.data_type(), field.is_nullable()))
        .collect();
    match frame.collect().await {
        Ok(batches) => format!("{schema:?} {:?}", rows(&batches)),
        Err(error) => format!("{schema:?} error {error}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn todays_answer_to_a_null_map_key_and_a_combined_case_is_unchanged_by_the_shadow() {
    for (sql, record) in UNCHANGED {
        let quiet = tempfile::TempDir::new().expect("dir");
        let dir = tempfile::TempDir::new().expect("dir");
        let off = session("off", quiet.path());
        let on = session("bind", dir.path());
        for round in 0..2 {
            assert_eq!(
                answer(&on, sql).await,
                answer(&off, sql).await,
                "round {round}: {sql}"
            );
        }
        let text = recorded(dir.path());
        assert!(text.contains(record), "{sql}: {text}");
        assert!(recorded(quiet.path()).is_empty(), "{sql}");
    }
}
