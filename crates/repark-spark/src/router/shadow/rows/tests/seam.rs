use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use repark_core::{ReparkSession, SqlDialect};

use crate::dialect::engine_shadow::{SHADOW_DIR_KEY, SHADOW_KEY};
use crate::{SparkDialect, SparkExtension};

const SAID: [(&str, &str); 12] = [
    (
        "CreateView",
        "CREATE OR REPLACE TEMPORARY VIEW rows_v AS SELECT * FROM VALUES (1), (2) AS t(a)",
    ),
    ("Cache", "CACHE TABLE rows_v"),
    ("Query", "SELECT a FROM VALUES (2), (1) AS t(a) ORDER BY a"),
    ("Query", "SELECT a + 1 AS b FROM VALUES (1), (2) AS t(a)"),
    ("Uncache", "UNCACHE TABLE rows_v"),
    ("SetConfig", "SET spark.sql.ansi.enabled = true"),
    ("Show", "SHOW TABLES"),
    ("Describe", "DESCRIBE rows_v"),
    ("Explain", "EXPLAIN SELECT a FROM rows_v"),
    ("Reset", "RESET spark.sql.ansi.enabled"),
    ("Use", "USE default"),
    ("Drop", "DROP VIEW rows_v"),
];

fn session(mode: &str, dir: &Path) -> ReparkSession {
    ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect) as Arc<dyn SqlDialect>)
        .with_extension(Arc::new(SparkExtension))
        .configs(HashMap::from([
            (SHADOW_KEY.to_string(), mode.to_string()),
            (SHADOW_DIR_KEY.to_string(), dir.display().to_string()),
        ]))
        .build()
        .expect("session")
}

fn blocks(dir: &Path) -> Vec<Vec<Vec<String>>> {
    let mut found = Vec::new();
    for file in std::fs::read_dir(dir).expect("records") {
        let text = std::fs::read_to_string(file.expect("a file").path()).expect("a record");
        let mut block = Vec::new();
        for line in text.lines() {
            if line == "." {
                found.push(std::mem::take(&mut block));
            } else {
                block.push(line.split('\t').map(str::to_string).collect());
            }
        }
    }
    found
}

async fn answers(session: &ReparkSession) -> Vec<String> {
    let mut shown = Vec::new();
    for (_, text) in SAID {
        let answer = match session.sql_from_user(text, text).await {
            Ok(frame) => match frame.collect().await {
                Ok(batches) => format!(
                    "{:?} {}",
                    batches.first().map(RecordBatch::schema),
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>()
                ),
                Err(error) => format!("collect error {error}"),
            },
            Err(error) => format!("error {error}"),
        };
        shown.push(answer);
    }
    shown
}

#[tokio::test]
async fn only_a_select_the_old_route_answered_is_compared_and_no_answer_changes() {
    let off_dir = tempfile::tempdir().expect("dir");
    let rows_dir = tempfile::tempdir().expect("dir");
    let off = answers(&session("off", off_dir.path())).await;
    let rows = answers(&session("rows", rows_dir.path())).await;
    assert_eq!(rows, off);
    assert!(
        std::fs::read_dir(off_dir.path())
            .expect("dir")
            .next()
            .is_none()
    );
    let found = blocks(rows_dir.path());
    let user: Vec<&Vec<Vec<String>>> = found.iter().filter(|block| block[0][2] == "user").collect();
    assert_eq!(user.len(), SAID.len(), "{found:?}");
    let mut compared = Vec::new();
    for block in &user {
        let lines: Vec<&Vec<String>> = block.iter().filter(|line| line[0] == "C").collect();
        if block[0][3] != "Query" || block[0][9] != "ok" {
            assert!(lines.is_empty(), "{block:?}");
            continue;
        }
        assert!(lines.len() <= 1, "{block:?}");
        if let Some(line) = lines.first() {
            assert_eq!(line.len(), 7, "{line:?}");
            compared.push(line[1..4].join(" "));
        }
    }
    assert_eq!(
        compared,
        ["rows equal - types same", "rows equal - types differ"],
        "{found:?}"
    );
    for (kind, _) in SAID {
        assert!(
            user.iter().any(|block| block[0][3] == kind),
            "{kind}: {found:?}"
        );
    }
}
