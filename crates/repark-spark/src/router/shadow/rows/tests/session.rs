use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use repark_core::{ReparkSession, SqlDialect};
use repark_functions::ansi::SparkAnsiConfig;
use repark_functions::session_names::{SessionDefaults, session_defaults_from_options};

use super::super::super::bind::SHADOW_THREAD;
use super::super::super::physical;
use super::super::super::settings::tests::set_zone;
use super::Against;
use crate::dialect::engine_shadow::{SHADOW_DIR_KEY, SHADOW_KEY};
use crate::{SparkDialect, SparkExtension};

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

fn set_ansi(session: &ReparkSession, enabled: bool) {
    let state = session.context().state_ref();
    let mut state = state.write();
    state
        .config_mut()
        .options_mut()
        .extensions
        .get_mut::<SparkAnsiConfig>()
        .expect("the session's ansi carrier")
        .enabled = enabled;
}

async fn today(session: &ReparkSession, text: &str) -> String {
    match session.sql_from_user(text, text).await {
        Ok(frame) => match frame.collect().await {
            Ok(batches) => format!("{batches:?}"),
            Err(error) => format!("collect error {error}"),
        },
        Err(error) => format!("error {error}"),
    }
}

fn last(dir: &Path) -> Vec<String> {
    let mut block = Vec::new();
    for file in std::fs::read_dir(dir).expect("records") {
        let text = std::fs::read_to_string(file.expect("a file").path()).expect("a record");
        for found in text.split("\n.\n") {
            if found.starts_with("S\t") || found.contains("\nS\t") {
                block = found.lines().map(str::to_string).collect();
            }
        }
    }
    block
}

fn compared(block: &[String]) -> String {
    block
        .iter()
        .filter(|line| line.starts_with("C\t") || line.starts_with("E\t"))
        .map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            if fields[0] == "C" {
                fields[1..3].join(" ")
            } else {
                line.clone()
            }
        })
        .collect::<Vec<String>>()
        .join(" | ")
}

async fn shadowed(session: &ReparkSession, dir: &Path, text: &str) -> (String, String) {
    let answer = today(session, text).await;
    (answer, compared(&last(dir)))
}

#[tokio::test]
async fn the_nanosecond_cast_reads_the_session_zone_in_new_york_and_in_kolkata() {
    let dir = tempfile::tempdir().expect("dir");
    let session = session("rows", dir.path());
    for zone in ["America/New_York", "Asia/Kolkata"] {
        set_zone(&session, zone);
        for text in [
            "SELECT CAST('2026-01-02 03:04:05.123456789' AS timestamptz_ns) AS v",
            "SELECT CAST(a AS timestamptz_ns) AS v FROM VALUES ('2026-01-02 03:04:05.5') AS t(a)",
        ] {
            let (answer, found) = shadowed(&session, dir.path(), text).await;
            assert_eq!(found, "rows equal -", "{zone} {text} {answer}");
        }
    }
}

#[tokio::test]
async fn a_cast_answers_null_at_ansi_off_and_is_refused_at_ansi_on_in_both_runs() {
    let dir = tempfile::tempdir().expect("dir");
    let session = session("rows", dir.path());
    let text = "SELECT CAST(a AS INT) AS v FROM VALUES ('abc') AS t(a)";
    set_ansi(&session, false);
    let (answer, found) = shadowed(&session, dir.path(), text).await;
    assert!(!answer.contains("error"), "{answer}");
    assert_eq!(found, "rows equal -", "{answer}");
    set_ansi(&session, true);
    let (answer, found) = shadowed(&session, dir.path(), text).await;
    assert!(answer.contains("[CAST_INVALID_INPUT]"), "{answer}");
    assert!(
        found.starts_with("rows not compared new plan run error | E\t")
            && found.contains("[CAST_INVALID_INPUT]"),
        "{found}"
    );
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Defaults {
    signature: Signature,
}

impl ScalarUDFImpl for Defaults {
    fn name(&self) -> &'static str {
        "rows_session_defaults"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (catalog, namespace) = session_defaults_from_options(&args.config_options)
            .unwrap_or_else(|| ("none".to_string(), "none".to_string()));
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(format!(
            "{catalog}.{namespace}"
        )))))
    }
}

#[tokio::test]
async fn a_function_reading_the_session_defaults_reads_the_sessions_catalog_and_namespace() {
    let dir = tempfile::tempdir().expect("dir");
    let session = session("off", dir.path());
    {
        let state = session.context().state_ref();
        let mut state = state.write();
        state
            .config_mut()
            .options_mut()
            .extensions
            .insert(SessionDefaults {
                catalog: "spark_catalog".to_string(),
                namespace: "rows_ns".to_string(),
            });
    }
    let text = "SELECT 'spark_catalog.rows_ns' AS d";
    let old = session.sql_from_user(text, text).await.expect("today");
    let udf = ScalarUDF::new_from_impl(Defaults {
        signature: Signature::nullary(Volatility::Immutable),
    });
    let plan = LogicalPlanBuilder::empty(true)
        .project(vec![udf.call(vec![]).alias("d")])
        .expect("project")
        .build()
        .expect("plan");
    let live = session.context().state_ref().read().clone();
    let against = Against { old: &old, text };
    let said = std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name(SHADOW_THREAD.to_string())
            .spawn_scoped(scope, || physical::compared(&plan, &live, &against))
            .expect("a thread")
            .join()
            .expect("compared")
    });
    assert!(said.starts_with("C\trows equal\t-\t"), "{said}");
    let answer: Vec<RecordBatch> = old.collect().await.expect("today rows");
    let column = answer[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .map(|held| held.value(0).to_string());
    assert_eq!(column.as_deref(), Some("spark_catalog.rows_ns"));
}

#[tokio::test]
async fn a_now_the_plan_holds_takes_the_statement_start_time_and_runs() {
    let dir = tempfile::tempdir().expect("dir");
    let session = session("rows", dir.path());
    for (text, reason) in [
        (
            "SELECT current_timestamp() AS c",
            "rows not compared text current_timestamp",
        ),
        (
            "SELECT id, now() AS c FROM VALUES (1) AS t(id)",
            "rows not compared text now",
        ),
    ] {
        let (answer, found) = shadowed(&session, dir.path(), text).await;
        assert!(!answer.contains("error"), "{answer}");
        assert_eq!(found, reason, "{text}");
        assert!(!found.contains("simplified now()"), "{found}");
    }
}
