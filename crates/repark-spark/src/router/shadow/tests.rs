use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::config::ExtensionOptions;
use datafusion::error::Result as DfResult;
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
use repark_core::{CatalogRegistry, ReparkSession, SqlDialect, StatementOrigin};

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::logical_expr::LogicalPlanBuilder;
use repark_connector_api::{
    Answer, Capability, Context, Reference, Relation, TimeTravel, relation_request,
};

use super::adapter::{Held, Scans, table};
use super::{Said, execute_in_session, execute_said, record, types};
use crate::dialect::engine_shadow::{
    SHADOW_DIR_ENV, SHADOW_DIR_KEY, SHADOW_ENV, SHADOW_KEY, ShadowMode, ShadowSetting, option_of,
    shadow_of,
};
use crate::write_options::StatementWriteOptions;
use crate::{SparkDialect, SparkExtension};

const STATEMENTS: [&str; 6] = [
    "SELECT 1 AS a, 'x' AS b",
    "SELECT a + 1 AS b FROM VALUES (1), (2) AS t(a) ORDER BY b",
    "SELECT a, count(*) AS n FROM VALUES (1), (1), (2) AS t(a) GROUP BY a ORDER BY a",
    "SELECT * FROM no_such_table",
    "SELECT 1 +",
    "SELECT CAST('x' AS INT) AS a",
];

fn session(mode: ShadowMode, dir: Option<&Path>) -> (SessionContext, CatalogRegistry) {
    let setting = ShadowSetting {
        mode,
        dir: dir.map(Path::to_path_buf),
    };
    let config = SessionConfig::new().with_option_extension(setting);
    (
        SessionContext::new_with_config(config),
        CatalogRegistry::new(),
    )
}

fn bind_dir(ctx: &SessionContext) -> Option<std::path::PathBuf> {
    shadow_of(ctx).map(|(dir, _)| dir)
}

fn user(text: &str) -> Said<'_> {
    Said {
        origin: StatementOrigin::User,
        original: Some(text),
    }
}

async fn shown(result: DfResult<DataFrame>) -> Result<String, String> {
    let frame = result.map_err(|error| error.to_string())?;
    let schema = format!("{:?}", frame.schema().fields());
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    let rows = pretty_format_batches(&batches).map_err(|error| error.to_string())?;
    Ok(format!("{schema}\n{rows}"))
}

async fn through_seam(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    text: &str,
) -> Result<String, String> {
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    shown(execute_said(ctx, catalogs, text, &read_only, &options, None, user(text)).await).await
}

async fn on_old_route(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    text: &str,
) -> Result<String, String> {
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    shown(super::super::execute_on_old_route(ctx, catalogs, text, &read_only, &options, None).await)
        .await
}

fn blocks(dir: &Path) -> Vec<Vec<Vec<String>>> {
    parsed(&std::fs::read_to_string(dir.join(record::file_name())).expect("the record file"))
}

fn parsed(text: &str) -> Vec<Vec<Vec<String>>> {
    let mut found = Vec::new();
    let mut block = Vec::new();
    for line in text.lines() {
        if line == "." {
            found.push(std::mem::take(&mut block));
        } else {
            block.push(line.split('\t').map(str::to_string).collect());
        }
    }
    assert!(
        block.is_empty(),
        "a block without its terminator: {block:?}"
    );
    found
}

#[tokio::test]
async fn the_shadow_changes_no_answer_and_no_error() {
    let dir = tempfile::tempdir().expect("dir");
    let rows_dir = tempfile::tempdir().expect("dir");
    let (on, on_catalogs) = session(ShadowMode::Bind, Some(dir.path()));
    let (rows, rows_catalogs) = session(ShadowMode::Rows, Some(rows_dir.path()));
    let (off, off_catalogs) = session(ShadowMode::Off, None);
    for text in STATEMENTS {
        let reference = on_old_route(&off, &off_catalogs, text).await;
        assert_eq!(
            through_seam(&on, &on_catalogs, text).await,
            reference,
            "bind: {text}"
        );
        assert_eq!(
            through_seam(&rows, &rows_catalogs, text).await,
            reference,
            "rows: {text}"
        );
        assert_eq!(
            through_seam(&off, &off_catalogs, text).await,
            reference,
            "off: {text}"
        );
    }
    assert_eq!(blocks(dir.path()).len(), STATEMENTS.len());
    let compared = blocks(rows_dir.path());
    assert_eq!(compared.len(), STATEMENTS.len());
    assert!(
        blocks(dir.path())
            .iter()
            .flatten()
            .all(|line| line[0] != "C"),
        "bind compares no row"
    );
    let lines: Vec<&Vec<String>> = compared
        .iter()
        .flatten()
        .filter(|line| line[0] == "C")
        .collect();
    assert_eq!(lines.len(), 3, "{compared:?}");
    assert!(
        lines.iter().all(|line| line[1] == "rows equal"),
        "{lines:?}"
    );
}

#[tokio::test]
async fn the_setting_off_reads_nothing_but_the_setting() {
    let dir = tempfile::tempdir().expect("dir");
    let held = dir.path().join("never");
    let (off, off_catalogs) = session(ShadowMode::Off, Some(&held));
    assert_eq!(bind_dir(&off), None);
    for text in STATEMENTS {
        let _ = through_seam(&off, &off_catalogs, text).await;
    }
    assert!(!held.exists(), "the setting is off and the shadow wrote");
    let (no_dir, no_dir_catalogs) = session(ShadowMode::Bind, None);
    assert_eq!(bind_dir(&no_dir), None);
    let _ = through_seam(&no_dir, &no_dir_catalogs, STATEMENTS[0]).await;
    assert_eq!(bind_dir(&SessionContext::new()), None);
}

#[tokio::test]
async fn a_plumbing_statement_is_never_bound() {
    let dir = tempfile::tempdir().expect("dir");
    let (ctx, catalogs) = session(ShadowMode::Bind, Some(dir.path()));
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    execute_in_session(&ctx, &catalogs, STATEMENTS[0], &read_only, &options, None)
        .await
        .expect("plumbing select");
    let found = blocks(dir.path());
    assert_eq!(found.len(), 1);
    let head = &found[0][0];
    assert_eq!(
        &head[2..7],
        ["plumbing", "-", "not yet plumbing", "plumbing", "-"]
    );
    assert_eq!(
        found[0].len(),
        1,
        "a plumbing block lists no column and no relation"
    );
}

#[tokio::test]
async fn every_record_block_holds_every_field() {
    let dir = tempfile::tempdir().expect("dir");
    let (ctx, catalogs) = session(ShadowMode::Bind, Some(dir.path()));
    for text in STATEMENTS {
        let _ = through_seam(&ctx, &catalogs, text).await;
    }
    let found = blocks(dir.path());
    assert_eq!(found.len(), STATEMENTS.len());
    for block in &found {
        let head = &block[0];
        assert_eq!(head.len(), 10, "{head:?}");
        assert_eq!(head[0], "S");
        assert!(head.iter().all(|field| !field.is_empty()), "{head:?}");
        assert!(["user", "plumbing"].contains(&head[2].as_str()));
        assert!(
            head[4] == "bound"
                || head[4].starts_with("refused ")
                || head[4].starts_with("not yet "),
            "{head:?}"
        );
        assert!(["ok", "error"].contains(&head[9].as_str()));
        for line in &block[1..] {
            match line[0].as_str() {
                "O" => assert_eq!(line.len(), 7, "{line:?}"),
                "R" | "X" | "B" => assert_eq!(line.len(), 3, "{line:?}"),
                "D" => assert_eq!(line.len(), 10, "{line:?}"),
                other => panic!("an unknown line {other}: {line:?}"),
            }
        }
    }
    let first = &found[0];
    assert_eq!(&first[0][3..6], ["Query", "bound", "-"]);
    assert_eq!(first[0][9], "ok");
    assert_eq!(first.len(), 4, "{first:?}");
    assert_eq!(first[3][..2], ["B", "bridged"]);
    assert_eq!(&first[1][1..2], ["a"]);
    assert_eq!(&first[1][4..6], ["int", "0"]);
    assert_eq!(first[2], ["O", "b", "string", "0", "string", "0", "b"]);
    let missing = &found[3];
    assert_eq!(missing[0][4], "refused TABLE_OR_VIEW_NOT_FOUND");
    assert_eq!(missing[1], ["R", "no_such_table", "missing"]);
    let unparsed = &found[4];
    assert_eq!(
        &unparsed[0][4..7],
        ["refused PARSE_SYNTAX_ERROR", "parse", "-"]
    );
}

#[tokio::test]
async fn a_user_statement_reads_its_temporary_view_through_the_session() {
    let dir = tempfile::tempdir().expect("dir");
    let session = spark_session(HashMap::from([
        (SHADOW_KEY.to_string(), "bind".to_string()),
        (SHADOW_DIR_KEY.to_string(), dir.path().display().to_string()),
    ]));
    let create = "CREATE OR REPLACE TEMPORARY VIEW shadow_v AS SELECT 1 AS a";
    session.sql_from_user(create, create).await.expect("view");
    let over = "CREATE OR REPLACE TEMPORARY VIEW shadow_w AS SELECT a FROM shadow_v";
    session
        .sql_from_user(over, over)
        .await
        .expect("view over a view");
    for read in ["SELECT a FROM shadow_v", "SELECT a FROM shadow_w"] {
        session.sql_from_user(read, read).await.expect("read");
    }
    session
        .sql("SELECT a FROM shadow_v")
        .await
        .expect("plumbing read");
    let found = blocks(dir.path());
    let reads: Vec<&Vec<Vec<String>>> = found
        .iter()
        .filter(|block| block[0][3] == "Query")
        .collect();
    assert_eq!(reads.len(), 2, "{found:?}");
    for (read, name) in reads.iter().zip(["shadow_v", "shadow_w"]) {
        assert_eq!(&read[0][2..6], ["user", "Query", "bound", "-"], "{read:?}");
        assert!(
            read.iter()
                .any(|line| line[..2] == ["R", name] && line[2].starts_with("temporary")),
            "{read:?}"
        );
    }
    assert!(found.iter().any(|block| block[0][2] == "plumbing"));
}

#[test]
fn the_rows_mode_is_served_by_name() {
    let mut setting = ShadowSetting::default();
    setting.set("mode", "rows").expect("rows");
    assert_eq!(setting.mode, ShadowMode::Rows);
    setting.set("mode", " ROWS ").expect("rows in any case");
    assert_eq!(setting.mode, ShadowMode::Rows);
    setting.set("mode", "bind").expect("bind");
    assert_eq!(setting.mode, ShadowMode::Bind);
    assert!(setting.set("mode", "sometimes").is_err());
    assert_eq!(
        option_of(SHADOW_KEY).as_deref(),
        Some("repark_engine_shadow.mode")
    );
    assert_eq!(
        option_of(SHADOW_DIR_KEY).as_deref(),
        Some("repark_engine_shadow.dir")
    );
    assert_eq!(option_of("spark.sql.ansi.enabled"), None);
}

const OFF: [&str; 4] = ["off", "OFF", "Off", " oFF "];
const BIND: [&str; 3] = ["bind", "BIND", "Bind"];
const SAID: [&str; 2] = ["SELECT 1 AS a, 'x' AS b", "SELECT 2 AS c"];
const CHILD: &str = "REPARK_ENGINE_SHADOW_TEST_CHILD";
const MODE_TEST: &str = "router::shadow::tests::off_and_bind_in_any_case_reach_the_shadow_from_the_setting_and_the_environment";

fn spark_session(conf: HashMap<String, String>) -> ReparkSession {
    ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect) as Arc<dyn SqlDialect>)
        .with_extension(Arc::new(SparkExtension))
        .configs(conf)
        .build()
        .expect("session")
}

async fn say(session: &ReparkSession) {
    for text in SAID {
        session
            .sql_from_user(text, text)
            .await
            .expect("a user statement");
    }
}

fn every_block(dir: &Path) -> Vec<Vec<Vec<String>>> {
    let Ok(files) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    files
        .flat_map(|file| {
            parsed(&std::fs::read_to_string(file.expect("a file").path()).expect("a record"))
        })
        .collect()
}

fn holds_what_was_said(dir: &Path, form: &str, how: &str) {
    if OFF.contains(&form) {
        assert!(
            !dir.exists(),
            "{how} {form:?} is off and the shadow wrote {:?}",
            every_block(dir)
        );
        return;
    }
    let found = every_block(dir);
    assert_eq!(found.len(), SAID.len(), "{how} {form:?}: {found:?}");
    for block in &found {
        assert_eq!(
            &block[0][2..5],
            ["user", "Query", "bound"],
            "{how} {form:?}"
        );
    }
}

fn set_at_runtime(session: &ReparkSession, form: &str) {
    let option = option_of(SHADOW_KEY).expect("the shadow key");
    let state = session.context().state_ref();
    let mut state = state.write();
    state
        .config_mut()
        .options_mut()
        .set(&option, form)
        .expect("the mode");
}

#[tokio::test]
async fn off_and_bind_in_any_case_reach_the_shadow_from_the_setting_and_the_environment() {
    if std::env::var_os(CHILD).is_some() {
        say(&spark_session(HashMap::new())).await;
        return;
    }
    let root = tempfile::tempdir().expect("dir");
    for (index, form) in OFF.iter().chain(BIND.iter()).enumerate() {
        let on = BIND.contains(form);
        let dir = root.path().join(format!("conf-{index}"));
        let session = spark_session(HashMap::from([
            (SHADOW_KEY.to_string(), (*form).to_string()),
            (SHADOW_DIR_KEY.to_string(), dir.display().to_string()),
        ]));
        assert_eq!(bind_dir(session.context()).is_some(), on, "{form:?}");
        say(&session).await;
        holds_what_was_said(&dir, form, "the session setting");

        let dir = root.path().join(format!("set-{index}"));
        let session = spark_session(HashMap::from([
            (
                SHADOW_KEY.to_string(),
                if on { "off" } else { "bind" }.to_string(),
            ),
            (SHADOW_DIR_KEY.to_string(), dir.display().to_string()),
        ]));
        set_at_runtime(&session, form);
        assert_eq!(bind_dir(session.context()).is_some(), on, "{form:?}");
        say(&session).await;
        holds_what_was_said(&dir, form, "the setting changed in the session to");

        let dir = root.path().join(format!("env-{index}"));
        let ran = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args([MODE_TEST, "--exact", "--test-threads=1"])
            .env(CHILD, "1")
            .env(SHADOW_ENV, form)
            .env(SHADOW_DIR_ENV, &dir)
            .output()
            .expect("the test in its own process");
        assert!(
            ran.status.success(),
            "{form:?}: {}{}",
            String::from_utf8_lossy(&ran.stdout),
            String::from_utf8_lossy(&ran.stderr)
        );
        holds_what_was_said(&dir, form, "the environment default");
    }
}

fn provider(columns: &[(&str, DataType)]) -> Arc<dyn TableProvider> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
        .collect();
    Arc::new(MemTable::try_new(Arc::new(Schema::new(fields)), vec![vec![]]).expect("table"))
}

fn scans_of(reads: Vec<(TableReference, Arc<dyn TableProvider>)>) -> Scans {
    let ctx = SessionContext::new();
    let mut plan: Option<LogicalPlanBuilder> = None;
    for (name, read) in reads {
        let scan = LogicalPlanBuilder::scan(name, provider_as_source(read), None).expect("scan");
        plan = Some(match plan {
            None => scan,
            Some(left) => left.cross_join(scan.build().expect("right")).expect("join"),
        });
    }
    let plan = plan.expect("a read").build().expect("plan");
    let frame = DataFrame::new(ctx.state(), plan);
    Scans::of(("datafusion".to_string(), "public".to_string()), &Ok(frame))
}

fn parts(name: &str) -> Vec<String> {
    name.split('.').map(str::to_string).collect()
}

fn names(schema: &SchemaRef) -> Vec<String> {
    schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

#[test]
fn a_metadata_table_name_is_described_from_the_old_routes_dollar_scan() {
    let snapshots = provider(&[("snapshot_id", DataType::Int64), ("_file", DataType::Utf8)]);
    let scans = scans_of(vec![(
        TableReference::full("ice", "sales", "t$snapshots"),
        snapshots,
    )]);
    let held = scans
        .find(&parts("ice.sales.t.snapshots"))
        .expect("the metadata table is the old route's t$snapshots scan");
    assert!(!held.data);
    assert_eq!(names(&held.schema), ["snapshot_id", "_file"]);
    let request = relation_request(
        &Context::spark(&["ice"]),
        &Reference {
            parts: parts("ice.sales.t.snapshots"),
            travel: None,
        },
    )
    .expect("request");
    let Ok(Answer::Found(found)) = table(&request, &held) else {
        panic!("the metadata table is described");
    };
    let Relation::Table(described) = *found else {
        panic!("a table");
    };
    assert_eq!(described.schema.fields().len(), 2);
    let hidden: Vec<(&str, bool)> = described
        .metadata
        .fields()
        .iter()
        .map(|field| (field.name(), field.nullable()))
        .collect();
    assert_eq!(
        hidden,
        [
            ("_file", false),
            ("_pos", false),
            ("_spec_id", true),
            ("_partition", true),
            ("_deleted", false),
        ]
    );
    assert_eq!(
        scans.find(&parts("ice.sales.t.history")).err().as_deref(),
        Some("a name of 4 parts")
    );
}

#[test]
fn a_position_deletes_table_is_described_with_no_hidden_columns() {
    let deletes = provider(&[("file_path", DataType::Utf8), ("pos", DataType::Int64)]);
    let scans = scans_of(vec![(
        TableReference::full("ice", "sales", "t$position_deletes"),
        deletes,
    )]);
    let name = parts("ice.sales.t.POSITION_DELETES");
    let held = scans.find(&name).expect("the position deletes scan");
    let request = relation_request(
        &Context::spark(&["ice"]),
        &Reference {
            parts: name,
            travel: None,
        },
    )
    .expect("request");
    let Ok(Answer::Found(found)) = table(&request, &held) else {
        panic!("the position deletes table is described");
    };
    let Relation::Table(described) = *found else {
        panic!("a table");
    };
    assert_eq!(described.schema.fields().len(), 2);
    assert!(described.metadata.fields().is_empty());
}

#[test]
fn a_branch_read_is_described_from_the_old_routes_pinned_scan() {
    let pinned = repark_core::time_travel::note_pin(provider(&[("id", DataType::Int64)]), 7, 11);
    let plain = provider(&[("name", DataType::Utf8)]);
    let scans = scans_of(vec![
        (
            TableReference::full("datafusion", "public", "__pin_a"),
            pinned,
        ),
        (TableReference::full("ice", "sales", "u"), plain),
    ]);
    for name in ["ice.sales.t.branch_audit", "ice.sales.t.tag_v1"] {
        let held = scans.find(&parts(name)).expect("the pinned read");
        assert!(held.data, "{name}");
        assert_eq!(names(&held.schema), ["id"], "{name}");
    }
    assert!(scans.find(&parts("ice.sales.u")).is_ok());
    let unpinned = scans_of(vec![(
        TableReference::full("datafusion", "public", "__pin_b"),
        provider(&[("id", DataType::Int64)]),
    )]);
    assert_eq!(
        unpinned
            .find(&parts("ice.sales.t.branch_audit"))
            .err()
            .as_deref(),
        Some("the old route's plan holds no pinned read of it")
    );
    let two = scans_of(vec![
        (
            TableReference::full("datafusion", "public", "__pin_c"),
            repark_core::time_travel::note_pin(provider(&[("id", DataType::Int64)]), 7, 11),
        ),
        (
            TableReference::full("datafusion", "public", "__pin_d"),
            repark_core::time_travel::note_pin(provider(&[("id", DataType::Utf8)]), 8, 12),
        ),
    ]);
    assert_eq!(
        two.find(&parts("ice.sales.t.branch_audit"))
            .err()
            .as_deref(),
        Some("the old route's plan holds pinned reads of more than one shape")
    );
}

#[test]
fn an_encoded_column_is_described_by_its_logical_type() {
    let element = Arc::new(Field::new("item", DataType::Int64, true));
    let run_ends = Arc::new(Field::new("run_ends", DataType::Int32, false));
    let values = Arc::new(Field::new(
        "values",
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        true,
    ));
    let fields = [
        Field::new("a", DataType::ListView(Arc::clone(&element)), true),
        Field::new("b", DataType::LargeListView(element), true),
        Field::new(
            "c",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new("d", DataType::RunEndEncoded(run_ends, values), true),
    ];
    let described = types::schema(fields.iter()).expect("every column is described");
    let shown: Vec<String> = described
        .fields()
        .iter()
        .map(|field| field.data_type().catalog_string())
        .collect();
    assert_eq!(
        shown,
        ["array<bigint>", "array<bigint>", "string", "timestamptz_ns"]
    );
}

#[test]
fn an_internal_error_block_holds_its_message_and_the_text() {
    let head = record::Head {
        origin: StatementOrigin::User,
        kind: "Query",
        outcome: "refused INTERNAL_ERROR".to_string(),
        stop: "analyze",
        depth: Some(1),
        old: std::time::Duration::ZERO,
        answered: true,
        examine: Some((
            "the message\twith a tab".to_string(),
            "SELECT\n1".to_string(),
        )),
        bridge: None,
    };
    let block = record::block(&head, &[], &[], std::time::Duration::ZERO);
    let lines: Vec<&str> = block.lines().collect();
    assert_eq!(lines.len(), 3, "{block}");
    assert_eq!(lines[1], "X\tthe message\\twith a tab\tSELECT\\n1");
    assert_eq!(lines[2], ".");
}

#[test]
fn a_time_travel_read_is_described_from_its_pinned_scan_with_the_travel_it_asked_for() {
    let first = repark_core::time_travel::note_pin(provider(&[("id", DataType::Int64)]), 7, 11);
    let second = repark_core::time_travel::note_pin(provider(&[("id", DataType::Utf8)]), 7, 12);
    let scans = scans_of(vec![
        (
            TableReference::full("datafusion", "public", "__pin_e"),
            first,
        ),
        (
            TableReference::full("datafusion", "public", "__pin_f"),
            second,
        ),
    ]);
    let schema = scans.pinned(Some(12)).expect("the pin of snapshot 12");
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    assert!(scans.pinned(None).is_err());
    let travel = TimeTravel::Version("12".to_string());
    let request = relation_request(
        &Context::spark(&["ice"]),
        &Reference {
            parts: parts("ice.sales.t"),
            travel: Some(travel.clone()),
        },
    )
    .expect("request");
    let held = Held { schema, data: true };
    let Ok(Answer::Found(found)) = table(&request, &held) else {
        panic!("the travelled read is described");
    };
    let Relation::Table(described) = *found else {
        panic!("a table");
    };
    assert!(described.version.answers(&travel));
    assert!(
        !described
            .version
            .answers(&TimeTravel::Version("11".to_string()))
    );
    assert!(described.supports(Capability::TimeTravel));
}
