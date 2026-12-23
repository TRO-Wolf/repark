use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

use datafusion::prelude::{SessionConfig, SessionContext};
use repark_core::{CatalogRegistry, StatementOrigin};
use tokio::runtime::Runtime;

use crate::dialect::engine_shadow::{ShadowMode, ShadowSetting};
use crate::router::execute_on_old_route;
use crate::router::shadow::bind::{Seen, shadow};
use crate::router::shadow::{Said, execute_said, record};
use crate::write_options::StatementWriteOptions;

const SMALL_STACK: usize = 2 << 20;

const OLD_ROUTE_STACK: usize = 64 << 20;

const DEEPER: &str = "not bridged a plan deeper than 512";

struct Recorded {
    outcome: String,
    bridge: Option<String>,
}

fn union(inputs: usize) -> String {
    let chain = vec!["SELECT CAST(5.0 AS DOUBLE) AS x"; inputs].join(" UNION ALL ");
    format!("SELECT count(x) AS p FROM ({chain})")
}

fn sum(terms: usize) -> String {
    format!("SELECT {} AS s", vec!["1"; terms].join(" + "))
}

fn context(dir: &Path) -> SessionContext {
    let setting = ShadowSetting {
        mode: ShadowMode::Bind,
        dir: Some(dir.to_path_buf()),
    };
    SessionContext::new_with_config(SessionConfig::new().with_option_extension(setting))
}

fn user(text: &str) -> Said<'_> {
    Said {
        origin: StatementOrigin::User,
        original: Some(text),
    }
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
}

fn recorded(records: &str) -> Recorded {
    let field = |tag: &str, at: usize| {
        records
            .lines()
            .find(|line| line.starts_with(tag))
            .and_then(|line| line.split('\t').nth(at))
            .map(str::to_string)
    };
    Recorded {
        outcome: field("S\t", 4).expect("a statement line"),
        bridge: field("B\t", 1),
    }
}

async fn said(text: &str) -> Recorded {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = context(dir.path());
    let catalogs = CatalogRegistry::new();
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    let answered = execute_said(
        &ctx,
        &catalogs,
        text,
        &read_only,
        &options,
        None,
        user(text),
    )
    .await
    .is_ok();
    let records =
        std::fs::read_to_string(dir.path().join(record::file_name())).expect("the record");
    let found = recorded(&records);
    assert!(answered, "the old route answers {}", found.outcome);
    found
}

fn on_a_small_thread(text: String) -> Recorded {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(move || runtime().block_on(said(&text)))
        .expect("a thread")
        .join()
        .expect("the thread lives")
}

fn shadowed_on_a_small_thread(text: &str) -> Recorded {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = context(dir.path());
    let catalogs = CatalogRegistry::new();
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    let block = std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(OLD_ROUTE_STACK)
            .spawn_scoped(scope, || {
                let result = runtime().block_on(execute_on_old_route(
                    &ctx, &catalogs, text, &read_only, &options, None,
                ));
                assert!(result.is_ok(), "the old route answers {text}");
                let seen = Seen {
                    ctx: &ctx,
                    catalogs: &catalogs,
                    temp_views: None,
                    said: user(text),
                    sql: text,
                    result: &result,
                    old: Duration::ZERO,
                    rows: false,
                };
                std::thread::scope(|inner| {
                    std::thread::Builder::new()
                        .stack_size(SMALL_STACK)
                        .spawn_scoped(inner, || runtime().block_on(shadow(&seen)))
                        .expect("a thread")
                        .join()
                        .expect("the shadow's thread lives")
                })
            })
            .expect("a thread")
            .join()
            .expect("the old route's thread lives")
    });
    recorded(&block)
}

#[test]
fn a_thousand_input_union_binds_on_a_small_thread_and_is_recorded_as_deeper_than_the_bound() {
    let recorded = on_a_small_thread(union(1_000));
    assert_eq!(recorded.outcome, "bound");
    assert_eq!(recorded.bridge.as_deref(), Some(DEEPER));
}

#[test]
fn a_four_hundred_input_union_is_recorded_as_a_short_one_is() {
    let short = on_a_small_thread(union(3));
    let long = on_a_small_thread(union(400));
    assert_eq!(long.outcome, "bound");
    assert!(short.bridge.is_some(), "{:?}", short.outcome);
    assert_eq!(long.bridge, short.bridge);
}

#[test]
fn a_deep_sum_is_recorded_on_a_small_thread() {
    let bound = shadowed_on_a_small_thread(&sum(600));
    assert_eq!(bound.outcome, "bound");
    assert_eq!(bound.bridge.as_deref(), Some(DEEPER));
    let deepest = shadowed_on_a_small_thread(&sum(2_000));
    assert!(deepest.bridge.is_none(), "{:?}", deepest.bridge);
    assert!(
        deepest.outcome.starts_with("refused"),
        "{}",
        deepest.outcome
    );
}
