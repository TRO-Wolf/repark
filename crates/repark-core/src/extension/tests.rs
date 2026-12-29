//! Hook ORDER pins for [`SessionExtension`] during `ReparkSessionBuilder::build`.

use std::sync::{Arc, Mutex};

use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::{SessionConfig, SessionContext};

use super::{SessionBuildConf, SessionExtension};
use crate::ReparkSession;
use crate::session_time_zone::SESSION_TIME_ZONE_KEY;

/// Records hook invocation order and leaves an observable mark in each hook position:
/// `configure` amends the `SessionConfig` (batch size 1234) so its output reaching the live
/// context proves the hook ran BEFORE context assembly; `register` asserts it sees that amended
/// config on the context, proving it ran AFTER context creation.
struct RecordingExtension {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl SessionExtension for RecordingExtension {
    fn configure(
        &self,
        session: SessionBuildConf<'_>,
        config: SessionConfig,
    ) -> datafusion::error::Result<SessionConfig> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push("configure");
        assert_eq!(
            session.conf.get("test.marker").map(String::as_str),
            Some("on"),
            "configure must receive the builder's FULL config map (v1 parity: the inline \
             cardinality install parsed the same map)"
        );
        // H-1a split B: the hook also receives the zone `build()` already RESOLVED, so a door
        // never re-parses `spark.sql.session.timeZone`. The builder below sets Asia/Tokyo.
        assert_eq!(
            session.session_time_zone.id(),
            "Asia/Tokyo",
            "configure must receive the RESOLVED session timezone, not the raw conf string"
        );
        assert_eq!(
            session.conf.get(SESSION_TIME_ZONE_KEY).map(String::as_str),
            Some("  Asia/Tokyo "),
            "the raw map is still handed through verbatim — the resolved value is an ADDITION"
        );
        Ok(config.with_batch_size(1234))
    }

    fn configure_analyzer_rules(
        &self,
        rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
    ) -> datafusion::error::Result<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push("configure_analyzer_rules");
        Ok(rules)
    }

    fn register(&self, ctx: &SessionContext) -> datafusion::error::Result<()> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push("register");
        assert_eq!(
            ctx.copied_config().options().execution.batch_size,
            1234,
            "register must run on a context assembled FROM the configure-amended SessionConfig \
             (configure before RuntimeEnv/context assembly, register after context creation)"
        );
        Ok(())
    }
}

/// PIN — hook ORDER during `build()`: `configure` first (pre-assembly), `register` second
/// (post-context), each exactly once, and the configure-amended config is live on the built
/// session. Risk covered: a re-home reordering the hooks or dropping the configure output on
/// the floor.
#[tokio::test]
async fn build_runs_configure_then_register_at_the_v1_inline_positions() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let session = ReparkSession::builder()
        .config("test.marker", "on")
        // Padded on purpose: the hook must see the value the ENGINE resolved (trimmed and
        // validated), while the raw map keeps the string the caller actually wrote.
        .config(SESSION_TIME_ZONE_KEY, "  Asia/Tokyo ")
        .with_extension(Arc::new(RecordingExtension {
            events: events.clone(),
        }))
        .build()
        .expect("build with a recording extension");
    assert_eq!(
        *events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec!["configure", "configure_analyzer_rules", "register"],
        "exactly one configure then exactly one register"
    );
    assert_eq!(
        session
            .context()
            .copied_config()
            .options()
            .execution
            .batch_size,
        1234,
        "the configure-amended SessionConfig must be the one the live context was built from"
    );
    assert_eq!(
        session.session_time_zone().id(),
        "Asia/Tokyo",
        "the session carries the same ONE resolution the hook was handed"
    );
}

/// PIN — the no-extension build stays the pure-DataFusion baseline: both hooks default to
/// no-ops and a trivial `sql()` works.
#[tokio::test]
async fn default_hooks_are_noops_and_build_succeeds_without_extension() {
    let session = ReparkSession::new().expect("no-extension build");
    let installed: Vec<String> = session
        .context()
        .state()
        .analyzer()
        .rules
        .iter()
        .map(|rule| rule.name().to_string())
        .collect();
    let mut expected: Vec<String> = datafusion::optimizer::Analyzer::new()
        .rules
        .iter()
        .map(|rule| rule.name().to_string())
        .collect();
    let coercion = expected
        .iter()
        .position(|name| name == "type_coercion")
        .expect("type_coercion in the default analyzer");
    expected.insert(coercion, "repark_scalar_subquery_nullability".to_string());
    let coercion = coercion + 1;
    expected.insert(coercion + 1, "struct_setop_names".to_string());
    expected.insert(coercion + 2, "setop_all_multiset".to_string());
    expected.push("distinct_window_guard".to_string());
    expected.push("sliding_frame_rescan".to_string());
    expected.push("repark_float_decimal_store".to_string());
    expected.push("repark_optimizer_seat_config".to_string());
    expected.push("repark_preserve_xor".to_string());
    expected.push("signed_zero_literals".to_string());
    expected.push("repark_cast_shield".to_string());
    expected.push("refilling_frame_rescan".to_string());
    expected.push("repark_scalar_subquery_nullability".to_string());
    assert_eq!(installed, expected);
    let frame = session
        .sql("SELECT 1 AS one")
        .await
        .expect("plain DataFusion sql on the default session");
    let batches = frame.collect().await.expect("collect");
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
}
