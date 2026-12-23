use std::fmt::Write as _;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use datafusion::catalog::TableProvider;
use datafusion::datasource::provider_as_source;
use datafusion::execution::session_state::SessionState;
use datafusion::logical_expr::TableSource;
use datafusion::prelude::SessionContext;
use repark_bridge_datafusion::{
    Functions, Naming, Outcome, Report, Statement, Tables, bridge_then,
};
use repark_core::TempViewSession;

use super::adapter::{Scans, sql_view};
use super::physical;
use super::record::escape;
use super::rows::Against;

const SESSIONS: usize = 8;

pub(super) const SQL_TEMPORARY_VIEW: &str = "SQL temporary view";

#[cfg(test)]
mod tests;

static FUNCTIONS: Mutex<Vec<(String, Arc<Functions>)>> = Mutex::new(Vec::new());

pub(super) enum Session {
    SqlView { inlined: bool },
    Source(Arc<dyn TableSource>),
}

impl Session {
    pub(super) fn of(provider: Arc<dyn TableProvider>) -> Session {
        if sql_view(provider.as_ref()) {
            Session::SqlView { inlined: false }
        } else {
            Session::Source(provider_as_source(provider))
        }
    }
}

pub(super) struct Sources<'a> {
    pub(super) scans: &'a Scans,
    pub(super) session: &'a [(String, Session)],
    pub(super) temp_views: Option<&'a dyn TempViewSession>,
}

impl Sources<'_> {
    fn held(&self, catalog: Option<&str>, name: &[String]) -> Option<&Session> {
        let (None, [single]) = (catalog, name) else {
            return None;
        };
        self.session
            .iter()
            .find(|(known, _)| known.eq_ignore_ascii_case(single))
            .map(|(_, held)| held)
    }

    fn inlines_a_view(&self) -> bool {
        self.session
            .iter()
            .any(|(_, held)| matches!(held, Session::SqlView { inlined: true }))
    }
}

impl Tables for Sources<'_> {
    fn source(&self, catalog: Option<&str>, name: &[String]) -> Option<Arc<dyn TableSource>> {
        let parts: Vec<String> = if let Some(catalog) = catalog {
            std::iter::once(catalog.to_string())
                .chain(name.iter().cloned())
                .collect()
        } else {
            let [single] = name else {
                return None;
            };
            match self.held(catalog, name) {
                Some(Session::Source(source)) => return Some(Arc::clone(source)),
                Some(Session::SqlView { .. }) => return None,
                None => {}
            }
            self.temp_views?.resolve_temp_view_home_ref(single).ok()??
        };
        self.scans.source(&parts)
    }

    fn falls_back(&self, catalog: Option<&str>, name: &[String]) -> Option<String> {
        matches!(self.held(catalog, name), Some(Session::SqlView { .. }))
            .then(|| SQL_TEMPORARY_VIEW.to_string())
    }
}

fn functions(ctx: &SessionContext) -> Arc<Functions> {
    let id = ctx.session_id();
    let mut known = FUNCTIONS.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((_, found)) = known.iter().find(|(seen, _)| *seen == id) {
        return Arc::clone(found);
    }
    let made = Arc::new(Functions::of(&ctx.state_ref().read()));
    if known.len() >= SESSIONS {
        known.remove(0);
    }
    known.push((id, Arc::clone(&made)));
    made
}

pub(super) fn report<T: Send>(
    sources: &Sources<'_>,
    bound: &Statement,
    state: &SessionState,
    functions: &Functions,
    naming: Naming,
    then: impl Fn(Report) -> T + Sync,
) -> T {
    if sources.inlines_a_view() {
        return then(Report {
            outcome: Outcome::NotBridged(SQL_TEMPORARY_VIEW.to_string()),
            planned: None,
        });
    }
    bridge_then(bound, state, functions, sources, naming, then)
}

pub(super) fn run(
    ctx: &SessionContext,
    sources: &Sources<'_>,
    bound: &Statement,
    against: Option<&Against<'_>>,
) -> String {
    let started = Instant::now();
    let functions = functions(ctx);
    let live = ctx.state_ref();
    let Some(against) = against else {
        let state = live.read();
        return report(sources, bound, &state, &functions, Naming::Hash, |report| {
            lines(&report.outcome, started.elapsed().as_micros())
        });
    };
    let state = physical::marked(&live.read());
    report(sources, bound, &state, &functions, Naming::Hash, |report| {
        let mut out = lines(&report.outcome, started.elapsed().as_micros());
        if let Some(planned) = &report.planned
            && physical::reaches(&report.outcome)
        {
            out.push_str(&physical::compared(&planned.plan, &state, against));
        }
        out
    })
}

pub(super) fn lines(outcome: &Outcome, micros: u128) -> String {
    let mut out = format!("B\t{}\t{micros}\n", escape(&outcome.text()));
    if let Outcome::Drift(found) = outcome {
        for drift in found {
            let _ = writeln!(
                out,
                "D\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                drift.stage.name(),
                drift.class.name(),
                escape(drift.rule.as_deref().unwrap_or("-")),
                drift
                    .id
                    .map_or_else(|| "-".to_string(), |id| format!("#{id}")),
                escape(&drift.name),
                escape(&drift.expected.0),
                u8::from(drift.expected.1),
                escape(&drift.found.0),
                u8::from(drift.found.1),
            );
        }
    }
    out
}
