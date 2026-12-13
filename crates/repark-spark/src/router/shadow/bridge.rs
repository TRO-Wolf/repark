use std::fmt::Write as _;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use datafusion::logical_expr::TableSource;
use datafusion::prelude::SessionContext;
use repark_bridge_datafusion::{Functions, Outcome, Statement, Tables, bridge};
use repark_core::TempViewSession;

use super::adapter::Scans;
use super::record::escape;

const SESSIONS: usize = 8;

#[cfg(test)]
mod tests;

static FUNCTIONS: Mutex<Vec<(String, Arc<Functions>)>> = Mutex::new(Vec::new());

pub(super) struct Sources<'a> {
    pub(super) scans: &'a Scans,
    pub(super) temp_views: Option<&'a dyn TempViewSession>,
}

impl Tables for Sources<'_> {
    fn source(&self, catalog: Option<&str>, name: &[String]) -> Option<Arc<dyn TableSource>> {
        let parts: Vec<String> = match catalog {
            Some(catalog) => std::iter::once(catalog.to_string())
                .chain(name.iter().cloned())
                .collect(),
            None => {
                let [single] = name else {
                    return None;
                };
                self.temp_views?.resolve_temp_view_home_ref(single).ok()??
            }
        };
        self.scans.source(&parts)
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

pub(super) fn run(ctx: &SessionContext, sources: &Sources<'_>, bound: &Statement) -> String {
    let started = Instant::now();
    let functions = functions(ctx);
    let report = {
        let state = ctx.state_ref();
        let state = state.read();
        bridge(bound, &state, &functions, sources)
    };
    lines(&report.outcome, started.elapsed().as_micros())
}

pub(super) fn lines(outcome: &Outcome, micros: u128) -> String {
    let mut out = format!("B\t{}\t{micros}\n", escape(&outcome.text()));
    if let Outcome::Drift(found) = outcome {
        for drift in found {
            let _ = writeln!(
                out,
                "D\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                drift.stage.name(),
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
