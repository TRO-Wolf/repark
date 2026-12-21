use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::OnceLock;

use datafusion::error::DataFusionError;
use datafusion::execution::session_state::SessionState;
use datafusion::logical_expr::LogicalPlan;
use repark_bridge_datafusion::Outcome;
use tokio::runtime::Runtime;

use super::bind::SHADOW_THREAD;
use super::record::{self, Compared};
use super::rows::{self, A_PANIC, Against};

const WIDTH: usize = 300;
const WORKERS: usize = 4;
const STACK: usize = 128 * 1024 * 1024;

static RUNTIME: OnceLock<Option<Runtime>> = OnceLock::new();

pub(super) fn reaches(outcome: &Outcome) -> bool {
    match outcome {
        Outcome::Bridged => true,
        Outcome::Drift(found) => found
            .iter()
            .all(|one| one.class.name() == "narrowed" && one.stage.name() == "optimize"),
        Outcome::NotBridged(_) | Outcome::Error(_) => false,
    }
}

pub(super) fn marked(state: &SessionState) -> SessionState {
    let mut marked = state.clone();
    marked.mark_start_execution();
    marked
}

pub(super) fn compared(plan: &LogicalPlan, state: &SessionState, against: &Against<'_>) -> String {
    let (found, said) = catch_unwind(AssertUnwindSafe(|| steps(plan, &marked(state), against)))
        .unwrap_or_else(|payload| (rows::not(A_PANIC), Some(panicked(payload.as_ref()))));
    record::compared(&found, said.as_deref())
}

fn runtime() -> Option<&'static Runtime> {
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(WORKERS)
                .thread_name(SHADOW_THREAD)
                .thread_stack_size(STACK)
                .enable_all()
                .build()
                .ok()
        })
        .as_ref()
}

fn steps(
    plan: &LogicalPlan,
    state: &SessionState,
    against: &Against<'_>,
) -> (Compared, Option<String>) {
    if rows::writes(plan) || rows::writes(against.old.logical_plan()) {
        return (rows::not("not a read-only plan"), None);
    }
    if let Some(reason) = rows::unsure(against, plan) {
        return (rows::not(reason), None);
    }
    let Some(runtime) = runtime() else {
        return (rows::not("no runtime"), None);
    };
    let built = match runtime.block_on(async {
        let planner = state.query_planner();
        tokio::time::timeout(rows::LIMIT, planner.create_physical_plan(plan, state)).await
    }) {
        Ok(Ok(built)) => built,
        Ok(Err(error)) => return (rows::not("new plan build error"), Some(text(&error))),
        Err(_) => return (rows::not("new plan build timeout"), None),
    };
    let task = state.task_ctx();
    let ran = catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(async {
            tokio::time::timeout(rows::LIMIT, rows::keep_plan(built, task)).await
        })
    }));
    match ran {
        Ok(Ok(Ok(kept))) => {
            let compared = catch_unwind(AssertUnwindSafe(|| {
                rows::compare(runtime, plan, kept, against)
            }));
            match compared {
                Ok(compared) => (compared, None),
                Err(payload) => (rows::not(A_PANIC), Some(panicked(payload.as_ref()))),
            }
        }
        Ok(Ok(Err(error))) => (rows::not("new plan run error"), Some(text(&error))),
        Ok(Err(_)) => (rows::not("new plan timeout"), None),
        Err(payload) => (
            rows::not("new plan panic"),
            Some(panicked(payload.as_ref())),
        ),
    }
}

fn text(error: &DataFusionError) -> String {
    one_line(&error.find_root().strip_backtrace())
}

fn panicked(payload: &(dyn Any + Send)) -> String {
    let said = payload
        .downcast_ref::<&str>()
        .map(|said| (*said).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no text".to_string());
    one_line(&said)
}

fn one_line(text: &str) -> String {
    text.lines()
        .next()
        .unwrap_or_default()
        .chars()
        .take(WIDTH)
        .collect()
}
