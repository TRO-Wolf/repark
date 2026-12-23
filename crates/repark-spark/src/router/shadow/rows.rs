use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::array::RecordBatch;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlan, Volatility};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream, execute_stream};
use datafusion::prelude::DataFrame;
use futures::StreamExt;
use tokio::runtime::Runtime;

use super::record::Compared;

mod cells;

#[cfg(test)]
mod tests;

pub(super) const CAP: usize = 250_000;
pub(super) const LIMIT: Duration = Duration::from_mins(2);
pub(super) const QUERY: &str = "Query";
pub(super) const EQUAL: &str = "rows equal";
pub(super) const DIFFER: &str = "rows differ";
pub(super) const NOT_COMPARED: &str = "rows not compared";
pub(super) const A_PANIC: &str = "a panic in the comparison";
const SENSITIVE: &str = "order-sensitive";
const CHANGING: [&str; 16] = [
    "rand(",
    "randn(",
    "random(",
    "uuid(",
    "shuffle(",
    "current_timestamp",
    "current_date",
    "current_time",
    "localtimestamp",
    "now(",
    "curdate(",
    "unix_timestamp()",
    "monotonically_increasing_id",
    "spark_partition_id",
    "input_file_name",
    "tablesample",
];
const ORDER_SENSITIVE: [&str; 16] = [
    "first(",
    "last(",
    "first_value(",
    "last_value(",
    "any_value(",
    "collect_list(",
    "collect_set(",
    "array_agg(",
    "max_by(",
    "min_by(",
    "string_agg(",
    "listagg(",
    "row_number(",
    "nth_value(",
    "lag(",
    "lead(",
];
pub(super) const DETERMINISTIC: [&str; 8] = [
    "__repark_cast_timestamp_ns__",
    "__repark_cast_timestamp_ntz__",
    "__repark_cast_timestamptz_ns__",
    "__repark_scalar_nullable__",
    "__repark_timestamp_to_date__",
    "__repark_timestamp_to_string__",
    "__repark_try_zone_seam__",
    "__repark_zone_seam__",
];

pub(super) struct Against<'a> {
    pub(super) old: &'a DataFrame,
    pub(super) text: &'a str,
}

pub(super) enum Kept {
    Rows(Vec<RecordBatch>),
    Dropped,
}

enum Fault {
    Timeout,
    Panic,
    Error(String),
}

pub(super) fn again<'a>(kind: &str, result: &'a Result<DataFrame>) -> Option<&'a DataFrame> {
    let Ok(frame) = result else {
        return None;
    };
    (kind == QUERY && !writes(frame.logical_plan())).then_some(frame)
}

pub(super) fn writes(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let visited = plan.apply_with_subqueries(|node| {
        if matches!(
            node,
            LogicalPlan::Dml(_)
                | LogicalPlan::Ddl(_)
                | LogicalPlan::Copy(_)
                | LogicalPlan::Statement(_)
                | LogicalPlan::Extension(_)
        ) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found || visited.is_err()
}

pub(super) fn not(reason: impl Into<String>) -> Compared {
    Compared {
        outcome: NOT_COMPARED,
        reason: reason.into(),
        types: None,
        old_rows: None,
        new_rows: None,
        spent: Duration::ZERO,
    }
}

fn found(outcome: &'static str, reason: impl Into<String>, old: usize, new: usize) -> Compared {
    Compared {
        outcome,
        reason: reason.into(),
        types: None,
        old_rows: Some(old),
        new_rows: Some(new),
        spent: Duration::ZERO,
    }
}

pub(super) async fn keep_plan(
    plan: Arc<dyn ExecutionPlan>,
    task: Arc<TaskContext>,
) -> Result<Kept> {
    keep(execute_stream(plan, task)?).await
}

async fn keep(mut stream: SendableRecordBatchStream) -> Result<Kept> {
    let mut kept = Vec::new();
    let mut rows = 0usize;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        rows = rows.saturating_add(batch.num_rows());
        if rows > CAP {
            break;
        }
        if batch.num_rows() != 0 {
            kept.push(batch);
        }
    }
    Ok(if rows <= CAP {
        Kept::Rows(kept)
    } else {
        Kept::Dropped
    })
}

pub(super) fn compare(
    runtime: &Runtime,
    plan: &LogicalPlan,
    new: Kept,
    against: &Against<'_>,
) -> Compared {
    let started = Instant::now();
    let mut judged = match unsure(against, plan) {
        Some(reason) => not(reason),
        None if matches!(new, Kept::Dropped) => not("too many rows"),
        None => measured(new, collect_old(runtime, against.old), against, plan),
    };
    judged.types = Some(same_types(against.old, plan));
    judged.spent = started.elapsed();
    judged
}

fn measured(
    new: Kept,
    old: std::result::Result<Kept, Fault>,
    against: &Against<'_>,
    plan: &LogicalPlan,
) -> Compared {
    let Kept::Rows(new) = new else {
        return not("too many rows");
    };
    let old = match old {
        Ok(Kept::Rows(old)) => old,
        Ok(Kept::Dropped) => return not("too many rows"),
        Err(Fault::Timeout) => return not("old route timeout"),
        Err(Fault::Panic) => return not("old route panic"),
        Err(Fault::Error(said)) => {
            let mut judged = not(format!("old route errors{}", condition_of(&said)));
            judged.outcome = DIFFER;
            judged.new_rows = Some(new.iter().map(RecordBatch::num_rows).sum());
            return judged;
        }
    };
    let (Ok(old), Ok(new)) = (cells::cells(&old), cells::cells(&new)) else {
        return not("a value the comparison cannot read");
    };
    let widths = (
        against.old.schema().fields().len(),
        plan.schema().fields().len(),
    );
    let mut judged = judge_rows(old, new, widths, ordered(against.old.logical_plan()));
    if judged.outcome == DIFFER
        && order_sensitive(against.text)
        && (judged.reason.starts_with("value") || judged.reason == "order only")
    {
        judged.reason = format!("{SENSITIVE} {}", judged.reason);
    }
    judged
}

pub(super) fn order_sensitive(text: &str) -> bool {
    let lowered = text.to_ascii_lowercase();
    ORDER_SENSITIVE.iter().any(|word| lowered.contains(word))
}

pub(super) fn condition_of(said: &str) -> String {
    let Some(open) = said.find('[') else {
        return String::new();
    };
    let Some(close) = said[open..].find(']') else {
        return String::new();
    };
    let inside = &said[open + 1..open + close];
    if !inside.is_empty()
        && inside
            .chars()
            .all(|one| one.is_ascii_uppercase() || one == '_' || one == '.')
    {
        format!(" [{inside}]")
    } else {
        String::new()
    }
}

fn collect_old(runtime: &Runtime, old: &DataFrame) -> std::result::Result<Kept, Fault> {
    let frame = old.clone();
    let got = catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(async move {
            tokio::time::timeout(
                LIMIT,
                async move { keep(frame.execute_stream().await?).await },
            )
            .await
        })
    }));
    match got {
        Ok(Ok(Ok(kept))) => Ok(kept),
        Ok(Ok(Err(error))) => Err(Fault::Error(first_line(&error))),
        Ok(Err(_)) => Err(Fault::Timeout),
        Err(_) => Err(Fault::Panic),
    }
}

fn first_line(error: &DataFusionError) -> String {
    error
        .find_root()
        .strip_backtrace()
        .lines()
        .next()
        .unwrap_or_default()
        .to_string()
}

pub(super) fn same_types(old: &DataFrame, plan: &LogicalPlan) -> bool {
    let old = old.schema().fields();
    let new = plan.schema().fields();
    old.len() == new.len()
        && old
            .iter()
            .zip(new.iter())
            .all(|(left, right)| left.data_type() == right.data_type())
}

pub(super) fn unsure(against: &Against<'_>, plan: &LogicalPlan) -> Option<String> {
    changing_text(against.text).or_else(|| {
        [against.old.logical_plan(), plan]
            .into_iter()
            .find_map(walk)
    })
}

pub(super) fn changing_text(text: &str) -> Option<String> {
    let lowered = text.to_ascii_lowercase();
    CHANGING
        .iter()
        .find(|word| lowered.contains(*word))
        .map(|word| format!("text {}", word.trim_end_matches(['(', ')'])))
}

pub(super) fn walk(plan: &LogicalPlan) -> Option<String> {
    let mut found = None;
    let _ = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Limit(limit) = node
            && !ordered(&limit.input)
        {
            found = Some("limit without order".to_string());
            return Ok(TreeNodeRecursion::Stop);
        }
        for expr in node.expressions() {
            let _ = expr.apply(|inner| {
                if let Some(reason) = changing(inner) {
                    found = Some(reason);
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            });
            if found.is_some() {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

pub(super) fn changing(expr: &Expr) -> Option<String> {
    let (name, volatility) = match expr {
        Expr::ScalarFunction(call) => (call.func.name(), call.func.signature().volatility),
        Expr::AggregateFunction(call) => (call.func.name(), call.func.signature().volatility),
        _ => return None,
    };
    let kind = match volatility {
        Volatility::Immutable => return None,
        Volatility::Stable => "stable",
        Volatility::Volatile => "volatile",
    };
    if DETERMINISTIC.contains(&name) {
        return None;
    }
    Some(if name.starts_with("__repark_") {
        format!("function {kind} {name}")
    } else {
        format!("function {kind} another")
    })
}

pub(super) fn ordered(plan: &LogicalPlan) -> bool {
    let mut at = plan;
    loop {
        at = match at {
            LogicalPlan::Sort(_) => return true,
            LogicalPlan::Projection(inner) => &inner.input,
            LogicalPlan::SubqueryAlias(inner) => &inner.input,
            LogicalPlan::Limit(inner) => &inner.input,
            _ => return false,
        };
    }
}

fn judge_rows(
    mut old: Vec<cells::Row>,
    mut new: Vec<cells::Row>,
    widths: (usize, usize),
    ordered: bool,
) -> Compared {
    let (old_rows, new_rows) = (old.len(), new.len());
    if widths.0 != widths.1 {
        return found(DIFFER, "column count", old_rows, new_rows);
    }
    if old_rows != new_rows {
        let reason = if new.is_empty() {
            "row count new has none"
        } else if old.is_empty() {
            "row count old has none"
        } else if new_rows < old_rows {
            "row count new fewer"
        } else {
            "row count new more"
        };
        return found(DIFFER, reason, old_rows, new_rows);
    }
    let in_order = ordered
        .then(|| cells::first_difference(&old, &new))
        .flatten();
    old.sort_by(|left, right| cells::listed(left, right));
    new.sort_by(|left, right| cells::listed(left, right));
    let sorted = cells::first_difference(&old, &new);
    match (in_order, sorted) {
        (Some((_, reason)), Some(_)) | (None, Some((_, reason))) => {
            found(DIFFER, format!("value {reason}"), old_rows, new_rows)
        }
        (Some(_), None) => found(DIFFER, "order only", old_rows, new_rows),
        (None, None) => found(EQUAL, "-", old_rows, new_rows),
    }
}
