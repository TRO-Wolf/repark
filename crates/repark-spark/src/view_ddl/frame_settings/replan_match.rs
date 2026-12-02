use std::any::Any;
use std::mem::{Discriminant, discriminant};
use std::sync::Arc;

use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::{MemTable, source_as_provider};
use datafusion::logical_expr::LogicalPlan;
use repark_core::time_travel::pin_of;
use repark_iceberg::catalog::session_tables::binding;

use super::held_iceberg::column_changes;
use crate::view_ddl::read::MAX_VIEW_EXPANSION_DEPTH;
use crate::view_ddl::temp_view::ReplanningTempView;

pub const COLUMNS: &str = "columns";
pub const RELATION: &str = "relation";
pub const RECREATED: &str = "recreated";
pub const SNAPSHOT: &str = "snapshot";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Matching {
    Ordered,
    Named,
    Merge,
}

#[derive(Default)]
struct Walked {
    shape: Vec<Discriminant<LogicalPlan>>,
    leaves: Vec<(TableReference, Arc<dyn TableProvider>)>,
}

#[must_use]
pub fn replan_difference(
    held: &LogicalPlan,
    fresh: &LogicalPlan,
    matching: Matching,
) -> Option<&'static str> {
    if !same_output(held.schema().inner(), fresh.schema().inner(), matching) {
        return Some(COLUMNS);
    }
    let (mut before, mut after) = (Walked::default(), Walked::default());
    walk(held, &mut before, 0);
    walk(fresh, &mut after, 0);
    if before.shape != after.shape || before.leaves.len() != after.leaves.len() {
        return Some(RELATION);
    }
    before
        .leaves
        .iter()
        .zip(&after.leaves)
        .find_map(|((was, held), (now, fresh))| {
            leaf_difference(held, fresh).filter(|_| !same_scan(was, held, now, fresh))
        })
}

#[must_use]
pub fn columns_written(
    held: &LogicalPlan,
    fresh: &LogicalPlan,
    cached: Option<&[&LogicalPlan]>,
) -> bool {
    let (mut before, mut after, mut relations) =
        (Walked::default(), Walked::default(), Walked::default());
    walk(held, &mut before, 0);
    walk(fresh, &mut after, 0);
    cached
        .unwrap_or_default()
        .iter()
        .for_each(|plan| walk(plan, &mut relations, 0));
    let mut changed = before
        .leaves
        .iter()
        .zip(&after.leaves)
        .filter_map(|((_, held), (_, fresh))| {
            let (was, now) = (binding(held)?, binding(fresh)?);
            let id = was.table().metadata().current_schema_id();
            (now.table().metadata().current_schema_id() != id).then_some(now)
        })
        .peekable();
    if cached.is_some() && changed.peek().is_none() {
        return true;
    }
    changed.any(|now| {
        let metadata = now.table().metadata();
        let cached_here = relations.leaves.iter().any(|(_, leaf)| {
            binding(leaf)
                .is_some_and(|it| it.catalog() == now.catalog() && it.ident() == now.ident())
        });
        metadata
            .current_snapshot()
            .and_then(|snapshot| snapshot.schema_id())
            == Some(metadata.current_schema_id())
            || (cached.is_some() && !cached_here)
    })
}

fn same_output(held: &Schema, fresh: &Schema, matching: Matching) -> bool {
    let same = |name: &str, field: &datafusion::arrow::datatypes::Field| {
        fresh.field_with_name(name).is_ok_and(|now| {
            now.data_type() == field.data_type() && now.is_nullable() == field.is_nullable()
        })
    };
    match matching {
        Matching::Ordered => {
            held.fields().len() == fresh.fields().len()
                && held.fields().iter().zip(fresh.fields()).all(|(was, now)| {
                    was.name() == now.name()
                        && was.data_type() == now.data_type()
                        && was.is_nullable() == now.is_nullable()
                })
        }
        Matching::Named => {
            held.fields().len() == fresh.fields().len()
                && held.fields().iter().all(|field| same(field.name(), field))
        }
        Matching::Merge => held.fields().iter().all(|field| same(field.name(), field)),
    }
}

fn walk(plan: &LogicalPlan, walked: &mut Walked, depth: usize) {
    let _ = plan.apply_with_subqueries(|node| {
        walked.shape.push(discriminant(node));
        if let LogicalPlan::TableScan(scan) = node
            && let Ok(provider) = source_as_provider(&scan.source)
        {
            if depth < MAX_VIEW_EXPANSION_DEPTH
                && let Some(inner) = provider.get_logical_plan()
            {
                walk(&inner, walked, depth + 1);
            } else {
                walked
                    .leaves
                    .push((scan.table_name.clone(), Arc::clone(&provider)));
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
}

fn same_scan(
    was: &TableReference,
    held: &Arc<dyn TableProvider>,
    now: &TableReference,
    fresh: &Arc<dyn TableProvider>,
) -> bool {
    let (old, new): (&dyn Any, &dyn Any) = (held.as_ref(), fresh.as_ref());
    was == now
        && old.type_id() == new.type_id()
        && !old.is::<MemTable>()
        && binding(held).is_none()
        && pin_of(held).is_none()
        && old.downcast_ref::<ReplanningTempView>().is_none()
        && held.schema() == fresh.schema()
}

fn leaf_difference(
    held: &Arc<dyn TableProvider>,
    fresh: &Arc<dyn TableProvider>,
) -> Option<&'static str> {
    if std::ptr::addr_eq(Arc::as_ptr(held), Arc::as_ptr(fresh)) {
        return None;
    }
    if let (Some(was), Some(now)) = (binding(held), binding(fresh)) {
        if was.catalog() != now.catalog() || was.ident() != now.ident() {
            return Some(RELATION);
        }
        if was.table().metadata().uuid() != now.table().metadata().uuid() {
            return Some(RECREATED);
        }
        let changes = column_changes(&held.schema(), &fresh.schema(), was.mode());
        return (!changes.is_empty()).then_some(COLUMNS);
    }
    if let (Some(was), Some(now)) = (pin_of(held), pin_of(fresh)) {
        return (was != now).then_some(SNAPSHOT);
    }
    let (was, now): (&dyn Any, &dyn Any) = (held.as_ref(), fresh.as_ref());
    if let (Some(was), Some(now)) = (
        was.downcast_ref::<MemTable>(),
        now.downcast_ref::<MemTable>(),
    ) {
        let same = was.schema() == now.schema()
            && rows(was).is_some_and(|before| rows(now) == Some(before));
        return (!same).then_some(RELATION);
    }
    match (
        was.downcast_ref::<ReplanningTempView>(),
        now.downcast_ref::<ReplanningTempView>(),
    ) {
        (Some(was), Some(now)) if was.same_definition(now) => None,
        _ => Some(RELATION),
    }
}

fn rows(table: &MemTable) -> Option<RecordBatch> {
    let mut batches = Vec::new();
    for partition in &table.batches {
        batches.extend(partition.try_read().ok()?.iter().cloned());
    }
    concat_batches(&table.schema(), &batches).ok()
}

#[cfg(test)]
mod tests;
