use repark_error::{Condition, Error};
use repark_plan_logical::{
    AggregateDef, ColumnId, Expr as Bound, Grouping, Plan, ProjectItem, Reference, SortKey,
};
use repark_plan_spec::{Expr, ExprKind, GroupingKind, Name, Origin, SortItem};
use repark_types::DataType;

use super::{Item, Keyed};
use crate::analyze::Binder;
use crate::relation::OutputItem;
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

#[cfg(test)]
mod tests;

const MOST_KEYS: usize = 64;
const MOST_SETS: usize = 4096;
const MOST_CUBE: usize = 12;

struct Written<'q> {
    exprs: Vec<&'q Expr>,
    sets: Vec<Vec<usize>>,
}

pub(super) struct Nulled {
    keys: Vec<(ColumnId, bool)>,
    defined: Vec<ColumnId>,
}

const NEVER_NULL: &str = "an expression over a key that is never null";
const EXPRESSION_KEY: &str = "an expression key";

fn rollup(parts: &[Vec<usize>]) -> Vec<Vec<usize>> {
    (0..=parts.len())
        .rev()
        .map(|count| parts[..count].concat())
        .collect()
}

fn cube(parts: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let count = parts.len();
    (0..1_usize << count)
        .map(|mask| {
            parts
                .iter()
                .enumerate()
                .filter(|(at, _)| mask & (1 << (count - 1 - at)) == 0)
                .flat_map(|(_, part)| part.iter().copied())
                .collect()
        })
        .collect()
}

fn selected(kind: &GroupingKind, parts: &[Vec<usize>]) -> Result<Vec<Vec<usize>>, &'static str> {
    Ok(match kind {
        GroupingKind::Sets => parts.to_vec(),
        GroupingKind::Rollup => rollup(parts),
        GroupingKind::Cube if parts.len() <= MOST_CUBE => cube(parts),
        GroupingKind::Cube => return Err("more than 4096 grouping sets"),
    })
}

fn written(keys: &[Expr]) -> Result<Option<Written<'_>>, &'static str> {
    if !keys
        .iter()
        .any(|key| matches!(key.kind, ExprKind::GroupingSet { .. }))
    {
        return Ok(None);
    }
    let mut exprs: Vec<&Expr> = Vec::new();
    let mut sets: Vec<Vec<usize>> = vec![Vec::new()];
    for key in keys {
        let chosen = if let ExprKind::GroupingSet {
            kind,
            sets: parts,
            given,
        } = &key.kind
        {
            exprs.extend(given.iter());
            let mut placed = Vec::with_capacity(parts.len());
            for part in parts {
                let mut at = Vec::with_capacity(part.len());
                for value in part {
                    at.push(exprs.len());
                    exprs.push(value);
                }
                placed.push(at);
            }
            selected(kind, &placed)?
        } else {
            exprs.push(key);
            vec![vec![exprs.len() - 1]]
        };
        if sets.len().saturating_mul(chosen.len()) > MOST_SETS {
            return Err("more than 4096 grouping sets");
        }
        sets = sets
            .iter()
            .flat_map(|left| {
                chosen
                    .iter()
                    .map(move |right| [left.as_slice(), right].concat())
            })
            .collect();
    }
    Ok(Some(Written { exprs, sets }))
}

fn nests(expr: &Bound, nulled: &Nulled) -> bool {
    let mut pending: Vec<&Bound> = vec![expr];
    while let Some(current) = pending.pop() {
        let stale = match current {
            Bound::Column(found) => nulled
                .keys
                .iter()
                .any(|(id, nullable)| *id == found.id && !nullable),
            Bound::Subquery(subquery) => subquery
                .correlation
                .iter()
                .any(|id| nulled.keys.iter().any(|(key, _)| key == id)),
            Bound::Outer(_)
            | Bound::Variable(_)
            | Bound::Literal(_)
            | Bound::Call(_)
            | Bound::Cast(_)
            | Bound::Case(_)
            | Bound::Field(_)
            | Bound::Element(_)
            | Bound::Lambda(_) => false,
        };
        if stale {
            return true;
        }
        pending.extend(current.children());
    }
    false
}

fn touch(found: &mut Reference, nulled: &Nulled) -> bool {
    let hit = nulled.keys.iter().any(|(id, _)| *id == found.id);
    if hit {
        found.nullable = true;
    }
    hit
}

fn topped(expr: &mut Bound, nulled: &Nulled) -> Result<(), &'static str> {
    if let Bound::Column(found) = expr {
        touch(found, nulled);
        return Ok(());
    }
    if nests(expr, nulled) {
        return Err(NEVER_NULL);
    }
    Ok(())
}

fn above(plan: &mut Plan, nulled: &mut Nulled) -> Result<(), &'static str> {
    let mut current = plan;
    loop {
        current = match current {
            Plan::Project(node) => {
                for item in &mut node.items {
                    match item {
                        ProjectItem::Keep(kept) => {
                            touch(kept, nulled);
                        }
                        ProjectItem::Define(definition) => {
                            if let Bound::Column(found) = &mut definition.value {
                                if touch(found, nulled) {
                                    definition.column.nullable = true;
                                    nulled.defined.push(definition.column.id);
                                }
                            } else {
                                topped(&mut definition.value, nulled)?;
                            }
                        }
                    }
                }
                &mut node.input
            }
            Plan::Filter(node) => {
                topped(&mut node.condition, nulled)?;
                &mut node.input
            }
            Plan::Sort(node) => {
                for key in &mut node.keys {
                    topped(&mut key.value, nulled)?;
                }
                &mut node.input
            }
            Plan::Aggregate(_) => return Ok(()),
            Plan::Scan(_)
            | Plan::Values(_)
            | Plan::Join(_)
            | Plan::DependentJoin(_)
            | Plan::Window(_)
            | Plan::Generate(_)
            | Plan::Limit(_)
            | Plan::SetOperation(_) => return Err(NEVER_NULL),
        };
    }
}

fn nulled(keys_read: &[Keyed], grouping: &Grouping) -> Nulled {
    let keys = keys_read
        .iter()
        .enumerate()
        .filter(|(at, _)| grouping.leaves_out(*at))
        .map(|(_, key)| match &key.item {
            ProjectItem::Keep(kept) => (kept.id, kept.nullable),
            ProjectItem::Define(definition) => (definition.column.id, definition.column.nullable),
        })
        .collect();
    Nulled {
        keys,
        defined: Vec::new(),
    }
}

fn reached(value: &Bound, project: &[ProjectItem]) -> Vec<ColumnId> {
    let mut found = read(value);
    let mut at = 0;
    while let Some(id) = found.get(at).copied() {
        at += 1;
        for item in project {
            if let ProjectItem::Define(definition) = item
                && definition.column.id == id
            {
                found.extend(read(&definition.value));
            }
        }
    }
    found
}

fn reads_key(def: &AggregateDef, inputs: &[ColumnId]) -> bool {
    let call = &def.call;
    call.arguments
        .iter()
        .chain(call.filter.iter())
        .chain(call.order.iter().map(|key| &key.value))
        .any(|value| read(value).iter().any(|id| inputs.contains(id)))
}

fn misread_order(
    order: &[SortItem],
    sorted: &[SortKey],
    project: &[ProjectItem],
    keys: &[Keyed],
    aggregates: &[AggregateDef],
) -> Option<&'static str> {
    let inputs: Vec<ColumnId> = keys.iter().flat_map(|key| read(&key.value)).collect();
    order
        .iter()
        .zip(sorted)
        .filter(|(item, _)| !matches!(item.value.kind, ExprKind::Column { .. }))
        .any(|(_, key)| {
            let found = reached(&key.value, project);
            aggregates
                .iter()
                .any(|def| found.contains(&def.column.id) && reads_key(def, &inputs))
        })
        .then_some("an aggregate in ORDER BY over a grouping key")
}

fn spelled(expr: &Expr) -> String {
    if let ExprKind::Column { name, .. } = &expr.kind {
        format!("{name:?}")
    } else if let ExprKind::Literal { value } = &expr.kind {
        format!("{value:?}")
    } else {
        format!("{:?}", std::mem::discriminant(&expr.kind))
    }
}

fn read(value: &Bound) -> Vec<ColumnId> {
    let mut found = Vec::new();
    let mut pending = vec![value];
    while let Some(current) = pending.pop() {
        if let Bound::Column(column) = current {
            found.push(column.id);
        } else if let Bound::Outer(outer) = current {
            found.push(outer.id);
        }
        pending.extend(current.children());
    }
    found.sort_unstable();
    found.dedup();
    found
}

fn last_part(expr: &Expr) -> Option<&String> {
    if let ExprKind::Column {
        name: Name::Parts(parts),
        ..
    } = &expr.kind
    {
        parts.last()
    } else {
        None
    }
}

fn recased(written: &str, name: &str) -> bool {
    written != name && written.to_lowercase() == name.to_lowercase()
}

fn named(value: &Bound, stack: &ScopeStack) -> Option<String> {
    let Bound::Column(found) = value else {
        return None;
    };
    stack
        .innermost()
        .and_then(|scope| scope.columns().find(|(_, column)| column.id == found.id))
        .map(|(_, column)| column.name.clone())
}

fn respelled(expr: &Expr, value: &Bound, stack: &ScopeStack) -> bool {
    last_part(expr)
        .zip(named(value, stack))
        .is_some_and(|(written, name)| recased(written, &name))
}

fn shown_recased(items: &[Expr], bound: &[Keyed], stack: &ScopeStack) -> bool {
    let names: Vec<String> = bound
        .iter()
        .filter_map(|key| named(&key.value, stack))
        .collect();
    items
        .iter()
        .filter_map(last_part)
        .any(|written| names.iter().any(|name| recased(written, name)))
}

fn uncertain(
    written: &[&Expr],
    bound: &[Keyed],
    items: &[Expr],
    stack: &ScopeStack,
) -> Option<&'static str> {
    let pairs = written.iter().zip(bound);
    for (at, (expr, key)) in pairs.clone().enumerate() {
        if respelled(expr, &key.value, stack) {
            return Some("a column written in another case");
        }
        if pairs.clone().skip(at + 1).any(|(other_expr, other)| {
            key.value == other.value && spelled(expr) != spelled(other_expr)
        }) {
            return Some("one key written in two ways");
        }
    }
    shown_recased(items, bound, stack).then_some("a column written in another case")
}

impl Binder<'_> {
    pub(super) fn keys_and_sets(
        &mut self,
        keys: &[Expr],
        written_items: &[Expr],
        items: &[Item],
        made: &[ColumnId],
        stack: &ScopeStack,
    ) -> Result<(Vec<Keyed>, Grouping), Error> {
        let shape = match written(keys) {
            Ok(None) => {
                let bound = self.grouping_keys(keys, written_items, items, made, stack)?;
                return Ok((bound, Grouping::Plain));
            }
            Ok(Some(shape)) => shape,
            Err(what) => return Err(self.refuse_sets(keys, what)),
        };
        let flat: Vec<Expr> = shape.exprs.iter().map(|expr| (*expr).clone()).collect();
        let bound = match self.grouping_keys(&flat, written_items, items, made, stack) {
            Err(error)
                if matches!(
                    error.condition(),
                    Condition::GroupByAggregate | Condition::GroupByPosAggregate
                ) =>
            {
                return Err(self.refuse_sets(keys, "an aggregate in a grouping set"));
            }
            other => other?,
        };
        let count = bound
            .iter()
            .enumerate()
            .filter(|(at, key)| !bound[..*at].iter().any(|seen| seen.value == key.value))
            .count();
        if count > MOST_KEYS {
            return Err(self.refuse_sets(keys, "more than 64 grouping keys"));
        }
        if bound
            .iter()
            .any(|key| !matches!(key.value, Bound::Column(_)))
        {
            return Err(self.refuse_sets(keys, EXPRESSION_KEY));
        }
        if let Some(what) = uncertain(&shape.exprs, &bound, written_items, stack) {
            return Err(self.refuse_sets(keys, what));
        }
        let mut distinct: Vec<Keyed> = Vec::with_capacity(bound.len());
        let mut placed: Vec<u32> = Vec::with_capacity(bound.len());
        for key in bound {
            let found = distinct.iter().position(|seen| seen.value == key.value);
            let at = found.unwrap_or_else(|| {
                distinct.push(key);
                distinct.len() - 1
            });
            placed.push(u32::try_from(at).unwrap_or(u32::MAX));
        }
        let sets = shape
            .sets
            .iter()
            .map(|set| set.iter().map(|at| placed[*at]).collect())
            .collect();
        let id = self.ids.column("spark_grouping_id", DataType::Long, false);
        Ok((distinct, Grouping::Sets { sets, id }))
    }

    fn refuse_sets(&self, keys: &[Expr], what: &'static str) -> Error {
        match keys
            .iter()
            .find(|key| matches!(key.kind, ExprKind::GroupingSet { .. }))
        {
            Some(key) => self.refuse(&Unsupported::GroupingSets(what), &key.origin),
            None => Error::internal("a grouping-set refusal without a grouping set"),
        }
    }

    pub(super) fn sets_nulled(
        &self,
        keys: &[Keyed],
        grouping: &Grouping,
        windowed: bool,
        origin: &Origin,
    ) -> Result<Option<Nulled>, Error> {
        if !matches!(grouping, Grouping::Sets { .. }) {
            return Ok(None);
        }
        if windowed {
            return Err(self.refuse(&Unsupported::GroupingSets("a window"), origin));
        }
        Ok(Some(nulled(keys, grouping)))
    }

    pub(super) fn named_under_sets<T>(
        &self,
        result: Result<T, Error>,
        sets: bool,
        origin: &Origin,
    ) -> Result<T, Error> {
        match result {
            Err(error)
                if sets
                    && matches!(
                        error.condition(),
                        Condition::UnresolvedColumnWithSuggestion
                            | Condition::UnresolvedColumnWithoutSuggestion
                    ) =>
            {
                Err(self.refuse(
                    &Unsupported::GroupingSets(
                        "a name in HAVING or ORDER BY that no select item holds",
                    ),
                    origin,
                ))
            }
            other => other,
        }
    }

    pub(super) fn sets_order(
        &self,
        order: &[SortItem],
        sorted: Vec<SortKey>,
        project: &[ProjectItem],
        keys: &[Keyed],
        sets: bool,
        origin: &Origin,
    ) -> Result<Vec<SortKey>, Error> {
        let aggregates = self.collected.as_deref().unwrap_or_default();
        match misread_order(order, &sorted, project, keys, aggregates).filter(|_| sets) {
            Some(what) => Err(self.refuse(&Unsupported::GroupingSets(what), origin)),
            None => Ok(sorted),
        }
    }

    pub(super) fn sets_above(
        &self,
        plan: &mut Plan,
        columns: &mut [OutputItem],
        mut nulled: Nulled,
        hidden: bool,
        origin: &Origin,
    ) -> Result<(), Error> {
        if hidden {
            return Err(self.refuse(
                &Unsupported::GroupingSets(
                    "a sort or filter over a column the select list does not hold",
                ),
                origin,
            ));
        }
        if let Err(what) = above(plan, &mut nulled) {
            return Err(self.refuse(&Unsupported::GroupingSets(what), origin));
        }
        for column in columns {
            if nulled.keys.iter().any(|(id, _)| *id == column.id)
                || nulled.defined.contains(&column.id)
            {
                column.nullable = true;
            }
        }
        Ok(())
    }
}
