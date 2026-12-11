use repark_error::Error;
use repark_plan_logical::{ColumnId, Expr as Bound, ProjectItem, Reference};
use repark_plan_spec::{CastMode, Expr, ExprKind, Origin, WrittenType};
use repark_types::DataType;

use super::{Keyed, regroup, uses};
use crate::analyze::Binder;
use crate::relation::{OutputItem, stack_of};
use crate::rules::HavingSource;
use crate::scope::{Entry, ScopeStack};
use crate::sort::{Fallback, shown};
use crate::unsupported::Unsupported;

fn reads_only(expr: &Bound, ids: &[ColumnId]) -> bool {
    let mut pending = vec![expr];
    while let Some(current) = pending.pop() {
        if let Bound::Column(found) = current
            && !ids.contains(&found.id)
        {
            return false;
        }
        pending.extend(current.children());
    }
    true
}

fn read_by(condition: &Bound, selected: &[ProjectItem]) -> Vec<ColumnId> {
    let mut found = Vec::new();
    let mut pending = vec![condition];
    while let Some(current) = pending.pop() {
        if let Bound::Column(column) = current
            && !found.contains(&column.id)
        {
            found.push(column.id);
            if let Some(ProjectItem::Define(definition)) =
                selected.iter().find(|item| item.id() == column.id)
            {
                pending.push(&definition.value);
            }
        }
        pending.extend(current.children());
    }
    found
}

pub(crate) fn hides_key(value: &Bound, above: &Above<'_>, selected: &[ProjectItem]) -> bool {
    above.keys.iter().any(|key| {
        let ProjectItem::Define(definition) = &key.item else {
            return false;
        };
        let id = definition.column.id;
        above.read.contains(&id)
            && uses(value, &[id])
            && !selected.iter().any(|item| match item {
                ProjectItem::Keep(kept) => kept.id == id,
                ProjectItem::Define(shown) => {
                    matches!(&shown.value, Bound::Column(found) if found.id == id)
                }
            })
    })
}

fn lift(
    condition: Option<&Bound>,
    selected: &[ProjectItem],
    varies: impl Fn(&Bound) -> bool,
) -> Lift {
    let Some(condition) = condition else {
        return Lift::Nothing;
    };
    let mut pending = vec![condition];
    while let Some(current) = pending.pop() {
        if !varies(current)
            && selected.iter().any(
                |item| matches!(item, ProjectItem::Define(definition) if definition.value == *current),
            )
        {
            continue;
        }
        if let Bound::Column(found) = current
            && !selected.iter().any(|item| item.id() == found.id)
        {
            let defined = selected
                .iter()
                .any(|item| matches!(item, ProjectItem::Define(_)));
            return if defined { Lift::Unsure } else { Lift::Hidden };
        }
        pending.extend(current.children());
    }
    Lift::Nothing
}

impl Binder<'_> {
    pub(crate) fn above(
        &mut self,
        value: &Expr,
        columns: &[OutputItem],
        above: &Above<'_>,
        project: &mut Vec<ProjectItem>,
        order: &[HavingSource],
    ) -> Result<Bound, Error> {
        let mut stacks: Vec<ScopeStack> = order
            .iter()
            .map(|source| match source {
                HavingSource::Keys => keys_of(above),
                HavingSource::Output => shown(columns, &[]),
                HavingSource::Input => stack_of(above.entries.clone()),
            })
            .collect();
        if stacks.is_empty() {
            return Err(Error::internal("an empty lookup order above an aggregate"));
        }
        let first = stacks.remove(0);
        let fallbacks = stacks
            .into_iter()
            .map(|stack| Fallback {
                stack,
                carried: Vec::new(),
            })
            .collect();
        let outer = self.fallbacks.replace(fallbacks);
        let input = self
            .aggregate_input
            .replace(if above.lifted == Lift::Hidden {
                keys_of(above)
            } else {
                stack_of(above.entries.clone())
            });
        let bound = self.expr(value, &first);
        self.aggregate_input = input;
        self.fallbacks = outer;
        let mut bound = bound?.expr;
        self.lifted(&mut bound, columns, above, project, &value.origin)?;
        Ok(bound)
    }

    fn lifted(
        &mut self,
        bound: &mut Bound,
        columns: &[OutputItem],
        above: &Above<'_>,
        project: &mut Vec<ProjectItem>,
        origin: &Origin,
    ) -> Result<(), Error> {
        let mut made: Vec<ColumnId> = columns.iter().map(|column| column.id).collect();
        made.extend(self.collected.iter().flatten().map(|def| def.column.id));
        made.extend(self.asked());
        let input: Vec<ColumnId> = above
            .entries
            .iter()
            .flat_map(|entry| entry.columns.iter().map(|column| column.id))
            .collect();
        let foreign = self.collected.iter().flatten().any(|def| {
            def.call
                .arguments
                .iter()
                .any(|argument| !reads_only(argument, &input))
        });
        if foreign {
            return Err(self.refuse(
                &Unsupported::Expression("an aggregate over a select-list column"),
                origin,
            ));
        }
        let written = bound.clone();
        if let Err(missing) = regroup(bound, above.keys, &made) {
            if self.hidden_in(&above.entries, missing.id) {
                return Err(self.refuse(&Unsupported::MetadataUngrouped, origin));
            }
            self.uncertain(&written, above.keys, origin)?;
            if above.grouped {
                let what = Unsupported::GroupKey("an ungrouped column in HAVING or ORDER BY");
                return Err(self.refuse(&what, origin));
            }
            let rules = self.inputs.dialect.aggregates();
            let sql = self.column_sql(&above.entries, missing.id);
            return Err(self.place(rules.missing(&sql, above.grouped), origin));
        }
        let mut pending = vec![&*bound];
        let mut wanted: Vec<Reference> = Vec::new();
        while let Some(current) = pending.pop() {
            if let Bound::Column(found) = current
                && !project.iter().any(|item| item.id() == found.id)
                && !wanted.iter().any(|seen| seen.id == found.id)
            {
                wanted.push(found.clone());
            }
            pending.extend(current.children());
        }
        project.extend(wanted.into_iter().map(ProjectItem::Keep));
        Ok(())
    }

    pub(super) fn having_lifted(
        &mut self,
        having: Option<&Expr>,
        columns: &[OutputItem],
        above: &mut Above<'_>,
        project: &mut Vec<ProjectItem>,
    ) -> Result<Option<Bound>, Error> {
        let Some(condition) = having else {
            return Ok(None);
        };
        let outer = self.window_place.replace(crate::rules::WindowPlace::Having);
        let bound = self.having(condition, columns, above, project);
        self.window_place = outer;
        let bound = bound?;
        above.read = read_by(&bound, &project[..columns.len()]);
        above.lifted = lift(Some(&bound), &project[..columns.len()], |value| {
            self.per_row(value)
        });
        Ok(Some(bound))
    }

    fn having(
        &mut self,
        condition: &Expr,
        columns: &[OutputItem],
        above: &Above<'_>,
        project: &mut Vec<ProjectItem>,
    ) -> Result<Bound, Error> {
        let order = self.inputs.dialect.aggregates().having();
        let bound = self.above(condition, columns, above, project, order)?;
        if bound.data_type() == DataType::Boolean {
            return Ok(bound);
        }
        let cast = Expr::new(
            condition.origin.clone(),
            ExprKind::Cast {
                value: Box::new(condition.clone()),
                to: WrittenType::Spark(DataType::Boolean),
                mode: CastMode::Default,
            },
        );
        self.above(&cast, columns, above, project, order)
    }
}

pub(crate) struct Above<'k> {
    pub windowed: bool,
    pub entries: Vec<Entry>,
    pub keys: &'k [Keyed],
    pub grouped: bool,
    pub having: bool,
    pub read: Vec<ColumnId>,
    pub lifted: Lift,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lift {
    Nothing,
    Hidden,
    Unsure,
}

fn keys_of(above: &Above<'_>) -> ScopeStack {
    stack_of(
        above
            .entries
            .iter()
            .map(|entry| Entry {
                qualifiers: entry.qualifiers.clone(),
                columns: entry
                    .columns
                    .iter()
                    .filter(|column| {
                        above.keys.iter().any(
                            |key| matches!(&key.item, ProjectItem::Keep(kept) if kept.id == column.id),
                        )
                    })
                    .cloned()
                    .collect(),
                sees: entry.sees,
            })
            .collect(),
    )
}
