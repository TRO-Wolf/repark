use repark_error::{Condition, Error};
use repark_plan_logical::{
    Aggregate, Expr as Bound, Grouping, Plan, Project, ProjectItem, Reference, Sort, SortKey,
};
use repark_plan_spec::{
    Cte, Expr, ExprKind, NullOrder, Origin, Relation, RelationKind, SortDirection, SortItem, Visit,
    Walk,
};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::group::{Above, Lift, hides_key};
use crate::lookup::Found;
use crate::output::Shape;
use crate::relation::{Output, OutputItem, stack_of};
use crate::rules::{HavingSource, Misplaced, SortRules, SortSource};
use crate::scope::{Access, Entry, Scope, ScopeColumn, ScopeStack, Sees};
use crate::unsupported::Unsupported;

pub(crate) type Qualifiers = Vec<Vec<Vec<String>>>;

pub(crate) struct Fallback {
    pub stack: ScopeStack,
    pub carried: Vec<ScopeColumn>,
}

enum Below {
    Projected {
        from: Plan,
        items: Vec<ProjectItem>,
        input: Vec<Entry>,
    },
    Fixed(Plan),
}

pub(crate) fn kept(column: &OutputItem) -> ProjectItem {
    ProjectItem::Keep(Reference {
        id: column.id,
        data_type: column.data_type.clone(),
        nullable: column.nullable,
    })
}

pub(crate) fn shown(columns: &[OutputItem], qualifiers: &[Vec<Vec<String>>]) -> ScopeStack {
    let entries = columns
        .iter()
        .enumerate()
        .map(|(at, column)| Entry {
            qualifiers: qualifiers.get(at).cloned().unwrap_or_default(),
            columns: vec![ScopeColumn {
                name: column.name.clone(),
                id: column.id,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
                access: Access::Visible,
            }],
            sees: Sees::ALL,
        })
        .collect();
    let mut stack = ScopeStack::new();
    stack.push(Scope { entries });
    stack
}

pub(crate) fn unresolved(error: &Error) -> bool {
    matches!(
        error.condition(),
        Condition::UnresolvedColumnWithSuggestion | Condition::UnresolvedColumnWithoutSuggestion
    )
}

pub(crate) fn is_word(item: &SortItem, word: &str) -> bool {
    matches!(&item.value.kind, ExprKind::Column { name, plan_id: None, metadata: false }
        if name.parts().is_some_and(|parts| matches!(parts, [single] if single.eq_ignore_ascii_case(word))))
}

impl Binder<'_> {
    pub(crate) fn sorted<'q>(
        &mut self,
        origin: &Origin,
        input: &'q Relation,
        order: &[SortItem],
        ctes: &[&'q Cte],
    ) -> Result<Output, Error> {
        let input = self.defining(input);
        if let Some(grouped) = self.grouped_shape(input) {
            return self.grouped(&grouped, order, ctes);
        }
        let (below, columns, stack) =
            if let RelationKind::Project { input: from, items } = &input.kind {
                {
                    let selected = self.selected(from, items, ctes)?;
                    let stack = shown(&selected.columns, &selected.qualifiers());
                    let below = Below::Projected {
                        from: selected.from,
                        items: selected.items,
                        input: selected.entries,
                    };
                    (below, selected.columns, stack)
                }
            } else if let RelationKind::Distinct { input: inner, .. } = &input.kind {
                let (output, qualifiers) = self.distinct(&input.origin, inner, ctes)?;
                let stack = shown(&output.columns, &qualifiers);
                (Below::Fixed(output.plan), output.columns, stack)
            } else {
                let output = self.query(input, ctes)?;
                let stack = shown(&output.columns, &[]);
                (Below::Fixed(output.plan), output.columns, stack)
            };
        let rules = self.inputs.dialect.sorts();
        if rules.sources().first() != Some(&SortSource::Output) {
            return Err(self.place(
                Error::internal("the sort lookup order does not start with the output"),
                origin,
            ));
        }
        let mut fallbacks = Vec::new();
        for source in rules.sources().iter().skip(1) {
            if let (SortSource::Input, Below::Projected { input, .. }) = (source, &below) {
                fallbacks.push(Fallback {
                    stack: stack_of(input.clone()),
                    carried: Vec::new(),
                });
            }
        }
        let outer = self.fallbacks.replace(fallbacks);
        let keys = self.keys(order, &columns, &stack);
        let fallbacks = std::mem::replace(&mut self.fallbacks, outer).unwrap_or_default();
        let keys = keys?;
        let carried: Vec<ScopeColumn> = fallbacks
            .into_iter()
            .flat_map(|fallback| fallback.carried)
            .filter(|column| !columns.iter().any(|shown| shown.id == column.id))
            .collect();
        let plan = match below {
            Below::Projected {
                from, mut items, ..
            } => {
                items.extend(carried.iter().map(|column| {
                    ProjectItem::Keep(Reference {
                        id: column.id,
                        data_type: column.data_type.clone(),
                        nullable: column.nullable,
                    })
                }));
                Plan::Project(Project {
                    input: Box::new(from),
                    items,
                })
            }
            Below::Fixed(plan) => plan,
        };
        let sorted = Plan::Sort(Sort {
            input: Box::new(plan),
            keys,
        });
        if carried.is_empty() {
            return Ok(Output {
                plan: sorted,
                columns,
            });
        }
        Ok(Output {
            plan: Plan::Project(Project {
                input: Box::new(sorted),
                items: columns.iter().map(kept).collect(),
            }),
            columns,
        })
    }

    fn keys(
        &mut self,
        order: &[SortItem],
        columns: &[OutputItem],
        stack: &ScopeStack,
    ) -> Result<Vec<SortKey>, Error> {
        let rules: &dyn SortRules = self.inputs.dialect.sorts();
        if let [single] = order
            && let Some(word) = rules.all()
            && is_word(single, word)
        {
            match self.key(single, columns, stack) {
                Err(error) if unresolved(&error) => return self.every_column(single, columns),
                found => return found.map(|key| vec![key]),
            }
        }
        order
            .iter()
            .map(|item| self.key(item, columns, stack))
            .collect()
    }

    pub(crate) fn every_column(
        &self,
        single: &SortItem,
        columns: &[OutputItem],
    ) -> Result<Vec<SortKey>, Error> {
        let rules = self.inputs.dialect.sorts();
        let (ascending, nulls_first) = self.direction(single);
        let mut keys = Vec::with_capacity(columns.len());
        for column in columns {
            let sql = self
                .sql_of(&Shape::Column(column.name.clone()))
                .unwrap_or_default();
            rules
                .orderable(&column.data_type, &sql, ascending, nulls_first)
                .map_err(|error| self.place(error, &single.value.origin))?;
            keys.push(SortKey {
                value: Bound::Column(Reference {
                    id: column.id,
                    data_type: column.data_type.clone(),
                    nullable: column.nullable,
                }),
                ascending,
                nulls_first,
            });
        }
        Ok(keys)
    }

    pub(crate) fn direction(&self, item: &SortItem) -> (bool, bool) {
        let rules = self.inputs.dialect.sorts();
        let ascending = match item.direction {
            Some(SortDirection::Ascending) => true,
            Some(SortDirection::Descending) => false,
            None => rules.ascending(),
        };
        let nulls_first = match item.nulls {
            Some(NullOrder::NullsFirst) => true,
            Some(NullOrder::NullsLast) => false,
            None => rules.nulls_first(ascending),
        };
        (ascending, nulls_first)
    }

    fn key(
        &mut self,
        item: &SortItem,
        columns: &[OutputItem],
        stack: &ScopeStack,
    ) -> Result<SortKey, Error> {
        let rules = self.inputs.dialect.sorts();
        let (ascending, nulls_first) = self.direction(item);
        let ordinal = if let ExprKind::Literal { value } = &item.value.kind {
            rules.ordinal(value, self.inputs.settings)
        } else {
            None
        };
        let (value, shape) = if let Some(position) = ordinal {
            {
                let found = usize::try_from(position)
                    .ok()
                    .and_then(|position| position.checked_sub(1))
                    .and_then(|at| columns.get(at));
                let Some(column) = found else {
                    return Err(self.place(
                        rules.out_of_range(position, columns.len()),
                        &item.value.origin,
                    ));
                };
                let value = Bound::Column(Reference {
                    id: column.id,
                    data_type: column.data_type.clone(),
                    nullable: column.nullable,
                });
                (value, Shape::Column(column.name.clone()))
            }
        } else {
            let typed = self.expr(&item.value, stack)?;
            (typed.expr, typed.shape)
        };
        let sql = self.sql_of(&shape).unwrap_or_default();
        rules
            .orderable(&value.data_type(), &sql, ascending, nulls_first)
            .map_err(|error| self.place(error, &item.value.origin))?;
        Ok(SortKey {
            value,
            ascending,
            nulls_first,
        })
    }

    pub(crate) fn distinct<'q>(
        &mut self,
        origin: &Origin,
        input: &'q Relation,
        ctes: &[&'q Cte],
    ) -> Result<(Output, Qualifiers), Error> {
        let input = self.defining(input);
        if let Some(grouped) = self.grouped_shape(input) {
            let output = self.grouped(&grouped, &[], ctes)?;
            let rules = self.inputs.dialect.sorts();
            let names: Vec<String> = output.columns.iter().map(|c| c.name.clone()).collect();
            let types: Vec<DataType> = output.columns.iter().map(|c| c.data_type.clone()).collect();
            rules
                .distinct(&names, &types)
                .map_err(|error| self.place(error, origin))?;
            let keys = output.columns.iter().map(kept).collect();
            let plan = Plan::Aggregate(Aggregate {
                input: Box::new(output.plan),
                keys,
                grouping: Grouping::Plain,
                aggregates: Vec::new(),
            });
            let qualifiers = vec![Vec::new(); output.columns.len()];
            return Ok((
                Output {
                    plan,
                    columns: output.columns,
                },
                qualifiers,
            ));
        }
        let RelationKind::Project { input: from, items } = &input.kind else {
            return Err(self.refuse(&Unsupported::Relation(input.kind.tag()), &input.origin));
        };
        let selected = self.selected(from, items, ctes)?;
        let rules = self.inputs.dialect.sorts();
        let names: Vec<String> = selected.columns.iter().map(|c| c.name.clone()).collect();
        let types: Vec<DataType> = selected
            .columns
            .iter()
            .map(|column| column.data_type.clone())
            .collect();
        rules
            .distinct(&names, &types)
            .map_err(|error| self.place(error, origin))?;
        let qualifiers = selected.qualifiers();
        let keys = selected.columns.iter().map(kept).collect();
        let output = selected.project();
        let plan = Plan::Aggregate(Aggregate {
            input: Box::new(output.plan),
            keys,
            grouping: Grouping::Plain,
            aggregates: Vec::new(),
        });
        Ok((
            Output {
                plan,
                columns: output.columns,
            },
            qualifiers,
        ))
    }

    pub(crate) fn carried(
        &mut self,
        origin: &Origin,
        parts: &[String],
    ) -> Result<Option<Typed>, Error> {
        let lookup = self.lookup();
        let Some(mut fallbacks) = self.fallbacks.take() else {
            return Ok(None);
        };
        let mut result = Ok(None);
        for fallback in &mut fallbacks {
            let found = lookup.find(&fallback.stack, parts, |candidate| {
                self.path(origin, candidate, &parts[candidate.at..])
                    .map(|typed| (typed, candidate.column.clone()))
            });
            match found {
                Ok(Found::Missing) => continue,
                Ok(Found::Bound((typed, column))) => {
                    if !fallback.carried.iter().any(|seen| seen.id == column.id) {
                        fallback.carried.push(column);
                    }
                    result = Ok(Some(typed));
                }
                Ok(Found::Ambiguous(candidates)) => {
                    result = Err(self.ambiguous(origin, parts, &candidates));
                }
                Err(error) => result = Err(error),
            }
            break;
        }
        self.fallbacks = Some(fallbacks);
        result
    }
}

impl Binder<'_> {
    pub(crate) fn grouped_order(
        &mut self,
        order: &[SortItem],
        columns: &[OutputItem],
        above: &Above<'_>,
        project: &mut Vec<ProjectItem>,
    ) -> Result<Vec<SortKey>, Error> {
        let sorts = self.inputs.dialect.sorts();
        if sorts.sources().first() != Some(&SortSource::Output) {
            return Err(Error::internal(
                "the sort lookup order does not start with the output",
            ));
        }
        if let [single] = order
            && let Some(word) = sorts.all()
            && crate::sort::is_word(single, word)
        {
            return match self.grouped_key(single, columns, above, project) {
                Err(error) if crate::sort::unresolved(&error) => self.every_column(single, columns),
                found => found.map(|key| vec![key]),
            };
        }
        order
            .iter()
            .map(|item| self.grouped_key(item, columns, above, project))
            .collect()
    }

    fn shadowed(&self, value: &Expr, columns: &[OutputItem], entries: &[Entry]) -> bool {
        let aliases: Vec<&str> = columns
            .iter()
            .filter(|column| {
                let mut named = entries
                    .iter()
                    .flat_map(|entry| entry.columns.iter())
                    .filter(|input| input.name.eq_ignore_ascii_case(&column.name))
                    .peekable();
                named.peek().is_some() && named.all(|input| input.id != column.id)
            })
            .map(|column| column.name.as_str())
            .collect();
        if aliases.is_empty() {
            return false;
        }
        let mut found = false;
        value.walk(&mut |visit| {
            if let Visit::Expr(expr) = visit
                && let ExprKind::Call { name, args, .. } = &expr.kind
                && let Some([single]) = name.parts()
                && self.is_aggregate(single, args.len())
            {
                for argument in args {
                    argument.walk(&mut |inner| {
                        if let Visit::Expr(inner) = inner
                            && let ExprKind::Column { name, .. } = &inner.kind
                            && let Some([part]) = name.parts()
                            && aliases.iter().any(|alias| alias.eq_ignore_ascii_case(part))
                        {
                            found = true;
                        }
                    });
                }
            }
        });
        found
    }

    fn grouped_key(
        &mut self,
        item: &SortItem,
        columns: &[OutputItem],
        above: &Above<'_>,
        project: &mut Vec<ProjectItem>,
    ) -> Result<SortKey, Error> {
        let sorts = self.inputs.dialect.sorts();
        let (ascending, nulls_first) = self.direction(item);
        let ordinal = if let ExprKind::Literal { value } = &item.value.kind {
            sorts.ordinal(value, self.inputs.settings)
        } else {
            None
        };
        let (value, shape) = if let Some(position) = ordinal {
            let found = usize::try_from(position)
                .ok()
                .and_then(|position| position.checked_sub(1))
                .and_then(|at| columns.get(at));
            let Some(column) = found else {
                return Err(self.place(
                    sorts.out_of_range(position, columns.len()),
                    &item.value.origin,
                ));
            };
            (
                Bound::Column(Reference {
                    id: column.id,
                    data_type: column.data_type.clone(),
                    nullable: column.nullable,
                }),
                Shape::Column(column.name.clone()),
            )
        } else {
            if above.having && self.shadowed(&item.value, columns, &above.entries) {
                return Err(self.refuse(
                    &Unsupported::Expression(
                        "an aggregate in ORDER BY over a HAVING that names a select alias",
                    ),
                    &item.value.origin,
                ));
            }
            let held = if above.lifted != Lift::Nothing || above.windowed {
                self.collected.take()
            } else {
                None
            };
            let outer = self.misplaced.replace(Misplaced::SortOverHaving);
            let value = self.above(
                &item.value,
                columns,
                above,
                project,
                if above.windowed {
                    &[HavingSource::Output]
                } else {
                    &[HavingSource::Output, HavingSource::Input]
                },
            );
            self.misplaced = outer;
            if held.is_some() {
                self.collected = held;
            }
            let value = match value {
                Err(error)
                    if above.lifted == Lift::Unsure
                        && error.condition() == Condition::UnsupportedExprForOperator =>
                {
                    return Err(self.refuse(
                        &Unsupported::Expression(
                            "an aggregate in ORDER BY over a HAVING that may hide one",
                        ),
                        &item.value.origin,
                    ));
                }
                other => other?,
            };
            if hides_key(&value, above, &project[..columns.len()]) {
                return Err(self.refuse(
                    &Unsupported::GroupKey(
                        "a GROUP BY key expression in ORDER BY over a HAVING that the select list does not show",
                    ),
                    &item.value.origin,
                ));
            }
            let shape = Shape::Column(String::new());
            (value, shape)
        };
        let sql = self.sql_of(&shape).unwrap_or_default();
        sorts
            .orderable(&value.data_type(), &sql, ascending, nulls_first)
            .map_err(|error| self.place(error, &item.value.origin))?;
        Ok(SortKey {
            value,
            ascending,
            nulls_first,
        })
    }
}
