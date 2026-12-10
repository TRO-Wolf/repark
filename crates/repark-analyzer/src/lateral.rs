use repark_error::Error;
use repark_function_api::{MAX_ARGUMENTS, Written as Argument};
use repark_plan_logical::{DependentJoin, DependentKind, Expr as Bound, Filter, JoinKind, Plan};
use repark_plan_spec::{
    Cte, Expr, ExprKind, FilterClause, JoinCondition, JoinKind as Written, Name, Origin, Relation,
    RelationKind, Visit, Walk,
};
use repark_types::{DataType, Field, Scalar};

use crate::analyze::Binder;
use crate::generate::{reads_a_column, scope_columns};
use crate::join::{joined, nulled};
use crate::relation::{From, entries_of, stack_of};
use crate::rules::{GeneratorPlace, GeneratorRefusal, TableFunction, WindowPlace};
use crate::scope::{Entry, ScopeStack, Sees};
use crate::unsupported::Unsupported;

struct Called<'q> {
    origin: &'q Origin,
    name: &'q Name,
    args: &'q [Expr],
    alias: Option<&'q String>,
    renames: &'q [String],
}

fn called(right: &Relation) -> Option<Called<'_>> {
    if let RelationKind::Function { name, args } = &right.kind {
        return Some(Called {
            origin: &right.origin,
            name,
            args,
            alias: None,
            renames: &[],
        });
    }
    if let RelationKind::Alias {
        input,
        name: alias,
        columns,
        ..
    } = &right.kind
        && let RelationKind::Function { name, args } = &input.kind
    {
        return Some(Called {
            origin: &input.origin,
            name,
            args,
            alias: Some(alias),
            renames: columns,
        });
    }
    None
}

pub(crate) fn lateral_reach(right: &Relation) -> Option<Unsupported> {
    if called(right).is_some() {
        return None;
    }
    if let RelationKind::Alias { input, .. } = &right.kind {
        return subquery_reach(input);
    }
    subquery_reach(right)
}

fn subquery_reach(query: &Relation) -> Option<Unsupported> {
    let mut current = query;
    let mut around: Vec<&dyn Walk> = Vec::new();
    loop {
        if let RelationKind::Sort { input, order, .. } = &current.kind {
            around.push(order);
            current = input;
        } else if let RelationKind::Filter {
            input,
            condition,
            clause: FilterClause::Having,
        } = &current.kind
        {
            around.push(condition);
            current = input;
        } else if let RelationKind::Limit { input, .. }
        | RelationKind::Offset { input, .. }
        | RelationKind::Distinct { input, .. }
        | RelationKind::WindowDefinitions { input, .. } = &current.kind
        {
            current = input;
        } else {
            break;
        }
    }
    if let RelationKind::SetOperation { .. } = &current.kind {
        return Some(Unsupported::Lateral("subquery over a set operation"));
    }
    if let RelationKind::With { .. } = &current.kind {
        return Some(Unsupported::Lateral("subquery that starts with WITH"));
    }
    let (input, items, grouping) = if let RelationKind::Project { input, items } = &current.kind {
        (input, items, None)
    } else if let RelationKind::Aggregate {
        input,
        grouping,
        items,
    } = &current.kind
    {
        (input, items, Some(grouping))
    } else {
        return Some(Unsupported::LateralSubquery);
    };
    let from = if let RelationKind::Filter {
        input,
        clause: FilterClause::Where,
        ..
    } = &input.kind
    {
        input
    } else {
        input
    };
    let open = matches!(from.kind, RelationKind::OneRow {});
    let named = relation_names(query);
    let outside = |part: &dyn Walk| reads_outside(part, &named, open);
    if outside(items) {
        return Some(Unsupported::Lateral(
            "subquery with an outer reference in its select list",
        ));
    }
    if grouping.is_some_and(|keys| outside(keys)) {
        return Some(Unsupported::Lateral(
            "subquery with an outer reference in its GROUP BY",
        ));
    }
    if around.into_iter().any(outside) {
        return Some(Unsupported::Lateral(
            "subquery with an outer reference in its HAVING or ORDER BY",
        ));
    }
    outside(from.as_ref()).then_some(Unsupported::Lateral(
        "subquery with an outer reference in its FROM",
    ))
}

fn relation_names(query: &Relation) -> Vec<String> {
    let mut named = Vec::new();
    query.walk(&mut |visit| {
        if let Visit::Relation(found) = visit {
            if let RelationKind::Alias { name, .. } = &found.kind {
                named.push(name.to_lowercase());
            }
            if let RelationKind::Table { name, .. } = &found.kind
                && let Some(parts) = name.parts()
                && let Some(last) = parts.last()
            {
                named.push(last.to_lowercase());
            }
        }
    });
    named
}

fn reads_outside(part: &dyn Walk, named: &[String], open: bool) -> bool {
    let foreign = |parts: &[String], qualified: bool| {
        open || (qualified
            && parts
                .first()
                .is_some_and(|first| !named.contains(&first.to_lowercase())))
    };
    let mut found = false;
    part.walk(&mut |visit| {
        if let Visit::Expr(expr) = visit {
            if let ExprKind::Column { name, .. } = &expr.kind
                && let Some(parts) = name.parts()
                && foreign(parts, parts.len() > 1)
            {
                found = true;
            }
            if let ExprKind::Star { qualifier, .. } = &expr.kind
                && foreign(qualifier, !qualifier.is_empty())
            {
                found = true;
            }
        }
    });
    found
}

fn holds_a_window(args: &[Expr]) -> bool {
    let mut found = false;
    for arg in args {
        arg.walk(&mut |visit| {
            if let Visit::Expr(expr) = visit
                && matches!(expr.kind, ExprKind::Window { .. })
            {
                found = true;
            }
        });
    }
    found
}

fn holds_a_map(data_type: &DataType) -> bool {
    let mut open = vec![data_type];
    while let Some(next) = open.pop() {
        if let DataType::Map { .. } = next {
            return true;
        }
        if let DataType::Array { element, .. } = next {
            open.push(element);
        }
        if let DataType::Struct(fields) = next {
            open.extend(fields.iter().map(Field::data_type));
        }
    }
    false
}

fn reads_a_map(arguments: &[Bound]) -> bool {
    let mut open: Vec<&Bound> = arguments.iter().collect();
    while let Some(next) = open.pop() {
        if let Bound::Column(found) = next
            && holds_a_map(&found.data_type)
        {
            return true;
        }
        open.extend(next.children());
    }
    false
}

fn planned(plan: &Plan) -> Vec<&Bound> {
    let mut found = Vec::new();
    let mut open = vec![plan];
    while let Some(node) = open.pop() {
        found.extend(node.expressions());
        open.extend(node.inputs());
    }
    found
}

fn reachable(mut open: Vec<&Bound>) -> Vec<&Bound> {
    let mut found = Vec::new();
    while let Some(next) = open.pop() {
        if let Some(plan) = next.subquery_plan() {
            open.extend(planned(plan));
        }
        open.extend(next.children());
        found.push(next);
    }
    found
}

fn correlated_subquery(mut open: Vec<&Bound>) -> bool {
    while let Some(next) = open.pop() {
        if let Bound::Subquery(found) = next
            && !found.correlation.is_empty()
        {
            return true;
        }
        open.extend(next.children());
    }
    false
}

impl Binder<'_> {
    pub(crate) fn lateral_join<'q>(
        &mut self,
        origin: &Origin,
        sides: [&'q Relation; 2],
        written: &Written,
        condition: &'q JoinCondition,
        ctes: &[&'q Cte],
    ) -> Result<From, Error> {
        let left_outer = match written {
            Written::Inner | Written::Cross => false,
            Written::LeftOuter => true,
            Written::RightOuter | Written::FullOuter | Written::LeftSemi | Written::LeftAnti => {
                return Err(self.refuse(&Unsupported::Lateral("join of another kind"), origin));
            }
        };
        let on = self.lateral_on(origin, condition)?;
        let Some(call) = called(sides[1]) else {
            return self.lateral_subquery(sides, left_outer, on, ctes);
        };
        let Some([single]) = call.name.parts() else {
            return Err(self.refuse(&Unsupported::CallForm("a qualified name"), call.origin));
        };
        let rules = self.inputs.dialect.generators();
        let Some(kind) = rules.table_function(single) else {
            let held = call.args.len() <= MAX_ARGUMENTS
                && self
                    .inputs
                    .functions
                    .resolve(single, &vec![Argument::Positional; call.args.len()])
                    .is_ok();
            if !held {
                let what = Unsupported::UnknownFunction(single.clone());
                return Err(self.refuse(&what, call.origin));
            }
            let refusal = GeneratorRefusal::NotTableFunction { name: single };
            return Err(self.place(rules.refuse(&refusal), call.origin));
        };
        let correlated = reads_a_column(call.args);
        let range = matches!(kind, TableFunction::Range);
        if range && correlated {
            let what = Unsupported::Lateral("range that reads a column");
            return Err(self.refuse(&what, call.origin));
        }
        if range || (on.is_some() && !correlated) {
            return self.lateral_plain(sides, left_outer, on, ctes);
        }
        if left_outer && on.is_none() {
            let what = Unsupported::Lateral("left join without a condition");
            return Err(self.refuse(&what, origin));
        }
        if !self.is_generator(single, call.args.len()) {
            let what = Unsupported::UnknownFunction(single.clone());
            return Err(self.refuse(&what, call.origin));
        }
        if holds_a_window(call.args) {
            let what = Unsupported::Expression("a window function in a generator argument");
            return Err(self.refuse(&what, call.origin));
        }
        let from = self.source(sides[0], ctes)?;
        let stack = stack_of(from.entries);
        let generated =
            self.generated_call(call.origin, single, call.args, &stack, &[], left_outer)?;
        self.lateral_arguments(call.origin, generated.call.arguments.iter().collect())?;
        if !call.renames.is_empty() && call.renames.len() != generated.columns.len() {
            let refusal = GeneratorRefusal::TableAliases {
                name: single,
                expected: generated.columns.len(),
                found: call.renames.len(),
            };
            return Err(self.place(rules.refuse(&refusal), call.origin));
        }
        let mut entries = entries_of(stack);
        entries.push(Entry {
            qualifiers: self.qualified(call.alias),
            columns: scope_columns(&generated.columns, call.renames),
            sees: Sees::ALL,
        });
        let Some(on) = on else {
            return Ok(From {
                plan: generated.over(from.plan),
                entries,
            });
        };
        if reads_a_map(&generated.call.arguments) {
            let what = Unsupported::Lateral("join with a condition over a map argument");
            return Err(self.refuse(&what, call.origin));
        }
        let stack = stack_of(entries);
        let bound = self.lateral_condition(on, &stack)?;
        let entries = entries_of(stack);
        let plan = generated.over(from.plan);
        if left_outer {
            if !matches!(bound, Bound::Literal(Scalar::Boolean(true))) {
                let what = Unsupported::Lateral("left join with a condition other than TRUE");
                return Err(self.refuse(&what, &on.origin));
            }
            return Ok(From { plan, entries });
        }
        Ok(From {
            plan: Plan::Filter(Filter {
                input: Box::new(plan),
                condition: bound,
            }),
            entries,
        })
    }

    fn lateral_subquery<'q>(
        &mut self,
        sides: [&'q Relation; 2],
        left_outer: bool,
        on: Option<&Expr>,
        ctes: &[&'q Cte],
    ) -> Result<From, Error> {
        let (query, alias, renames) = if let RelationKind::Alias {
            input,
            name,
            columns,
            ..
        } = &sides[1].kind
        {
            (input.as_ref(), Some(name), columns.as_slice())
        } else {
            (sides[1], None, &[][..])
        };
        let left = self.source(sides[0], ctes)?;
        let stack = stack_of(left.entries);
        let (output, correlation) = self.lateral_inner(query, &stack)?;
        if reachable(planned(&output.plan))
            .into_iter()
            .any(|found| self.per_row(found))
        {
            let what = Unsupported::Lateral("subquery that is not deterministic");
            return Err(self.refuse(&what, &query.origin));
        }
        let mut entry = self.derived_entry(&output.columns, alias, renames, &query.origin)?;
        let mut entries = entries_of(stack);
        let condition = match on {
            Some(on) => {
                let mut both = entries.clone();
                both.push(entry.clone());
                Some(self.lateral_condition(on, &stack_of(both))?)
            }
            None => None,
        };
        let kind = if left_outer {
            nulled(std::slice::from_mut(&mut entry));
            DependentKind::Left
        } else {
            DependentKind::Inner
        };
        entries.push(entry);
        Ok(From {
            plan: Plan::DependentJoin(DependentJoin {
                outer: Box::new(left.plan),
                inner: Box::new(output.plan),
                kind,
                condition,
                correlation,
            }),
            entries,
        })
    }

    fn lateral_on<'q>(
        &mut self,
        origin: &Origin,
        condition: &'q JoinCondition,
    ) -> Result<Option<&'q Expr>, Error> {
        match condition {
            JoinCondition::Absent => Ok(None),
            JoinCondition::On { condition } => Ok(Some(condition)),
            JoinCondition::Using { .. } | JoinCondition::Natural => {
                let what = Unsupported::Lateral("join with USING or NATURAL");
                Err(self.refuse(&what, origin))
            }
        }
    }

    fn lateral_plain<'q>(
        &mut self,
        sides: [&'q Relation; 2],
        left_outer: bool,
        on: Option<&Expr>,
        ctes: &[&'q Cte],
    ) -> Result<From, Error> {
        let left = self.source(sides[0], ctes)?;
        let right = self.source(sides[1], ctes)?;
        self.lateral_arguments(&sides[1].origin, planned(&right.plan))?;
        let kind = if left_outer {
            JoinKind::Left
        } else {
            JoinKind::Inner
        };
        let Some(on) = on else {
            return Ok(joined(left, right, kind, None));
        };
        let mut both = left.entries.clone();
        both.extend(right.entries.iter().cloned());
        let condition = self.lateral_condition(on, &stack_of(both))?;
        Ok(joined(left, right, kind, Some(condition)))
    }

    fn lateral_arguments(&self, origin: &Origin, arguments: Vec<&Bound>) -> Result<(), Error> {
        let correlated = correlated_subquery(arguments.clone());
        if reachable(arguments)
            .into_iter()
            .any(|found| self.per_row(found))
        {
            let what = Unsupported::Lateral("function over a non-deterministic argument");
            return Err(self.refuse(&what, origin));
        }
        if correlated {
            let what = Unsupported::Lateral("function over a correlated subquery");
            return Err(self.refuse(&what, origin));
        }
        Ok(())
    }

    fn lateral_condition(&mut self, condition: &Expr, stack: &ScopeStack) -> Result<Bound, Error> {
        let window = self.window_place.replace(WindowPlace::Join);
        let place = self.generator_place.replace(GeneratorPlace::Join);
        let bound = self.expr(condition, stack);
        self.generator_place = place;
        self.window_place = window;
        let bound = bound?;
        if bound.expr.data_type() != DataType::Boolean {
            let what = Unsupported::Lateral("join with a condition that is no boolean");
            return Err(self.refuse(&what, &condition.origin));
        }
        if self.per_row(&bound.expr) {
            let what = Unsupported::Lateral("join with a condition that is not deterministic");
            return Err(self.refuse(&what, &condition.origin));
        }
        Ok(bound.expr)
    }
}
