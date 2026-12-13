use repark_error::Error;
use repark_function_api::{MAX_ARGUMENTS, Written as Argument};
use repark_plan_logical::{
    DependentJoin, DependentKind, ElementAccess, Expr as Bound, Filter, JoinKind, Plan, Subquery,
};
use repark_plan_spec::{
    Cte, Expr, ExprKind, FilterClause, JoinCondition, JoinKind as Written, Name, Origin, Relation,
    RelationKind, Visit, Walk,
};
use repark_types::{DataType, Field, Scalar};

use crate::analyze::Binder;
use crate::generate::{GeneratorMode, in_or_exists, reads_a_column, scope_columns};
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
    if let RelationKind::Alias { input, columns, .. } = &right.kind {
        return subquery_reach(input, !columns.is_empty());
    }
    subquery_reach(right, false)
}

fn subquery_reach(query: &Relation, listed: bool) -> Option<Unsupported> {
    let mut open = vec![(query, listed)];
    while let Some((next, listed)) = open.pop() {
        if let Some(found) = side_reach(next, &mut open, listed) {
            return Some(found);
        }
    }
    None
}

fn side_reach<'q>(
    query: &'q Relation,
    open: &mut Vec<(&'q Relation, bool)>,
    listed: bool,
) -> Option<Unsupported> {
    let (current, around) = under_clauses(query);
    if let RelationKind::SetOperation { left, right, .. } = &current.kind {
        let named = relation_names(query);
        if around
            .into_iter()
            .any(|part| reads_outside(part, &named, false))
        {
            return Some(Unsupported::Lateral(
                "subquery with an outer reference in its HAVING or ORDER BY",
            ));
        }
        open.push((right, listed));
        open.push((left, listed));
        return None;
    }
    if let RelationKind::With { .. } = &current.kind {
        return Some(Unsupported::Lateral("subquery that starts with WITH"));
    }
    select_reach((query, current), around, open, listed)
}

fn under_clauses(query: &Relation) -> (&Relation, Vec<&dyn Walk>) {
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
    (current, around)
}

fn select_reach<'q>(
    (query, current): (&'q Relation, &'q Relation),
    around: Vec<&dyn Walk>,
    open: &mut Vec<(&'q Relation, bool)>,
    listed: bool,
) -> Option<Unsupported> {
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
    let single = matches!(from.kind, RelationKind::OneRow {});
    let named = relation_names(query);
    let outside = |part: &dyn Walk| reads_outside(part, &named, single);
    if grouping.is_some() && outside(items) {
        return Some(Unsupported::Lateral(
            "subquery with an outer reference in an aggregate query",
        ));
    }
    let star = |expr: &Expr| {
        matches!(&expr.kind, ExprKind::Star { qualifier, .. }
            if qualifier.first().is_some_and(|first| !named.contains(&first.to_lowercase())))
    };
    let bare = |expr: &Expr| {
        matches!(&expr.kind, ExprKind::Star { except, replace, plan_id, .. }
            if except.is_empty() && replace.is_empty() && plan_id.is_none())
    };
    if items
        .iter()
        .any(|item| (listed || !bare(item)) && found_in(item, &star))
    {
        return Some(Unsupported::Lateral(
            "subquery with an outer star in its select list",
        ));
    }
    let window = |expr: &Expr| matches!(expr.kind, ExprKind::Window { .. }) && outside(expr);
    if found_in(items, &window) {
        return Some(Unsupported::Lateral(
            "subquery with an outer reference in a window function",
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
    from_reach(from, &named, open)
}

fn derived(part: &Relation) -> bool {
    matches!(
        part.kind,
        RelationKind::Project { .. }
            | RelationKind::Aggregate { .. }
            | RelationKind::SetOperation { .. }
            | RelationKind::Sort { .. }
            | RelationKind::Limit { .. }
            | RelationKind::Offset { .. }
            | RelationKind::Distinct { .. }
            | RelationKind::With { .. }
            | RelationKind::WindowDefinitions { .. }
            | RelationKind::Filter { .. }
    )
}

fn from_reach<'q>(
    from: &'q Relation,
    named: &[String],
    open: &mut Vec<(&'q Relation, bool)>,
) -> Option<Unsupported> {
    let outside = |part: &dyn Walk| reads_outside(part, named, false);
    let mut parts = vec![from];
    while let Some(part) = parts.pop() {
        if !outside(part) {
            continue;
        }
        if let RelationKind::Join {
            left,
            right,
            kind,
            condition,
            lateral,
        } = &part.kind
        {
            let what = if *lateral {
                (outside(right.as_ref()) || outside(condition))
                    .then_some("subquery with an outer reference in a nested LATERAL join")
            } else if matches!(kind, Written::RightOuter | Written::FullOuter) {
                Some("subquery with an outer reference in a right or full join")
            } else if !matches!(kind, Written::Inner | Written::Cross) && outside(right.as_ref()) {
                Some(
                    "subquery with an outer reference on the inner side of an outer, semi or anti join",
                )
            } else {
                None
            };
            if let Some(what) = what {
                return Some(Unsupported::Lateral(what));
            }
            parts.push(left);
            parts.push(right);
        } else if let RelationKind::Alias { input, columns, .. } = &part.kind
            && derived(input)
        {
            open.push((input, !columns.is_empty()));
        } else if derived(part) {
            open.push((part, false));
        } else {
            return Some(Unsupported::Lateral(
                "subquery with an outer reference in a table function or VALUES in its FROM",
            ));
        }
    }
    None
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

fn found_in(part: &dyn Walk, test: &dyn Fn(&Expr) -> bool) -> bool {
    let mut found = false;
    part.walk(&mut |visit| {
        if let Visit::Expr(expr) = visit
            && test(expr)
        {
            found = true;
        }
    });
    found
}

fn holds_a_window(args: &[Expr]) -> bool {
    let window = |expr: &Expr| matches!(expr.kind, ExprKind::Window { .. });
    args.iter().any(|arg| found_in(arg, &window))
}

fn holds(data_type: &DataType, kind: fn(&DataType) -> bool) -> bool {
    let mut open = vec![data_type];
    while let Some(next) = open.pop() {
        if kind(next) {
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

pub(crate) fn holds_a_map(data_type: &DataType) -> bool {
    holds(data_type, |found| matches!(found, DataType::Map { .. }))
}

fn unordered(data_type: &DataType) -> bool {
    holds(data_type, |found| {
        matches!(
            found,
            DataType::Map { .. } | DataType::Variant | DataType::CalendarInterval
        )
    })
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

fn one_row(plan: &Plan) -> bool {
    let mut node = plan;
    if let Plan::Project(project) = node {
        node = &project.input;
    }
    if let Plan::Generate(generate) = node {
        node = &generate.input;
    }
    no_from(node)
}

fn no_from(plan: &Plan) -> bool {
    matches!(plan, Plan::Values(values) if values.columns.is_empty() && values.rows.len() == 1)
}

fn pulled_out(access: &ElementAccess, level: u32) -> bool {
    matches!(access.input.as_ref(), Bound::Outer(found)
        if found.depth == level && matches!(found.data_type, DataType::Map { .. }))
        && reachable(vec![access.key.as_ref()])
            .into_iter()
            .all(|found| {
                matches!(
                    found,
                    Bound::Literal(_) | Bound::Outer(_) | Bound::Cast(_) | Bound::Call(_)
                )
            })
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Lift {
    Never,
    OuterOnly,
    Always,
}

fn lift_below(node: &Plan, lift: Lift, expression: bool) -> Lift {
    match node {
        Plan::Project(_) | Plan::Filter(_) | Plan::Sort(_) | Plan::Generate(_) => lift,
        Plan::Limit(_) | Plan::Window(_) => lift.min(Lift::OuterOnly),
        Plan::Aggregate(_) if expression => lift.min(Lift::OuterOnly),
        Plan::Scan(_)
        | Plan::Values(_)
        | Plan::Join(_)
        | Plan::DependentJoin(_)
        | Plan::Aggregate(_)
        | Plan::SetOperation(_) => Lift::Never,
    }
}

fn lifted(node: &Plan, lift: Lift) -> bool {
    let Plan::Filter(filter) = node else {
        return false;
    };
    lift == Lift::Always
        || (lift == Lift::OuterOnly
            && !reachable(vec![&filter.condition])
                .into_iter()
                .any(|found| matches!(found, Bound::Column(_))))
}

pub(crate) fn unordered_outer(plan: &Plan, expression: bool) -> Option<&DataType> {
    let mut nodes = vec![(plan, 1, Lift::Always)];
    while let Some((node, level, lift)) = nodes.pop() {
        let mut open = if lifted(node, lift) {
            Vec::new()
        } else {
            node.expressions()
        };
        while let Some(next) = open.pop() {
            if let Some(nested) = next.subquery_plan() {
                nodes.push((nested, level + 1, Lift::Never));
            }
            let read = if let Bound::Outer(found) = next
                && found.depth == level
            {
                &found.data_type
            } else if let Bound::Element(access) = next
                && pulled_out(access, level)
            {
                &access.data_type
            } else {
                open.extend(next.children());
                continue;
            };
            if unordered(read) {
                return Some(read);
            }
        }
        let inner = if let Plan::DependentJoin(join) = node {
            Some(join.inner.as_ref())
        } else {
            None
        };
        nodes.extend(node.inputs().into_iter().map(|input| {
            let crossed = inner.is_some_and(|inner| std::ptr::eq(inner, input));
            (
                input,
                level + u32::from(crossed),
                lift_below(node, lift, expression),
            )
        }));
    }
    None
}

pub(crate) fn planned(plan: &Plan) -> Vec<&Bound> {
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

pub(crate) fn generates_from_outer(plan: &Plan, over_a_relation: bool) -> bool {
    let mut open = vec![plan];
    while let Some(node) = open.pop() {
        if let Plan::Generate(found) = node
            && !(over_a_relation && no_from(&found.input))
            && reachable(found.call.arguments.iter().collect())
                .into_iter()
                .any(|expr| matches!(expr, Bound::Outer(_)))
        {
            return true;
        }
        open.extend(node.inputs());
    }
    false
}

pub(crate) fn correlated(found: &Subquery) -> bool {
    !found.correlation.is_empty()
}

pub(crate) fn holds_subquery(mut open: Vec<&Bound>, wanted: fn(&Subquery) -> bool) -> bool {
    while let Some(next) = open.pop() {
        if let Bound::Subquery(found) = next
            && wanted(found)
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
        let mode = GeneratorMode::lateral(left_outer);
        let generated = self.generated_call(call.origin, single, call.args, &stack, &[], mode)?;
        self.lateral_arguments(call.origin, generated.call.arguments.iter().collect(), true)?;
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
        if left_outer && generates_from_outer(&output.plan, false) {
            let what = Unsupported::Lateral(
                "subquery with a generator over an outer reference under a left join",
            );
            return Err(self.refuse(&what, &query.origin));
        }
        if generates_from_outer(&output.plan, true) {
            let what = Unsupported::Lateral("subquery with a generator over an outer reference");
            return Err(self.refuse(&what, &query.origin));
        }
        if reachable(planned(&output.plan))
            .into_iter()
            .any(|found| self.per_row(found))
        {
            let what = Unsupported::Lateral("subquery that is not deterministic");
            return Err(self.refuse(&what, &query.origin));
        }
        if (on.is_some() || !one_row(&output.plan))
            && let Some(read) = unordered_outer(&output.plan, false)
        {
            let what = Unsupported::Lateral(if holds_a_map(read) {
                "subquery with an outer reference of a map type"
            } else {
                "subquery with an outer reference of a variant or calendar interval type"
            });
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
        self.lateral_arguments(&sides[1].origin, planned(&right.plan), false)?;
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

    fn lateral_arguments(
        &self,
        origin: &Origin,
        arguments: Vec<&Bound>,
        generator: bool,
    ) -> Result<(), Error> {
        let correlated = holds_subquery(arguments.clone(), correlated);
        let predicate = generator && holds_subquery(arguments.clone(), in_or_exists);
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
        if predicate {
            let what = Unsupported::Lateral("function over an IN or EXISTS subquery");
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
