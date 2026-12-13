use repark_error::{Condition, Error};
use repark_function_api::Determinism;
use repark_plan_logical::{
    Aggregate, AggregateCall, AggregateDef, ColumnId, Expr as Bound, Filter, Grouping, Plan,
    Project, ProjectItem, Reference, Sort, SubqueryKind, WindowCall, WindowDef, WindowFunction,
};
use repark_plan_spec::{
    Cte, Expr, ExprKind, FilterClause, Origin, Relation, RelationKind, SortItem, Visit, Walk,
};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::output::Shape;
use crate::relation::{Output, OutputItem, stack_of};
use crate::rules::{GroupSource, Misplaced, Offending};
use crate::scope::{Entry, ScopeStack};
use crate::unsupported::Unsupported;

mod above;
mod canon;
pub(crate) mod grouping;
mod lateral;
mod qualify;
mod sets;

pub(crate) use above::{Above, Lift, hides_key};
pub(crate) use lateral::Slot;
pub(crate) use qualify::qualified;

pub(crate) struct Grouped<'q> {
    pub input: &'q Relation,
    pub keys: Option<&'q [Expr]>,
    pub items: &'q [Expr],
    pub having: Option<&'q Expr>,
}

struct Item {
    value: Bound,
    name: String,
    origin: Origin,
    lateral: bool,
}

type Regrouped = (Vec<ProjectItem>, Vec<OutputItem>, Vec<Vec<ProjectItem>>);

pub(crate) struct Keyed {
    value: Bound,
    item: ProjectItem,
    varies: bool,
    canon: &'static crate::rules::Canonical,
}

fn reference(column: &repark_plan_logical::Column) -> Reference {
    Reference {
        id: column.id,
        data_type: column.data_type.clone(),
        nullable: column.nullable,
    }
}

fn uses(expr: &Bound, ids: &[ColumnId]) -> bool {
    let mut pending = vec![expr];
    while let Some(current) = pending.pop() {
        if let Bound::Column(found) = current
            && ids.contains(&found.id)
        {
            return true;
        }
        pending.extend(current.children());
    }
    false
}

fn regroup(expr: &mut Bound, keys: &[Keyed], made: &[ColumnId]) -> Result<(), Reference> {
    if let Some(key) = keys
        .iter()
        .find(|key| !key.varies && canon::same(&key.value, expr, key.canon))
    {
        *expr = match &key.item {
            ProjectItem::Keep(kept) => Bound::Column(kept.clone()),
            ProjectItem::Define(definition) => Bound::Column(reference(&definition.column)),
        };
        return Ok(());
    }
    match expr {
        Bound::Column(found) if made.contains(&found.id) => Ok(()),
        Bound::Column(found) => Err(found.clone()),
        Bound::Subquery(subquery) => match &mut subquery.kind {
            SubqueryKind::In { values } => values
                .iter_mut()
                .try_for_each(|value| regroup(value, keys, made)),
            SubqueryKind::Scalar | SubqueryKind::Exists | SubqueryKind::Quantified { .. } => Ok(()),
        },
        Bound::Literal(_) | Bound::Outer(_) | Bound::Variable(_) => Ok(()),
        Bound::Lambda(lambda) => regroup(&mut lambda.body, keys, made),
        Bound::Call(call) => call
            .arguments
            .iter_mut()
            .try_for_each(|argument| regroup(argument, keys, made)),
        Bound::Cast(cast) => regroup(&mut cast.input, keys, made),
        Bound::Field(access) => regroup(&mut access.input, keys, made),
        Bound::Element(access) => {
            regroup(&mut access.input, keys, made)?;
            regroup(&mut access.key, keys, made)
        }
        Bound::Case(case) => {
            for branch in &mut case.branches {
                regroup(&mut branch.condition, keys, made)?;
                regroup(&mut branch.value, keys, made)?;
            }
            match &mut case.otherwise {
                Some(otherwise) => regroup(otherwise, keys, made),
                None => Ok(()),
            }
        }
    }
}

fn regroup_window(
    call: &mut WindowCall,
    keys: &[Keyed],
    made: &[ColumnId],
) -> Result<(), Reference> {
    match &mut call.function {
        WindowFunction::Aggregate(aggregate) => {
            for argument in &mut aggregate.arguments {
                regroup(argument, keys, made)?;
            }
        }
        WindowFunction::Window(function) => {
            for argument in &mut function.arguments {
                regroup(argument, keys, made)?;
            }
        }
    }
    for value in &mut call.partition {
        regroup(value, keys, made)?;
    }
    for key in &mut call.order {
        regroup(&mut key.value, keys, made)?;
    }
    Ok(())
}

impl Binder<'_> {
    pub(crate) fn grouped_shape<'q>(&self, relation: &'q Relation) -> Option<Grouped<'q>> {
        if let RelationKind::Aggregate {
            input,
            grouping,
            items,
        } = &relation.kind
        {
            return Some(Grouped {
                input,
                keys: Some(grouping),
                items,
                having: None,
            });
        }
        if let RelationKind::Filter {
            input,
            condition,
            clause: FilterClause::Having,
        } = &relation.kind
            && let RelationKind::Aggregate {
                input,
                grouping,
                items,
            } = &input.kind
        {
            return Some(Grouped {
                input,
                keys: (!grouping.is_empty()).then_some(grouping.as_slice()),
                items,
                having: Some(condition),
            });
        }
        if let RelationKind::Project { input, items } = &relation.kind
            && self.holds_aggregate(items)
        {
            return Some(Grouped {
                input,
                keys: None,
                items,
                having: None,
            });
        }
        None
    }

    fn holds_aggregate(&self, items: &[Expr]) -> bool {
        let mut found = false;
        let mut framed: Vec<*const Expr> = Vec::new();
        for item in items {
            item.walk(&mut |visit| {
                if let Visit::Expr(expr) = visit {
                    if let ExprKind::Window { function, .. } = &expr.kind {
                        framed.push(std::ptr::from_ref(function.as_ref()));
                    }
                    if let ExprKind::ScalarSubquery { query }
                    | ExprKind::Exists { query }
                    | ExprKind::InSubquery { query, .. } = &expr.kind
                    {
                        query.walk(&mut |inner| {
                            if let Visit::Expr(inner) = inner {
                                framed.push(std::ptr::from_ref(inner));
                            }
                        });
                    }
                    if let ExprKind::Call { name, args, .. } = &expr.kind
                        && let Some([single]) = name.parts()
                        && !framed.contains(&std::ptr::from_ref(expr))
                        && self.is_aggregate(single, args.len())
                    {
                        found = true;
                    }
                }
            });
        }
        found
    }

    pub(crate) fn aggregate(
        &mut self,
        origin: &Origin,
        name: &str,
        args: &[&Expr],
        distinct: bool,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let Some(mut defs) = self.collected.take() else {
            if self.misplaced.is_some()
                && let Some(span) = origin.span()
                && self.stand_ins.contains(&(span.start, span.stop))
            {
                let null = repark_types::Scalar::Null(repark_types::DataType::Null);
                return Ok(Typed {
                    expr: Bound::Literal(null.clone()),
                    shape: crate::output::Shape::Literal(null),
                });
            }
            return Err(match self.misplaced {
                Some(place) => {
                    let offending = self.offending(origin, name, args, distinct, stack);
                    let rules = self.inputs.dialect.aggregates();
                    self.place(rules.misplaced(place, &offending), origin)
                }
                None => self.refuse(&Unsupported::FunctionKind(name.to_string()), origin),
            });
        };
        let outer = self.misplaced.replace(Misplaced::Nested);
        let outer_windows = self.windows.take();
        let bound = self.aggregate_bound(origin, name, args, distinct, stack, false);
        self.windows = outer_windows;
        self.misplaced = outer;
        let result = bound.map(|(call, shape, data_type, nullable)| {
            let found = defs
                .iter()
                .find(|def| def.call == call)
                .map(|def| def.column.clone());
            let column = found.unwrap_or_else(|| {
                let label = self.sql_of(&shape).unwrap_or_else(|| name.to_string());
                let column = self.ids.column(&label, data_type, nullable);
                defs.push(AggregateDef {
                    column: column.clone(),
                    call,
                });
                column
            });
            Typed {
                expr: Bound::Column(reference(&column)),
                shape,
            }
        });
        self.collected = Some(defs);
        result
    }

    pub(crate) fn aggregate_bound(
        &mut self,
        origin: &Origin,
        name: &str,
        args: &[&Expr],
        distinct: bool,
        stack: &ScopeStack,
        windowed: bool,
    ) -> Result<(AggregateCall, Shape, DataType, bool), Error> {
        let declaration = self.declared_any(origin, name, args.len())?;
        let input = self.aggregate_input.take();
        let outer = if input.is_some() {
            self.fallbacks.take()
        } else {
            None
        };
        let used = input.as_ref().unwrap_or(stack);
        let mut given = Vec::with_capacity(args.len());
        let mut failed = None;
        for arg in args {
            match self.expr(arg, used) {
                Ok(typed) => given.push(typed),
                Err(error) => {
                    failed = Some(error);
                    break;
                }
            }
        }
        if input.is_some() {
            self.fallbacks = outer;
        }
        self.aggregate_input = input;
        if let Some(error) = failed {
            return Err(error);
        }
        let typed = self.call_typed(origin, declaration, given, None)?;
        let (data_type, nullable) = (typed.expr.data_type(), typed.expr.nullable());
        let Bound::Call(call) = typed.expr else {
            return Err(self.refuse(&Unsupported::Aggregate, origin));
        };
        let count = if let Shape::Call { arguments, .. } = &typed.shape {
            arguments.len()
        } else {
            args.len()
        };
        let shape = match (
            self.inputs.dialect.aggregates().spelled(name, count),
            typed.shape,
        ) {
            (
                Some((shown, count)),
                Shape::Call {
                    function,
                    arguments,
                    ..
                },
            ) => Shape::Call {
                function,
                arguments,
                spelled: Some(crate::call::template(&shown, count)),
            },
            (_, shape) => shape,
        };
        let shape = if distinct {
            crate::call::distinct_shape(shape)
        } else {
            shape
        };
        if !windowed && call.arguments.iter().any(|argument| self.per_row(argument)) {
            let offending = Offending {
                sql: self.sql_of(&shape),
                ..Offending::default()
            };
            let rules = self.inputs.dialect.aggregates();
            return Err(self.place(
                rules.misplaced(Misplaced::Nondeterministic, &offending),
                origin,
            ));
        }
        let call = AggregateCall {
            signature: call.signature,
            arguments: call.arguments,
            distinct,
            filter: None,
            order: Vec::new(),
        };
        Ok((call, shape, data_type, nullable))
    }

    pub(crate) fn grouped<'q>(
        &mut self,
        grouped: &Grouped<'q>,
        order: &[SortItem],
        ctes: &[&'q Cte],
    ) -> Result<Output, Error> {
        let lambda = grouped
            .keys
            .into_iter()
            .flatten()
            .chain(grouped.items.iter())
            .chain(grouped.having)
            .chain(order.iter().map(|item| &item.value))
            .find_map(|expr| self.lambda_outside_aggregate(expr));
        if let Some(origin) = lambda {
            return Err(self.refuse(&crate::lambda::GROUPED, &origin));
        }
        let outer = std::mem::take(&mut self.aliases);
        let saved = (
            self.collected.take(),
            self.misplaced.take(),
            self.asks.take(),
        );
        let laterals = (
            self.laterals.take(),
            std::mem::take(&mut self.lateral_reads),
        );
        let result = self.grouped_here(grouped, order, ctes);
        let read = std::mem::replace(&mut self.lateral_reads, laterals.1) > 0;
        self.laterals = laterals.0;
        (self.collected, self.misplaced, self.asks) = saved;
        self.aliases = outer;
        match result {
            Err(error) if read && error.condition() != Condition::ReparkNotSupportedYet => {
                let what = Unsupported::LateralAliasIn("in an aggregate query the engine refuses");
                Err(self.refuse(&what, &grouped.input.origin))
            }
            other => other,
        }
    }

    fn grouped_here<'q>(
        &mut self,
        grouped: &Grouped<'q>,
        order: &[SortItem],
        ctes: &[&'q Cte],
    ) -> Result<Output, Error> {
        let from = self.source(grouped.input, ctes)?;
        let stack = stack_of(from.entries.clone());
        (self.collected, self.asks) = (Some(Vec::new()), Some(grouping::Asks::default()));
        let outer_windows = self.windows.replace(Vec::new());
        let items = self.grouped_items(grouped.items, &stack);
        let mut windows = std::mem::replace(&mut self.windows, outer_windows).unwrap_or_default();
        let (items, slots) = items?;
        let defs = self.collected.take().unwrap_or_default();
        let mut made: Vec<ColumnId> = defs.iter().map(|def| def.column.id).collect();
        made.extend(self.asked());
        self.misplaced = Some(Misplaced::Grouping);
        let (keys, grouping) = match grouped.keys {
            Some(keys) => self.keys_and_sets(keys, grouped.items, &items, &made, &stack)?,
            None => (Vec::new(), Grouping::Plain),
        };
        let origin = &grouped.input.origin;
        self.lateral_beside(
            made.len() > defs.len(),
            &grouping,
            !windows.is_empty(),
            origin,
        )?;
        let nulled = self.sets_nulled(&keys, &grouping, !windows.is_empty(), origin)?;
        self.misplaced = None;
        let rules = self.inputs.dialect.aggregates();
        if !windows.is_empty() && grouped.having.is_some() {
            let what = Unsupported::Expression("a window in a query with HAVING");
            return Err(self.refuse(&what, origin));
        }
        self.window_key(&keys, &windows, true, origin)?;
        for window in &mut windows {
            if let Err(missing) = regroup_window(&mut window.call, &keys, &made) {
                let sql = self.column_sql(&from.entries, missing.id);
                return Err(self.place(
                    rules.missing(&sql, grouped.keys.is_some()),
                    &grouped.input.origin,
                ));
            }
        }
        let listed = (items, &*slots, &*keys, &*windows, grouped.keys.is_some());
        let (mut project, mut columns, inner) = self.regrouped(listed, made, &from.entries)?;
        self.window_key(&keys, &windows, false, origin)?;
        self.collected = Some(defs);
        let mut above = Above {
            entries: from.entries,
            keys: &keys,
            grouped: grouped.keys.is_some(),
            having: grouped.having.is_some(),
            read: Vec::new(),
            lifted: Lift::Nothing,
            windowed: !windows.is_empty(),
        };
        let condition = self.having_lifted(grouped.having, &columns, &mut above, &mut project);
        let condition = self.named_under_sets(condition, nulled.is_some(), origin)?;
        self.lateral_order(project.len() > columns.len(), order, origin)?;
        let sorted = if order.is_empty() {
            Vec::new()
        } else {
            let sorted = self.grouped_order(order, &columns, &above, &mut project);
            let sorted = self.named_under_sets(sorted, nulled.is_some(), origin)?;
            self.sets_order(order, sorted, &project, &keys, nulled.is_some(), origin)?
        };
        let aggregates = self.collected.take().unwrap_or_default();
        let mut plan = Plan::Aggregate(Aggregate {
            input: Box::new(from.plan),
            keys: keys.into_iter().map(|key| key.item).collect(),
            grouping,
            aggregates,
        });
        let unasked = self.answer(&plan, &mut project, &columns, grouped.keys, &stack)?;
        plan = crate::window::windowed(plan, windows);
        plan = inner.into_iter().fold(plan, lateral::above);
        let hidden = project.len() > columns.len();
        plan = Plan::Project(Project {
            input: Box::new(plan),
            items: project,
        });
        if let Some(condition) = condition {
            plan = Plan::Filter(Filter {
                input: Box::new(plan),
                condition,
            });
        }
        if !sorted.is_empty() {
            plan = Plan::Sort(Sort {
                input: Box::new(plan),
                keys: sorted,
            });
        }
        if let Some(nulled) = nulled {
            self.sets_above(&mut plan, &mut columns, nulled, unasked, origin)?;
        }
        if hidden {
            plan = grouping::keep_columns(plan, &columns);
        }
        Ok(Output { plan, columns })
    }

    fn regrouped(
        &mut self,
        (items, slots, keys, windows, grouped): (Vec<Item>, &[Slot], &[Keyed], &[WindowDef], bool),
        mut made: Vec<ColumnId>,
        entries: &[Entry],
    ) -> Result<Regrouped, Error> {
        made.extend(windows.iter().map(|window| window.column.id));
        made.extend(
            slots
                .iter()
                .filter_map(|slot| slot.column.as_ref().map(|c| c.id)),
        );
        let rules = self.inputs.dialect.aggregates();
        let mut values = Vec::with_capacity(items.len());
        let mut names = Vec::with_capacity(items.len());
        for item in items {
            let mut value = item.value;
            let written = value.clone();
            if let Err(missing) = regroup(&mut value, keys, &made) {
                self.uncertain(&written, keys, &item.origin)?;
                let sql = self.column_sql(entries, missing.id);
                return Err(self.place(rules.missing(&sql, grouped), &item.origin));
            }
            values.push(value);
            names.push(item.name);
        }
        let inner = lateral::chain(&mut values, slots);
        let mut project = Vec::with_capacity(values.len());
        let mut columns = Vec::with_capacity(values.len());
        for (value, name) in values.into_iter().zip(names) {
            let (kept, column) = self.output_item(value, name);
            project.push(kept);
            columns.push(column);
        }
        Ok((project, columns, inner))
    }

    fn column_sql(&self, entries: &[Entry], id: ColumnId) -> String {
        entries
            .iter()
            .flat_map(|entry| entry.columns.iter())
            .find(|column| column.id == id)
            .and_then(|column| self.sql_of(&Shape::Column(column.name.clone())))
            .unwrap_or_default()
    }

    fn output_item(&mut self, value: Bound, name: String) -> (ProjectItem, OutputItem) {
        if let Bound::Column(found) = value {
            let column = OutputItem {
                id: found.id,
                name,
                data_type: found.data_type.clone(),
                nullable: found.nullable,
            };
            return (ProjectItem::Keep(found), column);
        }
        let column = self.ids.column(&name, value.data_type(), value.nullable());
        let output = OutputItem {
            id: column.id,
            name,
            data_type: column.data_type.clone(),
            nullable: column.nullable,
        };
        (column.define(value), output)
    }

    fn grouped_items(
        &mut self,
        items: &[Expr],
        stack: &ScopeStack,
    ) -> Result<(Vec<Item>, Vec<Slot>), Error> {
        let outer = self.laterals.replace((self.outer.len(), Vec::new()));
        let bound = self.grouped_listed(items, stack);
        let slots = std::mem::replace(&mut self.laterals, outer).map(|(_, slots)| slots);
        Ok((bound?, slots.unwrap_or_default()))
    }

    fn grouped_listed(&mut self, items: &[Expr], stack: &ScopeStack) -> Result<Vec<Item>, Error> {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            if let ExprKind::Star { .. } = &item.kind {
                for (made, column) in self.items(item, stack)? {
                    let value = match made {
                        ProjectItem::Keep(kept) => Bound::Column(kept),
                        ProjectItem::Define(definition) => definition.value,
                    };
                    if let Some((_, slots)) = self.laterals.as_mut() {
                        slots.push(Slot::of(&column.name, &value));
                    }
                    out.push(Item {
                        value,
                        name: column.name,
                        origin: item.origin.clone(),
                        lateral: false,
                    });
                }
                continue;
            }
            let reads = self.lateral_reads;
            let (typed, mut name) = self.item_typed(item, stack)?;
            if self.lateral_reads > reads
                && let ExprKind::Column { name: written, .. } = &item.kind
                && let Some([single]) = written.parts()
            {
                name.clone_from(single);
            }
            if let Some((_, slots)) = self.laterals.as_mut() {
                slots.push(Slot::of(&name, &typed.expr));
            }
            out.push(Item {
                value: typed.expr,
                name,
                origin: item.origin.clone(),
                lateral: self.lateral_reads > reads,
            });
            self.aliases = out.iter().map(|item| item.name.clone()).collect();
        }
        Ok(out)
    }

    fn grouping_keys(
        &mut self,
        keys: &[Expr],
        written: &[Expr],
        items: &[Item],
        made: &[ColumnId],
        stack: &ScopeStack,
    ) -> Result<Vec<Keyed>, Error> {
        let rules = self.inputs.dialect.aggregates();
        if rules.sources().first() != Some(&GroupSource::Input) {
            return Err(Error::internal(
                "the grouping lookup order does not start with the input",
            ));
        }
        let aliases =
            rules.aliases(self.inputs.settings) && rules.sources().contains(&GroupSource::Alias);
        let named: Vec<(String, Expr)> = written
            .iter()
            .filter_map(|item| {
                if let ExprKind::Alias { value, names, .. } = &item.kind
                    && let [name] = names.as_slice()
                {
                    return Some((name.clone(), value.as_ref().clone()));
                }
                None
            })
            .collect();
        if let [single] = keys
            && let Some(word) = rules.all()
            && self.is_all(single, word, stack, aliases.then_some(&named))
        {
            if items.iter().any(|item| item.lateral) {
                let what = Unsupported::LateralAliasIn("with GROUP BY ALL");
                return Err(self.refuse(&what, &single.origin));
            }
            let mut out = Vec::new();
            for item in items.iter().filter(|item| !uses(&item.value, made)) {
                out.push(self.keyed(item.value.clone(), &item.origin)?);
            }
            return Ok(out);
        }
        let star = written
            .iter()
            .any(|item| matches!(item.kind, ExprKind::Star { .. }));
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            if let ExprKind::Literal { value } = &key.kind
                && let Some(position) = rules.ordinal(value, self.inputs.settings)
            {
                if star {
                    return Err(self.place(
                        rules.misplaced(Misplaced::StarOrdinal, &Offending::default()),
                        &key.origin,
                    ));
                }
                let found = usize::try_from(position)
                    .ok()
                    .and_then(|position| position.checked_sub(1))
                    .and_then(|at| items.get(at));
                let Some(item) = found else {
                    return Err(self.place(rules.out_of_range(position, items.len()), &key.origin));
                };
                if item.lateral {
                    let what = Unsupported::LateralAliasIn("named by a GROUP BY ordinal");
                    return Err(self.refuse(&what, &key.origin));
                }
                if uses(&item.value, made) {
                    let offending = self.ordinal_offending(position, item, written, made, stack);
                    return Err(
                        self.place(rules.misplaced(Misplaced::Ordinal, &offending), &key.origin)
                    );
                }
                out.push(self.keyed(item.value.clone(), &key.origin)?);
                continue;
            }
            let outer = std::mem::replace(&mut self.group_aliases, aliases.then(|| named.clone()));
            let bound = self.expr(key, stack);
            self.group_aliases = outer;
            out.push(self.keyed(bound?.expr, &key.origin)?);
        }
        Ok(out)
    }

    fn offending(
        &mut self,
        origin: &Origin,
        name: &str,
        args: &[&Expr],
        distinct: bool,
        stack: &ScopeStack,
    ) -> Offending {
        match self.aggregate_bound(origin, name, args, distinct, stack, false) {
            Ok((_, shape, _, _)) => Offending {
                sql: self.sql_of(&shape),
                qualified: self.sql_of(&qualified(&shape, stack)),
                position: None,
            },
            Err(_) => Offending::default(),
        }
    }

    fn ordinal_offending(
        &mut self,
        position: i64,
        item: &Item,
        written: &[Expr],
        made: &[ColumnId],
        stack: &ScopeStack,
    ) -> Offending {
        let aggregate = matches!(&item.value, Bound::Column(found) if made.contains(&found.id));
        let at = usize::try_from(position)
            .ok()
            .and_then(|at| at.checked_sub(1));
        let Some(value) = at.and_then(|at| written.get(at)).filter(|_| aggregate) else {
            return Offending::default();
        };
        let value = if let ExprKind::Alias { value, .. } = &value.kind {
            value.as_ref()
        } else {
            value
        };
        let saved = (self.collected.replace(Vec::new()), self.misplaced.take());
        let bound = self.expr(value, stack);
        (self.collected, self.misplaced) = saved;
        let Ok(bound) = bound else {
            return Offending::default();
        };
        Offending {
            sql: self.sql_of(&bound.shape),
            qualified: self.sql_of(&qualified(&bound.shape, stack)),
            position: Some((position, item.name.clone())),
        }
    }

    fn is_all(
        &self,
        key: &Expr,
        word: &str,
        stack: &ScopeStack,
        named: Option<&Vec<(String, Expr)>>,
    ) -> bool {
        let ExprKind::Column {
            name,
            plan_id: None,
            metadata: false,
        } = &key.kind
        else {
            return false;
        };
        let Some([single]) = name.parts() else {
            return false;
        };
        if !single.eq_ignore_ascii_case(word) {
            return false;
        }
        let lookup = self.lookup();
        if named.is_some_and(|named| named.iter().any(|(alias, _)| lookup.same(single, alias))) {
            return false;
        }
        let parts = [single.clone()];
        !matches!(
            lookup.find(stack, &parts, |candidate| self.path(
                &key.origin,
                candidate,
                &parts[candidate.at..]
            )),
            Ok(crate::lookup::Found::Bound(_) | crate::lookup::Found::Ambiguous(_))
        )
    }

    fn window_key(
        &self,
        keys: &[Keyed],
        windows: &[WindowDef],
        aggregates: bool,
        origin: &Origin,
    ) -> Result<(), Error> {
        let made: Vec<ColumnId> = windows
            .iter()
            .filter(|window| {
                !aggregates || matches!(window.call.function, WindowFunction::Aggregate(_))
            })
            .map(|window| window.column.id)
            .collect();
        if keys.iter().any(|key| uses(&key.value, &made)) {
            let what = Unsupported::Expression("a window named by a GROUP BY key");
            return Err(self.refuse(&what, origin));
        }
        Ok(())
    }

    fn keyed(&mut self, value: Bound, origin: &Origin) -> Result<Keyed, Error> {
        let rules = self.inputs.dialect.aggregates();
        let sql = String::new();
        rules
            .groupable(&value.data_type(), &sql)
            .map_err(|error| self.place(error, origin))?;
        let item = if let Bound::Column(found) = &value {
            ProjectItem::Keep(found.clone())
        } else {
            let column = self
                .ids
                .column("group", value.data_type(), value.nullable());
            column.define(value.clone())
        };
        let varies = self.per_row(&value);
        Ok(Keyed {
            value,
            item,
            varies,
            canon: rules.canonical(),
        })
    }

    fn uncertain(&self, written: &Bound, keys: &[Keyed], origin: &Origin) -> Result<(), Error> {
        let canon = self.inputs.dialect.aggregates().canonical();
        let sides: Vec<canon::Side<'_>> = keys
            .iter()
            .map(|key| canon::Side {
                value: &key.value,
                varies: key.varies,
            })
            .collect();
        let side = canon::Side {
            value: written,
            varies: self.per_row(written),
        };
        if canon::unsure(&side, &sides, canon) {
            let what = Unsupported::GroupKey("an expression that may equal a GROUP BY key");
            return Err(self.refuse(&what, origin));
        }
        Ok(())
    }

    pub(crate) fn per_row(&self, value: &Bound) -> bool {
        let functions = self.inputs.functions;
        let mut pending = vec![value];
        while let Some(current) = pending.pop() {
            if let Bound::Call(call) = current
                && functions
                    .by_id(call.signature.id())
                    .is_some_and(|declaration| {
                        declaration.properties().determinism == Determinism::PerRow
                    })
            {
                return true;
            }
            pending.extend(current.children());
        }
        false
    }
}
