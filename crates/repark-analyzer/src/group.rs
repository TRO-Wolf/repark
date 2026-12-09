use repark_error::Error;
use repark_function_api::Determinism;
use repark_plan_logical::{
    Aggregate, AggregateCall, AggregateDef, ColumnId, Expr as Bound, Filter, Grouping, Plan,
    Project, ProjectItem, Reference, Sort, SortKey, SubqueryKind, WindowCall, WindowFunction,
};
use repark_plan_spec::{
    CastMode, Cte, Expr, ExprKind, FilterClause, Origin, Relation, RelationKind, SortItem, Visit,
    Walk, WrittenType,
};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::output::{Shape, Subqueried};
use crate::relation::{Output, OutputItem, stack_of};
use crate::rules::{GroupSource, HavingSource, Misplaced, Offending, SortSource};
use crate::scope::{Entry, ScopeStack};
use crate::sort::{Fallback, shown};
use crate::unsupported::Unsupported;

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
}

pub(crate) struct Keyed {
    value: Bound,
    item: ProjectItem,
    varies: bool,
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

fn regroup(expr: &mut Bound, keys: &[Keyed], made: &[ColumnId]) -> Result<(), Reference> {
    if let Some(key) = keys.iter().find(|key| !key.varies && key.value == *expr) {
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
        Bound::Literal(_) | Bound::Outer(_) | Bound::Variable(_) | Bound::Lambda(_) => Ok(()),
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
        let typed = self.call_typed(origin, declaration, given)?;
        let (data_type, nullable) = (typed.expr.data_type(), typed.expr.nullable());
        let Bound::Call(call) = typed.expr else {
            return Err(self.refuse(&Unsupported::Aggregate, origin));
        };
        let shape = match (
            self.inputs.dialect.aggregates().spelled(name, args.len()),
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
        let outer = std::mem::take(&mut self.aliases);
        let saved = (self.collected.take(), self.misplaced.take());
        let result = self.grouped_here(grouped, order, ctes);
        (self.collected, self.misplaced) = saved;
        self.aliases = outer;
        result
    }

    fn grouped_here<'q>(
        &mut self,
        grouped: &Grouped<'q>,
        order: &[SortItem],
        ctes: &[&'q Cte],
    ) -> Result<Output, Error> {
        let from = self.source(grouped.input, ctes)?;
        let stack = stack_of(from.entries.clone());
        self.collected = Some(Vec::new());
        let outer_windows = self.windows.replace(Vec::new());
        let items = self.grouped_items(grouped.items, &stack);
        let mut windows = std::mem::replace(&mut self.windows, outer_windows).unwrap_or_default();
        let items = items?;
        let defs = self.collected.take().unwrap_or_default();
        let mut made: Vec<ColumnId> = defs.iter().map(|def| def.column.id).collect();
        self.misplaced = Some(Misplaced::Grouping);
        let keys = match grouped.keys {
            Some(keys) => self.grouping_keys(keys, grouped.items, &items, &made, &stack)?,
            None => Vec::new(),
        };
        self.misplaced = None;
        let rules = self.inputs.dialect.aggregates();
        if !windows.is_empty() && grouped.having.is_some() {
            return Err(self.refuse(
                &Unsupported::Expression("a window in a query with HAVING"),
                &grouped.input.origin,
            ));
        }
        for window in &mut windows {
            if let Err(missing) = regroup_window(&mut window.call, &keys, &made) {
                let sql = self.column_sql(&from.entries, missing.id);
                return Err(self.place(
                    rules.missing(&sql, grouped.keys.is_some()),
                    &grouped.input.origin,
                ));
            }
        }
        made.extend(windows.iter().map(|window| window.column.id));
        let mut columns = Vec::with_capacity(items.len());
        let mut project = Vec::with_capacity(items.len());
        for item in items {
            let mut value = item.value;
            if let Err(missing) = regroup(&mut value, &keys, &made) {
                let sql = self.column_sql(&from.entries, missing.id);
                return Err(self.place(rules.missing(&sql, grouped.keys.is_some()), &item.origin));
            }
            let (kept, column) = self.output_item(value, item.name);
            project.push(kept);
            columns.push(column);
        }
        self.collected = Some(defs);
        let above = Above {
            entries: from.entries,
            keys: &keys,
            grouped: grouped.keys.is_some(),
            having: grouped.having.is_some(),
            windowed: !windows.is_empty(),
        };
        let condition = match grouped.having {
            Some(condition) => {
                let outer = self.window_place.replace(crate::rules::WindowPlace::Having);
                let bound = self.having(condition, &columns, &above, &mut project);
                self.window_place = outer;
                Some(bound?)
            }
            None => None,
        };
        let sorted = if order.is_empty() {
            Vec::new()
        } else {
            self.grouped_order(order, &columns, &above, &mut project)?
        };
        let aggregates = self.collected.take().unwrap_or_default();
        let mut plan = Plan::Aggregate(Aggregate {
            input: Box::new(from.plan),
            keys: keys.into_iter().map(|key| key.item).collect(),
            grouping: Grouping::Plain,
            aggregates,
        });
        plan = crate::window::windowed(plan, windows);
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
        if hidden {
            plan = Plan::Project(Project {
                input: Box::new(plan),
                items: columns.iter().map(crate::sort::kept).collect(),
            });
        }
        Ok(Output { plan, columns })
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

    fn grouped_items(&mut self, items: &[Expr], stack: &ScopeStack) -> Result<Vec<Item>, Error> {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            if let ExprKind::Star { .. } = &item.kind {
                for (made, column) in self.items(item, stack)? {
                    let value = match made {
                        ProjectItem::Keep(kept) => Bound::Column(kept),
                        ProjectItem::Define(definition) => definition.value,
                    };
                    out.push(Item {
                        value,
                        name: column.name,
                        origin: item.origin.clone(),
                    });
                }
                continue;
            }
            let (typed, name) = self.item_typed(item, stack)?;
            out.push(Item {
                value: typed.expr,
                name,
                origin: item.origin.clone(),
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
        })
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

    fn above(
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
                HavingSource::Keys => stack_of(
                    above
                        .entries
                        .iter()
                        .map(|entry| Entry {
                            qualifiers: entry.qualifiers.clone(),
                            columns: entry
                                .columns
                                .iter()
                                .filter(|column| {
                                    above.keys.iter().any(|key| {
                                matches!(&key.item, ProjectItem::Keep(kept) if kept.id == column.id)
                            })
                                })
                                .cloned()
                                .collect(),
                            sees: entry.sees,
                        })
                        .collect(),
                ),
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
            .replace(stack_of(above.entries.clone()));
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
        if let Err(missing) = regroup(bound, above.keys, &made) {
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

    fn grouped_order(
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
        let mut keys = Vec::with_capacity(order.len());
        for item in order {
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
                let held = if above.having || above.windowed {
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
                let value = value?;
                let shape = Shape::Column(String::new());
                (value, shape)
            };
            let sql = self.sql_of(&shape).unwrap_or_default();
            sorts
                .orderable(&value.data_type(), &sql, ascending, nulls_first)
                .map_err(|error| self.place(error, &item.value.origin))?;
            keys.push(SortKey {
                value,
                ascending,
                nulls_first,
            });
        }
        Ok(keys)
    }
}

pub(crate) struct Above<'k> {
    windowed: bool,
    pub entries: Vec<Entry>,
    pub keys: &'k [Keyed],
    pub grouped: bool,
    pub having: bool,
}

pub(crate) fn qualified(shape: &Shape, stack: &ScopeStack) -> Shape {
    let mut out = shape.clone();
    let mut pending = vec![&mut out];
    while let Some(current) = pending.pop() {
        if let Shape::Column(name) = &*current {
            if let Some(path) = qualifier_of(name, stack) {
                *current = Shape::Path(path);
            }
            continue;
        }
        match current {
            Shape::Field { input, .. }
            | Shape::Cast { input, .. }
            | Shape::Collate { input, .. } => {
                pending.push(input);
            }
            Shape::Element { input, key } => {
                pending.push(input);
                pending.push(key);
            }
            Shape::Call { arguments, .. } | Shape::Subquery(Subqueried::In(arguments, _)) => {
                pending.extend(arguments.iter_mut());
            }
            Shape::Case {
                branches,
                otherwise,
            } => {
                for (condition, value) in branches {
                    pending.push(condition);
                    pending.push(value);
                }
                if let Some(value) = otherwise {
                    pending.push(value);
                }
            }
            Shape::Alias(_)
            | Shape::Column(_)
            | Shape::Path(_)
            | Shape::Expanded(_)
            | Shape::Literal(_)
            | Shape::Subquery(Subqueried::Scalar(_) | Subqueried::Exists(_)) => {}
        }
    }
    out
}

fn qualifier_of(name: &str, stack: &ScopeStack) -> Option<Vec<String>> {
    let (entry, _) = stack
        .innermost()?
        .columns()
        .find(|(_, column)| column.name.eq_ignore_ascii_case(name))?;
    let qualifier = entry.qualifiers.iter().max_by_key(|parts| parts.len())?;
    let mut path = qualifier.clone();
    path.push(name.to_string());
    Some(path)
}
