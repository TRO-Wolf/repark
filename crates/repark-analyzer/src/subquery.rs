use std::rc::Rc;

use repark_error::Error;
use repark_plan_logical::{
    AggregateDef, ColumnId, Expr as Bound, Limit, Plan, Project, ProjectItem, Reference, Sort,
    Subquery, SubqueryKind, WindowDef,
};
use repark_plan_spec::{
    Cte, Expr, ExprKind, FilterClause, JoinCondition, JoinKind as Written, Origin, Relation,
    RelationKind, WindowSpec,
};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::group::qualified;
use crate::lateral::{generates_from_outer, holds_a_map, unordered_outer};
use crate::lookup::{Found, Lookup};
use crate::output::{Shape, Subqueried};
use crate::relation::{Output, OutputItem};
use crate::rules::{Misplaced, SubqueryForm, SubqueryPlace, SubqueryRefusal, WindowPlace};
use crate::scope::ScopeStack;
use crate::sort::{Fallback, Qualifiers};
use crate::unsupported::Unsupported;

struct Enclosing {
    aliases: Vec<String>,
    fallbacks: Option<Vec<Fallback>>,
    collected: Option<Vec<AggregateDef>>,
    misplaced: Option<Misplaced>,
    group_aliases: Option<Vec<(String, Expr)>>,
    aggregate_input: Option<ScopeStack>,
    windows: Option<Vec<WindowDef>>,
    window_place: Option<WindowPlace>,
    named_windows: Vec<(String, WindowSpec)>,
    own_where: Vec<*const Expr>,
    own_items: Vec<*const [Expr]>,
    reaching: bool,
    generated: Option<Vec<crate::generate::Generated>>,
    generator_place: Option<crate::rules::GeneratorPlace>,
    asks: Option<crate::group::grouping::Asks>,
}

struct Inner {
    output: Output,
    correlation: Vec<ColumnId>,
    names: Vec<String>,
}

fn peeled(query: &Relation) -> &Relation {
    let mut current = query;
    while let RelationKind::Sort { input, .. }
    | RelationKind::Limit { input, .. }
    | RelationKind::Offset { input, .. }
    | RelationKind::Distinct { input, .. }
    | RelationKind::WindowDefinitions { input, .. }
    | RelationKind::Filter {
        input,
        clause: FilterClause::Having,
        ..
    } = &current.kind
    {
        current = input;
    }
    current
}

fn own_query(query: &Relation) -> Option<&Relation> {
    let current = peeled(query);
    matches!(
        current.kind,
        RelationKind::Project { .. } | RelationKind::Aggregate { .. }
    )
    .then_some(current)
}

fn own_queries(query: &Relation) -> Vec<&Relation> {
    let mut open = vec![query];
    let mut found = Vec::new();
    while let Some(next) = open.pop() {
        if let RelationKind::SetOperation { left, right, .. } = &peeled(next).kind {
            open.push(right);
            open.push(left);
        } else {
            found.extend(own_query(next));
        }
    }
    found
}

fn from_of(side: &Relation) -> Option<&Relation> {
    let (RelationKind::Project { input, .. } | RelationKind::Aggregate { input, .. }) = &side.kind
    else {
        return None;
    };
    if let RelationKind::Filter {
        input,
        clause: FilterClause::Where,
        ..
    } = &input.kind
    {
        return Some(input);
    }
    Some(input)
}

fn reaching(query: &Relation) -> (Vec<&Relation>, Vec<*const Expr>) {
    let mut sides = Vec::new();
    let mut conditions = Vec::new();
    let mut queries = vec![query];
    while let Some(next) = queries.pop() {
        for side in own_queries(next) {
            sides.push(side);
            let mut parts: Vec<&Relation> = from_of(side).into_iter().collect();
            while let Some(part) = parts.pop() {
                if let RelationKind::Join {
                    left,
                    right,
                    kind,
                    condition,
                    lateral,
                } = &part.kind
                {
                    if matches!(kind, Written::RightOuter | Written::FullOuter) {
                        continue;
                    }
                    if let JoinCondition::On { condition } = condition
                        && !lateral
                    {
                        conditions.push(std::ptr::from_ref(condition));
                    }
                    parts.push(left);
                    if !lateral && matches!(kind, Written::Inner | Written::Cross) {
                        parts.push(right);
                    }
                } else if let RelationKind::Alias { input, .. } = &part.kind {
                    parts.push(input);
                } else {
                    queries.push(part);
                }
            }
        }
    }
    (sides, conditions)
}

fn items_of(query: &Relation) -> Option<*const [Expr]> {
    let RelationKind::Project { items, .. } = &query.kind else {
        return None;
    };
    Some(std::ptr::from_ref(items.as_slice()))
}

fn own_where(query: &Relation) -> Option<*const Expr> {
    where_of(own_query(query)?)
}

fn where_of(query: &Relation) -> Option<*const Expr> {
    let (RelationKind::Project { input, .. } | RelationKind::Aggregate { input, .. }) = &query.kind
    else {
        return None;
    };
    let RelationKind::Filter {
        condition,
        clause: FilterClause::Where,
        ..
    } = &input.kind
    else {
        return None;
    };
    Some(std::ptr::from_ref(condition))
}

fn correlated(plan: &Plan, stack: &ScopeStack) -> (Vec<ColumnId>, Vec<String>) {
    let mut ids = Vec::new();
    let mut names = Vec::new();
    let mut nodes = vec![(plan, 1)];
    while let Some((node, level)) = nodes.pop() {
        let mut pending: Vec<&Bound> = node.expressions().into_iter().rev().collect();
        while let Some(expr) = pending.pop() {
            if let Some(nested) = expr.subquery_plan() {
                nodes.push((nested, level + 1));
            }
            if let Bound::Outer(reference) = expr
                && reference.depth == level
            {
                ids.push(reference.id);
                let name = stack.innermost().and_then(|scope| {
                    scope
                        .columns()
                        .find(|(_, column)| column.id == reference.id)
                        .map(|(_, column)| column.name.clone())
                });
                names.push(name.unwrap_or_default());
            }
            pending.extend(expr.children().into_iter().rev());
        }
        let inner = if let Plan::DependentJoin(join) = node {
            Some(join.inner.as_ref())
        } else {
            None
        };
        nodes.extend(node.inputs().into_iter().rev().map(|input| {
            let crossed = inner.is_some_and(|inner| std::ptr::eq(inner, input));
            (input, level + u32::from(crossed))
        }));
    }
    ids.sort_unstable();
    ids.dedup();
    (ids, names)
}

impl Binder<'_> {
    pub(crate) fn subquery(&mut self, expr: &Expr, stack: &ScopeStack) -> Result<Typed, Error> {
        let origin = &expr.origin;
        if let ExprKind::ScalarSubquery { query } = &expr.kind {
            return self.scalar(origin, query, stack);
        }
        if let ExprKind::InSubquery { values, query } = &expr.kind {
            self.placed(SubqueryForm::In, origin, stack)?;
            return self.in_subquery(origin, values, query, stack);
        }
        let ExprKind::Exists { query } = &expr.kind else {
            return Err(self.place(Error::internal("a subquery was expected"), origin));
        };
        self.placed(SubqueryForm::Exists, origin, stack)?;
        let inner = self.inner(SubqueryForm::Exists, origin, query, stack)?;
        Ok(Typed {
            expr: Bound::Subquery(Subquery {
                kind: SubqueryKind::Exists,
                plan: Box::new(inner.output.plan),
                correlation: inner.correlation,
                data_type: DataType::Boolean,
                nullable: false,
            }),
            shape: Shape::Subquery(Subqueried::Exists(inner.names)),
        })
    }

    fn subquery_place(&self, stack: &ScopeStack) -> SubqueryPlace {
        if stack.is_empty() {
            return SubqueryPlace::Values;
        }
        match (self.misplaced.as_ref(), self.window_place.as_ref()) {
            (_, Some(WindowPlace::Window)) => SubqueryPlace::Window,
            (Some(Misplaced::Nested), _) => SubqueryPlace::Aggregate,
            (Some(Misplaced::Grouping), _) => SubqueryPlace::Grouping,
            (_, Some(WindowPlace::Having)) => SubqueryPlace::Having,
            (_, Some(WindowPlace::Join)) => SubqueryPlace::Join,
            (Some(Misplaced::Where), _) => SubqueryPlace::Where,
            (_, _) if self.fallbacks.is_some() => SubqueryPlace::Order,
            (_, _) => SubqueryPlace::Select,
        }
    }

    fn placed(&self, form: SubqueryForm, origin: &Origin, stack: &ScopeStack) -> Result<(), Error> {
        let rules = self.inputs.dialect.subqueries();
        let place = self.subquery_place(stack);
        if rules.allowed(form, place) {
            return Ok(());
        }
        Err(self.place(
            rules.refuse(&SubqueryRefusal::Placed { form, place }),
            origin,
        ))
    }

    fn scalar(
        &mut self,
        origin: &Origin,
        query: &Relation,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        if self.table_arguments {
            return Err(self.refuse(&Unsupported::TableArgumentSubquery, origin));
        }
        self.placed(SubqueryForm::Scalar, origin, stack)?;
        let inner = self.inner(SubqueryForm::Scalar, origin, query, stack)?;
        let output = inner.output;
        let [column] = output.columns.as_slice() else {
            let rules = self.inputs.dialect.subqueries();
            let refusal = SubqueryRefusal::Columns {
                count: output.columns.len(),
            };
            return Err(self.place(rules.refuse(&refusal), origin));
        };
        let data_type = column.data_type.clone();
        Ok(Typed {
            expr: Bound::Subquery(Subquery {
                kind: SubqueryKind::Scalar,
                plan: Box::new(output.plan),
                correlation: inner.correlation,
                data_type,
                nullable: true,
            }),
            shape: Shape::Subquery(Subqueried::Scalar(inner.names)),
        })
    }

    fn in_subquery(
        &mut self,
        origin: &Origin,
        values: &[Expr],
        query: &Relation,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let mut given = Vec::with_capacity(values.len());
        for value in values {
            given.push(self.expr(value, stack)?);
        }
        let Inner {
            output,
            correlation,
            names,
        } = self.inner(SubqueryForm::In, origin, query, stack)?;
        let shapes: Vec<Shape> = given.iter().map(|value| value.shape.clone()).collect();
        if given.len() != output.columns.len() {
            return Err(self.lengths_differ(origin, shapes, names, &output.columns));
        }
        let resolved = given.iter().zip(&output.columns).all(|(value, column)| {
            let own = value.expr.data_type();
            own.equals_structurally(&column.data_type, true)
                && own.equals_ignore_compatible_nullability(&column.data_type)
        });
        let left: Vec<(Shape, DataType)> = shapes
            .iter()
            .zip(&given)
            .map(|(shape, value)| (shape.clone(), value.expr.data_type()))
            .collect();
        let mut causes = Vec::new();
        let mut pairs = Vec::with_capacity(given.len());
        for (value, column) in given.into_iter().zip(&output.columns) {
            let reference = Reference {
                id: column.id,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
            };
            let inner = Typed {
                expr: Bound::Column(reference.clone()),
                shape: Shape::Column(column.name.clone()),
            };
            let kept = value.expr.clone();
            match self.compared(origin, value, inner)? {
                Ok((bound, right)) => pairs.push((kept, bound, right, reference, column)),
                Err(cause) => causes.push(cause),
            }
        }
        if !causes.is_empty() {
            let printed = Shape::Subquery(Subqueried::In(shapes, names));
            return Err(self.mismatched(
                origin,
                (query, stack),
                &printed,
                &left,
                &causes,
                &output.columns,
            ));
        }
        let mut converted = Vec::with_capacity(pairs.len());
        let mut items = Vec::with_capacity(pairs.len());
        for (kept, left, right, reference, column) in pairs {
            let same = |bound: &Bound, own: &DataType| resolved || bound.data_type() == *own;
            converted.push(if same(&left, &kept.data_type()) {
                kept
            } else {
                left
            });
            if same(&right, &column.data_type) {
                items.push(ProjectItem::Keep(reference));
            } else {
                let defined = self
                    .ids
                    .column(&column.name, right.data_type(), right.nullable());
                items.push(defined.define(right));
            }
        }
        let fits = converted.iter().zip(&items).all(|(value, item)| {
            let column = match item {
                ProjectItem::Keep(reference) => &reference.data_type,
                ProjectItem::Define(definition) => &definition.column.data_type,
            };
            value
                .data_type()
                .equals_ignore_compatible_nullability(column)
        });
        if !fits {
            return Err(self.refuse(
                &Unsupported::Conversion("an IN subquery whose field names differ".to_string()),
                origin,
            ));
        }
        let (plan, floor) = topped(output.plan, items, &converted);
        Ok(Typed {
            expr: Bound::Subquery(Subquery {
                kind: SubqueryKind::In { values: converted },
                plan: Box::new(plan),
                correlation,
                data_type: DataType::Boolean,
                nullable: floor,
            }),
            shape: Shape::Subquery(Subqueried::In(shapes, names)),
        })
    }

    fn lengths_differ(
        &self,
        origin: &Origin,
        shapes: Vec<Shape>,
        names: Vec<String>,
        columns: &[OutputItem],
    ) -> Error {
        let printed: Option<Vec<String>> = shapes.iter().map(|shape| self.sql_of(shape)).collect();
        let expr = self.sql_of(&Shape::Subquery(Subqueried::In(shapes, names)));
        let (Some(values), Some(expr)) = (printed, expr) else {
            return self.unprinted(origin);
        };
        let columns: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
        let rules = self.inputs.dialect.subqueries();
        let refusal = SubqueryRefusal::Arity {
            expr: &expr,
            values: &values,
            columns: &columns,
        };
        self.place(rules.refuse(&refusal), origin)
    }

    fn mismatched(
        &mut self,
        origin: &Origin,
        (query, stack): (&Relation, &ScopeStack),
        printed: &Shape,
        left: &[(Shape, DataType)],
        causes: &[Error],
        columns: &[OutputItem],
    ) -> Error {
        let qualifiers = self.output_qualifiers(query, stack);
        let values: Option<Vec<(String, DataType)>> = left
            .iter()
            .map(|(shape, data_type)| {
                Some((self.sql_of(&qualified(shape, stack))?, data_type.clone()))
            })
            .collect();
        let right: Option<Vec<(String, DataType)>> = columns
            .iter()
            .enumerate()
            .map(|(at, column)| {
                let longest = qualifiers
                    .get(at)
                    .and_then(|found| found.iter().max_by_key(|parts| parts.len()));
                let shape = match longest {
                    Some(qualifier) => {
                        let mut path = qualifier.clone();
                        path.push(column.name.clone());
                        Shape::Path(path)
                    }
                    None => Shape::Column(column.name.clone()),
                };
                Some((self.sql_of(&shape)?, column.data_type.clone()))
            })
            .collect();
        let expr = self.sql_of(printed);
        let (Some(values), Some(columns), Some(expr)) = (values, right, expr) else {
            return self.unprinted(origin);
        };
        let rules = self.inputs.dialect.subqueries();
        let refusal = SubqueryRefusal::Types {
            expr: &expr,
            causes,
            values: &values,
            columns: &columns,
        };
        self.place(rules.refuse(&refusal), origin)
    }

    fn output_qualifiers(&mut self, query: &Relation, stack: &ScopeStack) -> Qualifiers {
        let mut current = query;
        while let RelationKind::Sort { input, .. }
        | RelationKind::Limit { input, .. }
        | RelationKind::Offset { input, .. } = &current.kind
        {
            current = input;
        }
        let RelationKind::Project { input, items } = &current.kind else {
            return Vec::new();
        };
        self.entered(stack, own_where(query), |binder, ctes| {
            binder
                .selected(input, items, ctes)
                .map(|selected| selected.qualifiers())
                .unwrap_or_default()
        })
    }

    fn compared(
        &mut self,
        origin: &Origin,
        value: Typed,
        column: Typed,
    ) -> Result<Result<(Bound, Bound), Error>, Error> {
        let Some(name) = self.inputs.dialect.operators().in_list() else {
            return Err(self.refuse(&Unsupported::Expression("IN"), origin));
        };
        let declaration = self.declared(origin, name, 2)?;
        let resolved = match self.call_typed(origin, declaration, vec![value, column], None) {
            Ok(found) => found,
            Err(error)
                if matches!(
                    error.condition(),
                    repark_error::Condition::ReparkNotSupportedYet
                        | repark_error::Condition::UnsupportedTimeType
                ) =>
            {
                return Err(error);
            }
            Err(error) => return Ok(Err(error)),
        };
        let Bound::Call(call) = resolved.expr else {
            return Err(self.refuse(
                &Unsupported::Conversion("an IN subquery".to_string()),
                origin,
            ));
        };
        let mut arguments = call.arguments.into_iter();
        match (arguments.next(), arguments.next(), arguments.next()) {
            (Some(left), Some(right), None) => Ok(Ok((left, right))),
            (_, _, _) => Ok(Err(Error::internal("an IN comparison takes two arguments"))),
        }
    }

    fn opens(&self, stack: &ScopeStack) -> Option<SubqueryPlace> {
        let place = self.subquery_place(stack);
        let open = self.collected.is_none()
            && matches!(
                place,
                SubqueryPlace::Where | SubqueryPlace::Select | SubqueryPlace::Join
            );
        open.then_some(place)
    }

    fn inner(
        &mut self,
        form: SubqueryForm,
        origin: &Origin,
        query: &Relation,
        stack: &ScopeStack,
    ) -> Result<Inner, Error> {
        let open = self.opens(stack);
        let wide = matches!(open, Some(SubqueryPlace::Where | SubqueryPlace::Select));
        let held = self.expression.replace((self.outer.len() + 1, open));
        let (sides, conditions) = reaching(query);
        let further = sides.len() > 1 || !conditions.is_empty();
        let output = self.entered(stack, None, |binder, ctes| {
            if wide {
                binder.own_where = sides
                    .iter()
                    .filter_map(|side| where_of(side))
                    .chain(conditions)
                    .collect();
                binder.own_items = sides.iter().filter_map(|side| items_of(side)).collect();
            } else {
                binder.own_where = open.and_then(|_| own_where(query)).into_iter().collect();
            }
            binder.query(query, ctes)
        });
        self.expression = held;
        let output = output?;
        let (correlation, names) = correlated(&output.plan, stack);
        if wide
            && !correlation.is_empty()
            && (further || projects_outer(&output.plan))
            && let Some(read) = unordered_outer(&output.plan, true)
        {
            let what = Unsupported::Correlated(if holds_a_map(read) {
                "subquery with an outer reference of a map type"
            } else {
                "subquery with an outer reference of a variant or calendar interval type"
            });
            return Err(self.refuse(&what, origin));
        }
        if let Some(place) = open
            && !correlation.is_empty()
        {
            let rules = self.inputs.dialect.subqueries();
            if !rules.correlated(form, place) {
                let refusal = SubqueryRefusal::Correlated { form, place };
                return Err(self.place(rules.refuse(&refusal), origin));
            }
        }
        if generates_from_outer(&output.plan, true) {
            let what = Unsupported::Correlated("subquery with a generator over an outer reference");
            return Err(self.refuse(&what, origin));
        }
        Ok(Inner {
            output,
            correlation,
            names,
        })
    }

    fn entered<T>(
        &mut self,
        stack: &ScopeStack,
        own: Option<*const Expr>,
        bind: impl FnOnce(&mut Self, &[&Cte]) -> T,
    ) -> T {
        let visible = self.visible.clone();
        let ctes: Vec<&Cte> = visible.iter().map(Rc::as_ref).collect();
        let enclosing = self.enclosing();
        self.own_where = own.into_iter().collect();
        let held = self.having_aliases.len();
        if enclosing.window_place == Some(WindowPlace::Having) {
            self.having_aliases
                .extend(enclosing.aliases.iter().cloned());
        }
        self.outer.push(stack.clone());
        let output = bind(self, &ctes);
        self.outer.pop();
        self.having_aliases.truncate(held);
        self.restore(enclosing);
        output
    }

    fn enclosing(&mut self) -> Enclosing {
        Enclosing {
            aliases: std::mem::take(&mut self.aliases),
            fallbacks: self.fallbacks.take(),
            collected: self.collected.take(),
            misplaced: self.misplaced.take(),
            group_aliases: self.group_aliases.take(),
            aggregate_input: self.aggregate_input.take(),
            windows: self.windows.take(),
            window_place: self.window_place.take(),
            named_windows: std::mem::take(&mut self.named_windows),
            own_where: std::mem::take(&mut self.own_where),
            own_items: std::mem::take(&mut self.own_items),
            reaching: std::mem::take(&mut self.reaching),
            generated: self.generated.take(),
            generator_place: self.generator_place.take(),
            asks: self.asks.take(),
        }
    }

    fn restore(&mut self, enclosing: Enclosing) {
        self.aliases = enclosing.aliases;
        self.fallbacks = enclosing.fallbacks;
        self.collected = enclosing.collected;
        self.misplaced = enclosing.misplaced;
        self.group_aliases = enclosing.group_aliases;
        self.aggregate_input = enclosing.aggregate_input;
        self.windows = enclosing.windows;
        self.window_place = enclosing.window_place;
        self.named_windows = enclosing.named_windows;
        self.own_where = enclosing.own_where;
        self.own_items = enclosing.own_items;
        self.reaching = enclosing.reaching;
        self.generated = enclosing.generated;
        self.generator_place = enclosing.generator_place;
        self.asks = enclosing.asks;
    }

    pub(crate) fn lateral_inner(
        &mut self,
        query: &Relation,
        stack: &ScopeStack,
    ) -> Result<(Output, Vec<ColumnId>), Error> {
        let held = self.lateral.replace(self.outer.len() + 1);
        let (own, conditions) = reaching(query);
        let output = self.entered(stack, None, |binder, ctes| {
            binder.own_where = own
                .iter()
                .filter_map(|side| where_of(side))
                .chain(conditions)
                .collect();
            binder.own_items = own.iter().filter_map(|side| items_of(side)).collect();
            binder.query(query, ctes)
        });
        self.lateral = held;
        let output = output?;
        let (correlation, _) = correlated(&output.plan, stack);
        Ok((output, correlation))
    }

    pub(crate) fn in_expression(&self) -> bool {
        self.lateral != Some(self.outer.len())
            && self
                .expression
                .is_some_and(|(level, _)| level == self.outer.len())
    }

    pub(crate) fn correlated_what(&self, what: &'static str) -> Unsupported {
        if self.in_expression() {
            return Unsupported::Correlated(what);
        }
        Unsupported::Lateral(what)
    }

    pub(crate) fn outer_refusal(&self, parts: &[String], stack: &ScopeStack) -> Unsupported {
        let lookup = Lookup {
            soft: false,
            ..self.lookup()
        };
        let found = self
            .outer
            .last()
            .map(|outer| lookup.find(outer, parts, |_| Ok(())));
        let ambiguous = matches!(found, Some(Ok(Found::Ambiguous(_))));
        let one_level = ambiguous || matches!(found, Some(Ok(Found::Bound(()))));
        let expression = self.in_expression();
        if (self.lateral != Some(self.outer.len()) && !expression) || !one_level {
            return Unsupported::OuterReference;
        }
        if expression
            && let Some((_, open)) = self.expression
            && !matches!(open, Some(SubqueryPlace::Where | SubqueryPlace::Select))
        {
            return Unsupported::Correlated(if open.is_some() {
                "subquery in a join condition with an outer reference outside its WHERE"
            } else {
                "subquery with an outer reference outside a WHERE or an ungrouped select list"
            });
        }
        let place = self.subquery_place(stack);
        let listed = matches!(
            place,
            SubqueryPlace::Select | SubqueryPlace::Values | SubqueryPlace::Aggregate
        );
        self.correlated_what(match place {
            _ if listed && (self.collected.is_some() || place == SubqueryPlace::Aggregate) => {
                "subquery with an outer reference in an aggregate query"
            }
            _ if ambiguous && self.reaching => "subquery with an ambiguous outer reference",
            _ if listed && self.reaching => "subquery with an outer reference in its select list",
            SubqueryPlace::Select
            | SubqueryPlace::Values
            | SubqueryPlace::Aggregate
            | SubqueryPlace::Where
            | SubqueryPlace::Join => "subquery with an outer reference in its FROM",
            SubqueryPlace::Grouping => "subquery with an outer reference in its GROUP BY",
            SubqueryPlace::Having | SubqueryPlace::Order | SubqueryPlace::Window => {
                "subquery with an outer reference in its HAVING or ORDER BY"
            }
        })
    }

    pub(crate) fn outer_holds(&self, parts: &[String]) -> bool {
        let lookup = Lookup {
            soft: false,
            ..self.lookup()
        };
        let aliased = parts.first().is_some_and(|first| {
            self.having_aliases
                .iter()
                .any(|alias| lookup.same(first, alias))
        });
        aliased
            || self.outer.iter().rev().any(|stack| {
                matches!(
                    lookup.find(stack, parts, |_| Ok(())),
                    Ok(Found::Bound(()) | Found::Ambiguous(_))
                )
            })
    }
}

fn projects_outer(plan: &Plan) -> bool {
    let mut node = plan;
    while let Plan::Sort(Sort { input, .. }) | Plan::Limit(Limit { input, .. }) = node {
        node = input;
    }
    let Plan::Project(project) = node else {
        return false;
    };
    let mut open: Vec<&Bound> = project
        .items
        .iter()
        .filter_map(|item| match item {
            ProjectItem::Define(definition) => Some(&definition.value),
            ProjectItem::Keep(_) => None,
        })
        .collect();
    while let Some(next) = open.pop() {
        if matches!(next, Bound::Outer(found) if found.depth == 1) {
            return true;
        }
        open.extend(next.children());
    }
    false
}

fn topped(plan: Plan, items: Vec<ProjectItem>, converted: &[Bound]) -> (Plan, bool) {
    let floor = converted.iter().any(Bound::nullable)
        || items.iter().any(|item| match item {
            ProjectItem::Keep(reference) => reference.nullable,
            ProjectItem::Define(definition) => definition.column.nullable,
        });
    if items
        .iter()
        .any(|item| matches!(item, ProjectItem::Define(_)))
    {
        let input = Box::new(plan);
        return (Plan::Project(Project { input, items }), floor);
    }
    (plan, floor)
}
