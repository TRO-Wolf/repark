use repark_error::Error;
use repark_function_api::{Declaration, Kind, ResolvedSignature, WithinGroup};
use repark_plan_logical::{
    AggregateCall, AggregateDef, Expr as Bound, SortKey, WindowDef, WindowFunction,
};
use repark_plan_spec::{Expr, Origin, SortItem};
use repark_types::{DataType, Scalar};

use crate::analyze::Binder;
use crate::call::{distinct_shape, plain, template};
use crate::expr::Typed;
use crate::output::{
    CollationOrigin, OrderStyle, Shape, ShapedOrder, expr_collation_origin, holds_string,
};
use crate::rules::{
    AggregateFilterRefusal, GeneratorPlace, Misplaced, Offending, WithinGroupRefusal,
    WithinGroupRole,
};
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

pub(crate) struct CallClauses<'e> {
    pub(crate) args: &'e [&'e Expr],
    pub(crate) distinct: bool,
    pub(crate) filter: Option<&'e Expr>,
    pub(crate) within_group: &'e [SortItem],
}

struct BoundParts {
    given: Vec<Typed>,
    order: Vec<BoundOrder>,
    filter: Option<BoundFilter>,
}

struct BoundAggregate {
    signature: ResolvedSignature,
    arguments: Vec<Bound>,
    order: Vec<SortKey>,
    shape: Shape,
    data_type: DataType,
    nullable: bool,
}

struct BoundOrder {
    key: SortKey,
    shape: ShapedOrder,
    origin: Origin,
}

struct BoundFilter {
    expr: Bound,
    shape: Shape,
    aggs: Vec<AggregateDef>,
    wins: Vec<WindowDef>,
    origin: Origin,
}

fn order_sql(sql: &str, ascending: bool, nulls_first: bool) -> String {
    let direction = if ascending { "ASC" } else { "DESC" };
    let nulls = if nulls_first {
        "NULLS FIRST"
    } else {
        "NULLS LAST"
    };
    format!("{sql} {direction} {nulls}")
}

fn within_group_collation(
    output_type: &DataType,
    arg_shapes: &[Shape],
    args: &[Bound],
    order_shapes: &[ShapedOrder],
    order: &[SortKey],
) -> Option<CollationOrigin> {
    if !holds_string(output_type) {
        return None;
    }
    let mut acc: Option<CollationOrigin> = None;
    for (shape, expr) in arg_shapes.iter().zip(args) {
        if let Some(found) = expr_collation_origin(shape, expr) {
            acc = Some(match acc {
                Some(prev) => prev.merge(found),
                None => found,
            });
        }
    }
    for (shape, key) in order_shapes.iter().zip(order) {
        if let Some(found) = expr_collation_origin(&shape.value, &key.value) {
            acc = Some(match acc {
                Some(prev) => prev.merge(found),
                None => found,
            });
        }
    }
    acc
}

fn call_shapes(shape: Shape) -> Vec<Shape> {
    match shape {
        Shape::Call { arguments, .. } => arguments,
        Shape::Alias(_)
        | Shape::Column(_)
        | Shape::Path(_)
        | Shape::Outer(_)
        | Shape::Expanded(_)
        | Shape::Literal(_)
        | Shape::Variable
        | Shape::Field { .. }
        | Shape::Element { .. }
        | Shape::Cast { .. }
        | Shape::Collate { .. }
        | Shape::Case { .. }
        | Shape::Lambda { .. }
        | Shape::Subquery(_)
        | Shape::Filtered { .. }
        | Shape::WithinGroup { .. } => vec![shape],
    }
}

impl Binder<'_> {
    pub(crate) fn refuse_clause_on_non_aggregate(
        &mut self,
        origin: &Origin,
        written: &str,
        canonical: &str,
        clauses: &CallClauses<'_>,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        for arg in clauses.args {
            self.expr(arg, stack)?;
        }
        for item in clauses.within_group {
            self.expr(&item.value, stack)?;
        }
        if let Some(condition) = clauses.filter {
            self.expr(condition, stack)?;
        }
        let rules = self.inputs.dialect.aggregates();
        let shown = rules.syntax_name(written, canonical);
        if !clauses.within_group.is_empty() {
            let refusal = AggregateFilterRefusal::UnsupportedSyntax {
                name: &shown,
                syntax: "WITHIN GROUP (ORDER BY ...)",
            };
            return Err(self.place(rules.filter_refusal(&refusal), origin));
        }
        if clauses.distinct {
            return Err(self.refuse(&Unsupported::CallForm("DISTINCT"), origin));
        }
        let refusal = AggregateFilterRefusal::UnsupportedSyntax {
            name: &shown,
            syntax: "FILTER CLAUSE",
        };
        Err(self.place(rules.filter_refusal(&refusal), origin))
    }

    pub(crate) fn aggregate_bound(
        &mut self,
        origin: &Origin,
        name: &str,
        clauses: &CallClauses<'_>,
        stack: &ScopeStack,
        windowed: bool,
    ) -> Result<(AggregateCall, Shape, DataType, bool), Error> {
        let declaration = self.declared_any(origin, name, clauses.args.len())?;
        let Kind::Aggregate(agg_shape) = declaration.kind() else {
            return Err(self.refuse(&Unsupported::FunctionKind(name.to_string()), origin));
        };
        let canonical = declaration.id().name();
        let role = self
            .inputs
            .dialect
            .aggregates()
            .within_group_role(canonical);
        let BoundParts {
            given,
            order: bound_order,
            filter: bound_filter,
        } = self.bind_aggregate_parts(clauses, stack)?;
        if clauses.distinct && !agg_shape.distinct {
            let rules = self.inputs.dialect.aggregates();
            let refusal = WithinGroupRefusal::DistinctUnsupported { name: canonical };
            return Err(self.place(rules.within_group_refusal(&refusal), origin));
        }
        self.check_within_group_count(
            origin,
            name,
            canonical,
            agg_shape.within_group,
            role,
            given.len(),
            bound_order.len(),
        )?;
        self.check_orderable(&bound_order)?;
        if let Some(bound_filter) = &bound_filter {
            self.check_aggregate_filter(bound_filter)?;
        }
        let BoundAggregate {
            signature,
            arguments,
            order,
            mut shape,
            data_type,
            nullable,
        } = match role {
            Some(WithinGroupRole::OrderedInput) => {
                self.bind_ordered_input(origin, declaration, given, bound_order)?
            }
            Some(WithinGroupRole::Mode) => {
                self.bind_mode(origin, declaration, given, bound_order)?
            }
            Some(WithinGroupRole::OrderKeys) => self.bind_order_keys(
                origin,
                name,
                declaration,
                clauses.distinct,
                given,
                bound_order,
            )?,
            None => {
                self.bind_plain_aggregate(origin, name, declaration, clauses.distinct, given)?
            }
        };
        let filter_expr = if let Some(bound_filter) = bound_filter {
            shape = Shape::Filtered {
                aggregate: Box::new(shape),
                condition: Box::new(bound_filter.shape),
            };
            Some(bound_filter.expr)
        } else {
            None
        };
        let nondet = arguments.iter().any(|argument| self.per_row(argument))
            || order.iter().any(|key| self.per_row(&key.value));
        if !windowed && nondet {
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
            signature,
            arguments,
            distinct: clauses.distinct,
            filter: filter_expr,
            order,
        };
        Ok((call, shape, data_type, nullable))
    }

    fn check_orderable(&self, bound_order: &[BoundOrder]) -> Result<(), Error> {
        for item in bound_order {
            let sql = self.sql_of(&item.shape.value).unwrap_or_default();
            self.inputs
                .dialect
                .sorts()
                .orderable(
                    &item.key.value.data_type(),
                    &sql,
                    item.key.ascending,
                    item.key.nulls_first,
                )
                .map_err(|error| self.place(error, &item.origin))?;
        }
        Ok(())
    }

    fn bind_aggregate_parts(
        &mut self,
        clauses: &CallClauses<'_>,
        stack: &ScopeStack,
    ) -> Result<BoundParts, Error> {
        let input = self.aggregate_input.take();
        let outer = if input.is_some() {
            self.fallbacks.take()
        } else {
            None
        };
        let used = input.as_ref().unwrap_or(stack);
        let result = self.bind_aggregate_parts_in(clauses, used);
        if input.is_some() {
            self.fallbacks = outer;
        }
        self.aggregate_input = input;
        result
    }

    fn bind_aggregate_parts_in(
        &mut self,
        clauses: &CallClauses<'_>,
        used: &ScopeStack,
    ) -> Result<BoundParts, Error> {
        let mut given = Vec::with_capacity(clauses.args.len());
        for arg in clauses.args {
            given.push(self.expr(arg, used)?);
        }
        let mut order = Vec::with_capacity(clauses.within_group.len());
        for item in clauses.within_group {
            let (ascending, nulls_first) = self.direction(item);
            let typed = self.expr(&item.value, used)?;
            order.push(BoundOrder {
                key: SortKey {
                    value: typed.expr,
                    ascending,
                    nulls_first,
                },
                shape: ShapedOrder {
                    value: typed.shape,
                    ascending,
                    nulls_first,
                },
                origin: item.value.origin.clone(),
            });
        }
        let filter = match clauses.filter {
            Some(condition) => Some(self.bind_aggregate_filter(condition, used)?),
            None => None,
        };
        Ok(BoundParts {
            given,
            order,
            filter,
        })
    }

    pub(crate) fn check_window_aggregate_filter(
        &mut self,
        condition: &Expr,
        stack: &ScopeStack,
    ) -> Result<(), Error> {
        let bound = self.bind_aggregate_filter(condition, stack)?;
        self.check_aggregate_filter(&bound)
    }

    fn bind_aggregate_filter(
        &mut self,
        condition: &Expr,
        used: &ScopeStack,
    ) -> Result<BoundFilter, Error> {
        let saved_collected = self.collected.replace(Vec::new());
        let saved_windows = self.windows.replace(Vec::new());
        let saved_generator = self.generator_place.replace(GeneratorPlace::Aggregate);
        let bound = self.expr(condition, used);
        let aggs = std::mem::replace(&mut self.collected, saved_collected).unwrap_or_default();
        let wins = std::mem::replace(&mut self.windows, saved_windows).unwrap_or_default();
        self.generator_place = saved_generator;
        let typed = bound?;
        Ok(BoundFilter {
            expr: typed.expr,
            shape: typed.shape,
            aggs,
            wins,
            origin: condition.origin.clone(),
        })
    }

    fn check_aggregate_filter(&self, bound: &BoundFilter) -> Result<(), Error> {
        let rules = self.inputs.dialect.aggregates();
        let filter_sql = self.sql_of(&bound.shape).unwrap_or_default();
        if self.per_row(&bound.expr) {
            let refusal = AggregateFilterRefusal::NonDeterministic {
                filter_sql: &filter_sql,
            };
            return Err(self.place(rules.filter_refusal(&refusal), &bound.origin));
        }
        if bound.expr.data_type() != DataType::Boolean {
            let refusal = AggregateFilterRefusal::NotBoolean {
                filter_sql: &filter_sql,
            };
            return Err(self.place(rules.filter_refusal(&refusal), &bound.origin));
        }
        let agg_sql = bound
            .aggs
            .first()
            .map(|def| def.column.label.clone())
            .or_else(|| {
                bound.wins.iter().find_map(|win| match &win.call.function {
                    WindowFunction::Aggregate(_) => Some(win.column.label.clone()),
                    WindowFunction::Window(_) => None,
                })
            });
        if let Some(agg_sql) = agg_sql {
            let refusal = AggregateFilterRefusal::ContainsAggregate {
                filter_sql: &filter_sql,
                agg_sql: &agg_sql,
            };
            return Err(self.place(rules.filter_refusal(&refusal), &bound.origin));
        }
        if let Some(win) = bound.wins.first() {
            let refusal = AggregateFilterRefusal::ContainsWindow {
                filter_sql: &filter_sql,
                window_sql: &win.column.label,
            };
            return Err(self.place(rules.filter_refusal(&refusal), &bound.origin));
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "checks all WITHIN GROUP arity and syntax rules in one step"
    )]
    fn check_within_group_count(
        &self,
        origin: &Origin,
        written: &str,
        canonical: &str,
        within_group: WithinGroup,
        role: Option<WithinGroupRole>,
        arg_count: usize,
        order_count: usize,
    ) -> Result<(), Error> {
        let rules = self.inputs.dialect.aggregates();
        match (within_group, role) {
            (
                WithinGroup::Forbidden,
                None
                | Some(
                    WithinGroupRole::OrderKeys
                    | WithinGroupRole::OrderedInput
                    | WithinGroupRole::Mode,
                ),
            ) if order_count > 0 => {
                let shown = rules.syntax_name(written, canonical);
                let refusal = AggregateFilterRefusal::UnsupportedSyntax {
                    name: &shown,
                    syntax: "WITHIN GROUP (ORDER BY ...)",
                };
                Err(self.place(rules.filter_refusal(&refusal), origin))
            }
            (
                WithinGroup::Forbidden,
                None
                | Some(
                    WithinGroupRole::OrderKeys
                    | WithinGroupRole::OrderedInput
                    | WithinGroupRole::Mode,
                ),
            )
            | (WithinGroup::Optional, Some(WithinGroupRole::OrderKeys) | None) => Ok(()),
            (
                WithinGroup::Required,
                None
                | Some(
                    WithinGroupRole::OrderKeys
                    | WithinGroupRole::OrderedInput
                    | WithinGroupRole::Mode,
                ),
            )
            | (WithinGroup::Optional, Some(WithinGroupRole::OrderedInput)) => {
                if order_count == 0 {
                    let refusal = WithinGroupRefusal::Missing { name: canonical };
                    return Err(self.place(rules.within_group_refusal(&refusal), origin));
                }
                if order_count != 1 {
                    let refusal = WithinGroupRefusal::WrongNumOrderings {
                        name: canonical,
                        expected: 1,
                        actual: order_count,
                    };
                    return Err(self.place(rules.within_group_refusal(&refusal), origin));
                }
                Ok(())
            }
            (WithinGroup::Optional, Some(WithinGroupRole::Mode)) => {
                if arg_count == 0 {
                    if order_count == 0 {
                        let refusal = WithinGroupRefusal::Missing { name: canonical };
                        return Err(self.place(rules.within_group_refusal(&refusal), origin));
                    }
                    if order_count != 1 {
                        let refusal = WithinGroupRefusal::WrongNumOrderings {
                            name: canonical,
                            expected: 1,
                            actual: order_count,
                        };
                        return Err(self.place(rules.within_group_refusal(&refusal), origin));
                    }
                } else if order_count > 0 {
                    let refusal = WithinGroupRefusal::WrongNumOrderings {
                        name: canonical,
                        expected: 0,
                        actual: order_count,
                    };
                    return Err(self.place(rules.within_group_refusal(&refusal), origin));
                }
                Ok(())
            }
        }
    }

    fn bind_ordered_input(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        mut given: Vec<Typed>,
        mut bound_order: Vec<BoundOrder>,
    ) -> Result<BoundAggregate, Error> {
        let Some(order_item) = bound_order.pop() else {
            return Err(Error::internal("ordered input expected one sort key"));
        };
        let Some(pct_item) = given.pop() else {
            return Err(Error::internal("ordered input expected one argument"));
        };
        let check_shape = Shape::WithinGroup {
            aggregate: Box::new(Shape::Call {
                function: declaration.id().clone(),
                arguments: vec![pct_item.shape.clone()],
                spelled: None,
            }),
            order: vec![order_item.shape.clone()],
            style: OrderStyle::Direction,
            collation: None,
        };
        let rule_given = vec![
            Typed {
                expr: order_item.key.value,
                shape: order_item.shape.value,
            },
            pct_item,
        ];
        let typed = match self.call_typed_with(origin, declaration, rule_given, None, None) {
            Ok(typed) => typed,
            Err(error)
                if error.condition().name().starts_with("DATATYPE_MISMATCH.")
                    && self.sql_of(&check_shape).is_none() =>
            {
                return Err(self.unprinted(origin));
            }
            Err(error) => return Err(error),
        };
        let (data_type, nullable) = (typed.expr.data_type(), typed.expr.nullable());
        let Bound::Call(call) = typed.expr else {
            return Err(self.refuse(&Unsupported::Aggregate, origin));
        };
        let mut bound_args = call.arguments.into_iter();
        let (Some(bound_col), Some(bound_pct)) = (bound_args.next(), bound_args.next()) else {
            return Err(Error::internal(
                "ordered input expected two bound arguments",
            ));
        };
        let mut shapes = call_shapes(typed.shape).into_iter();
        let (Some(col_shape), Some(pct_shape)) = (shapes.next(), shapes.next()) else {
            return Err(Error::internal(
                "ordered input expected two argument shapes",
            ));
        };
        let signature = ResolvedSignature::new(
            declaration.id().clone(),
            vec![plain(&bound_pct.data_type())],
            call.signature.output().clone(),
            call.signature.mode().clone(),
            call.signature.can_fail(),
        )
        .map_err(|error| self.place(error, origin))?;
        let aggregate = Shape::Call {
            function: declaration.id().clone(),
            arguments: vec![pct_shape],
            spelled: None,
        };
        let shape = Shape::WithinGroup {
            aggregate: Box::new(aggregate),
            order: vec![ShapedOrder {
                value: col_shape,
                ascending: order_item.shape.ascending,
                nulls_first: order_item.shape.nulls_first,
            }],
            style: OrderStyle::Direction,
            collation: None,
        };
        let order = vec![SortKey {
            value: bound_col,
            ascending: order_item.key.ascending,
            nulls_first: order_item.key.nulls_first,
        }];
        Ok(BoundAggregate {
            signature,
            arguments: vec![bound_pct],
            order,
            shape,
            data_type,
            nullable,
        })
    }

    fn bind_mode_within_group(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        mut bound_order: Vec<BoundOrder>,
    ) -> Result<BoundAggregate, Error> {
        let Some(order_item) = bound_order.pop() else {
            return Err(Error::internal("mode within group expected one sort key"));
        };
        let rule_given = vec![Typed {
            expr: order_item.key.value,
            shape: order_item.shape.value,
        }];
        let typed = self.call_typed_with(origin, declaration, rule_given, None, None)?;
        let (data_type, nullable) = (typed.expr.data_type(), typed.expr.nullable());
        let Bound::Call(call) = typed.expr else {
            return Err(self.refuse(&Unsupported::Aggregate, origin));
        };
        let Some(bound_col) = call.arguments.into_iter().next() else {
            return Err(Error::internal(
                "mode within group expected one bound column",
            ));
        };
        let Some(col_shape) = call_shapes(typed.shape).into_iter().next() else {
            return Err(Error::internal(
                "mode within group expected one column shape",
            ));
        };
        let signature = ResolvedSignature::new(
            declaration.id().clone(),
            Vec::new(),
            call.signature.output().clone(),
            call.signature.mode().clone(),
            call.signature.can_fail(),
        )
        .map_err(|error| self.place(error, origin))?;
        let aggregate = Shape::Call {
            function: declaration.id().clone(),
            arguments: Vec::new(),
            spelled: None,
        };
        let order_shapes = vec![ShapedOrder {
            value: col_shape,
            ascending: order_item.shape.ascending,
            nulls_first: order_item.shape.nulls_first,
        }];
        let order = vec![SortKey {
            value: bound_col,
            ascending: order_item.key.ascending,
            nulls_first: order_item.key.nulls_first,
        }];
        let collation = within_group_collation(&data_type, &[], &[], &order_shapes, &order);
        let shape = Shape::WithinGroup {
            aggregate: Box::new(aggregate),
            order: order_shapes,
            style: OrderStyle::Inverted,
            collation,
        };
        Ok(BoundAggregate {
            signature,
            arguments: Vec::new(),
            order,
            shape,
            data_type,
            nullable,
        })
    }

    fn bind_mode(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        given: Vec<Typed>,
        bound_order: Vec<BoundOrder>,
    ) -> Result<BoundAggregate, Error> {
        if given.is_empty() {
            return self.bind_mode_within_group(origin, declaration, bound_order);
        }
        let typed = self.call_typed_with(origin, declaration, given, None, None)?;
        let (data_type, nullable) = (typed.expr.data_type(), typed.expr.nullable());
        let Bound::Call(call) = typed.expr else {
            return Err(self.refuse(&Unsupported::Aggregate, origin));
        };
        let deterministic = call
            .arguments
            .get(1)
            .is_some_and(|flag| matches!(flag, Bound::Literal(Scalar::Boolean(true))));
        let col_shape = call_shapes(typed.shape).into_iter().next();
        let shape = match (call.arguments.len(), deterministic, col_shape) {
            (2, true, Some(col_shape)) => {
                let collation = call
                    .arguments
                    .first()
                    .and_then(|arg| expr_collation_origin(&col_shape, arg));
                Shape::WithinGroup {
                    aggregate: Box::new(Shape::Call {
                        function: declaration.id().clone(),
                        arguments: Vec::new(),
                        spelled: None,
                    }),
                    order: vec![ShapedOrder {
                        value: col_shape,
                        ascending: true,
                        nulls_first: true,
                    }],
                    style: OrderStyle::Inverted,
                    collation,
                }
            }
            (_, _, Some(col_shape)) => Shape::Call {
                function: declaration.id().clone(),
                arguments: vec![col_shape],
                spelled: None,
            },
            (_, _, None) => Shape::Call {
                function: declaration.id().clone(),
                arguments: Vec::new(),
                spelled: None,
            },
        };
        Ok(BoundAggregate {
            signature: call.signature,
            arguments: call.arguments,
            order: Vec::new(),
            shape,
            data_type,
            nullable,
        })
    }

    fn bind_order_keys(
        &mut self,
        origin: &Origin,
        name: &str,
        declaration: &Declaration,
        distinct: bool,
        given: Vec<Typed>,
        bound_order: Vec<BoundOrder>,
    ) -> Result<BoundAggregate, Error> {
        let canonical = declaration.id().name();
        let rules = self.inputs.dialect.aggregates();
        let has_order = !bound_order.is_empty();
        let call_name = if has_order {
            rules.within_group_name(name, canonical)
        } else {
            name.to_ascii_lowercase()
        };
        let error_spelled = if has_order {
            let order_parts: Vec<String> = bound_order
                .iter()
                .map(|item| {
                    let sql = self.sql_of(&item.shape.value).unwrap_or_default();
                    order_sql(&sql, item.key.ascending, item.key.nulls_first)
                })
                .collect();
            format!(
                "{call_name}(\u{1}0\u{1}, \u{1}1\u{1}, {})",
                order_parts.join(", ")
            )
        } else {
            template(&call_name, 2)
        };
        let typed = self.call_typed_with(
            origin,
            declaration,
            given,
            None,
            Some((call_name.as_str(), error_spelled)),
        )?;
        let (data_type, nullable) = (typed.expr.data_type(), typed.expr.nullable());
        let Bound::Call(call) = typed.expr else {
            return Err(self.refuse(&Unsupported::Aggregate, origin));
        };
        let (order, order_shapes): (Vec<SortKey>, Vec<ShapedOrder>) = bound_order
            .into_iter()
            .map(|item| (item.key, item.shape))
            .unzip();
        if distinct && !order.is_empty() {
            let compatible = order.len() == 1
                && call
                    .arguments
                    .first()
                    .is_some_and(|first| order[0].value == *first);
            if !compatible {
                let arg_shapes = call_shapes(typed.shape);
                let arg_sql = arg_shapes
                    .first()
                    .and_then(|s| self.sql_of(s))
                    .unwrap_or_default();
                let order_sqls: Vec<String> = order_shapes
                    .iter()
                    .map(|item| self.sql_of(&item.value).unwrap_or_default())
                    .collect();
                let refusal = WithinGroupRefusal::DistinctMismatch {
                    name: &call_name,
                    arg_sql: &arg_sql,
                    order_sqls: &order_sqls,
                };
                return Err(self.place(rules.within_group_refusal(&refusal), origin));
            }
        }
        let arg_shapes = call_shapes(typed.shape);
        let collation = if order_shapes.is_empty() {
            None
        } else {
            within_group_collation(
                &data_type,
                &arg_shapes,
                &call.arguments,
                &order_shapes,
                &order,
            )
        };
        let count = arg_shapes.len();
        let base = Shape::Call {
            function: declaration.id().clone(),
            arguments: arg_shapes,
            spelled: Some(template(&call_name, count)),
        };
        let base = if distinct { distinct_shape(base) } else { base };
        let shape = if order_shapes.is_empty() {
            base
        } else {
            Shape::WithinGroup {
                aggregate: Box::new(base),
                order: order_shapes,
                style: OrderStyle::Full,
                collation,
            }
        };
        Ok(BoundAggregate {
            signature: call.signature,
            arguments: call.arguments,
            order,
            shape,
            data_type,
            nullable,
        })
    }

    fn bind_plain_aggregate(
        &mut self,
        origin: &Origin,
        name: &str,
        declaration: &Declaration,
        distinct: bool,
        given: Vec<Typed>,
    ) -> Result<BoundAggregate, Error> {
        let count_written = given.len();
        let typed = self.call_typed(origin, declaration, given, None)?;
        let (data_type, nullable) = (typed.expr.data_type(), typed.expr.nullable());
        let Bound::Call(call) = typed.expr else {
            return Err(self.refuse(&Unsupported::Aggregate, origin));
        };
        let count = if let Shape::Call { arguments, .. } = &typed.shape {
            arguments.len()
        } else {
            count_written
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
                spelled: Some(template(&shown, count)),
            },
            (_, shape) => shape,
        };
        let shape = if distinct {
            distinct_shape(shape)
        } else {
            shape
        };
        Ok(BoundAggregate {
            signature: call.signature,
            arguments: call.arguments,
            order: Vec::new(),
            shape,
            data_type,
            nullable,
        })
    }
}
