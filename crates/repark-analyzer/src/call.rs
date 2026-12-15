use repark_error::stack::{Depth, descend};
use repark_error::{Condition, Error};
use repark_function_api::{
    Argument, CallText, Conversion, Converted, Declaration, Facet, Fill, Kind, MAX_ARGUMENTS, Mode,
    Output, Refusal, ResolvedSignature, RuleInput, Written,
};
use repark_plan_logical::{Call, Cast, CastKind, Expr as Bound};
use repark_plan_spec::{CallScope, Expr, ExprKind, NullTreatment, Origin};
use repark_types::{Collation, DataType, Field, Scalar};

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::output::{CollationOrigin, Shape, expr_collation_origin};
use crate::rules::{Collating, Replaced, Rewrite, Strength};
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

const SLOT: char = '\u{1}';

fn filled(text: &str, arguments: &[String]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut parts = text.split(SLOT);
    if let Some(first) = parts.next() {
        out.push_str(first);
    }
    let mut argument = true;
    for part in parts {
        if argument {
            let found = part.parse::<usize>().ok().and_then(|at| arguments.get(at));
            out.push_str(found.map_or(part, String::as_str));
        } else {
            out.push_str(part);
        }
        argument = !argument;
    }
    out
}

fn shown(shape: &Shape, conversions: &[Conversion]) -> Shape {
    let Shape::Call {
        function,
        arguments,
        spelled,
    } = shape
    else {
        return shape.clone();
    };
    let arguments = arguments
        .iter()
        .enumerate()
        .map(|(at, argument)| match conversions.get(at) {
            Some(Conversion::Cast(converted)) if converted.null_literal => {
                Shape::Literal(Scalar::Null(converted.data_type.clone()))
            }
            Some(Conversion::Cast(_) | Conversion::Keep) | None => argument.clone(),
        })
        .collect();
    Shape::Call {
        function: function.clone(),
        arguments,
        spelled: spelled.clone(),
    }
}

fn displayed(declaration: &Declaration, count: usize) -> Option<String> {
    let (display, style) = declaration.display();
    if display == declaration.id().name()
        || !matches!(style, repark_function_api::CallStyle::Function)
    {
        return None;
    }
    let slots: Vec<String> = (0..count).map(|at| format!("{SLOT}{at}{SLOT}")).collect();
    Some(format!("{display}({})", slots.join(", ")))
}

fn conversions_of(before: &[bool], after: &[Bound]) -> Vec<Conversion> {
    before
        .iter()
        .zip(after)
        .map(|(was_literal, expr)| match expr {
            Bound::Literal(Scalar::Null(data_type)) if !was_literal => {
                Conversion::Cast(Converted::null_literal(data_type.clone()))
            }
            Bound::Column(_)
            | Bound::Outer(_)
            | Bound::Variable(_)
            | Bound::Literal(_)
            | Bound::Call(_)
            | Bound::Cast(_)
            | Bound::Case(_)
            | Bound::Field(_)
            | Bound::Element(_)
            | Bound::Lambda(_)
            | Bound::Subquery(_) => Conversion::Keep,
        })
        .collect()
}

pub(crate) fn plain(data_type: &DataType) -> DataType {
    plain_at(data_type, Depth::START)
}

fn plain_at(data_type: &DataType, depth: Depth) -> DataType {
    let inner = |data_type: &DataType| descend(depth, |next| plain_at(data_type, next));
    match data_type {
        DataType::Array {
            element,
            contains_null,
        } => DataType::array(inner(element), *contains_null),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => DataType::map(inner(key), inner(value), *value_contains_null),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| Field::new(field.name(), inner(field.data_type()), field.nullable()))
                .collect(),
        ),
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::String(_)
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => data_type.clone(),
    }
}

enum Prepared {
    Done(Box<Typed>),
    Arguments(Vec<Bound>, Vec<Shape>),
}

fn defaulted(declaration: &Declaration, count: usize) -> Vec<Typed> {
    let Some(signature) = declaration.signature_for(count) else {
        return Vec::new();
    };
    signature
        .parameters
        .iter()
        .skip(count)
        .map_while(|parameter| parameter.default.clone())
        .map(|value| Typed {
            expr: Bound::Literal(value.clone()),
            shape: Shape::Literal(value),
        })
        .collect()
}

pub(crate) fn argument(expr: &Bound) -> Argument {
    if let Bound::Literal(value) = expr {
        return Argument::constant(value.clone());
    }
    if let Bound::Lambda(lambda) = expr {
        return Argument::lambda(
            lambda.parameters.len(),
            lambda.body.data_type(),
            lambda.body.nullable(),
        );
    }
    Argument::column(expr.data_type(), expr.nullable())
}

impl<'a> Binder<'a> {
    fn stand_in_call(
        &mut self,
        clauses: &crate::group::CallClauses<'_>,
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
        let null = Scalar::Null(DataType::Null);
        Ok(Typed {
            expr: Bound::Literal(null.clone()),
            shape: Shape::Literal(null),
        })
    }

    fn grouping_call(
        &mut self,
        origin: &Origin,
        single: &str,
        which: crate::group::grouping::Which,
        has_clause: bool,
        clauses: &crate::group::CallClauses<'_>,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        if has_clause {
            let canonical = match which {
                crate::group::grouping::Which::Bit => "grouping",
                crate::group::grouping::Which::Id | crate::group::grouping::Which::Literal => {
                    "grouping_id"
                }
            };
            return self.refuse_clause_on_non_aggregate(origin, single, canonical, clauses, stack);
        }
        self.ask(origin, which, clauses.args, stack)
    }

    pub(crate) fn written_call(&mut self, expr: &Expr, stack: &ScopeStack) -> Result<Typed, Error> {
        let ExprKind::Call {
            name,
            args,
            distinct,
            filter,
            nulls,
            within_group,
            scope,
        } = &expr.kind
        else {
            return Err(Error::internal("a call was expected"));
        };
        let arguments: Vec<&Expr> = args.iter().collect();
        let clauses = crate::group::CallClauses {
            args: &arguments,
            distinct: *distinct,
            filter: filter.as_deref(),
            within_group,
        };
        if let Some(span) = expr.origin.span()
            && self.stand_ins.contains(&(span.start, span.stop))
        {
            return self.stand_in_call(&clauses, stack);
        }
        let single_name = match name.parts() {
            Some([single]) => Some(single.as_str()),
            Some(_) | None => None,
        };
        let is_agg = single_name.is_some_and(|single| self.is_aggregate(single, args.len()));
        let has_clause = filter.is_some() || !within_group.is_empty();
        if *distinct && !is_agg && !has_clause {
            return Err(self.refuse(&Unsupported::CallForm("DISTINCT"), &expr.origin));
        }
        if !matches!(nulls, NullTreatment::Unspecified) {
            return Err(self.refuse(
                &Unsupported::CallForm("IGNORE or RESPECT NULLS"),
                &expr.origin,
            ));
        }
        if let Some(row) = crate::structure::constructor(name, scope) {
            if has_clause {
                return self.refuse_clause_on_non_aggregate(
                    &expr.origin,
                    "struct",
                    "struct",
                    &clauses,
                    stack,
                );
            }
            return self.structure(&expr.origin, args, row, stack);
        }
        if matches!(scope, CallScope::Internal) {
            return Err(self.refuse(&Unsupported::CallForm("an internal function"), &expr.origin));
        }
        let Some([single]) = name.parts() else {
            return Err(self.refuse(&Unsupported::CallForm("a qualified name"), &expr.origin));
        };
        if let Some(which) = crate::group::grouping::which(single) {
            return self.grouping_call(&expr.origin, single, which, has_clause, &clauses, stack);
        }
        if matches!(scope, CallScope::Any) && self.inputs.dialect.operators().grammar_only(single) {
            let unknown = Unsupported::UnknownFunction(single.clone());
            return Err(self.refuse(&unknown, &expr.origin));
        }
        if is_agg {
            return self.aggregate(&expr.origin, single, &clauses, stack);
        }
        if has_clause {
            let declaration = self.declared_any(&expr.origin, single, args.len())?;
            return self.refuse_clause_on_non_aggregate(
                &expr.origin,
                single,
                declaration.id().name(),
                &clauses,
                stack,
            );
        }
        if let Some(form) = self.inputs.dialect.operators().between()
            && arguments.len() == 3
            && self
                .inputs
                .dialect
                .identifiers()
                .same(single, form.name, false)
        {
            return self.between(&expr.origin, form, &arguments, stack);
        }
        if self.is_zip(single) {
            return self.zipped(&expr.origin, args, stack);
        }
        let written = matches!(scope, CallScope::Any).then_some(single.as_str());
        self.call_as(&expr.origin, single, &arguments, stack, written)
    }

    pub(crate) fn call(
        &mut self,
        origin: &Origin,
        name: &str,
        args: &[&Expr],
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        self.call_as(origin, name, args, stack, None)
    }

    fn call_as(
        &mut self,
        origin: &Origin,
        name: &str,
        args: &[&Expr],
        stack: &ScopeStack,
        written: Option<&str>,
    ) -> Result<Typed, Error> {
        if crate::lambda::holds_lambda(args)
            || (args.len() > 1 && self.takes_lambdas(name, args.len()))
        {
            return self.lambda_call(origin, name, args, stack);
        }
        let declaration = self.declared(origin, name, args.len())?;
        let mut given = Vec::with_capacity(args.len());
        for arg in args {
            given.push(self.expr(arg, stack)?);
        }
        self.call_typed(origin, declaration, given, written)
    }

    pub(crate) fn is_aggregate(&self, name: &str, count: usize) -> bool {
        count <= MAX_ARGUMENTS
            && self
                .inputs
                .functions
                .resolve(name, &vec![Written::Positional; count])
                .is_ok_and(|resolved| matches!(resolved.declaration.kind(), Kind::Aggregate(_)))
    }

    pub(crate) fn declared(
        &self,
        origin: &Origin,
        name: &str,
        count: usize,
    ) -> Result<&'a Declaration, Error> {
        let declaration = self.declared_any(origin, name, count)?;
        if let (Kind::Generator(_), Some(place)) = (declaration.kind(), self.generator_place) {
            let refusal = crate::rules::GeneratorRefusal::Placed { place, sql: name };
            let error = self.inputs.dialect.generators().refuse(&refusal);
            return Err(self.place(error, origin));
        }
        if !matches!(declaration.kind(), Kind::Scalar) {
            return Err(self.refuse(&Unsupported::FunctionKind(name.to_string()), origin));
        }
        Ok(declaration)
    }

    pub(crate) fn declared_any(
        &self,
        origin: &Origin,
        name: &str,
        count: usize,
    ) -> Result<&'a Declaration, Error> {
        let functions = self.inputs.functions;
        if count > MAX_ARGUMENTS {
            return Err(self.refuse(
                &Unsupported::CallForm("more arguments than a declaration holds"),
                origin,
            ));
        }
        let positional = vec![Written::Positional; count];
        let Ok(resolved) = functions.resolve(name, &positional) else {
            return Err(self.refuse(&Unsupported::UnknownFunction(name.to_string()), origin));
        };
        let declaration = resolved.declaration;
        let aliased = !self
            .inputs
            .dialect
            .identifiers()
            .same(name, declaration.id().name(), false);
        if aliased
            && !matches!(declaration.kind(), Kind::Aggregate(_))
            && !defaulted(declaration, count).is_empty()
        {
            return Err(self.refuse(&Unsupported::CallForm("default arguments"), origin));
        }
        Ok(declaration)
    }

    fn prepared(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        given: Vec<Typed>,
    ) -> Result<Prepared, Error> {
        let mut bound = Vec::with_capacity(given.len());
        let mut shapes = Vec::with_capacity(given.len());
        for argument in given {
            shapes.push(argument.shape);
            bound.push(argument.expr);
        }
        let mut bound = self.collated(
            origin,
            Collating::Call(declaration.id()),
            &mut shapes,
            bound,
        )?;
        let described: Vec<Argument> = bound.iter().map(argument).collect();
        match self.inputs.dialect.operators().replaced(
            declaration.id(),
            &described,
            &self.cast_mode(),
        ) {
            Some(Replaced::Value(value)) => {
                return Ok(Prepared::Done(Box::new(Typed {
                    expr: Bound::Literal(value.clone()),
                    shape: Shape::Literal(value),
                })));
            }
            Some(Replaced::Rewrite(rewrite)) => {
                let given: Vec<Typed> = bound
                    .into_iter()
                    .zip(shapes)
                    .map(|(expr, shape)| Typed { expr, shape })
                    .collect();
                return self
                    .rewritten(origin, &rewrite, &given)
                    .map(|typed| Prepared::Done(Box::new(typed)));
            }
            Some(Replaced::Arguments(values)) => {
                for ((expr, shape), value) in bound.iter_mut().zip(shapes.iter_mut()).zip(values) {
                    if let Some(value) = value {
                        *shape = Shape::Literal(value.clone());
                        *expr = Bound::Literal(value);
                    }
                }
            }
            None => {}
        }
        Ok(Prepared::Arguments(bound, shapes))
    }

    pub(crate) fn call_typed(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        given: Vec<Typed>,
        written: Option<&str>,
    ) -> Result<Typed, Error> {
        self.call_typed_with(origin, declaration, given, written, None)
    }

    fn append_defaults(
        &self,
        origin: &Origin,
        declaration: &Declaration,
        given: &mut Vec<Typed>,
    ) -> Result<(), Error> {
        let defaults = defaulted(declaration, given.len());
        let text_default = defaults
            .iter()
            .any(|typed| matches!(typed.expr, Bound::Literal(Scalar::String(..))));
        let collated = given.iter().any(|typed| {
            matches!(typed.expr.data_type(), DataType::String(collation) if collation != Collation::utf8_binary())
        });
        if text_default && collated {
            return Err(self.refuse(&Unsupported::CallForm("default arguments"), origin));
        }
        given.extend(defaults);
        Ok(())
    }

    pub(crate) fn call_typed_with(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        mut given: Vec<Typed>,
        written: Option<&str>,
        error_override: Option<(&str, String)>,
    ) -> Result<Typed, Error> {
        let (error_name, override_spelled) = match error_override {
            Some((name, spelled)) => (Some(name), Some(spelled)),
            None => (None, None),
        };
        let spoken =
            written.and_then(|name| self.inputs.dialect.output().spoken(name, given.len()));
        self.append_defaults(origin, declaration, &mut given)?;
        let (bound, shapes) = match self.prepared(origin, declaration, given)? {
            Prepared::Done(typed) => return Ok(*typed),
            Prepared::Arguments(bound, shapes) => (bound, shapes),
        };
        let rules = self.types();
        let types: Vec<DataType> = bound.iter().map(Bound::data_type).collect();
        let described: Vec<Argument> = bound.iter().map(argument).collect();
        rules
            .check_call(declaration.id(), &described, &self.cast_mode())
            .map_err(|error| self.place(error, origin))?;
        let bound = self.chained(origin, declaration, &described, bound)?;
        let described: Vec<Argument> = bound.iter().map(argument).collect();
        let arguments_before: Vec<bool> = bound
            .iter()
            .map(|expr| matches!(expr, Bound::Literal(_)))
            .collect();
        let mode = declaration.mode_for(&self.mode);
        let input = RuleInput {
            arguments: &described,
            mode: &mode,
            coercion: self.coercion(),
        };
        let texts: Vec<Option<String>> = shapes.iter().map(|shape| self.sql_of(shape)).collect();
        let spelled = override_spelled
            .or(spoken)
            .or_else(|| rules.spelled(declaration.id(), &types, &self.cast_mode()))
            .or_else(|| displayed(declaration, types.len()));
        let shape = Shape::Call {
            function: declaration.id().clone(),
            arguments: shapes,
            spelled,
        };
        let resolved = rules
            .try_temporal(declaration.id(), &input)
            .unwrap_or_else(|| declaration.rule().resolve(&input));
        let bound_rule = match resolved {
            Ok(found) => found,
            Err(refusal) if self.folds_later(&refusal, &bound) => {
                let what = Unsupported::Expression("a foldable argument that is not a literal");
                return Err(self.refuse(&what, origin));
            }
            Err(refusal) => {
                return Err(self.refused_as(
                    declaration,
                    error_name,
                    &shape,
                    texts,
                    refusal,
                    origin,
                ));
            }
        };
        if bound_rule.conversions.len() != bound.len() {
            return Err(Error::internal(
                "a rule returned a conversion count unlike its argument count",
            ));
        }
        let mut arguments = Vec::with_capacity(bound.len());
        let mut types = Vec::with_capacity(bound.len());
        for (argument, conversion) in bound.into_iter().zip(bound_rule.conversions) {
            let converted = match conversion {
                Conversion::Keep => argument,
                Conversion::Cast(target) => self.converted(origin, argument, target)?,
            };
            types.push(plain(&converted.data_type()));
            arguments.push(converted);
        }
        let can_fail = rules
            .fails(declaration.id(), &types, &self.cast_mode())
            .unwrap_or_else(|| declaration.properties().failure.for_mode(mode.ansi()));
        let output = match bound_rule.output {
            Output::Value {
                data_type,
                nullable,
            } => Output::Value {
                data_type: plain(&data_type),
                nullable,
            },
            Output::Columns(columns) => Output::Columns(columns),
        };
        let signature =
            ResolvedSignature::new(declaration.id().clone(), types, output, mode, can_fail)
                .map_err(|error| self.place(error, origin))?;
        Ok(Typed {
            shape: shown(&shape, &conversions_of(&arguments_before, &arguments)),
            expr: Bound::Call(Call {
                signature,
                arguments,
            }),
        })
    }

    fn rewritten(
        &mut self,
        origin: &Origin,
        rewrite: &Rewrite,
        given: &[Typed],
    ) -> Result<Typed, Error> {
        match rewrite {
            Rewrite::Argument(at) => given
                .get(*at)
                .map(|found| Typed {
                    expr: found.expr.clone(),
                    shape: found.shape.clone(),
                })
                .ok_or_else(|| Error::internal("a rewrite names an argument the call lacks")),
            Rewrite::Call(name, parts) => {
                let declaration = self.declared(origin, name, parts.len())?;
                let mut inner = Vec::with_capacity(parts.len());
                for part in parts {
                    inner.push(self.rewritten(origin, part, given)?);
                }
                self.call_typed(origin, declaration, inner, None)
            }
        }
    }

    pub(crate) fn collated(
        &self,
        origin: &Origin,
        site: Collating<'_>,
        shapes: &mut [Shape],
        bound: Vec<Bound>,
    ) -> Result<Vec<Bound>, Error> {
        let rules = self.types();
        let types: Vec<DataType> = bound.iter().map(Bound::data_type).collect();
        let strengths: Vec<Strength> = shapes
            .iter()
            .zip(&bound)
            .map(|(shape, expr)| shape.strength(expr))
            .collect();
        let targets = if shapes.iter().any(Shape::has_within_group) {
            let origins: Vec<Option<CollationOrigin>> = shapes
                .iter()
                .zip(&bound)
                .map(|(shape, expr)| expr_collation_origin(shape, expr))
                .collect();
            rules.collated_origins(site, &strengths, &origins, &types)
        } else {
            rules.collated(site, &strengths, &types)
        }
        .map_err(|error| self.place(error, origin))?;
        let mut out = Vec::with_capacity(bound.len());
        for ((expr, target), shape) in bound
            .into_iter()
            .zip(targets.into_iter().chain(std::iter::repeat(None)))
            .zip(shapes.iter_mut())
        {
            out.push(match (&expr, target) {
                (Bound::Literal(Scalar::String(text, _)), Some(DataType::String(collation))) => {
                    let retyped = Scalar::String(text.clone(), collation);
                    *shape = Shape::Literal(retyped.clone());
                    Bound::Literal(retyped)
                }
                (_, Some(target)) => self.implicit(origin, expr, target, false)?,
                (_, None) => expr,
            });
        }
        Ok(out)
    }

    fn chained(
        &self,
        origin: &Origin,
        declaration: &Declaration,
        arguments: &[Argument],
        bound: Vec<Bound>,
    ) -> Result<Vec<Bound>, Error> {
        let rules = self.types();
        let mode = self.cast_mode();
        let chain = rules.chained(declaration.id(), arguments, &mode);
        let mut out = Vec::with_capacity(bound.len());
        for (expr, step) in bound
            .into_iter()
            .zip(chain.into_iter().chain(std::iter::repeat(None)))
        {
            out.push(match step {
                Some(target) => {
                    let may_be_null = rules.may_be_null(&expr.data_type(), &target, &mode);
                    self.implicit(origin, expr, target, may_be_null)?
                }
                None => expr,
            });
        }
        Ok(out)
    }

    fn folds_later(&self, refusal: &Refusal, bound: &[Bound]) -> bool {
        matches!(
            refusal.condition,
            Condition::DatatypeMismatchNonFoldableInput | Condition::NonFoldableArgument
        ) && bound
            .iter()
            .any(|expr| !matches!(expr, Bound::Literal(_)) && self.may_fold(expr))
    }

    pub(crate) fn refused(
        &self,
        declaration: &Declaration,
        shape: &Shape,
        texts: Vec<Option<String>>,
        refusal: Refusal,
        origin: &Origin,
    ) -> Error {
        self.refused_as(declaration, None, shape, texts, refusal, origin)
    }

    fn refused_as(
        &self,
        declaration: &Declaration,
        function_name: Option<&str>,
        shape: &Shape,
        texts: Vec<Option<String>>,
        mut refusal: Refusal,
        origin: &Origin,
    ) -> Error {
        let Some(texts) = texts.into_iter().collect::<Option<Vec<String>>>() else {
            return self.unprinted(origin);
        };
        let Some(whole) = self.sql_of(&shown(shape, &refusal.conversions)) else {
            return self.unprinted(origin);
        };
        let whole = format!("\"{whole}\"");
        let spoken: Vec<String> = texts
            .iter()
            .enumerate()
            .map(|(at, text)| match refusal.conversions.get(at) {
                Some(Conversion::Cast(converted)) if converted.null_literal => "NULL".to_string(),
                Some(Conversion::Cast(_) | Conversion::Keep) | None => text.clone(),
            })
            .collect();
        for (_, fill) in &mut refusal.parameters {
            if matches!(fill, Fill::Call) {
                *fill = Fill::Text(whole.clone());
            } else if let Fill::Text(text) = fill
                && text.contains(SLOT)
            {
                *fill = Fill::Text(filled(text, &spoken));
            }
        }
        let (display, style) = declaration.display();
        let call = CallText {
            function: function_name.unwrap_or(display).to_string(),
            style,
            arguments: texts,
        };
        self.place(refusal.to_error(&call), origin)
    }

    pub(crate) fn sql_of(&self, shape: &Shape) -> Option<String> {
        self.inputs.dialect.output().sql(shape)
    }

    pub(crate) fn unprinted(&self, origin: &Origin) -> Error {
        self.refuse(
            &Unsupported::OutputName("an expression in an error"),
            origin,
        )
    }

    pub(crate) fn cast_mode(&self) -> Mode {
        self.mode.restrict(&[Facet::Ansi])
    }

    pub(crate) fn converted(
        &self,
        origin: &Origin,
        argument: Bound,
        target: Converted,
    ) -> Result<Bound, Error> {
        if target.null_literal {
            self.types()
                .implicit_cast(&target.data_type)
                .map_err(|error| self.place(error, origin))?;
            return Ok(Bound::Literal(Scalar::Null(target.data_type)));
        }
        self.implicit(origin, argument, target.data_type, target.may_be_null)
    }

    pub(crate) fn implicit(
        &self,
        origin: &Origin,
        argument: Bound,
        data_type: DataType,
        may_be_null: bool,
    ) -> Result<Bound, Error> {
        self.types()
            .implicit_cast(&data_type)
            .map_err(|error| self.place(error, origin))?;
        let nullable = argument.nullable() || may_be_null;
        Ok(Bound::Cast(Cast {
            input: Box::new(argument),
            data_type,
            nullable,
            kind: CastKind::Implicit,
            mode: self.cast_mode(),
        }))
    }
}

pub(crate) fn distinct_shape(shape: Shape) -> Shape {
    let Shape::Call {
        function,
        arguments,
        spelled,
    } = shape
    else {
        return shape;
    };
    let template = spelled.unwrap_or_else(|| {
        let slots: Vec<String> = (0..arguments.len())
            .map(|at| format!("{SLOT}{at}{SLOT}"))
            .collect();
        format!("{}({})", function.name(), slots.join(", "))
    });
    let spelled = template.replacen('(', "(DISTINCT ", 1);
    Shape::Call {
        function,
        arguments,
        spelled: Some(spelled),
    }
}

pub(crate) fn template(name: &str, count: usize) -> String {
    let slots: Vec<String> = (0..count).map(|at| format!("{SLOT}{at}{SLOT}")).collect();
    format!("{name}({})", slots.join(", "))
}
