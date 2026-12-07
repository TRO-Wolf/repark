use repark_error::Error;
use repark_function_api::{
    Argument, CallText, Conversion, Converted, Declaration, Facet, Fill, Kind, Mode, Output,
    Refusal, ResolvedSignature, RuleInput, Slot, Written,
};
use repark_plan_logical::{Call, Cast, CastKind, Expr as Bound};
use repark_plan_spec::{CallScope, Expr, ExprKind, NullTreatment, Origin};
use repark_types::{DataType, Field, Scalar};

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::output::Shape;
use crate::rules::{Collating, Strength};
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

fn plain(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Array {
            element,
            contains_null,
        } => DataType::array(plain(element), *contains_null),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => DataType::map(plain(key), plain(value), *value_contains_null),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| Field::new(field.name(), plain(field.data_type()), field.nullable()))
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
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => data_type.clone(),
    }
}

fn argument(expr: &Bound) -> Argument {
    if let Bound::Literal(value) = expr {
        return Argument::constant(value.clone());
    }
    Argument::column(expr.data_type(), expr.nullable())
}

impl<'a> Binder<'a> {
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
        let form = if *distinct {
            Some("DISTINCT")
        } else if filter.is_some() {
            Some("FILTER")
        } else if !matches!(nulls, NullTreatment::Unspecified) {
            Some("IGNORE or RESPECT NULLS")
        } else if !within_group.is_empty() {
            Some("WITHIN GROUP")
        } else if matches!(scope, CallScope::Internal) {
            Some("an internal function")
        } else {
            None
        };
        if let Some(form) = form {
            return Err(self.refuse(&Unsupported::CallForm(form), &expr.origin));
        }
        let Some([single]) = name.parts() else {
            return Err(self.refuse(&Unsupported::CallForm("a qualified name"), &expr.origin));
        };
        let arguments: Vec<&Expr> = args.iter().collect();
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
        self.call(&expr.origin, single, &arguments, stack)
    }

    pub(crate) fn call(
        &mut self,
        origin: &Origin,
        name: &str,
        args: &[&Expr],
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let declaration = self.declared(origin, name, args.len())?;
        let mut given = Vec::with_capacity(args.len());
        for arg in args {
            given.push(self.expr(arg, stack)?);
        }
        self.call_typed(origin, declaration, given)
    }

    pub(crate) fn declared(
        &self,
        origin: &Origin,
        name: &str,
        count: usize,
    ) -> Result<&'a Declaration, Error> {
        let functions = self.inputs.functions;
        let positional = vec![Written::Positional; count];
        let Ok(resolved) = functions.resolve(name, &positional) else {
            return Err(self.refuse(&Unsupported::UnknownFunction(name.to_string()), origin));
        };
        if !matches!(resolved.declaration.kind(), Kind::Scalar) {
            return Err(self.refuse(&Unsupported::FunctionKind(name.to_string()), origin));
        }
        if resolved
            .slots
            .iter()
            .any(|slot| matches!(slot, Slot::Default(_)))
        {
            return Err(self.refuse(&Unsupported::CallForm("default arguments"), origin));
        }
        Ok(resolved.declaration)
    }

    pub(crate) fn call_typed(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        given: Vec<Typed>,
    ) -> Result<Typed, Error> {
        let mut bound = Vec::with_capacity(given.len());
        let mut shapes = Vec::with_capacity(given.len());
        for argument in given {
            shapes.push(argument.shape);
            bound.push(argument.expr);
        }
        let rules = self.inputs.dialect.types();
        let bound = self.collated(origin, Collating::Call(declaration.id()), &shapes, bound)?;
        let types: Vec<DataType> = bound.iter().map(Bound::data_type).collect();
        let bound = self.chained(declaration, &types, bound);
        let described: Vec<Argument> = bound.iter().map(argument).collect();
        let arguments_before: Vec<bool> = bound
            .iter()
            .map(|expr| matches!(expr, Bound::Literal(_)))
            .collect();
        let mode = declaration.mode_for(&self.mode);
        let input = RuleInput {
            arguments: &described,
            mode: &mode,
            coercion: self.inputs.dialect.coercion(),
        };
        let texts: Vec<String> = shapes.iter().map(|shape| self.sql_of(shape)).collect();
        let spelled = rules
            .spelled(declaration.id(), &types, &self.cast_mode())
            .or_else(|| displayed(declaration, types.len()));
        let shape = Shape::Call {
            function: declaration.id().clone(),
            arguments: shapes,
            spelled,
        };
        let bound_rule = match declaration.rule().resolve(&input) {
            Ok(found) => found,
            Err(refusal) => return Err(self.refused(declaration, &shape, texts, refusal, origin)),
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
                Conversion::Cast(target) => self.converted(argument, target),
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

    pub(crate) fn collated(
        &self,
        origin: &Origin,
        site: Collating<'_>,
        shapes: &[Shape],
        bound: Vec<Bound>,
    ) -> Result<Vec<Bound>, Error> {
        let rules = self.inputs.dialect.types();
        let types: Vec<DataType> = bound.iter().map(Bound::data_type).collect();
        let strengths: Vec<Strength> = shapes.iter().map(Shape::strength).collect();
        let targets = rules
            .collated(site, &strengths, &types)
            .map_err(|error| self.place(error, origin))?;
        Ok(bound
            .into_iter()
            .zip(targets.into_iter().chain(std::iter::repeat(None)))
            .map(|(expr, target)| match target {
                Some(target) => self.implicit(expr, target, false),
                None => expr,
            })
            .collect())
    }

    fn chained(
        &self,
        declaration: &Declaration,
        types: &[DataType],
        bound: Vec<Bound>,
    ) -> Vec<Bound> {
        let rules = self.inputs.dialect.types();
        let mode = self.cast_mode();
        let chain = rules.chained(declaration.id(), types, &mode);
        bound
            .into_iter()
            .zip(chain.into_iter().chain(std::iter::repeat(None)))
            .map(|(expr, step)| match step {
                Some(target) => {
                    let may_be_null = rules.may_be_null(&expr.data_type(), &target, &mode);
                    self.implicit(expr, target, may_be_null)
                }
                None => expr,
            })
            .collect()
    }

    fn refused(
        &self,
        declaration: &Declaration,
        shape: &Shape,
        texts: Vec<String>,
        mut refusal: Refusal,
        origin: &Origin,
    ) -> Error {
        let whole = format!("\"{}\"", self.sql_of(&shown(shape, &refusal.conversions)));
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
            function: display.to_string(),
            style,
            arguments: texts,
        };
        self.place(refusal.to_error(&call), origin)
    }

    pub(crate) fn sql_of(&self, shape: &Shape) -> String {
        self.inputs.dialect.output().sql(shape).unwrap_or_default()
    }

    pub(crate) fn cast_mode(&self) -> Mode {
        self.mode.restrict(&[Facet::Ansi])
    }

    pub(crate) fn converted(&self, argument: Bound, target: Converted) -> Bound {
        if target.null_literal {
            return Bound::Literal(Scalar::Null(target.data_type));
        }
        self.implicit(argument, target.data_type, target.may_be_null)
    }

    pub(crate) fn implicit(
        &self,
        argument: Bound,
        data_type: DataType,
        may_be_null: bool,
    ) -> Bound {
        let nullable = argument.nullable() || may_be_null;
        Bound::Cast(Cast {
            input: Box::new(argument),
            data_type,
            nullable,
            kind: CastKind::Implicit,
            mode: self.cast_mode(),
        })
    }
}
