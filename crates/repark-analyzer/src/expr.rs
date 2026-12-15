use repark_error::{Condition, Error};
use repark_plan_logical::{
    Case, CastKind, ElementAccess, Expr as Bound, OuterReference, Reference, When,
};
use repark_plan_spec::{CastMode, Expr, ExprKind, Name, Origin, WhenThen, WrittenType};
use repark_types::{DataType, Scalar};

use crate::analyze::Binder;
use crate::lookup::{Candidate, Found, Lookup};
use crate::output::Shape;
use crate::rules::{Branches, CastForm, Collating, Container, KeyKind, Operand, Step};
use crate::scope::{Access, ScopeStack};
use crate::unsupported::Unsupported;

pub(crate) struct Typed {
    pub expr: Bound,
    pub shape: Shape,
}

pub(crate) fn quoted(part: &str) -> String {
    repark_connector_api::quoted(&[part.to_string()])
}

pub(crate) fn error(condition: Condition, parameters: &[(&str, String)]) -> Error {
    Error::new(
        condition,
        parameters
            .iter()
            .map(|(name, value)| (*name, value.clone())),
    )
    .unwrap_or_else(Error::from)
}

pub(crate) fn holds_char(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::Char(_) | DataType::Varchar(_) => return true,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Map { key, value, .. } => {
                pending.push(key);
                pending.push(value);
            }
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
            }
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
            | DataType::Geography(_) => {}
        }
    }
    false
}

fn container(data_type: &DataType) -> Container {
    if let DataType::Struct(_) = data_type {
        return Container::Struct;
    }
    if let DataType::Array { element, .. } = data_type {
        if let DataType::Struct(_) = element.as_ref() {
            return Container::ArrayOfStruct;
        }
        return Container::Array;
    }
    if let DataType::Map { .. } = data_type {
        return Container::Map;
    }
    Container::Other
}

impl Binder<'_> {
    pub(crate) fn expr(&mut self, expr: &Expr, stack: &ScopeStack) -> Result<Typed, Error> {
        self.enter(&expr.origin)?;
        let result = if let Some(span) = expr.origin.span()
            && self.stand_ins.contains(&(span.start, span.stop))
            && let Some(children) = crate::precedence::stand_in_children(expr)
        {
            self.stood_in(&children, stack)
        } else {
            self.expr_here(expr, stack)
        };
        self.leave();
        result
    }

    fn stood_in(&mut self, children: &[&Expr], stack: &ScopeStack) -> Result<Typed, Error> {
        for child in children {
            self.expr(child, stack)?;
        }
        let null = Scalar::Null(DataType::Null);
        Ok(Typed {
            expr: Bound::Literal(null.clone()),
            shape: Shape::Literal(null),
        })
    }

    fn expr_here(&mut self, expr: &Expr, stack: &ScopeStack) -> Result<Typed, Error> {
        if let ExprKind::Column {
            name,
            plan_id,
            metadata,
        } = &expr.kind
        {
            if plan_id.is_some() {
                return Err(self.refuse(&Unsupported::DataFrameReference, &expr.origin));
            }
            if *metadata {
                return Err(self.refuse(
                    &Unsupported::Expression("a metadata column reference"),
                    &expr.origin,
                ));
            }
            return self.column(&expr.origin, name, stack);
        }
        if let ExprKind::LambdaVariable { name } = &expr.kind {
            return self.lambda_variable(&expr.origin, name, stack);
        }
        if let ExprKind::Literal { value } = &expr.kind {
            return Ok(Typed {
                expr: Bound::Literal(value.clone()),
                shape: Shape::Literal(value.clone()),
            });
        }
        if let ExprKind::Extract { value, key } = &expr.kind {
            let input = self.expr(value, stack)?;
            let key = self.expr(key, stack)?;
            return self.extract(&expr.origin, input, key);
        }
        if let ExprKind::Unary { op, operand } = &expr.kind {
            let Some(name) = self.inputs.dialect.operators().unary(op) else {
                return Err(self.refuse(&Unsupported::Expression("this operator"), &expr.origin));
            };
            return self.call(&expr.origin, name, &[operand.as_ref()], stack);
        }
        if let ExprKind::Binary { op, left, right } = &expr.kind {
            let Some(name) = self.inputs.dialect.operators().binary(op) else {
                return Err(self.refuse(&Unsupported::Expression("this operator"), &expr.origin));
            };
            return self.call(&expr.origin, name, &[left.as_ref(), right.as_ref()], stack);
        }
        if let ExprKind::InList { value, list } = &expr.kind {
            let Some(name) = self.inputs.dialect.operators().in_list() else {
                return Err(self.refuse(&Unsupported::Expression("IN"), &expr.origin));
            };
            let mut arguments = vec![value.as_ref()];
            arguments.extend(list.iter());
            return self.call(&expr.origin, name, &arguments, stack);
        }
        if let ExprKind::Call { .. } = &expr.kind {
            return self.written_call(expr, stack);
        }
        if let ExprKind::ScalarSubquery { .. }
        | ExprKind::Exists { .. }
        | ExprKind::InSubquery { .. } = &expr.kind
        {
            return self.subquery(expr, stack);
        }
        if let ExprKind::Window { function, spec } = &expr.kind {
            return self.window(&expr.origin, function, spec, stack);
        }
        if let ExprKind::Cast { value, to, mode } = &expr.kind {
            return self.cast(&expr.origin, value, to, mode, stack);
        }
        if let ExprKind::Collate { value, collation } = &expr.kind {
            return self.collate(&expr.origin, value, collation, stack);
        }
        if let ExprKind::Case {
            branches,
            otherwise,
        } = &expr.kind
        {
            return self.case(&expr.origin, branches, otherwise.as_deref(), stack);
        }
        if let ExprKind::Like {
            kind,
            value,
            pattern,
            escape,
        } = &expr.kind
        {
            let Some(name) = self.inputs.dialect.operators().like(kind) else {
                return Err(self.refuse(&Unsupported::Expression("LIKE"), &expr.origin));
            };
            if escape.is_some() {
                return Err(self.refuse(&Unsupported::Expression("LIKE with ESCAPE"), &expr.origin));
            }
            return self.call(
                &expr.origin,
                name,
                &[value.as_ref(), pattern.as_ref()],
                stack,
            );
        }
        Err(self.refuse(&Unsupported::Expression(expr.kind.tag()), &expr.origin))
    }

    fn cast(
        &mut self,
        origin: &Origin,
        value: &Expr,
        to: &WrittenType,
        mode: &CastMode,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        if let WrittenType::Nested(_) = to {
            return Err(self.refuse(
                &Unsupported::Expression("a cast to an extension type"),
                origin,
            ));
        }
        let (form, kind) = match mode {
            CastMode::Default => (CastForm::Cast, CastKind::Explicit),
            CastMode::Try => (CastForm::Try, CastKind::Try),
            CastMode::Ansi | CastMode::Legacy => {
                return Err(
                    self.refuse(&Unsupported::Expression("a cast with its own mode"), origin)
                );
            }
        };
        let input = self.expr(value, stack)?;
        let target = match to {
            WrittenType::Spark(written) => self
                .types()
                .written(written)
                .map_err(|error| self.place(error, origin))?,
            WrittenType::Extension(extension) => extension.data_type(),
            WrittenType::Nested(_) => {
                return Err(self.refuse(
                    &Unsupported::Expression("a cast to an extension type"),
                    origin,
                ));
            }
        };
        if target.holds_nanos() {
            self.nanos = crate::nanos::Reached::Yes;
        }
        let types = self.types();
        let shape = Shape::Cast {
            input: Box::new(input.shape),
            target: target.clone(),
            form,
        };
        let sql = self.sql_of(&shape);
        let operand = Operand {
            data_type: &input.expr.data_type(),
            nullable: input.expr.nullable(),
            sql: sql.as_deref().unwrap_or_default(),
        };
        let mode = self.cast_mode();
        let nullable = types
            .cast(&operand, &target, form, &mode)
            .map_err(|error| {
                if sql.is_none() {
                    self.unprinted(origin)
                } else {
                    self.place(error, origin)
                }
            })?;
        Ok(Typed {
            expr: Bound::Cast(repark_plan_logical::Cast {
                input: Box::new(input.expr),
                data_type: target,
                nullable,
                kind,
                mode,
            }),
            shape,
        })
    }

    fn collate(
        &mut self,
        origin: &Origin,
        value: &Expr,
        collation: &[String],
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let [name] = collation else {
            return Err(self.refuse(
                &Unsupported::Expression("a qualified collation name"),
                origin,
            ));
        };
        let input = self.expr(value, stack)?;
        let sql = self.sql_of(&input.shape);
        let data_type = input.expr.data_type();
        let nullable = input.expr.nullable();
        let target = self
            .types()
            .collate(
                &Operand {
                    data_type: &data_type,
                    nullable,
                    sql: sql.as_deref().unwrap_or_default(),
                },
                name,
            )
            .map_err(|error| {
                if sql.is_none() {
                    self.unprinted(origin)
                } else {
                    self.place(error, origin)
                }
            })?;
        let collation = name.clone();
        Ok(Typed {
            expr: Bound::Cast(repark_plan_logical::Cast {
                input: Box::new(input.expr),
                data_type: target,
                nullable,
                kind: CastKind::Explicit,
                mode: self.cast_mode(),
            }),
            shape: Shape::Collate {
                input: Box::new(input.shape),
                collation,
            },
        })
    }

    fn case(
        &mut self,
        origin: &Origin,
        branches: &[WhenThen],
        otherwise: Option<&Expr>,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let mut conditions = Vec::with_capacity(branches.len());
        let mut values = Vec::with_capacity(branches.len() + 1);
        let mut shapes = Vec::with_capacity(branches.len());
        for branch in branches {
            let condition = self.expr(&branch.condition, stack)?;
            let value = self.expr(&branch.result, stack)?;
            shapes.push((condition.shape, value.shape));
            conditions.push(condition.expr);
            values.push(value.expr);
        }
        let otherwise = match otherwise {
            Some(found) => Some(self.expr(found, stack)?),
            None => None,
        };
        let (mut otherwise_expr, mut otherwise_shape) = match otherwise {
            Some(found) => (Some(found.expr), Some(Box::new(found.shape))),
            None => (None, None),
        };
        let mut written: Vec<Shape> = shapes.iter().map(|(_, value)| value.clone()).collect();
        let mut all = values;
        if let Some(found) = otherwise_expr.take() {
            all.push(found);
            written.extend(otherwise_shape.as_deref().cloned());
        }
        let mut all = self.collated(origin, Collating::Case, &mut written, all)?;
        if otherwise_shape.is_some() {
            otherwise_expr = all.pop();
            otherwise_shape = written.pop().map(Box::new);
        }
        for ((_, value), retyped) in shapes.iter_mut().zip(written) {
            *value = retyped;
        }
        let values = all;
        let condition_sql: Vec<Option<String>> = shapes
            .iter()
            .map(|(condition, _)| self.sql_of(condition))
            .collect();
        let shape = Shape::Case {
            branches: shapes,
            otherwise: otherwise_shape,
        };
        let mut value_types: Vec<DataType> = values.iter().map(Bound::data_type).collect();
        if let Some(found) = &otherwise_expr {
            value_types.push(found.data_type());
        }
        let condition_types: Vec<DataType> = conditions.iter().map(Bound::data_type).collect();
        let common = self.case_type(
            origin,
            &shape,
            &condition_sql,
            &condition_types,
            &value_types,
        )?;
        let types = self.types();
        let mode = self.cast_mode();
        let fit = |binder: &Self, value: Bound| -> Result<Bound, Error> {
            let found = value.data_type();
            if found.equals_ignore_compatible_nullability(&common) {
                Ok(value)
            } else {
                let may_be_null = types.may_be_null(&found, &common, &mode);
                binder.implicit(origin, value, common.clone(), may_be_null)
            }
        };
        let mut when = Vec::with_capacity(conditions.len());
        for (condition, value) in conditions.into_iter().zip(values) {
            when.push(When {
                condition,
                value: fit(self, value)?,
            });
        }
        let otherwise = match otherwise_expr {
            Some(value) => Some(Box::new(fit(self, value)?)),
            None => None,
        };
        let nullable = self.case_nullable(origin, &when, otherwise.as_deref())?;
        Ok(Typed {
            expr: Bound::Case(Case {
                branches: when,
                otherwise,
                data_type: common,
                nullable,
            }),
            shape,
        })
    }

    fn case_type(
        &self,
        origin: &Origin,
        shape: &Shape,
        condition_sql: &[Option<String>],
        conditions: &[DataType],
        values: &[DataType],
    ) -> Result<DataType, Error> {
        let sql = self.sql_of(shape);
        let printed: Vec<String> = condition_sql
            .iter()
            .map(|text| text.clone().unwrap_or_default())
            .collect();
        self.types()
            .case(
                &Branches {
                    conditions,
                    condition_sql: &printed,
                    values,
                    sql: sql.as_deref().unwrap_or_default(),
                },
                &self.cast_mode(),
            )
            .map_err(|error| {
                if sql.is_none() || condition_sql.iter().any(Option::is_none) {
                    self.unprinted(origin)
                } else {
                    self.place(error, origin)
                }
            })
    }

    fn case_nullable(
        &self,
        origin: &Origin,
        when: &[When],
        otherwise: Option<&Bound>,
    ) -> Result<bool, Error> {
        let literal: Vec<Option<bool>> = when
            .iter()
            .map(|branch| match &branch.condition {
                Bound::Literal(Scalar::Boolean(value)) => Some(*value),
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
                | Bound::Subquery(_) => None,
            })
            .collect();
        let values: Vec<bool> = when.iter().map(|branch| branch.value.nullable()).collect();
        let last = otherwise.map(Bound::nullable);
        let nullable = self
            .inputs
            .dialect
            .operators()
            .case_nullable(&literal, &values, last);
        let every = last.is_none_or(|found| found) || values.iter().any(|found| *found);
        if nullable != every {
            return Err(self.refuse(
                &Unsupported::Expression(
                    "a CASE that a literal TRUE condition makes not nullable, which the logical plan's validator refuses",
                ),
                origin,
            ));
        }
        Ok(nullable)
    }

    pub(crate) fn column(
        &mut self,
        origin: &Origin,
        name: &Name,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let Some(parts) = name.parts() else {
            return Err(self.refuse(&Unsupported::Expression("IDENTIFIER"), origin));
        };
        let lookup = self.lookup();
        let found = lookup.find(stack, parts, |candidate| {
            self.path(origin, candidate, &parts[candidate.at..])
        })?;
        match found {
            Found::Bound(typed) => Ok(typed),
            Found::Ambiguous(candidates) => Err(self.ambiguous(origin, parts, &candidates)),
            Found::Missing => {
                if let Some(found) = self.group_alias(parts, stack)? {
                    return Ok(found);
                }
                if let Some(function) = self.literal_function(parts) {
                    return self.literal_call(origin, function, stack);
                }
                if let Some(carried) = self.carried(origin, parts)? {
                    return Ok(carried);
                }
                if self.reaching
                    && !self.lateral_alias(parts)
                    && let Some(reached) = self.reached(origin, parts)?
                {
                    return Ok(reached);
                }
                if let Some(read) = self.lateral_read(origin, parts)? {
                    return Ok(read);
                }
                if let Some(span) = origin.span()
                    && self.stand_ins.contains(&(span.start, span.stop))
                {
                    let null = Scalar::Null(DataType::Null);
                    return Ok(Typed {
                        expr: Bound::Literal(null.clone()),
                        shape: Shape::Literal(null),
                    });
                }
                Err(self.missing(origin, parts, stack))
            }
        }
    }

    pub(crate) fn ambiguous(
        &self,
        origin: &Origin,
        parts: &[String],
        candidates: &[Candidate<'_>],
    ) -> Error {
        let names: Vec<String> = candidates
            .iter()
            .map(|candidate| {
                let mut parts = candidate
                    .entry
                    .qualifiers
                    .first()
                    .cloned()
                    .unwrap_or_default();
                parts.push(candidate.column.name.clone());
                repark_connector_api::quoted(&parts)
            })
            .collect();
        let names = self.inputs.dialect.precedence().references(names);
        self.place(
            error(
                Condition::AmbiguousReference,
                &[
                    ("name", repark_connector_api::quoted(parts)),
                    ("referenceNames", format!("[{}]", names.join(", "))),
                ],
            ),
            origin,
        )
    }

    fn group_alias(
        &mut self,
        parts: &[String],
        stack: &ScopeStack,
    ) -> Result<Option<Typed>, Error> {
        let [single] = parts else {
            return Ok(None);
        };
        let lookup = self.lookup();
        let Some(value) = self.group_aliases.as_ref().and_then(|named| {
            named
                .iter()
                .find(|(alias, _)| lookup.same(single, alias))
                .map(|(_, value)| value.clone())
        }) else {
            return Ok(None);
        };
        let outer = self.group_aliases.take();
        let bound = self.expr(&value, stack);
        self.group_aliases = outer;
        bound.map(Some)
    }

    fn literal_function(&self, parts: &[String]) -> Option<&'static str> {
        let [single] = parts else {
            return None;
        };
        let identifiers = self.inputs.dialect.identifiers();
        self.inputs
            .dialect
            .names()
            .literal_functions()
            .iter()
            .find(|function| identifiers.same(single, function, false))
            .copied()
    }

    pub(crate) fn lateral_alias(&self, parts: &[String]) -> bool {
        let lookup = self.lookup();
        self.inputs.dialect.names().lateral_aliases()
            && parts
                .first()
                .is_some_and(|first| self.aliases.iter().any(|alias| lookup.same(first, alias)))
    }

    fn missing(&self, origin: &Origin, parts: &[String], stack: &ScopeStack) -> Error {
        if self.lateral_alias(parts) {
            if self.window_place == Some(crate::rules::WindowPlace::Window) {
                let rules = self.inputs.dialect.windows();
                return self.place(
                    rules.refuse(&crate::rules::WindowRefusal::LateralAlias),
                    origin,
                );
            }
            return self.refuse(&Unsupported::LateralAlias, origin);
        }
        let identifiers = self.inputs.dialect.identifiers();
        if let Some(variable) = parts.iter().find(|part| {
            self.inputs
                .variables
                .iter()
                .any(|declared| identifiers.same(part, declared, false))
        }) {
            return self.refuse(&Unsupported::SessionVariable(variable.clone()), origin);
        }
        self.unresolved(origin, parts, stack)
    }

    fn unresolved(&self, origin: &Origin, parts: &[String], stack: &ScopeStack) -> Error {
        if self.joined_metadata(parts, stack) {
            return self.refuse(&Unsupported::MetadataJoined, origin);
        }
        if self.outer_holds(parts) {
            return self.refuse(&self.outer_refusal(parts, stack), origin);
        }
        if let Some(stop) = self.unresolved_metadata(parts) {
            return self.refuse(&stop, origin);
        }
        let candidates: Vec<Vec<String>> = stack
            .innermost()
            .map(|scope| {
                scope
                    .columns()
                    .filter(|(_, column)| column.expanded())
                    .map(|(entry, column)| {
                        let mut named = entry.qualifiers.first().cloned().unwrap_or_default();
                        named.push(column.name.clone());
                        named
                    })
                    .collect()
            })
            .unwrap_or_default();
        let proposal = self
            .inputs
            .dialect
            .precedence()
            .proposal(parts, &candidates);
        let object = repark_connector_api::quoted(parts);
        let found = if proposal.is_empty() {
            error(
                Condition::UnresolvedColumnWithoutSuggestion,
                &[("objectName", object)],
            )
        } else {
            error(
                Condition::UnresolvedColumnWithSuggestion,
                &[("objectName", object), ("proposal", proposal.join(", "))],
            )
        };
        self.place(found, origin)
    }

    pub(crate) fn path(
        &self,
        origin: &Origin,
        candidate: &Candidate<'_>,
        parts: &[String],
    ) -> Result<Typed, Error> {
        if candidate.depth > 0 {
            return Err(self.refuse(&Unsupported::OuterReference, origin));
        }
        let column = candidate.column;
        self.metadata_read(column, origin)?;
        let base = Bound::Column(Reference {
            id: column.id,
            data_type: column.data_type.clone(),
            nullable: column.nullable,
        });
        self.stepped(origin, base, parts)
    }

    fn outer_path(
        &self,
        origin: &Origin,
        candidate: &Candidate<'_>,
        parts: &[String],
    ) -> Result<Typed, Error> {
        let column = candidate.column;
        if self.joined(column) {
            return Err(self.refuse(&Unsupported::MetadataJoined, origin));
        }
        if candidate.depth > 0 || column.access == Access::Unreachable {
            return Err(self.refuse(&Unsupported::OuterReference, origin));
        }
        self.metadata_read(column, origin)?;
        let base = Bound::Outer(OuterReference {
            id: column.id,
            depth: 1,
            data_type: column.data_type.clone(),
            nullable: column.nullable,
        });
        let mut typed = self.stepped(origin, base, parts)?;
        if let [written] = parts
            && self.misplaced != Some(crate::rules::Misplaced::Where)
        {
            let mut path = candidate
                .entry
                .qualifiers
                .first()
                .cloned()
                .unwrap_or_default();
            path.push(written.clone());
            typed.shape = Shape::Outer(path);
        }
        Ok(typed)
    }

    fn reached(&self, origin: &Origin, parts: &[String]) -> Result<Option<Typed>, Error> {
        let Some(stack) = self.outer.last() else {
            return Ok(None);
        };
        let lookup = Lookup {
            soft: true,
            ..self.lookup()
        };
        let found = lookup.find(stack, parts, |candidate| {
            self.outer_path(origin, candidate, &parts[candidate.at..])
        })?;
        match found {
            Found::Bound(_) if self.window_place == Some(crate::rules::WindowPlace::Window) => {
                let what =
                    self.correlated_what("subquery with an outer reference in a window function");
                Err(self.refuse(&what, origin))
            }
            Found::Bound(typed) => Ok(Some(typed)),
            Found::Ambiguous(_) | Found::Missing => Ok(None),
        }
    }

    fn stepped(&self, origin: &Origin, base: Bound, parts: &[String]) -> Result<Typed, Error> {
        let mut expr = base;
        let Some((written, fields)) = parts.split_first() else {
            return Err(Error::internal("a column was found with no name part"));
        };
        let mut base = vec![written.clone()];
        for field in fields {
            let key = Bound::Literal(Scalar::string(field.clone()));
            let printed = format!("\"{}\"", base.join("."));
            expr = self.step(origin, expr, KeyKind::Name, key, &printed)?;
            base.push(field.clone());
        }
        let shape = if fields.is_empty() {
            Shape::Column(written.clone())
        } else {
            Shape::Path(parts.to_vec())
        };
        Ok(Typed { expr, shape })
    }

    fn extract(&self, origin: &Origin, input: Typed, key: Typed) -> Result<Typed, Error> {
        let text = if let Bound::Literal(Scalar::String(text, _)) = &key.expr {
            Some(text.clone())
        } else {
            None
        };
        let kind = if text.is_some() {
            KeyKind::Text
        } else {
            KeyKind::Value
        };
        let rules = self.inputs.dialect.names();
        let step = rules.step(container(&input.expr.data_type()), kind);
        if step == Step::RefuseBase {
            return Err(self.refuse(
                &Unsupported::Expression("an extraction from a value that is no column"),
                origin,
            ));
        }
        let shape = match (step, text) {
            (Step::Field, Some(text)) => Shape::Field {
                input: Box::new(input.shape),
                key: text,
            },
            (
                Step::Field
                | Step::ArrayFields
                | Step::Item
                | Step::MapValue
                | Step::RefuseBase
                | Step::RefuseKey,
                Some(_) | None,
            ) => Shape::Element {
                input: Box::new(input.shape),
                key: Box::new(key.shape),
            },
        };
        let expr = self.step(origin, input.expr, kind, key.expr, "")?;
        Ok(Typed { expr, shape })
    }

    pub(crate) fn step(
        &self,
        origin: &Origin,
        input: Bound,
        kind: KeyKind,
        key: Bound,
        base: &str,
    ) -> Result<Bound, Error> {
        let data_type = input.data_type();
        let rules = self.inputs.dialect.names();
        match rules.step(container(&data_type), kind) {
            Step::Field => self.field(origin, input, &data_type, &key),
            Step::ArrayFields => Err(self.refuse(&Unsupported::ArrayOfStructField, origin)),
            Step::Item | Step::MapValue => {
                let element = match &data_type {
                    DataType::Array { element, .. } => element.as_ref().clone(),
                    DataType::Map { value, .. } => value.as_ref().clone(),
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
                    | DataType::Struct(_)
                    | DataType::Variant
                    | DataType::Geometry(_)
                    | DataType::Geography(_) => {
                        return Err(Error::internal(
                            "an element step on a value that is no container",
                        ));
                    }
                };
                let key_type = key.data_type();
                let sql = String::new();
                let container = Operand {
                    data_type: &data_type,
                    nullable: input.nullable(),
                    sql: &sql,
                };
                let written = Operand {
                    data_type: &key_type,
                    nullable: key.nullable(),
                    sql: &sql,
                };
                let mode = self.cast_mode();
                let target = self
                    .types()
                    .element(&container, &written, &mode)
                    .map_err(|_| self.unprinted(origin))?;
                let key = match target {
                    Some(target) => {
                        let may_be_null = self.types().may_be_null(&key_type, &target, &mode);
                        self.implicit(origin, key, target, may_be_null)?
                    }
                    None => key,
                };
                Ok(Bound::Element(ElementAccess {
                    input: Box::new(input),
                    key: Box::new(key),
                    mode,
                    data_type: element,
                    nullable: true,
                }))
            }
            Step::RefuseBase => Err(self.place(
                error(
                    Condition::InvalidExtractBaseFieldType,
                    &[
                        ("base", base.to_string()),
                        ("other", format!("\"{}\"", data_type.sql())),
                    ],
                ),
                origin,
            )),
            Step::RefuseKey => Err(self.refuse(
                &Unsupported::Expression("an extraction with this key"),
                origin,
            )),
        }
    }

    fn field(
        &self,
        origin: &Origin,
        input: Bound,
        data_type: &DataType,
        key: &Bound,
    ) -> Result<Bound, Error> {
        let (DataType::Struct(fields), Bound::Literal(Scalar::String(name, _))) = (data_type, key)
        else {
            return Err(Error::internal("a field step without a struct and a name"));
        };
        let lookup = self.lookup();
        let matching: Vec<usize> = fields
            .iter()
            .enumerate()
            .filter(|(_, field)| lookup.same(name, field.name()))
            .map(|(at, _)| at)
            .collect();
        let at = match matching.as_slice() {
            [at] => *at,
            [] => {
                let names: Vec<String> = fields.iter().map(|field| quoted(field.name())).collect();
                return Err(self.place(
                    error(
                        Condition::FieldNotFound,
                        &[("fieldName", quoted(name)), ("fields", names.join(", "))],
                    ),
                    origin,
                ));
            }
            [_, _, ..] => {
                return Err(self.refuse(
                    &Unsupported::Expression("a field name that matches two fields"),
                    origin,
                ));
            }
        };
        let ordinal = u32::try_from(at).map_err(|_| Error::internal("a struct field ordinal"))?;
        input
            .get_field(ordinal)
            .ok_or_else(|| Error::internal("a field step on a struct that lost the field"))
    }
}
