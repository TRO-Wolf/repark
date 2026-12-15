use std::collections::BTreeSet;

use repark_error::Error;
use repark_function_api::{Output, ResolvedSignature};
use repark_types::DataType;

use super::{Check, Scope, same_type};
use crate::expr::{
    AggregateCall, Call, Case, ElementAccess, Expr, FieldAccess, Lambda, OuterReference, Reference,
    SortKey, Subquery, SubqueryKind, WindowCall, WindowFunction, output_of,
};
use crate::id::ColumnId;
use crate::invariant::Invariant;
use crate::plan::{Plan, Shown};

fn kind_of(data_type: &DataType) -> String {
    data_type.simple_string()
}

impl<'a> Check<'a> {
    pub(super) fn expr(&mut self, expr: &'a Expr, sees: &[Shown<'a>]) -> Result<(), Error> {
        match expr {
            Expr::Column(reference) => self.column(reference, sees),
            Expr::Outer(reference) => self.outer(reference, sees),
            Expr::Variable(reference) => self.variable(reference),
            Expr::Literal(_) => Ok(()),
            Expr::Call(call) => self.call(call, sees),
            Expr::Cast(cast) => {
                self.expr(&cast.input, sees)?;
                if cast.input.nullable() && !cast.nullable {
                    return Err(self.fail(
                        Invariant::Types,
                        format!(
                            "a cast to {} stores not null over an input that may be null",
                            kind_of(&cast.data_type)
                        ),
                    ));
                }
                Ok(())
            }
            Expr::Case(case) => self.case(case, sees),
            Expr::Field(access) => self.field(access, sees),
            Expr::Element(access) => self.element(access, sees),
            Expr::Lambda(lambda) => self.lambda(lambda, sees),
            Expr::Subquery(subquery) => self.subquery(subquery, sees),
        }
    }

    fn agrees(
        &self,
        what: &str,
        id: ColumnId,
        stored: (&DataType, bool),
        shown: &Shown<'_>,
    ) -> Result<(), Error> {
        if !stored.0.equals_exact(shown.data_type) {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "{what} #{} stores the type {}, its producer gives {}",
                    id.get(),
                    kind_of(stored.0),
                    kind_of(shown.data_type)
                ),
            ));
        }
        if stored.1 != shown.nullable {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "{what} #{} stores nullable {}, what it sees is nullable {}",
                    id.get(),
                    stored.1,
                    shown.nullable
                ),
            ));
        }
        Ok(())
    }

    fn elsewhere(&self, id: ColumnId) -> bool {
        self.scopes
            .iter()
            .any(|scope| scope.shown.iter().any(|s| s.id == id))
    }

    pub(super) fn column(&self, reference: &Reference, sees: &[Shown<'a>]) -> Result<(), Error> {
        match sees.iter().find(|s| s.id == reference.id) {
            Some(shown) => self.agrees(
                "the reference",
                reference.id,
                (&reference.data_type, reference.nullable),
                shown,
            ),
            None if self.elsewhere(reference.id) => Err(self.fail(
                Invariant::Correlation,
                format!(
                    "#{} belongs to an outer scope and is referenced without its depth",
                    reference.id.get()
                ),
            )),
            None => Err(self.fail(
                Invariant::OneProducer,
                format!("#{} is not shown to this operator", reference.id.get()),
            )),
        }
    }

    fn outer(&mut self, reference: &OuterReference, sees: &[Shown<'a>]) -> Result<(), Error> {
        let levels = self.scopes.len();
        let depth = usize::try_from(reference.depth).unwrap_or(usize::MAX);
        let at = (1..=levels).contains(&depth).then(|| levels - depth);
        let found = at.and_then(|at| {
            self.scopes
                .get(at)
                .and_then(|scope| scope.shown.iter().find(|s| s.id == reference.id))
                .map(|shown| (at, *shown))
        });
        let Some((at, shown)) = found else {
            if self.elsewhere(reference.id) || sees.iter().any(|s| s.id == reference.id) {
                return Err(self.fail(
                    Invariant::Correlation,
                    format!(
                        "outer #{} at depth {} does not reach the scope that shows it",
                        reference.id.get(),
                        reference.depth
                    ),
                ));
            }
            return Err(self.fail(
                Invariant::OneProducer,
                format!(
                    "outer #{} is shown by no enclosing scope",
                    reference.id.get()
                ),
            ));
        };
        self.agrees(
            "the outer reference",
            reference.id,
            (&reference.data_type, reference.nullable),
            &shown,
        )?;
        if let Some(scope) = self.scopes.get_mut(at) {
            scope.used.insert(reference.id);
        }
        Ok(())
    }

    fn variable(&self, reference: &Reference) -> Result<(), Error> {
        match self.variables.iter().rev().find(|s| s.id == reference.id) {
            Some(shown) => self.agrees(
                "the lambda variable",
                reference.id,
                (&reference.data_type, reference.nullable),
                shown,
            ),
            None => Err(self.fail(
                Invariant::OneProducer,
                format!(
                    "lambda variable #{} is not bound by an enclosing lambda",
                    reference.id.get()
                ),
            )),
        }
    }

    pub(super) fn signed(
        &mut self,
        signature: &ResolvedSignature,
        arguments: &'a [Expr],
        sees: &[Shown<'a>],
    ) -> Result<(), Error> {
        for argument in arguments {
            self.expr(argument, sees)?;
        }
        let wanted = signature.arguments();
        if wanted.len() != arguments.len() {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "a call of {} has {} arguments, its signature takes {}",
                    signature.id(),
                    arguments.len(),
                    wanted.len()
                ),
            ));
        }
        for (index, (argument, wanted)) in arguments.iter().zip(wanted).enumerate() {
            let found = argument.data_type();
            if !same_type(&found, wanted) {
                return Err(self.fail(
                    Invariant::Types,
                    format!(
                        "argument {} of {} is {}, its signature takes {}",
                        index + 1,
                        signature.id(),
                        kind_of(&found),
                        kind_of(wanted)
                    ),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn call(&mut self, call: &'a Call, sees: &[Shown<'a>]) -> Result<(), Error> {
        self.signed(&call.signature, &call.arguments, sees)?;
        if output_of(&call.signature).is_none() {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "{} returns columns and is called as a value",
                    call.signature.id()
                ),
            ));
        }
        Ok(())
    }

    fn case(&mut self, case: &'a Case, sees: &[Shown<'a>]) -> Result<(), Error> {
        let mut nullable = case.otherwise.as_ref().is_none_or(|e| e.nullable());
        for branch in &case.branches {
            self.expr(&branch.condition, sees)?;
            self.boolean("a CASE condition", &branch.condition.data_type())?;
            self.expr(&branch.value, sees)?;
            nullable |= branch.value.nullable();
        }
        if let Some(otherwise) = &case.otherwise {
            self.expr(otherwise, sees)?;
        }
        let values = case
            .branches
            .iter()
            .map(|b| &b.value)
            .chain(case.otherwise.as_deref());
        for value in values {
            let found = value.data_type();
            if !same_type(&found, &case.data_type) {
                return Err(self.fail(
                    Invariant::Types,
                    format!(
                        "a CASE value is {}, the CASE is {}",
                        kind_of(&found),
                        kind_of(&case.data_type)
                    ),
                ));
            }
        }
        if nullable != case.nullable {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "a CASE stores nullable {}, its values give {nullable}",
                    case.nullable
                ),
            ));
        }
        Ok(())
    }

    fn field(&mut self, access: &'a FieldAccess, sees: &[Shown<'a>]) -> Result<(), Error> {
        self.expr(&access.input, sees)?;
        let input = access.input.data_type();
        let field = match &input {
            DataType::Struct(fields) => {
                fields.get(usize::try_from(access.ordinal).unwrap_or(usize::MAX))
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
            | DataType::Array { .. }
            | DataType::Map { .. }
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => None,
        };
        let Some(field) = field else {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "field {} is read from a value of the type {}",
                    access.ordinal,
                    kind_of(&input)
                ),
            ));
        };
        let nullable = access.input.nullable() || field.nullable();
        if !access.data_type.equals_exact(field.data_type()) || access.nullable != nullable {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "field {} stores {} nullable {}, the struct gives {} nullable {nullable}",
                    access.ordinal,
                    kind_of(&access.data_type),
                    access.nullable,
                    kind_of(field.data_type())
                ),
            ));
        }
        Ok(())
    }

    fn element(&mut self, access: &'a ElementAccess, sees: &[Shown<'a>]) -> Result<(), Error> {
        self.expr(&access.input, sees)?;
        self.expr(&access.key, sees)?;
        let input = access.input.data_type();
        let element = match &input {
            DataType::Array {
                element,
                contains_null,
            } => Some((element.as_ref().clone(), *contains_null)),
            DataType::Map {
                value,
                value_contains_null,
                ..
            } => Some((value.as_ref().clone(), *value_contains_null)),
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
            | DataType::Geography(_) => None,
        };
        let Some((element, contains_null)) = element else {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "an element is read from a value of the type {}",
                    kind_of(&input)
                ),
            ));
        };
        let floor = access.input.nullable() || access.key.nullable() || contains_null;
        if !access.data_type.equals_exact(&element) || (floor && !access.nullable) {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "an element stores {} nullable {}, the container gives {}",
                    kind_of(&access.data_type),
                    access.nullable,
                    kind_of(&element)
                ),
            ));
        }
        Ok(())
    }

    fn lambda(&mut self, lambda: &'a Lambda, sees: &[Shown<'a>]) -> Result<(), Error> {
        for parameter in &lambda.parameters {
            self.produce(parameter)?;
        }
        let before = self.variables.len();
        self.variables
            .extend(lambda.parameters.iter().map(|p| Shown {
                id: p.id,
                data_type: &p.data_type,
                nullable: p.nullable,
            }));
        let result = self.expr(&lambda.body, sees);
        self.variables.truncate(before);
        result
    }

    pub(super) fn nested(
        &mut self,
        what: &'static str,
        plan: &'a Plan,
        outer: &[Shown<'a>],
        correlation: &[ColumnId],
    ) -> Result<Vec<Shown<'a>>, Error> {
        self.scopes.push(Scope {
            shown: outer.to_vec(),
            used: BTreeSet::new(),
        });
        self.path.push(what);
        let shown = self.plan(plan);
        self.path.pop();
        let used = self
            .scopes
            .pop()
            .map(|scope| scope.used)
            .unwrap_or_default();
        let shown = shown?;
        let listed: BTreeSet<ColumnId> = correlation.iter().copied().collect();
        let sorted = correlation.windows(2).all(|pair| pair[0] < pair[1]);
        if used != listed || !sorted {
            let ids = |set: &BTreeSet<ColumnId>| {
                set.iter()
                    .map(|id| format!("#{}", id.get()))
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            return Err(self.fail(
                Invariant::Correlation,
                format!(
                    "the {what} lists correlation [{}] and uses [{}]",
                    correlation
                        .iter()
                        .map(|id| format!("#{}", id.get()))
                        .collect::<Vec<_>>()
                        .join(" "),
                    ids(&used)
                ),
            ));
        }
        Ok(shown)
    }

    fn subquery(&mut self, subquery: &'a Subquery, sees: &[Shown<'a>]) -> Result<(), Error> {
        match &subquery.kind {
            SubqueryKind::Scalar | SubqueryKind::Exists => {}
            SubqueryKind::In { values } => {
                for value in values {
                    self.expr(value, sees)?;
                }
            }
            SubqueryKind::Quantified { value, .. } => self.expr(value, sees)?,
        }
        let shown = self.nested("subquery", &subquery.plan, sees, &subquery.correlation)?;
        let (data_type, nullable) = match &subquery.kind {
            SubqueryKind::Scalar => {
                let [only] = shown.as_slice() else {
                    return Err(self.single(shown.len()));
                };
                (only.data_type.clone(), Some(true))
            }
            SubqueryKind::Exists => (DataType::Boolean, Some(false)),
            SubqueryKind::In { values } => {
                if values.len() != shown.len() {
                    return Err(self.fail(
                        Invariant::Types,
                        format!(
                            "IN compares {} values with {} columns",
                            values.len(),
                            shown.len()
                        ),
                    ));
                }
                for (value, column) in values.iter().zip(&shown) {
                    if !same_type(&value.data_type(), column.data_type) {
                        return Err(self.fail(
                            Invariant::Types,
                            format!(
                                "IN compares {} with {}",
                                kind_of(&value.data_type()),
                                kind_of(column.data_type)
                            ),
                        ));
                    }
                }
                let floor = values.iter().any(Expr::nullable) || shown.iter().any(|s| s.nullable);
                if floor && !subquery.nullable {
                    return Err(self.fail(
                        Invariant::Types,
                        "an IN subquery stores not null over values that may be null".to_string(),
                    ));
                }
                (DataType::Boolean, None)
            }
            SubqueryKind::Quantified {
                value, comparison, ..
            } => {
                let [only] = shown.as_slice() else {
                    return Err(self.single(shown.len()));
                };
                let wanted = comparison.arguments();
                let fits = wanted.len() == 2
                    && wanted
                        .first()
                        .is_some_and(|w| same_type(&value.data_type(), w))
                    && wanted.get(1).is_some_and(|w| same_type(only.data_type, w));
                if !fits {
                    return Err(self.fail(
                        Invariant::Types,
                        format!(
                            "the quantified comparison {} does not take {} and {}",
                            comparison.id(),
                            kind_of(&value.data_type()),
                            kind_of(only.data_type)
                        ),
                    ));
                }
                (DataType::Boolean, None)
            }
        };
        if !subquery.data_type.equals_exact(&data_type)
            || nullable.is_some_and(|n| n != subquery.nullable)
        {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "a subquery stores {} nullable {}, its plan gives {}",
                    kind_of(&subquery.data_type),
                    subquery.nullable,
                    kind_of(&data_type)
                ),
            ));
        }
        Ok(())
    }

    fn single(&self, count: usize) -> Error {
        self.fail(
            Invariant::Types,
            format!("a subquery used as one value shows {count} columns"),
        )
    }

    pub(super) fn keys(&mut self, keys: &'a [SortKey], sees: &[Shown<'a>]) -> Result<(), Error> {
        for key in keys {
            self.expr(&key.value, sees)?;
        }
        Ok(())
    }

    pub(super) fn aggregate_call(
        &mut self,
        call: &'a AggregateCall,
        sees: &[Shown<'a>],
    ) -> Result<(), Error> {
        self.signed(&call.signature, &call.arguments, sees)?;
        if let Some(filter) = &call.filter {
            self.expr(filter, sees)?;
            self.boolean("an aggregate's filter", &filter.data_type())?;
        }
        self.keys(&call.order, sees)
    }

    pub(super) fn window_call(
        &mut self,
        call: &'a WindowCall,
        sees: &[Shown<'a>],
    ) -> Result<(), Error> {
        match &call.function {
            WindowFunction::Aggregate(aggregate) => self.aggregate_call(aggregate, sees)?,
            WindowFunction::Window(function) => {
                self.signed(&function.signature, &function.arguments, sees)?;
            }
        }
        for value in &call.partition {
            self.expr(value, sees)?;
        }
        self.keys(&call.order, sees)?;
        for bound in [&call.frame.start, &call.frame.end] {
            if let Some(offset) = bound.offset() {
                self.expr(offset, sees)?;
            }
        }
        Ok(())
    }

    pub(super) fn computes(
        &self,
        column: &crate::id::Column,
        signature: &ResolvedSignature,
    ) -> Result<(), Error> {
        let Output::Value {
            data_type,
            nullable,
        } = signature.output()
        else {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "{} returns columns where one value is defined",
                    signature.id()
                ),
            ));
        };
        if !column.data_type.equals_exact(data_type) || column.nullable != *nullable {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "{}#{} is {} nullable {}, {} gives {} nullable {nullable}",
                    column.label,
                    column.id.get(),
                    kind_of(&column.data_type),
                    column.nullable,
                    signature.id(),
                    kind_of(data_type)
                ),
            ));
        }
        Ok(())
    }
}
