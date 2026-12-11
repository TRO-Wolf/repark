use repark_error::{Condition, Error};
use repark_function_api::{
    Column as Made, FunctionId, Kind, MAX_ARGUMENTS, Output, ResolvedSignature, Written,
};
use repark_plan_logical::{
    Call, Column, Expr as Bound, Generate, Plan, ProjectItem, Reference, Subquery, SubqueryKind,
};
use repark_plan_spec::{
    CallScope, Cte, Expr, ExprKind, Name, NullTreatment, Origin, Relation, Visit, Walk,
};
use repark_types::{DataType, Scalar};

use crate::analyze::Binder;
use crate::lateral::{correlated, holds_subquery, planned};
use crate::output::Shape;
use crate::relation::{From, OutputItem, entries_of, stack_of};
use crate::rules::{
    GeneratorPlace, GeneratorRefusal, Naming, RelationKind as Named, TableFunction,
};
use crate::scope::{Access, Entry, ScopeColumn, ScopeStack, Sees};
use crate::unsupported::Unsupported;

#[derive(Clone, Copy)]
pub(crate) struct GeneratorMode {
    pub outer: bool,
    pub lateral_left: bool,
}

impl GeneratorMode {
    pub(crate) const fn local(outer: bool) -> Self {
        Self {
            outer,
            lateral_left: false,
        }
    }

    pub(crate) const fn lateral(outer: bool) -> Self {
        Self {
            outer,
            lateral_left: true,
        }
    }
}

pub(crate) struct Generated {
    pub call: Call,
    pub outer: bool,
    pub columns: Vec<Column>,
}

impl Generated {
    pub(crate) fn over(self, input: Plan) -> Plan {
        Plan::Generate(Generate {
            input: Box::new(input),
            call: self.call,
            outer: self.outer,
            columns: self.columns,
        })
    }
}

type Item = (ProjectItem, OutputItem);

fn plain_call(expr: &Expr) -> Option<(&str, &[Expr])> {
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
        return None;
    };
    let plain = !*distinct
        && filter.is_none()
        && matches!(nulls, NullTreatment::Unspecified)
        && within_group.is_empty()
        && matches!(scope, CallScope::Any);
    match name.parts() {
        Some([single]) if plain => Some((single.as_str(), args.as_slice())),
        Some(_) | None => None,
    }
}

pub(crate) fn reads_a_column(args: &[Expr]) -> bool {
    let mut found = false;
    for arg in args {
        arg.walk(&mut |visit| {
            if let Visit::Expr(expr) = visit
                && matches!(expr.kind, ExprKind::Column { .. } | ExprKind::Star { .. })
            {
                found = true;
            }
        });
    }
    found
}

pub(crate) fn in_or_exists(found: &Subquery) -> bool {
    !matches!(found.kind, SubqueryKind::Scalar)
}

fn hosted_subquery(
    arguments: &[Bound],
    [predicate, scalar]: [Unsupported; 2],
) -> Option<Unsupported> {
    let open = || arguments.iter().collect();
    if holds_subquery(open(), in_or_exists) {
        return Some(predicate);
    }
    holds_subquery(open(), correlated).then_some(scalar)
}

pub(crate) fn scope_columns(columns: &[Column], names: &[String]) -> Vec<ScopeColumn> {
    columns
        .iter()
        .enumerate()
        .map(|(at, column)| ScopeColumn {
            name: names.get(at).unwrap_or(&column.label).clone(),
            id: column.id,
            data_type: column.data_type.clone(),
            nullable: column.nullable,
            access: Access::Visible,
        })
        .collect()
}

fn literal_whole(scalar: &Scalar) -> Option<i64> {
    if let Scalar::Long(found) = scalar {
        return Some(*found);
    }
    if let Scalar::Integer(found) = scalar {
        return Some(i64::from(*found));
    }
    if let Scalar::Short(found) = scalar {
        return Some(i64::from(*found));
    }
    if let Scalar::Byte(found) = scalar {
        return Some(i64::from(*found));
    }
    if let Scalar::Decimal(found) = scalar {
        let unit = 10_i128.checked_pow(u32::from(found.data_type().scale()))?;
        return i64::try_from(found.unscaled().checked_div(unit)?).ok();
    }
    None
}

fn fits(found: i64, data_type: &DataType) -> bool {
    if matches!(data_type, DataType::Long) {
        return true;
    }
    if matches!(data_type, DataType::Integer) {
        return i32::try_from(found).is_ok();
    }
    if matches!(data_type, DataType::Short) {
        return i16::try_from(found).is_ok();
    }
    matches!(data_type, DataType::Byte) && i8::try_from(found).is_ok()
}

fn whole(value: &Bound) -> Option<i64> {
    if let Bound::Literal(scalar) = value {
        return literal_whole(scalar);
    }
    if let Bound::Cast(cast) = value
        && let Bound::Literal(scalar) = cast.input.as_ref()
    {
        let found = literal_whole(scalar)?;
        return fits(found, &cast.data_type).then_some(found);
    }
    None
}

fn holds_outer(expr: &Bound, lateral_left: bool) -> bool {
    let mut open = vec![(expr, 0_u32)];
    while let Some((next, depth)) = open.pop() {
        if let Bound::Outer(found) = next
            && (found.depth > depth || (lateral_left && found.depth == depth))
        {
            return true;
        }
        if lateral_left && depth == 0 && matches!(next, Bound::Column(_)) {
            return true;
        }
        if let Some(plan) = next.subquery_plan() {
            for inner in planned(plan) {
                open.push((inner, depth.saturating_add(1)));
            }
        }
        for child in next.children() {
            open.push((child, depth));
        }
    }
    false
}

impl Binder<'_> {
    pub(crate) fn is_generator(&self, name: &str, count: usize) -> bool {
        count <= MAX_ARGUMENTS
            && self
                .inputs
                .functions
                .resolve(name, &vec![Written::Positional; count])
                .is_ok_and(|resolved| matches!(resolved.declaration.kind(), Kind::Generator(_)))
    }

    pub(crate) fn qualified(&self, alias: Option<&String>) -> Vec<Vec<String>> {
        alias.map_or_else(Vec::new, |alias| {
            self.inputs.dialect.names().qualifiers(Naming {
                kind: Named::Derived,
                name: std::slice::from_ref(alias),
                alias: Some(alias),
            })
        })
    }

    pub(crate) fn generated_call(
        &mut self,
        origin: &Origin,
        name: &str,
        args: &[Expr],
        stack: &ScopeStack,
        names: &[String],
        place: GeneratorMode,
    ) -> Result<Generated, Error> {
        let declaration = self.declared_any(origin, name, args.len())?;
        let Kind::Generator(shape) = declaration.kind() else {
            return Err(Error::internal("a generator was expected"));
        };
        let held = self.generator_place.replace(GeneratorPlace::Nested);
        let windows = self.windows.as_ref().map(Vec::len);
        let mut given = Vec::with_capacity(args.len());
        let mut failed = None;
        for arg in args {
            match self.expr(arg, stack) {
                Ok(typed) => given.push(typed),
                Err(error) => {
                    failed = Some(error);
                    break;
                }
            }
        }
        self.generator_place = held;
        if let Some(error) = failed {
            return Err(error);
        }
        if self.windows.as_ref().map(Vec::len) != windows {
            let what = Unsupported::Expression("a window function in a generator argument");
            return Err(self.refuse(&what, origin));
        }
        let outer_stack_count = declaration.id().name() == "stack"
            && given
                .first()
                .is_some_and(|first| holds_outer(&first.expr, place.lateral_left));
        let typed = match self.call_typed(origin, declaration, given, None) {
            Ok(typed) => typed,
            Err(error)
                if outer_stack_count
                    && error.condition() == Condition::DatatypeMismatchNonFoldableInput =>
            {
                return Err(self.refuse(&Unsupported::StackOuterCount, origin));
            }
            Err(error) => return Err(error),
        };
        let Bound::Call(call) = typed.expr else {
            return Err(self.refuse(&Unsupported::FunctionKind(name.to_string()), origin));
        };
        let Output::Columns(made) = call.signature.output().clone() else {
            return Err(Error::internal("a generator returns one value"));
        };
        if !names.is_empty() && names.len() != made.len() {
            let refusal = GeneratorRefusal::Aliases {
                expected: made.len(),
                names,
            };
            let error = self.inputs.dialect.generators().refuse(&refusal);
            return Err(self.place(error, origin));
        }
        let outer = place.outer || shape.outer;
        let mut columns = Vec::with_capacity(made.len());
        for (at, made) in made.iter().enumerate() {
            let label = names.get(at).map_or(made.name.as_str(), String::as_str);
            let nullable = made.nullable || outer;
            columns.push(self.ids.column(label, made.data_type.clone(), nullable));
        }
        Ok(Generated {
            call,
            outer,
            columns,
        })
    }

    pub(crate) fn generator_item(
        &mut self,
        item: &Expr,
        stack: &ScopeStack,
    ) -> Result<Option<Vec<Item>>, Error> {
        if self.generated.is_none() {
            return Ok(None);
        }
        let (value, names) = if let ExprKind::Alias {
            value,
            names,
            metadata,
        } = &item.kind
            && metadata.is_empty()
        {
            (value.as_ref(), names.as_slice())
        } else {
            (item, [].as_slice())
        };
        let Some((name, args)) = plain_call(value) else {
            return Ok(None);
        };
        if !self.is_generator(name, args.len()) {
            return Ok(None);
        }
        let generated = self.generated_call(
            &value.origin,
            name,
            args,
            stack,
            names,
            GeneratorMode::local(false),
        )?;
        let refused = [
            Unsupported::Expression("an IN or EXISTS subquery in a generator argument"),
            Unsupported::Expression("a correlated subquery in a generator argument"),
        ];
        if let Some(what) = hosted_subquery(&generated.call.arguments, refused) {
            return Err(self.refuse(&what, &value.origin));
        }
        let mut items = Vec::with_capacity(generated.columns.len());
        for column in &generated.columns {
            let shape = Shape::Alias(column.label.clone());
            let Some(name) = self.inputs.dialect.output().name(&shape) else {
                return Err(self.refuse(&Unsupported::OutputName("a generator"), &item.origin));
            };
            let reference = Reference {
                id: column.id,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
            };
            let output = OutputItem {
                id: column.id,
                name,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
            };
            items.push((ProjectItem::Keep(reference), output));
        }
        if let Some(pending) = self.generated.as_mut() {
            pending.push(generated);
        }
        Ok(Some(items))
    }

    pub(crate) fn lateral_view<'q>(
        &mut self,
        input: &'q Relation,
        generator: &Expr,
        (outer, alias, names): (bool, Option<&String>, &[String]),
        ctes: &[&'q Cte],
    ) -> Result<From, Error> {
        let from = self.source(input, ctes)?;
        let Some((name, args)) = plain_call(generator) else {
            return Err(self.refuse(&Unsupported::Generator, &generator.origin));
        };
        if !self.is_generator(name, args.len()) {
            let held = args.len() <= MAX_ARGUMENTS
                && self
                    .inputs
                    .functions
                    .resolve(name, &vec![Written::Positional; args.len()])
                    .is_ok();
            if !held {
                let what = Unsupported::UnknownFunction(name.to_string());
                return Err(self.refuse(&what, &generator.origin));
            }
            let refusal = GeneratorRefusal::NotGenerator { name };
            let error = self.inputs.dialect.generators().refuse(&refusal);
            return Err(self.place(error, &generator.origin));
        }
        let stack = stack_of(from.entries);
        let generated = self.generated_call(
            &generator.origin,
            name,
            args,
            &stack,
            names,
            GeneratorMode::local(outer),
        )?;
        let refused = [
            Unsupported::Lateral("VIEW over an IN or EXISTS subquery"),
            Unsupported::Lateral("VIEW over a correlated subquery"),
        ];
        if let Some(what) = hosted_subquery(&generated.call.arguments, refused) {
            return Err(self.refuse(&what, &generator.origin));
        }
        let entry = Entry {
            qualifiers: self.qualified(alias),
            columns: scope_columns(&generated.columns, &[]),
            sees: Sees::ALL,
        };
        let mut entries = entries_of(stack);
        entries.push(entry);
        Ok(From {
            plan: generated.over(from.plan),
            entries,
        })
    }

    pub(crate) fn table_function(
        &mut self,
        origin: &Origin,
        (name, args): (&Name, &[Expr]),
        alias: Option<&String>,
        renames: &[String],
    ) -> Result<From, Error> {
        let Some([single]) = name.parts() else {
            return Err(self.refuse(&Unsupported::CallForm("a qualified name"), origin));
        };
        if reads_a_column(args) {
            return Err(self.refuse(&Unsupported::LateralReference, origin));
        }
        let held = std::mem::replace(&mut self.table_arguments, true);
        let generated = self.table_call(origin, single, args);
        self.table_arguments = held;
        let generated = generated?;
        let rules = self.inputs.dialect.generators();
        if !renames.is_empty() && renames.len() != generated.columns.len() {
            let refusal = GeneratorRefusal::TableAliases {
                name: single,
                expected: generated.columns.len(),
                found: renames.len(),
            };
            return Err(self.place(rules.refuse(&refusal), origin));
        }
        let entry = Entry {
            qualifiers: self.qualified(alias),
            columns: scope_columns(&generated.columns, renames),
            sees: Sees::ALL,
        };
        Ok(From {
            plan: generated.over(Plan::one_row()),
            entries: vec![entry],
        })
    }

    fn table_call(
        &mut self,
        origin: &Origin,
        single: &str,
        args: &[Expr],
    ) -> Result<Generated, Error> {
        let rules = self.inputs.dialect.generators();
        match rules.table_function(single) {
            None => {
                let refusal = GeneratorRefusal::NotTableFunction { name: single };
                Err(self.place(rules.refuse(&refusal), origin))
            }
            Some(TableFunction::Range) => self.range(origin, args),
            Some(TableFunction::Generator) => {
                if !self.is_generator(single, args.len()) {
                    let what = Unsupported::UnknownFunction(single.to_string());
                    return Err(self.refuse(&what, origin));
                }
                self.generated_call(
                    origin,
                    single,
                    args,
                    &ScopeStack::new(),
                    &[],
                    GeneratorMode::local(false),
                )
            }
        }
    }

    fn range(&mut self, origin: &Origin, args: &[Expr]) -> Result<Generated, Error> {
        let rules = self.inputs.dialect.generators();
        if args.is_empty() || args.len() > 4 {
            let refusal = GeneratorRefusal::RangeArity { found: args.len() };
            return Err(self.place(rules.refuse(&refusal), origin));
        }
        let mut values = Vec::with_capacity(args.len());
        for arg in args {
            let bound = self.expr(arg, &ScopeStack::new())?;
            let Some(value) = whole(&bound.expr) else {
                let what = Unsupported::Expression("a range argument that is no whole number");
                return Err(self.refuse(&what, &arg.origin));
            };
            values.push(value);
        }
        let (start, end, step) = match values.as_slice() {
            [end] => (0, *end, 1),
            [start, end] => (*start, *end, 1),
            [start, end, step, ..] => (*start, *end, *step),
            [] => return Err(Error::internal("a range with no argument")),
        };
        if step == 0 {
            return Err(self.refuse(&Unsupported::Expression("a range step of 0"), origin));
        }
        let mut arguments = vec![
            Bound::Literal(Scalar::Long(start)),
            Bound::Literal(Scalar::Long(end)),
            Bound::Literal(Scalar::Long(step)),
        ];
        let mut types = vec![DataType::Long; 3];
        if let Some(slices) = values.get(3) {
            let Ok(slices) = i32::try_from(*slices) else {
                let what = Unsupported::Expression("a range slice count beyond an INT");
                return Err(self.refuse(&what, origin));
            };
            arguments.push(Bound::Literal(Scalar::Integer(slices)));
            types.push(DataType::Integer);
        }
        let label = rules.range_column();
        let made = Made {
            name: label.to_string(),
            data_type: DataType::Long,
            nullable: false,
        };
        let id = FunctionId::builtin("range").map_err(|error| self.place(error, origin))?;
        let output = Output::Columns(vec![made]);
        let signature = ResolvedSignature::new(id, types, output, self.mode.clone(), false)
            .map_err(|error| self.place(error, origin))?;
        let column = self.ids.column(label, DataType::Long, false);
        Ok(Generated {
            call: Call {
                signature,
                arguments,
            },
            outer: false,
            columns: vec![column],
        })
    }
}
