use repark_error::stack::PLAN_NESTING_LIMIT;
use repark_error::{Condition, Error};
use repark_function_api::{
    Determinism, FunctionId, Origin as FunctionOrigin, Output as CallOutput,
};
use repark_plan_logical::{Call, Expr as Bound, Limit, Plan, Values};
use repark_plan_spec::{Cte, Expr, Origin, Relation};
use repark_types::{
    ArrayValue, DataType, DayTimeValue, DecimalType, DecimalValue, MapValue, Scalar, StructValue,
    YearMonthValue,
};

use crate::analyze::Binder;
use crate::derived::entry_of;
use crate::output::Shape;
use crate::relation::{From, Output, OutputItem, stack_of};
use crate::rules::{LimitClause, LimitValue, Naming, Nanos, RelationKind as Named};
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

const UNNAMED_NANOS: &str = "the output name of an inline table column";

enum Constancy {
    Constant,
    Undeclared(String),
    Varies,
}

fn constructor_name(id: &FunctionId) -> Option<&'static str> {
    if !matches!(id.origin(), FunctionOrigin::Builtin) {
        return None;
    }
    match id.name() {
        "array" => Some("array"),
        "map" => Some("map"),
        "named_struct" => Some("named_struct"),
        _ => None,
    }
}

fn first_constructor(expr: &Bound) -> Option<&'static str> {
    let mut pending = vec![expr];
    while let Some(current) = pending.pop() {
        if let Bound::Call(call) = current
            && let Some(name) = constructor_name(call.signature.id())
        {
            return Some(name);
        }
        pending.extend(current.children());
    }
    None
}

fn safe_leaf_cast(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Byte, DataType::Decimal(d)) => d.precision().saturating_sub(d.scale()) >= 3,
        (DataType::Short, DataType::Decimal(d)) => d.precision().saturating_sub(d.scale()) >= 5,
        (DataType::Integer, DataType::Decimal(d)) => d.precision().saturating_sub(d.scale()) >= 10,
        (DataType::Long, DataType::Decimal(d)) => d.precision().saturating_sub(d.scale()) >= 20,
        (DataType::Decimal(a), DataType::Decimal(b)) => {
            b.scale() >= a.scale()
                && b.precision().saturating_sub(b.scale())
                    >= a.precision().saturating_sub(a.scale())
        }
        (DataType::YearMonthInterval(a), DataType::YearMonthInterval(b)) => {
            b.start() <= a.start() && a.end() <= b.end()
        }
        (DataType::DayTimeInterval(a), DataType::DayTimeInterval(b)) => {
            b.start() <= a.start() && a.end() <= b.end()
        }
        (
            DataType::Byte,
            DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double,
        )
        | (
            DataType::Short,
            DataType::Integer | DataType::Long | DataType::Float | DataType::Double,
        )
        | (DataType::Integer, DataType::Long | DataType::Float | DataType::Double)
        | (DataType::Long | DataType::Decimal(_), DataType::Float | DataType::Double)
        | (DataType::Float, DataType::Double)
        | (
            DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Binary
            | DataType::String(_),
            DataType::String(_),
        ) => true,
        (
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
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_),
            _,
        ) => false,
    }
}

fn safe_cast_types(from: &DataType, to: &DataType) -> bool {
    let mut pending = vec![(from, to)];
    while let Some((left, right)) = pending.pop() {
        if left == right || matches!(left, DataType::Null) {
            continue;
        }
        match (left, right) {
            (
                DataType::Array {
                    element: a,
                    contains_null: an,
                },
                DataType::Array {
                    element: b,
                    contains_null: bn,
                },
            ) => {
                if *an && !*bn {
                    return false;
                }
                pending.push((a, b));
            }
            (
                DataType::Map {
                    key: ka,
                    value: va,
                    value_contains_null: an,
                },
                DataType::Map {
                    key: kb,
                    value: vb,
                    value_contains_null: bn,
                },
            ) => {
                if *an && !*bn {
                    return false;
                }
                pending.push((ka, kb));
                pending.push((va, vb));
            }
            (DataType::Struct(fa), DataType::Struct(fb)) => {
                if fa.len() != fb.len() {
                    return false;
                }
                for (a, b) in fa.iter().zip(fb) {
                    if a.nullable() && !b.nullable() {
                        return false;
                    }
                    pending.push((a.data_type(), b.data_type()));
                }
            }
            (a, b) => {
                if !safe_leaf_cast(a, b) {
                    return false;
                }
            }
        }
    }
    true
}

fn binary_collations(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::String(collation) => {
                if !collation.is_utf8_binary() {
                    return false;
                }
            }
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
            | DataType::Geography(_) => {}
        }
    }
    true
}

fn scale_integral(value: i128, target: DecimalType) -> Option<Scalar> {
    let factor = 10_i128.checked_pow(u32::from(target.scale()))?;
    let scaled = value.checked_mul(factor)?;
    DecimalValue::new(scaled, target).ok().map(Scalar::Decimal)
}

fn scale_decimal(value: DecimalValue, target: DecimalType) -> Option<Scalar> {
    let shift = target.scale().checked_sub(value.data_type().scale())?;
    let factor = 10_i128.checked_pow(u32::from(shift))?;
    let scaled = value.unscaled().checked_mul(factor)?;
    DecimalValue::new(scaled, target).ok().map(Scalar::Decimal)
}

fn cast_leaf_scalar(value: &Scalar, to: &DataType) -> Option<Scalar> {
    match (value, to) {
        (Scalar::Byte(v), DataType::Short) => Some(Scalar::Short(i16::from(*v))),
        (Scalar::Byte(v), DataType::Integer) => Some(Scalar::Integer(i32::from(*v))),
        (Scalar::Byte(v), DataType::Long) => Some(Scalar::Long(i64::from(*v))),
        (Scalar::Byte(v), DataType::Float) => Some(Scalar::Float(f32::from(*v))),
        (Scalar::Byte(v), DataType::Double) => Some(Scalar::Double(f64::from(*v))),
        (Scalar::Byte(v), DataType::Decimal(d)) => scale_integral(i128::from(*v), *d),
        (Scalar::Short(v), DataType::Integer) => Some(Scalar::Integer(i32::from(*v))),
        (Scalar::Short(v), DataType::Long) => Some(Scalar::Long(i64::from(*v))),
        (Scalar::Short(v), DataType::Float) => Some(Scalar::Float(f32::from(*v))),
        (Scalar::Short(v), DataType::Double) => Some(Scalar::Double(f64::from(*v))),
        (Scalar::Short(v), DataType::Decimal(d)) => scale_integral(i128::from(*v), *d),
        (Scalar::Integer(v), DataType::Long) => Some(Scalar::Long(i64::from(*v))),
        (Scalar::Integer(v), DataType::Float) => {
            v.to_string().parse::<f32>().ok().map(Scalar::Float)
        }
        (Scalar::Integer(v), DataType::Double) => Some(Scalar::Double(f64::from(*v))),
        (Scalar::Integer(v), DataType::Decimal(d)) => scale_integral(i128::from(*v), *d),
        (Scalar::Long(v), DataType::Float) => v.to_string().parse::<f32>().ok().map(Scalar::Float),
        (Scalar::Long(v), DataType::Double) => {
            v.to_string().parse::<f64>().ok().map(Scalar::Double)
        }
        (Scalar::Long(v), DataType::Decimal(d)) => scale_integral(i128::from(*v), *d),
        (Scalar::Float(v), DataType::Double) => Some(Scalar::Double(f64::from(*v))),
        (Scalar::Decimal(v), DataType::Decimal(d)) => scale_decimal(*v, *d),
        (Scalar::Boolean(v), DataType::String(c)) => Some(Scalar::String(v.to_string(), *c)),
        (Scalar::Byte(v), DataType::String(c)) => Some(Scalar::String(v.to_string(), *c)),
        (Scalar::Short(v), DataType::String(c)) => Some(Scalar::String(v.to_string(), *c)),
        (Scalar::Integer(v), DataType::String(c)) => Some(Scalar::String(v.to_string(), *c)),
        (Scalar::Long(v), DataType::String(c)) => Some(Scalar::String(v.to_string(), *c)),
        (Scalar::String(s, _), DataType::String(c)) => Some(Scalar::String(s.clone(), *c)),
        (Scalar::YearMonthInterval(v), DataType::YearMonthInterval(r)) => {
            YearMonthValue::new(v.months(), *r)
                .ok()
                .map(Scalar::YearMonthInterval)
        }
        (Scalar::DayTimeInterval(v), DataType::DayTimeInterval(r)) => {
            DayTimeValue::new(v.micros(), *r)
                .ok()
                .map(Scalar::DayTimeInterval)
        }
        (
            Scalar::Null(_)
            | Scalar::Boolean(_)
            | Scalar::Byte(_)
            | Scalar::Short(_)
            | Scalar::Integer(_)
            | Scalar::Long(_)
            | Scalar::Float(_)
            | Scalar::Double(_)
            | Scalar::Decimal(_)
            | Scalar::String(..)
            | Scalar::Char(_)
            | Scalar::Binary(_)
            | Scalar::Date(_)
            | Scalar::Timestamp(_)
            | Scalar::TimestampNtz(_)
            | Scalar::Time(_)
            | Scalar::CalendarInterval(_)
            | Scalar::YearMonthInterval(_)
            | Scalar::DayTimeInterval(_)
            | Scalar::Array(_)
            | Scalar::Map(_)
            | Scalar::Struct(_),
            _,
        ) => None,
    }
}

fn cast_key_scalar(value: &Scalar, to: &DataType, depth: usize) -> Option<Scalar> {
    if depth > PLAN_NESTING_LIMIT {
        return None;
    }
    if value.is_null() {
        return Some(Scalar::Null(to.clone()));
    }
    if value.data_type().equals_exact(to) {
        return Some(value.clone());
    }
    match (value, to) {
        (
            Scalar::Array(array),
            DataType::Array {
                element,
                contains_null,
            },
        ) => {
            let mut items = Vec::with_capacity(array.elements().len());
            for item in array.elements() {
                items.push(cast_key_scalar(item, element, depth + 1)?);
            }
            ArrayValue::new(element.as_ref().clone(), *contains_null, items)
                .ok()
                .map(Scalar::Array)
        }
        (Scalar::Struct(structure), DataType::Struct(fields)) => {
            if structure.values().len() != fields.len() {
                return None;
            }
            let mut items = Vec::with_capacity(fields.len());
            for (item, field) in structure.values().iter().zip(fields) {
                items.push(cast_key_scalar(item, field.data_type(), depth + 1)?);
            }
            StructValue::new(fields.clone(), items)
                .ok()
                .map(Scalar::Struct)
        }
        (other, target) => cast_leaf_scalar(other, target),
    }
}

fn eval_key_scalar(expr: &Bound, depth: usize) -> Option<Scalar> {
    if depth > PLAN_NESTING_LIMIT {
        return None;
    }
    match expr {
        Bound::Literal(value) => Some(value.clone()),
        Bound::Cast(cast) => {
            if !safe_cast_types(&cast.input.data_type(), &cast.data_type) {
                return None;
            }
            let inner = eval_key_scalar(&cast.input, depth + 1)?;
            cast_key_scalar(&inner, &cast.data_type, depth + 1)
        }
        Bound::Call(call) => {
            let name = constructor_name(call.signature.id())?;
            let CallOutput::Value { data_type, .. } = call.signature.output() else {
                return None;
            };
            match (name, data_type) {
                (
                    "array",
                    DataType::Array {
                        element,
                        contains_null,
                    },
                ) => {
                    let mut items = Vec::with_capacity(call.arguments.len());
                    for arg in &call.arguments {
                        items.push(eval_key_scalar(arg, depth + 1)?);
                    }
                    ArrayValue::new(element.as_ref().clone(), *contains_null, items)
                        .ok()
                        .map(Scalar::Array)
                }
                ("named_struct", DataType::Struct(fields)) => {
                    let mut items = Vec::with_capacity(fields.len());
                    for arg in call.arguments.iter().skip(1).step_by(2) {
                        items.push(eval_key_scalar(arg, depth + 1)?);
                    }
                    StructValue::new(fields.clone(), items)
                        .ok()
                        .map(Scalar::Struct)
                }
                _ => None,
            }
        }
        Bound::Column(_)
        | Bound::Outer(_)
        | Bound::Variable(_)
        | Bound::Case(_)
        | Bound::Field(_)
        | Bound::Element(_)
        | Bound::Lambda(_)
        | Bound::Subquery(_) => None,
    }
}

fn check_constructor_arg(
    expr: &Bound,
    enclosing: &'static str,
    depth: usize,
) -> Option<&'static str> {
    if depth > PLAN_NESTING_LIMIT {
        return Some(enclosing);
    }
    match expr {
        Bound::Literal(_) => None,
        Bound::Cast(cast) => {
            if !safe_cast_types(&cast.input.data_type(), &cast.data_type) {
                return Some(enclosing);
            }
            check_constructor_arg(&cast.input, enclosing, depth + 1)
        }
        Bound::Call(call) => {
            if constructor_name(call.signature.id()).is_some() {
                check_constructor(call, depth + 1)
            } else {
                Some(enclosing)
            }
        }
        Bound::Column(_)
        | Bound::Outer(_)
        | Bound::Variable(_)
        | Bound::Case(_)
        | Bound::Field(_)
        | Bound::Element(_)
        | Bound::Lambda(_)
        | Bound::Subquery(_) => Some(enclosing),
    }
}

fn check_map_call(call: &Call, depth: usize) -> Option<&'static str> {
    if !call.arguments.len().is_multiple_of(2) {
        return Some("map");
    }
    let CallOutput::Value {
        data_type: DataType::Map { key: key_type, .. },
        ..
    } = call.signature.output()
    else {
        return Some("map");
    };
    if !binary_collations(key_type) {
        return Some("map");
    }
    let mut entries = Vec::with_capacity(call.arguments.len() / 2);
    for pair in call.arguments.chunks(2) {
        let [key, value] = pair else {
            return Some("map");
        };
        if let Some(bad) = check_constructor_arg(value, "map", depth + 1) {
            return Some(bad);
        }
        if let Some(bad) = check_constructor_arg(key, "map", depth + 1) {
            return Some(bad);
        }
        let Some(scalar) = eval_key_scalar(key, depth + 1) else {
            return Some("map");
        };
        if scalar.is_null() {
            return Some("map");
        }
        entries.push((scalar, Scalar::Null(DataType::Null)));
    }
    if MapValue::new(key_type.as_ref().clone(), DataType::Null, true, entries).is_err() {
        return Some("map");
    }
    None
}

fn check_constructor(call: &Call, depth: usize) -> Option<&'static str> {
    let name = constructor_name(call.signature.id())?;
    if depth > PLAN_NESTING_LIMIT {
        return Some(name);
    }
    if name == "map" {
        return check_map_call(call, depth);
    }
    for arg in &call.arguments {
        if let Some(bad) = check_constructor_arg(arg, name, depth + 1) {
            return Some(bad);
        }
    }
    None
}

fn safe_array_element(input: &Bound, key: &Bound, depth: usize) -> bool {
    let Bound::Call(call) = input else {
        return false;
    };
    if constructor_name(call.signature.id()) != Some("array") {
        return false;
    }
    let Bound::Literal(index) = key else {
        return false;
    };
    let at = match index {
        Scalar::Byte(v) => usize::try_from(*v).ok(),
        Scalar::Short(v) => usize::try_from(*v).ok(),
        Scalar::Integer(v) => usize::try_from(*v).ok(),
        Scalar::Long(v) => usize::try_from(*v).ok(),
        Scalar::Null(_)
        | Scalar::Boolean(_)
        | Scalar::Float(_)
        | Scalar::Double(_)
        | Scalar::Decimal(_)
        | Scalar::String(..)
        | Scalar::Char(_)
        | Scalar::Binary(_)
        | Scalar::Date(_)
        | Scalar::Timestamp(_)
        | Scalar::TimestampNtz(_)
        | Scalar::Time(_)
        | Scalar::CalendarInterval(_)
        | Scalar::YearMonthInterval(_)
        | Scalar::DayTimeInterval(_)
        | Scalar::Array(_)
        | Scalar::Map(_)
        | Scalar::Struct(_) => None,
    };
    at.is_some_and(|at| at < call.arguments.len()) && check_constructor(call, depth + 1).is_none()
}

fn check_plain_value(expr: &Bound, fallback: &'static str, depth: usize) -> Option<&'static str> {
    if depth > PLAN_NESTING_LIMIT {
        return Some(fallback);
    }
    match expr {
        Bound::Literal(_) => None,
        Bound::Cast(cast) => {
            if !safe_cast_types(&cast.input.data_type(), &cast.data_type) {
                return Some(fallback);
            }
            check_plain_value(&cast.input, fallback, depth + 1)
        }
        Bound::Column(_)
        | Bound::Outer(_)
        | Bound::Variable(_)
        | Bound::Call(_)
        | Bound::Case(_)
        | Bound::Field(_)
        | Bound::Element(_)
        | Bound::Lambda(_)
        | Bound::Subquery(_) => Some(fallback),
    }
}

fn check_inline_value(expr: &Bound, fallback: &'static str, depth: usize) -> Option<&'static str> {
    let Some(found) = first_constructor(expr) else {
        return check_plain_value(expr, fallback, depth);
    };
    if depth > PLAN_NESTING_LIMIT {
        return Some(found);
    }
    match expr {
        Bound::Call(call) if constructor_name(call.signature.id()).is_some() => {
            check_constructor(call, depth + 1)
        }
        Bound::Cast(cast) => {
            if !safe_cast_types(&cast.input.data_type(), &cast.data_type) {
                return Some(found);
            }
            check_inline_value(&cast.input, found, depth + 1)
        }
        Bound::Field(access) => check_inline_value(&access.input, found, depth + 1),
        Bound::Element(access) => {
            if safe_array_element(&access.input, &access.key, depth + 1) {
                None
            } else {
                Some(found)
            }
        }
        Bound::Column(_)
        | Bound::Outer(_)
        | Bound::Variable(_)
        | Bound::Literal(_)
        | Bound::Call(_)
        | Bound::Case(_)
        | Bound::Lambda(_)
        | Bound::Subquery(_) => Some(found),
    }
}

fn inline_eval_refused(name: &'static str) -> Error {
    Error::new(
        Condition::ReparkNotSupportedYet,
        [
            (
                "construct",
                format!("the call {name} in an inline table, whose evaluation Spark may refuse"),
            ),
            ("unit", "IC1".to_string()),
        ],
    )
    .unwrap_or_else(Error::from)
}

fn literal_value(expr: &Bound) -> Option<Scalar> {
    match expr {
        Bound::Literal(value) => Some(value.clone()),
        Bound::Cast(cast) => match cast.input.as_ref() {
            Bound::Literal(Scalar::Null(_)) => Some(Scalar::Null(cast.data_type.clone())),
            Bound::Literal(_)
            | Bound::Column(_)
            | Bound::Outer(_)
            | Bound::Variable(_)
            | Bound::Call(_)
            | Bound::Cast(_)
            | Bound::Case(_)
            | Bound::Field(_)
            | Bound::Element(_)
            | Bound::Lambda(_)
            | Bound::Subquery(_) => None,
        },
        Bound::Column(_)
        | Bound::Outer(_)
        | Bound::Variable(_)
        | Bound::Call(_)
        | Bound::Case(_)
        | Bound::Field(_)
        | Bound::Element(_)
        | Bound::Lambda(_)
        | Bound::Subquery(_) => None,
    }
}

impl Binder<'_> {
    pub(crate) fn foldable(&self, expr: &Bound) -> bool {
        matches!(self.constancy(expr, false), Constancy::Constant)
    }

    pub(crate) fn may_fold(&self, expr: &Bound) -> bool {
        !matches!(self.constancy(expr, false), Constancy::Varies)
    }

    fn constancy(&self, expr: &Bound, late: bool) -> Constancy {
        let mut found = Constancy::Constant;
        let mut pending = vec![expr];
        while let Some(current) = pending.pop() {
            match current {
                Bound::Column(_)
                | Bound::Outer(_)
                | Bound::Variable(_)
                | Bound::Lambda(_)
                | Bound::Subquery(_) => return Constancy::Varies,
                Bound::Call(call) => {
                    let id = call.signature.id();
                    let declared = self
                        .inputs
                        .functions
                        .by_id(id)
                        .map(repark_function_api::Declaration::properties);
                    if declared
                        .is_some_and(|properties| properties.determinism == Determinism::PerRow)
                    {
                        return Constancy::Varies;
                    }
                    let foldable = declared.is_some_and(|properties| properties.foldable)
                        || (late && self.inputs.dialect.relations().evaluated_late(id.name()));
                    if !foldable && matches!(found, Constancy::Constant) {
                        found = Constancy::Undeclared(id.name().to_string());
                    }
                }
                Bound::Literal(_)
                | Bound::Cast(_)
                | Bound::Case(_)
                | Bound::Field(_)
                | Bound::Element(_) => {}
            }
            pending.extend(current.children());
        }
        found
    }

    fn has_evaluated_late(&self, expr: &Bound) -> bool {
        let relations = self.inputs.dialect.relations();
        let mut pending = vec![expr];
        while let Some(current) = pending.pop() {
            if let Bound::Call(call) = current
                && relations.evaluated_late(call.signature.id().name())
            {
                return true;
            }
            pending.extend(current.children());
        }
        false
    }

    fn check_inline_constructors(
        &self,
        bound: &[Vec<(Bound, &Origin, Shape)>],
    ) -> Result<(), Error> {
        if let Some(table_constructor) = bound
            .iter()
            .flatten()
            .find_map(|(value, _, _)| first_constructor(value))
        {
            for (value, place, _) in bound.iter().flatten() {
                if let Some(name) = check_inline_value(value, table_constructor, 0) {
                    return Err(self.place(inline_eval_refused(name), place));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn inline(
        &mut self,
        origin: &Origin,
        rows: &[Vec<Expr>],
        names: &[String],
    ) -> Result<(Plan, Vec<OutputItem>), Error> {
        let rules = self.inputs.dialect.relations();
        let width = if names.is_empty() {
            rows.first().map_or(0, Vec::len)
        } else {
            names.len()
        };
        let labels: Vec<String> = if names.is_empty() {
            (0..width).map(|at| rules.inline_name(at)).collect()
        } else {
            names.to_vec()
        };
        let empty = ScopeStack::new();
        let mut bound: Vec<Vec<(Bound, &Origin, Shape)>> = Vec::new();
        for row in rows {
            let mut values = Vec::with_capacity(row.len());
            for value in row {
                let typed = self.expr(value, &empty)?;
                values.push((typed.expr, &value.origin, typed.shape));
            }
            bound.push(values);
        }
        for (at, row) in bound.iter().enumerate() {
            if row.len() != width {
                return Err(self.place(rules.inline_arity(width, row.len(), at), origin));
            }
        }
        for (value, place, shape) in bound.iter().flatten() {
            match self.constancy(value, true) {
                Constancy::Constant => {}
                Constancy::Undeclared(name) => {
                    return Err(self.refuse(&Unsupported::InlineCall(name), place));
                }
                Constancy::Varies => {
                    let sql = self.sql_of(shape).ok_or_else(|| self.unprinted(place))?;
                    return Err(self.place(rules.inline_value(&sql), place));
                }
            }
        }
        let evaluated_early = bound
            .iter()
            .flatten()
            .all(|(value, _, _)| !self.has_evaluated_late(value));
        let mut columns = Vec::with_capacity(width);
        let mut items = Vec::with_capacity(width);
        let mode = self.mode.clone();
        for (position, label) in labels.iter().enumerate() {
            let types: Vec<DataType> = bound
                .iter()
                .map(|row| row[position].0.data_type())
                .collect();
            let common = self
                .types()
                .inline_column(&types, label, &mode)
                .map_err(|error| self.place(error, origin))?;
            if names.is_empty()
                && common.holds_nanos()
                && let Some(what) = self.types().nanos(&Nanos::Kind(UNNAMED_NANOS))
            {
                return Err(self.refuse(&Unsupported::Nanosecond(what), origin));
            }
            let mut nullable = false;
            for row in &mut bound {
                let value =
                    std::mem::replace(&mut row[position].0, Bound::Literal(Scalar::Boolean(false)));
                nullable |= value.nullable();
                let fitted = if value
                    .data_type()
                    .equals_ignore_compatible_nullability(&common)
                {
                    value
                } else if evaluated_early {
                    Bound::Cast(repark_plan_logical::Cast {
                        nullable: value.nullable(),
                        input: Box::new(value),
                        data_type: common.clone(),
                        kind: repark_plan_logical::CastKind::Implicit,
                        mode: self.cast_mode(),
                    })
                } else {
                    self.implicit(origin, value, common.clone(), false)?
                };
                row[position].0 = fitted;
            }
            let column = self.ids.column(label, common.clone(), nullable);
            items.push(OutputItem {
                id: column.id,
                name: label.clone(),
                data_type: common,
                nullable,
            });
            columns.push(column);
        }
        self.check_inline_constructors(&bound)?;
        let rows = bound
            .into_iter()
            .map(|row| row.into_iter().map(|(value, _, _)| value).collect())
            .collect();
        Ok((Plan::Values(Values { columns, rows }), items))
    }

    pub(crate) fn inline_entry(
        &mut self,
        origin: &Origin,
        rows: &[Vec<Expr>],
        alias: Option<&String>,
        names: &[String],
    ) -> Result<From, Error> {
        let (plan, items) = self.inline(origin, rows, names)?;
        let qualifiers = self.inputs.dialect.names().qualifiers(Naming {
            kind: Named::Inline,
            name: &[],
            alias: alias.map(String::as_str),
        });
        Ok(From {
            plan,
            entries: vec![entry_of(&items, qualifiers)],
        })
    }

    pub(crate) fn limited<'q>(
        &mut self,
        input: &'q Relation,
        count: Option<&'q Expr>,
        clause: LimitClause,
        ctes: &[&'q Cte],
    ) -> Result<Output, Error> {
        let output = self.query(input, ctes)?;
        let Some(count) = count else {
            return Ok(output);
        };
        let stack = stack_of(vec![entry_of(&output.columns, Vec::new())]);
        let typed = self.expr(count, &stack)?;
        let sql = self.sql_of(&typed.shape);
        let value = literal_value(&typed.expr);
        let data_type = typed.expr.data_type();
        let checked = self
            .inputs
            .dialect
            .relations()
            .limit(&LimitValue {
                clause,
                data_type: &data_type,
                foldable: self.foldable(&typed.expr),
                value: value.as_ref(),
                sql: sql.as_deref(),
            })
            .map_err(|error| self.place(error, &count.origin))?;
        let Some(rows) = checked else {
            return Err(self.refuse(&Unsupported::LimitValue, &count.origin));
        };
        let (offset, fetch) = match clause {
            LimitClause::Limit => (0, Some(rows)),
            LimitClause::Offset => (rows, None),
        };
        if let (Some(limit), Plan::Limit(below)) = (fetch, &output.plan)
            && below.fetch.is_none()
        {
            self.inputs
                .dialect
                .relations()
                .limit_and_offset(limit, below.offset)
                .map_err(|error| self.place(error, &count.origin))?;
        }
        Ok(Output {
            plan: Plan::Limit(Limit {
                input: Box::new(output.plan),
                offset,
                fetch,
            }),
            columns: output.columns,
        })
    }
}
