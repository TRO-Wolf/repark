use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{
    Between, BinaryExpr, Case, Cast, HigherOrderFunction, InList, InSubquery, ScalarFunction,
};
use datafusion::logical_expr::type_coercion::binary::type_union_resolution;
use datafusion::logical_expr::{
    Expr, ExprSchemable, LogicalPlan, Operator, Projection, Subquery, lit,
};
use datafusion::optimizer::AnalyzerRule;

mod coerce;
mod plans;
#[cfg(test)]
mod tests;

pub use coerce::{install_datetime_operands, spark_coalesce, spark_make_array};

const SHARED: [&str; 6] = [
    "coalesce",
    "greatest",
    "least",
    "array",
    "make_array",
    "map_concat",
];
const CONCATS: [&str; 4] = ["concat", "array_concat", "array_cat", "list_concat"];
const ARRAY_PAIRS: [&str; 4] = [
    "array_union",
    "array_intersect",
    "array_except",
    "arrays_overlap",
];
const ELEMENTS: [(&str, usize); 7] = [
    ("array_contains", 1),
    ("array_has", 1),
    ("array_position", 1),
    ("array_remove", 1),
    ("array_append", 1),
    ("array_prepend", 1),
    ("array_insert", 2),
];
const MAP_CONSTRUCTORS: [&str; 2] = [crate::collection::SQL_MAP_NAME, "create_map"];

#[derive(Debug)]
pub struct SparkNestedDatetimeWiden {
    coercion: Arc<dyn AnalyzerRule + Send + Sync>,
}

impl SparkNestedDatetimeWiden {
    #[must_use]
    pub fn around(coercion: Arc<dyn AnalyzerRule + Send + Sync>) -> Self {
        Self { coercion }
    }
}

impl AnalyzerRule for SparkNestedDatetimeWiden {
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let ansi = crate::ansi::spark_ansi_enabled_from_options(config);
        self.coercion.analyze(plans::widen(plan, ansi)?, config)
    }

    fn name(&self) -> &str {
        self.coercion.name()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Shape {
    Keep,
    Widen(DataType),
    Clash,
    List(Box<Shape>),
    Struct(Vec<Shape>),
    Map(Box<Shape>, Box<Shape>),
}

impl Shape {
    fn of(types: &[DataType]) -> Self {
        Self::merge(&types.iter().collect::<Vec<_>>())
    }

    fn merge(types: &[&DataType]) -> Self {
        let present: Vec<&DataType> = types
            .iter()
            .copied()
            .filter(|data_type| !matches!(data_type, DataType::Null))
            .collect();
        let Some(first) = present.first() else {
            return Self::Keep;
        };
        if present.iter().all(|data_type| is_datetime(data_type)) {
            return widened_leaf(&present).map_or(Self::Keep, Self::Widen);
        }
        let merged = match first {
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _) => present
                .iter()
                .map(|data_type| list_field(data_type).map(|field| field.data_type()))
                .collect::<Option<Vec<_>>>()
                .map(|elements| Self::List(Box::new(Self::merge(&elements)))),
            DataType::Struct(fields) => struct_columns(&present, fields).map(|columns| {
                Self::Struct(columns.iter().map(|column| Self::merge(column)).collect())
            }),
            DataType::Map(_, _) => map_columns(&present).map(|(keys, values)| {
                let key = Self::merge(&keys);
                if matches!(key, Self::Widen(DataType::Timestamp(_, None))) {
                    Self::Clash
                } else {
                    Self::Map(Box::new(key), Box::new(Self::merge(&values)))
                }
            }),
            _ => None,
        };
        merged.filter(Self::active).unwrap_or(Self::Keep)
    }

    fn active(&self) -> bool {
        match self {
            Self::Keep => false,
            Self::Widen(_) | Self::Clash => true,
            Self::List(element) => element.active(),
            Self::Struct(shapes) => shapes.iter().any(Self::active),
            Self::Map(key, value) => key.active() || value.active(),
        }
    }

    fn clashes(&self) -> bool {
        match self {
            Self::Clash => true,
            Self::Keep | Self::Widen(_) => false,
            Self::List(element) => element.clashes(),
            Self::Struct(shapes) => shapes.iter().any(Self::clashes),
            Self::Map(key, value) => key.clashes() || value.clashes(),
        }
    }

    fn through_struct(&self) -> bool {
        match self {
            Self::Keep | Self::Widen(_) | Self::Clash => false,
            Self::List(element) => element.through_struct(),
            Self::Struct(shapes) => shapes.iter().any(Self::active),
            Self::Map(key, value) => key.through_struct() || value.through_struct(),
        }
    }

    fn apply(&self, data_type: &DataType) -> Option<DataType> {
        match (self, data_type) {
            (Self::Widen(target), DataType::Date32 | DataType::Date64) => Some(target.clone()),
            (Self::List(element), DataType::List(field)) => {
                element.apply_field(field).map(DataType::List)
            }
            (Self::List(element), DataType::LargeList(field)) => {
                element.apply_field(field).map(DataType::LargeList)
            }
            (Self::List(element), DataType::FixedSizeList(field, size)) => element
                .apply_field(field)
                .map(|field| DataType::FixedSizeList(field, *size)),
            (Self::Struct(shapes), DataType::Struct(fields)) if shapes.len() == fields.len() => {
                let mut moved = false;
                let rebuilt: Vec<FieldRef> = shapes
                    .iter()
                    .zip(fields.iter())
                    .map(|(shape, field)| {
                        shape.apply_field(field).map_or_else(
                            || Arc::clone(field),
                            |field| {
                                moved = true;
                                field
                            },
                        )
                    })
                    .collect();
                moved.then(|| DataType::Struct(Fields::from(rebuilt)))
            }
            (Self::Map(key, value), DataType::Map(entries, sorted)) => {
                let (key_field, value_field) = map_entry(data_type)?;
                let keys = key.apply(key_field.data_type()).map(|data_type| {
                    Arc::new(key_field.as_ref().clone().with_data_type(data_type))
                });
                let values = value.apply_field(value_field);
                if keys.is_none() && values.is_none() {
                    return None;
                }
                let pair = Fields::from(vec![
                    keys.unwrap_or_else(|| Arc::clone(key_field)),
                    values.unwrap_or_else(|| Arc::clone(value_field)),
                ]);
                let entries = entries
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(pair));
                Some(DataType::Map(Arc::new(entries), *sorted))
            }
            _ => None,
        }
    }

    fn apply_field(&self, field: &FieldRef) -> Option<FieldRef> {
        let data_type = self.apply(field.data_type())?;
        let nullable = field.is_nullable() || self.forces_null(field.data_type());
        Some(Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(data_type)
                .with_nullable(nullable),
        ))
    }

    fn forces_null(&self, data_type: &DataType) -> bool {
        matches!(
            (self, data_type),
            (
                Self::Widen(DataType::Timestamp(_, None)),
                DataType::Date32 | DataType::Date64
            )
        )
    }
}

const fn is_datetime(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
    )
}

fn widened_leaf(types: &[&DataType]) -> Option<DataType> {
    let mut dated = false;
    let mut finest: Option<TimeUnit> = None;
    let mut zone: Option<Arc<str>> = None;
    for data_type in types {
        match data_type {
            DataType::Date32 | DataType::Date64 => dated = true,
            DataType::Timestamp(TimeUnit::Nanosecond, _) => return None,
            DataType::Timestamp(unit, stamp_zone) => {
                if finest.is_none_or(|seen| super::unit_rank(*unit) > super::unit_rank(seen)) {
                    finest = Some(*unit);
                }
                if zone.is_none() {
                    zone.clone_from(stamp_zone);
                }
            }
            _ => return None,
        }
    }
    if !dated {
        return None;
    }
    finest.map(|unit| DataType::Timestamp(unit, zone))
}

fn list_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            Some(field)
        }
        _ => None,
    }
}

const fn is_list(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
    )
}

fn map_entry(data_type: &DataType) -> Option<(&FieldRef, &FieldRef)> {
    let DataType::Map(entries, _) = data_type else {
        return None;
    };
    let DataType::Struct(pair) = entries.data_type() else {
        return None;
    };
    if pair.len() != 2 {
        return None;
    }
    Some((pair.first()?, pair.get(1)?))
}

fn struct_columns<'a>(types: &[&'a DataType], first: &Fields) -> Option<Vec<Vec<&'a DataType>>> {
    let mut columns: Vec<Vec<&DataType>> = vec![Vec::with_capacity(types.len()); first.len()];
    for data_type in types {
        let DataType::Struct(fields) = data_type else {
            return None;
        };
        if fields.len() != first.len() {
            return None;
        }
        for ((column, field), peer) in columns.iter_mut().zip(fields.iter()).zip(first.iter()) {
            if !field.name().eq_ignore_ascii_case(peer.name()) {
                return None;
            }
            column.push(field.data_type());
        }
    }
    Some(columns)
}

type MapColumns<'a> = (Vec<&'a DataType>, Vec<&'a DataType>);

fn map_columns<'a>(types: &[&'a DataType]) -> Option<MapColumns<'a>> {
    let mut keys = Vec::with_capacity(types.len());
    let mut values = Vec::with_capacity(types.len());
    for data_type in types {
        let (key, value) = map_entry(data_type)?;
        keys.push(key.data_type());
        values.push(value.data_type());
    }
    Some((keys, values))
}

fn spark_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Date32 | DataType::Date64 => "DATE".to_owned(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".to_owned(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".to_owned(),
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            format!("ARRAY<{}>", spark_name(field.data_type()))
        }
        DataType::Struct(fields) => {
            let named: Vec<String> = fields
                .iter()
                .map(|field| format!("{}: {}", field.name(), spark_name(field.data_type())))
                .collect();
            format!("STRUCT<{}>", named.join(", "))
        }
        DataType::Map(_, _) => match map_entry(data_type) {
            Some((key, value)) => format!(
                "MAP<{}, {}>",
                spark_name(key.data_type()),
                spark_name(value.data_type())
            ),
            None => data_type.to_string(),
        },
        other => crate::collection::spark_type_name(other),
    }
}

fn mismatch(condition: &str, call: &str, detail: &str, types: &[&DataType]) -> DataFusionError {
    let named: Vec<String> = types
        .iter()
        .map(|data_type| format!("\"{}\"", spark_name(data_type)))
        .collect();
    DataFusionError::Plan(format!(
        "[DATATYPE_MISMATCH.{condition}] Cannot resolve \"{call}\" due to data type mismatch: \
         {detail}, but it's [{}]. SQLSTATE: 42K09",
        named.join(", ")
    ))
}

fn data_diff_types(label: &str, types: &[DataType]) -> DataFusionError {
    mismatch(
        "DATA_DIFF_TYPES",
        &format!("{label}(...)"),
        &format!("Input to `{label}` should all be the same type"),
        &types.iter().collect::<Vec<_>>(),
    )
}

pub(crate) fn common_datetime_type(left: &DataType, right: &DataType) -> Option<DataType> {
    let types = [left.clone(), right.clone()];
    let shape = Shape::of(&types);
    if !shape.active() || shape.clashes() {
        return None;
    }
    let widened: Vec<DataType> = types
        .iter()
        .map(|data_type| shape.apply(data_type).unwrap_or_else(|| data_type.clone()))
        .collect();
    match widened.as_slice() {
        [left, right] => merge_loose(left, right).or_else(|| type_union_resolution(&widened)),
        _ => None,
    }
}

fn merge_loose(left: &DataType, right: &DataType) -> Option<DataType> {
    if left == right {
        return Some(left.clone());
    }
    match (left, right) {
        (DataType::Null, other) | (other, DataType::Null) => Some(other.clone()),
        (DataType::List(from), DataType::List(to)) => {
            Some(DataType::List(Arc::new(merge_field(from, to)?)))
        }
        (DataType::LargeList(from), DataType::LargeList(to)) => {
            Some(DataType::LargeList(Arc::new(merge_field(from, to)?)))
        }
        (DataType::Map(from, sorted), DataType::Map(to, _)) => {
            let (Some((key, value)), Some((other_key, other_value))) =
                (map_entry(left), map_entry(right))
            else {
                return None;
            };
            let named = key.name() == other_key.name() && value.name() == other_value.name();
            if named {
                return Some(DataType::Map(Arc::new(merge_field(from, to)?), *sorted));
            }
            Some(crate::collection::spark_map_type(
                merge_loose(key.data_type(), other_key.data_type())?,
                merge_loose(value.data_type(), other_value.data_type())?,
                value.is_nullable() || other_value.is_nullable(),
            ))
        }
        (DataType::Struct(from), DataType::Struct(to)) if from.len() == to.len() => {
            let fields = from
                .iter()
                .zip(to.iter())
                .map(|(one, other)| {
                    let named = one.name().eq_ignore_ascii_case(other.name());
                    named.then(|| merge_field(one, other)).flatten()
                })
                .collect::<Option<Vec<Field>>>()?;
            Some(DataType::Struct(Fields::from(fields)))
        }
        _ => type_union_resolution(&[left.clone(), right.clone()]),
    }
}

fn merge_field(left: &Field, right: &Field) -> Option<Field> {
    let data_type = merge_loose(left.data_type(), right.data_type())?;
    Some(Field::new(
        left.name(),
        data_type,
        left.is_nullable() || right.is_nullable(),
    ))
}

fn types_of(operands: &[Expr], schema: &DFSchema) -> Option<Vec<DataType>> {
    operands
        .iter()
        .map(|operand| operand.get_type(schema).ok())
        .collect()
}

fn cast_by(operand: Expr, data_type: &DataType, shape: &Shape, schema: &DFSchema) -> Result<Expr> {
    match shape.apply(data_type) {
        Some(target) => widen_to(operand, &target, schema),
        None => Ok(operand),
    }
}

fn widen_to(operand: Expr, target: &DataType, schema: &DFSchema) -> Result<Expr> {
    let dated = operand
        .get_type(schema)
        .is_ok_and(|source| matches!(source, DataType::Date32 | DataType::Date64));
    if dated && matches!(target, DataType::Timestamp(TimeUnit::Microsecond, None)) {
        return Ok(crate::timestamp_ntz_cast::timestamp_ntz_cast_expr(
            operand, false,
        ));
    }
    operand.cast_to(target, schema)
}

fn share(operands: Vec<Expr>, schema: &DFSchema, label: &str) -> Result<Transformed<Vec<Expr>>> {
    let Some(types) = types_of(&operands, schema) else {
        return Ok(Transformed::no(operands));
    };
    let shape = Shape::of(&types);
    if !shape.active() {
        return Ok(Transformed::no(operands));
    }
    if shape.clashes() {
        return Err(data_diff_types(label, &types));
    }
    if types.iter().any(holds_map) {
        return share_maps(operands, schema);
    }
    let mut cast = Vec::with_capacity(operands.len());
    for (operand, data_type) in operands.into_iter().zip(&types) {
        cast.push(cast_by(operand, data_type, &shape, schema)?);
    }
    Ok(Transformed::yes(cast))
}

fn share_maps(operands: Vec<Expr>, schema: &DFSchema) -> Result<Transformed<Vec<Expr>>> {
    let operands = operands
        .into_iter()
        .map(|operand| plans::settle(operand, schema))
        .collect::<Result<Vec<_>>>()?;
    let Some(types) = types_of(&operands, schema) else {
        return Ok(Transformed::yes(operands));
    };
    let shape = Shape::of(&types);
    let applied: Vec<DataType> = types
        .iter()
        .map(|data_type| shape.apply(data_type).unwrap_or_else(|| data_type.clone()))
        .collect();
    let common = applied.split_first().and_then(|(first, rest)| {
        rest.iter().try_fold(first.clone(), |common, data_type| {
            merge_loose(&common, data_type)
        })
    });
    let mut cast = Vec::with_capacity(operands.len());
    for ((operand, data_type), applied) in operands.into_iter().zip(&types).zip(&applied) {
        cast.push(match &common {
            Some(target) => pin_to(operand, target, schema)?,
            None if data_type == applied => operand,
            None => widen_to(operand, applied, schema)?,
        });
    }
    Ok(Transformed::yes(cast))
}

fn pin_to(operand: Expr, target: &DataType, schema: &DFSchema) -> Result<Expr> {
    let widened = widen_to(operand, target, schema)?;
    match &widened {
        Expr::Cast(cast) if cast.field.data_type() == target => Ok(widened),
        _ => Ok(Expr::Cast(Cast::new(Box::new(widened), target.clone()))),
    }
}

pub(super) fn widen_expr(expr: Expr, schema: &DFSchema, ansi: bool) -> Result<Transformed<Expr>> {
    match expr {
        Expr::Case(case) => super::share_case(case, |operands| share(operands, schema, "CASE")),
        Expr::BinaryExpr(binary)
            if super::is_comparison(binary.op) || binary.op == Operator::StringConcat =>
        {
            widen_binary(binary, schema)
        }
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) => share(vec![*expr, *low, *high], schema, "BETWEEN")?.map_data(|operands| {
            let [expr, low, high] = super::exactly(operands)?;
            Ok(Expr::Between(Between {
                expr: Box::new(expr),
                negated,
                low: Box::new(low),
                high: Box::new(high),
            }))
        }),
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => {
            let mut operands = Vec::with_capacity(list.len() + 1);
            operands.push(*expr);
            operands.extend(list);
            share(operands, schema, "IN")?.map_data(|mut operands| {
                let list = operands.split_off(1);
                let [expr] = super::exactly(operands)?;
                Ok(Expr::InList(InList {
                    expr: Box::new(expr),
                    list,
                    negated,
                }))
            })
        }
        Expr::InSubquery(in_subquery) => widen_in_subquery(in_subquery, schema),
        Expr::ScalarFunction(function) => widen_function(function, schema, ansi),
        Expr::HigherOrderFunction(function)
            if function.func.name().eq_ignore_ascii_case("map_zip_with") =>
        {
            widen_map_zip_with(function, schema)
        }
        other => Ok(Transformed::no(other)),
    }
}

fn widen_binary(binary: BinaryExpr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let BinaryExpr { left, op, right } = binary;
    let operands = vec![*left, *right];
    let concatenates_lists = op == Operator::StringConcat
        && types_of(&operands, schema).is_some_and(|types| types.iter().all(is_list));
    let shared = if op == Operator::StringConcat && !concatenates_lists {
        Transformed::no(operands)
    } else {
        share(operands, schema, &op.to_string())?
    };
    shared.map_data(|operands| {
        let [left, right] = super::exactly(operands)?;
        Ok(Expr::BinaryExpr(BinaryExpr {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }))
    })
}

fn widen_in_subquery(in_subquery: InSubquery, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let column_type = {
        let inner = in_subquery.subquery.subquery.schema();
        match (inner.fields().len(), inner.iter().next()) {
            (1, Some((_, field))) => Some(field.data_type().clone()),
            _ => None,
        }
    };
    let (Ok(probe_type), Some(column_type)) = (in_subquery.expr.get_type(schema), column_type)
    else {
        return Ok(Transformed::no(Expr::InSubquery(in_subquery)));
    };
    let shape = Shape::of(&[probe_type.clone(), column_type.clone()]);
    if !shape.active() {
        return Ok(Transformed::no(Expr::InSubquery(in_subquery)));
    }
    if shape.clashes() {
        return Err(data_diff_types("IN", &[probe_type, column_type]));
    }
    let InSubquery {
        expr,
        subquery,
        negated,
    } = in_subquery;
    let expr = cast_by(*expr, &probe_type, &shape, schema)?;
    let subquery = match shape.apply(&column_type) {
        Some(target) => {
            let inner = subquery.subquery.schema();
            let mut columns = Vec::with_capacity(1);
            for (qualifier, field) in inner.iter() {
                let column = Expr::Column(Column::from((qualifier, field)));
                columns.push(
                    widen_to(column, &target, inner)?
                        .alias_qualified(qualifier.cloned(), field.name()),
                );
            }
            let projection = Projection::try_new(columns, Arc::clone(&subquery.subquery))?;
            Subquery {
                subquery: Arc::new(LogicalPlan::Projection(projection)),
                outer_ref_columns: subquery.outer_ref_columns,
                spans: subquery.spans,
            }
        }
        None => subquery,
    };
    Ok(Transformed::yes(Expr::InSubquery(InSubquery {
        expr: Box::new(expr),
        subquery,
        negated,
    })))
}

fn widen_function(
    function: ScalarFunction,
    schema: &DFSchema,
    ansi: bool,
) -> Result<Transformed<Expr>> {
    let name = function.func.name().to_ascii_lowercase();
    let name = name.as_str();
    if SHARED.contains(&name) || (CONCATS.contains(&name) && all_lists(&function.args, schema)) {
        return share_arguments(function, schema, name, 0);
    }
    if ARRAY_PAIRS.contains(&name) {
        return widen_array_pair(function, schema, name, ansi);
    }
    if let Some((_, value)) = ELEMENTS.iter().find(|(element, _)| *element == name) {
        return widen_element(function, schema, name, *value, ansi);
    }
    if MAP_CONSTRUCTORS.contains(&name) {
        return widen_map_constructor(function, schema, name);
    }
    match name {
        "if" => share_arguments(function, schema, name, 1),
        "element_at" => widen_lookup(function, schema, ansi),
        "nvl" | "ifnull" => widen_null_fallback(function, schema, name),
        "nvl2" => widen_nvl2(function, schema),
        "nullif" => widen_nullif(function, schema),
        _ => Ok(Transformed::no(Expr::ScalarFunction(function))),
    }
}

fn all_lists(args: &[Expr], schema: &DFSchema) -> bool {
    types_of(args, schema).is_some_and(|types| {
        types
            .iter()
            .all(|data_type| is_list(data_type) || matches!(data_type, DataType::Null))
    })
}

fn share_arguments(
    function: ScalarFunction,
    schema: &DFSchema,
    label: &str,
    skip: usize,
) -> Result<Transformed<Expr>> {
    let ScalarFunction { func, mut args } = function;
    let shared = args.split_off(skip.min(args.len()));
    share(shared, schema, label)?.map_data(|shared| {
        args.extend(shared);
        Ok(Expr::ScalarFunction(ScalarFunction { func, args }))
    })
}

fn widen_array_pair(
    function: ScalarFunction,
    schema: &DFSchema,
    name: &str,
    ansi: bool,
) -> Result<Transformed<Expr>> {
    let Some(types) = types_of(&function.args, schema) else {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    let shape = Shape::of(&types);
    if !shape.active() || !types.iter().all(is_list) {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    }
    if shape.clashes() || (!ansi && shape.through_struct()) {
        return Err(mismatch(
            "BINARY_ARRAY_DIFF_TYPES",
            &format!("{name}(<expr>, <expr>)"),
            &format!(
                "Input to function `{name}` should have been two \"ARRAY\" with same element type"
            ),
            &types.iter().collect::<Vec<_>>(),
        ));
    }
    let ScalarFunction { func, args } = function;
    let mut cast = Vec::with_capacity(args.len());
    for (arg, data_type) in args.into_iter().zip(&types) {
        cast.push(cast_by(arg, data_type, &shape, schema)?);
    }
    Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction {
        func,
        args: cast,
    })))
}

fn widen_element(
    function: ScalarFunction,
    schema: &DFSchema,
    name: &str,
    value: usize,
    ansi: bool,
) -> Result<Transformed<Expr>> {
    let Some(types) = types_of(&function.args, schema) else {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    let (Some(list_type), Some(value_type)) = (types.first(), types.get(value)) else {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    let Some(element) = list_field(list_type) else {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    let element_shape = Shape::of(&[element.data_type().clone(), value_type.clone()]);
    if !element_shape.active() {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    }
    if element_shape.clashes() || (!ansi && element_shape.through_struct()) {
        let call = if value == 1 {
            format!("{name}(<expr>, <expr>)")
        } else {
            format!("{name}(<expr>, <expr>, <expr>)")
        };
        return Err(mismatch(
            "ARRAY_FUNCTION_DIFF_TYPES",
            &call,
            &format!(
                "Input to `{name}` should have been \"ARRAY\" followed by a value with same \
                 element type"
            ),
            &[list_type, value_type],
        ));
    }
    let list_shape = Shape::List(Box::new(element_shape.clone()));
    let ScalarFunction { func, args } = function;
    let mut cast = Vec::with_capacity(args.len());
    for (index, (arg, data_type)) in args.into_iter().zip(&types).enumerate() {
        cast.push(match index {
            0 => cast_by(arg, data_type, &list_shape, schema)?,
            position if position == value => cast_by(arg, data_type, &element_shape, schema)?,
            _ => arg,
        });
    }
    Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction {
        func,
        args: cast,
    })))
}

fn widen_lookup(
    function: ScalarFunction,
    schema: &DFSchema,
    ansi: bool,
) -> Result<Transformed<Expr>> {
    let Some(types) = types_of(&function.args, schema) else {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    let (Some(map_type), Some(key_type), 2) = (types.first(), types.get(1), types.len()) else {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    let Some((key_field, _)) = map_entry(map_type) else {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    let shape = Shape::of(&[key_field.data_type().clone(), key_type.clone()]);
    if !shape.active() {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    }
    if shape.clashes() || (!ansi && shape.through_struct()) {
        return Err(mismatch(
            "MAP_FUNCTION_DIFF_TYPES",
            "element_at(<expr>, <expr>)",
            "Input to `element_at` should have been \"MAP\" followed by a value with same key type",
            &[map_type, key_type],
        ));
    }
    let target = key_field.data_type().clone();
    let ScalarFunction { func, mut args } = function;
    if let Some(key) = args.pop() {
        args.push(widen_to(key, &target, schema)?);
    }
    Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction {
        func,
        args,
    })))
}

fn widen_map_constructor(
    function: ScalarFunction,
    schema: &DFSchema,
    name: &str,
) -> Result<Transformed<Expr>> {
    let Some(types) = types_of(&function.args, schema) else {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    let key_types: Vec<DataType> = types.iter().step_by(2).cloned().collect();
    let value_types: Vec<DataType> = types.iter().skip(1).step_by(2).cloned().collect();
    let keys = Shape::of(&key_types);
    let values = Shape::of(&value_types);
    if !keys.active() && !values.active() {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    }
    if keys.clashes() || values.clashes() {
        return Err(data_diff_types(name, &types));
    }
    let ScalarFunction { func, args } = function;
    let mut cast = Vec::with_capacity(args.len());
    for (index, (arg, data_type)) in args.into_iter().zip(&types).enumerate() {
        let shape = if index % 2 == 0 { &keys } else { &values };
        cast.push(cast_by(arg, data_type, shape, schema)?);
    }
    Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction {
        func,
        args: cast,
    })))
}

fn widen_null_fallback(
    function: ScalarFunction,
    schema: &DFSchema,
    name: &str,
) -> Result<Transformed<Expr>> {
    if function.args.len() != 2 {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    }
    let ScalarFunction { func, args } = function;
    let shared = share(args, schema, name)?;
    if !shared.transformed {
        return Ok(Transformed::no(Expr::ScalarFunction(ScalarFunction {
            func,
            args: shared.data,
        })));
    }
    Ok(Transformed::yes(Expr::ScalarFunction(
        ScalarFunction::new_udf(datafusion::functions::core::coalesce(), shared.data),
    )))
}

fn widen_nvl2(function: ScalarFunction, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let ScalarFunction { func, mut args } = function;
    if args.len() != 3 {
        return Ok(Transformed::no(Expr::ScalarFunction(ScalarFunction {
            func,
            args,
        })));
    }
    let branches = args.split_off(1);
    let shared = share(branches, schema, "nvl2")?;
    if !shared.transformed {
        args.extend(shared.data);
        return Ok(Transformed::no(Expr::ScalarFunction(ScalarFunction {
            func,
            args,
        })));
    }
    let ([test], [present, absent]) = (super::exactly(args)?, super::exactly(shared.data)?);
    Ok(Transformed::yes(Expr::Case(Case {
        expr: None,
        when_then_expr: vec![(Box::new(test.is_not_null()), Box::new(present))],
        else_expr: Some(Box::new(absent)),
    })))
}

fn holds_map(data_type: &DataType) -> bool {
    match data_type {
        DataType::Map(_, _) => true,
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            holds_map(field.data_type())
        }
        DataType::Struct(fields) => fields.iter().any(|field| holds_map(field.data_type())),
        _ => false,
    }
}

fn widen_nullif(function: ScalarFunction, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Some(types) = types_of(&function.args, schema) else {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    let shape = Shape::of(&types);
    if !shape.active() || types.len() != 2 || types.iter().any(holds_map) {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    }
    if shape.clashes() {
        return Err(data_diff_types("nullif", &types));
    }
    let [left_type, right_type] = super::exactly(types)?;
    let [left, right] = super::exactly(function.args)?;
    let null = lit(ScalarValue::try_from(&left_type)?);
    let compared = Expr::BinaryExpr(BinaryExpr::new(
        Box::new(cast_by(left.clone(), &left_type, &shape, schema)?),
        Operator::Eq,
        Box::new(cast_by(right, &right_type, &shape, schema)?),
    ));
    Ok(Transformed::yes(Expr::Case(Case {
        expr: None,
        when_then_expr: vec![(Box::new(compared), Box::new(null))],
        else_expr: Some(Box::new(left)),
    })))
}

fn widen_map_zip_with(
    function: HigherOrderFunction,
    schema: &DFSchema,
) -> Result<Transformed<Expr>> {
    let maps: Vec<Expr> = function.args.iter().take(2).cloned().collect();
    let Some(types) = types_of(&maps, schema) else {
        return Ok(Transformed::no(Expr::HigherOrderFunction(function)));
    };
    let entries: Option<Vec<_>> = types.iter().map(map_entry).collect();
    let Some(entries) = entries.filter(|entries| entries.len() == 2) else {
        return Ok(Transformed::no(Expr::HigherOrderFunction(function)));
    };
    let key_types: Vec<DataType> = entries
        .iter()
        .map(|(key, _)| key.data_type().clone())
        .collect();
    let keys = Shape::of(&key_types);
    if !keys.active() {
        return Ok(Transformed::no(Expr::HigherOrderFunction(function)));
    }
    if keys.clashes() || matches!(keys, Shape::Widen(DataType::Timestamp(_, None))) {
        return Err(mismatch(
            "MAP_ZIP_WITH_DIFF_TYPES",
            "map_zip_with(<expr>, <expr>, <expr>)",
            "Input to the `map_zip_with` should have been two maps with compatible key types",
            &key_types.iter().collect::<Vec<_>>(),
        ));
    }
    let shape = Shape::Map(Box::new(keys), Box::new(Shape::Keep));
    let HigherOrderFunction { func, args } = function;
    let mut cast = Vec::with_capacity(args.len());
    for (index, arg) in args.into_iter().enumerate() {
        cast.push(match types.get(index) {
            Some(data_type) => cast_by(arg, data_type, &shape, schema)?,
            None => arg,
        });
    }
    Ok(Transformed::yes(Expr::HigherOrderFunction(
        HigherOrderFunction::new(func, cast),
    )))
}
