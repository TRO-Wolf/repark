use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{Result, ScalarValue};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ExpressionPlacement, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, StructFieldMapping, TypeSignature,
};
use datafusion::prelude::SessionContext;

use super::common_datetime_type;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Operands {
    From(usize),
    Tested,
    Element(usize),
}

const WIDENED: [(&str, Operands); 6] = [
    ("array", Operands::From(0)),
    ("make_array", Operands::From(0)),
    ("coalesce", Operands::From(0)),
    ("if", Operands::From(1)),
    ("nvl2", Operands::Tested),
    ("array_remove", Operands::Element(1)),
];

pub fn install_datetime_operands(ctx: &SessionContext) {
    for (name, operands) in WIDENED {
        if let Ok(inner) = ctx.udf(name) {
            ctx.register_udf(ScalarUDF::from(SparkDatetimeOperands::new(inner, operands)));
        }
    }
}

#[must_use]
pub fn spark_coalesce(args: Vec<Expr>) -> Expr {
    widened_call(datafusion::functions::core::coalesce(), args)
}

#[must_use]
pub fn spark_make_array(args: Vec<Expr>) -> Expr {
    widened_call(
        datafusion::functions_nested::make_array::make_array_udf(),
        args,
    )
}

#[must_use]
pub fn spark_array_remove(array: Expr, element: Expr) -> Expr {
    widened_call(
        datafusion::functions_nested::remove::array_remove_udf(),
        vec![array, element],
    )
}

fn widened_call(inner: Arc<ScalarUDF>, args: Vec<Expr>) -> Expr {
    let udf = match WIDENED.iter().find(|(name, _)| *name == inner.name()) {
        Some((_, operands)) => Arc::new(ScalarUDF::from(SparkDatetimeOperands::new(
            inner, *operands,
        ))),
        None => inner,
    };
    Expr::ScalarFunction(ScalarFunction::new_udf(udf, args))
}

fn shared(types: &[DataType]) -> Option<DataType> {
    let mut present = types
        .iter()
        .filter(|data_type| !matches!(data_type, DataType::Null));
    let mut common = present.next()?.clone();
    let mut mixed = false;
    for data_type in present {
        if data_type == &common {
            continue;
        }
        common = common_datetime_type(&common, data_type)?;
        mixed = true;
    }
    mixed.then_some(common)
}

fn shared_from(arg_types: &[DataType], start: usize) -> Option<Vec<DataType>> {
    let (head, tail) = arg_types.split_at_checked(start)?;
    let common = shared(tail)?;
    let mut coerced = head.to_vec();
    coerced.extend(std::iter::repeat_n(common, tail.len()));
    Some(coerced)
}

fn kept_timestamps(arg_types: &[DataType]) -> Option<Vec<DataType>> {
    let [tested, present, absent] = arg_types else {
        return None;
    };
    let kept = match (present, absent) {
        (DataType::Timestamp(_, _), DataType::Null) => present,
        (DataType::Null, DataType::Timestamp(_, _)) => absent,
        (DataType::Timestamp(_, _), _) if present == absent => present,
        _ => return None,
    };
    Some(vec![tested.clone(), kept.clone(), kept.clone()])
}

impl Operands {
    fn coerce(self, arg_types: &[DataType]) -> Option<Vec<DataType>> {
        match self {
            Self::From(start) => shared_from(arg_types, start),
            Self::Tested => shared_from(arg_types, 1).or_else(|| kept_timestamps(arg_types)),
            Self::Element(value) => {
                let (DataType::List(element) | DataType::LargeList(element)) = arg_types.first()?
                else {
                    return None;
                };
                let common = common_datetime_type(element.data_type(), arg_types.get(value)?)?;
                let mut coerced = arg_types.to_vec();
                let field = Field::new(element.name(), common.clone(), element.is_nullable());
                if let Some(slot) = coerced.first_mut() {
                    *slot = DataType::List(Arc::new(field));
                }
                if let Some(slot) = coerced.get_mut(value) {
                    *slot = common;
                }
                Some(coerced)
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkDatetimeOperands {
    inner: Arc<ScalarUDF>,
    operands: Operands,
    signature: Signature,
}

impl SparkDatetimeOperands {
    fn new(inner: Arc<ScalarUDF>, operands: Operands) -> Self {
        let signature = inner.signature().clone();
        let signature = if signature.type_signature == TypeSignature::UserDefined {
            signature
        } else {
            Signature::user_defined(signature.volatility)
        };
        Self {
            inner,
            operands,
            signature,
        }
    }
}

impl ScalarUDFImpl for SparkDatetimeOperands {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.inner.schema_name(args)
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        let updated = self.inner.inner().with_updated_config(config)?;
        Some(ScalarUDF::from(Self::new(Arc::new(updated), self.operands)))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        self.inner.simplify(args, info)
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        self.inner.preimage(args, lit_expr, info)
    }

    fn short_circuits(&self) -> bool {
        self.inner.short_circuits()
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        self.inner.conditional_arguments(args)
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        self.inner.evaluate_bounds(input)
    }

    fn propagate_constraints(
        &self,
        interval: &Interval,
        inputs: &[&Interval],
    ) -> Result<Option<Vec<Interval>>> {
        self.inner.propagate_constraints(interval, inputs)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        self.inner.output_ordering(inputs)
    }

    fn preserves_lex_ordering(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.inner.preserves_lex_ordering(inputs)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if let Some(coerced) = self.operands.coerce(arg_types) {
            return Ok(coerced);
        }
        if self.inner.signature().type_signature == TypeSignature::UserDefined {
            return self.inner.coerce_types(arg_types);
        }
        let fields: Vec<FieldRef> = arg_types
            .iter()
            .map(|data_type| Arc::new(Field::new("argument", data_type.clone(), true)))
            .collect();
        Ok(fields_with_udf(&fields, self.inner.as_ref())?
            .iter()
            .map(|field| field.data_type().clone())
            .collect())
    }

    fn struct_field_mapping(
        &self,
        literal_args: &[Option<ScalarValue>],
    ) -> Option<StructFieldMapping> {
        self.inner.struct_field_mapping(literal_args)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    fn placement(&self, args: &[ExpressionPlacement]) -> ExpressionPlacement {
        self.inner.placement(args)
    }
}
