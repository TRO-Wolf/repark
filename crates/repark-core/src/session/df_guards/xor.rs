use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{ArrayRef, downcast_integer_array};
use datafusion::arrow::compute::kernels::bitwise::bitwise_xor;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, LogicalPlan, Operator, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

static XOR: LazyLock<ScalarUDF> =
    LazyLock::new(|| ScalarUDF::from(StrictXor(Signature::user_defined(Volatility::Immutable))));

#[derive(Debug, PartialEq, Eq, Hash)]
struct StrictXor(Signature);

impl ScalarUDFImpl for StrictXor {
    fn name(&self) -> &'static str {
        "__repark_strict_xor__"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let [left, right] = types else {
            return plan_err!("XOR requires two arguments");
        };
        let result =
            BinaryTypeCoercer::new(left, &Operator::BitwiseXor, right).get_result_type()?;
        if !result.is_integer() {
            return plan_err!("XOR requires integer arguments, got {types:?}");
        }
        Ok(result)
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(vec![self.return_type(types)?; 2])
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [left, right] = args.arg_fields else {
            return plan_err!("XOR requires two arguments");
        };
        let data_type = self.return_type(&[left.data_type().clone(), right.data_type().clone()])?;
        Ok(Arc::new(Field::new(
            self.name(),
            data_type,
            left.is_nullable() || right.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|v| matches!(v, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let [left, right] = arrays.as_slice() else {
            return exec_err!("XOR requires two arguments");
        };
        let result: ArrayRef = downcast_integer_array!((left, right) => {
            Arc::new(bitwise_xor(left, right)?)
        }
        _ => return exec_err!("XOR requires matching integer arrays"));
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

#[derive(Debug)]
pub(super) struct PreserveXor;

impl AnalyzerRule for PreserveXor {
    fn name(&self) -> &'static str {
        "repark_preserve_xor"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                if matches!(expr, Expr::GroupingSet(_)) {
                    expr.map_children(|key| rewrite(key, &names))
                } else {
                    rewrite(expr, &names)
                }
            })
        })
        .data()
    }
}

fn rewrite(expr: Expr, names: &NamePreserver) -> Result<Transformed<Expr>> {
    if !expr.exists(|e| {
        Ok(matches!(e, Expr::BinaryExpr(binary) if binary.op == Operator::BitwiseXor))
    })? {
        return Ok(Transformed::no(expr));
    }
    let saved = names.save(&expr);
    Ok(expr
        .transform_up(|e| {
            Ok(match e {
                Expr::BinaryExpr(BinaryExpr {
                    left,
                    op: Operator::BitwiseXor,
                    right,
                }) => Transformed::yes(XOR.call(vec![*left, *right])),
                other => Transformed::no(other),
            })
        })?
        .update_data(|e| saved.restore(e)))
}
