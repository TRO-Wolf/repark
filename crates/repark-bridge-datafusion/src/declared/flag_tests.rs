use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType as ArrowType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use repark_function_api::{FunctionId, Mode, Output, ResolvedSignature};
use repark_plan_logical::{Call, Expr};
use repark_types::{DataType, Scalar};

use super::declared;
use crate::casts::{COMBINED, DECLARED};
use crate::types;

#[derive(Debug, PartialEq, Eq, Hash)]
struct Echo {
    signature: Signature,
    nullable: bool,
    planted: bool,
}

impl ScalarUDFImpl for Echo {
    fn name(&self) -> &'static str {
        "echo"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[ArrowType]) -> Result<ArrowType> {
        Ok(arg_types[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            "echo",
            args.arg_fields[0].data_type().clone(),
            self.nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        if self.planted {
            let target = array.data_type().clone();
            let empty: ArrayRef = Arc::new(Int64Array::from(vec![None::<i64>; array.len()]));
            return Ok(ColumnarValue::Array(cast(&empty, &target)?));
        }
        Ok(ColumnarValue::Array(array))
    }
}

pub(super) fn echo(nullable: bool, planted: bool) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(Echo {
        signature: Signature::any(1, Volatility::Immutable),
        nullable,
        planted,
    }))
}

fn call(name: &str, data_type: DataType, nullable: bool, argument: DataType) -> Call {
    Call {
        signature: ResolvedSignature::new(
            FunctionId::builtin(name).unwrap(),
            Vec::new(),
            Output::Value {
                data_type,
                nullable,
            },
            Mode::new(Vec::new()).unwrap(),
            false,
        )
        .unwrap(),
        arguments: vec![Expr::Literal(Scalar::Null(argument))],
    }
}

fn values(data_type: &ArrowType, rows: Vec<Option<i64>>) -> ArrayRef {
    let raw: ArrayRef = Arc::new(Int64Array::from(rows));
    cast(&raw, data_type).unwrap()
}

fn invoke(udf: &ScalarUDF, array: ArrayRef, nullable: bool) -> Result<ArrayRef> {
    let fields = vec![Arc::new(Field::new("", array.data_type().clone(), nullable)) as FieldRef];
    let return_field = udf.inner().return_field_from_args(ReturnFieldArgs {
        arg_fields: &fields,
        scalar_arguments: &[None::<&ScalarValue>],
    })?;
    let rows = array.len();
    udf.inner()
        .invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(array)],
            arg_fields: fields,
            number_rows: rows,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })?
        .into_array(rows)
}

fn flag(udf: &ScalarUDF, data_type: &ArrowType) -> bool {
    let fields = vec![Arc::new(Field::new("", data_type.clone(), true)) as FieldRef];
    udf.inner()
        .return_field_from_args(ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &[None::<&ScalarValue>],
        })
        .unwrap()
        .is_nullable()
}

fn row(name: &str, data_type: DataType, argument: DataType) {
    let arrow = types::arrow(&data_type).unwrap();
    let required = declared(
        &call(name, data_type.clone(), false, argument.clone()),
        echo(true, false),
    );
    assert!(
        !flag(&required, &arrow),
        "{name}: the bound not-null flag is declared"
    );
    let loosened = declared(
        &call(name, data_type.clone(), true, argument.clone()),
        echo(false, false),
    );
    assert!(
        flag(&loosened, &arrow),
        "{name}: a nullable bound flag loosens today's"
    );
    let answer = invoke(&loosened, values(&arrow, vec![Some(1), None]), true).unwrap();
    assert_eq!(
        answer.null_count(),
        1,
        "{name}: a NULL argument row answers NULL"
    );
    let full = invoke(&required, values(&arrow, vec![Some(1), Some(2)]), false).unwrap();
    assert_eq!(full.null_count(), 0, "{name}");
    let planted = declared(&call(name, data_type, false, argument), echo(true, true));
    let refused = invoke(&planted, values(&arrow, vec![Some(1), Some(2)]), false);
    let message = refused
        .expect_err("a NULL under a not-null flag is refused at run")
        .to_string();
    assert!(
        message.contains("declares its result not null"),
        "{name}: {message}"
    );
}

#[test]
fn typeof_declares_the_bound_flag_and_refuses_a_planted_null() {
    row("typeof", DataType::string(), DataType::Integer);
}

#[test]
fn timestamp_seconds_declares_the_bound_flag_and_refuses_a_planted_null() {
    row("timestamp_seconds", DataType::Timestamp, DataType::Long);
}

#[test]
fn timestamp_millis_declares_the_bound_flag_and_refuses_a_planted_null() {
    row("timestamp_millis", DataType::Timestamp, DataType::Long);
}

#[test]
fn timestamp_micros_declares_the_bound_flag_and_refuses_a_planted_null() {
    row("timestamp_micros", DataType::Timestamp, DataType::Long);
}

#[test]
fn to_timestamp_declares_the_bound_flag_and_refuses_a_planted_null() {
    row("to_timestamp", DataType::Timestamp, DataType::string());
}

#[test]
fn to_timestamp_ltz_declares_the_bound_flag_and_refuses_a_planted_null() {
    row("to_timestamp_ltz", DataType::Timestamp, DataType::string());
}

#[test]
fn to_timestamp_ntz_declares_the_bound_flag_and_refuses_a_planted_null() {
    row(
        "to_timestamp_ntz",
        DataType::TimestampNtz,
        DataType::string(),
    );
}

#[test]
fn to_date_declares_the_bound_flag_and_refuses_a_planted_null() {
    row("to_date", DataType::Date, DataType::string());
}

#[test]
fn unix_timestamp_declares_the_bound_flag_and_refuses_a_planted_null() {
    row("unix_timestamp", DataType::Long, DataType::string());
}

#[test]
fn to_unix_timestamp_declares_the_bound_flag_and_refuses_a_planted_null() {
    row("to_unix_timestamp", DataType::Long, DataType::string());
}

#[test]
fn the_declared_table_is_closed_and_holds_no_doubted_function() {
    assert_eq!(DECLARED.len(), 10);
    for doubted in [
        "date_format",
        "unix_micros",
        "unix_millis",
        "unix_seconds",
        "unix_date",
        "get_field",
        "explode",
        "posexplode",
        "inline",
        "collect_list",
        "try_to_timestamp",
        "try_to_date",
    ] {
        assert!(!DECLARED.contains(&doubted), "{doubted}");
    }
    for name in DECLARED {
        assert!(
            COMBINED.iter().all(|(combined, _)| *combined != name),
            "{name}"
        );
    }
}

#[test]
fn a_function_outside_the_table_keeps_todays_handle() {
    let today = echo(true, false);
    let kept = declared(
        &call(
            "date_format",
            DataType::string(),
            false,
            DataType::Timestamp,
        ),
        Arc::clone(&today),
    );
    assert!(Arc::ptr_eq(&kept, &today));
}

#[test]
fn a_declared_row_over_a_nanosecond_type_keeps_todays_handle() {
    let today = echo(true, false);
    for (output, argument, wraps) in [
        (DataType::TimestampNs, DataType::string(), false),
        (DataType::TimestampTzNs, DataType::string(), false),
        (DataType::string(), DataType::TimestampNs, false),
        (DataType::Long, DataType::TimestampTzNs, false),
        (
            DataType::Long,
            DataType::array(DataType::TimestampNs, true),
            false,
        ),
        (DataType::Long, DataType::Timestamp, true),
    ] {
        let kept = declared(
            &call("typeof", output.clone(), false, argument.clone()),
            Arc::clone(&today),
        );
        assert_eq!(
            !Arc::ptr_eq(&kept, &today),
            wraps,
            "{output:?} over {argument:?}"
        );
    }
}
