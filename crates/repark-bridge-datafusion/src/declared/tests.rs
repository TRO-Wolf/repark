use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int32Array, StringArray};
use datafusion::arrow::datatypes::{DataType as ArrowType, Field, FieldRef, Fields};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF};
use repark_function_api::{FunctionId, Mode, Output, ResolvedSignature};
use repark_plan_logical::Call;
use repark_types::{DataType, Field as BoundField};

use super::{Declared, declared as wrapped, flagged, listed};

fn field(name: &str, data_type: ArrowType, nullable: bool) -> FieldRef {
    Arc::new(Field::new(name, data_type, nullable))
}

fn pair(a: bool, b: bool) -> ArrowType {
    ArrowType::Struct(Fields::from(vec![
        field("a", ArrowType::Int32, a),
        field("b", ArrowType::Utf8, b),
    ]))
}

fn list(item: ArrowType, nullable: bool) -> ArrowType {
    ArrowType::List(field("item", item, nullable))
}

fn map(value: ArrowType, nullable: bool) -> ArrowType {
    ArrowType::Map(
        field(
            "entries",
            ArrowType::Struct(Fields::from(vec![
                field("key", ArrowType::Utf8, false),
                field("value", value, nullable),
            ])),
            false,
        ),
        false,
    )
}

#[test]
fn a_struct_takes_each_fields_bound_flag() {
    assert_eq!(
        flagged(&pair(true, true), &pair(false, true)),
        Some(pair(false, true))
    );
    assert_eq!(
        flagged(&pair(true, false), &pair(true, true)),
        Some(pair(true, true))
    );
}

#[test]
fn an_array_takes_the_bound_flag_at_every_depth() {
    let found = list(list(pair(true, true), true), true);
    let bound = list(list(pair(false, true), false), true);
    assert_eq!(flagged(&found, &bound), Some(bound.clone()));
    assert_eq!(
        flagged(
            &list(ArrowType::Int32, true),
            &list(ArrowType::Int32, false)
        ),
        Some(list(ArrowType::Int32, false))
    );
}

#[test]
fn a_map_value_takes_the_value_flag_and_never_the_keys() {
    assert_eq!(
        flagged(&map(ArrowType::Int32, true), &map(ArrowType::Int32, false)),
        Some(map(ArrowType::Int32, false))
    );
    assert_eq!(
        flagged(&map(ArrowType::Int32, false), &map(ArrowType::Int32, true)),
        Some(map(ArrowType::Int32, true))
    );
    assert_eq!(
        flagged(&map(pair(true, true), true), &map(pair(false, true), true)),
        Some(map(pair(false, true), true))
    );
}

#[test]
fn a_shape_that_differs_beyond_flags_keeps_todays_field() {
    let renamed = ArrowType::Struct(Fields::from(vec![
        field("c0", ArrowType::Int32, true),
        field("b", ArrowType::Utf8, true),
    ]));
    assert_eq!(flagged(&renamed, &pair(false, false)), None);
    assert_eq!(
        flagged(&list(ArrowType::Null, true), &list(ArrowType::Int32, false)),
        None
    );
    assert_eq!(
        flagged(
            &list(ArrowType::Int64, true),
            &list(ArrowType::Int32, false)
        ),
        None
    );
    assert_eq!(
        flagged(&pair(true, true), &list(ArrowType::Int32, false)),
        None
    );
    assert_eq!(flagged(&ArrowType::Int32, &pair(true, true)), None);
}

fn declared(inner: Arc<ScalarUDF>, bound: ArrowType) -> ScalarUDF {
    ScalarUDF::new_from_impl(Declared {
        inner,
        bound,
        nullable: None,
        held: false,
    })
}

fn run(udf: &ScalarUDF, args: Vec<ColumnarValue>, fields: Vec<FieldRef>) -> Result<ArrayRef> {
    let scalars: Vec<Option<&ScalarValue>> = args
        .iter()
        .map(|argument| match argument {
            ColumnarValue::Scalar(value) => Some(value),
            ColumnarValue::Array(_) => None,
        })
        .collect();
    let return_field = udf.inner().return_field_from_args(ReturnFieldArgs {
        arg_fields: &fields,
        scalar_arguments: &scalars,
    })?;
    let answer = udf.inner().invoke_with_args(ScalarFunctionArgs {
        args,
        arg_fields: fields,
        number_rows: 2,
        return_field: Arc::clone(&return_field),
        config_options: Arc::new(ConfigOptions::default()),
    })?;
    let array = answer.into_array(2)?;
    assert_eq!(array.data_type(), return_field.data_type());
    Ok(array)
}

fn named(value: Option<i32>, nullable: bool) -> (Vec<ColumnarValue>, Vec<FieldRef>) {
    (
        vec![
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("a".to_string()))),
            ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(1), value]))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("b".to_string()))),
            ColumnarValue::Array(Arc::new(StringArray::from(vec![Some("x"), None]))),
        ],
        vec![
            field("", ArrowType::Utf8, false),
            field("", ArrowType::Int32, nullable),
            field("", ArrowType::Utf8, false),
            field("", ArrowType::Utf8, true),
        ],
    )
}

#[test]
fn named_struct_runs_with_the_bound_flags_and_refuses_a_null_under_a_not_null_flag() {
    let today = datafusion::functions::core::named_struct();
    let udf = declared(Arc::clone(&today), pair(false, true));
    let (args, fields) = named(Some(2), false);
    let array = run(&udf, args, fields).expect("runs");
    assert_eq!(array.data_type(), &pair(false, true));
    let (args, fields) = named(None, false);
    let refused = run(&udf, args, fields).expect_err("a null under a not-null flag");
    assert!(refused.to_string().contains("non-nullable"), "{refused}");
    let (args, fields) = named(None, true);
    let array = run(&declared(today, pair(true, true)), args, fields).expect("runs");
    assert_eq!(array.null_count(), 0);
}

#[test]
fn make_array_and_map_run_with_the_bound_flags() {
    let today = datafusion::functions_nested::make_array::make_array_udf();
    let item = || ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(1), None])));
    let fields = vec![field("", ArrowType::Int32, true)];
    let refused = run(
        &declared(Arc::clone(&today), list(ArrowType::Int32, false)),
        vec![item()],
        fields.clone(),
    );
    assert!(refused.is_err(), "{refused:?}");
    let array = run(
        &declared(today, list(ArrowType::Int32, true)),
        vec![item()],
        fields,
    )
    .expect("runs");
    assert_eq!(array.data_type(), &list(ArrowType::Int32, true));
    let today = datafusion::functions_nested::map::map_udf();
    let keys = ColumnarValue::Scalar(ScalarValue::List(ScalarValue::new_list_nullable(
        &[ScalarValue::Utf8(Some("k".to_string()))],
        &ArrowType::Utf8,
    )));
    let values = |value: Option<i32>| {
        ColumnarValue::Scalar(ScalarValue::List(ScalarValue::new_list_nullable(
            &[ScalarValue::Int32(value)],
            &ArrowType::Int32,
        )))
    };
    let fields = vec![
        field("", list(ArrowType::Utf8, true), false),
        field("", list(ArrowType::Int32, true), false),
    ];
    let array = run(
        &declared(Arc::clone(&today), map(ArrowType::Int32, false)),
        vec![keys.clone(), values(Some(3))],
        fields.clone(),
    )
    .expect("runs");
    assert_eq!(array.data_type(), &map(ArrowType::Int32, false));
    let refused = run(
        &declared(Arc::clone(&today), map(ArrowType::Int32, false)),
        vec![keys.clone(), values(None)],
        fields.clone(),
    );
    assert!(refused.is_err(), "{refused:?}");
    let array = run(
        &declared(today, map(ArrowType::Int32, true)),
        vec![keys, values(None)],
        fields,
    )
    .expect("runs");
    assert_eq!(array.data_type(), &map(ArrowType::Int32, true));
}

fn bound_call(name: &str, data_type: DataType) -> Call {
    Call {
        signature: ResolvedSignature::new(
            FunctionId::builtin(name).unwrap(),
            Vec::new(),
            Output::Value {
                data_type,
                nullable: false,
            },
            Mode::new(Vec::new()).unwrap(),
            false,
        )
        .unwrap(),
        arguments: Vec::new(),
    }
}

#[test]
fn a_map_value_list_takes_the_value_flag_and_never_the_keys() {
    let call = bound_call(
        "map",
        DataType::map(DataType::Integer, DataType::Integer, true),
    );
    let (keys, values) = listed(
        &call,
        &datafusion::functions_nested::make_array::make_array_udf(),
    );
    let item = || ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(1), None])));
    let fields = vec![field("", ArrowType::Int32, true)];
    let array = run(&values, vec![item()], fields.clone()).expect("a null value runs");
    assert_eq!(array.data_type(), &list(ArrowType::Int32, true));
    let refused = run(&keys, vec![item()], fields);
    assert!(refused.is_err(), "{refused:?}");
}

#[test]
fn a_constructor_over_a_nanosecond_type_keeps_todays_handle() {
    let today = datafusion::functions_nested::make_array::make_array_udf();
    for leaf in [
        DataType::TimestampNs,
        DataType::TimestampTzNs,
        DataType::Timestamp,
    ] {
        let wraps = !leaf.holds_nanos();
        let shapes = [
            (
                "named_struct",
                DataType::Struct(vec![BoundField::new("a", leaf.clone(), false)]),
            ),
            ("array", DataType::array(leaf.clone(), false)),
            (
                "array",
                DataType::array(DataType::array(leaf.clone(), false), false),
            ),
            ("map", DataType::map(DataType::Integer, leaf.clone(), false)),
        ];
        for (name, data_type) in shapes {
            let call = bound_call(name, data_type.clone());
            let kept = wrapped(&call, Arc::clone(&today));
            assert_eq!(!Arc::ptr_eq(&kept, &today), wraps, "{data_type:?}");
        }
        let call = bound_call("map", DataType::map(DataType::Integer, leaf.clone(), false));
        let (keys, values) = listed(&call, &today);
        assert_eq!(!Arc::ptr_eq(&keys, &today), wraps, "{leaf:?}");
        assert_eq!(!Arc::ptr_eq(&values, &today), wraps, "{leaf:?}");
    }
}
