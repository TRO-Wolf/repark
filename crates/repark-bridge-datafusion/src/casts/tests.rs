use datafusion::arrow::datatypes::DataType as ArrowType;
use datafusion::common::{Column, ScalarValue};
use datafusion::functions_aggregate::average::avg_udaf;
use datafusion::functions_aggregate::regr::regr_avgy_udaf;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::functions_nested::expr_fn::make_array;
use datafusion::logical_expr::{AggregateUDF, Cast as CastTo, Expr as Built, lit};
use repark_function_api::{FunctionId, Mode, Origin, Output, ResolvedSignature};
use repark_plan_logical::{Call, CastKind, Expr};
use repark_types::{DataType, DecimalType, Field, Scalar};

use super::{COMBINED, DECLARED, WIDENED, combined, declares, elements, exact, widen, widened};
use crate::translate::Stop;
use crate::types::{arrow, represented};

const NUMBERS: [DataType; 5] = [
    DataType::Byte,
    DataType::Short,
    DataType::Integer,
    DataType::Long,
    DataType::Float,
];

fn signature(name: &str, argument: DataType, result: DataType) -> ResolvedSignature {
    ResolvedSignature::new(
        FunctionId::builtin(name).unwrap(),
        vec![argument],
        Output::Value {
            data_type: result,
            nullable: true,
        },
        Mode::new(Vec::new()).unwrap(),
        false,
    )
    .unwrap()
}

fn call_of(
    udaf: &AggregateUDF,
    name: &str,
    values: &[Scalar],
    result: DataType,
    distinct: bool,
) -> Result<Vec<Built>, String> {
    let bound: Vec<Expr> = values.iter().cloned().map(Expr::literal).collect();
    let arguments = values
        .iter()
        .map(|value| lit(crate::types::scalar(value).unwrap()))
        .collect();
    let signature = ResolvedSignature::new(
        FunctionId::builtin(name).unwrap(),
        values.iter().map(Scalar::data_type).collect(),
        Output::Value {
            data_type: result,
            nullable: true,
        },
        Mode::new(Vec::new()).unwrap(),
        false,
    )
    .unwrap();
    widen(udaf, &signature, &bound, distinct, arguments).map_err(|stop| match stop {
        Stop::Not(kind) => kind,
        Stop::Fail(error) => format!("error {error}"),
    })
}

fn called(
    udaf: &AggregateUDF,
    name: &str,
    value: &Scalar,
    result: DataType,
) -> Result<Vec<Built>, String> {
    call_of(udaf, name, std::slice::from_ref(value), result, false)
}

fn ints(contains_null: bool) -> DataType {
    DataType::array(DataType::Integer, contains_null)
}

fn bound_list(value: i32) -> Expr {
    Expr::call(
        signature("array", DataType::Integer, ints(false)),
        vec![Expr::literal(Scalar::Integer(value))],
    )
}

fn bound_null(data_type: DataType) -> Expr {
    Expr::literal(Scalar::Null(DataType::Null)).cast(
        data_type,
        true,
        CastKind::Implicit,
        Mode::new(Vec::new()).unwrap(),
    )
}

fn built_null(data_type: &DataType) -> Built {
    Built::Cast(CastTo::new(
        Box::new(lit(ScalarValue::Null)),
        arrow(data_type).unwrap(),
    ))
}

fn listed(bound: Vec<Expr>, built: Vec<Built>) -> Result<Vec<Built>, String> {
    let call = Call {
        signature: ResolvedSignature::new(
            FunctionId::builtin("array").unwrap(),
            bound.iter().map(Expr::data_type).collect(),
            Output::Value {
                data_type: DataType::array(ints(false), false),
                nullable: false,
            },
            Mode::new(Vec::new()).unwrap(),
            false,
        )
        .unwrap(),
        arguments: bound,
    };
    elements(&call, built).map_err(|stop| match stop {
        Stop::Not(kind) => kind,
        Stop::Fail(error) => format!("error {error}"),
    })
}

fn cast_to(built: &[Built]) -> Option<ArrowType> {
    match built {
        [Built::Cast(cast)] => Some(cast.field.data_type().clone()),
        _ => None,
    }
}

fn uncast(built: &[Built]) -> bool {
    built
        .iter()
        .all(|argument| matches!(argument, Built::Literal(_, _)))
}

#[test]
fn the_table_holds_only_the_rows_the_unit_names() {
    let mut expected = vec![
        ("sum", DataType::Byte, DataType::Long),
        ("sum", DataType::Short, DataType::Long),
        ("sum", DataType::Integer, DataType::Long),
        ("sum", DataType::Float, DataType::Double),
    ];
    for name in ["avg", "regr_count", "regr_avgx", "regr_avgy"] {
        for from in NUMBERS {
            expected.push((name, from, DataType::Double));
        }
    }
    assert_eq!(WIDENED.to_vec(), expected);
}

#[test]
fn every_row_widens_a_number_to_a_type_that_holds_each_of_its_values() {
    for (name, from, to) in WIDENED {
        assert!(NUMBERS.contains(&from), "{name} from {from:?}");
        let holds = (to == DataType::Long
            && matches!(from, DataType::Byte | DataType::Short | DataType::Integer))
            || (to == DataType::Double && NUMBERS.contains(&from));
        assert!(holds, "{name} from {from:?} to {to:?}");
    }
}

#[test]
fn a_row_is_found_by_builtin_function_id_and_bound_argument_type() {
    let sum = FunctionId::builtin("sum").unwrap();
    assert_eq!(widened(&sum, &DataType::Integer), Some(DataType::Long));
    assert_eq!(widened(&sum, &DataType::Long), None);
    assert_eq!(widened(&sum, &DataType::Float), Some(DataType::Double));
    assert_eq!(widened(&sum, &DataType::Double), None);
    assert_eq!(widened(&sum, &DataType::string()), None);
    let avg = FunctionId::builtin("avg").unwrap();
    assert_eq!(widened(&avg, &DataType::Float), Some(DataType::Double));
    assert_eq!(widened(&avg, &DataType::Double), None);
    assert_eq!(widened(&avg, &DataType::string()), None);
    let decimal = DataType::Decimal(DecimalType::new(10, 2).unwrap());
    assert_eq!(widened(&avg, &decimal), None);
    let other = FunctionId::builtin("try_sum").unwrap();
    assert_eq!(widened(&other, &DataType::Integer), None);
    let own = FunctionId::new(Origin::Session(1), "sum").unwrap();
    assert_eq!(widened(&own, &DataType::Integer), None);
}

#[test]
fn a_cell_is_represented_when_only_its_nested_nullability_differs() {
    let list = |contains_null| DataType::array(DataType::Integer, contains_null);
    assert!(represented(&list(false), &list(true)));
    let pair = |nullable| {
        DataType::Struct(vec![
            Field::new("x", DataType::Integer, nullable),
            Field::new(
                "y",
                DataType::map(DataType::string(), list(nullable), nullable),
                true,
            ),
        ])
    };
    assert!(represented(&pair(false), &pair(true)));
    assert!(!represented(
        &list(true),
        &DataType::array(DataType::Long, true)
    ));
    let renamed = DataType::Struct(vec![Field::new("z", DataType::Integer, true)]);
    assert!(!represented(
        &renamed,
        &DataType::Struct(vec![Field::new("x", DataType::Integer, true)])
    ));
    assert!(!represented(&DataType::Integer, &DataType::Long));
}

#[test]
fn a_widened_argument_is_cast_when_today_returns_the_bound_type() {
    let sum = sum_udaf();
    let built = called(&sum, "sum", &Scalar::Integer(1), DataType::Long).unwrap();
    assert_eq!(cast_to(&built), Some(ArrowType::Int64));
    let avg = avg_udaf();
    let built = called(&avg, "avg", &Scalar::Short(1), DataType::Double).unwrap();
    assert_eq!(cast_to(&built), Some(ArrowType::Float64));
}

#[test]
fn a_widened_argument_whose_result_is_not_the_bound_type_is_not_bridged() {
    let sum = sum_udaf();
    assert_eq!(
        called(&sum, "sum", &Scalar::Integer(1), DataType::Integer),
        Err("function sum of a widened argument".to_string())
    );
    let avg = avg_udaf();
    assert_eq!(
        called(&avg, "avg", &Scalar::Integer(1), DataType::Float),
        Err("function avg of a widened argument".to_string())
    );
}

#[test]
fn sum_over_float_is_cast_to_double() {
    let sum = sum_udaf();
    let built = called(&sum, "sum", &Scalar::Float(1.5), DataType::Double).unwrap();
    assert_eq!(cast_to(&built), Some(ArrowType::Float64));
}

#[test]
fn every_row_is_exact_but_bigint_to_double() {
    for (name, from, to) in WIDENED {
        assert_eq!(
            exact(&from, &to),
            from != DataType::Long,
            "{name} from {from:?} to {to:?}"
        );
    }
}

#[test]
fn under_distinct_a_call_with_an_inexact_row_is_built_uncast() {
    let avg = avg_udaf();
    let long = [Scalar::Long(9_007_199_254_740_993)];
    let built = call_of(&avg, "avg", &long, DataType::Double, true).unwrap();
    assert!(uncast(&built), "{built:?}");
    let built = call_of(&avg, "avg", &long, DataType::Double, false).unwrap();
    assert_eq!(cast_to(&built), Some(ArrowType::Float64));
    let regr = regr_avgy_udaf();
    for pair in [
        [Scalar::Long(2), Scalar::Integer(1)],
        [Scalar::Integer(1), Scalar::Long(2)],
    ] {
        let built = call_of(&regr, "regr_avgy", &pair, DataType::Double, true).unwrap();
        assert!(uncast(&built), "{pair:?} {built:?}");
    }
}

#[test]
fn under_distinct_a_call_whose_rows_are_exact_is_still_cast() {
    let avg = avg_udaf();
    for value in [Scalar::Integer(1), Scalar::Float(0.5)] {
        let built = call_of(&avg, "avg", &[value], DataType::Double, true).unwrap();
        assert_eq!(cast_to(&built), Some(ArrowType::Float64));
    }
    let sum = sum_udaf();
    let built = call_of(&sum, "sum", &[Scalar::Short(1)], DataType::Long, true).unwrap();
    assert_eq!(cast_to(&built), Some(ArrowType::Int64));
    let regr = regr_avgy_udaf();
    let pair = [Scalar::Integer(1), Scalar::Short(2)];
    let built = call_of(&regr, "regr_avgy", &pair, DataType::Double, true).unwrap();
    assert!(
        matches!(built.as_slice(), [Built::Cast(y), Built::Cast(x)]
            if *y.field.data_type() == ArrowType::Float64 && *x.field.data_type() == ArrowType::Float64),
        "{built:?}"
    );
}

#[test]
fn an_argument_without_a_row_passes_as_bound() {
    let sum = sum_udaf();
    let built = called(&sum, "sum", &Scalar::Long(1), DataType::Long).unwrap();
    assert!(matches!(built.as_slice(), [Built::Literal(_, _)]));
    let built = called(&sum, "sum", &Scalar::Double(1.0), DataType::Double).unwrap();
    assert!(matches!(built.as_slice(), [Built::Literal(_, _)]));
}

#[test]
fn lists_of_one_arrow_type_reach_the_array_call_uncast() {
    let built = vec![make_array(vec![lit(1)]), make_array(vec![lit(2)])];
    assert_eq!(
        listed(vec![bound_list(1), bound_list(2)], built.clone()),
        Ok(built)
    );
    let built = vec![make_array(vec![lit(1)]), lit(ScalarValue::Null)];
    assert_eq!(
        listed(
            vec![bound_list(1), Expr::literal(Scalar::Null(DataType::Null))],
            built.clone()
        ),
        Ok(built)
    );
}

#[test]
fn lists_of_mixed_arrow_types_are_each_cast_to_the_bound_element() {
    let target = arrow(&ints(false)).unwrap();
    let first = make_array(vec![lit(1)]);
    let second = built_null(&ints(false));
    assert_eq!(
        listed(
            vec![bound_list(1), bound_null(ints(false))],
            vec![first.clone(), second.clone()]
        ),
        Ok(vec![
            Built::Cast(CastTo::new(Box::new(first), target.clone())),
            Built::Cast(CastTo::new(Box::new(second), target)),
        ])
    );
}

#[test]
fn a_list_of_another_logical_type_among_mixed_arrow_types_is_not_bridged() {
    let longs = DataType::array(DataType::Long, true);
    assert_eq!(
        listed(
            vec![bound_list(1), bound_null(longs.clone())],
            vec![make_array(vec![lit(1)]), built_null(&longs)]
        ),
        Err("function array of an element of another type".to_string())
    );
}

#[test]
fn lists_whose_arrow_type_needs_the_input_schema_reach_the_array_call_uncast() {
    let built = vec![
        make_array(vec![Built::Column(Column::new_unqualified("k"))]),
        built_null(&ints(false)),
    ];
    assert_eq!(
        listed(vec![bound_list(1), bound_null(ints(false))], built.clone()),
        Ok(built)
    );
}

#[test]
fn the_combined_table_answers_its_rows_and_no_other_function() {
    for (name, merged) in COMBINED {
        let id = FunctionId::builtin(name).expect("a builtin id");
        assert_eq!(combined(&id), Some(merged), "{name}");
    }
    for name in [
        "arrays_zip",
        "map_from_arrays",
        "arrays_overlap",
        "named_struct",
        "array",
        "map",
        "sum",
        "concat_ws",
    ] {
        let id = FunctionId::builtin(name).expect("a builtin id");
        assert_eq!(combined(&id), None, "{name}");
    }
}

#[test]
fn the_declared_table_answers_builtin_ids_and_no_session_function() {
    for name in DECLARED {
        let builtin = FunctionId::builtin(name).expect("a builtin id");
        assert!(declares(&builtin), "{name}");
        let own = FunctionId::new(Origin::Session(1), name).expect("a session id");
        assert!(!declares(&own), "{name}");
    }
    let other = FunctionId::builtin("date_format").expect("a builtin id");
    assert!(!declares(&other));
}

#[test]
fn no_row_widens_to_or_from_a_nanosecond_type() {
    assert!(
        WIDENED
            .iter()
            .all(|(_, from, to)| !from.holds_nanos() && !to.holds_nanos())
    );
    for (name, _, _) in WIDENED {
        let id = FunctionId::builtin(name).unwrap();
        for nanos in [DataType::TimestampNs, DataType::TimestampTzNs] {
            assert_eq!(widened(&id, &nanos), None, "{name}");
            assert!(!exact(&nanos, &DataType::Long) && !exact(&nanos, &DataType::Double));
        }
    }
}

#[test]
fn a_nanosecond_argument_reaches_a_widened_call_uncast() {
    for nanos in [DataType::TimestampNs, DataType::TimestampTzNs] {
        for (udaf, name) in [
            (sum_udaf(), "sum"),
            (avg_udaf(), "avg"),
            (regr_avgy_udaf(), "regr_avgy"),
        ] {
            let built = called(&udaf, name, &Scalar::Null(nanos.clone()), DataType::Double);
            assert!(built.as_ref().is_ok_and(|built| uncast(built)), "{name}");
        }
    }
}

fn lists_of(element: &DataType, built: Vec<Built>) -> Result<Vec<Built>, String> {
    let list = DataType::array(element.clone(), false);
    let call = Call {
        signature: ResolvedSignature::new(
            FunctionId::builtin("array").unwrap(),
            vec![list.clone(), list.clone()],
            Output::Value {
                data_type: DataType::array(list.clone(), false),
                nullable: false,
            },
            Mode::new(Vec::new()).unwrap(),
            false,
        )
        .unwrap(),
        arguments: vec![bound_null(list.clone()), bound_null(list)],
    };
    elements(&call, built).map_err(|stop| match stop {
        Stop::Not(kind) => kind,
        Stop::Fail(error) => format!("error {error}"),
    })
}

#[test]
fn lists_of_nanosecond_values_reach_the_array_call_uncast_where_microseconds_are_cast() {
    let micros = DataType::Timestamp;
    let first = make_array(vec![lit(ScalarValue::TimestampMicrosecond(
        Some(1),
        Some("UTC".into()),
    ))]);
    let second = built_null(&DataType::array(micros.clone(), false));
    let cast = lists_of(&micros, vec![first, second]).unwrap();
    assert!(
        cast.iter()
            .all(|argument| matches!(argument, Built::Cast(_)))
    );
    for (nanos, zone) in [
        (DataType::TimestampNs, None),
        (DataType::TimestampTzNs, Some("UTC".into())),
    ] {
        let built = vec![
            make_array(vec![lit(ScalarValue::TimestampNanosecond(Some(1), zone))]),
            built_null(&DataType::array(nanos.clone(), false)),
        ];
        assert_eq!(lists_of(&nanos, built.clone()), Ok(built), "{nanos:?}");
    }
}
