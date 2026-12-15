use repark_analyzer::{CastForm, Nanos, Shape};
use repark_function_api::FunctionId;
use repark_types::{DataType, Scalar};

use repark_analyzer::Operand;

use super::{cast, nullable, refused, unnamed};

fn function(name: &str) -> FunctionId {
    FunctionId::builtin(name).expect("a function id")
}

fn column(name: &str) -> Shape {
    Shape::Column(name.to_string())
}

#[test]
fn a_cast_to_or_from_a_nanosecond_type_keeps_the_nullability_of_todays_route() {
    let ns = DataType::TimestampNs;
    let tz = DataType::TimestampTzNs;
    assert_eq!(nullable(&DataType::Null, &ns, true), Some(true));
    assert_eq!(nullable(&DataType::string(), &ns, false), Some(true));
    assert_eq!(nullable(&DataType::Timestamp, &tz, false), Some(true));
    assert_eq!(nullable(&DataType::Date, &ns, false), Some(true));
    assert_eq!(nullable(&ns, &ns, false), Some(false));
    assert_eq!(nullable(&ns, &tz, false), Some(true));
    assert_eq!(nullable(&tz, &DataType::Timestamp, false), Some(false));
    assert_eq!(nullable(&ns, &DataType::Timestamp, true), Some(true));
    assert_eq!(nullable(&ns, &DataType::TimestampNtz, true), None);
    assert_eq!(nullable(&ns, &DataType::string(), true), None);
    assert_eq!(nullable(&DataType::Long, &ns, true), None);
    assert_eq!(nullable(&DataType::Null, &tz, false), Some(false));
    assert_eq!(nullable(&tz, &ns, false), Some(true));
    assert_eq!(nullable(&tz, &tz, false), Some(false));
    assert_eq!(nullable(&DataType::TimestampNtz, &tz, false), Some(true));
    assert_eq!(nullable(&DataType::Null, &DataType::Timestamp, true), None);
    assert_eq!(
        nullable(&DataType::Timestamp, &DataType::Timestamp, true),
        None
    );
    assert_eq!(nullable(&ns, &DataType::Date, true), None);
    assert_eq!(
        nullable(&DataType::array(ns.clone(), true), &ns, true),
        None
    );
}

#[test]
fn a_null_beside_a_nanosecond_value_is_nanoseconds_and_nothing_else_coerces() {
    let ns = DataType::TimestampNs;
    let tz = DataType::TimestampTzNs;
    let coerced = |from: DataType, to: &DataType| {
        refused(&Nanos::Cast {
            from,
            to,
            implicit: true,
        })
    };
    assert_eq!(coerced(DataType::Null, &ns), None);
    assert_eq!(coerced(DataType::Null, &tz), None);
    assert_eq!(coerced(DataType::Timestamp, &ns), Some("a coercion"));
    assert_eq!(coerced(ns.clone(), &tz), Some("a coercion"));
    assert_eq!(
        coerced(ns.clone(), &DataType::Timestamp),
        Some("a coercion")
    );
    assert_eq!(
        coerced(tz.clone(), &DataType::TimestampNtz),
        Some("a coercion")
    );
    assert_eq!(
        coerced(DataType::Null, &DataType::Timestamp),
        Some("a coercion")
    );
    let coalesce = function("coalesce");
    let call = |function: &FunctionId, arguments: Vec<DataType>, result: DataType| {
        refused(&Nanos::Call {
            function,
            arguments,
            result,
        })
    };
    assert_eq!(
        call(&coalesce, vec![ns.clone(), ns.clone()], ns.clone()),
        None
    );
    assert_eq!(
        call(&coalesce, vec![ns.clone(), DataType::Timestamp], tz.clone()),
        Some("a function")
    );
    assert_eq!(
        call(&function("nvl"), vec![ns.clone(), ns.clone()], ns.clone()),
        Some("a function")
    );
    assert_eq!(
        refused(&Nanos::Case {
            arguments: vec![DataType::Boolean, ns.clone(), ns.clone()],
            result: ns.clone(),
        }),
        None
    );
    assert_eq!(
        refused(&Nanos::Case {
            arguments: vec![DataType::Boolean, ns.clone(), tz.clone()],
            result: tz,
        }),
        Some("a CASE")
    );
    assert_eq!(refused(&Nanos::Read), None);
    assert_eq!(refused(&Nanos::Kind("a sort key")), Some("a sort key"));
}

#[test]
fn an_unaliased_cast_or_coalesce_over_a_nanosecond_value_is_not_yet_named() {
    let cast = |input: Shape, target: DataType| Shape::Cast {
        input: Box::new(input),
        target,
        form: CastForm::Cast,
    };
    let path = || Shape::Path(vec!["t".to_string(), "ns".to_string()]);
    assert_eq!(unnamed(&column("ns")), None);
    assert_eq!(unnamed(&path()), None);
    assert_eq!(unnamed(&Shape::Expanded("ns".to_string())), None);
    assert_eq!(unnamed(&Shape::Alias("v".to_string())), None);
    for target in [
        DataType::TimestampNs,
        DataType::TimestampTzNs,
        DataType::Timestamp,
    ] {
        for input in [column("ns"), column("ts"), path()] {
            assert_eq!(
                unnamed(&cast(input, target.clone())),
                Some("the output name of a cast")
            );
        }
    }
    let null = || Shape::Literal(Scalar::Null(DataType::Null));
    assert_eq!(
        unnamed(&cast(null(), DataType::TimestampNs)),
        Some("the output name of a cast")
    );
    let coalesce = |arguments: Vec<Shape>| Shape::Call {
        function: function("coalesce"),
        arguments,
        spelled: None,
    };
    for arguments in [
        vec![column("ns"), null()],
        vec![path(), null(), null()],
        vec![null(), column("tzns")],
    ] {
        assert_eq!(
            unnamed(&coalesce(arguments)),
            Some("the output name of a function")
        );
    }
    assert_eq!(unnamed(&null()), Some("the output name of an expression"));
}

#[test]
fn a_try_cast_to_a_nanosecond_type_stays_unbound_as_todays_route_refuses_it() {
    let input = Operand {
        data_type: &DataType::string(),
        nullable: true,
        sql: "s",
    };
    let tried = cast(&input, &DataType::TimestampNs, CastForm::Try).expect("a nanosecond cast");
    let error = tried.expect_err("a TRY_CAST is not yet");
    assert!(
        error
            .message()
            .contains("a TRY_CAST over a nanosecond timestamp"),
        "{}",
        error.message()
    );
    let plain = cast(&input, &DataType::TimestampNs, CastForm::Cast).expect("a nanosecond cast");
    assert_eq!(plain.ok(), Some(true));
    let spark = Operand {
        data_type: &DataType::string(),
        nullable: true,
        sql: "s",
    };
    assert!(cast(&spark, &DataType::Timestamp, CastForm::Cast).is_none());
}
