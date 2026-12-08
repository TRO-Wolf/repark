use repark_error::Condition;
use repark_types::{
    ArrayValue, DataType, Field, MAX_NESTING, MapValue, ParseOptions, Scalar, StructValue,
    parse_data_type, parse_ddl, parse_table_schema,
};

const SMALL_STACK: usize = 2 << 20;
const VALUE_DEPTH: usize = 2_048;

fn on_small_stack(work: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .expect("thread")
        .join()
        .expect("no overflow and no panic");
}

fn text(kind: &str, depth: usize) -> String {
    let (open, close) = match kind {
        "array" => ("array<", ">"),
        "map" => ("map<int,", ">"),
        _ => ("struct<a:", ">"),
    };
    format!("{}int{}", open.repeat(depth), close.repeat(depth))
}

fn built(depth: usize) -> DataType {
    let mut data_type = DataType::Integer;
    for level in 0..depth {
        data_type = match level % 3 {
            0 => DataType::array(data_type, true),
            1 => DataType::map(DataType::Integer, data_type, false),
            _ => DataType::Struct(vec![Field::new("f", data_type, true)]),
        };
    }
    data_type
}

fn value(depth: usize) -> Result<Scalar, repark_error::Error> {
    let mut scalar = Scalar::Integer(1);
    let mut data_type = DataType::Integer;
    for level in 0..depth {
        let (next_type, next) = match level % 3 {
            0 => {
                let array = ArrayValue::new(data_type.clone(), false, vec![scalar])?;
                (DataType::array(data_type, false), Scalar::Array(array))
            }
            1 => {
                let map = MapValue::new(
                    DataType::Integer,
                    data_type.clone(),
                    false,
                    vec![(Scalar::Integer(0), scalar)],
                )?;
                (
                    DataType::map(DataType::Integer, data_type, false),
                    Scalar::Map(map),
                )
            }
            _ => {
                let fields = vec![Field::new("f", data_type.clone(), false)];
                let value = StructValue::new(fields.clone(), vec![scalar])?;
                (DataType::Struct(fields), Scalar::Struct(value))
            }
        };
        data_type = next_type;
        scalar = next;
    }
    Ok(scalar)
}

#[test]
fn deep_type_text_spark_reads_does_not_crash() {
    let depth: usize = std::env::var("REPARK_VERIFY_DEPTH")
        .ok()
        .and_then(|d| d.parse().ok())
        .unwrap_or(1_000);
    let result = parse_data_type(&text("array", depth), ParseOptions::default());
    assert!(result.is_ok(), "depth {depth} read as a type");
}

#[test]
fn date_constructor_refuses_a_huge_year() {
    let far = std::panic::catch_unwind(|| Scalar::date(i64::MAX, 1, 1).is_err());
    let near = std::panic::catch_unwind(|| Scalar::date(i64::MIN, 3, 1).is_err());
    assert_eq!((far.ok(), near.ok()), (Some(true), Some(true)));
}

#[test]
fn the_readers_read_to_the_bound_and_refuse_past_it_on_a_small_stack() {
    on_small_stack(|| {
        let options = ParseOptions::default();
        for kind in ["array", "map", "struct"] {
            let at = text(kind, MAX_NESTING);
            let past = text(kind, MAX_NESTING + 1);
            let read = parse_data_type(&at, options).expect("at the bound");
            assert_eq!(read.nesting(), MAX_NESTING, "{kind}");
            assert!(parse_ddl(&at, options).is_ok(), "{kind}");
            assert!(
                parse_table_schema(&format!("c {at}"), options).is_ok(),
                "{kind}"
            );
            for refused in [
                parse_data_type(&past, options).err(),
                parse_ddl(&past, options).err(),
                parse_table_schema(&format!("c {past}"), options).err(),
            ] {
                assert_eq!(
                    refused.map(|e| e.condition()),
                    Some(Condition::ReparkTypeNestingTooDeep),
                    "{kind}"
                );
            }
        }
    });
}

#[test]
fn every_type_operation_works_at_and_past_the_bound_on_a_small_stack() {
    on_small_stack(|| {
        for depth in [MAX_NESTING, MAX_NESTING + 1, 4 * MAX_NESTING] {
            let deep = built(depth);
            assert_eq!(deep.nesting(), depth);
            let copy = deep.clone();
            assert!(deep.equals_exact(&copy));
            assert!(deep.equals_ignore_field_ids(&copy));
            assert!(deep.equals_ignore_case_and_nullability(&copy));
            assert!(deep.equals_structurally(&copy, true));
            assert!(deep.equals_ignore_compatible_nullability(&copy));
            assert!(!deep.equals_exact(&built(depth - 1)));
            assert!(deep.simple_string().ends_with(&">".repeat(depth)));
            assert!(deep.catalog_string().len() > depth);
            assert!(deep.sql().len() > depth);
            assert!(!format!("{deep:?}").is_empty());
            drop(copy);
            drop(deep);
        }
    });
}

#[test]
fn every_value_operation_works_on_a_deep_value_on_a_small_stack() {
    on_small_stack(|| {
        let deep = value(VALUE_DEPTH).expect("a deep value");
        let copy = deep.clone();
        assert_eq!(deep.equals_null_safe(&copy), Ok(true));
        assert!(deep.equals_exact(&copy));
        assert!(deep.sql().ends_with(&")".repeat(VALUE_DEPTH)));
        assert_eq!(deep.data_type().nesting(), VALUE_DEPTH);
        assert!(!format!("{deep:?}").is_empty());
        drop(copy);
        drop(deep);
    });
}

#[test]
fn a_value_whose_type_reaches_the_bound_is_built_and_one_past_it_is_refused() {
    on_small_stack(|| {
        let at = ArrayValue::new(built(MAX_NESTING - 1), true, Vec::new()).expect("at the bound");
        let at = Scalar::Array(at);
        assert_eq!(at.data_type().nesting(), MAX_NESTING);
        let copy = at.clone();
        assert_eq!(at.equals_null_safe(&copy), Ok(true));
        assert_eq!(at.sql(), "ARRAY()");
        assert!(!format!("{at:?}").is_empty());
        drop(copy);
        drop(at);
        let past = ArrayValue::new(built(MAX_NESTING), true, Vec::new());
        assert_eq!(
            past.err().map(|e| e.condition()),
            Some(Condition::ReparkTypeNestingTooDeep)
        );
        let field = vec![Field::new("f", built(MAX_NESTING), true)];
        let past = StructValue::new(field, vec![Scalar::Null(built(MAX_NESTING))]);
        assert_eq!(
            past.err().map(|e| e.condition()),
            Some(Condition::ReparkTypeNestingTooDeep)
        );
        let past = MapValue::new(DataType::Integer, built(MAX_NESTING), true, Vec::new());
        assert_eq!(
            past.err().map(|e| e.condition()),
            Some(Condition::ReparkTypeNestingTooDeep)
        );
    });
}
