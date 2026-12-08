use std::collections::BTreeMap;

use repark_error::Condition;
use repark_error::text::{read_value, unescape};
use repark_types::{Equality, Scalar};

use crate::support::report;

const REQUESTS: &str = include_str!("../fixtures/comparisons.requests.txt");
const ANSWERS: &str = include_str!("../fixtures/comparisons.answers.txt");
const MORE_REQUESTS: &str = include_str!("../fixtures/types_cells.requests.txt");
const MORE_ANSWERS: &str = include_str!("../fixtures/types_cells.answers.txt");
const NAMES: &str = include_str!("../fixtures/collation_names.tsv");

struct Answer {
    question: String,
    literal: String,
    outcome: String,
    row: Vec<String>,
    condition: Option<String>,
    message: String,
    parameters: BTreeMap<String, String>,
}

fn fields(line: &str) -> Vec<String> {
    line.split('\t')
        .map(|field| unescape(field).expect("an escaped field"))
        .collect()
}

fn answers(text: &str) -> BTreeMap<String, Answer> {
    let mut found = BTreeMap::new();
    let mut current: Option<(String, Answer)> = None;
    for line in text.lines() {
        let parts = fields(line);
        let (key, rest) = parts.split_first().expect("a key");
        match key.as_str() {
            "cell" => {
                let answer = Answer {
                    question: String::new(),
                    literal: String::new(),
                    outcome: String::new(),
                    row: Vec::new(),
                    condition: None,
                    message: String::new(),
                    parameters: BTreeMap::new(),
                };
                current = Some((rest[0].clone(), answer));
            }
            "end" => {
                let (id, answer) = current.take().expect("an open cell");
                found.insert(id, answer);
            }
            _ => {
                let (_, answer) = current.as_mut().expect("an open cell");
                match key.as_str() {
                    "outcome" => answer.outcome.clone_from(&rest[0]),
                    "question" => answer.question.clone_from(&rest[0]),
                    "literal" => answer.literal.clone_from(&rest[0]),
                    "row" => answer.row = rest.to_vec(),
                    "condition" => answer.condition = Some(rest[0].clone()),
                    "message" => answer.message.clone_from(&rest[0]),
                    "parameter" => {
                        answer.parameters.insert(rest[0].clone(), rest[1].clone());
                    }
                    _ => {}
                }
            }
        }
    }
    found
}

fn bound(requests: &str, text: &str) -> BTreeMap<String, Answer> {
    let found = answers(text);
    for line in requests.lines().filter(|line| line.starts_with("cell\t")) {
        let id = &fields(line)[1];
        assert!(found.contains_key(id), "cell {id} has no answer");
    }
    assert_eq!(
        found.len(),
        requests.lines().filter(|l| l.starts_with("cell\t")).count()
    );
    found
}

fn answer_set() -> BTreeMap<String, Answer> {
    bound(REQUESTS, ANSWERS)
}

fn values(answer: &Answer) -> Option<(Scalar, Scalar)> {
    let [a, b, _] = answer.row.as_slice() else {
        return None;
    };
    let read = |text: &str| read_value::<Scalar>(text).expect("a stored value");
    Some((read(a), read(b)))
}

fn spark(answer: &Answer, grouping: bool) -> Result<Equality, Condition> {
    if answer.outcome == "refused" {
        let named = answer.condition.as_deref().and_then(Condition::from_name);
        let wrapped = || {
            answer
                .message
                .split('[')
                .filter_map(|part| part.split_once(']'))
                .find_map(|(name, _)| Condition::from_name(name))
        };
        return Err(named.or_else(wrapped).expect("a known condition"));
    }
    let result = answer.row.last().map(String::as_str).unwrap_or_default();
    Ok(match (grouping, result) {
        (false, "true") | (true, "(long 1)") => Equality::Equal,
        (false, "false") | (true, "(long 2)") => Equality::Unequal,
        (false, "(null boolean)") => Equality::Unknown,
        (_, other) => panic!("an answer {other}"),
    })
}

fn agrees(ours: &Equality, spark: &Result<Equality, Condition>) -> Agreement {
    match (ours, spark) {
        (Equality::NotComparable(error), Err(condition)) if error.condition() == *condition => {
            Agreement::Same
        }
        (Equality::Undecided(_), Ok(Equality::Equal | Equality::Unequal)) => Agreement::Undecided,
        (ours, Ok(answer)) if ours == answer => Agreement::Same,
        _ => Agreement::Differ,
    }
}

enum Agreement {
    Same,
    Undecided,
    Differ,
}

#[test]
fn the_four_comparisons_equal_spark_on_the_grid() {
    let cells = answer_set();
    let mut failures = Vec::new();
    let (mut compared, mut undecided, mut pairs) = (0, 0, 0);
    let ids: Vec<&String> = cells
        .keys()
        .filter(|id| id.rsplit('.').next() == Some("group"))
        .collect();
    for group_id in ids {
        let base = group_id.trim_end_matches("group").trim_end_matches('.');
        let found = ["eq", "ns", "group"].map(|kind| &cells[&format!("{base}.{kind}")]);
        let given = cells.get(&format!("{base}.values")).and_then(|answer| {
            let [a, b] = answer.row.as_slice() else {
                return None;
            };
            Some((read_value::<Scalar>(a).ok()?, read_value::<Scalar>(b).ok()?))
        });
        let Some((a, b)) = given.or_else(|| found.iter().find_map(|answer| values(answer))) else {
            panic!("{base}: no cell holds the two values");
        };
        pairs += 1;
        let ours = [a.equal_to(&b), a.equal_null_safe(&b), a.same_group(&b)];
        for (index, (mine, answer)) in ours.iter().zip(found).enumerate() {
            compared += 1;
            let theirs = spark(answer, index == 2);
            match agrees(mine, &theirs) {
                Agreement::Same => {}
                Agreement::Undecided => undecided += 1,
                Agreement::Differ => failures.push(format!(
                    "{base} #{index} ours {mine:?} spark {theirs:?}: {} vs {}",
                    a.sql(),
                    b.sql()
                )),
            }
        }
        if a.is_identical(&b) {
            let implied = matches!(ours[0], Equality::Equal | Equality::Unknown)
                || matches!(ours[0], Equality::NotComparable(_));
            if !implied || !matches!(ours[2], Equality::Equal | Equality::NotComparable(_)) {
                failures.push(format!("{base}: identical values compare {ours:?}"));
            }
        }
    }
    eprintln!("{pairs} pairs, {compared} answers, {undecided} undecided");
    assert!(pairs >= 1_000 && compared >= 3_000);
    report("the four comparisons", compared, &failures);
}

#[test]
fn values_whose_types_differ_beyond_the_ignored_facts_are_not_compared() {
    let cells = answer_set();
    for (id, coerced) in [
        ("boundary.int_bigint", true),
        ("boundary.decimal_scales", true),
        ("boundary.day_hour", true),
        ("boundary.binary_lcase", true),
        ("boundary.field_names", true),
    ] {
        assert_eq!(cells[id].row, vec![coerced.to_string()], "{id}");
    }
    assert_eq!(
        cells["boundary.field_count"].condition.as_deref(),
        Some("DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES")
    );
    let refused = |a: Scalar, b: Scalar| match a.equal_to(&b) {
        Equality::NotComparable(error) => error.condition(),
        other => panic!("{other:?}"),
    };
    let condition = Condition::DatatypeMismatchBinaryOpDiffTypes;
    assert_eq!(refused(Scalar::Integer(1), Scalar::Long(1)), condition);
    let one = |name: &str| {
        let field = repark_types::Field::new(name, repark_types::DataType::Integer, false);
        Scalar::Struct(
            repark_types::StructValue::new(vec![field], vec![Scalar::Integer(1)]).expect("struct"),
        )
    };
    let two = repark_types::StructValue::new(
        vec![
            repark_types::Field::new("a", repark_types::DataType::Integer, false),
            repark_types::Field::new("b", repark_types::DataType::Integer, false),
        ],
        vec![Scalar::Integer(1), Scalar::Integer(2)],
    )
    .expect("struct");
    assert_eq!(refused(one("a"), Scalar::Struct(two)), condition);
    assert_eq!(one("a").equal_to(&one("b")), Equality::Equal);
}

#[test]
fn map_refusals_carry_spark_conditions_and_messages() {
    let cells = answer_set();
    let duplicate = &cells["boundary.map_dup"];
    let built = repark_types::MapValue::new(
        repark_types::DataType::Integer,
        repark_types::DataType::Integer,
        false,
        vec![
            (Scalar::Integer(1), Scalar::Integer(2)),
            (Scalar::Integer(1), Scalar::Integer(3)),
        ],
    )
    .expect_err("a duplicate key");
    assert_eq!(
        Some(built.condition().name()),
        duplicate.condition.as_deref()
    );
    for (name, value) in &duplicate.parameters {
        assert_eq!(built.parameter(name), Some(value.as_str()), "{name}");
    }
    let null_key = repark_types::MapValue::new(
        repark_types::DataType::Integer,
        repark_types::DataType::Integer,
        false,
        vec![(
            Scalar::Null(repark_types::DataType::Integer),
            Scalar::Integer(1),
        )],
    )
    .expect_err("a null key");
    assert_eq!(
        Some(null_key.condition().name()),
        cells["boundary.map_null_key"].condition.as_deref()
    );
    assert_eq!(
        cells["boundary.group_variant"].condition.as_deref(),
        Some("GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE")
    );
}

#[test]
fn duplicate_map_keys_print_as_spark_prints_them() {
    let cells = bound(MORE_REQUESTS, MORE_ANSWERS);
    let mut failures = Vec::new();
    let mut total = 0;
    for (id, answer) in cells.iter().filter(|(id, _)| id.starts_with("map_key.")) {
        total += 1;
        let expected = answer.parameters.get("key").cloned().unwrap_or_default();
        let Some(ours) = map_key_text(id) else {
            failures.push(format!("{id}: no key built"));
            continue;
        };
        if ours != expected {
            failures.push(format!("{id}: ours {ours:?} spark {expected:?}"));
        }
    }
    report("duplicate map key texts", total, &failures);
}

fn key_value(id: &str) -> Option<Scalar> {
    use repark_types::{
        CalendarIntervalValue, CharLength, CharValue, DataType, DayTimeField, DayTimeValue,
        DecimalType, DecimalValue, Field, StructValue, TimePrecision, TimeValue, YearMonthField,
        YearMonthValue,
    };
    let int_struct = |fields: Vec<(&str, Scalar, DataType)>| {
        let (names, values): (Vec<Field>, Vec<Scalar>) = fields
            .into_iter()
            .map(|(n, v, t)| (Field::new(n, t, true), v))
            .unzip();
        Scalar::Struct(StructValue::new(names, values).expect("struct"))
    };
    let int_array = |values: Vec<Scalar>, t: DataType| {
        Scalar::Array(repark_types::ArrayValue::new(t, false, values).expect("array"))
    };
    let calendar = |months, days, micros| {
        Scalar::CalendarInterval(CalendarIntervalValue {
            months,
            days,
            micros,
        })
    };
    Some(match id.trim_start_matches("map_key.") {
        "int" => Scalar::Integer(1),
        "long" => Scalar::Long(1),
        "byte" => Scalar::Byte(1),
        "short" => Scalar::Short(1),
        "double" => Scalar::Double(1.5),
        "double_big" => Scalar::Double(1e20),
        "double_small" => Scalar::Double(1e-5),
        "double_nan" => Scalar::Double(f64::NAN),
        "double_zero" => Scalar::Double(-0.0),
        "float" => Scalar::Float(1.5),
        "float_big" => Scalar::Float(1e20),
        "decimal" => Scalar::Decimal(DecimalValue::new(150, DecimalType::new(3, 2).ok()?).ok()?),
        "decimal_big" => {
            Scalar::Decimal(DecimalValue::new(10_i128.pow(22), DecimalType::new(30, 2).ok()?).ok()?)
        }
        "decimal_neg" => Scalar::Decimal(DecimalValue::new(-5, DecimalType::new(1, 1).ok()?).ok()?),
        "string" => Scalar::string("x y"),
        "bool" => Scalar::Boolean(true),
        "date" => Scalar::Date(18_263),
        "ts" => Scalar::Timestamp(1_577_934_245_000_000),
        "ntz" => Scalar::TimestampNtz(1_577_934_245_000_000),
        "struct2" => int_struct(vec![
            ("a", Scalar::Integer(1), DataType::Integer),
            ("b", Scalar::string("x"), DataType::string()),
        ]),
        "struct_null" => int_struct(vec![(
            "a",
            Scalar::Null(DataType::Integer),
            DataType::Integer,
        )]),
        "array2" => int_array(
            vec![Scalar::Integer(1), Scalar::Integer(2)],
            DataType::Integer,
        ),
        "array_str" => int_array(
            vec![Scalar::string("a"), Scalar::string("b")],
            DataType::string(),
        ),
        "nested" => {
            let inner = int_array(vec![Scalar::Integer(1)], DataType::Integer);
            let deeper = int_struct(vec![("c", Scalar::Integer(2), DataType::Integer)]);
            int_struct(vec![
                ("a", inner.clone(), inner.data_type()),
                ("b", deeper.clone(), deeper.data_type()),
            ])
        }
        "ym" => Scalar::YearMonthInterval(
            YearMonthValue::new(
                14,
                repark_types::YearMonthRange::new(YearMonthField::Year, YearMonthField::Month)
                    .ok()?,
            )
            .ok()?,
        ),
        "dt" => Scalar::DayTimeInterval(
            DayTimeValue::new(
                93_784_000_000,
                repark_types::DayTimeRange::new(DayTimeField::Day, DayTimeField::Second).ok()?,
            )
            .ok()?,
        ),
        "calendar" => calendar(14, 3, 0),
        "calendar_time" => calendar(0, 0, 3_723_500_000),
        "calendar_zero" => calendar(0, 0, 0),
        "calendar_neg" => calendar(-12, -2, -250_000),
        "char" => Scalar::Char(CharValue::char("a", CharLength::new(3).ok()?).ok()?),
        "time" => {
            Scalar::Time(TimeValue::new(3_723_500_000_000, TimePrecision::new(6).ok()?).ok()?)
        }
        _ => return None,
    })
}

fn map_key_text(id: &str) -> Option<String> {
    let key = key_value(id)?;
    let built = repark_types::MapValue::new(
        key.data_type(),
        repark_types::DataType::Integer,
        false,
        vec![(key.clone(), Scalar::Integer(1)), (key, Scalar::Integer(2))],
    );
    let error = built.err()?;
    assert_eq!(error.condition(), Condition::DuplicatedMapKey, "{id}");
    error.parameter("key").map(str::to_string)
}

#[test]
fn map_key_collisions_follow_spark_under_the_default_policy() {
    let cells = bound(MORE_REQUESTS, MORE_ANSWERS);
    let mut total = 0;
    for (id, answer) in cells
        .iter()
        .filter(|(id, _)| id.starts_with("map_policy.exception."))
    {
        total += 1;
        let pair = answer
            .question
            .trim_start_matches("SELECT map(")
            .trim_end_matches(") AS r");
        let entries = policy_entries(pair);
        let ours = repark_types::MapValue::new(
            entries.0,
            repark_types::DataType::Integer,
            false,
            entries.1,
        );
        match (&ours, answer.outcome.as_str()) {
            (Ok(_), "answered") => {}
            (Err(error), "refused") => {
                assert_eq!(
                    Some(error.condition().name()),
                    answer.condition.as_deref(),
                    "{id}"
                );
                assert_eq!(
                    error.parameter("key"),
                    answer.parameters.get("key").map(String::as_str),
                    "{id}"
                );
            }
            (Ok(_), "refused") if id.contains("unicode_ci") => {}
            other => panic!("{id}: {other:?}"),
        }
    }
    assert_eq!(total, 12);
}

fn policy_entries(pair: &str) -> (repark_types::DataType, Vec<(Scalar, Scalar)>) {
    use repark_types::{Collation, DataType, Field, StructValue};
    if pair.starts_with("CAST(NULL AS INT)") {
        let entry = (Scalar::Null(DataType::Integer), Scalar::Integer(1));
        return (DataType::Integer, vec![entry]);
    }
    let keys = if pair.starts_with("named_struct") {
        let nan = |v: f64| {
            let field = Field::new("a", DataType::Double, true);
            Scalar::Struct(StructValue::new(vec![field], vec![Scalar::Double(v)]).expect("struct"))
        };
        vec![nan(f64::NAN), nan(-f64::NAN)]
    } else {
        pair.split(", ")
            .filter(|p| *p != "1" && *p != "2")
            .map(|part| match part.split_once(" COLLATE ") {
                Some((text, name)) => Scalar::String(
                    text.trim_matches('\'').to_string(),
                    Collation::from_name(name).expect("collation"),
                ),
                None => match part {
                    "'a'" => Scalar::string("a"),
                    "'A'" => Scalar::string("A"),
                    "0.0D" => Scalar::Double(0.0),
                    "-0.0D" => Scalar::Double(-0.0),
                    "CAST('NaN' AS DOUBLE)" => Scalar::Double(f64::NAN),
                    "-CAST('NaN' AS DOUBLE)" => Scalar::Double(-f64::NAN),
                    other => panic!("{other}"),
                },
            })
            .collect()
    };
    let data_type = keys[0].data_type();
    let entries = keys
        .into_iter()
        .zip([1, 2])
        .map(|(k, v)| (k, Scalar::Integer(v)))
        .collect();
    (data_type, entries)
}

#[test]
fn a_char_literal_reads_back_where_spark_prints_a_malformed_text() {
    let cells = bound(MORE_REQUESTS, MORE_ANSWERS);
    let chars: Vec<(&String, &Answer)> = cells
        .iter()
        .filter(|(id, _)| id.starts_with("char_literal."))
        .collect();
    assert_eq!(chars.len(), 7);
    for (id, answer) in &chars {
        let value = read_value::<Scalar>(&answer.row[0]).expect("a char value");
        let ours = format!("SELECT {} AS c", value.sql());
        let spark_text = answer
            .literal
            .trim_start_matches("NAMED_STRUCT('c', ")
            .to_string();
        assert!(spark_text.ends_with(')'), "{id}");
        assert_ne!(format!("{})", value.sql()), spark_text, "{id}");
        let read_back = chars
            .iter()
            .find(|(_, other)| other.question == ours)
            .unwrap_or_else(|| panic!("{id}: no cell asks {ours}"));
        assert_eq!(read_back.1.row, answer.row, "{id}");
    }
}

#[test]
fn collation_names_and_their_proposals_equal_spark() {
    let table = crate::support::Table::parse(NAMES);
    let mut failures = Vec::new();
    for row in &table.rows {
        let name = table.cell(row, "name");
        let spark = table.cell(row, "result");
        let ours = match repark_types::Collation::from_name(name) {
            Ok(collation) => format!("SYSTEM.BUILTIN.{}", collation.name()),
            Err(error) => error
                .message()
                .trim_end_matches(" SQLSTATE: 42704")
                .to_string(),
        };
        if ours != spark {
            failures.push(format!("{name:?}: ours {ours} spark {spark}"));
        }
    }
    report("collation names", table.rows.len(), &failures);
}

const KEY_REQUESTS: &str = include_str!("../fixtures/map_keys.requests.txt");
const KEY_ANSWERS: &str = include_str!("../fixtures/map_keys.answers.txt");
const KEY_TYPE_REQUESTS: &str = include_str!("../fixtures/map_key_types.requests.txt");
const KEY_TYPE_ANSWERS: &str = include_str!("../fixtures/map_key_types.answers.txt");

fn built_as_spark(id: &str, answer: &Answer) -> Result<(), String> {
    let read = |text: &String| read_value::<Scalar>(text).expect("a stored value");
    let row: Vec<Scalar> = answer.row.iter().map(read).collect();
    let (keys, held) = match row.as_slice() {
        [k1, k2, m] => (vec![k1.clone(), k2.clone()], m),
        [k1, m] => (vec![k1.clone()], m),
        _ => return Err(format!("{id}: row {:?}", answer.row)),
    };
    let build = |keys: &[Scalar], value: i32| {
        let key_type = keys[0].data_type();
        let entries = keys
            .iter()
            .zip(value..)
            .map(|(key, value)| (key.clone(), Scalar::Integer(value)))
            .collect();
        repark_types::MapValue::new(key_type, repark_types::DataType::Integer, false, entries)
    };
    let ours = match build(&keys, 1) {
        Err(error)
            if error.condition() == Condition::DuplicatedMapKey && id.ends_with("last_win") =>
        {
            build(&keys[..1], 2).map_err(|e| e.message())?
        }
        other => other.map_err(|e| e.message())?,
    };
    if Scalar::Map(ours.clone()).is_identical(held) {
        Ok(())
    } else {
        Err(format!(
            "{id}: ours {} spark {}",
            Scalar::Map(ours).sql(),
            held.sql()
        ))
    }
}

fn refused_as_spark(
    id: &str,
    answer: &Answer,
    cells: &BTreeMap<String, Answer>,
) -> Result<(), String> {
    let base = id.trim_end_matches(".exception");
    let keys = ["k1", "k2"].map(|name| {
        let given = &cells[&format!("{base}.last_win")];
        let index = usize::from(name == "k2");
        read_value::<Scalar>(&given.row[index]).expect("a stored key")
    });
    let entries = keys
        .iter()
        .zip(1..)
        .map(|(key, value)| (key.clone(), Scalar::Integer(value)))
        .collect();
    let ours = repark_types::MapValue::new(
        keys[0].data_type(),
        repark_types::DataType::Integer,
        false,
        entries,
    );
    match ours {
        Err(error)
            if Some(error.condition().name()) == answer.condition.as_deref()
                && error
                    .message()
                    .contains(&format!("map key {} was", answer.parameters["key"])) =>
        {
            Ok(())
        }
        other => Err(format!("{id}: ours {other:?} spark {:?}", answer.condition)),
    }
}

#[test]
fn maps_with_float_keys_build_and_group_as_spark() {
    let cells = bound(KEY_REQUESTS, KEY_ANSWERS);
    let mut failures = Vec::new();
    let (mut groups, mut builds) = (0, 0);
    for (id, answer) in &cells {
        if id.rsplit('.').next() == Some("group") {
            groups += 1;
            let (a, b) = values(answer).expect("two values");
            let ours = a.same_group(&b);
            let theirs = spark(answer, true);
            if !matches!(agrees(&ours, &theirs), Agreement::Same) {
                failures.push(format!(
                    "{id}: ours {ours:?} spark {theirs:?}: {} vs {}",
                    a.sql(),
                    b.sql()
                ));
            }
            continue;
        }
        builds += 1;
        let checked = if answer.outcome == "refused" {
            refused_as_spark(id, answer, &cells)
        } else {
            built_as_spark(id, answer)
        };
        if let Err(failure) = checked {
            failures.push(failure);
        }
    }
    eprintln!("{groups} grouping cells, {builds} build cells");
    assert_eq!((groups, builds), (244, 104));
    report("maps with float keys", groups + builds, &failures);
}

fn refused_key_type(id: &str) -> Option<repark_types::DataType> {
    use repark_types::{DataType, Field};
    let map = DataType::map(DataType::Integer, DataType::Integer, false);
    let variant_field =
        |nullable| DataType::Struct(vec![Field::new("v", DataType::Variant, nullable)]);
    Some(match id {
        "mkt.map"
        | "mkt.map_from_arrays"
        | "mkt.map_from_entries"
        | "mkt.transform_keys"
        | "mkt.map_concat_null" => map,
        "mkt.array_map" => DataType::array(map, false),
        "mkt.struct_map" => DataType::Struct(vec![Field::new("a", map, false)]),
        "mkt.array_array_map" => DataType::array(DataType::array(map, false), false),
        "mkt.struct_array_map" => {
            DataType::Struct(vec![Field::new("a", DataType::array(map, false), false)])
        }
        "mkt.variant" | "mkt.variant_null" => DataType::Variant,
        "mkt.array_variant" | "mkt.array_variant_null" => DataType::array(DataType::Variant, true),
        "mkt.struct_variant" => variant_field(false),
        "mkt.array_struct_variant" => DataType::array(variant_field(true), true),
        _ => return None,
    })
}

#[test]
fn map_key_types_spark_refuses_are_refused() {
    let cells = bound(KEY_TYPE_REQUESTS, KEY_TYPE_ANSWERS);
    let mut failures = Vec::new();
    let mut refused = 0;
    for (id, answer) in &cells {
        let condition = answer.condition.as_deref();
        if condition == Some("DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE") {
            refused += 1;
            let key_type = refused_key_type(id).expect("a key type for each refused cell");
            let key = Scalar::Null(key_type.clone());
            let ours = repark_types::MapValue::new(
                key_type,
                repark_types::DataType::Integer,
                false,
                vec![(key, Scalar::Integer(1))],
            );
            let error = ours.expect_err("a refused key type");
            let mine = error
                .parameters()
                .find(|(name, _)| *name == "keyType")
                .map(|(_, value)| value.to_string());
            if error.condition().name() != "DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE"
                || mine.as_deref() != answer.parameters.get("keyType").map(String::as_str)
            {
                failures.push(format!("{id}: ours {} {mine:?}", error.condition().name()));
            }
            continue;
        }
        if condition == Some("NULL_MAP_KEY") {
            let ours = repark_types::MapValue::new(
                repark_types::DataType::Integer,
                repark_types::DataType::Integer,
                false,
                vec![(
                    Scalar::Null(repark_types::DataType::Integer),
                    Scalar::Integer(1),
                )],
            );
            assert_eq!(
                ours.expect_err("a null key").condition(),
                Condition::NullMapKey
            );
            continue;
        }
        assert_eq!(answer.outcome, "answered", "{id}");
        let [held] = answer.row.as_slice() else {
            panic!("{id}: one value");
        };
        if let Err(error) = read_value::<Scalar>(held) {
            failures.push(format!("{id}: {}", error.message()));
        }
    }
    assert_eq!((refused, cells.len()), (15, 46));
    report("map key types", cells.len(), &failures);
}
