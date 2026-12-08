use std::collections::BTreeMap;

use repark_function_api::{
    AggregateShape, Arguments, Bound, DataRule, Declaration, Determinism, Expect, Failure, Fill,
    Frame, FunctionId, GeneratorShape, Kind, NamedRule, Nullable, Parameter, Place, Properties,
    Refusal, ResultType, RuleInput, Signature, Site, TypeRule, WindowShape, WithinGroup,
};
use repark_types::{DataType, ParseOptions, Scalar, parse_data_type};

use crate::support::{Table, ty};

fn spark_type(sql: &str) -> DataType {
    parse_data_type(sql, ParseOptions::default()).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn split_top(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut depth = 0_i32;
    let mut current = String::new();
    for character in text.chars() {
        match character {
            '(' | '<' | '[' => depth += 1,
            ')' | '>' | ']' => depth -= 1,
            _ => {}
        }
        if character == ',' && depth == 0 {
            parts.push(std::mem::take(&mut current));
        } else {
            current.push(character);
        }
    }
    parts.push(current);
    parts
}

fn expect(text: &str) -> Expect {
    match text {
        "string" => Expect::String,
        "numeric" => Expect::Numeric,
        "integral" => Expect::Integral,
        "array" => Expect::Array,
        "map" => Expect::Map,
        "struct" => Expect::Struct,
        "any" | "complex" => Expect::Any,
        "decimal" => Expect::Decimal,
        "daytime" => Expect::DayTimeInterval,
        "yearmonth" => Expect::YearMonthInterval,
        "time" => Expect::Time,
        "geography" => Expect::Geography,
        "geometry" => Expect::Geometry,
        "anytimestamp" => Expect::AnyTimestamp,
        other => {
            if let Some(exact) = other.strip_prefix("exact:") {
                return Expect::Exact(ty(exact));
            }
            let inner = other
                .strip_prefix("oneof(")
                .and_then(|rest| rest.strip_suffix(')'))
                .unwrap_or_else(|| panic!("an unknown abstract type {other}"));
            Expect::OneOf(split_top(inner).iter().map(|part| expect(part)).collect())
        }
    }
}

fn placed(_: &RuleInput<'_>) -> Result<Bound, Refusal> {
    Err(Refusal::new(
        repark_error::Condition::InternalError,
        vec![(
            "message",
            Fill::Text("a rule written as a function is declared with its family".to_string()),
        )],
    ))
}

fn signatures(counts: &str, listed: &str) -> Vec<Signature> {
    if listed != "-" {
        let parameters = listed
            .split(',')
            .map(|part| match part.strip_suffix('=') {
                Some(name) => Parameter::optional(name, Scalar::Null(DataType::Null)),
                None => Parameter::required(part),
            })
            .collect();
        return vec![Signature {
            parameters,
            repeated: None,
        }];
    }
    let labels = |count: usize| (0..count).map(|i| format!("p{i}")).collect::<Vec<_>>();
    if counts == "tvf" || counts == "none" {
        return vec![Signature::repeated(&[], 0)];
    }
    if let Some(minimum) = counts.strip_suffix('+') {
        let minimum: usize = minimum.parse().unwrap();
        let owned = labels(minimum);
        let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
        return vec![Signature::repeated(&refs, minimum)];
    }
    counts
        .split(',')
        .map(|count| {
            let owned = labels(count.parse().unwrap());
            Signature::of(&owned.iter().map(String::as_str).collect::<Vec<_>>())
        })
        .collect()
}

fn kind(word: &str, counts: &str) -> Kind {
    match word {
        "scalar" => Kind::Scalar,
        "aggregate" => Kind::Aggregate(AggregateShape {
            distinct: true,
            filter: true,
            ignore_nulls: false,
            within_group: WithinGroup::Forbidden,
        }),
        "window" => Kind::Window(WindowShape {
            ignore_nulls: false,
            order_required: true,
            frame: Frame::Fixed,
        }),
        "generator" => Kind::Generator(GeneratorShape {
            outer: false,
            place: if counts == "tvf" {
                Place::From
            } else {
                Place::Both
            },
        }),
        other => panic!("an unknown kind {other}"),
    }
}

fn rule(class: &str, expects: &str, result: &str, nullability: &str, variadic: bool) -> TypeRule {
    let nullable = match nullability {
        "never" => Nullable::Never,
        "arguments" => Nullable::Arguments,
        "always" | "rule" => Nullable::Always,
        other => panic!("an unknown nullability {other}"),
    };
    let arguments = if expects == "-" {
        Arguments::Unchecked
    } else {
        let mut expected: Vec<Expect> = expects.split(';').map(expect).collect();
        let repeated = if variadic { expected.pop() } else { None };
        Arguments::Each {
            expected,
            repeated,
            site: Some(Site::Implicit),
        }
    };
    let result = match class {
        "fixed" => ResultType::Fixed(spark_type(result)),
        "argument" => ResultType::Argument(result.parse().unwrap()),
        "array_of" => ResultType::ArrayOf {
            argument: result.parse().unwrap(),
            contains_null: true,
        },
        "element" => ResultType::Element(result.parse().unwrap()),
        "by_type" => ResultType::ByType {
            argument: 0,
            cases: result
                .split(';')
                .map(|case| {
                    let (from, to) = case.split_once("=>").unwrap();
                    (
                        Expect::Exact(spark_type(from)),
                        ResultType::Fixed(spark_type(to)),
                    )
                })
                .collect(),
        },
        "function" => {
            return TypeRule::Function(NamedRule {
                name: "declared with its family",
                resolve: placed,
                variables: None,
            });
        }
        other => panic!("an unknown rule class {other}"),
    };
    TypeRule::Data(DataRule {
        arguments,
        result,
        nullable,
    })
}

#[test]
fn the_shape_holds_every_built_in_of_spark_registry() {
    let table = Table::read(include_str!("../fixtures/registry.tsv"));
    let at = |name: &str| table.column(name);
    let mut held: BTreeMap<(String, &'static str), usize> = BTreeMap::new();
    for row in &table.rows {
        let name = &row[at("name")];
        assert_eq!(row[at("spark")], "4.1.2");
        assert!(row[at("recorded_utc")].ends_with('Z'));
        let aliases: Vec<&str> = match row[at("aliases")].as_str() {
            "-" => Vec::new(),
            list => list.split(',').collect(),
        };
        let counts = &row[at("counts")];
        let named = &row[at("named")];
        let variadic = counts.ends_with('+');
        let determinism = match row[at("determinism")].as_str() {
            "deterministic" => Determinism::Deterministic,
            "fixed_per_query" => Determinism::FixedPerQuery,
            "per_row" => Determinism::PerRow,
            other => panic!("{name}: an unknown determinism {other}"),
        };
        let class = row[at("rule")].as_str();
        let declaration = Declaration::new(
            FunctionId::builtin(name).unwrap_or_else(|error| panic!("{name}: {error}")),
            &aliases,
            kind(&row[at("kind")], counts),
            signatures(counts, named),
            rule(
                class,
                &row[at("expects")],
                &row[at("result")],
                &row[at("nullability")],
                variadic,
            ),
            Properties {
                determinism,
                failure: Failure::ALWAYS,
                null_intolerant: false,
                foldable: row[at("foldable")] == "yes",
                named_arguments: named != "-",
                reads: Vec::new(),
            },
        )
        .unwrap_or_else(|error| panic!("{name} has no place: {error}"));
        let form = if declaration.rule().name().is_some() {
            "function"
        } else {
            "data"
        };
        *held.entry((row[at("kind")].clone(), form)).or_default() += 1;
    }
    let total: usize = held.values().sum();
    let functions: usize = held
        .iter()
        .filter(|((_, form), _)| *form == "function")
        .map(|(_, count)| count)
        .sum();
    assert_eq!(total, 529);
    assert_eq!(functions, 92);
    assert!(
        functions * 5 <= total,
        "{functions} of {total} need a rule written as a function"
    );
    let expected: BTreeMap<(String, &'static str), usize> = [
        (("aggregate".to_string(), "data"), 73),
        (("aggregate".to_string(), "function"), 5),
        (("generator".to_string(), "function"), 14),
        (("scalar".to_string(), "data"), 358),
        (("scalar".to_string(), "function"), 70),
        (("window".to_string(), "data"), 6),
        (("window".to_string(), "function"), 3),
    ]
    .into_iter()
    .collect();
    assert_eq!(held, expected);
}
