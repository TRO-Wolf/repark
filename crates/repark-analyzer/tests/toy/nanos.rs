use repark_analyzer::{Inputs, ViewBodies, analyze, over_nanos};
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_function_api::{
    Arguments, DataRule, Declaration, Determinism, Expect, Failure, FunctionId, Kind, Nullable,
    Properties, ResultType, Signature, TypeRule,
};
use repark_parser_spark::{ParseOptions, parse_statement};
use repark_plan_logical::Statement;
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, Field, Schema};

use crate::{Toy, catalog, settings};

const INSIDE: [&str; 3] = [
    "SELECT k FROM ice.ns.t WHERE EXISTS (SELECT id FROM ice.ns.n)",
    "SELECT k FROM ice.ns.t WHERE k IN (SELECT id FROM ice.ns.n)",
    "SELECT k, (SELECT id FROM ice.ns.n) AS m FROM ice.ns.t",
];

fn within() -> Declaration {
    Declaration::new(
        FunctionId::builtin("in").unwrap(),
        &[],
        Kind::Scalar,
        vec![Signature::of(&["value", "list"])],
        TypeRule::Data(DataRule {
            arguments: Arguments::Each {
                expected: vec![
                    Expect::Exact(DataType::Integer),
                    Expect::Exact(DataType::Integer),
                ],
                repeated: None,
                site: None,
            },
            result: ResultType::Fixed(DataType::Boolean),
            nullable: Nullable::Arguments,
        }),
        Properties {
            determinism: Determinism::Deterministic,
            failure: Failure::NEVER,
            null_intolerant: true,
            foldable: true,
            named_arguments: false,
            reads: Vec::new(),
        },
    )
    .unwrap()
}

fn bound(text: &str) -> Statement {
    let mut relations = catalog();
    for (name, held) in [("n", DataType::TimestampNs), ("u", DataType::Timestamp)] {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Integer, true),
            Field::new("v", held, true),
        ]);
        let table = TableDescription::new(RelationName::named("ice", &["ns"], name), name, schema);
        relations.table(table, 0).unwrap();
    }
    let functions = MemoryFunctions::new(vec![within()]).unwrap();
    let views = ViewBodies::new();
    let settings = settings();
    let inputs = Inputs {
        relations: &relations,
        context: &Context::spark(&["ice"]),
        views: &views,
        functions: &functions,
        dialect: &Toy,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    let statement = parse_statement(text, &ParseOptions::default()).unwrap();
    analyze(&statement, &inputs).unwrap_or_else(|error| panic!("{text}: {error}"))
}

#[test]
fn a_nanosecond_column_only_inside_a_subquery_puts_the_statement_over_nanos() {
    for text in INSIDE {
        assert!(over_nanos(&bound(text)), "{text}");
        let twin = text.replace("ice.ns.n", "ice.ns.u");
        assert!(!over_nanos(&bound(&twin)), "{twin}");
    }
}
