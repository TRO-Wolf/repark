use repark_error::stack::{PLAN_NESTING_LIMIT, with_depth};
use repark_function_api::{
    Arguments, DataRule, Declaration, Determinism, Expect, Failure, FunctionId, Kind, Nullable,
    Properties, ResultType, Signature, TypeRule,
};
use repark_parser_spark::{DEPTH_LIMIT, ParseOptions, parse_statement};
use repark_plan_spec::Statement;
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::DataType;

use crate::{Toy, bind_parsed};

fn not() -> Declaration {
    Declaration::new(
        FunctionId::builtin("not").unwrap(),
        &[],
        Kind::Scalar,
        vec![Signature::of(&["expr"])],
        TypeRule::Data(DataRule {
            arguments: Arguments::Each {
                expected: vec![Expect::Exact(DataType::Boolean)],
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

fn chain(count: usize) -> String {
    format!("SELECT {}b AS v FROM ice.ns.t", "NOT ".repeat(count))
}

fn deepest() -> (usize, Statement) {
    with_depth(PLAN_NESTING_LIMIT, || {
        let mut count = DEPTH_LIMIT;
        loop {
            if let Ok(statement) = parse_statement(&chain(count), &ParseOptions::default()) {
                return (count, statement);
            }
            count -= 1;
        }
    })
    .unwrap()
}

#[test]
fn a_statement_at_the_parser_depth_limit_is_analyzed_on_a_small_thread() {
    let (count, statement) = deepest();
    assert!(count > DEPTH_LIMIT - 10, "the parser took {count} levels");
    let text = chain(count);
    let outcome = std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(move || {
            let functions = MemoryFunctions::new(vec![not()]).unwrap();
            let bound = bind_parsed(&Toy, &functions, &statement, &text);
            bound.map(|statement| statement.to_text().map(|stored| stored.len()))
        })
        .unwrap()
        .join()
        .unwrap();
    let printed = outcome.unwrap().unwrap();
    assert!(printed > count);
}
