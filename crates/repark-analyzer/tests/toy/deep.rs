use std::sync::Mutex;
use std::thread::ThreadId;

use repark_analyzer::{Inputs, ViewBodies, analyze_reached};
use repark_connector_api::{Answer, Context, Relation, RelationLookup, Request};
use repark_error::Error;
use repark_error::stack::{CALLER_DEPTH, PLAN_NESTING_LIMIT, with_depth};
use repark_function_api::{
    Arguments, DataRule, Declaration, Determinism, Expect, Failure, FunctionId, Kind, Nullable,
    Properties, ResultType, Signature, TypeRule,
};
use repark_parser_spark::{DEPTH_LIMIT, Measured, ParseOptions, parse_measured, parse_statement};
use repark_plan_logical::validate;
use repark_plan_spec::Statement;
use repark_testkit::catalog_lookup::MemoryCatalog;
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

fn union(count: usize) -> String {
    vec!["SELECT b AS v FROM ice.ns.t"; count].join(" UNION ALL ")
}

#[test]
fn a_set_operation_chain_at_the_parser_depth_limit_binds_from_a_small_thread() {
    let (count, measured) = with_depth(PLAN_NESTING_LIMIT, || {
        (2..=DEPTH_LIMIT).rev().find_map(|count| {
            parse_measured(&union(count), &ParseOptions::default())
                .ok()
                .map(|measured| (count, measured))
        })
    })
    .unwrap()
    .unwrap();
    assert!(count > DEPTH_LIMIT - 40, "the parser took {count} inputs");
    let text = union(count);
    let outcome = std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(move || {
            let functions = MemoryFunctions::new(vec![not()]).unwrap();
            let bound = bind_reached(&functions, &measured.statement, &text, measured.depth);
            bound.map(|statement| statement.to_text().map(|stored| stored.len()))
        })
        .unwrap()
        .join()
        .unwrap();
    assert!(outcome.unwrap().unwrap() > count);
}

struct Watched {
    catalog: MemoryCatalog,
    threads: Mutex<Vec<ThreadId>>,
}

impl RelationLookup for Watched {
    fn temporaries(&self) -> &[Relation] {
        self.catalog.temporaries()
    }

    fn answer(&self, request: &Request) -> Option<Result<Answer, Error>> {
        self.threads
            .lock()
            .unwrap()
            .push(std::thread::current().id());
        self.catalog.answer(request)
    }
}

fn bind_reached(
    functions: &MemoryFunctions,
    statement: &Statement,
    text: &str,
    reached: usize,
) -> Result<repark_plan_logical::Statement, Error> {
    bind_watched(&crate::catalog(), functions, statement, text, reached)
}

fn bind_watched(
    relations: &(dyn RelationLookup + Sync),
    functions: &MemoryFunctions,
    statement: &Statement,
    text: &str,
    reached: usize,
) -> Result<repark_plan_logical::Statement, Error> {
    let views = ViewBodies::new();
    let settings = crate::settings();
    let inputs = Inputs {
        relations,
        context: &Context::spark(&["ice"]),
        views: &views,
        functions,
        dialect: &Toy,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    let bound = analyze_reached(statement, &inputs, reached)?;
    validate(&bound)?;
    Ok(bound)
}

#[test]
fn a_thousand_deep_statement_still_hops_and_binds_by_its_measured_depth() {
    let text = chain(1_000);
    let measured = with_depth(PLAN_NESTING_LIMIT, || {
        parse_measured(&text, &ParseOptions::default())
    })
    .unwrap()
    .unwrap();
    assert!(
        measured.depth >= 1_000,
        "the parser reached {}",
        measured.depth
    );
    let outcome = std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(move || {
            let functions = MemoryFunctions::new(vec![not()]).unwrap();
            let bound = bind_reached(&functions, &measured.statement, &text, measured.depth);
            bound.map(|statement| statement.to_text().map(|stored| stored.len()))
        })
        .unwrap()
        .join()
        .unwrap();
    assert!(outcome.unwrap().unwrap() > 1_000);
}

fn measured_at(depth: usize) -> (String, Measured) {
    (0..=depth)
        .map(|count| {
            let text = chain(count);
            let measured = parse_measured(&text, &ParseOptions::default()).unwrap();
            (text, measured)
        })
        .find(|(_, measured)| measured.depth == depth)
        .unwrap_or_else(|| panic!("no chain the parser measures at {depth}"))
}

fn read_on(depth: usize) -> Vec<ThreadId> {
    let (text, measured) = measured_at(depth);
    let watched = Watched {
        catalog: crate::catalog(),
        threads: Mutex::new(Vec::new()),
    };
    let functions = MemoryFunctions::new(vec![not()]).unwrap();
    bind_watched(
        &watched,
        &functions,
        &measured.statement,
        &text,
        measured.depth,
    )
    .unwrap();
    let threads = watched.threads.into_inner().unwrap();
    assert!(!threads.is_empty(), "{text} read no relation");
    threads
}

#[test]
fn analyze_binds_a_statement_measured_at_64_or_less_on_the_callers_thread_and_hops_past_it() {
    let caller = std::thread::current().id();
    let shallowest = parse_measured(&chain(0), &ParseOptions::default())
        .unwrap()
        .depth;
    for depth in [shallowest, CALLER_DEPTH] {
        let threads = read_on(depth);
        assert!(
            threads.iter().all(|thread| *thread == caller),
            "a statement measured at {depth} hopped"
        );
    }
    for depth in [CALLER_DEPTH + 1, 2 * CALLER_DEPTH] {
        let threads = read_on(depth);
        assert!(
            threads.iter().all(|thread| *thread != caller),
            "a statement measured at {depth} ran inline"
        );
    }
}
