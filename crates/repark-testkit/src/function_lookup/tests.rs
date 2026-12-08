use repark_error::Condition;
use repark_function_api::{FunctionId, FunctionLookup, Origin};

use super::{MemoryFunctions, cases, run_suite, suite_declarations};

#[test]
fn the_memory_lookup_passes_the_lookup_suite() {
    let lookup = MemoryFunctions::new(suite_declarations().unwrap()).unwrap();
    let problems = run_suite(&lookup);
    assert!(problems.is_empty(), "{problems:#?}");
    assert_eq!(cases().len(), 16);
}

#[test]
fn a_built_in_comes_before_a_session_function_of_the_same_name() {
    let lookup = MemoryFunctions::new(suite_declarations().unwrap()).unwrap();
    let found: Vec<String> = lookup
        .candidates("upper")
        .iter()
        .map(|declaration| declaration.id().to_string())
        .collect();
    assert_eq!(found, vec!["builtin.upper", "session#1.upper"]);
    let session = FunctionId::new(Origin::Session(1), "upper").unwrap();
    assert_eq!(
        lookup.by_id(&session).map(|d| d.id().clone()),
        Some(session)
    );
}

#[test]
fn the_memory_lookup_refuses_an_id_declared_twice() {
    let mut declarations = suite_declarations().unwrap();
    declarations.extend(suite_declarations().unwrap());
    let error = MemoryFunctions::new(declarations).err().unwrap();
    assert_eq!(error.condition(), Condition::ReparkFunctionInvalid);
}
