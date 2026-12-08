use repark_error::Condition;
use repark_function_api::{FunctionLookup, Written};
use repark_testkit::function_lookup::run_suite;

use crate::assembled::Assembled;

#[test]
fn the_assembled_lookup_passes_the_lookup_suite() {
    let lookup = Assembled::new();
    let problems = run_suite(&lookup);
    assert!(problems.is_empty(), "{problems:#?}");
}

#[test]
fn a_name_not_yet_declared_is_refused_as_not_yet_supported() {
    let lookup = Assembled::new();
    let (name, family) = lookup
        .missing()
        .iter()
        .next()
        .map(|(name, family)| (name.clone(), family.clone()))
        .expect("a name not yet declared");
    let Err(error) = lookup.resolve(&name.to_uppercase(), &[Written::Positional]) else {
        panic!("{name} resolved")
    };
    assert_eq!(error.condition(), Condition::ReparkNotSupportedYet);
    assert!(error.message().contains(&format!("the function {name}")));
    assert!(error.message().contains(&format!("repark-fn-{family}")));
    for name in lookup.missing().keys() {
        let Err(error) = lookup.resolve(name, &[]) else {
            panic!("{name} resolved")
        };
        assert_eq!(
            error.condition(),
            Condition::ReparkNotSupportedYet,
            "{name}"
        );
    }
}

#[test]
fn a_name_outside_spark_registry_is_spark_unresolved_routine() {
    let lookup = Assembled::new();
    let Err(error) = lookup.resolve("no_such_function", &[Written::Positional]) else {
        panic!("no_such_function resolved")
    };
    assert_eq!(error.condition(), Condition::UnresolvedRoutine);
}
