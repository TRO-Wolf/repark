mod oracle;

use std::collections::BTreeSet;
use std::path::PathBuf;

use repark_error::text::{print_value, read_value};
use repark_plan_spec::Statement;

use super::{
    same_plan, same_plan_ignoring_positions, same_printed, same_printed_ignoring_positions,
};
use oracle::{Piece, Seeds, mutate, path_at, scan, shift_origins};

fn golden_plans() -> Vec<(String, String)> {
    let dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../repark-plan-spec/tests/golden/plans");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    files.sort();
    files
        .iter()
        .step_by(2)
        .take(30)
        .map(|path| {
            let text = std::fs::read_to_string(path).unwrap();
            let plan = text.split_once("\n\n").unwrap().1.to_string();
            (
                path.file_stem().unwrap().to_string_lossy().into_owned(),
                plan,
            )
        })
        .collect()
}

fn statement(text: &str) -> Statement {
    read_value::<Statement>(text).unwrap_or_else(|e| panic!("{e:?}"))
}

#[test]
fn a_seeded_change_at_a_random_depth_is_found_at_its_path_in_thirty_golden_plans() {
    let plans = golden_plans();
    assert_eq!(plans.len(), 30);
    let mut depths = BTreeSet::new();
    for (index, (name, text)) in plans.iter().enumerate() {
        let original = statement(text);
        let printed = print_value(&original).expect("a stored text");
        let pieces = scan(&printed);
        let mut seeds = Seeds::new(u64::try_from(index).unwrap() + 1);
        let (target, changed) = mutate(&printed, &pieces, &mut seeds, |candidate| {
            read_value::<Statement>(candidate).is_ok()
        })
        .unwrap_or_else(|| panic!("{name}: no change reads back"));
        let changed_plan = statement(&changed);
        let expected_path = path_at(&pieces, target);
        depths.insert(expected_path.matches('/').count());
        let difference = same_plan(&original, &changed_plan).unwrap_err();
        assert_eq!(difference.path(), expected_path, "{name}: {difference}");
        let found = scan(&changed)[target].text.clone();
        assert!(
            difference.found() == found || difference.found().contains('z'),
            "{name}: {difference} vs {found}"
        );
        let ignoring = same_plan_ignoring_positions(&original, &changed_plan).unwrap_err();
        assert_eq!(ignoring.path(), expected_path, "{name}");
        same_plan(&original, &statement(&printed)).unwrap();
    }
    assert!(depths.len() >= 5, "seeded depths {depths:?}");
}

#[test]
fn plans_that_differ_only_in_positions_match_only_when_positions_are_ignored() {
    for (name, text) in golden_plans() {
        let original = statement(&text);
        let shifted = statement(&shift_origins(
            &print_value(&original).expect("a stored text"),
        ));
        let difference = same_plan(&original, &shifted).unwrap_err();
        assert!(
            difference.expected().starts_with('@'),
            "{name}: {difference}"
        );
        same_plan_ignoring_positions(&original, &shifted).unwrap_or_else(|e| panic!("{name}: {e}"));
    }
}

#[test]
fn a_different_node_kind_with_the_same_fields_is_found() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../repark-plan-spec/tests/golden/plans/20-limit-zero.txt");
    let plan = std::fs::read_to_string(path)
        .unwrap()
        .split_once("\n\n")
        .unwrap()
        .1
        .to_string();
    let printed = print_value(&statement(&plan)).expect("a stored text");
    let offset = statement(&printed.replacen("(Limit ", "(Offset ", 1));
    let tail = statement(&printed.replacen("(Limit ", "(Tail ", 1));
    let pieces: Vec<Piece> = scan(&printed);
    let at = pieces
        .iter()
        .position(|piece| piece.text == "(Limit")
        .unwrap();
    let difference = same_plan(&offset, &tail).unwrap_err();
    assert_eq!(difference.path(), path_at(&pieces, at));
    assert_eq!(difference.expected(), "kind Offset");
    assert_eq!(difference.found(), "kind Tail");
    assert!(same_plan_ignoring_positions(&offset, &tail).is_err());
}

#[test]
fn each_matcher_ignores_exactly_what_its_name_says() {
    let span = "(Kind @0-4/1:0 :value 1)";
    let moved = "(Kind @3-7/2:1 :value 1)";
    assert_eq!(same_printed(span, moved).unwrap_err().path(), "Kind");
    same_printed_ignoring_positions(span, moved).unwrap();
    let call = "(Kind @call \"f\" \"a\" :value 1)";
    let other_call = "(Kind @call \"f\" \"b\" :value 1)";
    assert!(same_printed_ignoring_positions(call, other_call).is_err());
    assert!(same_printed_ignoring_positions(span, call).is_err());
    let planned = "(Kind @0-4/1:0 #3 :value 1)";
    let replanned = "(Kind @0-4/1:0 #4 :value 1)";
    assert!(same_printed_ignoring_positions(planned, replanned).is_err());
    let other_kind = "(Other @0-4/1:0 :value 1)";
    let difference = same_printed_ignoring_positions(span, other_kind).unwrap_err();
    assert_eq!((difference.path(), difference.found()), ("", "kind Other"));
}

#[test]
fn a_difference_inside_a_list_names_the_element() {
    let left = "(Kind @0-4/1:0 :items [(Item @0-0/1:0 :v 1) (Item @1-1/1:1 :v 2)])";
    let right = "(Kind @0-4/1:0 :items [(Item @0-0/1:0 :v 1) (Item @1-1/1:1 :v 3)])";
    let difference = same_printed(left, right).unwrap_err();
    assert_eq!(difference.path(), "Kind.items[1]/Item.v");
    assert_eq!((difference.expected(), difference.found()), ("2", "3"));
    assert!(difference.to_string().contains("Kind.items[1]/Item.v"));
}
