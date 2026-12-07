mod coverage;
mod generate;
mod limit;
mod mutate;
mod support;

use std::collections::BTreeSet;

use repark_plan_logical::{Explain, Invariant, Statement, explain, validate};

use generate::{Gen, statements};

const VALID: usize = 5_000;
const BROKEN: usize = 1_000;

fn round_trip_chunk(seed: u64) -> BTreeSet<&'static str> {
    let mut kinds = BTreeSet::new();
    for (index, statement) in statements(VALID, seed).into_iter().enumerate() {
        if let Err(error) = validate(&statement) {
            panic!(
                "plan {seed}/{index} was rejected: {}\n{statement:?}",
                error.message()
            );
        }
        let text = statement.to_text().unwrap();
        assert_eq!(
            text,
            statement.to_text().unwrap(),
            "plan {seed}/{index}: the text changed"
        );
        let back =
            Statement::from_text(&text).unwrap_or_else(|e| panic!("{text}\n{}", e.message()));
        assert!(
            back == statement,
            "plan {seed}/{index} read back unequal:\n{text}"
        );
        validate(&back).unwrap();
        for types in [false, true] {
            let options = Explain { types };
            let first = explain(&statement, options).unwrap();
            assert_eq!(
                first,
                explain(&back, options).unwrap(),
                "plan {seed}/{index}: EXPLAIN changed"
            );
        }
        coverage::record(&statement, &mut kinds);
    }
    kinds
}

#[test]
fn generated_plans_validate_and_round_trip_seed_0() {
    coverage::check(&round_trip_chunk(0));
}

#[test]
fn generated_plans_validate_and_round_trip_seed_1() {
    coverage::check(&round_trip_chunk(1));
}

#[test]
fn generated_plans_validate_and_round_trip_seed_2() {
    coverage::check(&round_trip_chunk(2));
}

#[test]
fn generated_plans_validate_and_round_trip_seed_3() {
    coverage::check(&round_trip_chunk(3));
}

fn broken(invariant: Invariant) {
    let (_, mutator) = mutate::mutators()
        .into_iter()
        .find(|(wanted, _)| *wanted == invariant)
        .unwrap();
    let mut rejected = 0usize;
    let mut tried = 0u64;
    while rejected < BROKEN {
        tried += 1;
        assert!(
            tried < 50_000,
            "only {rejected} broken plans for {invariant:?}"
        );
        let mut generator = Gen::new(
            tried
                .wrapping_mul(7_919)
                .wrapping_add(u64::from(invariant.number())),
        );
        let mut statement = generator.statement(1 + usize::try_from(tried % 4).unwrap());
        if !mutator(&mut statement, &mut generator) {
            continue;
        }
        let error = validate(&statement).err().unwrap_or_else(|| {
            panic!("a broken plan for {invariant:?} was accepted:\n{statement:?}")
        });
        assert_eq!(
            Invariant::of(&error),
            Some(invariant),
            "broken for {invariant:?}, rejected as: {}",
            error.message()
        );
        if invariant == Invariant::Depth {
            assert!(error.message().contains("4096"), "{}", error.message());
            mutate::unwind(statement);
        }
        rejected += 1;
    }
}

#[test]
fn a_second_producer_or_an_unseen_column_is_rejected_as_invariant_2() {
    broken(Invariant::OneProducer);
}

#[test]
fn a_type_or_nullability_that_disagrees_is_rejected_as_invariant_3() {
    broken(Invariant::Types);
}

#[test]
fn a_wrong_depth_or_correlation_list_is_rejected_as_invariant_4() {
    broken(Invariant::Correlation);
}

#[test]
fn a_row_change_without_its_row_identifier_is_rejected_as_invariant_5() {
    broken(Invariant::RowChange);
}

#[test]
fn a_table_field_that_does_not_exist_is_rejected_as_invariant_6() {
    broken(Invariant::ByReference);
}

#[test]
fn an_output_naming_an_unseen_id_is_rejected_as_invariant_8() {
    broken(Invariant::OutputNames);
}

#[test]
fn a_plan_past_the_limit_is_rejected_as_invariant_10() {
    broken(Invariant::Depth);
}

fn atoms(text: &str) -> Vec<(usize, usize)> {
    let chars: Vec<char> = text.chars().collect();
    let mut found = Vec::new();
    let mut at = 0;
    while at < chars.len() {
        let character = chars[at];
        if character == '"' {
            let start = at;
            at += 1;
            while at < chars.len() && chars[at] != '"' {
                at += if chars[at] == '\\' { 2 } else { 1 };
            }
            found.push((start, at + 1));
            at += 1;
        } else if character.is_whitespace() || "()[]".contains(character) {
            at += 1;
        } else {
            let start = at;
            while at < chars.len() && !chars[at].is_whitespace() && !"()[]\"".contains(chars[at]) {
                at += 1;
            }
            found.push((start, at));
        }
    }
    found
}

fn altered(atom: &str) -> Option<String> {
    if atom.starts_with(':') {
        return None;
    }
    if atom == "true" {
        return Some("false".to_string());
    }
    if atom == "false" {
        return Some("true".to_string());
    }
    if let Some(stripped) = atom.strip_suffix('"') {
        return Some(format!("{stripped}z\""));
    }
    let last = atom.chars().last()?;
    let digit = last.to_digit(10)?;
    let mut changed: String = atom.chars().take(atom.chars().count() - 1).collect();
    changed.push(char::from_digit((digit + 1) % 10, 10)?);
    Some(changed)
}

#[test]
fn one_changed_value_makes_an_unequal_plan() {
    let mut compared = 0usize;
    for statement in statements(400, 9) {
        let text = statement.to_text().unwrap();
        let chars: Vec<char> = text.chars().collect();
        for (start, end) in atoms(&text) {
            let atom: String = chars[start..end].iter().collect();
            let Some(changed) = altered(&atom) else {
                continue;
            };
            let mut variant: String = chars[..start].iter().collect();
            variant.push_str(&changed);
            variant.extend(chars[end..].iter());
            let Ok(back) = Statement::from_text(&variant) else {
                continue;
            };
            if back.to_text().ok().as_deref() == Some(text.as_str()) {
                continue;
            }
            compared += 1;
            assert!(
                back != statement,
                "changing {atom} to {changed} left the plan equal:\n{text}"
            );
        }
    }
    assert!(compared > 20_000, "{compared}");
}

#[test]
fn damaged_texts_are_refused_or_read_and_never_panic() {
    let mut refused = 0usize;
    let mut rng = support::Rng::new(41);
    for statement in statements(300, 11) {
        let text = statement.to_text().unwrap();
        let chars: Vec<char> = text.chars().collect();
        for _ in 0..40 {
            let at = rng.below(chars.len());
            let mut damaged: String = chars[..at].iter().collect();
            match rng.below(4) {
                0 => damaged.extend(chars[at + 1..].iter()),
                1 => {
                    damaged.push(['(', ')', '[', ']', '"', '#', '-', ' '][rng.below(8)]);
                    damaged.extend(chars[at..].iter());
                }
                2 => {
                    damaged.push_str("99999999999999999999999");
                    damaged.extend(chars[at + 1..].iter());
                }
                _ => {}
            }
            match Statement::from_text(&damaged) {
                Ok(back) => {
                    let _ = validate(&back);
                    let _ = explain(&back, Explain::default());
                }
                Err(_) => refused += 1,
            }
        }
    }
    assert!(refused > 5_000, "{refused}");
}
