use repark_analyzer::Identifiers;

pub struct SparkIdentifiers;

fn upper(character: char) -> String {
    character.to_uppercase().collect()
}

fn lower(character: char) -> String {
    character.to_lowercase().collect()
}

pub(crate) fn same_ignoring_case(written: &str, declared: &str) -> bool {
    written.chars().count() == declared.chars().count()
        && written.chars().zip(declared.chars()).all(|(left, right)| {
            left == right || upper(left) == upper(right) || lower(left) == lower(right)
        })
}

impl Identifiers for SparkIdentifiers {
    fn same(&self, written: &str, declared: &str, case_sensitive: bool) -> bool {
        if case_sensitive {
            written == declared
        } else {
            same_ignoring_case(written, declared)
        }
    }
}
