use repark_error::Condition;

use super::{FunctionId, MAX_NAME, Origin};

#[test]
fn an_id_displays_its_origin_and_name_for_explain() {
    for (origin, name, text) in [
        (Origin::Builtin, "abs", "builtin.abs"),
        (Origin::Builtin, "+", "builtin.`+`"),
        (Origin::Builtin, "try_to_number", "builtin.try_to_number"),
        (Origin::Session(7), "my fn`x", "session#7.`my fn``x`"),
        (
            Origin::Session(u64::MAX),
            "f.g",
            "session#18446744073709551615.`f.g`",
        ),
    ] {
        let id = FunctionId::new(origin, name).unwrap();
        assert_eq!(id.to_string(), text);
        assert_eq!(id.origin(), origin);
        assert_eq!(id.name(), name);
    }
}

#[test]
fn ids_are_equal_by_origin_and_name_only() {
    let builtin = FunctionId::builtin("upper").unwrap();
    assert_eq!(builtin, FunctionId::new(Origin::Builtin, "upper").unwrap());
    assert_ne!(
        builtin,
        FunctionId::new(Origin::Session(1), "upper").unwrap()
    );
    assert_ne!(
        FunctionId::new(Origin::Session(1), "f").unwrap(),
        FunctionId::new(Origin::Session(2), "f").unwrap()
    );
}

#[test]
fn a_name_is_lower_case_and_free_of_control_characters() {
    for name in ["", "Abs", "a\tb", "a\nb"] {
        assert_eq!(
            FunctionId::builtin(name).unwrap_err().condition(),
            Condition::ReparkFunctionInvalid,
            "{name:?}"
        );
    }
    assert!(FunctionId::builtin(&"x".repeat(MAX_NAME)).is_ok());
    assert!(FunctionId::builtin(&"x".repeat(MAX_NAME + 1)).is_err());
}
