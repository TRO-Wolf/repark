use std::collections::BTreeMap;

use repark_conf::keys::{DECLARED, PREFIXES, declaration};
use repark_conf::{Settings, Spark};
use repark_error::Error;
use repark_error::text::unescape;

const MEASURED: &str = include_str!("fixtures/settings.txt");

struct Measured {
    key: String,
    lines: Vec<Vec<String>>,
}

fn read_measured() -> Vec<Measured> {
    let mut found = Vec::new();
    let mut current: Option<Measured> = None;
    for line in MEASURED.lines() {
        let fields: Vec<String> = line
            .split('\t')
            .map(|field| unescape(field).expect("a well-formed escape"))
            .collect();
        match fields[0].as_str() {
            "setting" => {
                current = Some(Measured {
                    key: fields[1].clone(),
                    lines: Vec::new(),
                });
            }
            "end" => found.push(current.take().expect("an end line closes a setting")),
            _ => current
                .as_mut()
                .expect("a line inside a setting")
                .lines
                .push(fields),
        }
    }
    assert!(current.is_none());
    found
}

fn expect_outcome(key: &str, outcome: Result<String, Error>, expected: &[String]) {
    match (expected[0].as_str(), outcome) {
        ("value", Ok(value)) => assert_eq!(value, expected[1], "{key}"),
        ("error", Err(error)) => {
            assert_eq!(error.condition().name(), expected[1], "{key}");
            if expected.len() > 2 {
                let measured: BTreeMap<String, String> = expected[2..]
                    .iter()
                    .map(|pair| {
                        let (name, value) = pair.split_once('=').expect("name=value");
                        (name.to_string(), value.to_string())
                    })
                    .collect();
                let built: BTreeMap<String, String> = error
                    .parameters()
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect();
                assert_eq!(built, measured, "{key}");
            }
        }
        (kind, outcome) => panic!("{key}: measured {kind} {expected:?}, built {outcome:?}"),
    }
}

fn expect_default(key: &str, expected: &[String]) {
    let mut settings = Settings::new();
    settings.unset(key);
    let difference = declaration(key).and_then(|declared| declared.difference());
    match (difference, expected[0].as_str()) {
        (Some(difference), "value") => assert_eq!(difference.spark_default, expected[1], "{key}"),
        (Some(_) | None, _) => expect_outcome(key, settings.get(key), expected),
    }
}

#[test]
fn every_measured_setting_behaves_as_spark_did() {
    let measured = read_measured();
    assert_eq!(measured.len(), 45);
    for setting in &measured {
        let key = setting.key.as_str();
        let mut builder_value: Option<String> = None;
        for line in &setting.lines {
            match line[0].as_str() {
                "spark" => assert_eq!(line[1], "4.1.2"),
                "recorded" | "door" => {}
                "get" => match line[1].as_str() {
                    "machine" => {
                        let declared = declaration(key).expect("a machine default is declared");
                        assert!(
                            declared.difference().is_some(),
                            "{key} states its difference"
                        );
                    }
                    "builder" => builder_value = Some(line[2].clone()),
                    _ => expect_default(key, &line[1..]),
                },
                "set" => {
                    let mut settings = match &builder_value {
                        Some(value) => Settings::from_builder([(key, value.as_str())])
                            .expect("a builder value"),
                        None => Settings::new(),
                    };
                    if let Some(value) = &builder_value {
                        assert_eq!(settings.get(key).as_ref(), Ok(value), "{key}");
                    }
                    let outcome = settings.set(key, &line[1]).and_then(|()| settings.get(key));
                    expect_outcome(key, outcome, &line[2..]);
                }
                "unset" => {
                    if line[1] != "machine" {
                        expect_default(key, &line[1..]);
                    }
                }
                other => panic!("{key}: unknown line {other}"),
            }
        }
    }
}

#[test]
fn every_declared_key_and_prefix_was_measured_and_nothing_else_is_declared() {
    let measured: Vec<String> = read_measured()
        .into_iter()
        .map(|setting| setting.key)
        .collect();
    for declared in DECLARED {
        assert!(
            measured.iter().any(|key| key == declared.key()),
            "{} measured",
            declared.key()
        );
    }
    for prefix in PREFIXES {
        assert!(
            measured.iter().any(|key| key.starts_with(prefix.prefix)),
            "{} measured",
            prefix.prefix
        );
    }
    for key in &measured {
        let declared = declaration(key);
        let prefixed = PREFIXES.iter().any(|prefix| key.starts_with(prefix.prefix));
        let unknown = key == "spark.nope.key" || key == "SPARK.SQL.ANSI.ENABLED";
        assert!(
            declared.is_some() || prefixed || unknown,
            "{key} is declared"
        );
        assert!(!(unknown && declared.is_some()), "{key} stays undeclared");
    }
}

#[test]
fn a_default_equals_sparks_or_states_its_difference() {
    let measured = read_measured();
    for declared in DECLARED {
        let setting = measured
            .iter()
            .find(|setting| setting.key == declared.key());
        let get = setting.and_then(|setting| setting.lines.iter().find(|line| line[0] == "get"));
        let get = get.expect("a measured get");
        match (get[1].as_str(), declared.default_text()) {
            ("value", Some(default)) if default == get[2] => {
                assert!(declared.difference().is_none(), "{}", declared.key());
            }
            ("value", Some(_)) | ("machine", _) => {
                assert!(declared.difference().is_some(), "{}", declared.key());
            }
            ("error" | "builder", None) => {
                assert_eq!(declared.spark(), Spark::Undeclared, "{}", declared.key());
            }
            (kind, default) => panic!("{}: measured {kind}, declared {default:?}", declared.key()),
        }
    }
}
