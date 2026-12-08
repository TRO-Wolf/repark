use std::collections::HashMap;

use super::*;

const JAVA_FOLD: &str = include_str!("../../tests/fixtures/java_fold.tsv");
const LCASE_KEYS: &str = include_str!("../../tests/fixtures/lcase_keys.tsv");

fn code_points(text: &str) -> String {
    text.split(' ')
        .filter_map(|code| code.parse::<u32>().ok())
        .filter_map(char::from_u32)
        .collect()
}

fn measured(table: &str) -> HashMap<char, String> {
    table
        .lines()
        .skip(1)
        .filter_map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            let code = fields.get(4)?.parse::<u32>().ok()?;
            Some((char::from_u32(code)?, code_points(fields.get(5)?)))
        })
        .collect()
}

#[test]
fn every_code_point_folds_as_the_jvm_spark_runs_on() {
    let java = measured(JAVA_FOLD);
    assert_eq!(java.len(), 1416);
    let mut differ = Vec::new();
    for c in (0..=0x10_ffff).filter_map(char::from_u32) {
        let expected = java.get(&c).cloned().unwrap_or_else(|| c.to_string());
        if java_fold(c).to_string() != expected {
            differ.push(format!("{:x}", u32::from(c)));
        }
    }
    assert!(differ.is_empty(), "{} differ: {:?}", differ.len(), differ);
}

#[test]
fn every_code_point_lowercases_as_utf8_lcase_does() {
    let spark = measured(LCASE_KEYS);
    assert_eq!(spark.len(), 1461);
    let mut differ = Vec::new();
    for c in (0..=0x10_ffff).filter_map(char::from_u32) {
        let expected = spark.get(&c).cloned().unwrap_or_else(|| c.to_string());
        if lowercase_key(&c.to_string()) != expected {
            differ.push(format!("{:x}", u32::from(c)));
        }
    }
    assert!(differ.is_empty(), "{} differ: {:?}", differ.len(), differ);
}

#[test]
fn java_compares_utf16_lengths_first() {
    assert!(equals_ignore_case("\u{131}", "I"));
    assert!(equals_ignore_case("\u{130}", "i"));
    assert!(!equals_ignore_case("\u{df}", "SS"));
    assert!(equals_ignore_case("\u{10400}", "\u{10428}"));
    assert!(!equals_ignore_case("\u{10400}", "ab"));
    assert!(!equals_ignore_case("a", "ab"));
}

#[test]
fn spark_upper_folds_the_two_letters_that_reach_ascii() {
    assert_eq!(spark_upper("\u{131}nt"), "INT");
    assert_eq!(spark_upper("a\u{17f}"), "AS");
    assert_eq!(spark_upper("\u{e9}"), "\u{e9}");
}
