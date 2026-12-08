use std::process::Command;
use std::time::{Duration, Instant};

use repark_types::{
    ArrayValue, CharLength, CharValue, DataType, Equality, Field, MAX_CHAR_LENGTH, MapValue,
    Scalar, StructValue,
};

const PROBE: &str = "REPARK_TYPES_COST_PROBE";
const MB: u64 = 1024;

fn peak_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|rest| rest.trim().trim_end_matches("kB").trim().parse().ok())
        .unwrap_or(0)
}

fn chain(depth: usize, structs: bool) -> (DataType, Scalar) {
    let mut data_type = DataType::Integer;
    let mut value = Scalar::Integer(1);
    for _ in 0..depth {
        if structs {
            let field = Field::new("f", data_type.clone(), false);
            let built = StructValue::new(vec![field.clone()], vec![value]).expect("struct");
            data_type = DataType::Struct(vec![field]);
            value = Scalar::Struct(built);
        } else {
            let built = ArrayValue::new(data_type.clone(), false, vec![value]).expect("array");
            data_type = DataType::array(data_type, false);
            value = Scalar::Array(built);
        }
    }
    (data_type, value)
}

fn run_chain(depth: usize, structs: bool) {
    let (data_type, value) = chain(depth, structs);
    let (_, other) = chain(depth, structs);
    assert!(value.sql().len() > depth);
    let copy = value.clone();
    assert!(copy.is_identical(&value) && other.is_identical(&value));
    assert_eq!(copy.equal_to(&other), Equality::Equal);
    assert_eq!(copy.equal_null_safe(&value), Equality::Equal);
    assert_eq!(copy.same_group(&other), Equality::Equal);
    drop((copy, other, value, data_type));
}

fn run_map(entries: i32) {
    let build = |reversed: bool| {
        let mut items: Vec<(Scalar, Scalar)> = (0..entries)
            .map(|i| (Scalar::Integer(i), Scalar::Integer(i)))
            .collect();
        if reversed {
            items.reverse();
        }
        Scalar::Map(MapValue::new(DataType::Integer, DataType::Integer, false, items).expect("map"))
    };
    assert_eq!(build(false).same_group(&build(true)), Equality::Equal);
}

fn run_char() {
    let length = CharLength::new(u64::from(MAX_CHAR_LENGTH)).expect("length");
    let value = Scalar::Char(CharValue::char("a", length).expect("char"));
    assert_eq!(value.sql(), "CAST('a' AS CHAR(2147483647))");
    assert!(value.is_identical(&value.clone()));
}

#[test]
fn cost_probe() {
    let Ok(spec) = std::env::var(PROBE) else {
        return;
    };
    let started = Instant::now();
    match spec.split_once(':') {
        Some(("array", depth)) => run_chain(depth.parse().expect("depth"), false),
        Some(("struct", depth)) => run_chain(depth.parse().expect("depth"), true),
        Some(("map", entries)) => run_map(entries.parse().expect("entries")),
        Some(("char", _)) => run_char(),
        other => panic!("unknown probe {other:?}"),
    }
    println!("COST {} {}", started.elapsed().as_micros(), peak_kb());
}

fn measure(spec: &str) -> (f64, u64) {
    let output = Command::new(std::env::current_exe().expect("the test binary"))
        .args([
            "cost::cost_probe",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(PROBE, spec)
        .output()
        .expect("the probe runs");
    let text = String::from_utf8_lossy(&output.stdout);
    let line = text
        .lines()
        .find_map(|line| line.split("COST ").nth(1))
        .unwrap_or_else(|| panic!("{spec}: no cost line in {text}"));
    let mut parts = line
        .split_whitespace()
        .take(2)
        .map(|p| p.parse::<u64>().expect("a number"));
    let micros = parts.next().unwrap_or(u64::MAX);
    let kb = parts.next().unwrap_or(u64::MAX);
    (Duration::from_micros(micros).as_secs_f64(), kb)
}

#[test]
fn value_chains_of_5000_and_16000_levels_stay_under_100_mb_and_one_second() {
    for spec in ["array:5000", "array:16000", "struct:5000", "struct:16000"] {
        let (seconds, kb) = measure(spec);
        eprintln!("{spec}: {seconds:.3} s, peak {} MB", kb / MB);
        assert!(seconds < 1.0, "{spec} took {seconds} s");
        assert!(kb < 100 * MB, "{spec} peaked at {kb} kB");
    }
}

#[test]
fn a_char_of_the_largest_length_holds_no_padding() {
    let (seconds, kb) = measure("char:");
    assert!(seconds < 1.0 && kb < 100 * MB, "{seconds} s, {kb} kB");
}

#[test]
fn the_duplicate_key_check_and_map_grouping_are_not_quadratic() {
    let (seconds, kb) = measure("map:100000");
    eprintln!(
        "map of 100,000 entries: {seconds:.3} s, peak {} MB",
        kb / MB
    );
    assert!(seconds < 2.0 && kb < 200 * MB, "{seconds} s, {kb} kB");
}

#[test]
fn a_type_built_from_shared_parts_is_walked_once_per_part() {
    let mut shared = DataType::Integer;
    for _ in 0..64 {
        shared = DataType::Struct(vec![
            Field::new("a", shared.clone(), true),
            Field::new("b", shared, true),
        ]);
    }
    let started = Instant::now();
    assert_eq!(shared.nesting(), 64);
    let null = Scalar::Null(shared.clone());
    assert_eq!(null.equal_to(&null.clone()), Equality::Unknown);
    assert_eq!(null.same_group(&null.clone()), Equality::Equal);
    assert!(null.is_identical(&null.clone()));
    let empty = ArrayValue::new(shared, true, Vec::new()).expect("an empty array");
    assert_eq!(Scalar::Array(empty).data_type().nesting(), 65);
    assert!(started.elapsed() < Duration::from_secs(1));
}
