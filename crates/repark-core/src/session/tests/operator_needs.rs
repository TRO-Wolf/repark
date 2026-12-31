use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;

use crate::ReparkSession;

pub(super) enum Needs {
    Leaf,
    Stated([&'static str; 3]),
    Inherited(&'static str, [&'static str; 3]),
}

pub(super) enum Reach {
    Held,
    NotHeld(&'static str),
}

const INHERITED: &str = "";

const VENDORED: &str = "vendored Iceberg integration, changed only through the vendor registry; \
     it runs in a write's own first pass, which no later pass replans";

const BY_HAND: &str = "built and executed by the write itself; no pass of an optimizer plans it";

const DOORS: &str = "made only by the Spark door's own planning, which this crate's session does \
     not run; the door's tests hold it";

const COOPERATIVE_LEAF: &str = "a later pass puts a round-robin between DataFusion's cooperative \
     wrapper and this leaf, so a held plan of it does not keep its text; the stored rows stay equal";

pub(super) const OPERATORS: &[(&str, &str, Needs, Reach)] = &[
    (
        "NljBuildSideExec",
        "crates/repark-core/src/nlj_build_reset.rs",
        Needs::Stated([
            "vec![Distribution::SinglePartition]",
            "vec![false]",
            "vec![true]",
        ]),
        Reach::Held,
    ),
    (
        "ParallelWindowExec",
        "crates/repark-core/src/parallel_window/exec.rs",
        Needs::Stated([
            "matchself.input_order{InputOrder::Single=>vec![Distribution::SinglePartition],\
             InputOrder::PartitionIndex=>vec![Distribution::UnspecifiedDistribution],}",
            "vec![false]",
            "vec![self.input_order==InputOrder::Single]",
        ]),
        Reach::Held,
    ),
    (
        "ParallelProjectionExec",
        "crates/repark-core/src/parallel_window/projection.rs",
        Needs::Stated([
            "vec![Distribution::UnspecifiedDistribution]",
            "vec![false]",
            "vec![true]",
        ]),
        Reach::Held,
    ),
    (
        "UnpivotExec",
        "crates/repark-core/src/stack/exec.rs",
        Needs::Stated([
            "vec![Distribution::UnspecifiedDistribution]",
            "vec![true]",
            "vec![false]",
        ]),
        Reach::Held,
    ),
    (
        "ListedOnlyExec",
        "crates/repark-core/src/spark_nullable/partition.rs",
        Needs::Stated([
            "vec![Distribution::UnspecifiedDistribution]",
            "vec![false]",
            "vec![false]",
        ]),
        Reach::Held,
    ),
    (
        "TailSourceExec",
        "crates/repark-core/src/text_partition_fallback.rs",
        Needs::Leaf,
        Reach::NotHeld(
            "built and executed by the text write's partition fallback; no pass of an optimizer \
             plans it",
        ),
    ),
    (
        "SealedPlanExec",
        "crates/repark-core/src/session/temp_views/sealed.rs",
        Needs::Leaf,
        Reach::NotHeld(DOORS),
    ),
    (
        "LazyCacheExec",
        "crates/repark-core/src/session/temp_views/lazy_cache.rs",
        Needs::Leaf,
        Reach::Held,
    ),
    (
        "SealedSkippingLimitExec",
        "crates/repark-core/src/session/df_guards/skipping_limit.rs",
        Needs::Leaf,
        Reach::NotHeld(
            "exists only while SkipSafeEnforceSorting runs; the rule self-check holds that rule \
             over a skipping limit",
        ),
    ),
    (
        "RowInputExec",
        "crates/repark-iceberg/src/write/row_level.rs",
        Needs::Stated([
            "vec![Distribution::UnspecifiedDistribution;self.inputs.len()]",
            "vec![true;self.inputs.len()]",
            "vec![false;self.inputs.len()]",
        ]),
        Reach::NotHeld(BY_HAND),
    ),
    (
        "IcebergPartitionWriteExec",
        "crates/repark-iceberg/src/write/partition_write.rs",
        Needs::Stated([
            "vec![Distribution::UnspecifiedDistribution]",
            "vec![false]",
            "vec![true;self.children().len()]",
        ]),
        Reach::NotHeld(BY_HAND),
    ),
    (
        "TargetScanExec",
        "crates/repark-iceberg/src/write/merge/target_table.rs",
        Needs::Leaf,
        Reach::NotHeld(
            "made inside a MERGE's own planning, which only the doors start; this crate's session \
             has no MERGE",
        ),
    ),
    (
        "HeldSourceExec",
        "crates/repark-iceberg/src/write/merge/source_hold.rs",
        Needs::Leaf,
        Reach::NotHeld(
            "made inside a MERGE's own planning, which only the doors start; this crate's session \
             has no MERGE",
        ),
    ),
    (
        "HeldConformExec",
        "crates/repark-iceberg/src/catalog/session_tables/conform.rs",
        Needs::Inherited(
            "a per-partition relabel that a table scan makes before DataFusion's rules, so every \
             pass applies the same defaults to it",
            [INHERITED, INHERITED, INHERITED],
        ),
        Reach::NotHeld(DOORS),
    ),
    (
        "PostgresScanExec",
        "crates/repark-connect/src/provider/scan.rs",
        Needs::Leaf,
        Reach::NotHeld("reads a Postgres server, which no test of this crate starts"),
    ),
    (
        "IcebergWriteExec",
        "vendor/iceberg-rust/crates/integrations/datafusion/src/physical_plan/write.rs",
        Needs::Stated([
            "vec![self.input_distribution.clone()]",
            "vec![false]",
            "vec![true;self.children().len()]",
        ]),
        Reach::Held,
    ),
    (
        "IcebergCommitExec",
        "vendor/iceberg-rust/crates/integrations/datafusion/src/physical_plan/commit.rs",
        Needs::Inherited(
            VENDORED,
            [
                "vec![datafusion::physical_plan::Distribution::SinglePartition;self.children().len()]",
                "vec![false]",
                INHERITED,
            ],
        ),
        Reach::Held,
    ),
    (
        "UuidTextToBytesExec",
        "vendor/iceberg-rust/crates/integrations/datafusion/src/table/uuid_text.rs",
        Needs::Inherited(VENDORED, [INHERITED, INHERITED, INHERITED]),
        Reach::Held,
    ),
    (
        "IcebergTableScan",
        "vendor/iceberg-rust/crates/integrations/datafusion/src/physical_plan/scan.rs",
        Needs::Leaf,
        Reach::Held,
    ),
    (
        "IcebergMetadataScan",
        "vendor/iceberg-rust/crates/integrations/datafusion/src/physical_plan/metadata_scan.rs",
        Needs::Leaf,
        Reach::Held,
    ),
    (
        "IcebergDeleteExec",
        "vendor/iceberg-rust/crates/integrations/datafusion/src/physical_plan/delete.rs",
        Needs::Leaf,
        Reach::NotHeld(COOPERATIVE_LEAF),
    ),
    (
        "IcebergUpdateExec",
        "vendor/iceberg-rust/crates/integrations/datafusion/src/physical_plan/update.rs",
        Needs::Leaf,
        Reach::NotHeld(COOPERATIVE_LEAF),
    ),
];

pub(super) const RULES: &[(&str, &str, &str)] = &[
    (
        "NljBuildSideReset",
        "crates/repark-core/src/nlj_build_reset.rs",
        "nlj_build_side_reset",
    ),
    (
        "ParallelWindowRule",
        "crates/repark-core/src/parallel_window/rule.rs",
        "parallel_window",
    ),
    (
        "ParallelProjectionRule",
        "crates/repark-core/src/parallel_window/projection.rs",
        "parallel_projection",
    ),
    (
        "KeysAloneKeepTheirLimit",
        "crates/repark-core/src/session/df_guards/aggregate_limit.rs",
        "keys_alone_keep_their_limit",
    ),
    (
        "SkipSafeEnforceSorting",
        "crates/repark-core/src/session/df_guards/skipping_limit.rs",
        "EnforceSorting",
    ),
    (
        "TryCastSafeSanityCheck",
        "crates/repark-core/src/session/df_guards/skipping_limit.rs",
        "SanityCheckPlan",
    ),
];

const STATEMENTS: [&str; 3] = [
    "fn required_input_distribution",
    "fn benefits_from_input_partitioning",
    "fn maintains_input_order",
];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn sources() -> Vec<(String, String)> {
    let root = root();
    let mut starts: Vec<PathBuf> = std::fs::read_dir(root.join("crates"))
        .unwrap_or_else(|error| panic!("crates: {error}"))
        .map(|entry| {
            entry
                .unwrap_or_else(|error| panic!("crates: {error}"))
                .path()
                .join("src")
        })
        .filter(|path| path.is_dir())
        .collect();
    starts.push(root.join("vendor/iceberg-rust/crates/integrations/datafusion/src"));
    let mut found = Vec::new();
    while let Some(path) = starts.pop() {
        if path.is_dir() {
            if path.file_name().is_some_and(|name| name == "tests") {
                continue;
            }
            for entry in std::fs::read_dir(&path).unwrap_or_else(|error| panic!("{error}")) {
                starts.push(entry.unwrap_or_else(|error| panic!("{error}")).path());
            }
            continue;
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        let is_test = name == "tests.rs" || name.ends_with("_tests.rs");
        if path.extension().is_none_or(|extension| extension != "rs") || is_test {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{error}"));
        let relative = path
            .strip_prefix(&root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        found.push((relative, without_test_modules(&text)));
    }
    found
}

fn block_end(bytes: &[u8], open: usize) -> usize {
    let mut depth = 0_usize;
    let mut at = open;
    while at < bytes.len() {
        match bytes[at] {
            b'"' => {
                at += 1;
                while at < bytes.len() && bytes[at] != b'"' {
                    at += if bytes[at] == b'\\' { 2 } else { 1 };
                }
            }
            b'\'' if at + 2 < bytes.len() && bytes[at + 2] == b'\'' => at += 2,
            b'\'' if at + 1 < bytes.len() && bytes[at + 1] == b'\\' => {
                at += 2;
                while at < bytes.len() && bytes[at] != b'\'' {
                    at += 1;
                }
            }
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return at + 1;
                }
            }
            _ => {}
        }
        at += 1;
    }
    bytes.len()
}

fn without_test_modules(text: &str) -> String {
    let mut kept = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("#[cfg(test)]") {
        let after = &rest[at..];
        let line_end = after.find('\n').map_or(after.len(), |end| end + 1);
        let next = after[line_end..].trim_start();
        if !next.starts_with("mod ") || !next.split('\n').next().unwrap_or_default().contains('{') {
            kept.push_str(&rest[..at + line_end]);
            rest = &rest[at + line_end..];
            continue;
        }
        kept.push_str(&rest[..at]);
        let open = at + after.find('{').unwrap_or(0);
        let end = block_end(rest.as_bytes(), open);
        rest = &rest[end..];
    }
    kept.push_str(rest);
    kept
}

fn impls(text: &str, trait_name: &str) -> Vec<(String, String)> {
    let needle = format!("{trait_name} for ");
    let mut found = Vec::new();
    for (at, _) in text.match_indices(&needle) {
        let line_start = text[..at].rfind('\n').map_or(0, |start| start + 1);
        if !text[line_start..at].trim_start().starts_with("impl") {
            continue;
        }
        let name: String = text[at + needle.len()..]
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        let open = at + text[at..].find('{').unwrap_or(0);
        let end = block_end(text.as_bytes(), open);
        found.push((name, text[open..end].to_string()));
    }
    found
}

fn children_are_empty(block: &str) -> bool {
    let Some(at) = block.find("fn children(") else {
        return false;
    };
    let open = at + block[at..].find('{').unwrap_or(0);
    let body = &block[open..block_end(block.as_bytes(), open)];
    let body: String = body.chars().filter(|c| !c.is_whitespace()).collect();
    body == "{Vec::new()}" || body == "{vec![]}"
}

fn statement_body(block: &str, statement: &str) -> Option<String> {
    let at = block.find(statement)?;
    let open = at + block[at..].find('{')?;
    let body = &block[open + 1..block_end(block.as_bytes(), open).saturating_sub(1)];
    Some(
        body.lines()
            .map(|line| line.split("//").next().unwrap_or_default())
            .flat_map(str::chars)
            .filter(|c| !c.is_whitespace())
            .collect(),
    )
}

fn compare(name: &str, block: &str, values: &[&str; 3], problems: &mut Vec<String>) {
    for (statement, listed) in STATEMENTS.iter().zip(values) {
        match statement_body(block, statement) {
            None if listed.is_empty() => {}
            None => problems.push(format!(
                "{name} does not state `{statement}`, listed as `{listed}`"
            )),
            Some(body) if listed.is_empty() => problems.push(format!(
                "{name} states `{statement}` as `{body}`, listed as inherited: list the value"
            )),
            Some(body) if body != *listed => problems.push(format!(
                "{name} states `{statement}` as `{body}`, listed as `{listed}`"
            )),
            Some(_) => {}
        }
    }
}

#[test]
fn every_operator_of_reparks_is_listed_and_states_what_it_needs_of_its_input() {
    let mut problems = Vec::new();
    let mut seen = BTreeSet::new();
    for (file, text) in sources() {
        for (name, block) in impls(&text, "ExecutionPlan") {
            seen.insert(name.clone());
            let Some((_, listed, needs, _)) = OPERATORS.iter().find(|(listed, ..)| *listed == name)
            else {
                problems.push(format!(
                    "{file}: {name} is not in OPERATORS: add it, with what it needs of its input"
                ));
                continue;
            };
            if *listed != file {
                problems.push(format!("{name} is listed in {listed} and found in {file}"));
            }
            match needs {
                Needs::Leaf if !children_are_empty(&block) => {
                    problems.push(format!("{name} is listed as a leaf and has children"));
                }
                Needs::Leaf => {}
                Needs::Stated(values) => {
                    for (statement, value) in STATEMENTS.iter().zip(values) {
                        if value.is_empty() {
                            problems.push(format!("{name} has children and no `{statement}`"));
                        }
                    }
                    compare(&name, &block, values, &mut problems);
                }
                Needs::Inherited(reason, values) => {
                    if reason.is_empty() {
                        problems.push(format!("{name} inherits its needs and names no reason"));
                    }
                    compare(&name, &block, values, &mut problems);
                }
            }
        }
        for (name, _) in impls(&text, "PhysicalOptimizerRule") {
            match RULES.iter().find(|(listed, ..)| *listed == name) {
                Some((_, listed, _)) if *listed != file => {
                    problems.push(format!("{name} is listed in {listed} and found in {file}"));
                }
                Some(_) => {}
                None => problems.push(format!("{file}: rule {name} is not in RULES")),
            }
            seen.insert(name);
        }
    }
    for (name, file, ..) in OPERATORS {
        if !seen.contains(*name) {
            problems.push(format!("{name} is listed in {file} and not found"));
        }
    }
    for (name, file, _) in RULES {
        if !seen.contains(*name) {
            problems.push(format!("rule {name} is listed in {file} and not found"));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn guard_the_session_runs_datafusions_rules_and_only_the_listed_rules_of_reparks() {
    let session = ReparkSession::builder()
        .build()
        .unwrap_or_else(|error| panic!("session: {error}"));
    let state = session.context().state();
    let stock: Vec<String> = PhysicalOptimizer::new()
        .rules
        .iter()
        .map(|rule| rule.name().to_string())
        .collect();
    let named: Vec<String> = state
        .physical_optimizers()
        .iter()
        .map(|rule| rule.name().to_string())
        .collect();
    let ours: Vec<&str> = RULES.iter().map(|(_, _, shown)| *shown).collect();
    let extra: Vec<&String> = named.iter().filter(|name| !stock.contains(name)).collect();
    for name in &extra {
        assert!(
            ours.contains(&name.as_str()),
            "the session runs {name}, which is not in RULES"
        );
    }
    assert_eq!(
        &named[..stock.len()],
        &stock[..],
        "DataFusion's rules keep their order"
    );
    assert_eq!(named.len(), stock.len() + extra.len());
}

const JOIN_TYPES: [&str; 10] = [
    "Inner",
    "Left",
    "Right",
    "Full",
    "LeftSemi",
    "RightSemi",
    "LeftAnti",
    "RightAnti",
    "LeftMark",
    "RightMark",
];

fn arm_patterns(arms: &str) -> Vec<String> {
    let bytes = arms.as_bytes();
    let mut patterns = Vec::new();
    let mut depth = 0_usize;
    let mut start = 0;
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'"' => {
                at += 1;
                while at < bytes.len() && bytes[at] != b'"' {
                    at += if bytes[at] == b'\\' { 2 } else { 1 };
                }
            }
            b'\'' if at + 2 < bytes.len() && bytes[at + 2] == b'\'' => at += 2,
            b'\'' if at + 1 < bytes.len() && bytes[at + 1] == b'\\' => {
                at += 2;
                while at < bytes.len() && bytes[at] != b'\'' {
                    at += 1;
                }
            }
            b'{' | b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            b'}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    start = at + 1;
                }
            }
            b',' if depth == 0 => start = at + 1,
            b'=' if depth == 0 && bytes.get(at + 1) == Some(&b'>') => {
                patterns.push(arms[start..at].trim().to_string());
                at += 1;
            }
            _ => {}
        }
        at += 1;
    }
    patterns
}

fn join_types_of(pattern: &str) -> Option<Vec<String>> {
    let compact: String = pattern
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect();
    compact
        .split('|')
        .map(|alternative| {
            alternative
                .strip_prefix("JoinType::")
                .filter(|name| JOIN_TYPES.contains(name))
                .map(str::to_string)
        })
        .collect()
}

#[test]
fn the_build_side_policy_names_every_join_type_and_no_wildcard() {
    let path = root().join("crates/repark-core/src/nlj_build_reset.rs");
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{error}"));
    let start = text
        .find("fn for_join(")
        .unwrap_or_else(|| panic!("for_join is in nlj_build_reset.rs"));
    let open = start
        + text[start..]
            .find('{')
            .unwrap_or_else(|| panic!("for_join has a body"));
    let body = &text[open..block_end(text.as_bytes(), open)];
    assert!(
        body.contains("match join_type"),
        "for_join matches on the join type:\n{body}"
    );
    for pattern in ["_ =>", "matches!", "_ if", "other =>"] {
        assert!(!body.contains(pattern), "for_join holds {pattern}:\n{body}");
    }
    let mut named: Vec<&str> = body
        .split("JoinType::")
        .skip(1)
        .map(|rest| {
            let end = rest
                .find(|character: char| !character.is_ascii_alphanumeric())
                .unwrap_or(rest.len());
            &rest[..end]
        })
        .collect();
    named.sort_unstable();
    let mut every = JOIN_TYPES.to_vec();
    every.sort_unstable();
    assert_eq!(named, every, "for_join names each join type once:\n{body}");
    let matched = body
        .find("match join_type")
        .unwrap_or_else(|| panic!("for_join matches on the join type:\n{body}"));
    let arms_open = matched
        + body[matched..]
            .find('{')
            .unwrap_or_else(|| panic!("the match has arms:\n{body}"));
    let arms_close = block_end(body.as_bytes(), arms_open).saturating_sub(1);
    let patterns = arm_patterns(&body[arms_open + 1..arms_close]);
    let other: Vec<&String> = patterns
        .iter()
        .filter(|pattern| join_types_of(pattern).is_none())
        .collect();
    assert!(
        other.is_empty(),
        "an arm of for_join holds more than JoinType names: {other:?}\n{body}"
    );
    let mut armed: Vec<String> = patterns
        .iter()
        .filter_map(|pattern| join_types_of(pattern))
        .flatten()
        .collect();
    armed.sort_unstable();
    assert_eq!(
        armed, every,
        "the arms of for_join name each join type once:\n{body}"
    );
}
