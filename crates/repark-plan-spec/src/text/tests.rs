mod generate;

use super::{Text, print_value, read_value};
use crate::expr::{Expr, ExprKind};
use crate::relation::Relation;
use crate::statement::Statement;
use generate::{Gen, MAX_DEPTH, families, first_atom};
use std::collections::BTreeSet;

const TREES_PER_FAMILY: usize = 7_000;
const PRINT_DIGEST: u64 = 0x87a1_5e2c_c3d7_1068;

fn fnv(digest: &mut u64, text: &str) {
    for byte in text.bytes() {
        *digest ^= u64::from(byte);
        *digest = digest.wrapping_mul(0x0100_0000_01b3);
    }
}

enum Tree {
    Statement(Box<Statement>),
    Relation(Box<Relation>),
    Expr(Box<Expr>),
}

impl Tree {
    fn print(&self) -> String {
        match self {
            Self::Statement(tree) => print_value(tree),
            Self::Relation(tree) => print_value(tree),
            Self::Expr(tree) => print_value(tree),
        }
    }

    fn tag(&self) -> &'static str {
        match self {
            Self::Statement(tree) => tree.kind.tag(),
            Self::Relation(tree) => tree.kind.tag(),
            Self::Expr(tree) => tree.kind.tag(),
        }
    }

    fn read_equal(&self, text: &str) -> Result<bool, repark_error::Error> {
        Ok(match self {
            Self::Statement(tree) => read_value::<Statement>(text)? == **tree,
            Self::Relation(tree) => read_value::<Relation>(text)? == **tree,
            Self::Expr(tree) => read_value::<Expr>(text)? == **tree,
        })
    }

    fn reads_back(&self, text: &str) -> bool {
        match self {
            Self::Statement(_) => read_value::<Statement>(text).is_ok(),
            Self::Relation(_) => read_value::<Relation>(text).is_ok(),
            Self::Expr(_) => read_value::<Expr>(text).is_ok(),
        }
    }
}

fn trees(seed: u64) -> (Vec<Tree>, Gen) {
    let mut generator = Gen::new(seed);
    let statements = crate::statement::StatementKind::VARIANTS.len();
    let relations = crate::relation::RelationKind::VARIANTS.len();
    let exprs = ExprKind::VARIANTS.len();
    let mut out = Vec::with_capacity(3 * TREES_PER_FAMILY);
    for index in 0..TREES_PER_FAMILY {
        out.push(Tree::Statement(Box::new(
            generator.statement(0, Some(index % statements)),
        )));
        out.push(Tree::Relation(Box::new(
            generator.relation(0, Some(index % relations)),
        )));
        out.push(Tree::Expr(Box::new(generator.expr(0, Some(index % exprs)))));
    }
    (out, generator)
}

fn mutate(text: &str, pick: usize) -> Option<String> {
    let chars: Vec<char> = text.chars().collect();
    let mut spots = Vec::new();
    let mut at = 0;
    while at < chars.len() {
        if chars[at] == '"' {
            spots.push((at, at + 1, "string"));
            at += 1;
            while at < chars.len() && chars[at] != '"' {
                at += if chars[at] == '\\' { 2 } else { 1 };
            }
            at += 1;
            continue;
        }
        if chars[at].is_whitespace() || "()[]".contains(chars[at]) {
            at += 1;
            continue;
        }
        let start = at;
        while at < chars.len() && !chars[at].is_whitespace() && !"()[]\"".contains(chars[at]) {
            at += 1;
        }
        let atom: String = chars[start..at].iter().collect();
        if atom == "true" || atom == "false" {
            spots.push((start, at, "bool"));
        } else if atom.starts_with('@') && atom.contains('/') {
            spots.push((start, at, "origin"));
        } else if atom.parse::<i64>().is_ok() {
            spots.push((start, at, "int"));
        }
    }
    let (start, stop, kind) = *spots.get(pick % spots.len().max(1))?;
    let atom: String = chars[start..stop].iter().collect();
    let replacement = match kind {
        "string" => "\"x".to_string(),
        "bool" => (if atom == "true" { "false" } else { "true" }).to_string(),
        "origin" => {
            let (head, column) = atom.rsplit_once(':')?;
            format!("{head}:{}", column.parse::<u64>().ok()? + 1)
        }
        _ => {
            let value = atom.parse::<i64>().ok()?;
            if value == i64::MAX {
                value - 1
            } else {
                value + 1
            }
            .to_string()
        }
    };
    let mut out: String = chars[..start].iter().collect();
    out.push_str(&replacement);
    out.extend(chars[stop..].iter());
    Some(out)
}

#[test]
fn generated_trees_round_trip() {
    let (trees, generator) = trees(7);
    assert!(trees.len() >= 20_000, "{} trees", trees.len());
    let mut digest = 0xcbf2_9ce4_8422_2325;
    for tree in &trees {
        let first = tree.print();
        let second = tree.print();
        assert_eq!(first, second, "a second print differs");
        fnv(&mut digest, &first);
        match tree.read_equal(&first) {
            Ok(true) => {}
            Ok(false) => panic!("read back unequal:\n{first}"),
            Err(error) => panic!("read back failed: {}\n{first}", error.message()),
        }
    }
    for (family, variants) in families() {
        let seen = generator.seen.get(family).cloned().unwrap_or_default();
        let missing: Vec<&str> = variants
            .iter()
            .copied()
            .filter(|v| !seen.contains(*v))
            .collect();
        assert!(missing.is_empty(), "{family} never generated: {missing:?}");
    }
    assert_eq!(digest, PRINT_DIGEST, "the printed form changed");
    println!(
        "trees={} depth={MAX_DEPTH} digest={digest:#018x}",
        trees.len()
    );
}

#[test]
fn each_kind_prints_its_own_tag() {
    let (trees, _) = trees(11);
    for tree in trees.iter().take(3_000) {
        assert_eq!(first_atom(&tree.print()), tree.tag());
    }
    for (family, variants) in families() {
        let unique: BTreeSet<&str> = variants.iter().copied().collect();
        assert_eq!(
            unique.len(),
            variants.len(),
            "{family} has two kinds with one tag"
        );
    }
}

#[test]
fn one_changed_value_makes_an_unequal_tree() {
    let (trees, mut generator) = trees(13);
    let mut checked = 0;
    for tree in &trees {
        let text = tree.print();
        for _ in 0..3 {
            let Some(changed) = mutate(&text, generator.below(10_000)) else {
                continue;
            };
            if let Ok(equal) = tree.read_equal(&changed) {
                assert!(
                    !equal,
                    "a changed value read back equal:\n{text}\n{changed}"
                );
                checked += 1;
            }
        }
    }
    assert!(checked > 30_000, "only {checked} changes read back");
}

#[test]
fn reader_refuses_a_node_without_origin() {
    let (trees, _) = trees(17);
    for tree in trees.iter().take(3_000) {
        let text = tree.print();
        let Some(at) = text.find(" @") else {
            continue;
        };
        let rest = &text[at + 1..];
        let end = if rest.starts_with("@call") {
            let mut quotes = 0;
            rest.char_indices()
                .find(|(_, c)| {
                    if *c == '"' {
                        quotes += 1;
                    }
                    quotes == 4
                })
                .map_or(rest.len(), |(index, _)| index + 1)
        } else {
            rest.find([' ', ')', '\n']).unwrap_or(rest.len())
        };
        let without = format!("{}{}", &text[..at], &rest[end..]);
        assert!(
            !tree.reads_back(&without),
            "read a node without origin:\n{without}"
        );
    }
    assert!(read_value::<Expr>("(Literal :value (int 1))").is_err());
}

#[test]
fn reader_refuses_broken_text() {
    let good = "(Literal @0-0/1:0 :value (int 1))";
    assert!(read_value::<Expr>(good).is_ok());
    for bad in [
        "(Literal @0-0/1:0 :value (int 1)) (Literal @0-0/1:0 :value (int 1))",
        "(Literal @0-0/1:0 :value (int 1)",
        "(Literal @0-0/1:0 #3 :value (int 1))",
        "(Literal @0-0/1:0 :wrong (int 1))",
        "(Unknown @0-0/1:0)",
        "(Literal @0-0/1:0 :value \"unclosed)",
        "(Literal @0-0/1:0 :value \"bad \\q escape\")",
        "(Literal @x-0/1:0 :value (int 1))",
    ] {
        assert!(read_value::<Expr>(bad).is_err(), "read {bad}");
    }
}

#[test]
fn long_trees_break_into_lines_and_read_back() {
    let mut generator = Gen::new(19);
    let tree = generator.statement(0, Some(5));
    let text = print_value(&tree);
    assert!(
        text.trim_end().contains('\n'),
        "a MERGE prints on one line:\n{text}"
    );
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let back: Statement = read_value(&flat).expect("read the flat form");
    assert_eq!(back, tree);
}

#[test]
fn origins_print_as_written() {
    let mut writer = super::Writer::new();
    crate::origin::Origin::text(3, 9, 2, 1).write(&mut writer);
    crate::origin::Origin::call("select", "app.py:4").write(&mut writer);
    assert_eq!(
        writer.finish(),
        "@3-9/2:1\n@call\n\"select\"\n\"app.py:4\"\n"
    );
}
