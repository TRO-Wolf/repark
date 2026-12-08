mod generate;
mod limit;

use super::{Text, print_value, read_value};
use crate::expr::{Expr, ExprKind};
use crate::relation::Relation;
use crate::statement::Statement;
use generate::{Gen, MAX_DEPTH, families, first_atom};
use std::collections::BTreeSet;

const TREES_PER_FAMILY: usize = 7_000;
const PRINT_DIGEST: u64 = 0xa303_e517_b1b7_464c;
const TOKEN_DIGEST: u64 = 0xb4da_e00c_1665_edba;

fn squeeze(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut quoted = false;
    let mut escaped = false;
    let mut gap = false;
    for character in text.chars() {
        if quoted {
            out.push(character);
            match (escaped, character) {
                (true, _) => escaped = false,
                (false, '\\') => escaped = true,
                (false, '"') => quoted = false,
                (false, _) => {}
            }
            continue;
        }
        if character.is_whitespace() {
            gap = true;
            continue;
        }
        if gap && !out.is_empty() {
            out.push(' ');
        }
        gap = false;
        quoted = character == '"';
        out.push(character);
    }
    out
}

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
            Self::Statement(tree) => print_value(tree).expect("a stored text"),
            Self::Relation(tree) => print_value(tree).expect("a stored text"),
            Self::Expr(tree) => print_value(tree).expect("a stored text"),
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
    let mut tokens = digest;
    for tree in &trees {
        let first = tree.print();
        let second = tree.print();
        assert_eq!(first, second, "a second print differs");
        fnv(&mut digest, &first);
        fnv(&mut tokens, &squeeze(&first));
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
    println!(
        "trees={} depth={MAX_DEPTH} digest={digest:#018x} tokens={tokens:#018x}",
        trees.len()
    );
    assert_eq!(tokens, TOKEN_DIGEST, "the printed tokens changed");
    assert_eq!(digest, PRINT_DIGEST, "the printed form changed");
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
    let text = print_value(&tree).expect("a stored text");
    assert!(
        text.trim_end().contains('\n'),
        "a MERGE prints on one line:\n{text}"
    );
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let back: Statement = read_value(&flat).expect("read the flat form");
    assert_eq!(back, tree);
}

#[test]
fn a_wide_projection_prints_in_linear_size() {
    on_small_stack(|| {
        let mut per_item = Vec::new();
        for items in [100, 1_000, 10_000] {
            let at = || crate::origin::Origin::text(10, 19, 1, 10);
            let columns = (0..items)
                .map(|index| {
                    let column = Expr::column(at(), &[&format!("column_{index:05}")]);
                    Expr::alias(at(), column, &format!("alias_{index:05}"))
                })
                .collect();
            let tree = Relation::project(at(), Relation::one_row(at()), columns);
            let text = print_value(&tree).expect("a stored text");
            let back: Relation = read_value(&text).expect("read back");
            assert!(back == tree, "read back unequal");
            let widest = text.lines().map(str::len).max().unwrap_or_default();
            let deepest = text
                .lines()
                .map(|line| line.len() - line.trim_start().len())
                .max()
                .unwrap_or_default();
            assert!(deepest <= 2 * depth(&text), "{deepest}");
            let milli = text.len() * 1_000 / items;
            println!(
                "items={items} bytes={} widest={widest} milli_per_item={milli}",
                text.len()
            );
            per_item.push(milli);
        }
        let low = per_item.iter().copied().min().unwrap_or_default();
        let high = per_item.iter().copied().max().unwrap_or_default();
        assert!(high * 10 <= low * 11, "{per_item:?}");
    });
}

#[test]
fn origins_print_as_written() {
    let mut writer = super::Writer::new();
    crate::origin::Origin::text(3, 9, 2, 1).write(&mut writer);
    crate::origin::Origin::call("select", "app.py:4").write(&mut writer);
    assert_eq!(
        writer.finish().expect("a stored text"),
        "@3-9/2:1\n@call\n\"select\"\n\"app.py:4\"\n"
    );
}

const SMALL_STACK: usize = 2 << 20;

fn on_small_stack(work: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .expect("spawn")
        .join()
        .expect("the work finished on a 2 MiB stack");
}

fn depth(text: &str) -> usize {
    let mut deepest = 0;
    let mut now = 0usize;
    let mut quoted = false;
    let mut escaped = false;
    for character in text.chars() {
        match (quoted, escaped, character) {
            (true, false, '\\') => escaped = true,
            (true, true, _) => escaped = false,
            (_, _, '"') => quoted = !quoted,
            (false, _, '(' | '[') => {
                now += 1;
                deepest = deepest.max(now);
            }
            (false, _, ')' | ']') => now = now.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

fn chains(levels: usize) -> (Expr, Relation, Statement) {
    let origin = crate::origin::Origin::text(0, 0, 1, 0);
    let mut expr = Expr::new(
        origin.clone(),
        ExprKind::Literal {
            value: repark_types::Scalar::Integer(1),
        },
    );
    let mut relation = Relation::new(origin.clone(), crate::relation::RelationKind::OneRow {});
    let mut statement = Statement::new(
        origin.clone(),
        crate::statement::StatementKind::Query {
            query: Box::new(relation.clone()),
        },
    );
    for _ in 0..levels {
        expr = Expr::new(
            origin.clone(),
            ExprKind::Unary {
                op: crate::expr::UnaryOp::Not,
                operand: Box::new(expr),
            },
        );
        relation = Relation::new(
            origin.clone(),
            crate::relation::RelationKind::Filter {
                input: Box::new(relation),
                condition: Expr::new(
                    origin.clone(),
                    ExprKind::Literal {
                        value: repark_types::Scalar::Boolean(true),
                    },
                ),
                clause: crate::relation::FilterClause::Where,
            },
        );
        statement = Statement::new(
            origin.clone(),
            crate::statement::StatementKind::Explain {
                mode: crate::ddl::ExplainMode::Simple,
                statement: Box::new(statement),
            },
        );
    }
    (expr, relation, statement)
}

fn at_and_past<T: Text + PartialEq + 'static>(make: fn(usize) -> T) {
    let base = depth(&print_value(&make(0)).expect("a stored text"));
    let levels = super::MAX_PLAN_DEPTH - base;
    let tree = make(levels);
    let text = print_value(&tree).expect("a stored text");
    assert_eq!(depth(&text), super::MAX_PLAN_DEPTH);
    let back: T = read_value(&text).expect("a tree at the bound reads");
    assert!(back == tree, "a tree at the bound reads back unequal");
    drop(back);
    drop(tree);
    let past = print_value(&make(levels + 1)).expect("a stored text");
    assert!(
        read_value::<T>(&past).is_err(),
        "a tree past the bound was read"
    );
}

#[test]
fn a_tree_at_the_bound_reads_back_on_a_small_stack() {
    on_small_stack(|| at_and_past(|levels| chains(levels).0));
    on_small_stack(|| at_and_past(|levels| chains(levels).1));
    on_small_stack(|| at_and_past(|levels| chains(levels).2));
}

const PIECES: [&str; 16] = [
    "(",
    ")",
    "[",
    "]",
    "\"",
    "\\",
    " ",
    ":",
    "-",
    "@",
    "#",
    "\n",
    "@call",
    ":value",
    "0",
    "99999999999999999999",
];

fn hostile(text: &str, g: &mut Gen) -> String {
    let chars: Vec<char> = text.chars().collect();
    let at = g.below(chars.len() + 1);
    let to = (at + g.below(24)).min(chars.len());
    let head: String = chars[..at].iter().collect();
    let span: String = chars[at..to].iter().collect();
    let tail: String = chars[to..].iter().collect();
    let piece = PIECES[g.below(PIECES.len())];
    match g.below(6) {
        0 => format!("{head}{tail}"),
        1 => format!("{head}{piece}{span}{tail}"),
        2 => format!("{head}{piece}{tail}"),
        3 => format!("{head}{span}{span}{tail}"),
        4 => head,
        _ => format!("{head}{}{span}{tail}", "(".repeat(1 + g.below(64))),
    }
}

fn stable<T: Text + PartialEq>(text: &str) -> Option<bool> {
    let value = read_value::<T>(text).ok()?;
    Some(
        read_value::<T>(&print_value(&value).expect("a stored text"))
            .is_ok_and(|again| again == value),
    )
}

#[test]
fn hostile_tree_texts_never_panic() {
    let started = std::time::Instant::now();
    let (trees, mut generator) = trees(29);
    let (mut read, mut refused) = (0, 0);
    for tree in &trees {
        let text = tree.print();
        for _ in 0..4 {
            let changed = hostile(&text, &mut generator);
            let outcome = match tree {
                Tree::Statement(_) => stable::<Statement>(&changed),
                Tree::Relation(_) => stable::<Relation>(&changed),
                Tree::Expr(_) => stable::<Expr>(&changed),
            };
            match outcome {
                Some(same) => {
                    assert!(same, "a changed text does not print back:\n{changed}");
                    read += 1;
                }
                None => refused += 1,
            }
        }
    }
    assert_eq!(read + refused, 4 * trees.len());
    println!(
        "hostile trees read={read} refused={refused} in {:?}",
        started.elapsed()
    );
}

const DEBUG_PLAIN: u64 = 0xafc4_fbae_e59d_f8cf;
const DEBUG_PRETTY: u64 = 0x6004_b591_3146_2439;

fn shown(tree: &Tree) -> (String, String) {
    match tree {
        Tree::Statement(t) => (format!("{t:?}"), format!("{t:#?}")),
        Tree::Relation(t) => (format!("{t:?}"), format!("{t:#?}")),
        Tree::Expr(t) => (format!("{t:?}"), format!("{t:#?}")),
    }
}

fn copied(tree: &Tree) -> Tree {
    match tree {
        Tree::Statement(t) => Tree::Statement(t.clone()),
        Tree::Relation(t) => Tree::Relation(t.clone()),
        Tree::Expr(t) => Tree::Expr(t.clone()),
    }
}

fn same(a: &Tree, b: &Tree) -> bool {
    match (a, b) {
        (Tree::Statement(x), Tree::Statement(y)) => x == y,
        (Tree::Relation(x), Tree::Relation(y)) => x == y,
        (Tree::Expr(x), Tree::Expr(y)) => x == y,
        (Tree::Statement(_) | Tree::Relation(_) | Tree::Expr(_), _) => false,
    }
}

#[test]
fn debug_prints_as_the_derive_did() {
    let (trees, _) = trees(7);
    let mut plain = 0xcbf2_9ce4_8422_2325;
    let mut pretty = 0xcbf2_9ce4_8422_2325;
    for tree in &trees {
        let (a, b) = shown(tree);
        fnv(&mut plain, &a);
        fnv(&mut pretty, &b);
    }
    assert_eq!((plain, pretty), (DEBUG_PLAIN, DEBUG_PRETTY));
}

#[test]
fn generated_trees_clone_and_compare() {
    let (trees, _) = trees(7);
    for round in 0..3 {
        let started = std::time::Instant::now();
        let copies: Vec<Tree> = trees.iter().map(copied).collect();
        let cloned = started.elapsed();
        let started = std::time::Instant::now();
        let equal = trees
            .iter()
            .zip(&copies)
            .filter(|(a, b)| same(a, b))
            .count();
        println!(
            "round {round}: clone {cloned:?} eq {:?} equal {equal}",
            started.elapsed()
        );
        assert_eq!(equal, trees.len());
    }
}
