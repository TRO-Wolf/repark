use std::collections::BTreeMap;
use std::path::PathBuf;

use repark_analyzer::{Collating, Dialect, Strength};
use repark_error::Error;
use repark_error::text::print_value;
use repark_function_api::{
    Argument, CallText, Coercion, Conversion, Declaration, FunctionLookup, Mode, Output, Refusal,
    RuleInput, Setting, Slot, TimestampKind, Written,
};
use repark_semantics_spark::Spark;
use repark_testkit::stored::{Answer, AnswerSet, Typed, Typing};
use repark_types::{DataType, Scalar};

use crate::arguments::split_call;
use crate::assembled::{Assembled, FAMILIES, family};
use crate::known::known;
use crate::literals::number;

pub const SETS: &[&str] = &[
    "b1a", "b1b", "b2", "b3", "b4", "b5", "b6", "b7", "p2a", "p2b", "p3a", "p3b", "p4a", "p4b",
    "q1", "q2", "q3", "q4", "q5", "q6", "q7", "v2", "f2", "f3", "n1", "n2", "l1", "g2", "k1", "k2",
    "t1",
];

pub fn sets() -> Vec<AnswerSet> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/families");
    SETS.iter()
        .map(|set| {
            AnswerSet::load(
                &root.join(format!("{set}.requests.txt")),
                &root.join(format!("{set}.answers.txt")),
            )
            .unwrap_or_else(|error| panic!("{set}: {error:?}"))
        })
        .collect()
}

#[derive(Clone, Debug)]
pub enum Written_ {
    Swept(usize),
    Column(usize),
    Null,
    Text(String),
    Int(i32),
    Value(Scalar, String),
    Lambda(bool, Vec<String>),
    Foldable(DataType, bool, String),
}

pub fn written(part: &str) -> Option<Written_> {
    if part == "{0}" {
        return Some(Written_::Swept(0));
    }
    if part == "NULL" {
        return Some(Written_::Null);
    }
    if part == "CAST(NULL AS INT)" {
        return Some(Written_::Value(
            Scalar::Null(DataType::Integer),
            part.to_string(),
        ));
    }
    if let Some(sql) = part
        .strip_prefix("CAST(NULL AS ")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        let shown = if sql.starts_with("ARRAY<") {
            "NULL"
        } else {
            part
        };
        return crate::arguments::sql_type(sql)
            .map(|data_type| Written_::Value(Scalar::Null(data_type), shown.to_string()));
    }
    if let Some(inner) = part
        .strip_prefix("array(")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        return crate::literals::array(inner, part);
    }
    if part == "true" || part == "false" {
        return Some(Written_::Value(
            Scalar::Boolean(part == "true"),
            part.to_string(),
        ));
    }
    if let Some(lambda) = crate::lambda_text::lambda(part) {
        return Some(lambda);
    }
    if let Some(index) = part.strip_prefix('c').and_then(|n| n.parse().ok()) {
        return Some(Written_::Column(index));
    }
    if let Some(text) = part.strip_prefix('\'').and_then(|t| t.strip_suffix('\'')) {
        return Some(Written_::Text(text.to_string()));
    }
    part.parse()
        .ok()
        .map(Written_::Int)
        .or_else(|| number(part))
}

pub struct Call {
    pub arguments: Vec<Argument>,
    pub texts: Vec<String>,
    pub pretty: Vec<String>,
    pub leaves: Vec<Option<String>>,
}

pub fn call_for(typing: &Typing, parts: &[Written_], tuple: &[usize]) -> Call {
    let mut call = Call {
        arguments: Vec::new(),
        texts: Vec::new(),
        pretty: Vec::new(),
        leaves: Vec::new(),
    };
    for part in parts {
        let column = |index: usize, call: &mut Call| {
            let field = &typing.columns()[index];
            call.arguments.push(Argument::column(
                field.data_type().clone(),
                field.nullable(),
            ));
            call.texts.push(field.name().to_string());
            call.pretty.push(field.name().to_string());
            call.leaves.push(Some(format!("(col {index})")));
        };
        match part {
            Written_::Swept(slot) => column(tuple[*slot], &mut call),
            Written_::Column(index) => column(*index, &mut call),
            Written_::Null => {
                call.arguments
                    .push(Argument::constant(Scalar::Null(DataType::Null)));
                call.texts.push("NULL".to_string());
                call.pretty.push("NULL".to_string());
                call.leaves.push(Some("NULL".to_string()));
            }
            Written_::Text(text) => {
                call.arguments
                    .push(Argument::constant(Scalar::string(text)));
                call.texts.push(text.clone());
                call.pretty.push(text.clone());
                call.leaves.push(None);
            }
            Written_::Lambda(boolean, names) => {
                call.arguments.push(Argument::lambda(
                    names.len(),
                    if *boolean {
                        DataType::Boolean
                    } else {
                        DataType::Null
                    },
                    !*boolean,
                ));
                call.texts.push(crate::lambda_text::text(*boolean, names));
                call.pretty
                    .push(call.texts.last().cloned().unwrap_or_default());
                call.leaves.push(None);
            }
            Written_::Int(number) => {
                call.arguments
                    .push(Argument::constant(Scalar::Integer(*number)));
                call.texts.push(number.to_string());
                call.pretty.push(number.to_string());
                call.leaves.push(None);
            }
            Written_::Value(value, text) => {
                call.arguments.push(Argument::constant(value.clone()));
                call.texts.push(text.clone());
                call.pretty.push(text.clone());
                call.leaves.push(None);
            }
            Written_::Foldable(data_type, nullable, text) => {
                let mut argument = Argument::column(data_type.clone(), *nullable);
                argument.foldable = true;
                call.arguments.push(argument);
                call.texts.push(text.clone());
                call.pretty.push(text.clone());
                call.leaves.push(None);
            }
        }
    }
    call
}

pub fn type_text(data_type: &DataType) -> String {
    print_value(data_type)
        .expect("a stored text")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Debug, Clone, PartialEq)]
enum Node {
    Atom(String),
    List(Vec<Node>),
}

fn parse_nodes(characters: &[char], at: &mut usize) -> Vec<Node> {
    let mut nodes = Vec::new();
    while *at < characters.len() {
        match characters[*at] {
            ' ' => *at += 1,
            ')' => {
                *at += 1;
                return nodes;
            }
            '(' => {
                *at += 1;
                nodes.push(Node::List(parse_nodes(characters, at)));
            }
            _ => {
                let mut atom = String::new();
                let mut quote: Option<char> = None;
                let mut depth = 0;
                while *at < characters.len() {
                    let character = characters[*at];
                    match quote {
                        Some(open) => {
                            atom.push(character);
                            *at += 1;
                            if character == open {
                                quote = None;
                            }
                        }
                        None if (character == ' ' || character == ')') && depth == 0 => break,
                        None => {
                            if character == '\'' || character == '"' {
                                quote = Some(character);
                            } else if character == '(' {
                                depth += 1;
                            } else if character == ')' {
                                depth -= 1;
                            }
                            atom.push(character);
                            *at += 1;
                        }
                    }
                }
                nodes.push(Node::Atom(atom));
            }
        }
    }
    nodes
}

fn print_node(node: &Node) -> String {
    match node {
        Node::Atom(atom) => atom.clone(),
        Node::List(items) => format!(
            "({})",
            items.iter().map(print_node).collect::<Vec<_>>().join(" ")
        ),
    }
}

fn chains(node: &Node, above: &mut Vec<String>, out: &mut Vec<(String, Vec<String>)>) {
    let Node::List(items) = node else {
        return;
    };
    let head = match items.first() {
        Some(Node::Atom(head)) => head.as_str(),
        Some(Node::List(_)) | None => return,
    };
    if head == "col" || head == "lit" {
        out.push((print_node(node), above.clone()));
        return;
    }
    if (head == "cast" || head == "try_cast" || head.starts_with("cast:")) && items.len() == 3 {
        above.push(format!("{head} {}", print_node(&items[1])));
        chains(&items[2], above, out);
        above.pop();
        return;
    }
    let kept = std::mem::take(above);
    for item in items.iter().skip(1) {
        chains(item, above, out);
        above.clear();
    }
    *above = kept;
}

pub fn leaf_chains(tree: &str) -> Vec<(String, Vec<String>)> {
    let characters: Vec<char> = tree.chars().collect();
    let mut at = 0;
    let mut out = Vec::new();
    for node in parse_nodes(&characters, &mut at) {
        chains(&node, &mut Vec::new(), &mut out);
    }
    out
}

pub enum Ours {
    Bound {
        output: Output,
        conversions: Vec<Vec<String>>,
    },
    Refused(Error),
}

pub fn snapshot(ansi: bool) -> repark_conf::Snapshot {
    let mut settings = repark_conf::Settings::new();
    settings
        .set(
            "spark.sql.ansi.enabled",
            if ansi { "true" } else { "false" },
        )
        .expect("a setting");
    settings.snapshot()
}

pub fn mode(ansi: bool, ntz: bool) -> Mode {
    let mut settings = vec![Setting::Ansi(ansi)];
    if ntz {
        settings.push(Setting::TimestampType(TimestampKind::Ntz));
    }
    Mode::new(settings).expect("a mode")
}

fn cast_text(data_type: &DataType) -> String {
    format!("cast {}", type_text(data_type))
}

fn conversion_chain(conversion: &Conversion) -> Option<String> {
    match conversion {
        Conversion::Keep => None,
        Conversion::Cast(converted) if converted.null_literal => {
            Some(format!("null {}", type_text(&converted.data_type)))
        }
        Conversion::Cast(converted) => Some(cast_text(&converted.data_type)),
    }
}

fn filled(
    mut refusal: repark_function_api::Refusal,
    texts: &[String],
) -> repark_function_api::Refusal {
    for (_, fill) in &mut refusal.parameters {
        if let repark_function_api::Fill::Text(text) = fill
            && text.contains('\u{1}')
        {
            let mut out = String::new();
            for (at, part) in text.split('\u{1}').enumerate() {
                if at % 2 == 1 {
                    let index: usize = part.parse().unwrap_or(usize::MAX);
                    out.push_str(texts.get(index).map_or(part, String::as_str));
                } else {
                    out.push_str(part);
                }
            }
            *text = out;
        }
    }
    refusal
}

fn slotted(slots: &[Slot], call: &Call) -> (Vec<Argument>, Vec<String>, Vec<Strength>) {
    let mut arguments = Vec::new();
    let mut texts = Vec::new();
    let mut strengths = Vec::new();
    for slot in slots {
        match slot {
            Slot::Given(index) => {
                arguments.push(call.arguments[*index].clone());
                texts.push(call.texts[*index].clone());
                strengths.push(
                    if call.leaves[*index]
                        .as_deref()
                        .is_some_and(|l| l.starts_with("(col"))
                    {
                        Strength::Implicit
                    } else {
                        Strength::Default
                    },
                );
            }
            Slot::Default(value) => {
                arguments.push(Argument::constant(value.clone()));
                texts.push(match value {
                    Scalar::String(text, _) => text.clone(),
                    Scalar::Null(_) => "NULL".to_string(),
                    other => other.sql(),
                });
                strengths.push(Strength::Default);
            }
        }
    }
    (arguments, texts, strengths)
}

fn with_lambdas(
    declaration: &Declaration,
    arguments: &mut [Argument],
    restricted: &Mode,
    coercion: &dyn Coercion,
) {
    for index in 0..arguments.len() {
        let Some(arity) = arguments[index].lambda else {
            continue;
        };
        if arguments[index].data_type == DataType::Boolean {
            arguments[index] = Argument::lambda(arity, DataType::Boolean, false);
            continue;
        }
        let variables = declaration
            .rule()
            .variables(
                &RuleInput {
                    arguments,
                    mode: restricted,
                    coercion,
                },
                index,
            )
            .unwrap_or_default();
        let (data_type, nullable) = variables.first().map_or((DataType::Null, true), |v| {
            (v.data_type.clone(), v.nullable)
        });
        arguments[index] = Argument::lambda(arity, data_type, nullable);
    }
}

fn refused(declaration: &Declaration, name: &str, refusal: &Refusal, texts: Vec<String>) -> Ours {
    let (display, style) = declaration.display();
    let written = name.to_lowercase();
    let shown = if written == declaration.id().name() {
        display.to_string()
    } else {
        written
    };
    let texts: Vec<String> = texts
        .into_iter()
        .enumerate()
        .map(|(at, text)| match refusal.conversions.get(at) {
            Some(Conversion::Cast(converted)) if converted.null_literal => "NULL".to_string(),
            Some(Conversion::Cast(_) | Conversion::Keep) | None => text,
        })
        .collect();
    let refusal = filled(refusal.clone(), &texts);
    Ours::Refused(refusal.to_error(&CallText {
        function: shown,
        style,
        arguments: crate::lambda_text::finished(declaration.id().name(), texts),
    }))
}

pub fn ours(lookup: &Assembled, name: &str, call: &Call, ansi: bool, ntz: bool) -> Option<Ours> {
    let positional = vec![Written::Positional; call.arguments.len()];
    let resolved = match lookup.resolve(name, &positional) {
        Ok(resolved) => resolved,
        Err(error) if error.condition() == repark_error::Condition::ReparkNotSupportedYet => {
            return None;
        }
        Err(error) => return Some(Ours::Refused(error)),
    };
    let declaration: &Declaration = resolved.declaration;
    let (mut arguments, texts, strengths) = slotted(&resolved.slots, call);
    let rules = Spark
        .rules(&snapshot(ansi))
        .expect("rules for the snapshot");
    let cast_mode = Mode::new(vec![Setting::Ansi(ansi)]).expect("a mode");
    let mode = mode(ansi, ntz);
    let mut chains: Vec<Vec<String>> = vec![Vec::new(); arguments.len()];
    let types: Vec<DataType> = arguments.iter().map(|a| a.data_type.clone()).collect();
    let collated = match rules
        .types
        .collated(Collating::Call(declaration.id()), &strengths, &types)
    {
        Ok(targets) => targets,
        Err(error) => return Some(Ours::Refused(error)),
    };
    for (index, target) in collated.into_iter().enumerate() {
        let Some(target) = target else { continue };
        if let Some(Scalar::String(text, _)) = &arguments[index].value
            && let DataType::String(collation) = &target
        {
            arguments[index] = Argument::constant(Scalar::String(text.clone(), *collation));
            continue;
        }
        let nullable = arguments[index].nullable;
        chains[index].insert(0, cast_text(&target));
        arguments[index] = Argument::column(target, nullable);
    }
    let chained = rules
        .types
        .chained(declaration.id(), &arguments, &cast_mode);
    for (index, target) in chained.into_iter().enumerate() {
        let Some(target) = target else { continue };
        let nullable = arguments[index].nullable
            || rules
                .types
                .may_be_null(&arguments[index].data_type, &target, &cast_mode);
        chains[index].insert(0, cast_text(&target));
        arguments[index] = Argument::column(target, nullable);
    }
    let coercion = rules.coercion.as_ref();
    let restricted = declaration.mode_for(&mode);
    with_lambdas(declaration, &mut arguments, &restricted, coercion);
    match declaration.bind(&arguments, &mode, coercion) {
        Ok(signature) => {
            let conversions = declaration
                .rule()
                .resolve(&RuleInput {
                    arguments: &arguments,
                    mode: &restricted,
                    coercion,
                })
                .map(|bound| bound.conversions)
                .unwrap_or_default();
            for (index, conversion) in conversions.iter().enumerate() {
                if let Some(text) = conversion_chain(conversion)
                    && let Some(chain) = chains.get_mut(index)
                {
                    chain.insert(0, text);
                }
            }
            Some(Ours::Bound {
                output: signature.output().clone(),
                conversions: chains,
            })
        }
        Err(refusal) => Some(refused(declaration, name, &refusal, texts)),
    }
}

fn compare_conversions(tree: &str, call: &Call, conversions: &[Vec<String>]) -> Option<String> {
    if tree.starts_with("(Aggregate") || tree.starts_with("(Generate") || tree == "(attribute)" {
        return None;
    }
    let mut found = leaf_chains(tree);
    for (index, leaf) in call.leaves.iter().enumerate() {
        let Some(leaf) = leaf else { continue };
        let Some(mine) = conversions.get(index) else {
            continue;
        };
        let replaced = mine.first().is_some_and(|step| step.starts_with("null "));
        let position = found.iter().position(|(text, _)| {
            if leaf == "NULL" || replaced {
                text.starts_with("(lit ") && text.contains("NULL")
            } else {
                text == leaf
            }
        });
        let Some(position) = position else {
            return Some(format!("argument {index}: Spark's tree has no leaf {leaf}"));
        };
        let (text, casts) = found.remove(position);
        let mut spark: Vec<String> = casts
            .iter()
            .map(|cast| {
                cast.replace("cast:ansi ", "cast ")
                    .replace("cast:legacy ", "cast ")
            })
            .collect();
        if (leaf == "NULL" || replaced) && !text.ends_with(" null)") {
            let characters: Vec<char> = text.chars().collect();
            let mut at = 0;
            let typed = match parse_nodes(&characters, &mut at).first() {
                Some(Node::List(items)) => items.last().map(print_node).unwrap_or_default(),
                Some(Node::Atom(_)) | None => String::new(),
            };
            spark.push(format!("null {typed}"));
        }
        let mine_flat: Vec<String> = mine.clone();
        if spark != mine_flat {
            return Some(format!(
                "argument {index}: Spark {spark:?} over {text}, ours {mine_flat:?}"
            ));
        }
    }
    None
}

pub fn judge(
    answer: &Typed,
    ours: &Ours,
    call: &Call,
    display: &str,
    written: &str,
    key: &str,
) -> Option<String> {
    match (answer, ours) {
        (
            Typed::Typed {
                tree,
                data_type,
                nullable,
                name,
            },
            Ours::Bound {
                output,
                conversions,
            },
        ) => {
            let (mine, mine_nullable) = match output {
                Output::Value {
                    data_type,
                    nullable,
                } => (data_type.clone(), *nullable),
                Output::Columns(columns) => match columns.first() {
                    Some(column) => (column.data_type.clone(), column.nullable),
                    None => return Some("no output column".to_string()),
                },
            };
            if mine != *data_type || mine_nullable != *nullable {
                return Some(format!(
                    "output {} {mine_nullable}, Spark {} {nullable}",
                    type_text(&mine),
                    type_text(data_type)
                ));
            }
            if let Output::Value { .. } = output
                && let Some(problem) = compare_conversions(tree, call, conversions)
            {
                return Some(problem);
            }
            let spark_name = match name.strip_prefix('(') {
                Some(rest)
                    if rest
                        .split('(')
                        .next()
                        .is_some_and(|word| word.eq_ignore_ascii_case(display)) =>
                {
                    display
                }
                Some(_) | None => name.split('(').next().unwrap_or_default(),
            };
            if matches!(output, Output::Value { .. })
                && spark_name != display
                && !(written != key && spark_name == written)
            {
                return Some(format!("display {display}, Spark {name}"));
            }
            None
        }
        (
            Typed::Refused {
                condition,
                parameters,
            },
            Ours::Refused(error),
        ) => {
            if error.condition().name() != condition {
                return Some(format!("refused {}, Spark {condition}", error.message()));
            }
            let mine: BTreeMap<String, String> = error
                .parameters()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            let spark: BTreeMap<String, String> = parameters.iter().cloned().collect();
            if mine == spark {
                return None;
            }
            Some(
                crate::printing::collation_printing(&mine, &spark)
                    .unwrap_or_else(|| format!("parameters {mine:?}, Spark {spark:?}")),
            )
        }
        (Typed::Typed { data_type, .. }, Ours::Refused(error)) => Some(format!(
            "refused {}, Spark typed {}",
            error.message(),
            type_text(data_type)
        )),
        (
            Typed::Refused {
                condition,
                parameters,
            },
            Ours::Bound { output, .. },
        ) => Some(format!(
            "bound {output:?}, Spark {condition} {parameters:?}"
        )),
        (Typed::Unheld(_), _) => None,
    }
}

#[derive(Default)]
pub struct Tally {
    pub cells: BTreeMap<String, usize>,
    pub functions: BTreeMap<String, std::collections::BTreeSet<String>>,
    pub off: Vec<String>,
    pub unread: Vec<String>,
    pub unknown: usize,
    pub metadata: usize,
    pub not_yet: usize,
    pub not_yet_by: BTreeMap<String, usize>,
    pub known: BTreeMap<&'static str, usize>,
}

enum Outcome {
    Agrees,
    Known(&'static str),
    Off(String),
}

struct Case<'a> {
    id: &'a str,
    name: &'a str,
    key: &'a str,
    display: &'a str,
    call: &'a Call,
    ansi: bool,
    ntz: bool,
}

fn outcome(lookup: &Assembled, case: &Case<'_>, answer: &Typed, found: &Ours) -> Outcome {
    let written = case.name.to_lowercase();
    let Some(problem) = judge(answer, found, case.call, case.display, &written, case.key) else {
        return Outcome::Agrees;
    };
    let primary = (case.key != written)
        .then(|| ours(lookup, case.key, case.call, case.ansi, case.ntz))
        .flatten();
    if let Some(primary) = &primary
        && judge(answer, primary, case.call, case.key, case.key, case.key).is_none()
    {
        return Outcome::Agrees;
    }
    let rest =
        |typed: &Typed| judge(typed, found, case.call, case.display, &written, case.key).is_none();
    if let Some(name) = crate::known::recorded(case.id, case.ansi, answer, found, &rest) {
        return Outcome::Known(name);
    }
    let declared = lookup
        .candidates(&written)
        .first()
        .map(|declaration| declaration.expected_counts())
        .unwrap_or_default();
    if let Some(reason) = crate::known::parameter_class(&written, &declared, answer, found) {
        return Outcome::Known(reason);
    }
    match known(&written, &problem) {
        Some(reason) => Outcome::Known(reason),
        None => Outcome::Off(problem),
    }
}

pub fn shown_and_key(lookup: &Assembled, name: &str) -> (String, String) {
    let candidates = lookup.candidates(&name.to_lowercase());
    let Some(first) = candidates.first() else {
        return (name.to_string(), String::new());
    };
    let display = if first.display().0 == first.id().name() {
        name.to_lowercase()
    } else {
        first.display().0.to_string()
    };
    (display, first.id().name().to_string())
}

pub fn run(lookup: &Assembled, families: &BTreeMap<String, String>, answers: &[Answer]) -> Tally {
    let mut tally = Tally::default();
    for answer in answers {
        let Ok(typing) = answer.typing() else {
            continue;
        };
        let question = answer.request().question();
        let Some((name, mut parts)) = split_call(question) else {
            continue;
        };
        if name == "extract"
            && let [single] = parts.as_slice()
            && let Some((field, source)) = single.split_once(" FROM ")
        {
            parts = vec![format!("'{field}'"), source.to_string()];
        }
        let Some(parts) = parts
            .iter()
            .map(|part| written(part))
            .collect::<Option<Vec<_>>>()
        else {
            tally.unread.push(answer.id().to_string());
            continue;
        };
        let ntz = answer.provenance().setting("spark.sql.timestampType") == Some("TIMESTAMP_NTZ");
        let windowed = question.contains(" OVER (");
        for tuple in typing.tuples() {
            if let Typed::Refused { condition, .. } = &tuple.answer
                && condition.starts_with("UNRESOLVED_COLUMN")
            {
                continue;
            }
            for ansi in [true, false] {
                if !tuple.modes.covers(ansi) {
                    continue;
                }
                let (called, call) = crate::structs::called(&name, typing, &parts, &tuple.tuple);
                let found = (!crate::structs::names_a_field(&name, &parts))
                    .then(|| ours(lookup, called, &call, ansi, ntz));
                let Some(mut found) = found.flatten() else {
                    *tally.not_yet_by.entry(name.to_lowercase()).or_default() += 1;
                    continue;
                };
                if windowed && let Ours::Bound { conversions, .. } = &mut found {
                    conversions.clear();
                }
                let (display, key) = shown_and_key(lookup, called);
                let family = families.get(&key).cloned().unwrap_or_default();
                *tally.cells.entry(family.clone()).or_default() += 1;
                tally
                    .functions
                    .entry(family)
                    .or_default()
                    .insert(key.clone());
                if let (Typed::Refused { condition, .. }, Ours::Refused(_)) =
                    (&tuple.answer, &found)
                    && condition == "UNKNOWN"
                {
                    tally.unknown += 1;
                    continue;
                }
                if let Ours::Refused(error) = &found
                    && error.condition() == repark_error::Condition::ReparkNotSupportedYet
                {
                    tally.not_yet += 1;
                    *tally.not_yet_by.entry(key.clone()).or_default() += 1;
                    continue;
                }
                if let (Typed::Typed { .. }, Ours::Refused(error)) = (&tuple.answer, &found)
                    && error.condition() == repark_error::Condition::ReparkFunctionInvalid
                    && error.message().contains("field metadata")
                {
                    tally.metadata += 1;
                    continue;
                }
                let case = Case {
                    id: answer.id(),
                    name: &name,
                    key: &key,
                    display: &display,
                    call: &call,
                    ansi,
                    ntz,
                };
                match outcome(lookup, &case, &tuple.answer, &found) {
                    Outcome::Agrees => {}
                    Outcome::Known(reason) => *tally.known.entry(reason).or_default() += 1,
                    Outcome::Off(problem) => tally.off.push(format!(
                        "{} {:?} {}: {problem}",
                        answer.id(),
                        tuple.tuple,
                        if ansi { "ansi" } else { "legacy" }
                    )),
                }
            }
        }
    }
    tally
}

pub fn declared_families() -> BTreeMap<String, String> {
    FAMILIES
        .iter()
        .flat_map(|name| {
            family(name)
                .into_iter()
                .map(|declaration| (declaration.id().name().to_string(), (*name).to_string()))
        })
        .collect()
}

pub struct Summary {
    pub known: BTreeMap<&'static str, usize>,
    pub cells: usize,
    pub per_family: BTreeMap<String, (usize, std::collections::BTreeSet<String>)>,
    pub off: Vec<String>,
    pub unread: Vec<String>,
    pub unknown: usize,
    pub metadata: usize,
    pub not_yet: usize,
    pub per_set: Vec<(&'static str, usize, usize, usize, usize)>,
}

pub fn summary(lookup: &Assembled) -> Summary {
    let families = declared_families();
    let mut out = Summary {
        known: BTreeMap::new(),
        cells: 0,
        per_family: BTreeMap::new(),
        off: Vec::new(),
        unread: Vec::new(),
        unknown: 0,
        metadata: 0,
        not_yet: 0,
        per_set: Vec::new(),
    };
    for (name, set) in SETS.iter().zip(sets()) {
        let tally = run(lookup, &families, set.answers());
        out.per_set.push((
            name,
            tally.cells.values().sum(),
            tally.off.len(),
            tally.known.values().sum(),
            tally.not_yet,
        ));
        for (family, count) in &tally.cells {
            out.cells += count;
            out.per_family.entry(family.clone()).or_default().0 += count;
        }
        for (family, functions) in tally.functions {
            out.per_family
                .entry(family)
                .or_default()
                .1
                .extend(functions);
        }
        out.off.extend(tally.off);
        out.unread.extend(tally.unread);
        out.unknown += tally.unknown;
        out.metadata += tally.metadata;
        out.not_yet += tally.not_yet;
        for (reason, count) in tally.known {
            *out.known.entry(reason).or_default() += count;
        }
    }
    out
}

#[test]
fn every_declared_function_equals_spark_on_its_cells_in_both_modes() {
    let found = summary(&Assembled::new());
    for (family, (count, functions)) in &found.per_family {
        eprintln!(
            "family {family}: {} functions measured, {count} cell-modes",
            functions.len()
        );
    }
    eprintln!(
        "{} cell-modes, {} differ, {} refused by both where Spark names no condition, {} where the signature holds no field metadata, {} refused by name as not yet, {} requests unread",
        found.cells,
        found.off.len(),
        found.unknown,
        found.metadata,
        found.not_yet,
        found.unread.len()
    );
    for (reason, count) in &found.known {
        eprintln!("known {count}: {reason}");
    }
    for (set, cells, off, known, not_yet) in &found.per_set {
        eprintln!("set {set}: {cells} cell-modes, {off} differ, {known} known, {not_yet} not yet");
    }
    for id in &found.unread {
        eprintln!("  unread {id}");
    }
    for line in &found.off {
        eprintln!("  off {line}");
    }
    assert!(
        found.off.is_empty(),
        "{} of {} cell-modes differ",
        found.off.len(),
        found.cells
    );
    let recorded = crate::known::recorded_problems(&found.known);
    assert!(recorded.is_empty(), "{recorded:#?}");
}

#[test]
fn no_function_is_declared_without_cells() {
    let found = summary(&Assembled::new());
    let measured: std::collections::BTreeSet<String> = found
        .per_family
        .values()
        .flat_map(|(_, functions)| functions.iter().cloned())
        .collect();
    let unmeasured: Vec<String> = declared_families()
        .into_keys()
        .filter(|name| !measured.contains(name))
        .collect();
    assert!(
        unmeasured.is_empty(),
        "declared without cells: {unmeasured:?}"
    );
}

#[test]
fn no_cell_of_set_f3_is_refused_by_name_as_not_yet() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/families");
    let set = AnswerSet::load(&root.join("f3.requests.txt"), &root.join("f3.answers.txt"))
        .unwrap_or_else(|error| panic!("f3: {error:?}"));
    let tally = run(&Assembled::new(), &declared_families(), set.answers());
    let cells: usize = tally.cells.values().sum();
    assert!(
        cells > 0 && tally.not_yet == 0,
        "set f3: {cells} cell-modes, {} refused by name as not yet",
        tally.not_yet
    );
}
