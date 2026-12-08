use repark_analyzer::{Inputs, analyze};
use repark_conf::{Settings, Snapshot};
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::{Condition, Error, text};
use repark_function_api::Declaration;
use repark_plan_logical::{
    CastKind, ColumnId, Expr, Plan, ProjectItem, SetKind, Statement, validate,
};
use repark_semantics_spark::{Spark, declarations};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_testkit::stored::{Answer, AnswerSet, Entry, Typed, Typing};
use repark_types::{DataType, Field, MetadataValue, Schema};

use crate::support::{World, fixture, loaded, parse};
use crate::typing::differences::{known, only_the_data_type_differs};

pub const SETS: &[&str] = &["more", "ops1", "ops2", "extra", "fix", "fix2"];

pub fn typing_sets() -> Vec<AnswerSet> {
    SETS.iter()
        .filter_map(|set| {
            let answers = fixture(&format!("typing.{set}.answers.txt"));
            if !answers.exists() {
                return None;
            }
            Some(
                AnswerSet::load(&fixture(&format!("typing.{set}.requests.txt")), &answers).unwrap(),
            )
        })
        .collect()
}

pub struct Mine {
    pub functions: MemoryFunctions,
}

impl Mine {
    pub fn new() -> Mine {
        Mine::with(declarations().unwrap())
    }

    pub fn with(declarations: Vec<Declaration>) -> Mine {
        let mut all = declarations;
        all.extend(crate::typing::tables::test_functions());
        Mine {
            functions: MemoryFunctions::new(all).unwrap(),
        }
    }
}

fn described(field: &Field) -> Field {
    let declared = match field.metadata().get("__CHAR_VARCHAR_TYPE_STRING") {
        Some(MetadataValue::String(text)) => text.clone(),
        Some(_) | None => return field.clone(),
    };
    let length = |prefix: &str| {
        declared
            .strip_prefix(prefix)
            .and_then(|rest| rest.strip_suffix(')'))
            .and_then(|digits| digits.parse::<u64>().ok())
    };
    let data_type = match (length("char("), length("varchar(")) {
        (Some(n), _) => DataType::char(n).unwrap(),
        (None, Some(n)) => DataType::varchar(n).unwrap(),
        (None, None) => return field.clone(),
    };
    Field::new(field.name(), data_type, field.nullable())
}

pub struct Grid<'a> {
    pub answer: &'a Answer,
    pub typing: &'a Typing,
    pub world: World,
    pub arity: usize,
}

impl<'a> Grid<'a> {
    pub fn of(answer: &'a Answer) -> Result<Grid<'a>, ()> {
        let typing = answer.typing().map_err(|_| ())?;
        let arity = match answer.request().entry() {
            Some(Entry::Unary) => 1,
            Some(Entry::Binary) => 2,
            Some(Entry::Ternary) => 3,
            Some(_) | None => return Err(()),
        };
        let mut catalog = MemoryCatalog::new();
        catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
        let fields: Vec<Field> = typing.columns().iter().map(described).collect();
        let table = TableDescription::new(
            RelationName::named("spark_catalog", &["default"], "p"),
            "uuid-p",
            Schema::new(fields),
        );
        catalog.table(table, 0).unwrap();
        Ok(Grid {
            answer,
            typing,
            world: World {
                catalog,
                context: Context::spark(&[]),
            },
            arity,
        })
    }

    pub fn question(&self, tuple: &[usize]) -> String {
        let mut text = self.answer.request().question().to_string();
        for (slot, at) in tuple.iter().enumerate() {
            let name = self.typing.columns()[*at].name().to_string();
            text = text.replace(&format!("{{{slot}}}"), &name);
        }
        text
    }
}

pub fn snapshot(ansi: bool) -> Snapshot {
    snapshot_with(&[], ansi)
}

const RECORDER_SETTINGS: &[&str] = &[
    "spark.sql.ansi.enabled",
    "spark.sql.adaptive.enabled",
    "spark.sql.artifact.isolation.enabled",
    "spark.sql.session.timeZone",
    "spark.sql.shuffle.partitions",
    "spark.sql.warehouse.dir",
];

pub fn snapshot_with(cell: &[(String, String)], ansi: bool) -> Snapshot {
    let mut settings = Settings::new();
    for (key, value) in cell {
        if !RECORDER_SETTINGS.contains(&key.as_str()) {
            settings.set(key, value).unwrap();
        }
    }
    settings
        .set(
            "spark.sql.ansi.enabled",
            if ansi { "true" } else { "false" },
        )
        .unwrap();
    settings.snapshot()
}

pub const TEST_DECLARATIONS: &[&str] = &["coalesce", "array", "greatest", "if", "map"];

pub fn test_declaration(question: &str) -> Option<&'static str> {
    let lower = question.to_ascii_lowercase();
    TEST_DECLARATIONS.iter().copied().find(|name| {
        lower.match_indices(&format!("{name}(")).any(|(at, _)| {
            at == 0
                || !lower[..at]
                    .chars()
                    .next_back()
                    .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
        })
    })
}

pub const TRY_LOWER_BOUND: &str = "stores not null over an input that may be null";

pub fn bind(grid: &Grid<'_>, mine: &Mine, text: &str, ansi: bool) -> Result<Statement, Error> {
    bind_checked(grid, mine, text, ansi).map(|(statement, _)| statement)
}

pub fn bind_checked(
    grid: &Grid<'_>,
    mine: &Mine,
    text: &str,
    ansi: bool,
) -> Result<(Statement, Option<String>), Error> {
    let statement = parse(text)?;
    let context = grid.world.context.clone();
    let loaded = loaded(&grid.world, &context, &statement);
    let settings = snapshot_with(grid.answer.provenance().settings(), ansi);
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &context,
        views: &loaded.views,
        functions: &mine.functions,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    let bound = analyze(&statement, &inputs)?;
    match validate(&bound) {
        Ok(()) => Ok((bound, None)),
        Err(error) if error.message().contains(TRY_LOWER_BOUND) && text.contains("TRY_CAST") => {
            Ok((bound, Some(error.message())))
        }
        Err(error) => Err(Error::internal(format!(
            "invalid plan: {}",
            error.message()
        ))),
    }
}

fn columns_of(plan: &Plan) -> Vec<ColumnId> {
    let mut current = plan;
    loop {
        current = match current {
            Plan::Filter(filter) => &filter.input,
            Plan::Project(project) => &project.input,
            Plan::Scan(_)
            | Plan::Values(_)
            | Plan::Join(_)
            | Plan::DependentJoin(_)
            | Plan::Aggregate(_)
            | Plan::Window(_)
            | Plan::Generate(_)
            | Plan::Sort(_)
            | Plan::Limit(_)
            | Plan::SetOperation(_) => break,
        };
    }
    current.shows().iter().map(|shown| shown.id).collect()
}

fn tree_of(plan: &Plan) -> Option<String> {
    if let Plan::SetOperation(node) = plan {
        let class = match node.kind {
            SetKind::Union => "Union",
            SetKind::Intersect => "Intersect",
            SetKind::Except => "Except",
        };
        let mut parts = vec![class.to_string()];
        for input in &node.inputs {
            parts.push(tree_of(input)?);
        }
        let tree = format!("({})", parts.join(" "));
        if node.distinct && node.kind == SetKind::Union {
            return Some(format!("(Distinct {tree})"));
        }
        return Some(tree);
    }
    let Plan::Project(project) = plan else {
        return None;
    };
    let columns = columns_of(&project.input);
    let item = project.items.first()?;
    Some(match item {
        ProjectItem::Keep(reference) => columns
            .iter()
            .position(|id| *id == reference.id)
            .map_or_else(|| "(attribute)".to_string(), |at| format!("(col {at})")),
        ProjectItem::Define(definition) => render(&definition.value, &columns),
    })
}

pub fn print_value<T: text::Text>(value: &T) -> String {
    text::print_value(value)
        .expect("a stored text")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn render(expr: &Expr, columns: &[ColumnId]) -> String {
    let children = |exprs: Vec<&Expr>| -> String {
        let parts: Vec<String> = exprs.iter().map(|e| render(e, columns)).collect();
        if parts.is_empty() {
            "(*)".to_string()
        } else {
            format!("(* {})", parts.join(" "))
        }
    };
    match expr {
        Expr::Column(reference) => match columns.iter().position(|id| *id == reference.id) {
            Some(at) => format!("(col {at})"),
            None => "(attribute)".to_string(),
        },
        Expr::Literal(value) => {
            format!("(lit {} {})", value.sql(), print_value(&value.data_type()))
        }
        Expr::Cast(cast)
            if !matches!(*cast.input, Expr::Column(_) | Expr::Literal(_))
                && cast.input.data_type() == cast.data_type =>
        {
            render(&cast.input, columns)
        }
        Expr::Cast(cast) => {
            let word = match cast.kind {
                CastKind::Try => "try_cast",
                CastKind::Explicit | CastKind::Implicit | CastKind::Store => "cast",
            };
            format!(
                "({word} {} {})",
                print_value(&cast.data_type),
                render(&cast.input, columns)
            )
        }
        Expr::Call(_)
        | Expr::Case(_)
        | Expr::Field(_)
        | Expr::Element(_)
        | Expr::Outer(_)
        | Expr::Variable(_)
        | Expr::Lambda(_)
        | Expr::Subquery(_) => children(expr.children()),
    }
}

pub struct Found {
    pub tree: String,
    pub data_type: repark_types::DataType,
    pub nullable: bool,
    pub name: String,
}

pub fn rendered(statement: &Statement) -> Option<Found> {
    let Statement::Query(query) = statement else {
        return None;
    };
    let tree = tree_of(&query.input)?;
    let shown = statement.output();
    let first = shown.first()?;
    Some(Found {
        tree,
        data_type: first.column.data_type.clone(),
        nullable: first.column.nullable,
        name: query.columns.first()?.name.clone(),
    })
}

#[derive(Clone, Debug, PartialEq)]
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
                        None if character == ' ' || character == ')' => break,
                        None if character == '(' => {
                            let mut depth = 0;
                            while *at < characters.len() {
                                let inner = characters[*at];
                                atom.push(inner);
                                *at += 1;
                                if inner == '(' {
                                    depth += 1;
                                } else if inner == ')' {
                                    depth -= 1;
                                    if depth == 0 {
                                        break;
                                    }
                                }
                            }
                        }
                        None => {
                            if character == '\'' || character == '"' {
                                quote = Some(character);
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

fn substituted(node: Node, value: &Node) -> Node {
    match node {
        Node::List(items) if matches!(items.as_slice(), [Node::Atom(head)] if head == "CommonExpressionRef") => {
            value.clone()
        }
        Node::List(items) => Node::List(
            items
                .into_iter()
                .map(|item| substituted(item, value))
                .collect(),
        ),
        Node::Atom(_) => node,
    }
}

fn unshared(node: Node) -> Node {
    let Node::List(items) = node else {
        return node;
    };
    if let [
        Node::Atom(head),
        Node::Atom(kind),
        Node::Atom(word),
        Node::Atom(name),
        value,
    ] = items.as_slice()
        && head == "collate"
        && kind == "string"
        && word == "collate"
    {
        return Node::List(vec![
            Node::Atom("cast".to_string()),
            Node::List(vec![
                Node::Atom("string".to_string()),
                Node::Atom(format!("\"{name}\"")),
            ]),
            unshared(value.clone()),
        ]);
    }
    if let [Node::Atom(head), Node::List(with)] = items.as_slice()
        && head == "Between"
        && let [Node::Atom(kind), body, Node::List(definition)] = with.as_slice()
        && kind == "With"
        && let [Node::Atom(defined), value] = definition.as_slice()
        && defined == "CommonExpressionDef"
    {
        return substituted(body.clone(), value);
    }
    Node::List(items.into_iter().map(unshared).collect())
}

fn tidy(node: Node) -> Node {
    let Node::List(items) = node else {
        return node;
    };
    let mut items: Vec<Node> = items.into_iter().map(tidy).collect();
    if let Some(Node::Atom(head)) = items.first_mut()
        && head.chars().next().is_some_and(|c| c.is_ascii_uppercase())
    {
        *head = "*".to_string();
    }
    Node::List(items)
}

pub const KERNELS: &[&str] = &[
    "TimestampAddInterval",
    "TimeAddInterval",
    "SubtractTimes",
    "DateAdd",
    "DateSub",
    "DateAddInterval",
    "DateAddYMInterval",
    "TimestampAddYMInterval",
    "SubtractTimestamps",
    "SubtractDates",
    "DatetimeSub",
    "MultiplyInterval",
    "MultiplyYMInterval",
    "MultiplyDTInterval",
    "DivideInterval",
    "DivideYMInterval",
    "DivideDTInterval",
];

fn chains(node: &Node, above: &mut Vec<String>, out: &mut Vec<String>) {
    let Node::List(items) = node else {
        return;
    };
    let head = match items.first() {
        Some(Node::Atom(head)) => head.as_str(),
        Some(Node::List(_)) | None => return,
    };
    if head == "col" || head == "lit" {
        let mut chain = above.clone();
        chain.push(print_node(node));
        out.push(chain.join(" | "));
        return;
    }
    if (head == "cast" || head == "try_cast") && items.len() == 3 {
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

pub fn leaf_casts(tree: &str) -> Vec<String> {
    let characters: Vec<char> = tree.chars().collect();
    let mut at = 0;
    let mut out = Vec::new();
    for node in parse_nodes(&characters, &mut at) {
        chains(&node, &mut Vec::new(), &mut out);
    }
    out.sort();
    out
}

pub fn kernel(tree: &str) -> bool {
    KERNELS
        .iter()
        .any(|name| tree.contains(&format!("({name} ")))
}

pub fn normalized(tree: &str) -> String {
    let characters: Vec<char> = tree.chars().collect();
    let mut at = 0;
    let nodes = parse_nodes(&characters, &mut at);
    nodes
        .into_iter()
        .map(|node| print_node(&tidy(unshared(node))))
        .collect::<Vec<_>>()
        .join(" ")
}

pub enum Outcome {
    Equal {
        name_off: Option<String>,
        validator: bool,
    },
    RefusedEqual,
    NotYet(String),
    Known(&'static str),
    Off(String),
}

pub const METADATA: &str =
    "a call's result type holds no field metadata (repark-function-api's signature)";
pub const SET_RENAMED: &str = "plan-logical's validator compares a set operation's struct field names with case, so the analyzer casts a side whose names differ only in case; Spark keeps the side as it is";

pub const CASE_RENAMED: &str = "plan-logical's validator compares a CASE value's struct field names with case, so the analyzer casts a value whose names differ only in case; Spark keeps the value as it is";

fn stripped(node: Node) -> Node {
    let Node::List(items) = node else {
        return node;
    };
    if let [Node::Atom(head), _, inner] = items.as_slice()
        && head == "cast"
    {
        return stripped(inner.clone());
    }
    Node::List(items.into_iter().map(stripped).collect())
}

pub fn without_casts(tree: &str) -> String {
    let characters: Vec<char> = normalized(tree).chars().collect();
    let mut at = 0;
    parse_nodes(&characters, &mut at)
        .into_iter()
        .map(|node| print_node(&stripped(node)))
        .collect::<Vec<_>>()
        .join(" ")
}

pub const COLLATE_NULL: &str = "S2-1: Spark prints a struct of indeterminate collation as COLLATE NULL in dataType, the engine the inputs' types";

fn without_metadata(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(" :metadata [") {
        out.push_str(&rest[..at]);
        let tail = &rest[at + " :metadata [".len()..];
        let mut depth = 1;
        let mut end = tail.len();
        for (offset, character) in tail.char_indices() {
            match character {
                '[' => depth += 1,
                ']' => {
                    depth -= 1;
                    if depth == 0 {
                        end = offset + 1;
                        break;
                    }
                }
                _ => {}
            }
        }
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}

fn parameters(error: &Error) -> Vec<(String, String)> {
    let mut all: Vec<(String, String)> = error
        .parameters()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    all.sort();
    all
}

fn judge_typed(id: &str, spark: &Typed, statement: &Statement, validator: bool) -> Outcome {
    let Typed::Typed {
        tree,
        data_type,
        nullable,
        name,
    } = spark
    else {
        return Outcome::Off(format!("{id}: not a typed answer"));
    };
    let Some(mine) = rendered(statement) else {
        return Outcome::Off(format!("{id}: no projection"));
    };
    let shaped = normalized(tree) == normalized(&mine.tree)
        || (kernel(tree) && leaf_casts(tree) == leaf_casts(&mine.tree));
    let same = shaped && mine.data_type == *data_type && mine.nullable == *nullable;
    if !same
        && mine.data_type == *data_type
        && mine.nullable == *nullable
        && mine.name == *name
        && tree.contains("(CaseWhen ")
        && without_casts(tree) == without_casts(&mine.tree)
    {
        return Outcome::Known(CASE_RENAMED);
    }
    if !same
        && without_metadata(&normalized(tree)) == without_metadata(&normalized(&mine.tree))
        && without_metadata(&print_value(data_type)) == print_value(&mine.data_type)
        && mine.nullable == *nullable
    {
        return Outcome::Known(METADATA);
    }
    if !same
        && print_value(data_type) == print_value(&mine.data_type)
        && mine.nullable == *nullable
        && mine.name == *name
        && tree.starts_with("(Union ")
        && without_casts(tree) == without_casts(&mine.tree)
    {
        return Outcome::Known(SET_RENAMED);
    }
    if !same {
        return Outcome::Off(format!(
            "{id}: spark {} {} {nullable}; mine {} {} {}",
            normalized(tree),
            print_value(data_type),
            mine.tree,
            print_value(&mine.data_type),
            mine.nullable
        ));
    }
    let name_off =
        (mine.name != *name).then(|| format!("{id}: spark {name:?} mine {:?}", mine.name));
    Outcome::Equal {
        name_off,
        validator,
    }
}

pub fn judge(grid: &Grid<'_>, mine: &Mine, tuple: &[usize], ansi: bool, spark: &Typed) -> Outcome {
    let text = grid.question(tuple);
    let id = format!(
        "{}:{} {}",
        grid.answer.id(),
        tuple
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(","),
        if ansi { "ansi" } else { "legacy" }
    );
    let (found, validator) = match bind_checked(grid, mine, &text, ansi) {
        Ok((statement, refused)) => (Ok(statement), refused.is_some()),
        Err(error) => (Err(error), false),
    };
    if let Some(name) = test_declaration(grid.answer.request().question()) {
        return Outcome::NotYet(format!("{name}, whose rule here is a test's own"));
    }
    let outcome = match (spark, &found) {
        (_, Err(error)) if error.condition() == Condition::ReparkNotSupportedYet => {
            Outcome::NotYet(error.parameter("construct").unwrap_or("?").to_string())
        }
        (Typed::Unheld(reason), Ok(_) | Err(_)) => Outcome::NotYet(format!("unheld {reason}")),
        (Typed::Typed { .. }, Ok(statement)) => {
            judge_typed(&format!("{id}: {text}"), spark, statement, validator)
        }
        (Typed::Typed { tree, .. }, Err(error)) => Outcome::Off(format!(
            "{id}: {text}: spark {}; mine refused {}",
            normalized(tree),
            error.message()
        )),
        (Typed::Refused { condition, .. }, Ok(statement)) => Outcome::Off(format!(
            "{id}: {text}: spark refused {condition}; mine {}",
            rendered(statement).map_or_else(String::new, |found| found.tree)
        )),
        (
            Typed::Refused {
                condition,
                parameters: wanted,
            },
            Err(error),
        ) => {
            let mut wanted = wanted.clone();
            wanted.sort();
            if error.condition().name() == condition && parameters(error) == wanted {
                Outcome::RefusedEqual
            } else if error.condition().name() == condition
                && only_the_data_type_differs(&wanted, &parameters(error))
            {
                Outcome::Known(COLLATE_NULL)
            } else {
                Outcome::Off(format!(
                    "{id}: {text}: spark {condition} {wanted:?}; mine {} {:?}",
                    error.condition().name(),
                    parameters(error)
                ))
            }
        }
    };
    match outcome {
        Outcome::Off(line) => {
            known(grid.answer.id(), spark, &found).map_or(Outcome::Off(line), Outcome::Known)
        }
        other => other,
    }
}

pub fn judge_cell(grid: &Grid<'_>, mine: &Mine) -> Vec<Outcome> {
    let mut all = Vec::new();
    for found in grid.typing.tuples() {
        if found.tuple.len() != grid.arity {
            all.push(Outcome::Off(format!(
                "{}: a tuple of another arity",
                grid.answer.id()
            )));
            continue;
        }
        for ansi in [true, false] {
            if found.modes.covers(ansi) {
                all.push(judge(grid, mine, &found.tuple, ansi, &found.answer));
            }
        }
    }
    all
}

pub fn bind_plain(text: &str, ansi: bool, mine: &Mine) -> Result<Statement, Error> {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    let world = World {
        catalog,
        context: Context::spark(&[]),
    };
    let statement = parse(text)?;
    let loaded = loaded(&world, &world.context, &statement);
    let settings = snapshot(ansi);
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &world.context,
        views: &loaded.views,
        functions: &mine.functions,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    let bound = analyze(&statement, &inputs)?;
    validate(&bound)
        .map_err(|error| Error::internal(format!("invalid plan: {}", error.message())))?;
    Ok(bound)
}

pub fn bind_settled(answer: &Answer, ansi: bool, mine: &Mine) -> Result<Statement, Error> {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    let world = World {
        catalog,
        context: Context::spark(&[]),
    };
    let text = answer.request().question();
    let statement = parse(text)?;
    let loaded = loaded(&world, &world.context, &statement);
    let settings = snapshot_with(answer.provenance().settings(), ansi);
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &world.context,
        views: &loaded.views,
        functions: &mine.functions,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    analyze(&statement, &inputs)
}

pub fn first_item(statement: &Statement) -> Option<&Expr> {
    let Statement::Query(query) = statement else {
        return None;
    };
    let Plan::Project(project) = &query.input else {
        return None;
    };
    match project.items.first()? {
        ProjectItem::Define(definition) => Some(&definition.value),
        ProjectItem::Keep(_) => None,
    }
}

pub fn raised_outside(answer: &Answer) -> bool {
    answer
        .rows()
        .is_err_and(|error| error.to_string().contains("not recorded: failed: "))
}

pub fn tree_can_fail(expr: &Expr) -> bool {
    let mut pending = vec![expr];
    while let Some(current) = pending.pop() {
        let fails = match current {
            Expr::Call(call) => call.signature.can_fail(),
            Expr::Cast(cast) => repark_semantics_spark::can_fail(
                &cast.input.data_type(),
                &cast.data_type,
                cast.kind == CastKind::Try,
                cast.mode.ansi().unwrap_or(true),
            ),
            Expr::Column(_)
            | Expr::Outer(_)
            | Expr::Variable(_)
            | Expr::Literal(_)
            | Expr::Case(_)
            | Expr::Field(_)
            | Expr::Element(_)
            | Expr::Lambda(_)
            | Expr::Subquery(_) => false,
        };
        if fails {
            return true;
        }
        pending.extend(current.children());
    }
    false
}
