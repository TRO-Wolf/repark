use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::LazyLock;

use repark_analyzer::WithinGroupRole;
use repark_plan_logical::{
    AggregateDef, Cast, CastKind, ColumnId, Expr, Grouping, Plan, Project, ProjectItem, SetKind,
    Statement, SubqueryKind,
};
use repark_testkit::stored::{Answer, AnswerSet};
use repark_types::DataType;

use crate::composed::{Engine, compare_with_file, judge_all, lines, shape_of, world_cells};
use crate::sorted::{normal, raw_end};
use crate::support::fixture;
use repark_semantics_spark::SPARK_AGGREGATES;

mod canon;
mod lateral;
mod sets;

pub fn aggregated() -> AnswerSet {
    AnswerSet::load(
        &fixture("aggregated.requests.txt"),
        &fixture("aggregated.answers.txt"),
    )
    .unwrap()
}

#[derive(Clone, Default)]
pub struct Seen {
    names: BTreeMap<ColumnId, String>,
    targets: bool,
}

impl Seen {
    pub fn new() -> Seen {
        Seen::default()
    }

    pub fn with_targets() -> Seen {
        Seen {
            names: BTreeMap::new(),
            targets: true,
        }
    }

    pub fn insert(&mut self, id: ColumnId, text: String) {
        self.names.insert(id, text);
    }
}

const SPARK_CLASSES: &[(&str, &str)] = &[
    ("+", "add"),
    ("-", "subtract"),
    ("*", "multiply"),
    ("/", "divide"),
    ("%", "remainder"),
    ("=", "equalto"),
    ("==", "equalto"),
    ("<=>", "equalnullsafe"),
    (">", "greaterthan"),
    (">=", "greaterthanorequal"),
    ("<", "lessthan"),
    ("<=", "lessthanorequal"),
    ("&", "bitwiseand"),
    ("|", "bitwiseor"),
    ("^", "bitwisexor"),
    ("~", "bitwisenot"),
    ("negative", "unaryminus"),
    ("avg", "average"),
    ("mean", "average"),
    ("arrayagg", "collectlist"),
    ("approxcountdistinct", "hyperloglogplusplus"),
    ("firstvalue", "first"),
    ("lastvalue", "last"),
    ("namedstruct", "createnamedstruct"),
    ("array", "createarray"),
    ("map", "createmap"),
    ("std", "stddevsamp"),
    ("stddev", "stddevsamp"),
    ("variance", "variancesamp"),
    ("varsamp", "variancesamp"),
    ("varpop", "variancepop"),
    ("every", "booland"),
    ("some", "boolor"),
    ("any", "boolor"),
    ("covarpop", "covpopulation"),
    ("covarsamp", "covsample"),
    ("percentileapprox", "approximatepercentile"),
    ("approxpercentile", "approximatepercentile"),
    ("bitand", "bitandagg"),
    ("bitor", "bitoragg"),
    ("bitxor", "bitxoragg"),
    ("div", "integraldivide"),
    ("split", "stringsplit"),
];

fn canonical(head: &str) -> String {
    let flat: String = head
        .chars()
        .filter(|found| *found != '_')
        .flat_map(char::to_lowercase)
        .collect();
    SPARK_CLASSES
        .iter()
        .find(|(name, _)| *name == flat)
        .map_or(flat, |(_, class)| (*class).to_string())
}

fn word_end(chars: &[char], mut end: usize) -> usize {
    while chars
        .get(end)
        .is_some_and(|found| *found != ' ' && *found != ')')
    {
        end += 1;
    }
    end
}

pub fn written(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    let mut at = 0;
    while let Some(&found) = chars.get(at) {
        if found != '(' {
            out.push(found);
            at += 1;
            continue;
        }
        let end = word_end(&chars, at + 1);
        let head: String = chars[at + 1..end].iter().collect();
        if head == "lit" || head == "attribute" {
            let close = raw_end(&chars, end);
            let raw: String = chars[end..close].iter().collect();
            let raw = if head == "lit" {
                raw
            } else {
                raw.to_lowercase()
            };
            out.push('(');
            out.push_str(&head);
            out.push_str(&raw);
            out.push(')');
            at = close + 1;
            continue;
        }
        out.push('(');
        out.push_str(&canonical(&head));
        at = end;
        if head == "aggregate" {
            let named = word_end(&chars, end + 1);
            let name: String = chars[end + 1..named].iter().collect();
            out.push(' ');
            out.push_str(&canonical(&name));
            at = named;
        }
    }
    out
}

pub fn headed(head: &str, parts: Vec<String>) -> String {
    let mut all = vec![head.to_string()];
    all.extend(parts);
    format!("({})", all.join(" "))
}

fn is_collation_cast(cast: &Cast) -> bool {
    cast.kind == CastKind::Explicit
        && cast.nullable == cast.input.nullable()
        && matches!(
            (cast.input.data_type(), &cast.data_type),
            (DataType::String(from), DataType::String(to)) if from != *to
        )
}

pub fn call_parts(
    definition: &AggregateDef,
    columns: &[ColumnId],
    seen: &Seen,
) -> (String, Vec<String>) {
    let name = definition.call.signature.id().name();
    let role = SPARK_AGGREGATES
        .ordered
        .rule
        .iter()
        .find(|(known, _)| *known == name)
        .map(|(_, role)| *role);
    let shown = if SPARK_AGGREGATES.spelled.rule.1.contains(&name)
        || matches!(role, Some(WithinGroupRole::Mode))
    {
        1
    } else {
        usize::MAX
    };
    let mut parts = Vec::new();
    if matches!(
        role,
        Some(WithinGroupRole::OrderedInput | WithinGroupRole::Mode)
    ) {
        parts.extend(
            definition
                .call
                .order
                .iter()
                .map(|key| render(&key.value, columns, seen)),
        );
    }
    parts.extend(
        definition
            .call
            .arguments
            .iter()
            .take(shown)
            .map(|argument| render(argument, columns, seen)),
    );
    if matches!(role, Some(WithinGroupRole::OrderKeys)) {
        parts.extend(
            definition
                .call
                .order
                .iter()
                .map(|key| headed("SortOrder", vec![render(&key.value, columns, seen)])),
        );
    }
    (name.to_string(), parts)
}

pub fn render(expr: &Expr, columns: &[ColumnId], seen: &Seen) -> String {
    let inner = |value: &Expr| render(value, columns, seen);
    match expr {
        Expr::Column(reference) => match columns.iter().position(|id| *id == reference.id) {
            Some(at) => format!("(col {at})"),
            None => seen
                .names
                .get(&reference.id)
                .cloned()
                .unwrap_or_else(|| "(attribute ?)".to_string()),
        },
        Expr::Field(access) => format!("(field {} {})", inner(&access.input), access.ordinal),
        Expr::Element(access) => {
            let kind = if matches!(access.input.data_type(), DataType::Map { .. }) {
                "value"
            } else {
                "item"
            };
            format!("({kind} {} {})", inner(&access.input), inner(&access.key))
        }
        Expr::Literal(value) => format!("(lit {})", value.sql()),
        Expr::Call(call) => {
            let name = match call.signature.id().name() {
                "transform" => "arraytransform",
                "filter" => "arrayfilter",
                "exists" => "arrayexists",
                "forall" => "arrayforall",
                other => other,
            };
            let mut parts: Vec<String> = call.arguments.iter().map(inner).collect();
            if name == "split" && parts.len() == 2 {
                parts.push("(lit -1)".to_string());
            }
            headed(name, parts)
        }
        Expr::Cast(cast) if is_collation_cast(cast) => {
            format!("(Collate {} (ResolvedCollation))", inner(&cast.input))
        }
        Expr::Cast(cast) if seen.targets => {
            format!("(Cast {} {})", inner(&cast.input), cast.data_type.sql())
        }
        Expr::Cast(cast) => format!("(Cast {})", inner(&cast.input)),
        Expr::Case(case) => {
            let mut parts = Vec::new();
            for when in &case.branches {
                parts.push(inner(&when.condition));
                parts.push(inner(&when.value));
            }
            parts.extend(case.otherwise.as_deref().map(inner));
            headed("CaseWhen", parts)
        }
        Expr::Subquery(subquery) => {
            let outer: Vec<String> = outer_uses(&subquery.plan)
                .into_iter()
                .map(|id| match columns.iter().position(|found| *found == id) {
                    Some(at) => format!("(col {at})"),
                    None => "(attribute ?)".to_string(),
                })
                .collect();
            match &subquery.kind {
                SubqueryKind::Scalar => headed("ScalarSubquery", outer),
                SubqueryKind::Exists => headed("Exists", outer),
                SubqueryKind::In { values } => {
                    let mut parts: Vec<String> = values.iter().map(inner).collect();
                    parts.push(headed("ListQuery", outer));
                    headed("InSubquery", parts)
                }
                SubqueryKind::Quantified { .. } => "(fn)".to_string(),
            }
        }
        Expr::Outer(reference) => format!(
            "(outer {})",
            seen.names
                .get(&reference.id)
                .map_or("(attribute ?)", String::as_str)
        ),
        Expr::Variable(_) => "(namedlambdavariable)".to_string(),
        Expr::Lambda(lambda) => {
            let mut parts = vec![inner(&lambda.body)];
            parts.extend(
                lambda
                    .parameters
                    .iter()
                    .map(|_| "(namedlambdavariable)".to_string()),
            );
            headed("lambdafunction", parts)
        }
    }
}

pub fn outer_uses(plan: &Plan) -> Vec<ColumnId> {
    let mut found = Vec::new();
    let mut nodes = vec![plan];
    while let Some(node) = nodes.pop() {
        let mut pending: Vec<&Expr> = node.expressions().into_iter().rev().collect();
        while let Some(expr) = pending.pop() {
            if let Expr::Outer(reference) = expr {
                found.push(reference.id);
            }
            pending.extend(expr.children().into_iter().rev());
        }
        nodes.extend(node.inputs().into_iter().rev());
    }
    found
}

pub fn is_distinct(node: &Plan, parent: Option<&Plan>) -> bool {
    matches!(node, Plan::Aggregate(aggregate)
        if aggregate.aggregates.is_empty()
            && matches!(aggregate.grouping, Grouping::Plain)
            && !matches!(parent, Some(Plan::Project(_))))
}

fn hides(project: &Project) -> bool {
    let mut current = project.input.as_ref();
    loop {
        current = match current {
            Plan::Sort(node) => &node.input,
            Plan::Filter(node) => &node.input,
            Plan::Limit(node) => &node.input,
            Plan::Project(below) => {
                return below.items.len() > project.items.len()
                    && project
                        .items
                        .iter()
                        .all(|kept| below.items.iter().any(|shown| shown.id() == kept.id()));
            }
            _ => return false,
        };
    }
}

fn alias_level(project: &Project) -> bool {
    let mut current = project;
    loop {
        let below: Vec<ColumnId> = current.input.shows().iter().map(|shown| shown.id).collect();
        let Some((kept, defined)) = current.items.split_at_checked(below.len()) else {
            return false;
        };
        let keeps = kept
            .iter()
            .zip(&below)
            .all(|(item, id)| matches!(item, ProjectItem::Keep(found) if found.id == *id));
        if !keeps
            || defined.is_empty()
            || !defined
                .iter()
                .all(|item| matches!(item, ProjectItem::Define(_)))
        {
            return false;
        }
        match current.input.as_ref() {
            Plan::Aggregate(_) => return true,
            Plan::Project(next) => current = next,
            _ => return false,
        }
    }
}

fn chain(plan: &Plan) -> (Vec<&Plan>, &Plan, bool) {
    let mut nodes: Vec<&Plan> = Vec::new();
    let mut current = plan;
    let mut selected = false;
    let mut grouped = false;
    let mut lateral = false;
    loop {
        let parent = nodes.last().copied();
        let next = match current {
            Plan::Filter(node) => &node.input,
            Plan::Project(node) if !selected => {
                selected = !hides(node);
                &node.input
            }
            Plan::Project(node) if !grouped && alias_level(node) => {
                lateral = true;
                &node.input
            }
            Plan::Sort(node) if !selected => &node.input,
            Plan::Limit(node) if !selected => &node.input,
            Plan::Aggregate(node)
                if !grouped && (!selected || matches!(parent, Some(Plan::Project(_)))) =>
            {
                grouped = !is_distinct(current, parent);
                &node.input
            }
            _ => return (nodes, current, lateral),
        };
        nodes.push(current);
        current = next;
    }
}

fn pretty(expr: &Expr, names: &BTreeMap<ColumnId, String>) -> String {
    match expr {
        Expr::Column(reference) => names.get(&reference.id).cloned().unwrap_or_default(),
        Expr::Literal(value) => {
            let sql = value.sql();
            sql.strip_prefix('\'')
                .and_then(|inner| inner.strip_suffix('\''))
                .map_or_else(|| sql.clone(), str::to_string)
        }
        Expr::Cast(cast) => pretty(&cast.input, names),
        Expr::Call(call) => {
            let name = call.signature.id().name();
            let parts: Vec<String> = call
                .arguments
                .iter()
                .map(|argument| pretty(argument, names))
                .collect();
            match parts.as_slice() {
                [left, right] if !name.chars().any(char::is_alphanumeric) => {
                    format!("({left} {name} {right})")
                }
                _ => format!("{name}({})", parts.join(", ")),
            }
        }
        _ => "?".to_string(),
    }
}

fn lateral_seen(
    nodes: &[&Plan],
    relation: &Plan,
    columns: &[ColumnId],
    targets: bool,
) -> (Seen, Vec<(String, String)>) {
    let mut names: BTreeMap<ColumnId, String> = relation
        .produced()
        .iter()
        .map(|column| (column.id, column.label.clone()))
        .collect();
    let mut late = Seen {
        names: BTreeMap::new(),
        targets,
    };
    let mut swaps = Vec::new();
    for node in nodes.iter().rev() {
        match node {
            Plan::Aggregate(aggregate) => {
                for key in &aggregate.keys {
                    if let ProjectItem::Define(definition) = key {
                        let name = pretty(&definition.value, &names);
                        late.insert(definition.column.id, format!("(attribute {name})"));
                        names.insert(definition.column.id, name);
                    }
                }
                for definition in &aggregate.aggregates {
                    let name = definition.column.label.clone();
                    late.insert(definition.column.id, format!("(attribute {name})"));
                    names.insert(definition.column.id, name);
                }
            }
            Plan::Project(project) => {
                for item in &project.items {
                    let ProjectItem::Define(definition) = item else {
                        continue;
                    };
                    let label = definition.column.label.clone();
                    let attribute = format!("(attribute {label})");
                    let text = match &definition.value {
                        Expr::Column(read) => match columns.iter().position(|id| *id == read.id) {
                            Some(at) => format!("(col {at})"),
                            None => format!(
                                "(attribute {})",
                                names.get(&read.id).map_or("?", String::as_str)
                            ),
                        },
                        Expr::Literal(_) => attribute,
                        value => {
                            swaps.push((render(value, columns, &late), attribute.clone()));
                            attribute
                        }
                    };
                    late.insert(definition.column.id, text);
                    names.insert(definition.column.id, label);
                }
            }
            _ => {}
        }
    }
    swaps.sort_by_key(|(text, _)| std::cmp::Reverse(text.len()));
    (late, swaps)
}

fn swapped(text: String, swaps: &[(String, String)]) -> String {
    swaps
        .iter()
        .fold(text, |text, (value, named)| text.replace(value, named))
}

fn define(seen: &mut Seen, items: &[ProjectItem], columns: &[ColumnId]) {
    for item in items {
        if let ProjectItem::Define(definition) = item {
            let text = render(&definition.value, columns, seen);
            seen.insert(definition.column.id, text);
        }
    }
}

fn repeats(sets: &[Vec<u32>]) -> bool {
    let mut seen: Vec<Vec<u32>> = Vec::with_capacity(sets.len());
    for set in sets {
        let mut set = set.clone();
        set.sort_unstable();
        set.dedup();
        if seen.contains(&set) {
            return true;
        }
        seen.push(set);
    }
    false
}

fn above_sets(nodes: &[&Plan], columns: &[ColumnId]) -> (usize, Vec<ColumnId>) {
    for (at, node) in nodes.iter().enumerate() {
        if let Plan::Aggregate(aggregate) = node
            && let Grouping::Sets { id, .. } = &aggregate.grouping
        {
            let keys: Vec<ColumnId> = aggregate
                .keys
                .iter()
                .map(|key| match key {
                    ProjectItem::Keep(kept) => kept.id,
                    ProjectItem::Define(definition) => definition.column.id,
                })
                .collect();
            let shown = columns
                .iter()
                .map(|id| {
                    if keys.contains(id) {
                        ColumnId::new(u64::MAX)
                    } else {
                        *id
                    }
                })
                .chain(keys.iter().copied())
                .chain(std::iter::once(id.id))
                .collect();
            return (at, shown);
        }
    }
    (0, columns.to_vec())
}

pub fn engine_lines(statement: &Statement) -> [Vec<String>; 3] {
    lines_seen(statement, Seen::new())
}

pub fn lines_seen(statement: &Statement, mut seen: Seen) -> [Vec<String>; 3] {
    let Statement::Query(query) = statement else {
        return [Vec::new(), Vec::new(), Vec::new()];
    };
    let (nodes, relation, lateral) = chain(&query.input);
    let columns: Vec<ColumnId> = relation.shows().iter().map(|shown| shown.id).collect();
    let (sets_at, above) = above_sets(&nodes, &columns);
    for (at, node) in nodes.iter().enumerate().rev() {
        let shown = if at < sets_at { &above } else { &columns };
        match node {
            Plan::Project(project) => define(&mut seen, &project.items, shown),
            Plan::Aggregate(aggregate) => {
                define(&mut seen, &aggregate.keys, &columns);
                for definition in &aggregate.aggregates {
                    let (name, parts) = call_parts(definition, &columns, &seen);
                    let call = headed("AggregateExpression", vec![headed(&name, parts)]);
                    seen.insert(definition.column.id, call);
                }
            }
            _ => {}
        }
    }
    let (late, swaps) = if lateral {
        lateral_seen(&nodes, relation, &columns, seen.targets)
    } else {
        (seen.clone(), Vec::new())
    };
    let mut keys = Vec::new();
    let mut filters = Vec::new();
    let mut aggregates = Vec::new();
    for (at, node) in nodes.iter().enumerate() {
        let parent = at
            .checked_sub(1)
            .and_then(|above| nodes.get(above))
            .copied();
        let shown = if at < sets_at { &above } else { &columns };
        match node {
            Plan::Sort(sort) => {
                for key in &sort.keys {
                    keys.push(format!(
                        "(order {} {} {})",
                        if key.ascending { "asc" } else { "desc" },
                        if key.nulls_first {
                            "nulls_first"
                        } else {
                            "nulls_last"
                        },
                        swapped(render(&key.value, shown, &late), &swaps)
                    ));
                }
            }
            Plan::Aggregate(_) if is_distinct(node, parent) => {
                keys.push("(distinct)".to_string());
            }
            Plan::Aggregate(aggregate) => {
                for definition in &aggregate.aggregates {
                    let (name, parts) = call_parts(definition, &columns, &seen);
                    let mode = if definition.call.distinct {
                        "distinct"
                    } else {
                        "all"
                    };
                    aggregates.push(headed(&format!("aggregate {name} {mode}"), parts));
                }
                if let Grouping::Sets { sets, .. } = &aggregate.grouping {
                    let width = aggregate.keys.len() + 1 + usize::from(repeats(sets));
                    for at in columns.len()..columns.len() + width {
                        keys.push(format!("(group (col {at}))"));
                    }
                    continue;
                }
                for key in &aggregate.keys {
                    let value = match key {
                        ProjectItem::Keep(reference) => Expr::Column(reference.clone()),
                        ProjectItem::Define(definition) => definition.value.clone(),
                    };
                    keys.push(format!("(group {})", render(&value, &columns, &seen)));
                }
            }
            Plan::Filter(filter) => {
                filters.push(swapped(render(&filter.condition, shown, &late), &swaps));
            }
            _ => {}
        }
    }
    if nodes.is_empty()
        && matches!(relation, Plan::SetOperation(node) if node.distinct && node.kind == SetKind::Union)
    {
        keys.push("(distinct)".to_string());
    }
    [
        keys.iter().map(|key| written(key)).collect(),
        filters.iter().map(|filter| normal(filter)).collect(),
        calls(aggregates.iter().map(String::as_str)),
    ]
}

pub fn calls<'a>(lines: impl Iterator<Item = &'a str>) -> Vec<String> {
    let found: BTreeSet<String> = lines.map(written).collect();
    found.into_iter().collect()
}

pub fn spark_lines(answer: &Answer) -> [Vec<String>; 3] {
    let Ok(binding) = answer.binding() else {
        return [Vec::new(), Vec::new(), Vec::new()];
    };
    let keys = binding
        .bound()
        .iter()
        .filter(|line| {
            line.starts_with("(order ") || line.starts_with("(group ") || *line == "(distinct)"
        })
        .map(|line| written(line))
        .collect();
    let filters = binding.filters().iter().map(|line| normal(line)).collect();
    let aggregates = calls(
        binding
            .bound()
            .iter()
            .map(String::as_str)
            .filter(|line| line.starts_with("(aggregate ")),
    );
    [keys, filters, aggregates]
}

fn typed_cast(line: &str) -> bool {
    let bytes = line.as_bytes();
    let mut from = 0;
    while let Some(found) = line[from..].find("(Cast (") {
        let start = from + found + "(Cast ".len();
        let mut depth = 0usize;
        let mut at = start;
        while let Some(&byte) = bytes.get(at) {
            at += 1;
            depth = match byte {
                b'(' => depth + 1,
                b')' => depth.saturating_sub(1),
                _ => depth,
            };
            if depth == 0 {
                break;
            }
        }
        if bytes.get(at) == Some(&b' ') {
            return true;
        }
        from = start;
    }
    false
}

fn typed_casts(answer: &Answer) -> bool {
    answer.binding().is_ok_and(|binding| {
        binding
            .bound()
            .iter()
            .chain(binding.filters().iter())
            .any(|line| typed_cast(line))
    })
}

#[derive(Default)]
pub struct Aggregated {
    pub rows: BTreeSet<String>,
    pub crashes: Vec<String>,
    pub tally: BTreeMap<String, [usize; 3]>,
}

pub fn judge_aggregated<'a>(
    engine: &Engine,
    answers: impl IntoIterator<Item = &'a Answer>,
) -> Aggregated {
    let mut judged = Aggregated::default();
    for answer in answers {
        let shape = shape_of(answer.id());
        let one = judge_all(engine, [answer]);
        judged.crashes.extend(one.crashes.iter().cloned());
        if !one.crashes.is_empty() {
            continue;
        }
        let mut rows = one.rows;
        let walked = answer
            .binding()
            .is_ok_and(|binding| !binding.bound().is_empty() || !binding.filters().is_empty());
        if rows.is_empty()
            && !answer.is_refused()
            && let Ok(Ok(statement)) = engine.bind(answer)
        {
            rows.extend(set_row(answer.id(), &statement, &shape));
            if !walked {
                continue_counts(&mut judged, shape, rows, &one.tally);
                continue;
            }
            let seen = if typed_casts(answer) {
                Seen::with_targets()
            } else {
                Seen::new()
            };
            let [keys, filters, aggregates] = lines_seen(&statement, seen);
            let [spark_keys, spark_filters, spark_aggregates] = spark_lines(answer);
            for (field, mine, spark) in [
                ("keys", keys, spark_keys),
                ("filters", filters, spark_filters),
                ("aggregates", aggregates, spark_aggregates),
            ] {
                if mine != spark {
                    rows.insert(format!(
                        "{}\t{shape}\tbinding\t{field}\t{}\t{}",
                        answer.id(),
                        mine.join("; "),
                        spark.join("; ")
                    ));
                }
            }
        }
        continue_counts(&mut judged, shape, rows, &one.tally);
    }
    judged
}

fn continue_counts(
    judged: &mut Aggregated,
    shape: String,
    rows: BTreeSet<String>,
    tally: &BTreeMap<String, [usize; 3]>,
) {
    let counts = judged.tally.entry(shape).or_default();
    let [equal, refused, _] = tally.values().next().copied().unwrap_or_default();
    if rows.is_empty() {
        counts[0] += equal;
        counts[1] += refused;
    } else {
        counts[2] += 1;
    }
    judged.rows.extend(rows);
}

static SPARK_SETS: LazyLock<BTreeMap<String, String>> = LazyLock::new(|| {
    std::fs::read_to_string(fixture("expands.tsv"))
        .unwrap()
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .map(|(cell, sets)| (cell.to_string(), sets.to_string()))
        .collect()
});

pub fn engine_sets(statement: &Statement) -> String {
    let Statement::Query(query) = statement else {
        return String::new();
    };
    let mut found = Vec::new();
    let mut pending: Vec<&Plan> = vec![&query.input];
    while let Some(plan) = pending.pop() {
        if let Plan::Aggregate(node) = plan
            && let Grouping::Sets { sets, .. } = &node.grouping
        {
            let width = node.keys.len();
            let ids: Vec<String> = sets
                .iter()
                .map(|set| left_out(set, width).to_string())
                .collect();
            found.push(format!("{width}:{}", ids.join(",")));
        }
        pending.extend(plan.inputs());
    }
    found.join(";")
}

pub fn set_row(cell: &str, statement: &Statement, shape: &str) -> Option<String> {
    let mine = engine_sets(statement);
    let spark = SPARK_SETS.get(cell).map_or("", String::as_str);
    (mine != spark).then(|| format!("{cell}\t{shape}\tbinding\tsets\t{mine}\t{spark}"))
}

#[test]
fn every_stored_expand_names_a_cell_spark_answered_with_grouping_sets() {
    let sets = [aggregated(), crate::sorted::sorted()];
    let stored: BTreeMap<&str, &Answer> = sets
        .iter()
        .flat_map(AnswerSet::answers)
        .map(|answer| (answer.id(), answer))
        .collect();
    assert_eq!(SPARK_SETS.len(), 188);
    for cell in SPARK_SETS.keys() {
        let answer = stored.get(cell.as_str()).unwrap();
        assert!(!answer.is_refused(), "{cell}");
    }
}

#[test]
fn every_aggregated_cell_is_equal_to_spark_or_a_stored_difference() {
    let set = aggregated();
    let engine = Engine::new(&world_cells(&set));
    let judged = judge_aggregated(&engine, set.answers());
    for (shape, [equal, refused, differ]) in &judged.tally {
        eprintln!("aggregated {shape}: equal {equal} refused-equal {refused} differ {differ}");
    }
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
    let cells: usize = judged.tally.values().map(|c| c[0] + c[1] + c[2]).sum();
    assert_eq!(cells, set.answers().len());
    compare_with_file(&fixture("aggregated.differences.tsv"), &judged.rows);
}

#[test]
fn a_fresh_aggregated_set_named_by_the_environment_is_compared_by_field() {
    let Some(prefix) = std::env::var_os("REPARK_AGGREGATED_FRESH") else {
        return;
    };
    let prefix = PathBuf::from(prefix);
    let with = |end: &str| PathBuf::from(format!("{}{end}", prefix.display()));
    let set = AnswerSet::load(&with(".requests.txt"), &with(".answers.txt")).unwrap();
    let stored = aggregated();
    let mut worlds = world_cells(&stored);
    worlds.extend(world_cells(&set));
    let engine = Engine::new(&worlds);
    let judged = judge_aggregated(&engine, set.answers());
    let mut by_field: BTreeMap<String, usize> = BTreeMap::new();
    for row in &judged.rows {
        let fields: Vec<&str> = row.split('\t').collect();
        *by_field
            .entry(format!("{} {} {}", fields[1], fields[2], fields[3]))
            .or_default() += 1;
    }
    eprintln!(
        "fresh {}: {} cells, {} rows, crashes {}, by shape kind field {by_field:#?}",
        prefix.display(),
        set.answers().len(),
        judged.rows.len(),
        judged.crashes.len()
    );
    std::fs::write(
        with(".differences.tsv"),
        lines(judged.rows.iter().map(String::as_str)),
    )
    .unwrap();
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
}

fn aggregate_cells() -> Vec<&'static str> {
    let mut cells: Vec<&'static str> = Vec::new();
    for cited in [
        SPARK_AGGREGATES.sources.cells,
        SPARK_AGGREGATES.aliases.cells,
        SPARK_AGGREGATES.ordinal.cells,
        SPARK_AGGREGATES.all.cells,
        SPARK_AGGREGATES.missing.cells,
        SPARK_AGGREGATES.misplaced.cells,
        SPARK_AGGREGATES.ungroupable.cells,
        SPARK_AGGREGATES.having.cells,
        SPARK_AGGREGATES.spelled.cells,
    ] {
        cells.extend(cited.iter().copied());
    }
    cells.sort_unstable();
    cells.dedup();
    cells
}

fn unprinted_where(row: &str) -> bool {
    let fields: Vec<&str> = row.split('\t').collect();
    fields.get(4..6)
        == Some(&[
            "not yet: the output name of an expression in an error",
            "INVALID_WHERE_CONDITION",
        ])
}

#[test]
fn every_aggregate_rule_cites_an_aggregated_cell_that_agrees() {
    let set = aggregated();
    let engine = Engine::new(&world_cells(&set));
    let wanted = aggregate_cells();
    let chosen: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| wanted.contains(&answer.id()))
        .collect();
    assert_eq!(chosen.len(), wanted.len(), "a cited cell is missing");
    let judged = judge_aggregated(&engine, chosen);
    assert!(judged.crashes.is_empty(), "{:?}", judged.crashes);
    let disagreeing: Vec<&String> = judged
        .rows
        .iter()
        .filter(|row| !unprinted_where(row))
        .collect();
    assert!(disagreeing.is_empty(), "{disagreeing:#?}");
}

pub fn left_out(set: &[u32], width: usize) -> u64 {
    (0..width)
        .filter(|at| {
            !set.iter()
                .any(|key| usize::try_from(*key).ok() == Some(*at))
        })
        .map(|at| 1_u64 << (width - 1 - at))
        .sum()
}

#[test]
fn a_count_is_never_null_and_a_minimum_of_a_column_that_is_never_null_is_nullable() {
    let set = aggregated();
    let engine = Engine::new(&world_cells(&set));
    for (cell, wanted) in [("a3c.s1.each6", false), ("a3c.s1.each8", true)] {
        let answer = set.answers().iter().find(|a| a.id() == cell).unwrap();
        let Ok(Ok(statement)) = engine.bind(answer) else {
            panic!("{cell} did not bind");
        };
        assert_eq!(statement.output()[0].column.nullable, wanted, "{cell}");
        assert_eq!(answer.columns().unwrap()[0].nullable(), wanted, "{cell}");
    }
}
