use std::collections::HashMap;
use std::fmt::Write as _;

use repark_error::Error;
use repark_error::stack::with_depth;
use repark_function_api::{FunctionId, Origin};

use crate::expr::{
    AggregateCall, CastKind, Expr, FrameBound, FrameUnit, Quantifier, SortKey, Subquery,
    SubqueryKind, WindowCall, WindowFunction,
};
use crate::id::{Column, ColumnId};
use crate::plan::{
    Aggregate, DependentJoin, DependentKind, Grouping, JoinKind, Plan, ProjectItem, SetKind,
};
use crate::statement::{Assignment, InsertMode, MergeAction, MergeWhen, Statement};
use crate::table::{CatalogRef, Scan, ScanSource, Selector, TableRef};
use crate::text::nesting;
use crate::walk::{Node, walk};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Explain {
    pub types: bool,
}

pub fn explain(statement: &Statement, options: Explain) -> Result<String, Error> {
    let depth = nesting(statement)?;
    with_depth(depth, || {
        let mut printer = Printer::new(statement, options);
        printer.statement(statement);
        printer.out
    })
}

struct Printer<'a> {
    out: String,
    labels: HashMap<ColumnId, &'a str>,
    types: bool,
    next: usize,
}

fn function_name(id: &FunctionId) -> String {
    match id.origin() {
        Origin::Builtin => id
            .to_string()
            .strip_prefix("builtin.")
            .map(str::to_string)
            .unwrap_or_default(),
        Origin::Session(_) => id.to_string(),
    }
}

impl<'a> Printer<'a> {
    fn new(statement: &'a Statement, options: Explain) -> Self {
        let mut labels = HashMap::new();
        walk(statement, &mut |node| {
            let made: Vec<&Column> = match node {
                Node::Plan(plan) => plan.produced(),
                Node::Scan(scan) => scan.columns.iter().map(|c| &c.column).collect(),
                Node::Expr(Expr::Lambda(lambda)) => lambda.parameters.iter().collect(),
                Node::Expr(_) => Vec::new(),
            };
            for column in made {
                labels.entry(column.id).or_insert(column.label.as_str());
            }
        });
        Printer {
            out: String::new(),
            labels,
            types: options.types,
            next: 0,
        }
    }

    fn line(&mut self, indent: usize, text: &str) {
        self.out.extend(std::iter::repeat_n(' ', indent));
        self.out.push_str(text);
        self.out.push('\n');
    }

    fn id(&self, id: ColumnId) -> String {
        format!(
            "{}#{}",
            self.labels.get(&id).copied().unwrap_or(""),
            id.get()
        )
    }

    fn column(&self, column: &Column) -> String {
        let mut text = format!("{}#{}", column.label, column.id.get());
        if self.types {
            let null = if column.nullable {
                "nullable"
            } else {
                "not null"
            };
            let _ = write!(text, " ({}, {null})", column.data_type.simple_string());
        }
        text
    }

    fn columns(&self, columns: &[&Column]) -> String {
        let parts: Vec<String> = columns.iter().map(|c| self.column(c)).collect();
        format!("[{}]", parts.join(", "))
    }

    fn table(table: &TableRef) -> String {
        let mut parts = match &table.catalog {
            CatalogRef::Named(name) => vec![name.clone()],
            CatalogRef::Session => vec!["session".to_string()],
        };
        parts.extend(table.name.iter().cloned());
        let mut text = parts.join(".");
        match &table.selector {
            Selector::Current => {}
            Selector::Snapshot(id) => {
                let _ = write!(text, " snapshot {id}");
            }
            Selector::Timestamp(micros) => {
                let _ = write!(text, " as of timestamp {micros}");
            }
            Selector::Branch(name) => {
                let _ = write!(text, " branch {name:?}");
            }
            Selector::Tag(name) => {
                let _ = write!(text, " tag {name:?}");
            }
            Selector::Version(version) => {
                let _ = write!(text, " version {version:?}");
            }
        }
        if let Some(snapshot) = table.snapshot {
            let _ = write!(text, " read at {snapshot}");
        }
        text
    }

    fn scan(&mut self, scan: &'a Scan, indent: usize, head: &str) {
        let parts: Vec<String> = scan
            .columns
            .iter()
            .map(|read| {
                let column = self.column(&read.column);
                match read.source {
                    ScanSource::Field(_) => column,
                    ScanSource::Metadata(_) => format!("metadata {column}"),
                    ScanSource::RowId => format!("row id {column}"),
                }
            })
            .collect();
        let text = format!(
            "{head}Scan {} [{}]",
            Self::table(&scan.table),
            parts.join(", ")
        );
        self.line(indent, &text);
    }

    fn expr(&mut self, value: &'a Expr, found: &mut Vec<(usize, &'a Subquery)>) -> String {
        match value {
            Expr::Column(r) | Expr::Variable(r) => self.id(r.id),
            Expr::Outer(r) => format!("outer({}, {})", self.id(r.id), r.depth),
            Expr::Literal(scalar) => scalar.sql(),
            Expr::Call(call) => {
                let arguments = self.list(&call.arguments, found);
                format!("{}({arguments})", function_name(call.signature.id()))
            }
            Expr::Cast(cast) => {
                let word = match cast.kind {
                    CastKind::Explicit => "cast",
                    CastKind::Try => "try_cast",
                    CastKind::Store => "store_cast",
                    CastKind::Implicit => "implicit_cast",
                };
                let input = self.expr(&cast.input, found);
                format!("{word}({input} AS {})", cast.data_type.simple_string())
            }
            Expr::Case(case) => {
                let mut text = "CASE".to_string();
                for branch in &case.branches {
                    let condition = self.expr(&branch.condition, found);
                    let then = self.expr(&branch.value, found);
                    let _ = write!(text, " WHEN {condition} THEN {then}");
                }
                if let Some(otherwise) = &case.otherwise {
                    let otherwise = self.expr(otherwise, found);
                    let _ = write!(text, " ELSE {otherwise}");
                }
                text.push_str(" END");
                text
            }
            Expr::Field(access) => {
                let input = self.expr(&access.input, found);
                format!("get_field({input}, {})", access.ordinal)
            }
            Expr::Element(access) => {
                let input = self.expr(&access.input, found);
                let key = self.expr(&access.key, found);
                format!("get_element({input}, {key})")
            }
            Expr::Lambda(lambda) => {
                let parameters: Vec<String> =
                    lambda.parameters.iter().map(|p| self.column(p)).collect();
                let body = self.expr(&lambda.body, found);
                format!("lambda({}) {body}", parameters.join(", "))
            }
            Expr::Subquery(subquery) => {
                self.next += 1;
                let number = self.next;
                found.push((number, subquery));
                match &subquery.kind {
                    SubqueryKind::Scalar => format!("scalar(subquery {number})"),
                    SubqueryKind::Exists => format!("exists(subquery {number})"),
                    SubqueryKind::In { values } => {
                        let values = self.list(values, found);
                        format!("in(({values}), subquery {number})")
                    }
                    SubqueryKind::Quantified {
                        value,
                        comparison,
                        quantifier,
                    } => {
                        let value = self.expr(value, found);
                        let word = match quantifier {
                            Quantifier::Any => "any",
                            Quantifier::All => "all",
                        };
                        format!(
                            "{word}({}, {value}, subquery {number})",
                            function_name(comparison.id())
                        )
                    }
                }
            }
        }
    }

    fn list(&mut self, values: &'a [Expr], found: &mut Vec<(usize, &'a Subquery)>) -> String {
        let parts: Vec<String> = values.iter().map(|v| self.expr(v, found)).collect();
        parts.join(", ")
    }

    fn keys(&mut self, keys: &'a [SortKey], found: &mut Vec<(usize, &'a Subquery)>) -> String {
        let parts: Vec<String> = keys
            .iter()
            .map(|key| {
                let value = self.expr(&key.value, found);
                format!(
                    "{value} {} nulls {}",
                    if key.ascending { "asc" } else { "desc" },
                    if key.nulls_first { "first" } else { "last" }
                )
            })
            .collect();
        format!("[{}]", parts.join(", "))
    }

    fn aggregate_call(
        &mut self,
        call: &'a AggregateCall,
        found: &mut Vec<(usize, &'a Subquery)>,
    ) -> String {
        let arguments = self.list(&call.arguments, found);
        let mut text = format!(
            "{}({}{arguments})",
            function_name(call.signature.id()),
            if call.distinct { "distinct " } else { "" }
        );
        if let Some(filter) = &call.filter {
            let filter = self.expr(filter, found);
            let _ = write!(text, " filter {filter}");
        }
        if !call.order.is_empty() {
            let order = self.keys(&call.order, found);
            let _ = write!(text, " within group {order}");
        }
        text
    }

    fn bound(&mut self, bound: &'a FrameBound, found: &mut Vec<(usize, &'a Subquery)>) -> String {
        match bound {
            FrameBound::UnboundedPreceding => "unbounded preceding".to_string(),
            FrameBound::CurrentRow => "current row".to_string(),
            FrameBound::UnboundedFollowing => "unbounded following".to_string(),
            FrameBound::Preceding(value) => format!("{} preceding", self.expr(value, found)),
            FrameBound::Following(value) => format!("{} following", self.expr(value, found)),
        }
    }

    fn window_call(
        &mut self,
        call: &'a WindowCall,
        found: &mut Vec<(usize, &'a Subquery)>,
    ) -> String {
        let function = match &call.function {
            WindowFunction::Aggregate(aggregate) => self.aggregate_call(aggregate, found),
            WindowFunction::Window(function) => {
                let arguments = self.list(&function.arguments, found);
                format!("{}({arguments})", function_name(function.signature.id()))
            }
        };
        let partition = self.list(&call.partition, found);
        let order = self.keys(&call.order, found);
        let start = self.bound(&call.frame.start, found);
        let end = self.bound(&call.frame.end, found);
        let unit = match call.frame.unit {
            FrameUnit::Rows => "rows",
            FrameUnit::Range => "range",
        };
        format!(
            "{function} over (partition [{partition}] order {order} {unit} between {start} and {end})"
        )
    }

    fn items(
        &mut self,
        items: &'a [ProjectItem],
        found: &mut Vec<(usize, &'a Subquery)>,
    ) -> String {
        let parts: Vec<String> = items
            .iter()
            .map(|item| match item {
                ProjectItem::Keep(r) => self.id(r.id),
                ProjectItem::Define(definition) => {
                    let value = self.expr(&definition.value, found);
                    format!("{} := {value}", self.column(&definition.column))
                }
            })
            .collect();
        format!("[{}]", parts.join(", "))
    }

    fn subqueries(&mut self, found: Vec<(usize, &'a Subquery)>, indent: usize) {
        for (number, subquery) in found {
            let kind = match &subquery.kind {
                SubqueryKind::Scalar => "scalar",
                SubqueryKind::Exists => "exists",
                SubqueryKind::In { .. } => "in",
                SubqueryKind::Quantified { .. } => "quantified",
            };
            let correlation: Vec<String> =
                subquery.correlation.iter().map(|id| self.id(*id)).collect();
            let text = format!(
                "subquery {number} ({kind}), correlation [{}]",
                correlation.join(", ")
            );
            self.line(indent, &text);
            self.plan(&subquery.plan, indent + 2);
        }
    }

    fn dependent(
        &mut self,
        node: &'a DependentJoin,
        found: &mut Vec<(usize, &'a Subquery)>,
    ) -> String {
        let kind = match &node.kind {
            DependentKind::Inner => "inner".to_string(),
            DependentKind::Left => "left".to_string(),
            DependentKind::Semi => "semi".to_string(),
            DependentKind::Anti => "anti".to_string(),
            DependentKind::Single => "single".to_string(),
            DependentKind::Mark(column) => format!("mark {}", self.column(column)),
        };
        let correlation: Vec<String> = node.correlation.iter().map(|id| self.id(*id)).collect();
        let mut text = format!(
            "DependentJoin {kind}, correlation [{}]",
            correlation.join(", ")
        );
        if let Some(condition) = &node.condition {
            let condition = self.expr(condition, found);
            let _ = write!(text, " on {condition}");
        }
        text
    }

    fn aggregate(&mut self, node: &'a Aggregate, found: &mut Vec<(usize, &'a Subquery)>) -> String {
        let keys = self.items(&node.keys, found);
        let mut text = format!("Aggregate keys {keys}");
        if let Grouping::Sets { sets, id } = &node.grouping {
            let _ = write!(text, " sets {sets:?} id {}", self.column(id));
        }
        let calls: Vec<String> = node
            .aggregates
            .iter()
            .map(|a| {
                let call = self.aggregate_call(&a.call, found);
                format!("{} := {call}", self.column(&a.column))
            })
            .collect();
        let _ = write!(text, " calls [{}]", calls.join(", "));
        text
    }

    fn plan(&mut self, plan: &'a Plan, indent: usize) {
        let mut found = Vec::new();
        let text = match plan {
            Plan::Scan(scan) => return self.scan(scan, indent, ""),
            Plan::Values(values) => {
                let columns = self.columns(&values.columns.iter().collect::<Vec<_>>());
                let rows: Vec<String> = values
                    .rows
                    .iter()
                    .map(|row| format!("({})", self.list(row, &mut found)))
                    .collect();
                format!("Values {columns} rows [{}]", rows.join(", "))
            }
            Plan::Project(node) => format!("Project {}", self.items(&node.items, &mut found)),
            Plan::Filter(node) => format!("Filter {}", self.expr(&node.condition, &mut found)),
            Plan::Join(node) => {
                let kind = match node.kind {
                    JoinKind::Inner => "inner",
                    JoinKind::Left => "left",
                    JoinKind::Right => "right",
                    JoinKind::Full => "full",
                    JoinKind::Semi => "semi",
                    JoinKind::Anti => "anti",
                };
                match &node.condition {
                    Some(condition) => {
                        format!("Join {kind} on {}", self.expr(condition, &mut found))
                    }
                    None => format!("Join {kind}"),
                }
            }
            Plan::DependentJoin(node) => self.dependent(node, &mut found),
            Plan::Aggregate(node) => self.aggregate(node, &mut found),
            Plan::Window(node) => {
                let calls: Vec<String> = node
                    .functions
                    .iter()
                    .map(|f| {
                        let call = self.window_call(&f.call, &mut found);
                        format!("{} := {call}", self.column(&f.column))
                    })
                    .collect();
                format!("Window [{}]", calls.join(", "))
            }
            Plan::Generate(node) => {
                let arguments = self.list(&node.call.arguments, &mut found);
                let columns = self.columns(&node.columns.iter().collect::<Vec<_>>());
                format!(
                    "Generate {}({arguments}){} {columns}",
                    function_name(node.call.signature.id()),
                    if node.outer { " outer" } else { "" }
                )
            }
            Plan::Sort(node) => format!("Sort {}", self.keys(&node.keys, &mut found)),
            Plan::Limit(node) => match node.fetch {
                Some(fetch) => format!("Limit offset {} fetch {fetch}", node.offset),
                None => format!("Limit offset {}", node.offset),
            },
            Plan::SetOperation(node) => {
                let kind = match node.kind {
                    SetKind::Union => "Union",
                    SetKind::Intersect => "Intersect",
                    SetKind::Except => "Except",
                };
                let columns = self.columns(&node.columns.iter().collect::<Vec<_>>());
                format!(
                    "{kind} {} {columns}",
                    if node.distinct { "distinct" } else { "all" }
                )
            }
        };
        self.line(indent, &text);
        self.subqueries(found, indent + 2);
        for input in plan.inputs() {
            self.plan(input, indent + 2);
        }
    }

    fn assignments(
        &mut self,
        target: &TableRef,
        values: &'a [Assignment],
        found: &mut Vec<(usize, &'a Subquery)>,
    ) -> String {
        let parts: Vec<String> = values
            .iter()
            .map(|assignment| {
                let mut place = target.field(assignment.field).map_or_else(
                    || format!("${}", assignment.field),
                    |f| f.name().to_string(),
                );
                for step in &assignment.path {
                    let _ = write!(place, ".${step}");
                }
                let value = self.expr(&assignment.value, found);
                if assignment.null_check {
                    return format!("{place} = not null {value}");
                }
                format!("{place} = {value}")
            })
            .collect();
        format!("[{}]", parts.join(", "))
    }

    fn statement(&mut self, statement: &'a Statement) {
        let mut found = Vec::new();
        match statement {
            Statement::Query(query) => {
                let outputs: Vec<String> = query
                    .columns
                    .iter()
                    .map(|c| format!("{} AS {:?}", self.id(c.id), c.name))
                    .collect();
                let text = format!("Query [{}]", outputs.join(", "));
                self.line(0, &text);
                self.plan(&query.input, 2);
            }
            Statement::Insert(insert) => {
                let mode = match &insert.mode {
                    InsertMode::Append => "append".to_string(),
                    InsertMode::OverwriteAll => "overwrite all".to_string(),
                    InsertMode::OverwriteDynamic => "overwrite dynamic partitions".to_string(),
                    InsertMode::OverwriteWhere(replace) => {
                        format!(
                            "overwrite where {}",
                            self.expr(&replace.condition, &mut found)
                        )
                    }
                };
                let values: Vec<String> = insert.values.iter().map(|id| self.id(*id)).collect();
                let text = format!(
                    "Insert {} {mode} values [{}]",
                    Self::table(&insert.table),
                    values.join(", ")
                );
                self.line(0, &text);
                if let InsertMode::OverwriteWhere(replace) = &insert.mode {
                    self.scan(&replace.target, 2, "target: ");
                }
                self.subqueries(found, 2);
                self.plan(&insert.source, 2);
            }
            Statement::Delete(delete) => {
                let condition = self.expr(&delete.condition, &mut found);
                self.line(0, &format!("Delete where {condition}"));
                self.scan(&delete.target, 2, "target: ");
                self.subqueries(found, 2);
            }
            Statement::Update(update) => {
                let condition = self.expr(&update.condition, &mut found);
                let set = self.assignments(&update.target.table, &update.assignments, &mut found);
                self.line(0, &format!("Update set {set} where {condition}"));
                self.scan(&update.target, 2, "target: ");
                self.subqueries(found, 2);
            }
            Statement::Merge(merge) => {
                let on = self.expr(&merge.on, &mut found);
                self.line(0, &format!("Merge on {on}"));
                for clause in &merge.clauses {
                    let when = match clause.when {
                        MergeWhen::Matched => "when matched",
                        MergeWhen::NotMatched => "when not matched",
                        MergeWhen::NotMatchedBySource => "when not matched by source",
                    };
                    let condition = clause
                        .condition
                        .as_ref()
                        .map(|c| format!(" and {}", self.expr(c, &mut found)))
                        .unwrap_or_default();
                    let action = match &clause.action {
                        MergeAction::Delete => "delete".to_string(),
                        MergeAction::Update(values) => format!(
                            "update set {}",
                            self.assignments(&merge.target.table, values, &mut found)
                        ),
                        MergeAction::Insert(values) => format!(
                            "insert {}",
                            self.assignments(&merge.target.table, values, &mut found)
                        ),
                    };
                    self.line(2, &format!("{when}{condition} then {action}"));
                }
                self.scan(&merge.target, 2, "target: ");
                self.subqueries(found, 2);
                self.out.push_str("  source:\n");
                self.plan(&merge.source, 4);
            }
        }
    }
}
