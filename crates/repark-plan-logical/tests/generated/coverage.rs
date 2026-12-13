use std::collections::BTreeSet;

use repark_plan_logical::{
    CastKind, CatalogRef, DependentKind, Expr, FrameBound, FrameUnit, Grouping, InsertMode,
    JoinKind, MergeAction, MergeWhen, Node, Plan, ProjectItem, Quantifier, Scan, ScanSource,
    Selector, SetKind, Statement, SubqueryKind, WindowFunction, walk,
};

fn scan(value: &Scan, seen: &mut BTreeSet<&'static str>) {
    seen.insert(match value.table.catalog {
        CatalogRef::Named(_) => "catalog named",
        CatalogRef::Session => "catalog session",
    });
    seen.insert(match value.table.selector {
        Selector::Current => "selector current",
        Selector::Snapshot(_) => "selector snapshot",
        Selector::Timestamp(_) => "selector timestamp",
        Selector::Branch(_) => "selector branch",
        Selector::Tag(_) => "selector tag",
        Selector::Version(_) => "selector version",
    });
    for read in &value.columns {
        seen.insert(match read.source {
            ScanSource::Field(_) => "source field",
            ScanSource::Metadata(_) => "source metadata",
            ScanSource::RowId => "source row id",
        });
    }
}

fn bound(value: &FrameBound) -> &'static str {
    match value {
        FrameBound::UnboundedPreceding => "bound unbounded preceding",
        FrameBound::Preceding(_) => "bound preceding",
        FrameBound::CurrentRow => "bound current row",
        FrameBound::Following(_) => "bound following",
        FrameBound::UnboundedFollowing => "bound unbounded following",
    }
}

fn items(values: &[ProjectItem], seen: &mut BTreeSet<&'static str>) {
    for item in values {
        seen.insert(match item {
            ProjectItem::Keep(_) => "item keep",
            ProjectItem::Define(_) => "item define",
        });
    }
}

fn plan(value: &Plan, seen: &mut BTreeSet<&'static str>) {
    seen.insert(value.kind().name());
    match value {
        Plan::Scan(node) => scan(node, seen),
        Plan::Values(_) | Plan::Filter(_) | Plan::Generate(_) | Plan::Sort(_) | Plan::Limit(_) => {}
        Plan::Project(node) => items(&node.items, seen),
        Plan::Join(node) => {
            seen.insert(match node.kind {
                JoinKind::Inner => "join inner",
                JoinKind::Left => "join left",
                JoinKind::Right => "join right",
                JoinKind::Full => "join full",
                JoinKind::Semi => "join semi",
                JoinKind::Anti => "join anti",
            });
        }
        Plan::DependentJoin(node) => {
            seen.insert(match node.kind {
                DependentKind::Inner => "dependent inner",
                DependentKind::Left => "dependent left",
                DependentKind::Semi => "dependent semi",
                DependentKind::Anti => "dependent anti",
                DependentKind::Single => "dependent single",
                DependentKind::Mark(_) => "dependent mark",
            });
        }
        Plan::Aggregate(node) => {
            items(&node.keys, seen);
            seen.insert(match node.grouping {
                Grouping::Plain => "grouping plain",
                Grouping::Sets { .. } => "grouping sets",
            });
        }
        Plan::Window(node) => {
            for function in &node.functions {
                seen.insert(match function.call.function {
                    WindowFunction::Aggregate(_) => "window aggregate",
                    WindowFunction::Window(_) => "window function",
                });
                seen.insert(match function.call.frame.unit {
                    FrameUnit::Rows => "frame rows",
                    FrameUnit::Range => "frame range",
                });
                seen.insert(bound(&function.call.frame.start));
                seen.insert(bound(&function.call.frame.end));
            }
        }
        Plan::SetOperation(node) => {
            seen.insert(match node.kind {
                SetKind::Union => "set union",
                SetKind::Intersect => "set intersect",
                SetKind::Except => "set except",
            });
        }
    }
}

fn expr(value: &Expr, seen: &mut BTreeSet<&'static str>) {
    seen.insert(match value {
        Expr::Column(_) => "expr column",
        Expr::Outer(_) => "expr outer",
        Expr::Variable(_) => "expr variable",
        Expr::Literal(_) => "expr literal",
        Expr::Call(_) => "expr call",
        Expr::Cast(cast) => match cast.kind {
            CastKind::Explicit => "cast explicit",
            CastKind::Try => "cast try",
            CastKind::Store => "cast store",
            CastKind::Implicit => "cast implicit",
        },
        Expr::Case(_) => "expr case",
        Expr::Field(_) => "expr field",
        Expr::Element(_) => "expr element",
        Expr::Lambda(_) => "expr lambda",
        Expr::Subquery(subquery) => match &subquery.kind {
            SubqueryKind::Scalar => "subquery scalar",
            SubqueryKind::Exists => "subquery exists",
            SubqueryKind::In { .. } => "subquery in",
            SubqueryKind::Quantified { quantifier, .. } => match quantifier {
                Quantifier::Any => "subquery any",
                Quantifier::All => "subquery all",
            },
        },
    });
}

pub fn record(statement: &Statement, seen: &mut BTreeSet<&'static str>) {
    seen.insert(statement.kind().name());
    match statement {
        Statement::Insert(insert) => {
            seen.insert(match insert.mode {
                InsertMode::Append => "insert append",
                InsertMode::OverwriteAll => "insert overwrite all",
                InsertMode::OverwriteDynamic => "insert overwrite dynamic",
                InsertMode::OverwriteWhere(_) => "insert overwrite where",
            });
        }
        Statement::Merge(merge) => {
            for clause in &merge.clauses {
                seen.insert(match clause.when {
                    MergeWhen::Matched => "when matched",
                    MergeWhen::NotMatched => "when not matched",
                    MergeWhen::NotMatchedBySource => "when not matched by source",
                });
                seen.insert(match clause.action {
                    MergeAction::Delete => "action delete",
                    MergeAction::Update(_) => "action update",
                    MergeAction::Insert(_) => "action insert",
                });
            }
        }
        Statement::Query(_) | Statement::Delete(_) | Statement::Update(_) => {}
    }
    walk(statement, &mut |node| match node {
        Node::Plan(value) => plan(value, seen),
        Node::Scan(value) => scan(value, seen),
        Node::Expr(value) => expr(value, seen),
    });
}

pub fn check(seen: &BTreeSet<&'static str>) {
    let wanted = [
        "Query",
        "Insert",
        "Delete",
        "Update",
        "Merge",
        "Scan",
        "Values",
        "Project",
        "Filter",
        "Join",
        "DependentJoin",
        "Aggregate",
        "Window",
        "Generate",
        "Sort",
        "Limit",
        "SetOperation",
        "catalog named",
        "catalog session",
        "selector current",
        "selector snapshot",
        "selector timestamp",
        "selector branch",
        "selector tag",
        "selector version",
        "source field",
        "source metadata",
        "source row id",
        "bound unbounded preceding",
        "bound preceding",
        "bound current row",
        "bound following",
        "bound unbounded following",
        "item keep",
        "item define",
        "join inner",
        "join left",
        "join right",
        "join full",
        "join semi",
        "join anti",
        "dependent inner",
        "dependent left",
        "dependent semi",
        "dependent anti",
        "dependent single",
        "dependent mark",
        "grouping plain",
        "grouping sets",
        "window aggregate",
        "window function",
        "frame rows",
        "frame range",
        "set union",
        "set intersect",
        "set except",
        "expr column",
        "expr outer",
        "expr variable",
        "expr literal",
        "expr call",
        "cast explicit",
        "cast try",
        "cast store",
        "cast implicit",
        "expr case",
        "expr field",
        "expr element",
        "expr lambda",
        "subquery scalar",
        "subquery exists",
        "subquery in",
        "subquery any",
        "subquery all",
        "insert append",
        "insert overwrite all",
        "insert overwrite dynamic",
        "insert overwrite where",
        "when matched",
        "when not matched",
        "when not matched by source",
        "action delete",
        "action update",
        "action insert",
    ];
    let missing: Vec<&str> = wanted
        .iter()
        .copied()
        .filter(|w| !seen.contains(w))
        .collect();
    assert!(missing.is_empty(), "never generated: {missing:?}");
}
