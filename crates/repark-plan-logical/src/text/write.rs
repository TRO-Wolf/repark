use super::Sink;
use crate::expr::{
    AggregateCall, Call, CastKind, Expr, Frame, FrameBound, FrameUnit, Quantifier, Reference,
    SortKey, SubqueryKind, WindowCall, WindowFunction,
};
use crate::id::{Column, ColumnId};
use crate::plan::{
    Aggregate, DependentJoin, DependentKind, Grouping, JoinKind, Plan, ProjectItem, SetKind,
};
use crate::statement::{Assignment, InsertMode, MergeAction, MergeClause, MergeWhen, Statement};
use crate::table::{CatalogRef, Scan, ScanSource, Selector, TableRef};

pub(super) fn id<S: Sink>(s: &mut S, id: ColumnId) {
    s.atom(&id.to_string());
}

fn flag<S: Sink>(s: &mut S, value: bool) {
    s.atom(if value { "true" } else { "false" });
}

fn number<S: Sink>(s: &mut S, value: i128) {
    s.atom(&value.to_string());
}

fn ids<S: Sink>(s: &mut S, values: &[ColumnId]) {
    s.list();
    for value in values {
        id(s, *value);
    }
    s.close();
}

fn column<S: Sink>(s: &mut S, column: &Column) {
    s.open("column");
    id(s, column.id);
    s.text(&column.label);
    s.leaf(&column.data_type);
    flag(s, column.nullable);
    s.close();
}

fn columns<S: Sink>(s: &mut S, values: &[Column]) {
    s.list();
    for value in values {
        column(s, value);
    }
    s.close();
}

fn reference<S: Sink>(s: &mut S, tag: &str, reference: &Reference) {
    s.open(tag);
    id(s, reference.id);
    s.leaf(&reference.data_type);
    flag(s, reference.nullable);
    s.close();
}

fn table<S: Sink>(s: &mut S, table: &TableRef) {
    s.open("table");
    s.field("catalog");
    match &table.catalog {
        CatalogRef::Named(name) => {
            s.open("named");
            s.text(name);
            s.close();
        }
        CatalogRef::Session => s.atom("session"),
    }
    s.field("name");
    s.list();
    for part in &table.name {
        s.text(part);
    }
    s.close();
    s.field("schema");
    s.leaf(&table.schema);
    s.field("metadata");
    s.leaf(&table.metadata);
    s.field("snapshot");
    match table.snapshot {
        Some(snapshot) => number(s, i128::from(snapshot)),
        None => s.atom("-"),
    }
    s.field("selector");
    let (tag, value) = match &table.selector {
        Selector::Current => {
            s.atom("current");
            return s.close();
        }
        Selector::Snapshot(value) => ("snapshot", value.to_string()),
        Selector::Timestamp(value) => ("timestamp", value.to_string()),
        Selector::Branch(name) => ("branch", name.clone()),
        Selector::Tag(name) => ("tag", name.clone()),
        Selector::Version(text) => ("version", text.clone()),
    };
    s.open(tag);
    match &table.selector {
        Selector::Snapshot(_) | Selector::Timestamp(_) => s.atom(&value),
        Selector::Current | Selector::Branch(_) | Selector::Tag(_) | Selector::Version(_) => {
            s.text(&value);
        }
    }
    s.close();
    s.close();
}

pub(super) fn scan<S: Sink>(s: &mut S, scan: &Scan) {
    if s.cut() {
        return;
    }
    s.open("Scan");
    s.field("table");
    table(s, &scan.table);
    s.field("columns");
    s.list();
    for read in &scan.columns {
        s.open("read");
        column(s, &read.column);
        match read.source {
            ScanSource::Field(ordinal) => {
                s.open("field");
                number(s, i128::from(ordinal));
                s.close();
            }
            ScanSource::Metadata(ordinal) => {
                s.open("metadata");
                number(s, i128::from(ordinal));
                s.close();
            }
            ScanSource::RowId => s.atom("row_id"),
        }
        s.close();
    }
    s.close();
    s.close();
}

fn exprs<S: Sink>(s: &mut S, values: &[Expr]) {
    s.list();
    for value in values {
        expr(s, value);
    }
    s.close();
}

fn optional<S: Sink>(s: &mut S, value: Option<&Expr>) {
    match value {
        Some(value) => expr(s, value),
        None => s.atom("-"),
    }
}

fn cast_kind(kind: CastKind) -> &'static str {
    match kind {
        CastKind::Explicit => "explicit",
        CastKind::Try => "try",
        CastKind::Store => "store",
        CastKind::Implicit => "implicit",
    }
}

fn call<S: Sink>(s: &mut S, call: &Call) {
    s.open("call");
    s.leaf(&call.signature);
    exprs(s, &call.arguments);
    s.close();
}

pub(super) fn expr<S: Sink>(s: &mut S, value: &Expr) {
    if s.cut() {
        return;
    }
    match value {
        Expr::Column(r) => reference(s, "col", r),
        Expr::Variable(r) => reference(s, "var", r),
        Expr::Outer(r) => {
            s.open("outer");
            id(s, r.id);
            number(s, i128::from(r.depth));
            s.leaf(&r.data_type);
            flag(s, r.nullable);
            s.close();
        }
        Expr::Literal(scalar) => {
            s.open("lit");
            s.leaf(scalar);
            s.close();
        }
        Expr::Call(c) => call(s, c),
        Expr::Cast(cast) => {
            s.open("cast");
            expr(s, &cast.input);
            s.leaf(&cast.data_type);
            flag(s, cast.nullable);
            s.atom(cast_kind(cast.kind));
            s.leaf(&cast.mode);
            s.close();
        }
        Expr::Case(case) => {
            s.open("case");
            s.list();
            for branch in &case.branches {
                s.open("when");
                expr(s, &branch.condition);
                expr(s, &branch.value);
                s.close();
            }
            s.close();
            optional(s, case.otherwise.as_deref());
            s.leaf(&case.data_type);
            flag(s, case.nullable);
            s.close();
        }
        Expr::Field(access) => {
            s.open("get_field");
            expr(s, &access.input);
            number(s, i128::from(access.ordinal));
            s.leaf(&access.data_type);
            flag(s, access.nullable);
            s.close();
        }
        Expr::Element(access) => {
            s.open("get_element");
            expr(s, &access.input);
            expr(s, &access.key);
            s.leaf(&access.mode);
            s.leaf(&access.data_type);
            flag(s, access.nullable);
            s.close();
        }
        Expr::Lambda(lambda) => {
            s.open("lambda");
            columns(s, &lambda.parameters);
            expr(s, &lambda.body);
            s.close();
        }
        Expr::Subquery(subquery) => {
            s.open("subquery");
            match &subquery.kind {
                SubqueryKind::Scalar => s.atom("scalar"),
                SubqueryKind::Exists => s.atom("exists"),
                SubqueryKind::In { values } => {
                    s.open("in");
                    exprs(s, values);
                    s.close();
                }
                SubqueryKind::Quantified {
                    value,
                    comparison,
                    quantifier,
                } => {
                    s.open("quantified");
                    expr(s, value);
                    s.leaf(comparison);
                    s.atom(match quantifier {
                        Quantifier::Any => "any",
                        Quantifier::All => "all",
                    });
                    s.close();
                }
            }
            plan(s, &subquery.plan);
            ids(s, &subquery.correlation);
            s.leaf(&subquery.data_type);
            flag(s, subquery.nullable);
            s.close();
        }
    }
}

fn sort_keys<S: Sink>(s: &mut S, keys: &[SortKey]) {
    s.list();
    for key in keys {
        s.open("key");
        expr(s, &key.value);
        flag(s, key.ascending);
        flag(s, key.nulls_first);
        s.close();
    }
    s.close();
}

fn aggregate_call<S: Sink>(s: &mut S, call: &AggregateCall) {
    s.open("aggregate_call");
    s.leaf(&call.signature);
    exprs(s, &call.arguments);
    flag(s, call.distinct);
    optional(s, call.filter.as_ref());
    sort_keys(s, &call.order);
    s.close();
}

fn bound<S: Sink>(s: &mut S, bound: &FrameBound) {
    match bound {
        FrameBound::UnboundedPreceding => s.atom("unbounded_preceding"),
        FrameBound::CurrentRow => s.atom("current_row"),
        FrameBound::UnboundedFollowing => s.atom("unbounded_following"),
        FrameBound::Preceding(value) => {
            s.open("preceding");
            expr(s, value);
            s.close();
        }
        FrameBound::Following(value) => {
            s.open("following");
            expr(s, value);
            s.close();
        }
    }
}

fn frame<S: Sink>(s: &mut S, frame: &Frame) {
    s.open("frame");
    s.atom(match frame.unit {
        FrameUnit::Rows => "rows",
        FrameUnit::Range => "range",
    });
    bound(s, &frame.start);
    bound(s, &frame.end);
    s.close();
}

fn window_call<S: Sink>(s: &mut S, call: &WindowCall) {
    s.open("window_call");
    match &call.function {
        WindowFunction::Aggregate(aggregate) => aggregate_call(s, aggregate),
        WindowFunction::Window(function) => self::call(s, function),
    }
    exprs(s, &call.partition);
    sort_keys(s, &call.order);
    frame(s, &call.frame);
    s.close();
}

fn items<S: Sink>(s: &mut S, items: &[ProjectItem]) {
    s.list();
    for item in items {
        match item {
            ProjectItem::Keep(r) => reference(s, "keep", r),
            ProjectItem::Define(definition) => {
                s.open("define");
                column(s, &definition.column);
                expr(s, &definition.value);
                s.close();
            }
        }
    }
    s.close();
}

fn join_kind(kind: JoinKind) -> &'static str {
    match kind {
        JoinKind::Inner => "inner",
        JoinKind::Left => "left",
        JoinKind::Right => "right",
        JoinKind::Full => "full",
        JoinKind::Semi => "semi",
        JoinKind::Anti => "anti",
    }
}

fn set_kind(kind: SetKind) -> &'static str {
    match kind {
        SetKind::Union => "union",
        SetKind::Intersect => "intersect",
        SetKind::Except => "except",
    }
}

fn dependent<S: Sink>(s: &mut S, node: &DependentJoin) {
    input(s, "outer", &node.outer);
    input(s, "inner", &node.inner);
    s.field("kind");
    match &node.kind {
        DependentKind::Inner => s.atom("inner"),
        DependentKind::Left => s.atom("left"),
        DependentKind::Semi => s.atom("semi"),
        DependentKind::Anti => s.atom("anti"),
        DependentKind::Single => s.atom("single"),
        DependentKind::Mark(mark) => {
            s.open("mark");
            column(s, mark);
            s.close();
        }
    }
    s.field("condition");
    optional(s, node.condition.as_ref());
    s.field("correlation");
    ids(s, &node.correlation);
}

fn aggregate<S: Sink>(s: &mut S, node: &Aggregate) {
    input(s, "input", &node.input);
    s.field("keys");
    items(s, &node.keys);
    s.field("grouping");
    match &node.grouping {
        Grouping::Plain => s.atom("plain"),
        Grouping::Sets { sets, id } => {
            s.open("sets");
            s.list();
            for set in sets {
                s.list();
                for index in set {
                    number(s, i128::from(*index));
                }
                s.close();
            }
            s.close();
            column(s, id);
            s.close();
        }
    }
    s.field("aggregates");
    s.list();
    for aggregate in &node.aggregates {
        s.open("aggregate");
        column(s, &aggregate.column);
        aggregate_call(s, &aggregate.call);
        s.close();
    }
    s.close();
}

pub(super) fn plan<S: Sink>(s: &mut S, plan: &Plan) {
    if s.cut() {
        return;
    }
    if let Plan::Scan(node) = plan {
        return scan(s, node);
    }
    s.open(plan.kind().name());
    match plan {
        Plan::Scan(_) => {}
        Plan::Values(node) => {
            s.field("columns");
            columns(s, &node.columns);
            s.field("rows");
            s.list();
            for row in &node.rows {
                exprs(s, row);
            }
            s.close();
        }
        Plan::Project(node) => {
            input(s, "input", &node.input);
            s.field("items");
            items(s, &node.items);
        }
        Plan::Filter(node) => {
            input(s, "input", &node.input);
            s.field("condition");
            expr(s, &node.condition);
        }
        Plan::Join(node) => {
            input(s, "left", &node.left);
            input(s, "right", &node.right);
            s.field("kind");
            s.atom(join_kind(node.kind));
            s.field("condition");
            optional(s, node.condition.as_ref());
        }
        Plan::DependentJoin(node) => dependent(s, node),
        Plan::Aggregate(node) => aggregate(s, node),
        Plan::Window(node) => {
            input(s, "input", &node.input);
            s.field("functions");
            s.list();
            for function in &node.functions {
                s.open("window");
                column(s, &function.column);
                window_call(s, &function.call);
                s.close();
            }
            s.close();
        }
        Plan::Generate(node) => {
            input(s, "input", &node.input);
            s.field("call");
            call(s, &node.call);
            s.field("outer");
            flag(s, node.outer);
            s.field("columns");
            columns(s, &node.columns);
        }
        Plan::Sort(node) => {
            input(s, "input", &node.input);
            s.field("keys");
            sort_keys(s, &node.keys);
        }
        Plan::Limit(node) => {
            input(s, "input", &node.input);
            s.field("offset");
            number(s, i128::from(node.offset));
            s.field("fetch");
            match node.fetch {
                Some(fetch) => number(s, i128::from(fetch)),
                None => s.atom("-"),
            }
        }
        Plan::SetOperation(node) => {
            s.field("kind");
            s.atom(set_kind(node.kind));
            s.field("distinct");
            flag(s, node.distinct);
            s.field("inputs");
            s.list();
            for value in &node.inputs {
                self::plan(s, value);
            }
            s.close();
            s.field("columns");
            columns(s, &node.columns);
        }
    }
    s.close();
}

fn input<S: Sink>(s: &mut S, name: &str, value: &Plan) {
    s.field(name);
    plan(s, value);
}

fn assignments<S: Sink>(s: &mut S, values: &[Assignment]) {
    s.list();
    for assignment in values {
        s.open("assign");
        number(s, i128::from(assignment.field));
        s.list();
        for step in &assignment.path {
            number(s, i128::from(*step));
        }
        s.close();
        expr(s, &assignment.value);
        if assignment.null_check {
            s.open("checked");
            s.close();
        }
        s.close();
    }
    s.close();
}

fn clause<S: Sink>(s: &mut S, clause: &MergeClause) {
    s.open("clause");
    s.atom(match clause.when {
        MergeWhen::Matched => "matched",
        MergeWhen::NotMatched => "not_matched",
        MergeWhen::NotMatchedBySource => "not_matched_by_source",
    });
    optional(s, clause.condition.as_ref());
    match &clause.action {
        MergeAction::Delete => s.atom("delete"),
        MergeAction::Update(values) => {
            s.open("update");
            assignments(s, values);
            s.close();
        }
        MergeAction::Insert(values) => {
            s.open("insert");
            assignments(s, values);
            s.close();
        }
    }
    s.close();
}

pub(super) fn statement<S: Sink>(s: &mut S, statement: &Statement) {
    if s.cut() {
        return;
    }
    s.open(statement.kind().name());
    match statement {
        Statement::Query(query) => {
            input(s, "input", &query.input);
            s.field("output");
            s.list();
            for output in &query.columns {
                s.open("output");
                id(s, output.id);
                s.text(&output.name);
                s.close();
            }
            s.close();
        }
        Statement::Insert(insert) => {
            s.field("table");
            table(s, &insert.table);
            input(s, "source", &insert.source);
            s.field("values");
            ids(s, &insert.values);
            s.field("mode");
            match &insert.mode {
                InsertMode::Append => s.atom("append"),
                InsertMode::OverwriteAll => s.atom("overwrite_all"),
                InsertMode::OverwriteDynamic => s.atom("overwrite_dynamic"),
                InsertMode::OverwriteWhere(replace) => {
                    s.open("overwrite_where");
                    scan(s, &replace.target);
                    expr(s, &replace.condition);
                    s.close();
                }
            }
        }
        Statement::Delete(delete) => {
            s.field("target");
            scan(s, &delete.target);
            s.field("condition");
            expr(s, &delete.condition);
        }
        Statement::Update(update) => {
            s.field("target");
            scan(s, &update.target);
            s.field("condition");
            expr(s, &update.condition);
            s.field("assignments");
            assignments(s, &update.assignments);
        }
        Statement::Merge(merge) => {
            s.field("target");
            scan(s, &merge.target);
            input(s, "source", &merge.source);
            s.field("on");
            expr(s, &merge.on);
            s.field("clauses");
            s.list();
            for value in &merge.clauses {
                clause(s, value);
            }
            s.close();
        }
    }
    s.close();
}
