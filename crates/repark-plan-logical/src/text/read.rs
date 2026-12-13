use repark_error::Error;
use repark_error::text::{Reader, Text, Token};
use repark_function_api::{Mode, ResolvedSignature};
use repark_types::{DataType, Scalar, Schema};

use crate::expr::{
    AggregateCall, Call, Case, Cast, CastKind, ElementAccess, Expr, FieldAccess, Frame, FrameBound,
    FrameUnit, Lambda, OuterReference, Quantifier, Reference, SortKey, Subquery, SubqueryKind,
    When, WindowCall, WindowFunction,
};
use crate::id::{Column, ColumnId};
use crate::plan::{
    Aggregate, AggregateDef, Definition, DependentJoin, DependentKind, Filter, Generate, Grouping,
    Join, JoinKind, Limit, Plan, Project, ProjectItem, SetKind, SetOperation, Sort, Values, Window,
    WindowDef,
};
use crate::statement::{
    Assignment, Delete, Insert, InsertMode, Merge, MergeAction, MergeClause, MergeWhen,
    OutputColumn, Query, Replace, Statement, Update,
};
use crate::table::{CatalogRef, Scan, ScanColumn, ScanSource, Selector, TableRef};

fn id(r: &mut Reader) -> Result<ColumnId, Error> {
    let atom = r.atom()?;
    atom.strip_prefix('#')
        .and_then(|digits| digits.parse::<u64>().ok())
        .map(ColumnId::new)
        .ok_or_else(|| r.error(&format!("expected a column id, found {atom}")))
}

fn list<T>(
    r: &mut Reader,
    item: impl Fn(&mut Reader) -> Result<T, Error>,
) -> Result<Vec<T>, Error> {
    r.expect(&Token::ListOpen)?;
    let mut items = Vec::new();
    while !r.list_end() {
        items.push(item(r)?);
    }
    Ok(items)
}

fn word<T: Copy>(r: &mut Reader, words: &[(&str, T)]) -> Result<T, Error> {
    let atom = r.atom()?;
    words
        .iter()
        .find(|(text, _)| *text == atom)
        .map(|(_, value)| *value)
        .ok_or_else(|| r.error(&format!("unexpected word {atom}")))
}

fn column(r: &mut Reader) -> Result<Column, Error> {
    r.open("column")?;
    let id = id(r)?;
    let label = r.string()?;
    let data_type = DataType::read(r)?;
    let nullable = bool::read(r)?;
    r.close()?;
    Ok(Column {
        id,
        data_type,
        nullable,
        label,
    })
}

fn reference_body(r: &mut Reader) -> Result<Reference, Error> {
    let id = id(r)?;
    let data_type = DataType::read(r)?;
    let nullable = bool::read(r)?;
    r.close()?;
    Ok(Reference {
        id,
        data_type,
        nullable,
    })
}

fn optional(r: &mut Reader) -> Result<Option<Expr>, Error> {
    if r.is_none() {
        return Ok(None);
    }
    expr(r).map(Some)
}

fn table(r: &mut Reader) -> Result<TableRef, Error> {
    r.open("table")?;
    r.field("catalog")?;
    let catalog = if r.peek_tag().is_some() {
        r.open("named")?;
        let name = r.string()?;
        r.close()?;
        CatalogRef::Named(name)
    } else {
        word(r, &[("session", ())])?;
        CatalogRef::Session
    };
    r.field("name")?;
    let name = list(r, Reader::string)?;
    r.field("schema")?;
    let schema = Schema::read(r)?;
    r.field("metadata")?;
    let metadata = Schema::read(r)?;
    r.field("snapshot")?;
    let snapshot = Option::<i64>::read(r)?;
    r.field("selector")?;
    let selector = if r.peek_tag().is_some() {
        let tag = r.open_any()?;
        let selector = match tag.as_str() {
            "snapshot" => Selector::Snapshot(i64::read(r)?),
            "timestamp" => Selector::Timestamp(i64::read(r)?),
            "branch" => Selector::Branch(r.string()?),
            "tag" => Selector::Tag(r.string()?),
            "version" => Selector::Version(r.string()?),
            other => return Err(r.error(&format!("unknown selector {other}"))),
        };
        r.close()?;
        selector
    } else {
        word(r, &[("current", ())])?;
        Selector::Current
    };
    r.close()?;
    Ok(TableRef {
        catalog,
        name,
        schema,
        metadata,
        snapshot,
        selector,
    })
}

fn scan_body(r: &mut Reader) -> Result<Scan, Error> {
    r.field("table")?;
    let table = table(r)?;
    r.field("columns")?;
    let columns = list(r, |r| {
        r.open("read")?;
        let column = column(r)?;
        let source = if r.peek_tag().is_some() {
            let tag = r.open_any()?;
            let ordinal = u32::read(r)?;
            r.close()?;
            match tag.as_str() {
                "field" => ScanSource::Field(ordinal),
                "metadata" => ScanSource::Metadata(ordinal),
                other => return Err(r.error(&format!("unknown scan source {other}"))),
            }
        } else {
            word(r, &[("row_id", ())])?;
            ScanSource::RowId
        };
        r.close()?;
        Ok(ScanColumn { column, source })
    })?;
    r.close()?;
    Ok(Scan { table, columns })
}

fn scan(r: &mut Reader) -> Result<Scan, Error> {
    r.open("Scan")?;
    scan_body(r)
}

fn exprs(r: &mut Reader) -> Result<Vec<Expr>, Error> {
    list(r, expr)
}

fn call_body(r: &mut Reader) -> Result<Call, Error> {
    let signature = ResolvedSignature::read(r)?;
    let arguments = exprs(r)?;
    r.close()?;
    Ok(Call {
        signature,
        arguments,
    })
}

fn call(r: &mut Reader) -> Result<Call, Error> {
    r.open("call")?;
    call_body(r)
}

const CAST_KINDS: [(&str, CastKind); 4] = [
    ("explicit", CastKind::Explicit),
    ("try", CastKind::Try),
    ("store", CastKind::Store),
    ("implicit", CastKind::Implicit),
];

fn outer(r: &mut Reader) -> Result<Expr, Error> {
    let id = id(r)?;
    let depth = u32::read(r)?;
    let data_type = DataType::read(r)?;
    let nullable = bool::read(r)?;
    r.close()?;
    Ok(Expr::Outer(OuterReference {
        id,
        depth,
        data_type,
        nullable,
    }))
}

fn cast(r: &mut Reader) -> Result<Expr, Error> {
    let input = expr(r)?;
    let data_type = DataType::read(r)?;
    let nullable = bool::read(r)?;
    let kind = word(r, &CAST_KINDS)?;
    let mode = Mode::read(r)?;
    r.close()?;
    Ok(Expr::Cast(Cast {
        input: Box::new(input),
        data_type,
        nullable,
        kind,
        mode,
    }))
}

fn case(r: &mut Reader) -> Result<Expr, Error> {
    let branches = list(r, |r| {
        r.open("when")?;
        let condition = expr(r)?;
        let value = expr(r)?;
        r.close()?;
        Ok(When { condition, value })
    })?;
    let otherwise = optional(r)?.map(Box::new);
    let data_type = DataType::read(r)?;
    let nullable = bool::read(r)?;
    r.close()?;
    Ok(Expr::Case(Case {
        branches,
        otherwise,
        data_type,
        nullable,
    }))
}

fn field(r: &mut Reader) -> Result<Expr, Error> {
    let input = expr(r)?;
    let ordinal = u32::read(r)?;
    let data_type = DataType::read(r)?;
    let nullable = bool::read(r)?;
    r.close()?;
    Ok(Expr::Field(FieldAccess {
        input: Box::new(input),
        ordinal,
        data_type,
        nullable,
    }))
}

fn element(r: &mut Reader) -> Result<Expr, Error> {
    let input = expr(r)?;
    let key = expr(r)?;
    let mode = Mode::read(r)?;
    let data_type = DataType::read(r)?;
    let nullable = bool::read(r)?;
    r.close()?;
    Ok(Expr::Element(ElementAccess {
        input: Box::new(input),
        key: Box::new(key),
        mode,
        data_type,
        nullable,
    }))
}

fn lambda(r: &mut Reader) -> Result<Expr, Error> {
    let parameters = list(r, column)?;
    let body = expr(r)?;
    r.close()?;
    Ok(Expr::Lambda(Lambda {
        parameters,
        body: Box::new(body),
    }))
}

fn subquery_kind(r: &mut Reader) -> Result<SubqueryKind, Error> {
    if r.peek_tag().is_none() {
        return word(r, &[("scalar", 0), ("exists", 1)]).map(|kind| {
            if kind == 0 {
                SubqueryKind::Scalar
            } else {
                SubqueryKind::Exists
            }
        });
    }
    let tag = r.open_any()?;
    let kind = match tag.as_str() {
        "in" => SubqueryKind::In { values: exprs(r)? },
        "quantified" => SubqueryKind::Quantified {
            value: Box::new(expr(r)?),
            comparison: ResolvedSignature::read(r)?,
            quantifier: word(r, &[("any", Quantifier::Any), ("all", Quantifier::All)])?,
        },
        other => return Err(r.error(&format!("unknown subquery kind {other}"))),
    };
    r.close()?;
    Ok(kind)
}

fn subquery(r: &mut Reader) -> Result<Expr, Error> {
    let kind = subquery_kind(r)?;
    let plan = plan(r)?;
    let correlation = list(r, id)?;
    let data_type = DataType::read(r)?;
    let nullable = bool::read(r)?;
    r.close()?;
    Ok(Expr::Subquery(Subquery {
        kind,
        plan: Box::new(plan),
        correlation,
        data_type,
        nullable,
    }))
}

fn literal(r: &mut Reader) -> Result<Expr, Error> {
    let value = Scalar::read(r)?;
    r.close()?;
    Ok(Expr::Literal(value))
}

pub(super) fn expr(r: &mut Reader) -> Result<Expr, Error> {
    let tag = r.open_any()?;
    match tag.as_str() {
        "col" => reference_body(r).map(Expr::Column),
        "var" => reference_body(r).map(Expr::Variable),
        "outer" => outer(r),
        "lit" => literal(r),
        "call" => call_body(r).map(Expr::Call),
        "cast" => cast(r),
        "case" => case(r),
        "get_field" => field(r),
        "get_element" => element(r),
        "lambda" => lambda(r),
        "subquery" => subquery(r),
        other => Err(r.error(&format!("unknown expression {other}"))),
    }
}

fn sort_keys(r: &mut Reader) -> Result<Vec<SortKey>, Error> {
    list(r, |r| {
        r.open("key")?;
        let value = expr(r)?;
        let ascending = bool::read(r)?;
        let nulls_first = bool::read(r)?;
        r.close()?;
        Ok(SortKey {
            value,
            ascending,
            nulls_first,
        })
    })
}

fn aggregate_call(r: &mut Reader) -> Result<AggregateCall, Error> {
    r.open("aggregate_call")?;
    let signature = ResolvedSignature::read(r)?;
    let arguments = exprs(r)?;
    let distinct = bool::read(r)?;
    let filter = optional(r)?;
    let order = sort_keys(r)?;
    r.close()?;
    Ok(AggregateCall {
        signature,
        arguments,
        distinct,
        filter,
        order,
    })
}

fn bound(r: &mut Reader) -> Result<FrameBound, Error> {
    if r.peek_tag().is_none() {
        let atom = r.atom()?;
        return match atom.as_str() {
            "unbounded_preceding" => Ok(FrameBound::UnboundedPreceding),
            "current_row" => Ok(FrameBound::CurrentRow),
            "unbounded_following" => Ok(FrameBound::UnboundedFollowing),
            other => Err(r.error(&format!("unknown frame bound {other}"))),
        };
    }
    let tag = r.open_any()?;
    let value = expr(r)?;
    r.close()?;
    match tag.as_str() {
        "preceding" => Ok(FrameBound::Preceding(value)),
        "following" => Ok(FrameBound::Following(value)),
        other => Err(r.error(&format!("unknown frame bound {other}"))),
    }
}

fn window_call(r: &mut Reader) -> Result<WindowCall, Error> {
    r.open("window_call")?;
    let function = match r.peek_tag().as_deref() {
        Some("aggregate_call") => WindowFunction::Aggregate(Box::new(aggregate_call(r)?)),
        Some(_) | None => WindowFunction::Window(call(r)?),
    };
    let partition = exprs(r)?;
    let order = sort_keys(r)?;
    r.open("frame")?;
    let unit = word(r, &[("rows", FrameUnit::Rows), ("range", FrameUnit::Range)])?;
    let start = bound(r)?;
    let end = bound(r)?;
    r.close()?;
    r.close()?;
    Ok(WindowCall {
        function,
        partition,
        order,
        frame: Frame { unit, start, end },
    })
}

fn items(r: &mut Reader) -> Result<Vec<ProjectItem>, Error> {
    list(r, |r| {
        let tag = r.open_any()?;
        match tag.as_str() {
            "keep" => reference_body(r).map(ProjectItem::Keep),
            "define" => {
                let column = column(r)?;
                let value = expr(r)?;
                r.close()?;
                Ok(ProjectItem::Define(Box::new(Definition { column, value })))
            }
            other => Err(r.error(&format!("unknown item {other}"))),
        }
    })
}

fn input(r: &mut Reader, name: &str) -> Result<Box<Plan>, Error> {
    r.field(name)?;
    plan(r).map(Box::new)
}

fn values(r: &mut Reader) -> Result<Plan, Error> {
    r.field("columns")?;
    let columns = list(r, column)?;
    r.field("rows")?;
    let rows = list(r, exprs)?;
    r.close()?;
    Ok(Plan::Values(Values { columns, rows }))
}

fn project(r: &mut Reader) -> Result<Plan, Error> {
    let input = input(r, "input")?;
    r.field("items")?;
    let items = items(r)?;
    r.close()?;
    Ok(Plan::Project(Project { input, items }))
}

fn filter(r: &mut Reader) -> Result<Plan, Error> {
    let input = input(r, "input")?;
    r.field("condition")?;
    let condition = expr(r)?;
    r.close()?;
    Ok(Plan::Filter(Filter { input, condition }))
}

const JOIN_KINDS: [(&str, JoinKind); 6] = [
    ("inner", JoinKind::Inner),
    ("left", JoinKind::Left),
    ("right", JoinKind::Right),
    ("full", JoinKind::Full),
    ("semi", JoinKind::Semi),
    ("anti", JoinKind::Anti),
];

fn join(r: &mut Reader) -> Result<Plan, Error> {
    let left = input(r, "left")?;
    let right = input(r, "right")?;
    r.field("kind")?;
    let kind = word(r, &JOIN_KINDS)?;
    r.field("condition")?;
    let condition = optional(r)?;
    r.close()?;
    Ok(Plan::Join(Join {
        left,
        right,
        kind,
        condition,
    }))
}

fn dependent(r: &mut Reader) -> Result<Plan, Error> {
    let outer = input(r, "outer")?;
    let inner = input(r, "inner")?;
    r.field("kind")?;
    let kind = if r.peek_tag().is_some() {
        r.open("mark")?;
        let mark = column(r)?;
        r.close()?;
        DependentKind::Mark(mark)
    } else {
        let atom = r.atom()?;
        match atom.as_str() {
            "inner" => DependentKind::Inner,
            "left" => DependentKind::Left,
            "semi" => DependentKind::Semi,
            "anti" => DependentKind::Anti,
            "single" => DependentKind::Single,
            other => return Err(r.error(&format!("unknown dependent join kind {other}"))),
        }
    };
    r.field("condition")?;
    let condition = optional(r)?;
    r.field("correlation")?;
    let correlation = list(r, id)?;
    r.close()?;
    Ok(Plan::DependentJoin(DependentJoin {
        outer,
        inner,
        kind,
        condition,
        correlation,
    }))
}

fn aggregate(r: &mut Reader) -> Result<Plan, Error> {
    let input = input(r, "input")?;
    r.field("keys")?;
    let keys = items(r)?;
    r.field("grouping")?;
    let grouping = if r.peek_tag().is_some() {
        r.open("sets")?;
        let sets = list(r, |r| list(r, u32::read))?;
        let id = column(r)?;
        r.close()?;
        Grouping::Sets { sets, id }
    } else {
        word(r, &[("plain", ())])?;
        Grouping::Plain
    };
    r.field("aggregates")?;
    let aggregates = list(r, |r| {
        r.open("aggregate")?;
        let column = column(r)?;
        let call = aggregate_call(r)?;
        r.close()?;
        Ok(AggregateDef { column, call })
    })?;
    r.close()?;
    Ok(Plan::Aggregate(Aggregate {
        input,
        keys,
        grouping,
        aggregates,
    }))
}

fn window(r: &mut Reader) -> Result<Plan, Error> {
    let input = input(r, "input")?;
    r.field("functions")?;
    let functions = list(r, |r| {
        r.open("window")?;
        let column = column(r)?;
        let call = window_call(r)?;
        r.close()?;
        Ok(WindowDef { column, call })
    })?;
    r.close()?;
    Ok(Plan::Window(Window { input, functions }))
}

fn generate(r: &mut Reader) -> Result<Plan, Error> {
    let input = input(r, "input")?;
    r.field("call")?;
    let call = call(r)?;
    r.field("outer")?;
    let outer = bool::read(r)?;
    r.field("columns")?;
    let columns = list(r, column)?;
    r.close()?;
    Ok(Plan::Generate(Generate {
        input,
        call,
        outer,
        columns,
    }))
}

fn sort(r: &mut Reader) -> Result<Plan, Error> {
    let input = input(r, "input")?;
    r.field("keys")?;
    let keys = sort_keys(r)?;
    r.close()?;
    Ok(Plan::Sort(Sort { input, keys }))
}

fn limit(r: &mut Reader) -> Result<Plan, Error> {
    let input = input(r, "input")?;
    r.field("offset")?;
    let offset = u64::read(r)?;
    r.field("fetch")?;
    let fetch = Option::<u64>::read(r)?;
    r.close()?;
    Ok(Plan::Limit(Limit {
        input,
        offset,
        fetch,
    }))
}

fn set_operation(r: &mut Reader) -> Result<Plan, Error> {
    r.field("kind")?;
    let kind = word(
        r,
        &[
            ("union", SetKind::Union),
            ("intersect", SetKind::Intersect),
            ("except", SetKind::Except),
        ],
    )?;
    r.field("distinct")?;
    let distinct = bool::read(r)?;
    r.field("inputs")?;
    let inputs = list(r, plan)?;
    r.field("columns")?;
    let columns = list(r, column)?;
    r.close()?;
    Ok(Plan::SetOperation(SetOperation {
        kind,
        distinct,
        inputs,
        columns,
    }))
}

pub(super) fn plan(r: &mut Reader) -> Result<Plan, Error> {
    let tag = r.open_any()?;
    match tag.as_str() {
        "Scan" => scan_body(r).map(Plan::Scan),
        "Values" => values(r),
        "Project" => project(r),
        "Filter" => filter(r),
        "Join" => join(r),
        "DependentJoin" => dependent(r),
        "Aggregate" => aggregate(r),
        "Window" => window(r),
        "Generate" => generate(r),
        "Sort" => sort(r),
        "Limit" => limit(r),
        "SetOperation" => set_operation(r),
        other => Err(r.error(&format!("unknown operator {other}"))),
    }
}

fn assignments(r: &mut Reader) -> Result<Vec<Assignment>, Error> {
    list(r, |r| {
        r.open("assign")?;
        let field = u32::read(r)?;
        let path = list(r, u32::read)?;
        let value = expr(r)?;
        let null_check = r.peek_tag().as_deref() == Some("checked");
        if null_check {
            r.open("checked")?;
            r.close()?;
        }
        r.close()?;
        Ok(Assignment {
            field,
            path,
            value,
            null_check,
        })
    })
}

fn clause(r: &mut Reader) -> Result<MergeClause, Error> {
    r.open("clause")?;
    let when = word(
        r,
        &[
            ("matched", MergeWhen::Matched),
            ("not_matched", MergeWhen::NotMatched),
            ("not_matched_by_source", MergeWhen::NotMatchedBySource),
        ],
    )?;
    let condition = optional(r)?;
    let action = if r.peek_tag().is_some() {
        let tag = r.open_any()?;
        let values = assignments(r)?;
        r.close()?;
        match tag.as_str() {
            "update" => MergeAction::Update(values),
            "insert" => MergeAction::Insert(values),
            other => return Err(r.error(&format!("unknown merge action {other}"))),
        }
    } else {
        word(r, &[("delete", ())])?;
        MergeAction::Delete
    };
    r.close()?;
    Ok(MergeClause {
        when,
        condition,
        action,
    })
}

fn insert_mode(r: &mut Reader) -> Result<InsertMode, Error> {
    if r.peek_tag().is_none() {
        let atom = r.atom()?;
        return match atom.as_str() {
            "append" => Ok(InsertMode::Append),
            "overwrite_all" => Ok(InsertMode::OverwriteAll),
            "overwrite_dynamic" => Ok(InsertMode::OverwriteDynamic),
            other => Err(r.error(&format!("unknown insert mode {other}"))),
        };
    }
    r.open("overwrite_where")?;
    let target = scan(r)?;
    let condition = expr(r)?;
    r.close()?;
    Ok(InsertMode::OverwriteWhere(Box::new(Replace {
        target,
        condition,
    })))
}

pub(super) fn statement(r: &mut Reader) -> Result<Statement, Error> {
    let tag = r.open_any()?;
    let statement = match tag.as_str() {
        "Query" => {
            r.field("input")?;
            let input = plan(r)?;
            r.field("output")?;
            let columns = list(r, |r| {
                r.open("output")?;
                let id = id(r)?;
                let name = r.string()?;
                r.close()?;
                Ok(OutputColumn { id, name })
            })?;
            Statement::Query(Query { input, columns })
        }
        "Insert" => {
            r.field("table")?;
            let table = table(r)?;
            r.field("source")?;
            let source = plan(r)?;
            r.field("values")?;
            let values = list(r, id)?;
            r.field("mode")?;
            let mode = insert_mode(r)?;
            Statement::Insert(Insert {
                table,
                source,
                values,
                mode,
            })
        }
        "Delete" => {
            r.field("target")?;
            let target = scan(r)?;
            r.field("condition")?;
            let condition = expr(r)?;
            Statement::Delete(Delete { target, condition })
        }
        "Update" => {
            r.field("target")?;
            let target = scan(r)?;
            r.field("condition")?;
            let condition = expr(r)?;
            r.field("assignments")?;
            let assignments = assignments(r)?;
            Statement::Update(Update {
                target,
                condition,
                assignments,
            })
        }
        "Merge" => {
            r.field("target")?;
            let target = scan(r)?;
            r.field("source")?;
            let source = plan(r)?;
            r.field("on")?;
            let on = expr(r)?;
            r.field("clauses")?;
            let clauses = list(r, clause)?;
            Statement::Merge(Box::new(Merge {
                target,
                source,
                on,
                clauses,
            }))
        }
        other => return Err(r.error(&format!("unknown statement {other}"))),
    };
    r.close()?;
    Ok(statement)
}
