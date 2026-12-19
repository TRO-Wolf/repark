use std::cmp::Reverse;
use std::ops::ControlFlow;

use datafusion::error::DataFusionError;
use datafusion::sql::sqlparser::ast::{
    AccessExpr, Assignment, AssignmentTarget, Expr, FromTable, Ident, MergeAction, ObjectName,
    Query, SelectItem, SetExpr, Statement, Subscript, TableFactor, Value, Visit, VisitMut, Visitor,
    VisitorMut,
};
use datafusion::sql::sqlparser::dialect::Dialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::Location;
use repark_common::spark_error;

use super::Capture;

pub const CARD: &str = "JOIN-ALIAS-NESTED-PATH-CAPTURE-1";

enum Reason {
    Ambiguous,
    Unnamed,
    Unplaced,
    Case,
}

fn joined(idents: &[Ident]) -> String {
    idents
        .iter()
        .map(|ident| ident.value.as_str())
        .collect::<Vec<_>>()
        .join(".")
}

fn refusal(reason: &Reason, idents: &[Ident]) -> DataFusionError {
    let name = joined(idents);
    let why = match reason {
        Reason::Ambiguous => format!(
            "The column name {name} is refused: a later part of it is the alias of one relation \
             and the name of a table the statement can see, and RePark cannot tell which one \
             Spark binds"
        ),
        Reason::Unnamed => format!(
            "The select item holding the column name {name} is refused: a later part of the name \
             is also the alias of a relation, and RePark reads the nested field but would not name \
             the item as Spark does; give the select item an alias"
        ),
        Reason::Case => format!(
            "The column name {name} is refused: a later part of it is the alias of a relation, \
             and RePark would read the nested field after the alias by the exact case it is \
             written in, where Spark matches the declared field in any case"
        ),
        Reason::Unplaced => {
            "A statement whose column name reads a nested field through a relation alias is \
             refused: RePark could not place the field access in the statement text"
                .to_string()
        }
    };
    DataFusionError::Plan(format!("{why} ({CARD})"))
}

fn quoted(idents: &[Ident]) -> String {
    idents
        .iter()
        .map(|ident| format!("`{}`", ident.value))
        .collect::<Vec<_>>()
        .join(".")
}

fn unresolved(idents: &[Ident], index: usize) -> DataFusionError {
    let column = quoted(idents);
    let suggestion = quoted(idents.get(index..).unwrap_or_default());
    DataFusionError::Plan(spark_error::message(
        spark_error::UNRESOLVED_COLUMN_WITH_SUGGESTION,
        &[
            ("columnName", column.as_str()),
            ("suggestions", suggestion.as_str()),
        ],
    ))
}

fn name_idents(name: &ObjectName) -> Vec<Ident> {
    name.0
        .iter()
        .filter_map(|part| part.as_ident().cloned())
        .collect()
}

impl Capture {
    fn qualifier_reach(idents: &[Ident]) -> usize {
        idents.len().saturating_sub(1).min(3)
    }

    fn named(&self, ident: &Ident, aliased: Option<bool>) -> bool {
        self.visible().iter().any(|relation| {
            relation.qualifier.eq_ignore_ascii_case(&ident.value)
                && aliased.is_none_or(|aliased| aliased == relation.prefix.is_none())
        })
    }

    pub(super) fn alias_part(&self, idents: &[Ident]) -> Option<usize> {
        (1..Self::qualifier_reach(idents)).find(|&index| {
            idents
                .get(index)
                .is_some_and(|part| self.named(part, Some(true)))
        })
    }

    pub(super) fn in_statement_scope(&self) -> bool {
        self.scopes.len() == 1 && self.statements.last().copied().unwrap_or_default()
    }

    fn relation_head(&self, idents: &[Ident]) -> bool {
        idents.first().is_some_and(|first| self.named(first, None))
    }

    pub(super) fn statement_refusal(&self, idents: &[Ident]) -> Option<DataFusionError> {
        let index = self.alias_part(idents)?;
        (!self.relation_head(idents)).then(|| unresolved(idents, index))
    }

    pub(super) fn assignment_refusal(&self, statement: &Statement) -> Option<DataFusionError> {
        let assignments: Vec<&Assignment> = match statement {
            Statement::Update(update) => update.assignments.iter().collect(),
            Statement::Merge(merge) => merge
                .clauses
                .iter()
                .filter_map(|clause| match &clause.action {
                    MergeAction::Update(update) => Some(update.assignments.iter()),
                    _ => None,
                })
                .flatten()
                .collect(),
            _ => return None,
        };
        assignments
            .iter()
            .find_map(|assignment| match &assignment.target {
                AssignmentTarget::ColumnName(name) => self.statement_refusal(&name_idents(name)),
                AssignmentTarget::Tuple(names) => names
                    .iter()
                    .find_map(|name| self.statement_refusal(&name_idents(name))),
            })
    }

    fn names_table(&self, idents: &[Ident], from: usize) -> bool {
        idents
            .get(from..Self::qualifier_reach(idents))
            .unwrap_or_default()
            .iter()
            .any(|part| self.named(part, Some(false)))
    }
}

struct AliasQualified<'a> {
    alias: &'a str,
}

impl Visitor for AliasQualified<'_> {
    type Break = Vec<Ident>;

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::CompoundIdentifier(idents) = expr
            && idents
                .first()
                .is_some_and(|first| first.value.eq_ignore_ascii_case(self.alias))
        {
            return ControlFlow::Break(idents.clone());
        }
        ControlFlow::Continue(())
    }
}

pub(super) fn alias_qualified_delete(statement: &Statement) -> Option<DataFusionError> {
    let Statement::Delete(delete) = statement else {
        return None;
    };
    let (FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables)) = &delete.from;
    let [from] = tables.as_slice() else {
        return None;
    };
    let TableFactor::Table {
        name,
        alias: Some(alias),
        ..
    } = &from.relation
    else {
        return None;
    };
    if name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .is_some_and(|table| table.value.eq_ignore_ascii_case(&alias.name.value))
    {
        return None;
    }
    let selection = delete.selection.as_ref()?;
    let mut scan = AliasQualified {
        alias: &alias.name.value,
    };
    let ControlFlow::Break(idents) = selection.visit(&mut scan) else {
        return None;
    };
    Some(DataFusionError::Plan(format!(
        "The DELETE condition name {} qualified by the target alias {} is refused on this door: \
         RePark cannot tell the alias from a struct column of the target with the same name, and \
         could delete by the struct field where Spark deletes by the target's column ({CARD})",
        joined(&idents),
        alias.name.value
    )))
}

pub struct Edit {
    from: Location,
    to: Location,
    text: String,
}

struct Respell {
    capture: Capture,
    edits: Vec<Edit>,
    deletes: Vec<bool>,
}

struct Nested<'a> {
    capture: &'a Capture,
    depth: usize,
}

impl Visitor for Nested<'_> {
    type Break = Vec<Ident>;

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.depth = self.depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::CompoundIdentifier(idents) = expr
            && self.depth == 0
            && self.capture.alias_part(idents).is_some()
        {
            return ControlFlow::Break(idents.clone());
        }
        ControlFlow::Continue(())
    }
}

impl Respell {
    fn rewrite(
        &self,
        idents: &[Ident],
        index: usize,
        named: bool,
    ) -> Result<(Expr, Vec<Edit>), DataFusionError> {
        let (Some(head), Some(tail), Some(last)) =
            (idents.get(..=index), idents.get(index + 1..), idents.last())
        else {
            return Err(refusal(&Reason::Unplaced, idents));
        };
        if self.capture.names_table(idents, index) {
            return Err(refusal(&Reason::Ambiguous, idents));
        }
        if tail.iter().any(|ident| ident.value.contains(['\'', '\\'])) {
            return Err(refusal(&Reason::Unplaced, idents));
        }
        if tail
            .iter()
            .any(|ident| ident.value.chars().any(char::is_uppercase))
        {
            return Err(refusal(&Reason::Case, idents));
        }
        let unqualified = index == 1
            && self.capture.in_statement_scope()
            && self.deletes.last().copied().unwrap_or_default();
        let skipped = usize::from(unqualified);
        let (Some(root), Some(end)) = (head.get(skipped), head.last()) else {
            return Err(refusal(&Reason::Unplaced, idents));
        };
        let access_chain = head
            .iter()
            .skip(skipped + 1)
            .map(|ident| AccessExpr::Dot(Expr::Identifier(ident.clone())))
            .chain(tail.iter().map(|ident| {
                AccessExpr::Subscript(Subscript::Index {
                    index: Expr::Value(
                        Value::SingleQuotedString(ident.value.clone()).with_empty_span(),
                    ),
                })
            }))
            .collect();
        let expr = Expr::CompoundFieldAccess {
            root: Box::new(Expr::Identifier(root.clone())),
            access_chain,
        };
        let mut text = tail.iter().fold(String::new(), |mut text, ident| {
            text.push_str("['");
            text.push_str(&ident.value);
            text.push_str("']");
            text
        });
        if named {
            text.push_str(" AS ");
            text.push_str(&last.to_string());
        }
        let mut edits = vec![Edit {
            from: end.span.end,
            to: last.span.end,
            text,
        }];
        if let (true, Some(first)) = (unqualified, head.first()) {
            edits.push(Edit {
                from: first.span.start,
                to: root.span.start,
                text: String::new(),
            });
        }
        Ok((expr, edits))
    }

    fn name_items(&mut self, query: &mut Query) -> Result<(), DataFusionError> {
        let mut bodies = vec![query.body.as_mut()];
        while let Some(body) = bodies.pop() {
            match body {
                SetExpr::Select(select) => {
                    for item in &mut select.projection {
                        self.name_item(item)?;
                    }
                }
                SetExpr::SetOperation { left, right, .. } => {
                    bodies.push(left.as_mut());
                    bodies.push(right.as_mut());
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn name_item(&mut self, item: &mut SelectItem) -> Result<(), DataFusionError> {
        let SelectItem::UnnamedExpr(expr) = item else {
            return Ok(());
        };
        if let Expr::CompoundIdentifier(idents) = expr
            && let Some(index) = self.capture.alias_part(idents)
        {
            let alias = idents.last().cloned().unwrap_or_else(|| Ident::new(""));
            let (rewritten, edits) = self.rewrite(idents, index, true)?;
            *item = SelectItem::ExprWithAlias {
                expr: rewritten,
                alias,
            };
            self.edits.extend(edits);
            return Ok(());
        }
        let mut nested = Nested {
            capture: &self.capture,
            depth: 0,
        };
        match Visit::visit(&*expr, &mut nested) {
            ControlFlow::Break(idents) => Err(refusal(&Reason::Unnamed, &idents)),
            ControlFlow::Continue(()) => Ok(()),
        }
    }
}

impl VisitorMut for Respell {
    type Break = DataFusionError;

    fn pre_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<Self::Break> {
        self.deletes.push(matches!(statement, Statement::Delete(_)));
        Visitor::pre_visit_statement(&mut self.capture, statement)
    }

    fn post_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<Self::Break> {
        self.deletes.pop();
        Visitor::post_visit_statement(&mut self.capture, statement)
    }

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        Visitor::pre_visit_query(&mut self.capture, query)?;
        if self.capture.scopes.len() == 1
            && let Err(error) = self.name_items(query)
        {
            return ControlFlow::Break(error);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        Visitor::post_visit_query(&mut self.capture, query)
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        Visitor::pre_visit_expr(&mut self.capture, expr)?;
        if let Expr::CompoundIdentifier(idents) = expr
            && self.capture.scopes.len() == 1
            && (!self.capture.in_statement_scope() || self.capture.relation_head(idents))
            && let Some(index) = self.capture.alias_part(idents)
        {
            match self.rewrite(idents, index, false) {
                Ok((rewritten, edits)) => {
                    *expr = rewritten;
                    self.edits.extend(edits);
                }
                Err(error) => return ControlFlow::Break(error),
            }
        }
        ControlFlow::Continue(())
    }
}

pub fn respell_node<V: VisitMut>(node: &mut V) -> Result<Vec<Edit>, DataFusionError> {
    let mut respell = Respell {
        capture: Capture::default(),
        edits: Vec::new(),
        deletes: Vec::new(),
    };
    match node.visit(&mut respell) {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(respell.edits),
    }
}

#[must_use]
pub fn respell_statement(statement: &mut Statement) -> Option<DataFusionError> {
    respell_node(statement).err()
}

#[must_use]
pub fn respell_query(query: &mut Query) -> Option<DataFusionError> {
    respell_node(query).err()
}

#[must_use]
pub fn respell_sql(sql: &str, dialect: &dyn Dialect) -> Option<Result<String, DataFusionError>> {
    sql.match_indices('.').nth(1)?;
    let mut statements = Parser::parse_sql(dialect, sql).ok()?;
    let mut edits = Vec::new();
    for statement in &mut statements {
        match respell_node(statement) {
            Ok(found) => edits.extend(found),
            Err(error) => return Some(Err(error)),
        }
    }
    if edits.is_empty() {
        return None;
    }
    let placed = edited(sql, &edits)
        .filter(|text| Parser::parse_sql(dialect, text).is_ok_and(|found| found == statements));
    Some(placed.ok_or_else(|| refusal(&Reason::Unplaced, &[])))
}

fn offset(sql: &str, lines: &[usize], at: Location) -> Option<usize> {
    let line = usize::try_from(at.line).ok()?.checked_sub(1)?;
    let column = usize::try_from(at.column).ok()?.checked_sub(1)?;
    let start = *lines.get(line)?;
    let rest = sql.get(start..)?;
    rest.char_indices()
        .map(|(at, _)| at)
        .chain(std::iter::once(rest.len()))
        .nth(column)
        .map(|at| start + at)
}

fn edited(sql: &str, edits: &[Edit]) -> Option<String> {
    let lines: Vec<usize> = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(at, _)| at + 1))
        .collect();
    let mut ranges = edits
        .iter()
        .map(|edit| {
            Some((
                offset(sql, &lines, edit.from)?,
                offset(sql, &lines, edit.to)?,
                edit.text.as_str(),
            ))
        })
        .collect::<Option<Vec<_>>>()?;
    ranges.sort_by_key(|(start, _, _)| Reverse(*start));
    let mut text = sql.to_string();
    let mut limit = sql.len();
    for (start, end, replacement) in ranges {
        if start > end || end > limit {
            return None;
        }
        text = format!("{}{replacement}{}", text.get(..start)?, text.get(end..)?);
        limit = start;
    }
    Some(text)
}

#[cfg(test)]
mod tests;
