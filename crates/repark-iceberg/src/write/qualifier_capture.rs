use std::collections::HashSet;
use std::ops::ControlFlow;

use datafusion::error::{DataFusionError, Result};
use datafusion::sql::sqlparser::ast::{
    Expr, FromTable, Ident, Query, SetExpr, Statement, TableFactor, TableWithJoins,
    UpdateTableFromKind, Visit, Visitor,
};

use crate::write::predicate_dml::object_name_parts;

mod alias_path;

pub use alias_path::{CARD as ALIAS_CARD, respell_query, respell_sql, respell_statement};

pub const CARD: &str = "DML-NESTED-TARGET-PATH-CAPTURE-1";

#[must_use]
pub fn capture_refusal(statement: &Statement) -> Option<DataFusionError> {
    let mut capture = Capture::default();
    match statement.visit(&mut capture) {
        ControlFlow::Break(error) => Some(error),
        ControlFlow::Continue(()) => None,
    }
}

#[must_use]
pub fn aliased_target_refusal(statement: &Statement) -> Option<DataFusionError> {
    crate::write::predicate_dml::target_scope::refuse_aliased_target_name(statement)
        .and_then(|()| {
            crate::write::predicate_dml::target_scope::refuse_aliased_target_suffix(statement)
        })
        .err()
        .or_else(|| alias_path::alias_qualified_delete(statement))
}

#[must_use]
pub fn is_refusal(error: &DataFusionError) -> bool {
    error.to_string().contains(CARD)
}

pub(crate) fn refuse_capture(statement: &Statement) -> Result<()> {
    capture_refusal(statement).map_or(Ok(()), Err)
}

fn refusal(name: &str, part: &str) -> DataFusionError {
    DataFusionError::Plan(format!(
        "The column name {name} inside a subquery is refused: its part {part} is also the name \
         of a relation the subquery can see, so RePark would read that relation's column where \
         Spark reads the nested field of the column the name starts with ({CARD})"
    ))
}

struct Relation {
    qualifier: String,
    prefix: Option<Vec<String>>,
}

struct Scope {
    relations: Vec<Relation>,
    barrier: bool,
}

#[derive(Default)]
struct Capture {
    scopes: Vec<Scope>,
    barriers: HashSet<*const Query>,
    statements: Vec<bool>,
}

impl Capture {
    fn visible(&self) -> Vec<&Relation> {
        let mut visible = Vec::new();
        for scope in self.scopes.iter().rev() {
            visible.extend(&scope.relations);
            if scope.barrier {
                break;
            }
        }
        visible
    }

    fn captured_part(&self, idents: &[Ident]) -> Option<String> {
        let visible = self.visible();
        let last = idents.len().checked_sub(1)?;
        (1..last).find_map(|index| {
            let middle = idents.get(index)?;
            let earlier = idents.get(..index)?;
            visible
                .iter()
                .filter(|relation| relation.qualifier.eq_ignore_ascii_case(&middle.value))
                .any(|relation| !owns(relation, earlier, &visible))
                .then(|| middle.value.clone())
        })
    }

    fn relations_of<'a>(
        &mut self,
        factors: impl Iterator<Item = &'a TableFactor>,
    ) -> Vec<Relation> {
        let mut pending: Vec<&TableFactor> = factors.collect();
        let mut relations = Vec::new();
        while let Some(factor) = pending.pop() {
            match factor {
                TableFactor::Table { name, alias, .. } => {
                    let mut parts = object_name_parts(name);
                    relations.push(match alias {
                        Some(alias) => aliased(&alias.name),
                        None => Relation {
                            qualifier: parts.pop().unwrap_or_default(),
                            prefix: Some(parts),
                        },
                    });
                }
                TableFactor::Derived {
                    lateral,
                    subquery,
                    alias,
                    ..
                } => {
                    if !lateral {
                        self.barriers.insert(std::ptr::from_ref(subquery.as_ref()));
                    }
                    relations.extend(alias.iter().map(|alias| aliased(&alias.name)));
                }
                TableFactor::NestedJoin {
                    table_with_joins,
                    alias,
                } => {
                    pending.extend(factors_of(table_with_joins));
                    relations.extend(alias.iter().map(|alias| aliased(&alias.name)));
                }
                _ => {}
            }
        }
        relations
    }
}

fn aliased(name: &Ident) -> Relation {
    Relation {
        qualifier: name.value.clone(),
        prefix: None,
    }
}

fn owns(relation: &Relation, earlier: &[Ident], visible: &[&Relation]) -> bool {
    relation.prefix.as_ref().is_some_and(|prefix| {
        let agrees = earlier
            .iter()
            .rev()
            .zip(prefix.iter().rev())
            .all(|(ident, part)| ident.value.eq_ignore_ascii_case(part));
        !agrees
            || earlier.len() <= prefix.len()
            || (earlier.len() <= 2
                && !earlier.iter().any(|ident| {
                    visible
                        .iter()
                        .any(|other| other.qualifier.eq_ignore_ascii_case(&ident.value))
                }))
    })
}

fn factors_of(from: &TableWithJoins) -> impl Iterator<Item = &TableFactor> {
    std::iter::once(&from.relation).chain(from.joins.iter().map(|join| &join.relation))
}

fn select_factors(query: &Query) -> Vec<&TableFactor> {
    let mut bodies = vec![query.body.as_ref()];
    let mut factors = Vec::new();
    while let Some(body) = bodies.pop() {
        match body {
            SetExpr::Select(select) => factors.extend(select.from.iter().flat_map(factors_of)),
            SetExpr::SetOperation { left, right, .. } => {
                bodies.push(left.as_ref());
                bodies.push(right.as_ref());
            }
            _ => {}
        }
    }
    factors
}

fn statement_factors(statement: &Statement) -> Option<Vec<&TableFactor>> {
    match statement {
        Statement::Delete(delete) => {
            let (FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables)) =
                &delete.from;
            Some(
                tables
                    .iter()
                    .chain(delete.using.iter().flatten())
                    .flat_map(factors_of)
                    .collect(),
            )
        }
        Statement::Update(update) => {
            let from = match &update.from {
                Some(
                    UpdateTableFromKind::BeforeSet(tables) | UpdateTableFromKind::AfterSet(tables),
                ) => tables.as_slice(),
                None => &[],
            };
            Some(
                std::iter::once(&update.table)
                    .chain(from)
                    .flat_map(factors_of)
                    .collect(),
            )
        }
        Statement::Merge(merge) => Some(vec![&merge.table, &merge.source]),
        _ => None,
    }
}

impl Visitor for Capture {
    type Break = DataFusionError;

    fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<Self::Break> {
        let factors = statement_factors(statement);
        self.statements.push(factors.is_some());
        if let Some(factors) = factors {
            let relations = self.relations_of(factors.into_iter());
            self.scopes.push(Scope {
                relations,
                barrier: false,
            });
            if let Some(error) = self.assignment_refusal(statement) {
                return ControlFlow::Break(error);
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_statement(&mut self, _statement: &Statement) -> ControlFlow<Self::Break> {
        if self.statements.pop().unwrap_or_default() {
            self.scopes.pop();
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                self.barriers.insert(std::ptr::from_ref(cte.query.as_ref()));
            }
        }
        let barrier = self.barriers.contains(&std::ptr::from_ref(query));
        let mut relations = self.relations_of(select_factors(query).into_iter());
        for relation in &mut relations {
            if relation.prefix.as_ref().is_some_and(Vec::is_empty)
                && query.with.iter().any(|with| {
                    with.cte_tables.iter().any(|cte| {
                        cte.alias
                            .name
                            .value
                            .eq_ignore_ascii_case(&relation.qualifier)
                    })
                })
            {
                relation.prefix = None;
            }
        }
        self.scopes.push(Scope { relations, barrier });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::CompoundIdentifier(idents) = expr
            && idents.len() >= 3
            && self.scopes.len() >= 2
            && let Some(part) = self.captured_part(idents)
        {
            let name = idents
                .iter()
                .map(|ident| ident.value.as_str())
                .collect::<Vec<_>>()
                .join(".");
            return ControlFlow::Break(refusal(&name, &part));
        }
        if let Expr::CompoundIdentifier(idents) = expr
            && self.in_statement_scope()
            && let Some(error) = self.statement_refusal(idents)
        {
            return ControlFlow::Break(error);
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion::sql::sqlparser::dialect::GenericDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn refused(sql: &str) -> bool {
        let statements = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
        statements
            .iter()
            .any(|statement| capture_refusal(statement).is_some_and(|error| is_refusal(&error)))
    }

    #[test]
    fn a_nested_path_whose_middle_part_names_a_subquery_relation_is_refused() {
        for sql in [
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x AND a.y > 20)",
            "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x)",
            "SELECT id, (SELECT max(a.y) FROM s AS a WHERE a.x = t.a.x) AS m FROM t",
            "SELECT id FROM t AS o WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = o.a.x)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.y = t.s.x)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM (SELECT x FROM s) AS a WHERE a.x = t.a.x)",
            "WITH a AS (SELECT x FROM s) SELECT id FROM t WHERE EXISTS (SELECT 1 FROM a WHERE a.x = t.a.x)",
            "WITH q AS (SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x)) SELECT * FROM q",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u AS t WHERE t.k = hc.ns.t.k)",
            "CREATE TABLE t3 AS SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x)",
            "INSERT INTO t2 SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x)",
            "DELETE FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x AND a.y > 20)",
            "DELETE FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = hc.ns.t.a.x AND a.y > 20)",
            "DELETE FROM hc.ns.t WHERE EXISTS (SELECT 1 FROM hc.ns.s AS a WHERE a.x = hc.ns.t.a.x)",
            "UPDATE t SET v = 1 WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x)",
            "MERGE INTO t2 USING (SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x)) AS src ON t2.id = src.id WHEN NOT MATCHED THEN INSERT (id) VALUES (src.id)",
        ] {
            assert!(refused(sql), "{sql}");
        }
    }

    #[test]
    fn a_name_without_a_clash_keeps_todays_route() {
        for sql in [
            "SELECT id FROM t WHERE t.a.x > 4",
            "SELECT id FROM t AS a WHERE t.a.x > 4",
            "SELECT id FROM t WHERE t.a.x IN (SELECT x FROM s AS a WHERE a.y > 20)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s AS q WHERE q.x = t.a.x AND q.y > 20)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s AS q WHERE q.x = hc.ns.t.a.x)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE hc.ns.s.x = t.k)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM hc.ns.s WHERE hc.ns.s.x = t.k)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE ns.s.x = t.k)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.y > 20 AND a.x = 2)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u AS t WHERE t.k = hc.ns.t.p['x'])",
            "SELECT * FROM (SELECT t.a.x FROM t) AS a",
            "WITH q AS (SELECT t.a.x FROM t) SELECT * FROM q AS a",
            "DELETE FROM t WHERE EXISTS (SELECT 1 FROM s AS q WHERE q.x = hc.ns.t.a.x AND q.y > 20)",
            "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u AS t WHERE t.k = hc.ns.t.p['x'] AND t.v > 20)",
            "DELETE FROM t WHERE t.a.x IN (SELECT x FROM s AS a WHERE a.y > 20)",
            "DELETE FROM hc.ns.t AS a WHERE hc.ns.t.k > 1",
            "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns2.t WHERE t.k = ice.ns.t.k)",
            "DELETE FROM ice.ns.t WHERE b IN (SELECT ice.ns.t.b FROM ice.ns.t WHERE ice.ns.t.id = 1)",
        ] {
            assert!(!refused(sql), "{sql}");
        }
    }
}
