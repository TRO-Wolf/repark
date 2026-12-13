use repark_error::{Error, Span};
use repark_plan_spec::{Expr, ExprKind, FilterClause, Origin, Relation, RelationKind};
use repark_types::Scalar;

use crate::keyword::Keyword;
use crate::parse::Parser;
use crate::parse::query::{boxed, relation};
use crate::parse::refuse;
use crate::token::TokenKind;

pub(crate) fn marker() -> Origin {
    Origin::Text(Span {
        start: usize::MAX - 1,
        stop: usize::MAX - 1,
        line: 0,
        column: 0,
    })
}

fn is_marker(origin: &Origin) -> bool {
    origin
        .span()
        .is_some_and(|span| span.start == usize::MAX - 1)
}

fn pipe_expression(origin: Origin, value: Expr, aggregate: bool, clause: &str) -> Expr {
    Expr::new(
        origin,
        ExprKind::PipeExpression {
            value: Box::new(value),
            aggregate,
            clause: clause.to_string(),
        },
    )
}

fn named(expr: &Expr) -> bool {
    match &expr.kind {
        ExprKind::Column { name, .. } => name.parts().is_some(),
        ExprKind::Star { .. } | ExprKind::Regex { .. } => true,
        ExprKind::Alias { names, .. } => names.len() > 1,
        ExprKind::Literal { .. }
        | ExprKind::Parameter { .. }
        | ExprKind::Unary { .. }
        | ExprKind::Binary { .. }
        | ExprKind::InList { .. }
        | ExprKind::InSubquery { .. }
        | ExprKind::Exists { .. }
        | ExprKind::ScalarSubquery { .. }
        | ExprKind::Like { .. }
        | ExprKind::LikeMulti { .. }
        | ExprKind::Cast { .. }
        | ExprKind::Call { .. }
        | ExprKind::NamedArgument { .. }
        | ExprKind::Case { .. }
        | ExprKind::Lambda { .. }
        | ExprKind::LambdaVariable { .. }
        | ExprKind::Window { .. }
        | ExprKind::Extract { .. }
        | ExprKind::UpdateField { .. }
        | ExprKind::GroupingSet { .. }
        | ExprKind::TableArgument { .. }
        | ExprKind::Collate { .. }
        | ExprKind::SemiStructured { .. }
        | ExprKind::InlineFunction { .. }
        | ExprKind::PipeExpression { .. }
        | ExprKind::PipeOrdinal { .. } => false,
    }
}

fn wrap(
    item: Expr,
    origin: &Origin,
    alias_origin: Option<&Origin>,
    aggregate: bool,
    clause: &str,
) -> Expr {
    match item {
        Expr {
            origin: own,
            kind:
                ExprKind::Alias {
                    value,
                    names,
                    metadata,
                },
        } if names.len() == 1 => Expr::new(
            alias_origin.cloned().unwrap_or(own),
            ExprKind::Alias {
                value: Box::new(pipe_expression(origin.clone(), *value, aggregate, clause)),
                names,
                metadata,
            },
        ),
        other => pipe_expression(origin.clone(), other, aggregate, clause),
    }
}

fn patch_expr(expr: &mut Expr, origin: &Origin) {
    if is_marker(&expr.origin) {
        expr.origin = origin.clone();
    }
    if let ExprKind::Alias { value, .. } | ExprKind::PipeExpression { value, .. } = &mut expr.kind {
        patch_expr(value, origin);
    }
    if let ExprKind::Star { replace, .. } = &mut expr.kind {
        for item in replace {
            patch_expr(item, origin);
        }
    }
}

pub(crate) fn patch(relation: &mut Relation, origin: &Origin) {
    let mut current = relation;
    loop {
        if is_marker(&current.origin) {
            current.origin = origin.clone();
        }
        if let RelationKind::Project { items, .. } | RelationKind::Aggregate { items, .. } =
            &mut current.kind
        {
            for item in items {
                patch_expr(item, origin);
            }
        }
        if let RelationKind::Aggregate { grouping, .. } = &mut current.kind {
            for item in grouping {
                patch_expr(item, origin);
            }
        }
        if let RelationKind::Filter { condition, .. } = &mut current.kind {
            patch_expr(condition, origin);
        }
        if let RelationKind::Project { input: inner, .. }
        | RelationKind::With { input: inner, .. }
        | RelationKind::Aggregate { input: inner, .. }
        | RelationKind::Filter { input: inner, .. }
        | RelationKind::PipeOperator { input: inner }
        | RelationKind::Alias { input: inner, .. }
        | RelationKind::SetOperation { left: inner, .. }
        | RelationKind::Join { left: inner, .. }
        | RelationKind::Pivot { input: inner, .. }
        | RelationKind::Unpivot { input: inner, .. }
        | RelationKind::Sample { input: inner, .. }
        | RelationKind::Limit { input: inner, .. }
        | RelationKind::Offset { input: inner, .. }
        | RelationKind::Sort { input: inner, .. }
        | RelationKind::Repartition { input: inner, .. }
        | RelationKind::WindowDefinitions { input: inner, .. }
        | RelationKind::Distinct { input: inner, .. }
        | RelationKind::Hint { input: inner, .. } = &mut current.kind
        {
            current = inner;
        } else {
            return;
        }
    }
}

impl Parser<'_> {
    pub(crate) fn pipe(&mut self, left: Box<Relation>) -> Result<Box<Relation>, Error> {
        let bar = self.at;
        self.bump();
        if !self.options().pipe_syntax {
            let error = refuse::pipe_disabled(self, bar);
            self.defer(error);
        }
        self.pipes += 1;
        let start = self.at;
        let mark = marker();
        if self.is(Keyword::Select) {
            return self.pipe_select(start, left);
        }
        if self.eat_keyword(Keyword::Extend) {
            return self.pipe_extend(left);
        }
        if self.is(Keyword::Set) {
            return self.pipe_set(left);
        }
        if self.eat_keyword(Keyword::Drop) {
            return self.pipe_drop(left);
        }
        if self.eat_keyword(Keyword::As) {
            let name = self.single_name()?;
            return Ok(relation(
                mark,
                RelationKind::Alias {
                    input: boxed(left),
                    name,
                    columns: Vec::new(),
                    qualifier: Vec::new(),
                },
            ));
        }
        if self.eat_keyword(Keyword::Where) {
            return self.pipe_where(start, left);
        }
        if (self.is(Keyword::Pivot) && self.kind_at(1) == TokenKind::LeftParen)
            || (self.is(Keyword::Unpivot) && self.clause_follows(0))
        {
            return self.pipe_pivot(start, left);
        }
        if self.is(Keyword::Tablesample) && self.kind_at(1) == TokenKind::LeftParen {
            return self.sample(left);
        }
        if self.join_follows() {
            return self.join_relation(left);
        }
        if let Some((op, _)) = self.set_operator() {
            self.bump();
            let all = if self.eat_keyword(Keyword::All) {
                true
            } else {
                self.eat_keyword(Keyword::Distinct);
                false
            };
            let right = self.query_primary(false)?;
            return Ok(relation(
                mark,
                RelationKind::SetOperation {
                    left: boxed(left),
                    right: boxed(right),
                    op,
                    all,
                    by_name: false,
                    allow_missing: false,
                },
            ));
        }
        if self.is(Keyword::Aggregate) {
            return self.pipe_aggregate(start, left);
        }
        let boundary = relation(mark, RelationKind::PipeOperator { input: boxed(left) });
        self.pipe_organization(boundary)
    }

    fn pipe_extend(&mut self, left: Box<Relation>) -> Result<Box<Relation>, Error> {
        let mark = marker();
        let items = self.named_expression_seq()?;
        let mut list = vec![Expr::new(
            mark.clone(),
            ExprKind::Star {
                qualifier: Vec::new(),
                plan_id: None,
                except: Vec::new(),
                replace: Vec::new(),
            },
        )];
        list.extend(
            items
                .into_iter()
                .map(|item| wrap(item, &mark, Some(&mark), false, "EXTEND")),
        );
        Ok(project(mark, left, list))
    }

    fn pipe_drop(&mut self, left: Box<Relation>) -> Result<Box<Relation>, Error> {
        let mark = marker();
        let mut names = vec![vec![self.single_name()?]];
        while self.eat(TokenKind::Comma) {
            names.push(vec![self.single_name()?]);
        }
        let star = Expr::new(
            mark.clone(),
            ExprKind::Star {
                qualifier: Vec::new(),
                plan_id: None,
                except: names,
                replace: Vec::new(),
            },
        );
        Ok(project(mark, left, vec![star]))
    }

    fn pipe_where(&mut self, start: usize, left: Box<Relation>) -> Result<Box<Relation>, Error> {
        let mark = marker();
        let condition = *self.expression()?;
        if self.window_clause_follows() {
            self.window_clause()?;
            let error = self.whole(refuse::pipe_where_window(self, start));
            self.defer(error);
        }
        let boundary = relation(
            mark.clone(),
            RelationKind::PipeOperator { input: boxed(left) },
        );
        Ok(self.filter(mark, boundary, condition, FilterClause::Where))
    }

    fn pipe_pivot(&mut self, start: usize, left: Box<Relation>) -> Result<Box<Relation>, Error> {
        if self.is(Keyword::Pivot) && self.kind_at(1) == TokenKind::LeftParen {
            let pivoted = self.pivot(left)?;
            if self.is(Keyword::Unpivot) && self.clause_follows(0) {
                let unpivoted = self.unpivot(pivoted)?;
                let error = self.whole(refuse::pivot_with_unpivot(self, start));
                self.defer(error);
                return Ok(unpivoted);
            }
            return Ok(pivoted);
        }
        let unpivoted = self.unpivot(left)?;
        if self.is(Keyword::Pivot) && self.kind_at(1) == TokenKind::LeftParen {
            let pivoted = self.pivot(unpivoted)?;
            let error = self.whole(refuse::pivot_with_unpivot(self, start));
            self.defer(error);
            return Ok(pivoted);
        }
        Ok(unpivoted)
    }

    fn pipe_select(&mut self, start: usize, left: Box<Relation>) -> Result<Box<Relation>, Error> {
        let mut spec = Box::new(Self::empty_specification());
        self.select_clause(&mut spec)?;
        if self.window_clause_follows() {
            let window_start = self.at;
            let windows = self.window_clause()?;
            spec.windows = Some((window_start, self.at, windows));
        }
        let origin = self.origin_from(start);
        spec.items = std::mem::take(&mut spec.items)
            .into_iter()
            .map(|item| {
                if named(&item) {
                    item
                } else {
                    wrap(item, &origin, None, false, "SELECT")
                }
            })
            .collect();
        Ok(self.assemble(origin, *spec, left))
    }

    fn pipe_set(&mut self, left: Box<Relation>) -> Result<Box<Relation>, Error> {
        self.bump();
        let mut built = left;
        loop {
            let key_start = self.at;
            let name = self.single_name()?;
            let dotted = self.kind() == TokenKind::Dot;
            while self.eat(TokenKind::Dot) {
                self.single_name()?;
            }
            self.expect(TokenKind::Equal)?;
            let target = *self.expression()?;
            if dotted {
                let error = refuse::pipe_set_key(self, key_start);
                self.defer(error);
            }
            let mark = marker();
            let replacement = Expr::new(
                mark.clone(),
                ExprKind::Alias {
                    value: Box::new(pipe_expression(mark.clone(), target, false, "SET")),
                    names: vec![name.clone()],
                    metadata: repark_types::Metadata::new(),
                },
            );
            let star = Expr::new(
                mark.clone(),
                ExprKind::Star {
                    qualifier: Vec::new(),
                    plan_id: None,
                    except: vec![vec![name]],
                    replace: vec![replacement],
                },
            );
            built = project(mark, built, vec![star]);
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        Ok(built)
    }

    fn pipe_aggregate(
        &mut self,
        start: usize,
        left: Box<Relation>,
    ) -> Result<Box<Relation>, Error> {
        self.bump();
        let mark = marker();
        let grouped =
            self.is(Keyword::Group) && self.is_at(1, Keyword::By) && self.starts_expression(2);
        let aggregates: Vec<Expr> = if self.starts_expression(0) && !grouped {
            self.named_expression_seq()?
                .into_iter()
                .map(|item| wrap(item, &mark, Some(&mark), true, "AGGREGATE"))
                .collect()
        } else {
            Vec::new()
        };
        if !(self.is(Keyword::Group) && self.is_at(1, Keyword::By) && self.starts_expression(2)) {
            if aggregates.is_empty() {
                let error = self.whole(refuse::pipe_aggregate_empty(self, start));
                self.defer(error);
            }
            return Ok(relation(
                mark,
                RelationKind::Aggregate {
                    input: boxed(left),
                    grouping: Vec::new(),
                    items: aggregates,
                },
            ));
        }
        let clause_start = self.at;
        let grouping = self.aggregation_clause_named()?;
        if let Some(case) = unsupported(&grouping, &aggregates) {
            let error = self.whole(refuse::pipe_aggregate_case(self, clause_start, case));
            self.defer(error);
        }
        let mut new_grouping = Vec::new();
        let mut items = Vec::new();
        for item in grouping {
            if named(&item) || matches!(item.kind, ExprKind::Alias { .. }) {
                new_grouping.push(item.clone());
                items.push(item);
            } else if let ExprKind::Literal {
                value: Scalar::Integer(ordinal),
            } = item.kind
                && self.options().group_by_ordinal
            {
                let position = i32::try_from(items.len() + 1).unwrap_or(i32::MAX);
                new_grouping.push(Expr::new(
                    mark.clone(),
                    ExprKind::Literal {
                        value: Scalar::Integer(position),
                    },
                ));
                items.push(Expr::new(mark.clone(), ExprKind::PipeOrdinal { ordinal }));
            } else {
                new_grouping.push(item.clone());
                items.push(item);
            }
        }
        items.extend(aggregates);
        Ok(relation(
            mark,
            RelationKind::Aggregate {
                input: boxed(left),
                grouping: new_grouping,
                items,
            },
        ))
    }
}

fn project(origin: Origin, input: Box<Relation>, items: Vec<Expr>) -> Box<Relation> {
    relation(
        origin,
        RelationKind::Project {
            input: boxed(input),
            items,
        },
    )
}

fn unsupported(grouping: &[Expr], aggregates: &[Expr]) -> Option<&'static str> {
    if let [only] = grouping
        && let ExprKind::Column { name, .. } = &only.kind
        && name
            .parts()
            .is_some_and(|parts| parts.len() == 1 && parts[0].eq_ignore_ascii_case("ALL"))
    {
        return Some("GROUP BY ALL");
    }
    let mut found = None;
    for expr in grouping.iter().chain(aggregates) {
        repark_plan_spec::Walk::walk(expr, &mut |visit| {
            if found.is_some() {
                return;
            }
            let repark_plan_spec::Visit::Expr(inner) = visit else {
                return;
            };
            found = case_of(&inner.kind);
        });
    }
    found
}

fn case_of(kind: &ExprKind) -> Option<&'static str> {
    if let ExprKind::GroupingSet { kind, .. } = kind {
        return Some(match kind {
            repark_plan_spec::GroupingKind::Cube => "GROUP BY CUBE",
            repark_plan_spec::GroupingKind::Rollup => "GROUP BY ROLLUP",
            repark_plan_spec::GroupingKind::Sets => "GROUPING SETS",
        });
    }
    if let ExprKind::Call { name, args, .. } = kind
        && args.len() == 1
        && let Some([single]) = name.parts()
    {
        if single.eq_ignore_ascii_case("GROUPING") {
            return Some("GROUPING");
        }
        if single.eq_ignore_ascii_case("GROUPING_ID") {
            return Some("GROUPING_ID");
        }
    }
    if let ExprKind::Window { .. } = kind {
        return Some(
            "window functions; please update the query to move the window functions to a subsequent |> SELECT operator instead",
        );
    }
    None
}
