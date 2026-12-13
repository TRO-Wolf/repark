use repark_error::Error;
use repark_plan_spec::{
    CallScope, Cte, Expr, ExprKind, FilterClause, Name, Origin, Relation, RelationKind,
    RepartitionKeys, SetOp, SortDirection, SortItem, Statement, StatementKind,
};

use crate::keyword::Keyword;
use crate::parse::expression::node;
use crate::parse::refuse;
use crate::parse::{Node, Parser, pipe};
use crate::token::TokenKind;

pub(crate) const QUERY_WEIGHT: usize = 4;
const SET_LINK_WEIGHT: usize = 1;
const SUBQUERY_WEIGHT: usize = 6;
const ROW_ENDS: [Keyword; 16] = [
    Keyword::From,
    Keyword::Where,
    Keyword::Group,
    Keyword::Having,
    Keyword::Order,
    Keyword::Sort,
    Keyword::Cluster,
    Keyword::Distribute,
    Keyword::Limit,
    Keyword::Offset,
    Keyword::Window,
    Keyword::Union,
    Keyword::Except,
    Keyword::Minus,
    Keyword::Intersect,
    Keyword::Lateral,
];
const OPERATOR_WORDS: [Keyword; 11] = [
    Keyword::And,
    Keyword::Or,
    Keyword::Is,
    Keyword::Not,
    Keyword::In,
    Keyword::Like,
    Keyword::Ilike,
    Keyword::Rlike,
    Keyword::Between,
    Keyword::Div,
    Keyword::Collate,
];

pub(crate) fn statement(parser: &mut Parser<'_>) -> Result<Statement, Error> {
    parser.single_statement()
}

pub(crate) fn whole_query(parser: &mut Parser<'_>) -> Result<Relation, Error> {
    parser.single_query()
}

pub(crate) fn relation(origin: Origin, kind: RelationKind) -> Box<Relation> {
    Box::new(Relation::new(origin, kind))
}

pub(crate) fn boxed(relation: Box<Relation>) -> Box<Relation> {
    relation
}

pub(crate) enum LimitCount {
    All,
    Count(Node),
}

pub(crate) struct Organization {
    order: Vec<SortItem>,
    cluster: Vec<Expr>,
    distribute: Vec<Expr>,
    sort: Vec<SortItem>,
    windows: Option<(usize, usize, Vec<repark_plan_spec::NamedWindow>)>,
    limit: Option<LimitCount>,
    offset: Option<Node>,
}

impl Parser<'_> {
    pub(crate) fn single_statement(&mut self) -> Result<Statement, Error> {
        let statement = self.statement_body()?;
        if !self.ends_at(0)
            && (self.kind_at(1) != TokenKind::End || self.cannot_be_name(self.token()))
        {
            return Err(self.leftover());
        }
        while self.eat(TokenKind::Semicolon) {}
        self.finish()?;
        Ok(statement)
    }

    pub(crate) fn statement_body(&mut self) -> Result<Statement, Error> {
        let start = self.at;
        if let Some(statement) = self.change_statement()? {
            return Ok(statement);
        }
        if let Some(statement) = self.command_statement()? {
            return Ok(statement);
        }
        if !(self.starts_query(0) || self.kind() == TokenKind::LeftParen) {
            return Err(self.syntax_error());
        }
        self.query_depth += 1;
        let query = self.query(true);
        self.query_depth -= 1;
        let query = query?;
        Ok(Statement::new(
            self.origin_from(start),
            StatementKind::Query {
                query: boxed(query),
            },
        ))
    }

    pub(crate) fn single_query(&mut self) -> Result<Relation, Error> {
        self.query_depth += 1;
        let query = self.query(false);
        self.query_depth -= 1;
        let query = query?;
        self.finish()?;
        Ok(*query)
    }

    pub(crate) fn query(&mut self, top: bool) -> Result<Box<Relation>, Error> {
        let result = if self.enter(QUERY_WEIGHT) {
            self.query_body(top)
        } else {
            Err(refuse::too_deep())
        };
        self.leave(QUERY_WEIGHT);
        result
    }

    fn query_body(&mut self, top: bool) -> Result<Box<Relation>, Error> {
        let start = self.at;
        let ctes = if self.is(Keyword::With) {
            Some(self.ctes()?)
        } else {
            None
        };
        if top
            && ctes.is_some()
            && [
                Keyword::Insert,
                Keyword::Delete,
                Keyword::Update,
                Keyword::Merge,
            ]
            .iter()
            .any(|keyword| self.is(*keyword))
        {
            return Err(self.syntax_error());
        }
        let term = self.query_term(0, top)?;
        let organized = self.query_organization(term)?;
        let mut built = match ctes {
            Some((ctes, recursive)) => relation(
                self.origin_from(start),
                RelationKind::With {
                    input: boxed(organized),
                    ctes,
                    recursive,
                },
            ),
            None => organized,
        };
        if self.pipes > 0 {
            let origin = self.origin_from(start);
            pipe::patch(&mut built, &origin);
        }
        Ok(built)
    }

    pub(crate) fn ctes(&mut self) -> Result<(Vec<Cte>, bool), Error> {
        let start = self.at;
        self.expect_keyword(Keyword::With)?;
        let recursive = self.eat_keyword(Keyword::Recursive);
        let mut ctes: Vec<Cte> = Vec::new();
        loop {
            let cte_start = self.at;
            let name = self.single_name()?;
            let columns = if self.kind() == TokenKind::LeftParen && !self.starts_query(1) {
                self.identifier_list()?
            } else {
                Vec::new()
            };
            let mut max_level = None;
            if self.is(Keyword::Max) && self.is_at(1, Keyword::Recursion) {
                self.bump();
                self.bump();
                self.expect_keyword(Keyword::Level)?;
                let level_start = self.at;
                let text = self.integer_value()?;
                max_level = Some(self.int_value(level_start, &text)?);
                if !recursive {
                    let error = self.whole(refuse::max_recursion(self, start));
                    self.defer(error);
                }
            }
            self.eat_keyword(Keyword::As);
            self.expect(TokenKind::LeftParen)?;
            let query = self.query(false)?;
            self.expect(TokenKind::RightParen)?;
            ctes.push(Cte {
                origin: self.origin_from(cte_start),
                name,
                columns,
                query: boxed(query),
                max_level,
            });
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        let mut duplicates: Vec<String> = Vec::new();
        for (index, cte) in ctes.iter().enumerate() {
            if ctes[..index].iter().any(|other| other.name == cte.name)
                && !duplicates.contains(&cte.name)
            {
                duplicates.push(cte.name.clone());
            }
        }
        if !duplicates.is_empty() {
            let error = self.whole(refuse::duplicate_ctes(self, start, &duplicates));
            self.defer(error);
        }
        Ok((ctes, recursive))
    }

    pub(crate) fn set_operator(&self) -> Option<(SetOp, u8)> {
        let legacy = self.options().legacy_set_operations;
        if self.is(Keyword::Intersect) {
            Some((SetOp::Intersect, if legacy { 2 } else { 3 }))
        } else if self.is(Keyword::Union) {
            Some((SetOp::Union, 2))
        } else if self.is(Keyword::Except) || self.is(Keyword::Minus) {
            Some((SetOp::Except, 2))
        } else {
            None
        }
    }

    fn query_term(&mut self, level: u8, top: bool) -> Result<Box<Relation>, Error> {
        let start = self.at;
        let mut left = self.query_primary(top)?;
        let mut links = 0;
        let result = loop {
            if self.kind() == TokenKind::PipeOperator && level <= 1 {
                if !self.enter(SET_LINK_WEIGHT) {
                    links += 1;
                    break Err(refuse::too_deep());
                }
                links += 1;
                left = match self.pipe(left) {
                    Ok(piped) => piped,
                    Err(error) => break Err(error),
                };
                continue;
            }
            let Some((op, own)) = self.set_operator() else {
                break Ok(left);
            };
            if own < level.max(1) {
                break Ok(left);
            }
            if !self.enter(SET_LINK_WEIGHT) {
                links += 1;
                break Err(refuse::too_deep());
            }
            links += 1;
            self.bump();
            let all = if self.eat_keyword(Keyword::All) {
                true
            } else {
                self.eat_keyword(Keyword::Distinct);
                false
            };
            let right = match self.query_term(own + 1, false) {
                Ok(right) => right,
                Err(error) => break Err(error),
            };
            let origin = self.origin_from(start);
            left = relation(
                origin.clone(),
                RelationKind::SetOperation {
                    left: boxed(left),
                    right: boxed(right),
                    op,
                    all,
                    by_name: false,
                    allow_missing: false,
                },
            );
            if self.pipes > 0 {
                pipe::patch(&mut left, &origin);
            }
        };
        self.leave(links * SET_LINK_WEIGHT);
        result
    }

    pub(crate) fn query_primary(&mut self, top: bool) -> Result<Box<Relation>, Error> {
        let start = self.at;
        if self.is(Keyword::Select) {
            if self.is_at(1, Keyword::Transform)
                && self.kind_at(2) == TokenKind::LeftParen
                && self.transform_follows(2)
            {
                return Err(refuse::transform(self, start));
            }
            return self.query_specification();
        }
        if (self.is(Keyword::Map) || self.is(Keyword::Reduce)) && self.transform_follows(0) {
            return Err(refuse::transform(self, start));
        }
        if self.is(Keyword::From) {
            return self.parse_from_statement(top);
        }
        if self.is(Keyword::Table) {
            self.bump();
            return self.table_reference();
        }
        if self.is(Keyword::Values) {
            return self.inline_table();
        }
        if self.kind() == TokenKind::LeftParen {
            self.bump();
            let query = self.query(false)?;
            self.expect(TokenKind::RightParen)?;
            return Ok(query);
        }
        Err(self.syntax_error())
    }

    fn organization_starts(&self) -> bool {
        let by = self.is_at(1, Keyword::By);
        ((self.is(Keyword::Order)
            || self.is(Keyword::Cluster)
            || self.is(Keyword::Distribute)
            || self.is(Keyword::Sort))
            && by)
            || (self.is(Keyword::Window) && self.window_clause_follows())
            || self.is(Keyword::Limit)
            || self.is(Keyword::Offset)
    }

    fn organization(&mut self) -> Result<Organization, Error> {
        let mut found = Organization {
            order: Vec::new(),
            cluster: Vec::new(),
            distribute: Vec::new(),
            sort: Vec::new(),
            windows: None,
            limit: None,
            offset: None,
        };
        if self.is(Keyword::Order) && self.is_at(1, Keyword::By) {
            self.bump();
            self.bump();
            found.order = self.sort_items()?;
        }
        if self.is(Keyword::Cluster) && self.is_at(1, Keyword::By) {
            self.bump();
            self.bump();
            found.cluster = self.expression_list()?;
        }
        if self.is(Keyword::Distribute) && self.is_at(1, Keyword::By) {
            self.bump();
            self.bump();
            found.distribute = self.expression_list()?;
        }
        if self.is(Keyword::Sort) && self.is_at(1, Keyword::By) {
            self.bump();
            self.bump();
            found.sort = self.sort_items()?;
        }
        if self.is(Keyword::Window) && self.window_clause_follows() {
            let window_start = self.at;
            let windows = self.window_clause()?;
            found.windows = Some((window_start, self.at, windows));
        }
        if self.eat_keyword(Keyword::Limit) {
            found.limit = Some(if self.eat_keyword(Keyword::All) {
                LimitCount::All
            } else {
                LimitCount::Count(self.expression()?)
            });
        }
        if self.eat_keyword(Keyword::Offset) {
            found.offset = Some(self.expression()?);
        }
        Ok(found)
    }

    pub(crate) fn pipe_organization(
        &mut self,
        input: Box<Relation>,
    ) -> Result<Box<Relation>, Error> {
        let Some((start, after, found)) = self.organization_part()? else {
            return Ok(input);
        };
        let mut clause = "";
        if !found.order.is_empty() {
            clause = "ORDER BY";
        } else if !found.cluster.is_empty() {
            clause = "CLUSTER BY";
        } else if !found.sort.is_empty() && !found.distribute.is_empty() {
            clause = "SORT BY ... DISTRIBUTE BY ...";
        } else if !found.sort.is_empty() {
            clause = "SORT BY";
        } else if !found.distribute.is_empty() {
            clause = "DISTRIBUTE BY";
        }
        if found.windows.is_some() {
            let error = refuse::pipe_clauses(self, start, "the WINDOW clause");
            self.defer(error);
        }
        if found.offset.is_some() {
            if !clause.is_empty() {
                let error = refuse::pipe_multiple(self, start, clause, "OFFSET");
                self.defer(error);
            }
            clause = "OFFSET";
        }
        if found.limit.is_some() && !clause.is_empty() && clause != "OFFSET" {
            let error = refuse::pipe_multiple(self, start, clause, "LIMIT");
            self.defer(error);
        }
        Ok(self.organize(input, Some((start, after, found))))
    }

    pub(crate) fn query_organization(
        &mut self,
        input: Box<Relation>,
    ) -> Result<Box<Relation>, Error> {
        let part = self.organization_part()?;
        Ok(self.organize(input, part))
    }

    pub(crate) fn organization_part(
        &mut self,
    ) -> Result<Option<(usize, usize, Organization)>, Error> {
        if !self.organization_starts() {
            return Ok(None);
        }
        let start = self.at;
        let found = self.organization()?;
        Ok(Some((start, self.at, found)))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the four result clauses Spark combines"
    )]
    fn ordered(
        &mut self,
        start: usize,
        origin: &Origin,
        input: Box<Relation>,
        order: Vec<SortItem>,
        cluster: Vec<Expr>,
        distribute: Vec<Expr>,
        sort: Vec<SortItem>,
    ) -> Box<Relation> {
        let shape = (
            !order.is_empty(),
            !cluster.is_empty(),
            !distribute.is_empty(),
            !sort.is_empty(),
        );
        match shape {
            (true, false, false, false) => relation(
                origin.clone(),
                RelationKind::Sort {
                    input: boxed(input),
                    order,
                    global: true,
                },
            ),
            (false, false, false, true) => relation(
                origin.clone(),
                RelationKind::Sort {
                    input: boxed(input),
                    order: sort,
                    global: false,
                },
            ),
            (false, false, true, false) => repartition(origin, input, distribute),
            (false, false, true, true) => relation(
                origin.clone(),
                RelationKind::Sort {
                    input: boxed(repartition(origin, input, distribute)),
                    order: sort,
                    global: false,
                },
            ),
            (false, true, false, false) => {
                let order = cluster
                    .iter()
                    .map(|value| SortItem {
                        origin: origin.clone(),
                        value: value.clone(),
                        direction: Some(SortDirection::Ascending),
                        nulls: None,
                    })
                    .collect();
                relation(
                    origin.clone(),
                    RelationKind::Sort {
                        input: boxed(repartition(origin, input, cluster)),
                        order,
                        global: false,
                    },
                )
            }
            (false, false, false, false) => input,
            (true | false, true | false, true | false, true | false) => {
                let error = refuse::combined_clauses(self, start);
                self.defer(error);
                input
            }
        }
    }

    pub(crate) fn organize(
        &mut self,
        input: Box<Relation>,
        part: Option<(usize, usize, Organization)>,
    ) -> Box<Relation> {
        let Some((start, after, found)) = part else {
            return input;
        };
        let origin = self.origin_range(start, after);
        let Organization {
            order,
            mut cluster,
            mut distribute,
            sort,
            windows,
            mut limit,
            mut offset,
        } = found;
        for value in cluster.iter_mut().chain(distribute.iter_mut()) {
            self.adopt(&origin, value);
        }
        if let Some(LimitCount::Count(count)) = &mut limit {
            self.adopt(&origin, count);
        }
        if let Some(count) = &mut offset {
            self.adopt(&origin, count);
        }
        let sorted = self.ordered(start, &origin, input, order, cluster, distribute, sort);
        let windowed = match windows {
            Some((first, after, windows)) => relation(
                self.origin_range(first, after),
                RelationKind::WindowDefinitions {
                    input: boxed(sorted),
                    windows,
                },
            ),
            None => sorted,
        };
        let offset_applied = match offset {
            Some(count) => relation(
                origin.clone(),
                RelationKind::Offset {
                    input: boxed(windowed),
                    count: *count,
                },
            ),
            None => windowed,
        };
        match limit {
            Some(count) => relation(
                origin,
                RelationKind::Limit {
                    input: boxed(offset_applied),
                    count: match count {
                        LimitCount::All => None,
                        LimitCount::Count(count) => Some(*count),
                    },
                },
            ),
            None => offset_applied,
        }
    }

    pub(crate) fn subquery(&mut self, open: usize) -> Result<Box<Relation>, Error> {
        self.at = open;
        self.expect(TokenKind::LeftParen)?;
        self.query_depth += 1;
        let query = if self.enter(SUBQUERY_WEIGHT) {
            self.query(false)
        } else {
            Err(refuse::too_deep())
        };
        self.leave(SUBQUERY_WEIGHT);
        self.query_depth -= 1;
        let query = query?;
        self.require(TokenKind::RightParen)?;
        Ok(query)
    }

    pub(crate) fn exists(&mut self, start: usize) -> Result<Node, Error> {
        self.bump();
        let query = self.subquery(start + 1)?;
        let origin = self.origin_from(start);
        self.inherits(&origin);
        Ok(node(origin, ExprKind::Exists { query }))
    }

    pub(crate) fn typed_row_at(&self, open: usize, list: bool) -> bool {
        if !(self.is_at(open + 1, Keyword::Select) || self.is_at(open + 1, Keyword::Values))
            || !matches!(
                self.kind_at(open + 2),
                TokenKind::String | TokenKind::DoubleQuoted
            )
        {
            return false;
        }
        let close = self.matching(open);
        if close <= open + 2 || self.is_string_at(open + 3) {
            return false;
        }
        if list
            && self.is_word_at(open + 3)
            && !OPERATOR_WORDS
                .iter()
                .any(|word| self.is_at(open + 3, *word))
        {
            return false;
        }
        let mut depth = 0usize;
        let mut comma = false;
        for at in open + 3..close {
            let kind = self.kind_at(at);
            if kind == TokenKind::LeftParen {
                depth += 1;
                continue;
            }
            if kind == TokenKind::RightParen {
                depth = depth.saturating_sub(1);
                continue;
            }
            if depth > 0 {
                continue;
            }
            comma |= kind == TokenKind::Comma;
            if list && self.is_at(at, Keyword::As) {
                return false;
            }
            if ROW_ENDS.iter().any(|word| self.is_at(at, *word)) && !self.is_at(at - 1, Keyword::As)
            {
                return false;
            }
        }
        list || comma
    }

    pub(crate) fn scalar_subquery(&mut self, start: usize) -> Result<Node, Error> {
        let query = self.subquery(start)?;
        Ok(node(
            self.origin_from(start),
            ExprKind::ScalarSubquery { query },
        ))
    }

    pub(crate) fn in_subquery(&mut self, from: usize, value: Expr) -> Result<Node, Error> {
        let open = self.at;
        let query = self.subquery(open)?;
        let values = match value {
            Expr {
                kind:
                    ExprKind::Call {
                        name: Name::Parts(parts),
                        args,
                        scope: CallScope::Builtin | CallScope::Internal,
                        ..
                    },
                ..
            } if parts.len() == 1 && parts.first().is_some_and(|part| part == "struct") => args,
            other => vec![other],
        };
        Ok(node(
            self.origin_from(from),
            ExprKind::InSubquery { values, query },
        ))
    }

    pub(crate) fn int_value(&self, start: usize, text: &str) -> Result<i32, Error> {
        text.parse::<i32>().map_err(|_| {
            refuse::numeric_range(self, start, text, "-2147483648", "2147483647", "int")
        })
    }

    pub(crate) fn integer_value(&mut self) -> Result<String, Error> {
        let start = self.at;
        self.eat(TokenKind::Minus);
        if self.kind() != TokenKind::Integer {
            return Err(self.syntax_error());
        }
        self.bump();
        Ok(self.source_from(start).to_string())
    }

    pub(crate) fn identifier_list(&mut self) -> Result<Vec<String>, Error> {
        self.expect(TokenKind::LeftParen)?;
        let mut names = vec![self.single_name()?];
        while self.eat(TokenKind::Comma) {
            names.push(self.single_name()?);
        }
        self.expect(TokenKind::RightParen)?;
        Ok(names)
    }

    pub(crate) fn filter(
        &self,
        origin: Origin,
        input: Box<Relation>,
        mut condition: Expr,
        clause: FilterClause,
    ) -> Box<Relation> {
        self.adopt(&origin, &mut condition);
        relation(
            origin,
            RelationKind::Filter {
                input: boxed(input),
                condition,
                clause,
            },
        )
    }
}

fn repartition(origin: &Origin, input: Box<Relation>, keys: Vec<Expr>) -> Box<Relation> {
    relation(
        origin.clone(),
        RelationKind::Repartition {
            input: boxed(input),
            partitions: None,
            keys: RepartitionKeys::Hash { keys },
            shuffle: true,
        },
    )
}

#[cfg(test)]
mod tests;
