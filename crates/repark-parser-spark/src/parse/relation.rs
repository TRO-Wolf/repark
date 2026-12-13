use repark_error::{Condition, Error, Span};
use repark_plan_spec::{
    CallScope, Expr, ExprKind, JoinCondition, JoinKind, Name, Origin, Property, Relation,
    RelationKind, TimeTravel,
};
use repark_types::Scalar;

use crate::keyword::Keyword;
use crate::parse::Parser;
use crate::parse::query::{boxed, relation};
use crate::parse::refuse;
use crate::token::TokenKind;

mod function;
mod pivot;

const RELATION_WEIGHT: usize = 12;
const JOIN_WEIGHT: usize = 1;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrimaryKind {
    Table,
    Query,
    Parenthesized,
    Values,
    Function,
}

fn comma_marker() -> Origin {
    Origin::Text(Span {
        start: usize::MAX,
        stop: usize::MAX,
        line: 0,
        column: 0,
    })
}

fn is_marker(origin: &Origin) -> bool {
    origin.span().is_some_and(|span| span.start == usize::MAX)
}

fn mark_commas(relation: &mut Relation, origin: &Origin) {
    let mut current = relation;
    loop {
        if is_marker(&current.origin) {
            current.origin = origin.clone();
        }
        if let RelationKind::Join { left: inner, .. }
        | RelationKind::Pivot { input: inner, .. }
        | RelationKind::Unpivot { input: inner, .. }
        | RelationKind::Filter { input: inner, .. }
        | RelationKind::Alias { input: inner, .. }
        | RelationKind::Generate { input: inner, .. } = &mut current.kind
        {
            current = inner;
        } else {
            return;
        }
    }
}

enum Method {
    Empty,
    Percent(f64),
    Rows(Expr),
    Bucket(f64),
    BucketOn(&'static str),
    Bytes(String),
}

struct SampleSpec {
    start: usize,
    after: usize,
    method: Method,
    seed: Option<i64>,
}

impl Parser<'_> {
    pub(crate) fn as_names_columns(&self) -> bool {
        self.is(Keyword::As) && self.kind_at(1) == TokenKind::LeftParen && self.is_strict_word_at(0)
    }

    pub(crate) fn is_strict_word_at(&self, ahead: usize) -> bool {
        if let TokenKind::Keyword(keyword) = self.kind_at(ahead)
            && keyword.is_strict_non_reserved(&self.options().words)
        {
            return false;
        }
        self.is_word_at(ahead)
    }

    pub(crate) fn parse_from_clause(&mut self) -> Result<Box<Relation>, Error> {
        let start = self.at;
        self.expect_keyword(Keyword::From)?;
        let mut joined: Option<Box<Relation>> = None;
        let mut links = 0;
        let result = loop {
            let lateral = self.is(Keyword::Lateral) && !self.is_at(1, Keyword::View);
            if lateral {
                self.bump();
            }
            let primary_start = self.at;
            let (mut right, kind) = match self.relation_primary() {
                Ok(found) => found,
                Err(error) => break Err(error),
            };
            let ansi = self.options().ansi_relation_precedence;
            if ansi {
                right = match self.relation_extensions(right, &mut links) {
                    Ok(extended) => extended,
                    Err(error) => break Err(error),
                };
            }
            let base = match joined.take() {
                None => right,
                Some(left) => {
                    if !self.enter(JOIN_WEIGHT) {
                        links += 1;
                        break Err(refuse::too_deep());
                    }
                    links += 1;
                    if lateral && !matches!(kind, PrimaryKind::Query | PrimaryKind::Function) {
                        let error = refuse::lateral_relation(self, primary_start);
                        self.defer(error);
                    }
                    relation(
                        comma_marker(),
                        RelationKind::Join {
                            left: boxed(left),
                            right: boxed(right),
                            kind: JoinKind::Inner,
                            condition: JoinCondition::Absent,
                            lateral,
                        },
                    )
                }
            };
            if ansi {
                joined = Some(base);
            } else {
                match self.relation_extensions(base, &mut links) {
                    Ok(extended) => joined = Some(extended),
                    Err(error) => break Err(error),
                }
            }
            if !self.eat(TokenKind::Comma) {
                break Ok(());
            }
        };
        self.leave(links * JOIN_WEIGHT);
        result?;
        let Some(mut from) = joined else {
            return Err(self.syntax_error());
        };
        let mut laterals = 0;
        let mut generates = Vec::new();
        while self.is(Keyword::Lateral) && self.is_at(1, Keyword::View) {
            laterals += 1;
            generates.push(self.lateral_view()?);
        }
        if laterals > 0
            && ((self.is(Keyword::Pivot) && self.kind_at(1) == TokenKind::LeftParen)
                || (self.is(Keyword::Unpivot) && self.clause_follows(0)))
        {
            let pivot = self.is(Keyword::Pivot);
            let error = refuse::lateral_with_pivot(self, start, pivot);
            self.defer(error);
        }
        if self.is(Keyword::Pivot) && self.kind_at(1) == TokenKind::LeftParen {
            from = self.pivot(from)?;
            if self.is(Keyword::Unpivot) && self.clause_follows(0) {
                let error = refuse::pivot_with_unpivot(self, start);
                self.defer(error);
                from = self.unpivot(from)?;
            }
        } else if self.is(Keyword::Unpivot) && self.clause_follows(0) {
            from = self.unpivot(from)?;
        }
        for lateral in generates {
            from = crate::parse::select::generate(from, lateral);
        }
        let origin = self.origin_from(start);
        mark_commas(&mut from, &origin);
        Ok(from)
    }

    fn relation_extensions(
        &mut self,
        mut base: Box<Relation>,
        links: &mut usize,
    ) -> Result<Box<Relation>, Error> {
        loop {
            if self.join_follows() {
                if !self.enter(JOIN_WEIGHT) {
                    *links += 1;
                    return Err(refuse::too_deep());
                }
                *links += 1;
                base = self.join_relation(base)?;
            } else if self.is(Keyword::Pivot) && self.kind_at(1) == TokenKind::LeftParen {
                base = self.pivot(base)?;
            } else if self.is(Keyword::Unpivot) && self.clause_follows(0) {
                base = self.unpivot(base)?;
            } else {
                return Ok(base);
            }
        }
    }

    pub(crate) fn join_follows(&self) -> bool {
        let mut ahead = usize::from(self.is(Keyword::Natural));
        let join_words = [
            Keyword::Inner,
            Keyword::Cross,
            Keyword::Left,
            Keyword::Right,
            Keyword::Full,
            Keyword::Outer,
            Keyword::Semi,
            Keyword::Anti,
        ];
        while join_words.iter().any(|keyword| self.is_at(ahead, *keyword)) && ahead < 4 {
            ahead += 1;
        }
        self.is_at(ahead, Keyword::Join)
            || [
                Keyword::Inner,
                Keyword::Cross,
                Keyword::Left,
                Keyword::Right,
                Keyword::Full,
                Keyword::Natural,
            ]
            .iter()
            .any(|keyword| self.is(*keyword))
    }

    fn join_kind(&mut self) -> JoinKind {
        if self.eat_keyword(Keyword::Inner) {
            return JoinKind::Inner;
        }
        if self.eat_keyword(Keyword::Cross) {
            return JoinKind::Cross;
        }
        if self.eat_keyword(Keyword::Left) {
            if self.eat_keyword(Keyword::Semi) {
                return JoinKind::LeftSemi;
            }
            if self.eat_keyword(Keyword::Anti) {
                return JoinKind::LeftAnti;
            }
            self.eat_keyword(Keyword::Outer);
            return JoinKind::LeftOuter;
        }
        if self.eat_keyword(Keyword::Semi) {
            return JoinKind::LeftSemi;
        }
        if self.eat_keyword(Keyword::Anti) {
            return JoinKind::LeftAnti;
        }
        if self.eat_keyword(Keyword::Right) {
            self.eat_keyword(Keyword::Outer);
            return JoinKind::RightOuter;
        }
        if self.eat_keyword(Keyword::Full) {
            self.eat_keyword(Keyword::Outer);
            return JoinKind::FullOuter;
        }
        JoinKind::Inner
    }

    pub(crate) fn join_relation(&mut self, left: Box<Relation>) -> Result<Box<Relation>, Error> {
        let start = self.at;
        let natural = self.eat_keyword(Keyword::Natural);
        let kind = self.join_kind();
        self.require_keyword(Keyword::Join)?;
        let lateral = self.eat_keyword(Keyword::Lateral);
        let right_start = self.at;
        let (right, right_kind) = self.relation_primary()?;
        if lateral && !matches!(right_kind, PrimaryKind::Query | PrimaryKind::Function) {
            let error = refuse::lateral_relation(self, right_start);
            self.defer(error);
        }
        let condition = if natural {
            JoinCondition::Natural
        } else if self.eat_keyword(Keyword::On) {
            JoinCondition::On {
                condition: *self.expression()?,
            }
        } else if self.is(Keyword::Using) && self.kind_at(1) == TokenKind::LeftParen {
            self.bump();
            JoinCondition::Using {
                columns: self.identifier_list()?,
            }
        } else {
            JoinCondition::Absent
        };
        let origin = self.origin_from(start);
        match (&condition, lateral, natural) {
            (JoinCondition::Using { .. }, true, _) => {
                let error = refuse::lateral_using(self, start);
                self.defer(error);
            }
            (JoinCondition::Natural, true, _) => {
                let error = refuse::incompatible_join(self, start, "LATERAL", "NATURAL");
                self.defer(error);
            }
            (JoinCondition::Natural, false, true) if kind == JoinKind::Cross => {
                let error = refuse::incompatible_join(self, start, "NATURAL", "Cross");
                self.defer(error);
            }
            _ => {}
        }
        if lateral
            && !matches!(
                kind,
                JoinKind::Inner | JoinKind::Cross | JoinKind::LeftOuter
            )
        {
            let error = refuse::lateral_join_kind(self, start, &kind);
            self.defer(error);
        }
        let mut condition = condition;
        if let JoinCondition::On { condition } = &mut condition {
            self.adopt(&origin, condition);
        }
        Ok(relation(
            origin,
            RelationKind::Join {
                left: boxed(left),
                right: boxed(right),
                kind,
                condition,
                lateral,
            },
        ))
    }

    pub(crate) fn relation_primary(&mut self) -> Result<(Box<Relation>, PrimaryKind), Error> {
        let result = if self.enter(RELATION_WEIGHT) {
            self.relation_primary_body()
        } else {
            Err(refuse::too_deep())
        };
        self.leave(RELATION_WEIGHT);
        result
    }

    fn relation_primary_body(&mut self) -> Result<(Box<Relation>, PrimaryKind), Error> {
        let start = self.at;
        if self.kind() == TokenKind::LeftParen {
            return self.parenthesized_relation(start);
        }
        if self.is(Keyword::Values) {
            return Ok((self.inline_table()?, PrimaryKind::Values));
        }
        if self.is(Keyword::Stream)
            && (self.is_word_at(1) || self.kind_at(1) == TokenKind::LeftParen)
        {
            return Err(refuse::streaming(self, start));
        }
        let function = if self.is(Keyword::Identifier) && self.kind_at(1) == TokenKind::LeftParen {
            self.is_identifier_clause_call()
        } else {
            self.function_name_end().is_some()
        };
        if function {
            return Ok((self.table_function()?, PrimaryKind::Function));
        }
        Ok((self.table_primary(start)?, PrimaryKind::Table))
    }

    fn parenthesized_relation(
        &mut self,
        start: usize,
    ) -> Result<(Box<Relation>, PrimaryKind), Error> {
        self.bump();
        let (inner, kind) = if self.starts_query(0) {
            self.query_depth += 1;
            let query = self.query(false);
            self.query_depth -= 1;
            (query?, PrimaryKind::Query)
        } else {
            (self.nested_relation()?, PrimaryKind::Parenthesized)
        };
        self.require(TokenKind::RightParen)?;
        let sampled = self.optional_sample(inner)?;
        let aliased = self.table_alias(start, sampled, kind == PrimaryKind::Query)?;
        Ok((aliased, kind))
    }

    fn table_primary(&mut self, start: usize) -> Result<Box<Relation>, Error> {
        let table = self.table_reference()?;
        let traveled = if self.temporal_follows(0) {
            self.time_travel(table)?
        } else {
            table
        };
        let optioned = if self.is(Keyword::With) && self.kind_at(1) == TokenKind::LeftParen {
            self.relation_options(traveled)?
        } else {
            traveled
        };
        let sample = self.sample_spec()?;
        let aliased = self.table_alias(start, optioned, false)?;
        Ok(match sample {
            Some(spec) => self.build_sample(aliased, spec),
            None => aliased,
        })
    }

    fn is_identifier_clause_table(&self) -> bool {
        if !(self.is(Keyword::Identifier) && self.kind_at(1) == TokenKind::LeftParen) {
            return false;
        }
        let close = self.matching(1);
        !matches!(
            self.kind_at(close + 1),
            TokenKind::LeftParen | TokenKind::Dot
        )
    }

    fn nested_relation(&mut self) -> Result<Box<Relation>, Error> {
        let lateral = self.is(Keyword::Lateral) && !self.is_at(1, Keyword::View);
        if lateral {
            self.bump();
        }
        let (base, _) = self.relation_primary()?;
        let mut links = 0;
        let result = self.relation_extensions(base, &mut links);
        self.leave(links * JOIN_WEIGHT);
        result
    }

    pub(crate) fn table_reference(&mut self) -> Result<Box<Relation>, Error> {
        let clause = self.is_identifier_clause_table();
        self.identifier_reference(clause)
    }

    pub(crate) fn identifier_reference(&mut self, clause: bool) -> Result<Box<Relation>, Error> {
        let start = self.at;
        let name = if clause {
            self.bump();
            self.bump();
            let target = self.expression()?;
            self.expect(TokenKind::RightParen)?;
            Name::Computed(target)
        } else {
            Name::Parts(self.multipart_identifier()?)
        };
        Ok(relation(
            self.origin_from(start),
            RelationKind::Table {
                name,
                options: Vec::new(),
                time_travel: None,
                streaming: false,
            },
        ))
    }

    fn time_travel(&mut self, mut table: Box<Relation>) -> Result<Box<Relation>, Error> {
        let start = self.at;
        self.eat_keyword(Keyword::For);
        let by_version = self.is(Keyword::Version) || self.is(Keyword::SystemVersion);
        self.bump();
        self.expect_keyword(Keyword::As)?;
        self.expect_keyword(Keyword::Of)?;
        let travel = if by_version {
            let version = if self.kind() == TokenKind::Integer {
                let token = self.bump();
                self.text_of(token).to_string()
            } else {
                self.string_literal()?
            };
            TimeTravel::Version { version }
        } else {
            let (watch, seen) = (self.column_watch, self.columns_seen);
            self.column_watch = self.query_depth;
            self.columns_seen = 0;
            let at = self.value_expression(0);
            let columns = self.columns_seen > 0;
            self.column_watch = watch;
            self.columns_seen = seen;
            let at = at?;
            if columns {
                let error = refuse::time_travel_columns(self, start);
                self.defer(error);
            }
            TimeTravel::Timestamp { at: *at }
        };
        if let RelationKind::Table { time_travel, .. } = &mut table.kind {
            *time_travel = Some(travel);
        }
        Ok(table)
    }

    pub(crate) fn relation_options(
        &mut self,
        mut table: Box<Relation>,
    ) -> Result<Box<Relation>, Error> {
        self.expect_keyword(Keyword::With)?;
        let properties = self.property_list()?;
        if let RelationKind::Table { options, .. } = &mut table.kind {
            *options = properties;
        }
        Ok(table)
    }

    pub(crate) fn string_key(&mut self) -> Result<String, Error> {
        let mut after = 0;
        while self.is_string_at(after) {
            after += 1;
        }
        if self.kind_at(after) == TokenKind::Equal {
            self.unescaped_string()
        } else {
            self.single_string()
        }
    }

    pub(crate) fn property_list(&mut self) -> Result<Vec<Property>, Error> {
        let list_start = self.at;
        self.expect(TokenKind::LeftParen)?;
        let mut properties: Vec<Property> = Vec::new();
        loop {
            let key = if self.is_string_at(0) {
                self.string_key()?
            } else {
                let mut parts = vec![self.single_name()?];
                while self.eat(TokenKind::Dot) {
                    parts.push(self.single_name()?);
                }
                parts.join(".")
            };
            self.eat(TokenKind::Equal);
            let value_start = self.at;
            let value = if self.is_string_at(0) {
                Some(self.unescaped_string()?)
            } else if matches!(self.kind(), TokenKind::Integer | TokenKind::Decimal) {
                let token = self.bump();
                Some(self.text_of(token).to_string())
            } else if self.is(Keyword::True) || self.is(Keyword::False) {
                let token = self.bump();
                Some(self.text_of(token).to_lowercase())
            } else {
                None
            };
            properties.push(Property {
                key,
                value: value.map(|text| {
                    Expr::new(
                        self.origin_from(value_start),
                        ExprKind::Literal {
                            value: Scalar::String(text, repark_types::Collation::utf8_binary()),
                        },
                    )
                }),
            });
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.expect(TokenKind::RightParen)?;
        let duplicate = properties.iter().enumerate().find(|(index, property)| {
            properties[..*index]
                .iter()
                .any(|seen| seen.key == property.key)
        });
        if let Some((_, property)) = duplicate {
            let error = self.built_error(
                list_start,
                Condition::DuplicateKey,
                &[(
                    "keyColumn",
                    format!("`{}`", property.key.replace('`', "``")),
                )],
            );
            self.defer(error);
        }
        Ok(properties)
    }

    fn table_alias(
        &mut self,
        start: usize,
        input: Box<Relation>,
        query: bool,
    ) -> Result<Box<Relation>, Error> {
        let _ = query;
        let words = match self.alias_words() {
            Err(error) if error.condition() == Condition::IdentifierTooManyNameParts => {
                if self.kind() == TokenKind::LeftParen {
                    self.identifier_list()?;
                }
                return Err(error.with_context(self.fragment(self.span_from(start))));
            }
            other => other?,
        };
        let Some((name, columns)) = words else {
            return Ok(input);
        };
        Ok(relation(
            self.origin_from(start),
            RelationKind::Alias {
                input: boxed(input),
                name,
                columns,
                qualifier: Vec::new(),
            },
        ))
    }

    fn alias_words(&mut self) -> Result<Option<(String, Vec<String>)>, Error> {
        let name = if self.as_is_name(true) || self.as_names_columns() {
            self.identifier()?
        } else if self.is(Keyword::As) {
            self.bump();
            if !self.is_strict_word_at(0) {
                return Err(self.syntax_error());
            }
            self.identifier()?
        } else if self.alias_word_follows(true) {
            self.identifier()?
        } else {
            return Ok(None);
        };
        let columns = if self.kind() == TokenKind::LeftParen {
            self.identifier_list()?
        } else {
            Vec::new()
        };
        Ok(Some((name, columns)))
    }

    fn optional_sample(&mut self, input: Box<Relation>) -> Result<Box<Relation>, Error> {
        self.sample(input)
    }

    pub(crate) fn sample(&mut self, input: Box<Relation>) -> Result<Box<Relation>, Error> {
        match self.sample_spec()? {
            Some(spec) => Ok(self.build_sample(input, spec)),
            None => Ok(input),
        }
    }

    fn sample_spec(&mut self) -> Result<Option<SampleSpec>, Error> {
        if !(self.is(Keyword::Tablesample) && self.kind_at(1) == TokenKind::LeftParen) {
            return Ok(None);
        }
        let start = self.at;
        self.bump();
        self.expect(TokenKind::LeftParen)?;
        let method = if self.kind() == TokenKind::RightParen {
            Method::Empty
        } else if self.percent_follows() {
            let negative = self.eat(TokenKind::Minus);
            let token = self.bump();
            let text = self.text_of(token);
            let value: f64 = text.parse().unwrap_or(0.0);
            self.bump();
            Method::Percent(if negative { -value } else { value })
        } else if self.is(Keyword::Bucket) {
            self.bump();
            let numerator = self.integer_value()?;
            self.expect_keyword(Keyword::Out)?;
            self.expect_keyword(Keyword::Of)?;
            let denominator = self.integer_value()?;
            if self.eat_keyword(Keyword::On) {
                if self.function_name_end().is_some() {
                    self.qualified_name()?;
                    self.expect(TokenKind::LeftParen)?;
                    self.expect(TokenKind::RightParen)?;
                    Method::BucketOn("BUCKET x OUT OF y ON function")
                } else {
                    self.identifier()?;
                    Method::BucketOn("BUCKET x OUT OF y ON colname")
                }
            } else {
                let parsed = |text: &str| text.parse::<f64>().unwrap_or(0.0);
                Method::Bucket(parsed(&numerator) / parsed(&denominator))
            }
        } else {
            let expression_start = self.at;
            let value = self.expression()?;
            if self.eat_keyword(Keyword::Rows) {
                Method::Rows(*value)
            } else {
                let text: String = (expression_start..self.at)
                    .map(|index| self.text_of(self.token_at(index)))
                    .collect();
                Method::Bytes(text)
            }
        };
        self.require(TokenKind::RightParen)?;
        let seed = if self.is(Keyword::Repeatable) {
            self.bump();
            self.expect(TokenKind::LeftParen)?;
            let text = self.integer_value()?;
            self.expect(TokenKind::RightParen)?;
            Some(text.parse::<i64>().unwrap_or(0))
        } else {
            None
        };
        Ok(Some(SampleSpec {
            start,
            after: self.at,
            method,
            seed,
        }))
    }

    fn build_sample(&mut self, input: Box<Relation>, spec: SampleSpec) -> Box<Relation> {
        let SampleSpec {
            start,
            after,
            method,
            seed,
        } = spec;
        let origin = self.origin_range(start, after);
        let fraction = match method {
            Method::Empty => {
                let error = refuse::empty_sample(self, start);
                self.defer(error);
                return input;
            }
            Method::Rows(count) => {
                return relation(
                    origin,
                    RelationKind::Limit {
                        input: boxed(input),
                        count: Some(count),
                    },
                );
            }
            Method::Bytes(text) => {
                let error = refuse::sample_bytes(self, start, &text);
                self.defer(error);
                return input;
            }
            Method::BucketOn(feature) => {
                let error = refuse::sample_unsupported(self, start, feature);
                self.defer(error);
                return input;
            }
            Method::Percent(value) => value / 100.0,
            Method::Bucket(fraction) => fraction,
        };
        let epsilon = 1e-6;
        if !(fraction >= 0.0 - epsilon && fraction <= 1.0 + epsilon) {
            let error = refuse::sample_fraction(self, start, fraction);
            self.defer(error);
        }
        relation(
            origin,
            RelationKind::Sample {
                input: boxed(input),
                lower: 0.0,
                upper: fraction,
                with_replacement: false,
                seed,
                deterministic_order: false,
            },
        )
    }

    fn percent_follows(&self) -> bool {
        let ahead = usize::from(self.kind() == TokenKind::Minus);
        matches!(self.kind_at(ahead), TokenKind::Integer | TokenKind::Decimal)
            && self.is_at(ahead + 1, Keyword::Percent)
    }

    fn qualified_name(&mut self) -> Result<Vec<String>, Error> {
        let mut name = self.identifier_parts()?;
        while self.eat(TokenKind::Dot) {
            name.extend(self.identifier_parts()?);
        }
        Ok(name)
    }

    pub(crate) fn inline_table(&mut self) -> Result<Box<Relation>, Error> {
        let start = self.at;
        self.expect_keyword(Keyword::Values)?;
        let mut rows = Vec::new();
        loop {
            let row = *self.expression()?;
            rows.push(match row {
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
            });
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        let values_end = self.at;
        let table = relation(
            self.origin_range(start, values_end),
            RelationKind::Values {
                rows,
                columns: Vec::new(),
            },
        );
        let aliased = self.table_alias(start, table, false)?;
        if let RelationKind::Alias { input, .. } = &aliased.kind
            && let RelationKind::Values { .. } = input.kind
        {
            let origin = aliased.origin.clone();
            let mut aliased = aliased;
            if let RelationKind::Alias { input, .. } = &mut aliased.kind {
                input.origin = origin;
            }
            return Ok(aliased);
        }
        Ok(aliased)
    }
}
