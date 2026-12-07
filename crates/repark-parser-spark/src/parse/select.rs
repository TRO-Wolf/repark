use repark_error::Error;
use repark_plan_spec::{
    BinaryOp, CallScope, CastMode, Expr, ExprKind, FilterClause, GroupingKind, Name, NamedWindow,
    NullTreatment, Origin, Relation, RelationKind, SetOp, UnaryOp, WindowSpec, WrittenType,
};
use repark_types::DataType;

use crate::keyword::Keyword;
use crate::parse::Parser;
use crate::parse::expression::node;
use crate::parse::query::{boxed, relation};
use crate::parse::refuse;
use crate::token::TokenKind;

type HintGroup = (usize, usize, Vec<(String, Vec<Expr>)>);

pub(crate) struct Specification {
    hints: Vec<HintGroup>,
    distinct: bool,
    pub(crate) items: Vec<Expr>,
    from: Option<Box<Relation>>,
    laterals: Vec<Lateral>,
    filter: Option<Expr>,
    grouping: Option<(usize, usize, Vec<Expr>)>,
    having: Option<Expr>,
    pub(crate) windows: Option<(usize, usize, Vec<NamedWindow>)>,
}

const WHERE_WEIGHT: usize = 5;

pub(crate) struct Lateral {
    origin: Origin,
    outer: bool,
    name: Vec<String>,
    args: Vec<Expr>,
    alias: String,
    columns: Vec<String>,
}

impl Parser<'_> {
    #[expect(
        clippy::too_many_lines,
        reason = "one branch per keyword that starts a clause"
    )]
    pub(crate) fn clause_follows(&self, ahead: usize) -> bool {
        let TokenKind::Keyword(keyword) = self.kind_at(ahead) else {
            return false;
        };
        let next = self.kind_at(ahead + 1);
        let next_is = |words: &[Keyword]| words.iter().any(|word| self.is_at(ahead + 1, *word));
        if keyword == Keyword::From {
            return !matches!(
                next,
                TokenKind::End | TokenKind::Comma | TokenKind::RightParen | TokenKind::Semicolon
            );
        }
        if [Keyword::Where, Keyword::Having, Keyword::Offset].contains(&keyword) {
            return self.starts_expression(ahead + 1);
        }
        if keyword == Keyword::Limit {
            return next_is(&[Keyword::All]) || self.starts_expression(ahead + 1);
        }
        if [
            Keyword::Group,
            Keyword::Order,
            Keyword::Sort,
            Keyword::Cluster,
            Keyword::Distribute,
        ]
        .contains(&keyword)
        {
            return next_is(&[Keyword::By]);
        }
        if keyword == Keyword::Window {
            return self.is_word_at(ahead + 1) && self.is_at(ahead + 2, Keyword::As);
        }
        if [
            Keyword::Union,
            Keyword::Except,
            Keyword::Minus,
            Keyword::Intersect,
        ]
        .contains(&keyword)
        {
            let operand = ahead + 1 + usize::from(next_is(&[Keyword::All, Keyword::Distinct]));
            return self.starts_query(operand);
        }
        if keyword == Keyword::Lateral {
            return next_is(&[Keyword::View]);
        }
        if [Keyword::Pivot, Keyword::Tablesample].contains(&keyword) {
            return next == TokenKind::LeftParen;
        }
        if keyword == Keyword::Unpivot {
            return next == TokenKind::LeftParen || next_is(&[Keyword::Include, Keyword::Exclude]);
        }
        if [
            Keyword::Inner,
            Keyword::Cross,
            Keyword::Left,
            Keyword::Right,
            Keyword::Full,
            Keyword::Semi,
            Keyword::Anti,
            Keyword::Natural,
        ]
        .contains(&keyword)
        {
            return next_is(&[
                Keyword::Join,
                Keyword::Outer,
                Keyword::Semi,
                Keyword::Anti,
                Keyword::Inner,
                Keyword::Cross,
                Keyword::Left,
                Keyword::Right,
                Keyword::Full,
            ]);
        }
        if [
            Keyword::Join,
            Keyword::On,
            Keyword::Using,
            Keyword::Watermark,
        ]
        .contains(&keyword)
        {
            return true;
        }
        if keyword == Keyword::For
            && (next == TokenKind::LeftParen
                || (self.is_word_at(ahead + 1) && self.is_at(ahead + 2, Keyword::In)))
        {
            return true;
        }
        if [
            Keyword::For,
            Keyword::Version,
            Keyword::SystemVersion,
            Keyword::Timestamp,
            Keyword::SystemTime,
        ]
        .contains(&keyword)
        {
            return self.temporal_follows(ahead);
        }
        if keyword == Keyword::With {
            return next == TokenKind::LeftParen || next_is(&[Keyword::Rollup, Keyword::Cube]);
        }
        if keyword == Keyword::Grouping {
            return next_is(&[Keyword::Sets]);
        }
        if keyword == Keyword::Insert {
            return next_is(&[Keyword::Into, Keyword::Overwrite]);
        }
        if keyword == Keyword::Select {
            return next == TokenKind::Asterisk
                || next == TokenKind::HintStart
                || self.starts_expression(ahead + 1);
        }
        false
    }

    pub(crate) fn follower(&self, ahead: usize) -> bool {
        matches!(
            self.kind_at(ahead),
            TokenKind::End | TokenKind::Semicolon | TokenKind::Comma | TokenKind::RightParen
        ) || (!self.is_at(ahead, Keyword::Select) && self.clause_follows(ahead))
    }

    pub(crate) fn alias_word_follows(&self, strict: bool) -> bool {
        let word = if strict {
            self.is_strict_word_at(0)
        } else {
            self.is_word_at(0)
        };
        word && (self.query_depth == 0 || !self.clause_follows(0) || self.follower(1))
    }

    pub(crate) fn temporal_follows(&self, ahead: usize) -> bool {
        let at = if self.is_at(ahead, Keyword::For) {
            ahead + 1
        } else {
            ahead
        };
        [
            Keyword::Version,
            Keyword::SystemVersion,
            Keyword::Timestamp,
            Keyword::SystemTime,
        ]
        .iter()
        .any(|keyword| self.is_at(at, *keyword))
            && self.is_at(at + 1, Keyword::As)
            && self.is_at(at + 2, Keyword::Of)
    }

    pub(crate) fn alias_follows(&self) -> bool {
        self.alias_word_follows(false)
    }

    pub(crate) fn window_clause_follows(&self) -> bool {
        self.is(Keyword::Window)
            && ((self.is_word_at(1) && self.is_at(2, Keyword::As))
                || (self.is_identifier_literal_at(1) && self.is_at(5, Keyword::As)))
    }

    pub(crate) fn named_expression_seq(&mut self) -> Result<Vec<Expr>, Error> {
        let mut items = vec![*self.named_expression()?];
        while self.eat(TokenKind::Comma) {
            items.push(*self.named_expression()?);
        }
        Ok(items)
    }

    fn hint(&mut self) -> Result<HintGroup, Error> {
        let start = self.at;
        self.expect(TokenKind::HintStart)?;
        let mut statements = Vec::new();
        loop {
            let name = self.word()?;
            let mut parameters = Vec::new();
            if self.eat(TokenKind::LeftParen) {
                parameters.push(*self.primary()?);
                while self.eat(TokenKind::Comma) {
                    parameters.push(*self.primary()?);
                }
                self.expect(TokenKind::RightParen)?;
            }
            statements.push((name, parameters));
            self.eat(TokenKind::Comma);
            if self.kind() == TokenKind::HintEnd {
                break;
            }
        }
        self.expect(TokenKind::HintEnd)?;
        Ok((start, self.at, statements))
    }

    pub(crate) fn select_clause(&mut self, spec: &mut Specification) -> Result<(), Error> {
        self.expect_keyword(Keyword::Select)?;
        while self.kind() == TokenKind::HintStart {
            let hint = self.hint()?;
            spec.hints.push(hint);
        }
        if (self.is(Keyword::Distinct) || self.is(Keyword::All))
            && (self.starts_expression(1) || self.kind_at(1) == TokenKind::Asterisk)
        {
            spec.distinct = self.bump().kind == TokenKind::Keyword(Keyword::Distinct);
        }
        spec.items = self.named_expression_seq()?;
        Ok(())
    }

    fn specification_tail(&mut self, spec: &mut Specification) -> Result<(), Error> {
        while self.is(Keyword::Lateral) && self.is_at(1, Keyword::View) {
            let lateral = self.lateral_view()?;
            spec.laterals.push(lateral);
        }
        if self.eat_keyword(Keyword::Where) {
            let filter = if self.enter(WHERE_WEIGHT) {
                self.expression()
            } else {
                Err(refuse::too_deep())
            };
            self.leave(WHERE_WEIGHT);
            spec.filter = Some(*filter?);
        }
        if self.is(Keyword::Group) && self.is_at(1, Keyword::By) {
            let start = self.at;
            let grouping = self.aggregation_clause()?;
            spec.grouping = Some((start, self.at, grouping));
        }
        if self.eat_keyword(Keyword::Having) {
            spec.having = Some(*self.expression()?);
        }
        if self.window_clause_follows() {
            let start = self.at;
            let windows = self.window_clause()?;
            spec.windows = Some((start, self.at, windows));
        }
        Ok(())
    }

    pub(crate) fn empty_specification() -> Specification {
        Specification {
            hints: Vec::new(),
            distinct: false,
            items: Vec::new(),
            from: None,
            laterals: Vec::new(),
            filter: None,
            grouping: None,
            having: None,
            windows: None,
        }
    }

    pub(crate) fn query_specification(&mut self) -> Result<Box<Relation>, Error> {
        let start = self.at;
        let mut spec = Box::new(Self::empty_specification());
        self.select_clause(&mut spec)?;
        if self.is(Keyword::From) {
            spec.from = Some(self.parse_from_clause()?);
        }
        self.specification_tail(&mut spec)?;
        let origin = self.origin_from(start);
        let from = spec
            .from
            .take()
            .unwrap_or_else(|| relation(origin.clone(), RelationKind::OneRow {}));
        Ok(self.assemble(origin, *spec, from))
    }

    pub(crate) fn select_body(&mut self, from: &Relation) -> Result<Box<Relation>, Error> {
        if (self.is(Keyword::Map) || self.is(Keyword::Reduce)) && self.transform_follows(0) {
            return Err(refuse::transform(self, self.at));
        }
        if self.is(Keyword::Select)
            && self.is_at(1, Keyword::Transform)
            && self.transform_follows(2)
        {
            return Err(refuse::transform(self, self.at));
        }
        let body_start = self.at;
        let mut spec = Box::new(Self::empty_specification());
        self.select_clause(&mut spec)?;
        self.specification_tail(&mut spec)?;
        let part = self.organization_part()?;
        let built = self.assemble(self.origin_from(body_start), *spec, Box::new(from.clone()));
        Ok(self.organize(built, part))
    }

    pub(crate) fn parse_from_statement(&mut self, top: bool) -> Result<Box<Relation>, Error> {
        let start = self.at;
        let from = self.parse_from_clause()?;
        if top && self.is(Keyword::Insert) {
            return Err(refuse::statement_hook(self, start));
        }
        let mut selects: Vec<Box<Relation>> = Vec::new();
        while self.is(Keyword::Select) {
            selects.push(self.select_body(&from)?);
        }
        if (self.is(Keyword::Map) || self.is(Keyword::Reduce)) && self.transform_follows(0) {
            return Err(refuse::transform(self, self.at));
        }
        let origin = self.origin_from(start);
        let mut iter = selects.into_iter();
        let Some(first) = iter.next() else {
            return Ok(from);
        };
        let mut left = first;
        for right in iter {
            left = relation(
                origin.clone(),
                RelationKind::SetOperation {
                    left: boxed(left),
                    right: boxed(right),
                    op: SetOp::Union,
                    all: true,
                    by_name: false,
                    allow_missing: false,
                },
            );
        }
        Ok(left)
    }

    fn grouped(
        &self,
        origin: &Origin,
        base: Box<Relation>,
        items: Vec<Expr>,
        grouping: Option<(usize, usize, Vec<Expr>)>,
        having: Option<Expr>,
    ) -> Box<Relation> {
        match (grouping, having) {
            (None, Some(condition)) if self.options().having_as_where => {
                let project = relation(
                    origin.clone(),
                    RelationKind::Project {
                        input: boxed(base),
                        items,
                    },
                );
                let condition = if is_predicate(&condition) {
                    condition
                } else {
                    Expr::new(
                        origin.clone(),
                        ExprKind::Cast {
                            value: Box::new(condition),
                            to: WrittenType::Spark(DataType::Boolean),
                            mode: CastMode::Default,
                        },
                    )
                };
                self.filter(origin.clone(), project, condition, FilterClause::Where)
            }
            (None, Some(condition)) => {
                let aggregate = relation(
                    origin.clone(),
                    RelationKind::Aggregate {
                        input: boxed(base),
                        grouping: Vec::new(),
                        items,
                    },
                );
                self.filter(origin.clone(), aggregate, condition, FilterClause::Having)
            }
            (Some((first, after, mut grouping)), having) => {
                let aggregate_origin = self.origin_range(first, after);
                for item in &mut grouping {
                    self.adopt(&aggregate_origin, item);
                }
                let aggregate = relation(
                    aggregate_origin,
                    RelationKind::Aggregate {
                        input: boxed(base),
                        grouping,
                        items,
                    },
                );
                match having {
                    Some(condition) => {
                        self.filter(origin.clone(), aggregate, condition, FilterClause::Having)
                    }
                    None => aggregate,
                }
            }
            (None, None) => relation(
                origin.clone(),
                RelationKind::Project {
                    input: boxed(base),
                    items,
                },
            ),
        }
    }

    pub(crate) fn assemble(
        &self,
        origin: Origin,
        spec: Specification,
        from: Box<Relation>,
    ) -> Box<Relation> {
        let Specification {
            hints,
            distinct,
            items,
            laterals,
            filter,
            grouping,
            having,
            windows,
            ..
        } = spec;
        let mut base = from;
        for lateral in laterals {
            base = generate(base, lateral);
        }
        if let Some(condition) = filter {
            base = self.filter(origin.clone(), base, condition, FilterClause::Where);
        }
        let mut built = self.grouped(&origin, base, items, grouping, having);
        if distinct {
            built = relation(
                origin,
                RelationKind::Distinct {
                    input: boxed(built),
                    columns: None,
                    within_watermark: false,
                },
            );
        }
        if let Some((first, after, windows)) = windows {
            built = relation(
                self.origin_range(first, after),
                RelationKind::WindowDefinitions {
                    input: boxed(built),
                    windows,
                },
            );
        }
        for (first, after, statements) in hints.into_iter().rev() {
            let hint_origin = self.origin_range(first, after);
            for (name, parameters) in statements.into_iter().rev() {
                built = relation(
                    hint_origin.clone(),
                    RelationKind::Hint {
                        input: boxed(built),
                        name,
                        parameters,
                    },
                );
            }
        }
        built
    }

    pub(crate) fn lateral_view(&mut self) -> Result<Lateral, Error> {
        let start = self.at;
        self.bump();
        self.bump();
        let outer = self.eat_keyword(Keyword::Outer);
        let mut name = self.identifier_parts()?;
        while self.eat(TokenKind::Dot) {
            name.extend(self.identifier_parts()?);
        }
        self.expect(TokenKind::LeftParen)?;
        let mut args = Vec::new();
        if self.kind() != TokenKind::RightParen {
            args = self.expression_list()?;
        }
        self.expect(TokenKind::RightParen)?;
        let alias = self.identifier()?.to_lowercase();
        let mut columns = Vec::new();
        let explicit = self.eat_keyword(Keyword::As);
        if explicit || self.alias_follows() {
            columns.push(self.identifier()?);
            while self.kind() == TokenKind::Comma && self.is_word_at(1) {
                self.bump();
                columns.push(self.identifier()?);
            }
        }
        Ok(Lateral {
            origin: self.origin_from(start),
            outer,
            name,
            args,
            alias,
            columns,
        })
    }

    fn aggregation_clause(&mut self) -> Result<Vec<Expr>, Error> {
        self.grouping_clause(false)
    }

    pub(crate) fn aggregation_clause_named(&mut self) -> Result<Vec<Expr>, Error> {
        self.grouping_clause(true)
    }

    fn grouping_clause(&mut self, named: bool) -> Result<Vec<Expr>, Error> {
        let start = self.at;
        self.bump();
        self.bump();
        let mut items = Vec::new();
        let mut analytics = false;
        loop {
            if let Some(kind) = self.analytics_follows() {
                analytics = true;
                items.push(self.grouping_analytics(start, kind)?);
            } else {
                let item_start = self.at;
                let value = self.expression()?;
                if self.is(Keyword::As) || self.alias_follows() {
                    let item = self.alias_suffix(item_start, value)?;
                    if !analytics
                        && !named
                        && let ExprKind::Alias { names, .. } = &item.kind
                    {
                        let shown = match names.as_slice() {
                            [single] => single.clone(),
                            many => format!("({})", many.join(",")),
                        };
                        self.defer(refuse::grouping_alias(&shown));
                    }
                    items.push(*item);
                } else {
                    items.push(*value);
                }
            }
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        let origin = |parser: &Self| parser.origin_from(start);
        let clause_origin = self.origin_from(start);
        for item in &mut items {
            if let ExprKind::GroupingSet { .. } = item.kind {
                item.origin = clause_origin.clone();
            }
        }
        if !analytics
            && self.is(Keyword::With)
            && (self.is_at(1, Keyword::Rollup) || self.is_at(1, Keyword::Cube))
        {
            self.bump();
            let kind = if self.bump().kind == TokenKind::Keyword(Keyword::Cube) {
                GroupingKind::Cube
            } else {
                GroupingKind::Rollup
            };
            let sets = items.into_iter().map(|item| vec![item]).collect();
            return Ok(vec![*node(
                origin(self),
                ExprKind::GroupingSet {
                    kind,
                    sets,
                    given: Vec::new(),
                },
            )]);
        }
        if !analytics && self.is(Keyword::Grouping) && self.is_at(1, Keyword::Sets) {
            self.bump();
            self.bump();
            self.expect(TokenKind::LeftParen)?;
            let mut sets = vec![self.grouping_set()?];
            while self.eat(TokenKind::Comma) {
                sets.push(self.grouping_set()?);
            }
            self.expect(TokenKind::RightParen)?;
            return Ok(vec![*node(
                origin(self),
                ExprKind::GroupingSet {
                    kind: GroupingKind::Sets,
                    sets,
                    given: items,
                },
            )]);
        }
        Ok(items)
    }

    fn analytics_follows(&self) -> Option<GroupingKind> {
        if (self.is(Keyword::Rollup) || self.is(Keyword::Cube))
            && self.kind_at(1) == TokenKind::LeftParen
        {
            return Some(if self.is(Keyword::Cube) {
                GroupingKind::Cube
            } else {
                GroupingKind::Rollup
            });
        }
        if self.is(Keyword::Grouping)
            && self.is_at(1, Keyword::Sets)
            && self.kind_at(2) == TokenKind::LeftParen
        {
            return Some(GroupingKind::Sets);
        }
        None
    }

    fn grouping_analytics(&mut self, clause: usize, kind: GroupingKind) -> Result<Expr, Error> {
        let start = self.at;
        self.bump();
        if kind == GroupingKind::Sets {
            self.bump();
        }
        self.expect(TokenKind::LeftParen)?;
        let mut sets = Vec::new();
        loop {
            if kind == GroupingKind::Sets
                && let Some(inner) = self.analytics_follows()
            {
                let nested = self.grouping_analytics(clause, inner)?;
                if let ExprKind::GroupingSet {
                    kind,
                    sets: inner_sets,
                    ..
                } = nested.kind
                {
                    sets.extend(selected(&kind, inner_sets));
                }
            } else {
                sets.push(self.grouping_set()?);
            }
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.expect(TokenKind::RightParen)?;
        if kind != GroupingKind::Sets && sets.iter().any(Vec::is_empty) {
            let name = if kind == GroupingKind::Cube {
                "CUBE"
            } else {
                "ROLLUP"
            };
            let error = refuse::empty_grouping_set(self, start, name);
            self.defer(error);
        }
        Ok(*node(
            self.origin_from(clause),
            ExprKind::GroupingSet {
                kind,
                sets,
                given: Vec::new(),
            },
        ))
    }

    fn grouping_set(&mut self) -> Result<Vec<Expr>, Error> {
        if self.kind() == TokenKind::LeftParen {
            let saved = self.at;
            let reads = self.clock_reads;
            self.bump();
            if self.eat(TokenKind::RightParen) {
                return Ok(Vec::new());
            }
            let mut set = vec![*self.expression()?];
            while self.eat(TokenKind::Comma) {
                set.push(*self.expression()?);
            }
            if self.eat(TokenKind::RightParen)
                && matches!(self.kind(), TokenKind::Comma | TokenKind::RightParen)
            {
                return Ok(set);
            }
            self.at = saved;
            self.clock_reads = reads;
        }
        Ok(vec![*self.expression()?])
    }

    pub(crate) fn window_clause(&mut self) -> Result<Vec<NamedWindow>, Error> {
        let start = self.at;
        self.expect_keyword(Keyword::Window)?;
        let mut written: Vec<NamedWindow> = Vec::new();
        loop {
            let window_start = self.at;
            let name = self.single_name()?;
            self.expect_keyword(Keyword::As)?;
            let spec = self.window_spec()?;
            written.push(NamedWindow {
                origin: self.origin_from(window_start),
                name,
                spec,
            });
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        for (index, window) in written.iter().enumerate() {
            if written[..index]
                .iter()
                .any(|other| other.name == window.name)
            {
                let error = refuse::repeated_window(self, start, &window.name);
                self.defer(error);
                break;
            }
        }
        let mut resolved = Vec::with_capacity(written.len());
        for window in &written {
            let spec = match &window.spec {
                WindowSpec::Named { name } => {
                    match written.iter().rev().find(|other| &other.name == name) {
                        Some(NamedWindow {
                            spec: spec @ WindowSpec::Inline { .. },
                            ..
                        }) => spec.clone(),
                        Some(_) => {
                            let error = refuse::window_reference(self, start, name, true);
                            self.defer(error);
                            window.spec.clone()
                        }
                        None => {
                            let error = refuse::window_reference(self, start, name, false);
                            self.defer(error);
                            window.spec.clone()
                        }
                    }
                }
                WindowSpec::Inline { .. } => window.spec.clone(),
            };
            resolved.push(NamedWindow {
                origin: window.origin.clone(),
                name: window.name.clone(),
                spec,
            });
        }
        Ok(resolved)
    }
}

fn selected(kind: &GroupingKind, sets: Vec<Vec<Expr>>) -> Vec<Vec<Expr>> {
    match kind {
        GroupingKind::Sets => sets,
        GroupingKind::Rollup => (0..=sets.len())
            .rev()
            .map(|count| sets.iter().take(count).flatten().cloned().collect())
            .collect(),
        GroupingKind::Cube => cube(&sets),
    }
}

fn cube(sets: &[Vec<Expr>]) -> Vec<Vec<Expr>> {
    match sets.split_first() {
        None => vec![Vec::new()],
        Some((first, rest)) => {
            let initial = cube(rest);
            let mut out: Vec<Vec<Expr>> = initial
                .iter()
                .map(|tail| first.iter().chain(tail.iter()).cloned().collect())
                .collect();
            out.extend(initial);
            out
        }
    }
}

pub(crate) fn generate(input: Box<Relation>, lateral: Lateral) -> Box<Relation> {
    let Lateral {
        origin,
        outer,
        name,
        args,
        alias,
        columns,
    } = lateral;
    let generator = node(
        origin.clone(),
        ExprKind::Call {
            name: Name::Parts(name),
            args,
            distinct: false,
            filter: None,
            nulls: NullTreatment::Unspecified,
            within_group: Vec::new(),
            scope: CallScope::Any,
        },
    );
    relation(
        origin,
        RelationKind::Generate {
            input: boxed(input),
            generator: *generator,
            outer,
            alias: Some(alias),
            columns,
        },
    )
}

fn is_predicate(expr: &Expr) -> bool {
    if let ExprKind::Binary { op, .. } = &expr.kind {
        return [
            BinaryOp::Eq,
            BinaryOp::NullSafeEq,
            BinaryOp::Lt,
            BinaryOp::LtEq,
            BinaryOp::Gt,
            BinaryOp::GtEq,
            BinaryOp::And,
            BinaryOp::Or,
        ]
        .contains(op);
    }
    if let ExprKind::Unary { op, .. } = &expr.kind {
        return [UnaryOp::Not, UnaryOp::IsNull, UnaryOp::IsNotNull].contains(op);
    }
    matches!(
        &expr.kind,
        ExprKind::InList { .. }
            | ExprKind::InSubquery { .. }
            | ExprKind::Exists { .. }
            | ExprKind::Like { .. }
            | ExprKind::LikeMulti { .. }
    )
}
