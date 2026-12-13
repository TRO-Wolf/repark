use repark_error::{Condition, Error};
use repark_plan_spec::{
    Assignment, Expr, ExprKind, InsertMode, InsertTarget, Name, Origin, Parameter, PartitionValue,
    Relation, RelationKind, Statement, StatementKind,
};

use crate::keyword::Keyword;
use crate::parse::query::{QUERY_WEIGHT, boxed, relation};
use crate::parse::{Parser, refuse};
use crate::token::TokenKind;

mod merge;

pub(crate) const CHANGE_WEIGHT: usize = QUERY_WEIGHT;

struct InsertHead {
    start: usize,
    after: usize,
    target: InsertTarget,
    columns: Vec<String>,
    by_name: bool,
    partition: Vec<PartitionValue>,
    if_not_exists: bool,
    mode: InsertMode,
    errors: Vec<Error>,
}

pub(crate) struct Checkpoint {
    at: usize,
    positional: u32,
    clock_reads: i64,
    deferred: Option<Error>,
    pipes: usize,
}

pub(crate) fn column(origin: Origin, parts: Vec<String>) -> Expr {
    Expr::new(
        origin,
        ExprKind::Column {
            name: Name::Parts(parts),
            plan_id: None,
            metadata: false,
        },
    )
}

pub(crate) fn aliased(
    origin: &Origin,
    input: Box<Relation>,
    alias: Option<String>,
) -> Box<Relation> {
    match alias {
        Some(name) => relation(
            origin.clone(),
            RelationKind::Alias {
                input: boxed(input),
                name,
                columns: Vec::new(),
                qualifier: Vec::new(),
            },
        ),
        None => input,
    }
}

fn scheme_of(path: &str) -> Option<&str> {
    let (scheme, _) = path.split_once(':')?;
    let mut characters = scheme.chars();
    let leading = characters.next()?.is_ascii_alphabetic();
    let rest = characters.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    (leading && rest).then_some(scheme)
}

impl Parser<'_> {
    pub(crate) fn checkpoint(&self) -> Checkpoint {
        Checkpoint {
            at: self.at,
            positional: self.positional,
            clock_reads: self.clock_reads,
            deferred: self.deferred.clone(),
            pipes: self.pipes,
        }
    }

    pub(crate) fn restore(&mut self, saved: Checkpoint) {
        self.at = saved.at;
        self.positional = saved.positional;
        self.clock_reads = saved.clock_reads;
        self.deferred = saved.deferred;
        self.pipes = saved.pipes;
    }

    pub(crate) fn change_statement(&mut self) -> Result<Option<Statement>, Error> {
        if !(self.is(Keyword::With) || self.is(Keyword::From) || self.change_word()) {
            return Ok(None);
        }
        self.query_depth += 1;
        let result = if self.enter(CHANGE_WEIGHT) {
            self.change_with()
        } else {
            Err(refuse::too_deep())
        };
        self.leave(CHANGE_WEIGHT);
        self.query_depth -= 1;
        result
    }

    fn change_word(&self) -> bool {
        self.is(Keyword::Insert)
            || self.is(Keyword::Delete)
            || self.is(Keyword::Update)
            || self.is(Keyword::Merge)
    }

    fn change_with(&mut self) -> Result<Option<Statement>, Error> {
        let start = self.at;
        if !self.is(Keyword::With) {
            return self.change_body();
        }
        let saved = self.checkpoint();
        let (ctes, recursive) = self.ctes()?;
        let Some(inner) = self.change_body()? else {
            self.restore(saved);
            return Ok(None);
        };
        Ok(Some(Statement::new(
            self.origin_from(start),
            StatementKind::With {
                ctes,
                recursive,
                statement: Box::new(inner),
            },
        )))
    }

    fn change_body(&mut self) -> Result<Option<Statement>, Error> {
        if self.is(Keyword::Insert) {
            let head = self.insert_into(false)?;
            let source = self.query(false)?;
            return Ok(Some(self.insert_statement(head, source)));
        }
        if self.is(Keyword::Delete) {
            return self.delete().map(Some);
        }
        if self.is(Keyword::Update) {
            return self.update().map(Some);
        }
        if self.is(Keyword::Merge) {
            return self.merge().map(Some);
        }
        if !self.is(Keyword::From) {
            return Ok(None);
        }
        let saved = self.checkpoint();
        let start = self.at;
        let from = self.parse_from_clause()?;
        if !self.is(Keyword::Insert) {
            self.restore(saved);
            return Ok(None);
        }
        self.multi_insert(start, &from).map(Some)
    }

    fn multi_insert(&mut self, start: usize, from: &Relation) -> Result<Statement, Error> {
        let mut inserts = Vec::new();
        while self.is(Keyword::Insert) {
            let head = self.insert_into(true)?;
            let body = self.select_body(from)?;
            inserts.push(self.insert_statement(head, body));
        }
        if inserts.len() == 1
            && let Some(insert) = inserts.pop()
        {
            return Ok(insert);
        }
        Ok(Statement::new(
            self.origin_from(start),
            StatementKind::MultiInsert { inserts },
        ))
    }

    fn insert_statement(&mut self, head: InsertHead, source: Box<Relation>) -> Statement {
        for error in head.errors {
            self.defer(error);
        }
        let mut mode = head.mode;
        let origin = self.origin_range(head.start, head.after);
        if let InsertMode::ReplaceWhere { condition } = &mut mode {
            self.adopt(&origin, condition);
        }
        Statement::new(
            origin,
            StatementKind::Insert {
                target: head.target,
                columns: head.columns,
                by_name: head.by_name,
                partition: head.partition,
                if_not_exists: head.if_not_exists,
                mode,
                source,
            },
        )
    }

    fn insert_into(&mut self, multi: bool) -> Result<InsertHead, Error> {
        let start = self.at;
        self.expect_keyword(Keyword::Insert)?;
        let overwrite = self.eat_keyword(Keyword::Overwrite);
        if !overwrite {
            self.expect_keyword(Keyword::Into)?;
        }
        if overwrite && (self.is(Keyword::Local) || self.is(Keyword::Directory)) {
            return self.insert_directory(start);
        }
        self.eat_keyword(Keyword::Table);
        let mut table = if overwrite {
            self.fixed_name(Self::change_target)?
        } else {
            self.change_target()?
        };
        if self.is(Keyword::With) && self.kind_at(1) == TokenKind::LeftParen {
            table = self.relation_options(table)?;
        }
        let mut head = InsertHead {
            start,
            after: start,
            target: InsertTarget::Table { table },
            columns: Vec::new(),
            by_name: false,
            partition: Vec::new(),
            if_not_exists: false,
            mode: if overwrite {
                InsertMode::Overwrite
            } else {
                InsertMode::Into
            },
            errors: Vec::new(),
        };
        if !overwrite && self.is(Keyword::Replace) {
            self.bump();
            self.expect_keyword(Keyword::Where)?;
            let condition = self.expression()?;
            head.mode = InsertMode::ReplaceWhere {
                condition: *condition,
            };
            head.after = self.at;
            return Ok(head);
        }
        if self.is(Keyword::Partition) {
            head.partition = self.partition_spec(&mut head.errors)?;
        }
        let exists_follows = self.is(Keyword::If)
            && (self.is_at(1, Keyword::Not) || self.kind_at(1) == TokenKind::Bang);
        if exists_follows && (!overwrite || !head.partition.is_empty()) {
            self.bump();
            let token = self.token();
            if self.bump().kind == TokenKind::Bang && !self.options().bang_as_not {
                head.errors.push(refuse::bang(self, token));
            }
            self.require_keyword(Keyword::Exists)?;
            head.if_not_exists = true;
        }
        if self.is(Keyword::By) && self.is_at(1, Keyword::Name) {
            self.bump();
            self.bump();
            head.by_name = true;
        } else if self.kind() == TokenKind::LeftParen && (multi || !self.starts_query(0)) {
            head.columns = self.identifier_list()?;
        }
        head.after = self.at;
        if head.if_not_exists {
            let dynamic: Vec<String> = head
                .partition
                .iter()
                .filter(|value| value.value.is_none())
                .map(|value| value.column.clone())
                .collect();
            if !overwrite {
                head.errors.push(self.built_error(
                    start,
                    Condition::InvalidStatementOrClause,
                    &[("operation", "INSERT INTO ... IF NOT EXISTS".to_string())],
                ));
            } else if !dynamic.is_empty() {
                head.errors.push(self.built_error(
                    start,
                    Condition::LegacyOperationNotAllowed,
                    &[(
                        "message",
                        format!(
                            "IF NOT EXISTS with dynamic partitions: {}",
                            dynamic.join(", ")
                        ),
                    )],
                ));
            }
        }
        Ok(head)
    }

    fn insert_directory(&mut self, start: usize) -> Result<InsertHead, Error> {
        let local = self.eat_keyword(Keyword::Local);
        self.expect_keyword(Keyword::Directory)?;
        let path = if self.is_string_at(0) {
            Some(self.string_literal()?)
        } else {
            None
        };
        if !self.is(Keyword::Using) {
            if path.is_some() && (self.is(Keyword::Row) || self.is(Keyword::Stored)) {
                return Err(refuse::hive_storage(self, start));
            }
            return Err(self.syntax_error());
        }
        self.bump();
        let format = self.multipart_identifier()?.join(".");
        let options = if self.eat_keyword(Keyword::Options) {
            self.property_list()?
        } else {
            Vec::new()
        };
        let mut errors = Vec::new();
        let option_path = options
            .iter()
            .any(|property| property.key.eq_ignore_ascii_case("path"));
        let written = path.as_ref().is_some_and(|path| !path.is_empty());
        if written == option_path {
            errors.push(self.built_error(start, Condition::LegacyDirectoryPathTwice, &[]));
        } else if local
            && let Some(scheme) = path.as_deref().and_then(scheme_of)
            && scheme != "file"
        {
            errors.push(self.built_error(
                start,
                Condition::LocalMustWithSchemaFile,
                &[("actualSchema", scheme.to_string())],
            ));
        }
        Ok(InsertHead {
            start,
            after: self.at,
            target: InsertTarget::Directory {
                local,
                path,
                format: Some(format),
                options,
            },
            columns: Vec::new(),
            by_name: false,
            partition: Vec::new(),
            if_not_exists: false,
            mode: InsertMode::Overwrite,
            errors,
        })
    }

    pub(crate) fn partition_spec(
        &mut self,
        errors: &mut Vec<Error>,
    ) -> Result<Vec<PartitionValue>, Error> {
        let start = self.at;
        self.expect_keyword(Keyword::Partition)?;
        self.expect(TokenKind::LeftParen)?;
        let mut values = Vec::new();
        let mut first: Option<Result<String, ()>> = None;
        loop {
            let column = self.identifier()?;
            let mut value = None;
            if self.eat(TokenKind::Equal) {
                if self.is(Keyword::Default)
                    && matches!(self.kind_at(1), TokenKind::Comma | TokenKind::RightParen)
                {
                    self.bump();
                    first.get_or_insert(Err(()));
                } else {
                    let Some(constant) = self.constant()? else {
                        return Err(self.syntax_error());
                    };
                    if let ExprKind::Parameter { marker } = &constant.kind {
                        let shown = match marker {
                            Parameter::Positional { .. } => "posparameter()".to_string(),
                            Parameter::Named { name } => format!("namedparameter({name})"),
                        };
                        first.get_or_insert(Ok(shown));
                    }
                    value = Some(*constant);
                }
            }
            values.push(PartitionValue { column, value });
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.close_list(values.len(), TokenKind::RightParen, &[])?;
        if let Some(Ok(shown)) = first {
            errors.push(refuse::bare(
                Condition::LegacyPartitionNotLiteral,
                &[("expr", shown)],
            ));
        } else if first.is_some() {
            errors.push(self.built_error(
                start,
                Condition::RefDefaultValueIsNotAllowedInPartition,
                &[],
            ));
        } else if let Some(duplicate) = self.duplicate_key(&values) {
            errors.push(self.built_error(
                start,
                Condition::DuplicateKey,
                &[("keyColumn", format!("`{}`", duplicate.replace('`', "``")))],
            ));
        }
        Ok(values)
    }

    fn duplicate_key(&self, values: &[PartitionValue]) -> Option<String> {
        let folded = |name: &str| {
            if self.options().case_sensitive {
                name.to_string()
            } else {
                name.to_lowercase()
            }
        };
        let mut seen: Vec<String> = Vec::new();
        let mut found = None;
        for value in values {
            let key = folded(&value.column);
            if seen.contains(&key) && found.is_none() {
                found = Some(key.clone());
            }
            seen.push(key);
        }
        found
    }

    pub(crate) fn change_alias(
        &mut self,
        follow: Keyword,
        operation: &str,
        errors: &mut Vec<Error>,
    ) -> Result<Option<String>, Error> {
        let start = self.at;
        let named = if self.is(Keyword::As) {
            if self.is_strict_word_at(1) && self.alias_fits(2, follow) {
                self.bump();
                true
            } else if self.is_strict_word_at(0) && self.alias_fits(1, follow) {
                true
            } else {
                self.bump();
                if !self.is_strict_word_at(0) {
                    return Err(self.syntax_error());
                }
                true
            }
        } else {
            self.is_strict_word_at(0)
                && (self.alias_fits(1, follow)
                    || matches!(self.kind(), TokenKind::Identifier | TokenKind::BackQuoted))
        };
        if !named {
            return Ok(None);
        }
        let name = self.identifier()?;
        if self.kind() == TokenKind::LeftParen {
            self.identifier_list()?;
            errors.push(self.built_error(
                start,
                Condition::ColumnAliasesNotAllowed,
                &[("op", operation.to_string())],
            ));
        }
        Ok(Some(name))
    }

    fn alias_fits(&self, ahead: usize, follow: Keyword) -> bool {
        if self.kind_at(ahead) == TokenKind::LeftParen {
            let close = self.matching(ahead);
            let listed = close > ahead + 1
                && (ahead + 1..close).all(|at| {
                    if (at - ahead) % 2 == 1 {
                        self.is_word_at(at)
                    } else {
                        self.kind_at(at) == TokenKind::Comma
                    }
                });
            return listed && self.clause_fits(close + 1, follow);
        }
        self.clause_fits(ahead, follow)
    }

    fn clause_fits(&self, ahead: usize, follow: Keyword) -> bool {
        let next = self.kind_at(ahead);
        if follow == Keyword::Where {
            matches!(next, TokenKind::End | TokenKind::Semicolon)
                || (self.is_at(ahead, Keyword::Where) && self.starts_expression(ahead + 1))
        } else if follow == Keyword::Set {
            self.is_at(ahead, Keyword::Set) && self.is_word_at(ahead + 1)
        } else {
            self.is_at(ahead, follow)
        }
    }

    pub(crate) fn change_target(&mut self) -> Result<Box<Relation>, Error> {
        let clause = self.is(Keyword::Identifier)
            && self.kind_at(1) == TokenKind::LeftParen
            && self.kind_at(self.matching(1) + 1) != TokenKind::Dot;
        self.identifier_reference(clause)
    }

    fn delete(&mut self) -> Result<Statement, Error> {
        let start = self.at;
        self.expect_keyword(Keyword::Delete)?;
        self.require_keyword(Keyword::From)?;
        let table = self.fixed_name(Self::change_target)?;
        let mut errors = Vec::new();
        let alias = self.change_alias(Keyword::Where, "DELETE", &mut errors)?;
        for error in errors {
            self.defer(error);
        }
        let mut condition = if self.eat_keyword(Keyword::Where) {
            Some(*self.expression()?)
        } else {
            None
        };
        let origin = self.origin_from(start);
        if let Some(condition) = &mut condition {
            self.adopt(&origin, condition);
        }
        Ok(Statement::new(
            origin.clone(),
            StatementKind::Delete {
                target: aliased(&origin, table, alias),
                condition,
            },
        ))
    }

    fn update(&mut self) -> Result<Statement, Error> {
        let start = self.at;
        self.expect_keyword(Keyword::Update)?;
        let table = self.fixed_name(Self::change_target)?;
        let mut errors = Vec::new();
        let alias = self.change_alias(Keyword::Set, "UPDATE", &mut errors)?;
        for error in errors {
            self.defer(error);
        }
        self.require_keyword(Keyword::Set)?;
        let assignments = self.assignment_list()?;
        let mut condition = if self.eat_keyword(Keyword::Where) {
            Some(*self.expression()?)
        } else {
            None
        };
        let origin = self.origin_from(start);
        if let Some(condition) = &mut condition {
            self.adopt(&origin, condition);
        }
        Ok(Statement::new(
            origin.clone(),
            StatementKind::Update {
                target: aliased(&origin, table, alias),
                assignments,
                condition,
            },
        ))
    }

    pub(crate) fn assignment_list(&mut self) -> Result<Vec<Assignment>, Error> {
        let start = self.at;
        let mut pairs = Vec::new();
        loop {
            let target = self.multipart_identifier()?;
            self.require(TokenKind::Equal)?;
            let value = self.expression()?;
            pairs.push((target, value));
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        let origin = self.origin_from(start);
        Ok(pairs
            .into_iter()
            .map(|(target, mut value)| {
                self.adopt(&origin, &mut value);
                Assignment {
                    origin: origin.clone(),
                    target: column(origin.clone(), target),
                    value: *value,
                }
            })
            .collect())
    }
}

#[cfg(test)]
mod tests;
