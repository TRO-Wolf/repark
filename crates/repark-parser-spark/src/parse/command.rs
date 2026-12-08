use repark_error::{Condition, Error};
use repark_plan_spec::{
    AnalyzeColumns, DropObject, ExplainMode, Expr, ExprKind, Name, PartitionValue, RefreshTarget,
    Statement, StatementKind, UseKind,
};

use crate::keyword::Keyword;
use crate::parse::query::QUERY_WEIGHT;
use crate::parse::{Parser, refuse};
use crate::token::TokenKind;

mod alter;
mod config;
mod iceberg;
mod routine;
mod show;
mod table;
mod view;

#[cfg(test)]
mod tests;

pub(crate) const COMMAND_WEIGHT: usize = QUERY_WEIGHT;

pub(crate) const EXPLAIN_WEIGHT: usize = 40;

pub(crate) fn statement(start_origin: repark_plan_spec::Origin, kind: StatementKind) -> Statement {
    Statement::new(start_origin, kind)
}

impl Parser<'_> {
    pub(crate) fn command_statement(&mut self) -> Result<Option<Statement>, Error> {
        if !self.command_word() {
            return Ok(None);
        }
        self.query_depth += 1;
        let result = if self.enter(COMMAND_WEIGHT) {
            self.command_body().map(Some)
        } else {
            Err(refuse::too_deep())
        };
        self.leave(COMMAND_WEIGHT);
        self.query_depth -= 1;
        result
    }

    fn command_word(&self) -> bool {
        let TokenKind::Keyword(word) = self.kind() else {
            return self.is_named(0, "MSCK") || self.is_named(0, "BRANCH");
        };
        matches!(
            word,
            Keyword::Create
                | Keyword::Replace
                | Keyword::Alter
                | Keyword::Drop
                | Keyword::Use
                | Keyword::Set
                | Keyword::Reset
                | Keyword::Explain
                | Keyword::Desc
                | Keyword::Describe
                | Keyword::Show
                | Keyword::Cache
                | Keyword::Uncache
                | Keyword::Clear
                | Keyword::Analyze
                | Keyword::Refresh
                | Keyword::Truncate
                | Keyword::Msck
                | Keyword::Repair
                | Keyword::Call
                | Keyword::Comment
                | Keyword::Declare
                | Keyword::Execute
                | Keyword::Load
                | Keyword::Begin
        )
    }

    fn command_body(&mut self) -> Result<Statement, Error> {
        let start = self.at;
        if self.is(Keyword::Create) || self.is(Keyword::Replace) {
            return self.create(start);
        }
        if self.is(Keyword::Alter) {
            return self.alter(start);
        }
        if self.is(Keyword::Drop) {
            return self.drop_statement(start);
        }
        if self.is(Keyword::Use) {
            return self.use_statement(start);
        }
        if self.is(Keyword::Set) {
            return self.set_statement(start);
        }
        if self.is(Keyword::Reset) {
            return self.reset_statement(start);
        }
        if self.is(Keyword::Explain) {
            return self.explain(start);
        }
        if self.is(Keyword::Desc) || self.is(Keyword::Describe) {
            return self.describe(start);
        }
        if self.is(Keyword::Show) {
            return self.show(start);
        }
        self.maintenance(start)
    }

    fn maintenance(&mut self, start: usize) -> Result<Statement, Error> {
        if self.is(Keyword::Cache) {
            return self.cache(start);
        }
        if self.is(Keyword::Uncache) {
            return self.uncache(start);
        }
        if self.is(Keyword::Clear) {
            self.bump();
            self.expect_keyword(Keyword::Cache)?;
            return Ok(statement(
                self.origin_from(start),
                StatementKind::ClearCache {},
            ));
        }
        if self.is(Keyword::Analyze) {
            return self.analyze(start);
        }
        if self.is(Keyword::Refresh) {
            return self.refresh(start);
        }
        if self.is(Keyword::Truncate) {
            return self.truncate(start);
        }
        if self.is(Keyword::Msck) || self.is(Keyword::Repair) {
            return self.repair(start);
        }
        if self.is(Keyword::Call) {
            return self.call_statement(start);
        }
        if self.is(Keyword::Comment) {
            return self.comment_on(start);
        }
        if self.is(Keyword::Declare) {
            return self.declare(start);
        }
        if self.is(Keyword::Execute) {
            return self.execute_immediate(start);
        }
        if self.is(Keyword::Load) || self.is(Keyword::Begin) {
            return Err(refuse::outside(self, start));
        }
        Err(self.syntax_error())
    }

    pub(crate) fn is_named(&self, ahead: usize, name: &str) -> bool {
        matches!(
            self.kind_at(ahead),
            TokenKind::Identifier | TokenKind::Keyword(_)
        ) && self
            .text_of(self.token_at(self.at + ahead))
            .eq_ignore_ascii_case(name)
    }

    pub(crate) fn eat_named(&mut self, name: &str) -> bool {
        if self.is_named(0, name) {
            self.bump();
            true
        } else {
            false
        }
    }

    pub(crate) fn expect_named(&mut self, name: &str) -> Result<(), Error> {
        if self.eat_named(name) {
            Ok(())
        } else {
            Err(self.syntax_error())
        }
    }

    pub(crate) fn name_reference(&mut self) -> Result<Name, Error> {
        if self.is(Keyword::Identifier) && self.kind_at(1) == TokenKind::LeftParen {
            let close = self.matching(1);
            if self.kind_at(close + 1) != TokenKind::Dot {
                self.bump();
                self.bump();
                let target = self.expression()?;
                self.expect(TokenKind::RightParen)?;
                return Ok(Name::Computed(target));
            }
        }
        Ok(Name::Parts(self.multipart_identifier()?))
    }

    pub(crate) fn if_exists(&mut self) -> bool {
        if self.is(Keyword::If) && self.is_at(1, Keyword::Exists) {
            self.bump();
            self.bump();
            return true;
        }
        false
    }

    pub(crate) fn if_not_exists(&mut self) -> Result<bool, Error> {
        if self.is(Keyword::If)
            && matches!(
                self.kind_at(1),
                TokenKind::Keyword(Keyword::Not) | TokenKind::Bang
            )
        {
            self.bump();
            let not = self.bump();
            self.require_keyword(Keyword::Exists)?;
            if not.kind == TokenKind::Bang {
                self.defer(refuse::bang(self, not));
            }
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn is_namespace_word(&self, ahead: usize) -> bool {
        self.is_at(ahead, Keyword::Namespace)
            || self.is_at(ahead, Keyword::Database)
            || self.is_at(ahead, Keyword::Schema)
    }

    pub(crate) fn optional_partition(&mut self) -> Result<Vec<PartitionValue>, Error> {
        if !self.is(Keyword::Partition) {
            return Ok(Vec::new());
        }
        let mut errors = Vec::new();
        let values = self.partition_spec(&mut errors)?;
        if let Some(error) = errors.into_iter().next() {
            self.defer(error);
        }
        Ok(values)
    }

    fn drop_statement(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        if self.is(Keyword::Table) {
            self.bump();
            let if_exists = self.if_exists();
            let name = self.fixed_name(Self::name_reference)?;
            let purge = self.eat_keyword(Keyword::Purge);
            return Ok(self.dropped(start, DropObject::Table { purge }, name, if_exists));
        }
        if self.is(Keyword::View) {
            self.bump();
            let if_exists = self.if_exists();
            let name = self.fixed_name(Self::name_reference)?;
            return Ok(self.dropped(start, DropObject::View, name, if_exists));
        }
        if self.is_namespace_word(0) {
            self.bump();
            let if_exists = self.if_exists();
            let name = self.name_reference()?;
            let cascade = if self.eat_keyword(Keyword::Cascade) {
                true
            } else {
                self.eat_keyword(Keyword::Restrict);
                false
            };
            return Ok(self.dropped(start, DropObject::Namespace { cascade }, name, if_exists));
        }
        if self.is(Keyword::Temporary)
            && (self.is_at(1, Keyword::Variable) || self.is_at(1, Keyword::Var))
        {
            self.bump();
            self.bump();
            let if_exists = self.if_exists();
            let name = self.name_reference()?;
            return Ok(self.dropped(start, DropObject::Variable, name, if_exists));
        }
        let temporary = self.is(Keyword::Temporary) && self.is_at(1, Keyword::Function);
        if temporary || self.is(Keyword::Function) {
            if temporary {
                self.bump();
            }
            self.bump();
            let if_exists = self.if_exists();
            let name = self.name_reference()?;
            if temporary
                && let Name::Parts(parts) = &name
                && parts.len() > 1
            {
                let error = self.built_error(
                    start,
                    Condition::InvalidSqlSyntaxMultiPartName,
                    &[
                        ("statement", "DROP TEMPORARY FUNCTION".to_string()),
                        ("name", crate::parse::name::quoted(parts)),
                    ],
                );
                return Err(error);
            }
            return Ok(self.dropped(start, DropObject::Function { temporary }, name, if_exists));
        }
        if self.is(Keyword::Temporary) {
            return Err(self.syntax_error_at(self.token_at(self.at + 1)));
        }
        Err(self.syntax_error())
    }

    fn dropped(&self, start: usize, object: DropObject, name: Name, if_exists: bool) -> Statement {
        statement(
            self.origin_from(start),
            StatementKind::Drop {
                object,
                name,
                if_exists,
            },
        )
    }

    fn use_statement(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        let kind = if self.is_namespace_word(0)
            && !matches!(
                self.kind_at(1),
                TokenKind::End | TokenKind::Semicolon | TokenKind::Dot
            ) {
            self.bump();
            UseKind::Namespace
        } else {
            UseKind::Any
        };
        let name = self.name_reference()?;
        Ok(statement(
            self.origin_from(start),
            StatementKind::Use { kind, name },
        ))
    }

    pub(crate) fn set_catalog(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        self.bump();
        let name = if self.is(Keyword::Identifier) && self.kind_at(1) == TokenKind::LeftParen {
            self.bump();
            self.bump();
            let target = self.expression()?;
            self.expect(TokenKind::RightParen)?;
            Name::Computed(target)
        } else if self.is_string_at(0) {
            Name::Parts(vec![self.unescaped_string()?])
        } else {
            Name::Parts(self.error_capturing_identifier()?)
        };
        Ok(statement(
            self.origin_from(start),
            StatementKind::Use {
                kind: UseKind::Catalog,
                name,
            },
        ))
    }

    fn explain(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        let mode = if self.eat_keyword(Keyword::Extended) {
            ExplainMode::Extended
        } else if self.eat_keyword(Keyword::Codegen) {
            ExplainMode::Codegen
        } else if self.eat_keyword(Keyword::Cost) {
            ExplainMode::Cost
        } else if self.eat_keyword(Keyword::Formatted) {
            ExplainMode::Formatted
        } else if self.eat_keyword(Keyword::Logical) {
            self.statement_body()?;
            return Err(self.built_error(
                start,
                Condition::InvalidStatementOrClause,
                &[("operation", "EXPLAIN LOGICAL".to_string())],
            ));
        } else {
            ExplainMode::Simple
        };
        let inner = if self.enter(EXPLAIN_WEIGHT) {
            self.statement_body()
        } else {
            Err(refuse::too_deep())
        };
        self.leave(EXPLAIN_WEIGHT);
        let inner = inner?;
        Ok(statement(
            self.origin_from(start),
            StatementKind::Explain {
                mode,
                statement: Box::new(inner),
            },
        ))
    }

    fn cache(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        let lazy = self.eat_keyword(Keyword::Lazy);
        self.expect_keyword(Keyword::Table)?;
        let name = self.name_reference()?;
        let options = if self.eat_keyword(Keyword::Options) {
            self.property_list()?
        } else {
            Vec::new()
        };
        let query = if self.eat_keyword(Keyword::As)
            || self.starts_query(0)
            || self.kind() == TokenKind::LeftParen
        {
            Some(self.query(false)?)
        } else {
            None
        };
        if query.is_some()
            && let Name::Parts(parts) = &name
            && parts.len() > 1
        {
            return Err(self.built_error(
                start,
                Condition::LegacyErrorTemp0037,
                &[("quoted", parts[..parts.len() - 1].join("."))],
            ));
        }
        Ok(statement(
            self.origin_from(start),
            StatementKind::Cache {
                name,
                lazy,
                options,
                query,
            },
        ))
    }

    fn uncache(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        self.expect_keyword(Keyword::Table)?;
        let if_exists = self.if_exists();
        let name = self.name_reference()?;
        Ok(statement(
            self.origin_from(start),
            StatementKind::Uncache { name, if_exists },
        ))
    }

    fn analyze(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        if self.is(Keyword::Tables) {
            return Err(refuse::outside(self, start));
        }
        self.expect_keyword(Keyword::Table)?;
        let name = self.name_reference()?;
        let partition = self.optional_partition()?;
        self.require_keyword(Keyword::Compute)?;
        self.require_keyword(Keyword::Statistics)?;
        let mut no_scan = false;
        let columns = if self.eat_keyword(Keyword::For) {
            if self.eat_keyword(Keyword::All) {
                self.expect_keyword(Keyword::Columns)?;
                AnalyzeColumns::All
            } else {
                self.expect_keyword(Keyword::Columns)?;
                let mut columns = vec![self.multipart_identifier()?];
                while self.eat(TokenKind::Comma) {
                    columns.push(self.multipart_identifier()?);
                }
                AnalyzeColumns::Named { columns }
            }
        } else if self.is_word_at(0)
            && !matches!(self.kind(), TokenKind::End | TokenKind::Semicolon)
        {
            let word_start = self.at;
            let word = self.word()?;
            if !word.eq_ignore_ascii_case("noscan") {
                return Err(self.built_error(
                    word_start,
                    Condition::InvalidSqlSyntaxAnalyzeTableUnexpectedNoscan,
                    &[("ctx", word.to_uppercase())],
                ));
            }
            no_scan = true;
            AnalyzeColumns::Absent
        } else {
            AnalyzeColumns::Absent
        };
        Ok(statement(
            self.origin_from(start),
            StatementKind::Analyze {
                name,
                partition,
                columns,
                no_scan,
            },
        ))
    }

    fn refresh(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        let target = if self.is(Keyword::Table) && !self.ends_at(1) {
            self.bump();
            RefreshTarget::Table {
                name: self.name_reference()?,
            }
        } else if self.is(Keyword::Function) && !self.ends_at(1) {
            self.bump();
            RefreshTarget::Function {
                name: self.name_reference()?,
            }
        } else if self.is_string_at(0) && self.ends_at(1) {
            RefreshTarget::Path {
                path: self.unescaped_string()?,
            }
        } else {
            let first = self.token();
            while !self.ends_at(0) {
                self.bump();
            }
            let from = first.byte_start;
            let rest = self.text.get(from..).unwrap_or_default();
            let path = config::java_trim(rest).to_string();
            if path.is_empty() || path.contains([' ', '\n', '\r', '\t']) {
                let message = if path.is_empty() {
                    "Resource paths cannot be empty in REFRESH statements. Use / to match everything"
                } else {
                    "REFRESH statements cannot contain ' ', '\\n', '\\r', '\\t' inside unquoted resource paths"
                };
                return Err(self.built_error(
                    start,
                    Condition::LegacyExpectedSomething,
                    &[("msg", message.to_string())],
                ));
            }
            RefreshTarget::Path { path }
        };
        Ok(statement(
            self.origin_from(start),
            StatementKind::Refresh { target },
        ))
    }

    pub(crate) fn ends_at(&self, ahead: usize) -> bool {
        let mut at = ahead;
        while self.kind_at(at) == TokenKind::Semicolon {
            at += 1;
        }
        self.kind_at(at) == TokenKind::End
    }

    fn truncate(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        self.require_keyword(Keyword::Table)?;
        let name = self.fixed_name(Self::name_reference)?;
        let partition = self.optional_partition()?;
        Ok(statement(
            self.origin_from(start),
            StatementKind::Truncate { name, partition },
        ))
    }

    fn repair(&mut self, start: usize) -> Result<Statement, Error> {
        if self.is(Keyword::Msck) {
            self.bump();
        }
        self.expect_keyword(Keyword::Repair)?;
        self.expect_keyword(Keyword::Table)?;
        let name = self.name_reference()?;
        let (add, drop) = if self.eat_keyword(Keyword::Add) {
            self.expect_keyword(Keyword::Partitions)?;
            (true, false)
        } else if self.eat_keyword(Keyword::Drop) {
            self.expect_keyword(Keyword::Partitions)?;
            (false, true)
        } else if self.eat_keyword(Keyword::Sync) {
            self.expect_keyword(Keyword::Partitions)?;
            (true, true)
        } else {
            (true, false)
        };
        Ok(statement(
            self.origin_from(start),
            StatementKind::Repair { name, add, drop },
        ))
    }

    fn call_statement(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        let procedure = self.name_reference()?;
        self.expect(TokenKind::LeftParen)?;
        let mut args = Vec::new();
        if self.kind() != TokenKind::RightParen {
            loop {
                if self.is_word_at(0) && self.kind_at(1) == TokenKind::FatArrow {
                    let key = self.identifier()?;
                    self.bump();
                    let value = self.expression()?;
                    args.push((key, value));
                } else {
                    args.push((String::new(), self.expression()?));
                }
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
        }
        self.close_list(args.len(), TokenKind::RightParen, &[])?;
        let origin = self.origin_from(start);
        let args = args
            .into_iter()
            .map(|(key, value)| {
                if key.is_empty() {
                    *value
                } else {
                    Expr::new(origin.clone(), ExprKind::NamedArgument { name: key, value })
                }
            })
            .collect();
        Ok(statement(origin, StatementKind::Call { procedure, args }))
    }

    fn comment_on(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        self.expect_keyword(Keyword::On)?;
        let namespace = self.is_namespace_word(0);
        if namespace {
            self.bump();
        } else {
            self.expect_keyword(Keyword::Table)?;
        }
        let name = self.name_reference()?;
        self.require_keyword(Keyword::Is)?;
        let comment = if self.eat_keyword(Keyword::Null) {
            None
        } else {
            Some(self.unescaped_string()?)
        };
        let origin = self.origin_from(start);
        let kind = if namespace {
            StatementKind::AlterNamespace {
                name,
                action: repark_plan_spec::AlterNamespaceAction::Comment { comment },
            }
        } else {
            StatementKind::AlterTable {
                name,
                action: repark_plan_spec::AlterTableAction::Comment { comment },
            }
        };
        Ok(statement(origin, kind))
    }
}
