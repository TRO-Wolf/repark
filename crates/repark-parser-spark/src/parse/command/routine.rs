use repark_error::{Condition, Error};
use repark_plan_spec::{
    CreateMode, DataAccess, Expr, ExprKind, FunctionBody, FunctionResource, FunctionReturns, Name,
    RelationKind, SqlBody, Statement, StatementKind,
};
use repark_types::Metadata;

use super::statement;
use crate::keyword::Keyword;
use crate::parse::query::relation;
use crate::parse::{Parser, refuse};
use crate::token::TokenKind;

impl Parser<'_> {
    pub(crate) fn create_function(
        &mut self,
        start: usize,
        replace: bool,
    ) -> Result<Statement, Error> {
        let temporary = self.eat_keyword(Keyword::Temporary);
        self.expect_keyword(Keyword::Function)?;
        let if_not_exists = self.if_not_exists();
        let name = self.name_reference()?;
        let body = if self.eat_keyword(Keyword::As) {
            let class_name = self.unescaped_string()?;
            let mut resources = Vec::new();
            if self.eat_keyword(Keyword::Using) {
                loop {
                    let kind = self.word()?;
                    let uri = self.unescaped_string()?;
                    resources.push(FunctionResource { kind, uri });
                    if !self.eat(TokenKind::Comma) {
                        break;
                    }
                }
            }
            if let Some(bad) = resources.iter().find(|resource| {
                !matches!(
                    resource.kind.to_lowercase().as_str(),
                    "jar" | "file" | "archive"
                )
            }) {
                let message = format!(
                    "CREATE FUNCTION with resource type '{}'",
                    bad.kind.to_lowercase()
                );
                self.defer(self.built_error(
                    start,
                    Condition::LegacyOperationNotAllowed,
                    &[("message", message)],
                ));
            }
            FunctionBody::Class {
                class_name,
                resources,
            }
        } else {
            self.sql_function(start)?
        };
        if if_not_exists && replace {
            self.defer(self.built_error(
                start,
                Condition::InvalidSqlSyntaxCreateRoutineWithIfNotExistsAndReplace,
                &[],
            ));
        }
        if temporary && if_not_exists {
            self.defer(self.built_error(
                start,
                Condition::InvalidSqlSyntaxCreateTempFuncWithIfNotExists,
                &[],
            ));
        }
        if temporary
            && let Name::Parts(parts) = &name
            && parts.len() > 1
        {
            let error = if parts.len() > 2 {
                self.built_error(
                    start,
                    Condition::InvalidSqlSyntaxMultiPartName,
                    &[
                        ("statement", "CREATE TEMPORARY FUNCTION".to_string()),
                        ("name", crate::parse::name::quoted(parts)),
                    ],
                )
            } else {
                self.built_error(
                    start,
                    Condition::InvalidSqlSyntaxCreateTempFuncWithDatabase,
                    &[("database", format!("`{}`", parts[0].replace('`', "``")))],
                )
            };
            self.defer(error);
        }
        let mode = if replace {
            CreateMode::CreateOrReplace
        } else if if_not_exists {
            CreateMode::CreateIfNotExists
        } else {
            CreateMode::Create
        };
        Ok(statement(
            self.origin_from(start),
            StatementKind::CreateFunction {
                name,
                temporary,
                mode,
                body,
            },
        ))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "a SQL function's parameters, return type, characteristics and body"
    )]
    fn sql_function(&mut self, start: usize) -> Result<FunctionBody, Error> {
        self.expect(TokenKind::LeftParen)?;
        let mut params = Vec::new();
        if self.kind() != TokenKind::RightParen {
            loop {
                params.push(self.column_definition(true)?);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
        }
        self.expect(TokenKind::RightParen)?;
        if params.iter().any(|param| param.generated.is_some()) {
            self.defer(self.built_error(
                start,
                Condition::InvalidSqlSyntaxCreateFuncWithGeneratedColumnsAsParameters,
                &[],
            ));
        }
        let returns = if self.eat_keyword(Keyword::Returns) {
            if self.is(Keyword::Table) && self.kind_at(1) == TokenKind::LeftParen {
                self.bump();
                self.bump();
                let mut columns = Vec::new();
                loop {
                    let column_start = self.at;
                    let name = self.single_name()?;
                    let data_type = self.data_type()?;
                    let mut nullable = true;
                    if self.is(Keyword::Not) || self.kind() == TokenKind::Bang {
                        self.bump();
                        self.expect_keyword(Keyword::Null)?;
                        nullable = false;
                    }
                    let comment = if self.eat_keyword(Keyword::Comment) {
                        Some(self.unescaped_string()?)
                    } else {
                        None
                    };
                    columns.push(repark_plan_spec::ColumnDef {
                        origin: self.origin_from(column_start),
                        name: vec![name],
                        data_type,
                        nullable,
                        comment,
                        default: None,
                        generated: None,
                        position: None,
                    });
                    if !self.eat(TokenKind::Comma) {
                        break;
                    }
                }
                self.expect(TokenKind::RightParen)?;
                Some(FunctionReturns::Table { columns })
            } else if self.is(Keyword::Table) {
                if self.options().words.reserved_keywords {
                    return Err(self.syntax_error_at(self.token_at(self.at + 1)));
                }
                self.bump();
                Some(FunctionReturns::Table {
                    columns: Vec::new(),
                })
            } else {
                Some(FunctionReturns::Scalar {
                    data_type: self.data_type()?,
                })
            }
        } else {
            None
        };
        let mut deterministic = None;
        let mut comment = None;
        let mut access = None;
        loop {
            if self.is(Keyword::Language) {
                self.bump();
                if !self.eat_keyword(Keyword::Sql) {
                    return Err(refuse::outside(self, start));
                }
            } else if self.eat_keyword(Keyword::Deterministic) {
                deterministic = Some(true);
            } else if self.is(Keyword::Not) && self.is_at(1, Keyword::Deterministic) {
                self.bump();
                self.bump();
                deterministic = Some(false);
            } else if self.eat_keyword(Keyword::Comment) {
                comment = Some(self.unescaped_string()?);
            } else if self.is(Keyword::Contains) && self.is_at(1, Keyword::Sql) {
                self.bump();
                self.bump();
                access = Some(DataAccess::ContainsSql);
            } else if self.is(Keyword::Reads) && self.is_at(1, Keyword::Sql) {
                self.bump();
                self.bump();
                self.expect_keyword(Keyword::Data)?;
                access = Some(DataAccess::ReadsSqlData);
            } else if self.is(Keyword::Specific)
                || self.is(Keyword::Modifies)
                || self.is(Keyword::Sql)
                || self.is(Keyword::Called)
                || (self.is(Keyword::Returns) && self.is_at(1, Keyword::Null))
                || (self.is(Keyword::No) && self.is_at(1, Keyword::Sql))
            {
                return Err(refuse::outside(self, start));
            } else {
                break;
            }
        }
        self.expect_keyword(Keyword::Return)?;
        let body = if self.starts_query(0) || self.query_in_parentheses() {
            SqlBody::Query {
                query: self.query(false)?,
            }
        } else {
            SqlBody::Expression {
                value: *self.expression()?,
            }
        };
        Ok(FunctionBody::Sql {
            params,
            returns,
            body,
            deterministic,
            comment,
            access,
        })
    }

    fn query_in_parentheses(&self) -> bool {
        let mut ahead = 0;
        while self.kind_at(ahead) == TokenKind::LeftParen {
            ahead += 1;
        }
        ahead > 0 && self.starts_query(ahead) && self.matching(0) + 1 == self.statement_end_index()
    }

    fn statement_end_index(&self) -> usize {
        let mut end = self.tokens.len().saturating_sub(1);
        while end > self.at && self.token_at(end - 1).kind == TokenKind::Semicolon {
            end -= 1;
        }
        end.saturating_sub(self.at)
    }

    pub(crate) fn declare(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        let replace = self.is(Keyword::Or) && self.is_at(1, Keyword::Replace);
        if replace {
            self.bump();
            self.bump();
        }
        if (self.is(Keyword::Variable) || self.is(Keyword::Var))
            && (self.is_word_at(1) || self.is_at(1, Keyword::Identifier))
        {
            self.bump();
        }
        let first = self.at;
        let mut names = vec![self.name_reference()?];
        while self.eat(TokenKind::Comma) {
            names.push(self.name_reference()?);
        }
        let data_type =
            if self.is(Keyword::Default) || self.kind() == TokenKind::Equal || self.ends_at(0) {
                None
            } else {
                Some(self.data_type()?)
            };
        let default = if self.is(Keyword::Default) || self.kind() == TokenKind::Equal {
            self.bump();
            Some(*self.expression()?)
        } else {
            None
        };
        if data_type.is_none() && default.is_none() {
            return Err(self.error_at(
                self.token_at(first),
                Condition::InvalidSqlSyntaxVariableTypeOrDefaultRequired,
                &[],
            ));
        }
        Ok(statement(
            self.origin_from(start),
            StatementKind::CreateVariable {
                names,
                data_type,
                default,
                replace,
            },
        ))
    }

    pub(crate) fn set_variable(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        self.bump();
        if self.kind() == TokenKind::LeftParen {
            self.bump();
            let mut targets = vec![Name::Parts(self.multipart_identifier()?)];
            while self.eat(TokenKind::Comma) {
                targets.push(Name::Parts(self.multipart_identifier()?));
            }
            self.expect(TokenKind::RightParen)?;
            self.expect(TokenKind::Equal)?;
            self.expect(TokenKind::LeftParen)?;
            let source = self.query(false)?;
            self.expect(TokenKind::RightParen)?;
            return Ok(statement(
                self.origin_from(start),
                StatementKind::SetVariable { targets, source },
            ));
        }
        let mut pairs = Vec::new();
        loop {
            let parts = self.multipart_identifier()?;
            self.expect(TokenKind::Equal)?;
            let value = self.expression()?;
            pairs.push((parts, value));
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        let origin = self.origin_from(start);
        let mut targets = Vec::new();
        let mut items = Vec::new();
        for (parts, value) in pairs {
            let named = matches!(
                value.kind,
                ExprKind::Alias { .. } | ExprKind::Column { .. } | ExprKind::Star { .. }
            );
            let item = if named {
                *value
            } else {
                Expr::new(
                    origin.clone(),
                    ExprKind::Alias {
                        value,
                        names: vec![parts.last().cloned().unwrap_or_default()],
                        metadata: Metadata::new(),
                    },
                )
            };
            targets.push(Name::Parts(parts));
            items.push(item);
        }
        let source = relation(
            origin.clone(),
            RelationKind::Project {
                input: relation(origin.clone(), RelationKind::OneRow {}),
                items,
            },
        );
        Ok(statement(
            origin,
            StatementKind::SetVariable { targets, source },
        ))
    }

    pub(crate) fn execute_immediate(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        self.expect_keyword(Keyword::Immediate)?;
        let query = *self.expression()?;
        let mut into = Vec::new();
        if self.eat_keyword(Keyword::Into) {
            into.push(Name::Parts(self.multipart_identifier()?));
            while self.eat(TokenKind::Comma) {
                into.push(Name::Parts(self.multipart_identifier()?));
            }
        }
        let mut args = Vec::new();
        if self.eat_keyword(Keyword::Using) {
            let parenthesized = self.kind() == TokenKind::LeftParen
                && self.matching(0) + 1 == self.statement_end_index()
                && !self.starts_query(1);
            if parenthesized {
                self.bump();
            }
            args = self.named_expression_seq()?;
            if parenthesized {
                self.expect(TokenKind::RightParen)?;
            }
            let mut seen: Vec<&String> = Vec::new();
            let mut duplicates = Vec::new();
            for arg in &args {
                if let ExprKind::Alias { names, .. } = &arg.kind
                    && let Some(name) = names.first()
                {
                    if seen.contains(&name) && !duplicates.contains(name) {
                        duplicates.push(name.clone());
                    }
                    seen.push(name);
                }
            }
            if !duplicates.is_empty() {
                let shown = duplicates
                    .iter()
                    .map(|name| format!("`{}`", name.replace('`', "``")))
                    .collect::<Vec<_>>()
                    .join(", ");
                self.defer(self.built_error(
                    start,
                    Condition::ExecImmediateDuplicateArgumentAliases,
                    &[("aliases", shown)],
                ));
            }
        }
        Ok(statement(
            self.origin_from(start),
            StatementKind::ExecuteImmediate { query, into, args },
        ))
    }
}
