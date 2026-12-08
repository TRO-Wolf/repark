use repark_error::{Condition, Error};
use repark_plan_spec::{
    CreateMode, Name, SchemaBinding, Statement, StatementKind, ViewBody, ViewColumn, ViewKind,
};

use super::statement;
use crate::keyword::Keyword;
use crate::parse::{Parser, refuse};
use crate::token::TokenKind;

impl Parser<'_> {
    #[expect(
        clippy::too_many_lines,
        reason = "Spark's CREATE VIEW builder, its checks in Spark's order"
    )]
    pub(crate) fn create_view(&mut self, start: usize, replace: bool) -> Result<Statement, Error> {
        let global = self.eat_keyword(Keyword::Global);
        let temporary = self.eat_keyword(Keyword::Temporary);
        self.expect_keyword(Keyword::View)?;
        let kind = match (temporary, global) {
            (false, _) => ViewKind::Persistent,
            (true, false) => ViewKind::Temporary,
            (true, true) => ViewKind::GlobalTemporary,
        };
        if temporary && !self.if_not_exists_follows() && self.using_follows() {
            return self.create_view_using(start, replace, kind);
        }
        let if_not_exists = self.if_not_exists()?;
        let name = self.name_reference()?;
        let mut columns = Vec::new();
        if self.kind() == TokenKind::LeftParen {
            self.bump();
            loop {
                let name = self.identifier()?;
                let comment = if self.eat_keyword(Keyword::Comment) {
                    Some(self.unescaped_string()?)
                } else {
                    None
                };
                columns.push(ViewColumn { name, comment });
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
            self.expect(TokenKind::RightParen)?;
        }
        let (mut comment, mut binding, mut collation, mut properties) = (None, None, None, None);
        let mut duplicate = None;
        let mut partitioned = false;
        loop {
            if self.eat_keyword(Keyword::Comment) {
                let text = self.unescaped_string()?;
                if comment.is_some() {
                    duplicate.get_or_insert("COMMENT");
                }
                comment = Some(text);
            } else if self.is(Keyword::With) && self.is_at(1, Keyword::Schema) {
                let made = self.schema_binding()?;
                if binding.is_some() {
                    duplicate.get_or_insert("WITH SCHEMA");
                }
                binding = Some(made);
            } else if self.is(Keyword::Default) && self.is_at(1, Keyword::Collation) {
                self.bump();
                self.bump();
                let name = self.collation_name()?;
                if collation.is_some() {
                    duplicate.get_or_insert("DEFAULT COLLATION");
                }
                collation = Some(name);
            } else if self.is(Keyword::Partitioned) && self.is_at(1, Keyword::On) {
                self.bump();
                self.bump();
                self.identifier_list()?;
                partitioned = true;
            } else if self.eat_keyword(Keyword::Tblproperties) {
                let list = self.property_list()?;
                if properties.is_some() {
                    duplicate.get_or_insert("TBLPROPERTIES");
                }
                properties = Some(list);
            } else {
                break;
            }
        }
        self.expect_keyword(Keyword::As)?;
        let query = self.query(false)?;
        if partitioned {
            self.defer(self.built_error(
                start,
                Condition::InvalidStatementOrClause,
                &[("operation", "CREATE VIEW ... PARTITIONED ON".to_string())],
            ));
        }
        if let Some(clause) = duplicate {
            self.defer(self.built_error(
                start,
                Condition::DuplicateClauses,
                &[("clauseName", clause.to_string())],
            ));
        }
        if if_not_exists && replace {
            self.defer(self.built_error(start, Condition::LegacyErrorTemp0052, &[]));
        }
        let properties = properties.unwrap_or_default();
        if let Err(error) = self.check_values(start, &properties) {
            self.defer(error);
        }
        if temporary && !properties.is_empty() {
            self.defer(self.built_error(
                start,
                Condition::LegacyOperationNotAllowed,
                &[(
                    "message",
                    "TBLPROPERTIES can't coexist with CREATE TEMPORARY VIEW".to_string(),
                )],
            ));
        }
        if temporary && binding.is_some() {
            self.defer(self.built_error(
                start,
                Condition::UnsupportedFeatureTemporaryViewWithSchemaBindingMode,
                &[],
            ));
        }
        if temporary && if_not_exists {
            self.defer(self.built_error(start, Condition::LegacyErrorTemp0053, &[]));
        }
        if temporary
            && let Name::Parts(parts) = &name
            && parts.len() > 1
        {
            let error = if parts.len() > 2 {
                refuse::bare(
                    Condition::IdentifierTooManyNameParts,
                    &[
                        ("identifier", crate::parse::name::quoted(parts)),
                        ("limit", "2".to_string()),
                    ],
                )
            } else {
                self.built_error(
                    start,
                    Condition::TempViewNameTooManyNameParts,
                    &[("actualName", crate::parse::name::quoted(parts))],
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
            StatementKind::CreateView {
                name,
                kind,
                mode,
                columns,
                comment,
                properties,
                binding,
                collation,
                body: ViewBody::Query { query },
            },
        ))
    }

    fn if_not_exists_follows(&self) -> bool {
        self.is(Keyword::If)
    }

    fn using_follows(&self) -> bool {
        let mut ahead = 0;
        loop {
            if !self.is_word_at(ahead) {
                return false;
            }
            ahead += 1;
            if self.kind_at(ahead) == TokenKind::Dot {
                ahead += 1;
                continue;
            }
            break;
        }
        if self.kind_at(ahead) == TokenKind::LeftParen {
            ahead = self.matching(ahead) + 1;
        }
        self.is_at(ahead, Keyword::Using)
    }

    fn create_view_using(
        &mut self,
        start: usize,
        replace: bool,
        kind: ViewKind,
    ) -> Result<Statement, Error> {
        let name = Name::Parts(self.two_part_identifier()?);
        let mut columns = Vec::new();
        if self.eat(TokenKind::LeftParen) {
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
        }
        self.expect_keyword(Keyword::Using)?;
        let provider = self.multipart_identifier()?.join(".");
        let options = if self.eat_keyword(Keyword::Options) {
            self.property_list()?
        } else {
            Vec::new()
        };
        let mode = if replace {
            CreateMode::CreateOrReplace
        } else {
            CreateMode::Create
        };
        Ok(statement(
            self.origin_from(start),
            StatementKind::CreateView {
                name,
                kind,
                mode,
                columns: Vec::new(),
                comment: None,
                properties: Vec::new(),
                binding: None,
                collation: None,
                body: ViewBody::Source {
                    provider,
                    options,
                    columns,
                },
            },
        ))
    }

    pub(crate) fn schema_binding(&mut self) -> Result<SchemaBinding, Error> {
        self.expect_keyword(Keyword::With)?;
        self.expect_keyword(Keyword::Schema)?;
        if self.eat_keyword(Keyword::Binding) {
            return Ok(SchemaBinding::Binding);
        }
        if self.eat_keyword(Keyword::Compensation) {
            return Ok(SchemaBinding::Compensation);
        }
        if self.eat_keyword(Keyword::Evolution) {
            return Ok(SchemaBinding::Evolution);
        }
        self.expect_keyword(Keyword::Type)?;
        self.expect_keyword(Keyword::Evolution)?;
        Ok(SchemaBinding::TypeEvolution)
    }
}
