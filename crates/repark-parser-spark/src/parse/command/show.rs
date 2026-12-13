use repark_error::{Condition, Error};
use repark_plan_spec::{DescribeTarget, FunctionScope, Name, ShowWhat, Statement, StatementKind};

use super::statement;
use crate::keyword::Keyword;
use crate::parse::{Parser, refuse};
use crate::token::TokenKind;

impl Parser<'_> {
    pub(crate) fn show(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        let what = if self.is(Keyword::Namespaces)
            || self.is(Keyword::Databases)
            || self.is(Keyword::Schemas)
        {
            self.bump();
            let namespace = if self.eat_keyword(Keyword::From) || self.eat_keyword(Keyword::In) {
                Some(Name::Parts(self.multipart_identifier()?))
            } else {
                None
            };
            ShowWhat::Namespaces {
                namespace,
                pattern: self.show_pattern()?,
            }
        } else if self.is(Keyword::Tables) {
            self.bump();
            let namespace = self.show_namespace()?;
            ShowWhat::Tables {
                namespace,
                pattern: self.show_pattern()?,
                extended: false,
                partition: Vec::new(),
            }
        } else if self.is(Keyword::Table) && self.is_at(1, Keyword::Extended) {
            self.bump();
            self.bump();
            let namespace = self.show_namespace()?;
            self.expect_keyword(Keyword::Like)?;
            let pattern = Some(self.unescaped_string()?);
            let partition = self.optional_partition()?;
            ShowWhat::Tables {
                namespace,
                pattern,
                extended: true,
                partition,
            }
        } else if self.eat_keyword(Keyword::Tblproperties) {
            let table = self.name_reference()?;
            let key = if self.eat(TokenKind::LeftParen) {
                let key = if self.is_string_at(0) {
                    self.unescaped_string()?
                } else {
                    let mut parts = vec![self.single_name()?];
                    while self.eat(TokenKind::Dot) {
                        parts.push(self.single_name()?);
                    }
                    parts.join(".")
                };
                self.expect(TokenKind::RightParen)?;
                Some(key)
            } else {
                None
            };
            ShowWhat::TableProperties { table, key }
        } else if self.eat_keyword(Keyword::Columns) {
            if !(self.eat_keyword(Keyword::From) || self.eat_keyword(Keyword::In)) {
                return Err(self.syntax_error());
            }
            let table = self.name_reference()?;
            let namespace = if self.eat_keyword(Keyword::From) || self.eat_keyword(Keyword::In) {
                Some(Name::Parts(self.multipart_identifier()?))
            } else {
                None
            };
            ShowWhat::Columns { table, namespace }
        } else if self.eat_keyword(Keyword::Views) {
            let namespace = self.show_namespace()?;
            ShowWhat::Views {
                namespace,
                pattern: self.show_pattern()?,
            }
        } else if self.eat_keyword(Keyword::Partitions) {
            let table = self.name_reference()?;
            let partition = self.optional_partition()?;
            ShowWhat::Partitions { table, partition }
        } else if self.is(Keyword::Create) && self.is_at(1, Keyword::Table) {
            return self.show_create_table(start);
        } else if self.is(Keyword::Current) && self.is_namespace_word(1) {
            self.bump();
            self.bump();
            ShowWhat::CurrentNamespace
        } else if self.eat_keyword(Keyword::Catalogs) {
            ShowWhat::Catalogs {
                pattern: self.show_pattern()?,
            }
        } else if self.is(Keyword::Functions)
            || (self.is_word_at(0) && self.is_at(1, Keyword::Functions))
        {
            return self.show_functions(start);
        } else {
            return self.unsupported_show(start);
        };
        Ok(statement(
            self.origin_from(start),
            StatementKind::Show { what },
        ))
    }

    fn show_namespace(&mut self) -> Result<Option<Name>, Error> {
        if self.eat_keyword(Keyword::From) || self.eat_keyword(Keyword::In) {
            return Ok(Some(self.name_reference()?));
        }
        Ok(None)
    }

    fn show_pattern(&mut self) -> Result<Option<String>, Error> {
        let like = self.eat_keyword(Keyword::Like);
        if like || self.is_string_at(0) {
            return Ok(Some(self.unescaped_string()?));
        }
        Ok(None)
    }

    fn show_create_table(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        self.bump();
        let parsed = (|| -> Result<Statement, Error> {
            let table = self.name_reference()?;
            let as_serde = if self.is(Keyword::As) && self.is_at(1, Keyword::Serde) {
                self.bump();
                self.bump();
                true
            } else {
                false
            };
            if !self.ends_at(0) {
                return Err(self.leftover());
            }
            Ok(statement(
                self.origin_from(start),
                StatementKind::Show {
                    what: ShowWhat::CreateTable { table, as_serde },
                },
            ))
        })();
        match parsed {
            Ok(made) => Ok(made),
            Err(error) if error.condition() == Condition::ParseSyntaxError => {
                while !self.ends_at(0) {
                    self.bump();
                }
                let last = self.token_at(self.tokens.len().saturating_sub(2));
                let tail = self.text.get(last.byte_end..).unwrap_or_default();
                if tail
                    .rfind("/*")
                    .is_some_and(|open| !tail[open..].contains("*/"))
                {
                    return Err(error);
                }
                Err(self.built_error(
                    start,
                    Condition::InvalidStatementOrClause,
                    &[("operation", "SHOW CREATE TABLE".to_string())],
                ))
            }
            Err(error) => Err(error),
        }
    }

    fn show_functions(&mut self, start: usize) -> Result<Statement, Error> {
        let scope_token = self.token();
        let scope_word = if self.is(Keyword::Functions) {
            None
        } else {
            Some(self.word()?)
        };
        self.require_keyword(Keyword::Functions)?;
        let scope = match scope_word.as_ref().map(|word| word.to_lowercase()) {
            None => FunctionScope::All,
            Some(word) if word == "all" => FunctionScope::All,
            Some(word) if word == "system" => FunctionScope::System,
            Some(word) if word == "user" => FunctionScope::User,
            Some(word) => {
                self.defer(self.error_at(
                    scope_token,
                    Condition::InvalidSqlSyntaxShowFunctionsInvalidScope,
                    &[("scope", word)],
                ));
                FunctionScope::All
            }
        };
        let namespace = self.show_namespace()?;
        let like = self.eat_keyword(Keyword::Like);
        let (pattern, legacy) = if self.is_string_at(0) {
            (Some(self.unescaped_string()?), None)
        } else if (like || self.is_word_at(0)) && !self.ends_at(0) {
            let legacy_start = self.at;
            let parts = self.multipart_identifier()?;
            (parts.last().cloned(), Some((legacy_start, parts)))
        } else {
            (None, None)
        };
        let namespace = match (namespace, legacy) {
            (Some(_), Some((legacy_start, _))) => {
                let shown = self.source_from(legacy_start).to_string();
                return Err(self.whole(refuse::bare(
                    Condition::InvalidSqlSyntaxShowFunctionsInvalidPattern,
                    &[("pattern", format!("`{}`", shown.replace('`', "``")))],
                )));
            }
            (Some(namespace), None) => Some(namespace),
            (None, Some((_, parts))) if parts.len() > 1 => {
                Some(Name::Parts(parts[..parts.len() - 1].to_vec()))
            }
            (None, _) => None,
        };
        Ok(statement(
            self.origin_from(start),
            StatementKind::Show {
                what: ShowWhat::Functions {
                    namespace,
                    pattern,
                    scope,
                },
            },
        ))
    }

    fn unsupported_show(&mut self, start: usize) -> Result<Statement, Error> {
        let words: &[&[&str]] = &[
            &["GRANT"],
            &["ROLE", "GRANT"],
            &["ROLE"],
            &["PRINCIPALS"],
            &["ROLES"],
            &["CURRENT", "ROLES"],
            &["COMPACTIONS"],
            &["TRANSACTIONS"],
            &["INDEXES"],
            &["LOCKS"],
        ];
        for sequence in words {
            if sequence
                .iter()
                .enumerate()
                .all(|(index, word)| self.is_named(index, word))
            {
                let mut shown = vec!["SHOW".to_string()];
                for index in 0..sequence.len() {
                    shown.push(self.text_of(self.token_at(self.at + index)).to_string());
                }
                while !self.ends_at(0) {
                    self.bump();
                }
                return Err(self.built_error(
                    start,
                    Condition::InvalidStatementOrClause,
                    &[("operation", shown.join(" "))],
                ));
            }
        }
        if self.is(Keyword::Procedures) {
            return Err(refuse::outside(self, start));
        }
        if self.is(Keyword::Create) {
            return Err(self.syntax_error_at(self.token_at(self.at + 1)));
        }
        if self.is_word_at(0) {
            return self.show_functions(start);
        }
        Err(self.syntax_error())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Spark's DESCRIBE alternatives and its builder's checks in order"
    )]
    pub(crate) fn describe(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        if self.is(Keyword::Function) && self.function_fits(1) {
            self.bump();
            let extended = self.eat_keyword(Keyword::Extended);
            let name = self.describe_function_name()?;
            return Ok(self.described(start, DescribeTarget::Function { name }, extended, false));
        }
        if self.is_namespace_word(0) && self.namespace_fits(1) {
            self.bump();
            let extended = self.eat_keyword(Keyword::Extended);
            let name = self.name_reference()?;
            return Ok(self.described(start, DescribeTarget::Namespace { name }, extended, false));
        }
        if self.is(Keyword::Procedure) && self.name_end(1).is_some_and(|at| self.ends_at(at)) {
            return Err(refuse::outside(self, start));
        }
        let relation = self.relation_fits();
        if relation.is_none()
            && (self.is(Keyword::Query)
                || self.starts_query(0)
                || self.kind() == TokenKind::LeftParen)
        {
            self.eat_keyword(Keyword::Query);
            let query = self.query(false)?;
            return Ok(self.described(start, DescribeTarget::Query { query }, false, false));
        }
        let (table_word, option_word) = relation.unwrap_or((self.is(Keyword::Table), false));
        if table_word {
            self.bump();
        }
        let extended = option_word;
        if option_word {
            self.bump();
        }
        let name_start = self.at;
        let name = self.name_reference()?;
        let partition_start = self.at;
        let partition = self.optional_partition()?;
        let has_partition = self.at > partition_start;
        let json_follows = self.is(Keyword::As) && self.is_at(1, Keyword::Json) && self.ends_at(2);
        let column = if self.ends_at(0)
            || json_follows
            || !(self.is_word_at(0) || self.kind() == TokenKind::DoubleQuoted)
        {
            None
        } else {
            let mut parts = self.error_capturing_identifier()?;
            while self.eat(TokenKind::Dot) {
                parts.extend(self.error_capturing_identifier()?);
            }
            Some(parts)
        };
        let json = if self.is(Keyword::As) && self.is_at(1, Keyword::Json) {
            self.bump();
            self.bump();
            true
        } else {
            false
        };
        if !self.ends_at(0) {
            return Err(self.leftover());
        }
        if json && !extended {
            let text: String = (name_start..partition_start)
                .map(|index| self.text_of(self.token_at(index)))
                .collect();
            let table = text.rsplit('.').next().unwrap_or("table").to_string();
            return Err(refuse::bare(
                Condition::DescribeJsonNotExtended,
                &[("tableName", table)],
            ));
        }
        if column.is_some() && has_partition {
            return Err(self.built_error(
                start,
                Condition::UnsupportedFeatureDescTableColumnPartition,
                &[],
            ));
        }
        if column.is_some() && json {
            return Err(refuse::bare(
                Condition::UnsupportedFeatureDescTableColumnJson,
                &[],
            ));
        }
        if let Some(empty) = partition.iter().find(|value| value.value.is_none()) {
            return Err(self.built_error(
                start,
                Condition::InvalidSqlSyntaxEmptyPartitionValue,
                &[("partKey", format!("`{}`", empty.column.replace('`', "``")))],
            ));
        }
        Ok(self.described(
            start,
            DescribeTarget::Table {
                name,
                partition,
                column,
            },
            extended,
            json,
        ))
    }

    fn name_end(&self, at: usize) -> Option<usize> {
        if self.is_at(at, Keyword::Identifier) && self.kind_at(at + 1) == TokenKind::LeftParen {
            let close = self.matching(at + 1);
            if self.kind_at(close + 1) != TokenKind::Dot {
                return Some(close + 1);
            }
        }
        if !self.is_word_at(at) {
            return None;
        }
        let mut end = at + 1;
        while self.kind_at(end) == TokenKind::Dot && self.is_word_at(end + 1) {
            end += 2;
        }
        Some(end)
    }

    fn function_fits(&self, at: usize) -> bool {
        let at = if self.is_at(at, Keyword::Extended) && !self.ends_at(at + 1) {
            at + 1
        } else {
            at
        };
        if let Some(end) = self.name_end(at) {
            return self.ends_at(end);
        }
        if self.is_string_at(at) {
            let mut end = at;
            while self.is_string_at(end) {
                end += 1;
            }
            return self.ends_at(end);
        }
        !self.ends_at(at) && (self.ends_at(at + 1) || self.ends_at(at + 2))
    }

    fn namespace_fits(&self, at: usize) -> bool {
        let with_option = self.is_at(at, Keyword::Extended)
            && self.name_end(at + 1).is_some_and(|end| self.ends_at(end));
        with_option || self.name_end(at).is_some_and(|end| self.ends_at(end))
    }

    fn relation_rest_fits(&self, at: usize) -> bool {
        let Some(mut at) = self.name_end(at) else {
            return false;
        };
        if self.is_at(at, Keyword::Partition) && self.kind_at(at + 1) == TokenKind::LeftParen {
            at = self.matching(at + 1) + 1;
        }
        if !self.is_at(at, Keyword::As)
            && let Some(end) = self.name_end(at)
            && !self.is_at(at, Keyword::Identifier)
        {
            at = end;
        }
        if self.is_at(at, Keyword::As) && self.is_at(at + 1, Keyword::Json) {
            at += 2;
        }
        self.ends_at(at)
    }

    fn relation_fits(&self) -> Option<(bool, bool)> {
        for table_word in [true, false] {
            if table_word && !self.is(Keyword::Table) {
                continue;
            }
            let at = usize::from(table_word);
            for option_word in [true, false] {
                let option =
                    self.is_at(at, Keyword::Extended) || self.is_at(at, Keyword::Formatted);
                if option_word && !option {
                    continue;
                }
                if self.relation_rest_fits(at + usize::from(option_word)) {
                    return Some((table_word, option_word));
                }
            }
        }
        None
    }

    fn described(
        &self,
        start: usize,
        target: DescribeTarget,
        extended: bool,
        json: bool,
    ) -> Statement {
        statement(
            self.origin_from(start),
            StatementKind::Describe {
                target,
                extended,
                json,
            },
        )
    }

    fn describe_function_name(&mut self) -> Result<Name, Error> {
        if self.is_string_at(0) {
            return Ok(Name::Parts(vec![self.unescaped_string()?]));
        }
        if self.is_word_at(0) || self.is(Keyword::Identifier) {
            return self.name_reference();
        }
        let token = self.bump();
        let mut text = self.text_of(token).to_string();
        if matches!(
            token.kind,
            TokenKind::Less | TokenKind::Greater | TokenKind::Bang
        ) && matches!(
            self.kind(),
            TokenKind::Equal | TokenKind::Greater | TokenKind::Less
        ) && self.token().span.start == token.span.stop + 1
        {
            let next = self.bump();
            text.push_str(self.text_of(next));
        }
        Ok(Name::Parts(vec![text]))
    }
}
