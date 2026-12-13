use repark_error::Error;
use repark_plan_spec::{
    AlterTableAction, CreateMode, Name, NullOrder, RefKind, SortDirection, SortItem, Statement,
    StatementKind, WriteDistribution,
};

use super::statement;
use crate::keyword::Keyword;
use crate::parse::Parser;
use crate::token::TokenKind;

const MILLIS_PER_MINUTE: i64 = 60_000;

fn iceberg_term(value: &repark_plan_spec::Expr) -> bool {
    use repark_plan_spec::ExprKind;
    use repark_types::Scalar;
    let ExprKind::Call { name, args, .. } = &value.kind else {
        return matches!(value.kind, ExprKind::Column { .. });
    };
    let name = name
        .parts()
        .and_then(|parts| parts.first())
        .map(|part| part.to_lowercase())
        .unwrap_or_default();
    let columns = args
        .iter()
        .filter(|arg| matches!(arg.kind, ExprKind::Column { .. }))
        .count();
    let numbers = args
        .iter()
        .filter(|arg| {
            matches!(&arg.kind, ExprKind::Literal { value: Scalar::Integer(width) } if *width > 0)
                || matches!(&arg.kind, ExprKind::Literal { value: Scalar::Long(width) } if *width > 0)
        })
        .count();
    match name.as_str() {
        "bucket" | "truncate" => args.len() == 2 && columns == 1 && numbers == 1,
        "years" | "year" | "months" | "month" | "days" | "day" | "date" | "hours" | "hour"
        | "date_hour" => args.len() == 1 && columns == 1,
        "zorder" => !args.is_empty() && columns == args.len(),
        _ => false,
    }
}

impl Parser<'_> {
    pub(crate) fn iceberg_alter(&mut self, start: usize) -> Result<Option<Statement>, Error> {
        let name = Name::Parts(self.iceberg_name()?);
        let Some(action) = self.iceberg_action()? else {
            return Ok(None);
        };
        if !self.ends_at(0) {
            return Ok(None);
        }
        Ok(Some(statement(
            self.origin_from(start),
            StatementKind::AlterTable { name, action },
        )))
    }

    fn iceberg_word(&self, ahead: usize) -> bool {
        matches!(
            self.kind_at(ahead),
            TokenKind::Identifier | TokenKind::Keyword(_) | TokenKind::BackQuoted
        )
    }

    fn iceberg_identifier(&mut self) -> Result<String, Error> {
        if !self.iceberg_word(0) {
            return Err(self.syntax_error());
        }
        let token = self.bump();
        let text = self.text_of(token);
        if token.kind == TokenKind::BackQuoted {
            return Ok(crate::value::identifier_value(text));
        }
        Ok(text.to_string())
    }

    fn iceberg_name(&mut self) -> Result<Vec<String>, Error> {
        let mut parts = vec![self.iceberg_identifier()?];
        while self.eat(TokenKind::Dot) {
            parts.push(self.iceberg_identifier()?);
        }
        Ok(parts)
    }

    fn iceberg_action(&mut self) -> Result<Option<AlterTableAction>, Error> {
        if self.is(Keyword::Add) && self.is_at(1, Keyword::Partition) && self.is_named(2, "FIELD") {
            self.bump();
            self.bump();
            self.bump();
            let transform = self.iceberg_transform()?;
            let name = self.iceberg_alias()?;
            return Ok(Some(AlterTableAction::AddPartitionField {
                transform,
                name,
            }));
        }
        if self.is(Keyword::Drop) && self.is_at(1, Keyword::Partition) && self.is_named(2, "FIELD")
        {
            self.bump();
            self.bump();
            self.bump();
            let transform = self.iceberg_transform()?;
            return Ok(Some(AlterTableAction::DropPartitionField { transform }));
        }
        if self.is(Keyword::Replace)
            && self.is_at(1, Keyword::Partition)
            && self.is_named(2, "FIELD")
        {
            self.bump();
            self.bump();
            self.bump();
            let from = self.iceberg_transform()?;
            self.expect_keyword(Keyword::With)?;
            let to = self.iceberg_transform()?;
            let name = self.iceberg_alias()?;
            return Ok(Some(AlterTableAction::ReplacePartitionField {
                from,
                to,
                name,
            }));
        }
        if self.is_named(0, "WRITE") {
            self.bump();
            return self.write_spec().map(Some);
        }
        if (self.is(Keyword::Set) || self.is(Keyword::Drop))
            && self.is_at(1, Keyword::Identifier)
            && self.is_named(2, "FIELDS")
        {
            let set = self.is(Keyword::Set);
            self.bump();
            self.bump();
            self.bump();
            let mut fields = vec![self.iceberg_name()?.join(".")];
            while self.eat(TokenKind::Comma) {
                fields.push(self.iceberg_name()?.join("."));
            }
            return Ok(Some(if set {
                AlterTableAction::SetIdentifierFields { fields }
            } else {
                AlterTableAction::DropIdentifierFields { fields }
            }));
        }
        if self.is(Keyword::Drop) && (self.is_named(1, "BRANCH") || self.is_named(1, "TAG")) {
            self.bump();
            let kind = if self.eat_named("BRANCH") {
                RefKind::Branch
            } else {
                self.bump();
                RefKind::Tag
            };
            let if_exists = self.if_exists();
            let name = self.iceberg_identifier()?;
            return Ok(Some(AlterTableAction::DropRef {
                kind,
                name,
                if_exists,
            }));
        }
        self.create_ref()
    }

    fn iceberg_transform(&mut self) -> Result<repark_plan_spec::Expr, Error> {
        if self.kind_at(1) == TokenKind::LeftParen {
            let close = self.matching(1);
            for index in self.at + 2..self.at + close {
                let token = self.token_at(index);
                let fits = matches!(
                    token.kind,
                    TokenKind::Integer
                        | TokenKind::BigintNumber
                        | TokenKind::Comma
                        | TokenKind::Dot
                        | TokenKind::Minus
                        | TokenKind::Identifier
                        | TokenKind::BackQuoted
                        | TokenKind::Keyword(_)
                ) || (token.kind == TokenKind::String
                    && !self.text_of(token).contains('\\'));
                if !fits {
                    return Err(self.syntax_error_at(token));
                }
            }
        }
        self.transform()
    }

    fn iceberg_alias(&mut self) -> Result<Option<String>, Error> {
        if self.eat_keyword(Keyword::As) {
            return Ok(Some(self.iceberg_identifier()?));
        }
        Ok(None)
    }

    fn write_spec(&mut self) -> Result<AlterTableAction, Error> {
        let mut distributed = false;
        let mut ordering = None;
        loop {
            if self.is_named(0, "DISTRIBUTED")
                && self.is_at(1, Keyword::By)
                && self.is_at(2, Keyword::Partition)
            {
                self.bump();
                self.bump();
                self.bump();
                distributed = true;
            } else if self.is_named(0, "UNORDERED") {
                self.bump();
                ordering = Some((false, true, Vec::new()));
            } else if self.is_named(0, "LOCALLY") || self.is_named(0, "ORDERED") {
                let locally = self.eat_named("LOCALLY");
                self.expect_named("ORDERED")?;
                self.expect_keyword(Keyword::By)?;
                let parenthesized = self.eat(TokenKind::LeftParen);
                let mut fields = vec![self.order_field()?];
                while self.eat(TokenKind::Comma) {
                    fields.push(self.order_field()?);
                }
                if parenthesized {
                    self.expect(TokenKind::RightParen)?;
                }
                ordering = Some((locally, false, fields));
            } else {
                break;
            }
        }
        if !distributed && ordering.is_none() {
            return Err(self.syntax_error());
        }
        let distribution = match (&ordering, distributed) {
            (_, true) => Some(WriteDistribution::Hash),
            (Some((_, true, _)), false) => Some(WriteDistribution::Absent),
            (Some((true, false, _)), false) => None,
            (Some((false, false, _)) | None, false) => Some(WriteDistribution::Range),
        };
        let ordering = ordering.map(|(_, _, fields)| fields).unwrap_or_default();
        Ok(AlterTableAction::WriteOrder {
            distribution,
            ordering,
        })
    }

    fn order_field(&mut self) -> Result<SortItem, Error> {
        let start = self.at;
        let value = self.iceberg_transform()?;
        if !iceberg_term(&value) {
            return Err(self.syntax_error_at(self.token_at(start)));
        }
        let direction = if self.eat_keyword(Keyword::Asc) {
            Some(SortDirection::Ascending)
        } else if self.eat_keyword(Keyword::Desc) {
            Some(SortDirection::Descending)
        } else {
            None
        };
        let nulls = if self.eat_keyword(Keyword::Nulls) {
            if self.eat_keyword(Keyword::First) {
                Some(NullOrder::NullsFirst)
            } else {
                self.expect_keyword(Keyword::Last)?;
                Some(NullOrder::NullsLast)
            }
        } else {
            None
        };
        Ok(SortItem {
            origin: self.origin_from(start),
            value,
            direction,
            nulls,
        })
    }

    fn create_ref(&mut self) -> Result<Option<AlterTableAction>, Error> {
        let (create, replace) = if self.is(Keyword::Create)
            && self.is_at(1, Keyword::Or)
            && self.is_at(2, Keyword::Replace)
        {
            self.bump();
            self.bump();
            self.bump();
            (true, true)
        } else if self.eat_keyword(Keyword::Replace) {
            (false, true)
        } else if self.eat_keyword(Keyword::Create) {
            (true, false)
        } else {
            return Ok(None);
        };
        let kind = if self.eat_named("BRANCH") {
            RefKind::Branch
        } else if self.eat_named("TAG") {
            RefKind::Tag
        } else {
            return Ok(None);
        };
        let if_not_exists = !replace && self.if_not_exists()?;
        let name = self.iceberg_identifier()?;
        let mut snapshot_id = None;
        if self.is(Keyword::As) && self.is_at(1, Keyword::Of) && self.is_at(2, Keyword::Version) {
            self.bump();
            self.bump();
            self.bump();
            snapshot_id = Some(self.iceberg_number()?);
        }
        let mut ref_age_ms = None;
        if self.is_named(0, "RETAIN") {
            self.bump();
            let number = self.iceberg_number()?;
            ref_age_ms = Some(self.time_unit(number)?);
        }
        let (mut snapshots_to_keep, mut snapshot_age_ms) = (None, None);
        if kind == RefKind::Branch
            && self.is(Keyword::With)
            && self.is_named(1, "SNAPSHOT")
            && self.is_named(2, "RETENTION")
        {
            self.bump();
            self.bump();
            self.bump();
            let number = self.iceberg_number()?;
            if self.eat_named("SNAPSHOTS") {
                snapshots_to_keep = Some(number);
                if self.kind() == TokenKind::Integer || self.kind() == TokenKind::Minus {
                    let age = self.iceberg_number()?;
                    snapshot_age_ms = Some(self.time_unit(age)?);
                }
            } else {
                snapshot_age_ms = Some(self.time_unit(number)?);
            }
        }
        let mode = match (create, replace, if_not_exists) {
            (true, true, _) => CreateMode::CreateOrReplace,
            (false, true, _) => CreateMode::Replace,
            (true, false, true) => CreateMode::CreateIfNotExists,
            (true | false, false, _) => CreateMode::Create,
        };
        Ok(Some(AlterTableAction::CreateRef {
            kind,
            name,
            mode,
            snapshot_id,
            snapshots_to_keep,
            snapshot_age_ms,
            ref_age_ms,
        }))
    }

    fn iceberg_number(&mut self) -> Result<i64, Error> {
        let negative = self.eat(TokenKind::Minus);
        if self.kind() != TokenKind::Integer {
            return Err(self.syntax_error());
        }
        let token = self.bump();
        let digits = self.text_of(token);
        let value: i64 = digits.parse().map_err(|_| self.syntax_error_at(token))?;
        Ok(if negative { -value } else { value })
    }

    fn time_unit(&mut self, number: i64) -> Result<i64, Error> {
        let minutes = if self.eat_named("DAYS") {
            24 * 60
        } else if self.eat_named("HOURS") {
            60
        } else if self.eat_named("MINUTES") {
            1
        } else {
            return Err(self.syntax_error());
        };
        Ok(number.saturating_mul(minutes * MILLIS_PER_MINUTE))
    }
}
