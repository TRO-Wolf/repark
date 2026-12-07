use repark_error::Error;
use repark_plan_spec::{
    CallScope, Expr, ExprKind, FilterClause, Name, NullTreatment, Origin, Relation, RelationKind,
    UnaryOp,
};

use crate::keyword::Keyword;
use crate::parse::Parser;
use crate::parse::expression::{node, unary};
use crate::parse::query::{boxed, relation};
use crate::token::TokenKind;

impl Parser<'_> {
    pub(crate) fn pivot(&mut self, input: Box<Relation>) -> Result<Box<Relation>, Error> {
        let start = self.at;
        self.bump();
        self.expect(TokenKind::LeftParen)?;
        let aggregates = self.named_expression_seq()?;
        self.expect_keyword(Keyword::For)?;
        let column_start = self.at;
        let mut names = Vec::new();
        let multiple = self.eat(TokenKind::LeftParen);
        names.push(self.single_name()?);
        if multiple {
            while self.eat(TokenKind::Comma) {
                names.push(self.single_name()?);
            }
            self.expect(TokenKind::RightParen)?;
        }
        let _ = column_start;
        self.expect_keyword(Keyword::In)?;
        self.expect(TokenKind::LeftParen)?;
        let mut values = Vec::new();
        loop {
            let value_start = self.at;
            let value = self.expression()?;
            let explicit = self.eat_keyword(Keyword::As);
            if explicit || (self.is_word_at(0) && !self.clause_follows(0)) {
                let name = self.single_name()?;
                values.push(Expr::new(
                    self.origin_from(value_start),
                    ExprKind::Alias {
                        value,
                        names: vec![name],
                        metadata: repark_types::Metadata::new(),
                    },
                ));
            } else {
                values.push(*value);
            }
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.expect(TokenKind::RightParen)?;
        self.expect(TokenKind::RightParen)?;
        let origin = self.origin_from(start);
        let columns: Vec<Expr> = names
            .into_iter()
            .map(|name| column(&origin, vec![name]))
            .collect();
        let column = if multiple {
            Expr::new(
                origin.clone(),
                ExprKind::Call {
                    name: Name::Parts(vec!["struct".to_string()]),
                    args: columns,
                    distinct: false,
                    filter: None,
                    nulls: NullTreatment::Unspecified,
                    within_group: Vec::new(),
                    scope: CallScope::Builtin,
                },
            )
        } else {
            columns
                .into_iter()
                .next()
                .unwrap_or_else(|| column(&origin, Vec::new()))
        };
        Ok(relation(
            origin,
            RelationKind::Pivot {
                input: boxed(input),
                grouping: None,
                column,
                values,
                aggregates,
            },
        ))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "both unpivot forms and the null filter Spark adds"
    )]
    pub(crate) fn unpivot(&mut self, input: Box<Relation>) -> Result<Box<Relation>, Error> {
        let start = self.at;
        self.bump();
        let include = if self.eat_keyword(Keyword::Include) {
            self.expect_keyword(Keyword::Nulls)?;
            true
        } else {
            if self.eat_keyword(Keyword::Exclude) {
                self.expect_keyword(Keyword::Nulls)?;
            }
            false
        };
        self.expect(TokenKind::LeftParen)?;
        let mut value_columns = Vec::new();
        let mut sets = Vec::new();
        let mut aliases = Vec::new();
        let variable_column;
        if self.eat(TokenKind::LeftParen) {
            value_columns.push(self.identifier()?);
            while self.eat(TokenKind::Comma) {
                value_columns.push(self.identifier()?);
            }
            self.expect(TokenKind::RightParen)?;
            self.expect_keyword(Keyword::For)?;
            variable_column = self.identifier()?;
            self.expect_keyword(Keyword::In)?;
            self.expect(TokenKind::LeftParen)?;
            loop {
                self.expect(TokenKind::LeftParen)?;
                let mut set = vec![self.unpivot_column()?];
                while self.eat(TokenKind::Comma) {
                    set.push(self.unpivot_column()?);
                }
                self.expect(TokenKind::RightParen)?;
                sets.push(set);
                aliases.push(self.unpivot_alias()?);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
            self.expect(TokenKind::RightParen)?;
        } else {
            value_columns.push(self.identifier()?);
            self.expect_keyword(Keyword::For)?;
            variable_column = self.identifier()?;
            self.expect_keyword(Keyword::In)?;
            self.expect(TokenKind::LeftParen)?;
            loop {
                sets.push(vec![self.unpivot_column()?]);
                aliases.push(self.unpivot_alias()?);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
            self.expect(TokenKind::RightParen)?;
        }
        self.expect(TokenKind::RightParen)?;
        let alias =
            if self.eat_keyword(Keyword::As) || (self.is_word_at(0) && !self.clause_follows(0)) {
                Some(self.single_name()?)
            } else {
                None
            };
        let origin = self.origin_from(start);
        let unpivoted = relation(
            origin.clone(),
            RelationKind::Unpivot {
                input: boxed(input),
                ids: None,
                values: Some(sets),
                aliases,
                variable_column,
                value_columns: value_columns.clone(),
            },
        );
        let filtered = if include {
            unpivoted
        } else {
            let names: Vec<Expr> = value_columns
                .iter()
                .map(|name| column(&origin, vec![name.clone()]))
                .collect();
            let coalesced = Expr::new(
                origin.clone(),
                ExprKind::Call {
                    name: Name::Parts(vec!["coalesce".to_string()]),
                    args: names,
                    distinct: false,
                    filter: None,
                    nulls: NullTreatment::Unspecified,
                    within_group: Vec::new(),
                    scope: CallScope::Builtin,
                },
            );
            let condition = unary(origin.clone(), UnaryOp::IsNotNull, Box::new(coalesced));
            relation(
                origin.clone(),
                RelationKind::Filter {
                    input: boxed(unpivoted),
                    condition: *condition,
                    clause: FilterClause::Where,
                },
            )
        };
        Ok(match alias {
            Some(name) => relation(
                origin,
                RelationKind::Alias {
                    input: boxed(filtered),
                    name,
                    columns: Vec::new(),
                    qualifier: Vec::new(),
                },
            ),
            None => filtered,
        })
    }

    fn unpivot_column(&mut self) -> Result<Expr, Error> {
        let start = self.at;
        let parts = self.multipart_identifier()?;
        Ok(*node(
            self.origin_from(start),
            ExprKind::Column {
                name: Name::Parts(parts),
                plan_id: None,
                metadata: false,
            },
        ))
    }

    fn unpivot_alias(&mut self) -> Result<Option<String>, Error> {
        if self.eat_keyword(Keyword::As) || (self.is_word_at(0) && !self.clause_follows(0)) {
            return Ok(Some(self.single_name()?));
        }
        Ok(None)
    }
}

fn column(origin: &Origin, parts: Vec<String>) -> Expr {
    Expr::new(
        origin.clone(),
        ExprKind::Column {
            name: Name::Parts(parts),
            plan_id: None,
            metadata: false,
        },
    )
}
