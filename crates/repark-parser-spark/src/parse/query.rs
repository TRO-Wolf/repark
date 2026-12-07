use repark_error::Error;
use repark_plan_spec::{CallScope, Expr, ExprKind, Name, Relation};

use crate::parse::expression::node;
use crate::parse::refuse;
use crate::parse::{Node, Parser};
use crate::token::TokenKind;

pub(crate) fn query_hook(
    parser: &Parser<'_>,
    first: usize,
    last: usize,
) -> Result<Relation, Error> {
    Err(refuse::query_hook(parser, first, last))
}

impl Parser<'_> {
    fn subquery(&mut self, open: usize) -> Result<Relation, Error> {
        let mut depth = 0usize;
        let mut index = open;
        loop {
            let kind = self.token_at(index).kind;
            if kind == TokenKind::End {
                self.at = index;
                return Err(self.syntax_error());
            }
            if kind == TokenKind::LeftParen {
                depth += 1;
            } else if kind == TokenKind::RightParen {
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            index += 1;
        }
        let relation = query_hook(self, open + 1, index.saturating_sub(1));
        self.at = index + 1;
        relation
    }

    pub(crate) fn exists(&mut self, start: usize) -> Result<Node, Error> {
        self.bump();
        let query = self.subquery(start + 1)?;
        Ok(node(
            self.origin_from(start),
            ExprKind::Exists {
                query: Box::new(query),
            },
        ))
    }

    pub(crate) fn scalar_subquery(&mut self, start: usize) -> Result<Node, Error> {
        let query = self.subquery(start)?;
        Ok(node(
            self.origin_from(start),
            ExprKind::ScalarSubquery {
                query: Box::new(query),
            },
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
                        scope: CallScope::Builtin,
                        ..
                    },
                ..
            } if parts.len() == 1 && parts.first().is_some_and(|part| part == "struct") => args,
            other => vec![other],
        };
        Ok(node(
            self.origin_from(from),
            ExprKind::InSubquery {
                values,
                query: Box::new(query),
            },
        ))
    }
}
