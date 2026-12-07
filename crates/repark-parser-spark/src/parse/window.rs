use repark_error::Error;
use repark_plan_spec::{
    Expr, FrameBound, FrameKind, NullOrder, SortDirection, SortItem, UnaryOp, WindowFrame,
    WindowSpec,
};

use crate::keyword::Keyword;
use crate::parse::Parser;
use crate::parse::expression::unary;
use crate::token::TokenKind;

impl Parser<'_> {
    pub(crate) fn sort_items(&mut self) -> Result<Vec<SortItem>, Error> {
        let mut items = vec![self.sort_item()?];
        while self.eat(TokenKind::Comma) {
            items.push(self.sort_item()?);
        }
        Ok(items)
    }

    pub(crate) fn sort_item(&mut self) -> Result<SortItem, Error> {
        let start = self.at;
        let value = self.expression()?;
        let direction = if self.eat_keyword(Keyword::Asc) {
            Some(SortDirection::Ascending)
        } else if self.eat_keyword(Keyword::Desc) {
            Some(SortDirection::Descending)
        } else {
            None
        };
        let nulls = if self.is(Keyword::Nulls) {
            self.bump();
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
            value: *value,
            direction,
            nulls,
        })
    }

    pub(crate) fn window_spec(&mut self) -> Result<WindowSpec, Error> {
        if self.kind() != TokenKind::LeftParen {
            let name = self.single_name()?;
            return Ok(WindowSpec::Named { name });
        }
        if self.is_word_at(1) && self.kind_at(2) == TokenKind::RightParen {
            self.bump();
            let name = self.single_name()?;
            self.bump();
            return Ok(WindowSpec::Named { name });
        }
        self.bump();
        let mut partition_by = Vec::new();
        let mut order_by = Vec::new();
        if self.is(Keyword::Cluster) {
            self.bump();
            self.expect_keyword(Keyword::By)?;
            partition_by = self.expression_list()?;
        } else {
            if self.is(Keyword::Partition) || self.is(Keyword::Distribute) {
                self.bump();
                self.expect_keyword(Keyword::By)?;
                partition_by = self.expression_list()?;
            }
            if self.is(Keyword::Order) || self.is(Keyword::Sort) {
                self.bump();
                self.expect_keyword(Keyword::By)?;
                order_by = self.sort_items()?;
            }
        }
        let frame = if self.is(Keyword::Rows) || self.is(Keyword::Range) {
            Some(self.window_frame()?)
        } else {
            None
        };
        self.expect(TokenKind::RightParen)?;
        Ok(WindowSpec::Inline {
            partition_by,
            order_by,
            frame,
        })
    }

    pub(crate) fn expression_list(&mut self) -> Result<Vec<Expr>, Error> {
        let mut items = vec![*self.expression()?];
        while self.eat(TokenKind::Comma) {
            items.push(*self.expression()?);
        }
        Ok(items)
    }

    pub(crate) fn window_frame(&mut self) -> Result<WindowFrame, Error> {
        let kind = if self.bump().kind == TokenKind::Keyword(Keyword::Rows) {
            FrameKind::Rows
        } else {
            FrameKind::Range
        };
        if self.eat_keyword(Keyword::Between) {
            let lower = self.frame_bound()?;
            self.expect_keyword(Keyword::And)?;
            let upper = self.frame_bound()?;
            return Ok(WindowFrame { kind, lower, upper });
        }
        let lower = self.frame_bound()?;
        Ok(WindowFrame {
            kind,
            lower,
            upper: FrameBound::CurrentRow,
        })
    }

    pub(crate) fn frame_bound(&mut self) -> Result<FrameBound, Error> {
        if self.is(Keyword::Unbounded) {
            self.bump();
            if self.eat_keyword(Keyword::Preceding) {
                return Ok(FrameBound::UnboundedPreceding);
            }
            self.expect_keyword(Keyword::Following)?;
            return Ok(FrameBound::UnboundedFollowing);
        }
        if self.is(Keyword::Current) && self.is_at(1, Keyword::Row) {
            self.bump();
            self.bump();
            return Ok(FrameBound::CurrentRow);
        }
        let start = self.at;
        let value = self.expression()?;
        if self.eat_keyword(Keyword::Preceding) {
            let origin = self.origin_from(start);
            return Ok(FrameBound::Value {
                offset: unary(origin, UnaryOp::Negate, value),
            });
        }
        self.expect_keyword(Keyword::Following)?;
        Ok(FrameBound::Value { offset: value })
    }
}
