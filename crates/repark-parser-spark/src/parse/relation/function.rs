use repark_error::Error;
use repark_plan_spec::{Expr, ExprKind, Name, Relation, RelationKind};

use crate::keyword::Keyword;
use crate::parse::Parser;
use crate::parse::query::relation;
use crate::parse::refuse;
use crate::token::TokenKind;

impl Parser<'_> {
    pub(super) fn table_function(&mut self) -> Result<Box<Relation>, Error> {
        let start = self.at;
        let name_end = self.function_name_end().unwrap_or(0);
        let name = if self.is(Keyword::Identifier) && name_end == 0 {
            self.bump();
            self.bump();
            let target = self.expression()?;
            self.expect(TokenKind::RightParen)?;
            Name::Computed(target)
        } else {
            let name_start = self.at;
            let parts = self.qualified_name()?;
            if parts.len() > 1 {
                let error = refuse::function_table_name(self, name_start, &parts);
                self.defer(error);
            }
            Name::Parts(parts)
        };
        let outer = self.call_name;
        self.call_name = (start, self.at);
        self.expect(TokenKind::LeftParen)?;
        let mut args = Vec::new();
        if self.kind() != TokenKind::RightParen {
            loop {
                args.push(self.table_function_argument(start)?);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
        }
        self.expect(TokenKind::RightParen)?;
        self.call_name = outer;
        let function_end = self.at;
        let origin_args: Vec<Expr> = args;
        let table = relation(
            self.origin_range(start, function_end),
            RelationKind::Function {
                name,
                args: origin_args,
            },
        );
        let mut aliased = self.table_alias(start, table, false)?;
        let origin = aliased.origin.clone();
        let function = if let RelationKind::Alias { input, .. } = &mut aliased.kind {
            input.origin = origin.clone();
            &mut **input
        } else {
            &mut aliased
        };
        if let RelationKind::Function { args, .. } = &mut function.kind {
            for arg in args {
                if let ExprKind::NamedArgument { .. } = arg.kind {
                    arg.origin = origin.clone();
                }
            }
        }
        Ok(aliased)
    }

    fn table_function_argument(&mut self, function_start: usize) -> Result<Expr, Error> {
        if self.is_word_at(0)
            && self.kind_at(1) == TokenKind::FatArrow
            && self.is_at(2, Keyword::Table)
        {
            let key = self.identifier()?;
            self.bump();
            let value = self.table_argument()?;
            if !self.options().named_arguments {
                let (first, end) = self.call_name;
                let function: String = (first..end)
                    .map(|index| self.text_of(self.token_at(index)))
                    .collect();
                let error = refuse::named_arguments(&function, &key);
                self.defer(error);
            }
            let origin = self.origin_from(function_start);
            return Ok(Expr::new(
                origin,
                ExprKind::NamedArgument {
                    name: key,
                    value: Box::new(value),
                },
            ));
        }
        if self.is(Keyword::Table)
            && (self.kind_at(1) == TokenKind::LeftParen || self.is_word_at(1))
        {
            return self.table_argument();
        }
        let mut argument = *self.function_argument()?;
        if let ExprKind::NamedArgument { .. } = argument.kind {
            argument.origin = self.origin_from(function_start);
        }
        Ok(argument)
    }

    fn table_argument(&mut self) -> Result<Expr, Error> {
        let start = self.at;
        self.expect_keyword(Keyword::Table)?;
        let query = if self.eat(TokenKind::LeftParen) {
            let query = if self.starts_query(0) {
                self.query_depth += 1;
                let query = self.query(false);
                self.query_depth -= 1;
                query?
            } else {
                self.table_reference()?
            };
            self.expect(TokenKind::RightParen)?;
            query
        } else {
            let name_start = self.at;
            let table = self.table_reference()?;
            let shown = self.source_from(name_start).to_string();
            let error = refuse::table_argument_parentheses(self, start, &shown);
            self.defer(error);
            table
        };
        let mut partition_by = Vec::new();
        let mut order_by = Vec::new();
        let mut single_partition = false;
        let partitioning_start = self.at;
        if self.is(Keyword::With) && self.is_at(1, Keyword::Single) {
            self.bump();
            self.bump();
            self.expect_keyword(Keyword::Partition)?;
            single_partition = true;
        } else if (self.is(Keyword::Partition) || self.is(Keyword::Distribute))
            && self.is_at(1, Keyword::By)
        {
            self.bump();
            self.bump();
            partition_by = self.argument_list(start, "PARTITION BY", false)?.0;
        }
        if (single_partition || !partition_by.is_empty() || self.at > partitioning_start)
            && (self.is(Keyword::Order) || self.is(Keyword::Sort))
            && self.is_at(1, Keyword::By)
        {
            self.bump();
            self.bump();
            order_by = self.argument_list(start, "ORDER BY", true)?.1;
        }
        Ok(Expr::new(
            self.origin_from(start),
            ExprKind::TableArgument {
                query,
                partition_by,
                order_by,
                single_partition,
            },
        ))
    }

    fn argument_list(
        &mut self,
        start: usize,
        clause: &str,
        sorted: bool,
    ) -> Result<(Vec<Expr>, Vec<repark_plan_spec::SortItem>), Error> {
        let mut values = Vec::new();
        let mut items = Vec::new();
        let saved = self.at;
        let reads = self.clock_reads;
        if self.eat(TokenKind::LeftParen) {
            let ok = if sorted {
                self.sort_items().map(|found| items = found)
            } else {
                self.expression_list().map(|found| values = found)
            };
            if ok.is_ok() && self.eat(TokenKind::RightParen) {
                return Ok((values, items));
            }
            self.at = saved;
            self.clock_reads = reads;
            values.clear();
            items.clear();
        }
        if sorted {
            items.push(self.sort_item()?);
        } else {
            values.push(*self.expression()?);
        }
        if self.kind() == TokenKind::Comma
            && self.starts_expression(1)
            && !self.is_at(1, Keyword::Table)
        {
            let invalid = self.at + 1;
            while self.kind() == TokenKind::Comma && self.starts_expression(1) {
                self.bump();
                if sorted {
                    items.push(self.sort_item()?);
                } else {
                    values.push(*self.expression()?);
                }
            }
            let error = refuse::table_argument_list(self, invalid, clause);
            self.defer(error);
        }
        let _ = start;
        Ok((values, items))
    }
}
