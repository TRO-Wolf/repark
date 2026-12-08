use repark_error::{Condition, Error};
use repark_plan_spec::{
    Assignment, Expr, MergeAction, MergeClause, MergeWhen, Origin, Statement, StatementKind,
};

use crate::keyword::Keyword;
use crate::parse::Parser;
use crate::parse::change::{aliased, column};
use crate::parse::refuse;
use crate::token::TokenKind;

const CLAUSE_WEIGHT: usize = 3;

enum Action {
    Delete,
    Update(Vec<Assignment>),
    UpdateAll,
    Insert(Vec<Vec<String>>, Vec<Expr>),
    InsertAll,
}

struct Parsed {
    when: MergeWhen,
    condition: Option<Expr>,
    action: Action,
}

impl Parser<'_> {
    pub(crate) fn merge(&mut self) -> Result<Statement, Error> {
        let start = self.at;
        self.expect_keyword(Keyword::Merge)?;
        let schema_evolution = self.is(Keyword::With);
        if schema_evolution {
            self.bump();
            self.expect_keyword(Keyword::Schema)?;
            self.expect_keyword(Keyword::Evolution)?;
        }
        self.expect_keyword(Keyword::Into)?;
        let target = self.fixed_name(Self::change_target)?;
        let mut late = Vec::new();
        let target_alias = self.change_alias(Keyword::Using, "MERGE", &mut late)?;
        self.require_keyword(Keyword::Using)?;
        let source = if self.kind() == TokenKind::LeftParen {
            self.subquery(self.at)?
        } else {
            self.table_reference()?
        };
        let mut early = Vec::new();
        let source_alias = self.change_alias(Keyword::On, "MERGE", &mut early)?;
        for error in early {
            self.defer(error);
        }
        self.expect_keyword(Keyword::On)?;
        let mut condition = *self.expression()?;
        let mut parsed: Vec<Parsed> = Vec::new();
        let mut stage = 0;
        while self.is(Keyword::When) {
            let clause = if self.enter(CLAUSE_WEIGHT) {
                self.merge_clause(&mut stage)
            } else {
                Err(refuse::too_deep())
            };
            self.leave(CLAUSE_WEIGHT);
            parsed.push(clause?);
        }
        let origin = self.origin_from(start);
        self.adopt(&origin, &mut condition);
        let clauses = self.settle_clauses(start, &origin, parsed);
        for error in late {
            self.defer(error);
        }
        Ok(Statement::new(
            origin.clone(),
            StatementKind::Merge {
                target: aliased(&origin, target, target_alias),
                source: aliased(&origin, source, source_alias),
                condition,
                clauses,
                schema_evolution,
            },
        ))
    }

    fn merge_clause(&mut self, stage: &mut u8) -> Result<Parsed, Error> {
        self.expect_keyword(Keyword::When)?;
        let when = if self.is(Keyword::Matched) {
            if *stage > 0 {
                return Err(self.syntax_error());
            }
            self.bump();
            MergeWhen::Matched
        } else {
            if !(self.is(Keyword::Not) || self.kind() == TokenKind::Bang) {
                return Err(self.syntax_error());
            }
            self.bump();
            self.expect_keyword(Keyword::Matched)?;
            let by_source = self.is(Keyword::By) && self.is_at(1, Keyword::Source);
            if by_source {
                self.bump();
                self.bump();
                *stage = 2;
                MergeWhen::NotMatchedBySource
            } else {
                if *stage > 1 {
                    if self.is(Keyword::By) {
                        self.bump();
                    }
                    return Err(self.syntax_error());
                }
                if self.is(Keyword::By) {
                    self.bump();
                    self.expect_keyword(Keyword::Target)?;
                }
                *stage = 1;
                MergeWhen::NotMatched
            }
        };
        let condition = if self.eat_keyword(Keyword::And) {
            Some(*self.expression()?)
        } else {
            None
        };
        if condition.is_none() && !self.is(Keyword::Then) {
            return Err(self.block_sync(&[
                TokenKind::Keyword(Keyword::And),
                TokenKind::Keyword(Keyword::Then),
            ]));
        }
        self.require_keyword(Keyword::Then)?;
        let action = self.merge_action(&when)?;
        Ok(Parsed {
            when,
            condition,
            action,
        })
    }

    fn merge_action(&mut self, when: &MergeWhen) -> Result<Action, Error> {
        match when {
            MergeWhen::Matched | MergeWhen::NotMatchedBySource => {
                if self.eat_keyword(Keyword::Delete) {
                    return Ok(Action::Delete);
                }
                self.expect_keyword(Keyword::Update)?;
                self.expect_keyword(Keyword::Set)?;
                if matches!(when, MergeWhen::Matched) && self.eat(TokenKind::Asterisk) {
                    return Ok(Action::UpdateAll);
                }
                Ok(Action::Update(self.assignment_list()?))
            }
            MergeWhen::NotMatched => {
                self.expect_keyword(Keyword::Insert)?;
                if self.eat(TokenKind::Asterisk) {
                    return Ok(Action::InsertAll);
                }
                self.expect(TokenKind::LeftParen)?;
                let mut columns = vec![self.multipart_identifier()?];
                while self.eat(TokenKind::Comma) {
                    columns.push(self.multipart_identifier()?);
                }
                self.expect(TokenKind::RightParen)?;
                self.expect_keyword(Keyword::Values)?;
                self.expect(TokenKind::LeftParen)?;
                let mut values = vec![*self.expression()?];
                while self.eat(TokenKind::Comma) {
                    values.push(*self.expression()?);
                }
                self.expect(TokenKind::RightParen)?;
                Ok(Action::Insert(columns, values))
            }
        }
    }

    fn settle_clauses(
        &mut self,
        start: usize,
        origin: &Origin,
        parsed: Vec<Parsed>,
    ) -> Vec<MergeClause> {
        let mut clauses = Vec::new();
        for item in parsed {
            let mut condition = item.condition;
            if let Some(condition) = &mut condition {
                self.adopt(origin, condition);
            }
            let action = match item.action {
                Action::Delete => MergeAction::Delete,
                Action::UpdateAll => MergeAction::UpdateAll,
                Action::InsertAll => MergeAction::InsertAll,
                Action::Update(assignments) => MergeAction::Update { assignments },
                Action::Insert(columns, values) => {
                    if columns.len() != values.len() {
                        let error =
                            self.built_error(start, Condition::LegacyInsertedValueNumber, &[]);
                        self.defer(error);
                    }
                    let assignments = columns
                        .into_iter()
                        .zip(values)
                        .map(|(target, mut value)| {
                            self.adopt(origin, &mut value);
                            Assignment {
                                origin: origin.clone(),
                                target: column(origin.clone(), target),
                                value,
                            }
                        })
                        .collect();
                    MergeAction::Insert { assignments }
                }
            };
            clauses.push(MergeClause {
                origin: origin.clone(),
                when: item.when,
                condition,
                action,
            });
        }
        if clauses.is_empty() {
            let error = self.built_error(start, Condition::MergeWithoutWhen, &[]);
            self.defer(error);
        }
        for (when, condition) in [
            (
                MergeWhen::Matched,
                Condition::NonLastMatchedClauseOmitCondition,
            ),
            (
                MergeWhen::NotMatched,
                Condition::NonLastNotMatchedByTargetClauseOmitCondition,
            ),
            (
                MergeWhen::NotMatchedBySource,
                Condition::NonLastNotMatchedBySourceClauseOmitCondition,
            ),
        ] {
            let kind: Vec<&MergeClause> = clauses
                .iter()
                .filter(|clause| same_when(&clause.when, &when))
                .collect();
            let unconditional_before_last = kind
                .split_last()
                .is_some_and(|(_, init)| init.iter().any(|clause| clause.condition.is_none()));
            if unconditional_before_last {
                let error = self.built_error(start, condition, &[]);
                self.defer(error);
            }
        }
        clauses
    }
}

fn same_when(left: &MergeWhen, right: &MergeWhen) -> bool {
    matches!(
        (left, right),
        (MergeWhen::Matched, MergeWhen::Matched)
            | (MergeWhen::NotMatched, MergeWhen::NotMatched)
            | (MergeWhen::NotMatchedBySource, MergeWhen::NotMatchedBySource)
    )
}
