use std::ops::ControlFlow;

use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::sql::parser::{CopyToSource, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{Expr, TableFactor, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::{Dialect, dialect_from_str};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

pub(crate) const REFUSAL: &str = "TABLESAMPLE is refused: RePark does not sample a table or a \
     subquery, so it refuses every TABLESAMPLE (or SAMPLE) clause before anything is planned or \
     written";

const MENTION: &[u8] = b"sample";
const KEYWORD: &[u8] = b"tablesample";

pub(crate) fn refusal() -> DataFusionError {
    DataFusionError::Plan(REFUSAL.to_string())
}

struct Sampled;

impl Visitor for Sampled {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        match factor {
            TableFactor::Table {
                sample: Some(_), ..
            }
            | TableFactor::Derived {
                sample: Some(_), ..
            } => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        }
    }
}

fn sampled<V: Visit>(node: &V) -> bool {
    node.visit(&mut Sampled).is_break()
}

fn mentions(sql: &str, word: &[u8]) -> bool {
    sql.as_bytes()
        .windows(word.len())
        .any(|window| window.eq_ignore_ascii_case(word))
}

fn keyword_opens_clause(sql: &str, dialect: &dyn Dialect) -> bool {
    let Ok(tokens) = Tokenizer::new(dialect, sql).tokenize() else {
        return mentions(sql, KEYWORD);
    };
    let mut after_keyword = false;
    for token in tokens
        .iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
    {
        if after_keyword && *token == Token::LParen {
            return true;
        }
        after_keyword = matches!(token, Token::Word(word) if word.keyword == Keyword::TABLESAMPLE);
    }
    false
}

pub(crate) fn refuse_sql(sql: &str, dialect: &dyn Dialect) -> Option<DataFusionError> {
    if !mentions(sql, MENTION) {
        return None;
    }
    let found = match Parser::parse_sql(dialect, sql) {
        Ok(statements) => statements.iter().any(sampled),
        Err(_) => keyword_opens_clause(sql, dialect),
    };
    found.then(refusal)
}

pub(crate) fn refuse_session_sql(state: &SessionState, sql: &str) -> Option<DataFusionError> {
    let dialect = dialect_from_str(state.config_options().sql_parser.dialect)?;
    refuse_sql(sql, dialect.as_ref())
}

pub(crate) fn refuse_expr(expr: &Expr) -> Option<DataFusionError> {
    sampled(expr).then(refusal)
}

pub(crate) fn refuse_parsed(statement: &DfStatement) -> Option<DataFusionError> {
    let mut current = statement;
    loop {
        match current {
            DfStatement::Statement(inner) => return sampled(inner.as_ref()).then(refusal),
            DfStatement::Explain(explain) => current = explain.statement.as_ref(),
            DfStatement::CopyTo(copy) => {
                let CopyToSource::Query(query) = &copy.source else {
                    return None;
                };
                return sampled(query.as_ref()).then(refusal);
            }
            DfStatement::CreateExternalTable(_) | DfStatement::Reset(_) => return None,
        }
    }
}

#[cfg(test)]
mod tests;
