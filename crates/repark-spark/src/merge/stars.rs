use std::collections::HashSet;

use datafusion::common::DFSchema;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    Expr, Ident, ObjectNamePart, Query, Select, SelectItem, SetExpr, TableFactor,
    WildcardAdditionalOptions,
};
use datafusion::sql::sqlparser::dialect::DatabricksDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use repark_core::CatalogRegistry;
use repark_iceberg::write::merge::{InsertAction, MatchedAction, MergeSpec};

use crate::insert_by_name::token_span_offsets;

pub(crate) const STAR_SENTINEL: &str = "__repark_merge_star_sentinel__";

pub(crate) fn rewrite_merge_stars(tokens: &[Token]) -> Vec<Token> {
    let mut out = Vec::with_capacity(tokens.len());
    for (index, token) in tokens.iter().enumerate() {
        match star_spelling(tokens, index) {
            Some(spelling) => out.extend(spelling),
            None => out.push(token.clone()),
        }
    }
    out
}

pub(crate) fn spell_merge_stars(sql: &str) -> Option<String> {
    let spanned = Tokenizer::new(&DatabricksDialect {}, sql)
        .tokenize_with_location()
        .ok()?;
    let tokens: Vec<Token> = spanned.iter().map(|item| item.token.clone()).collect();
    if !crate::normalize::is_merge(&tokens) {
        return None;
    }
    let mut text = sql.to_string();
    let mut spelled = false;
    for (index, item) in spanned.iter().enumerate().rev() {
        let Some(spelling) = star_spelling(&tokens, index) else {
            continue;
        };
        let (start, end) = token_span_offsets(sql, item, item)?;
        let words: Vec<String> = spelling.iter().map(ToString::to_string).collect();
        text.replace_range(start..end, &words.join(" "));
        spelled = true;
    }
    spelled.then_some(text)
}

fn star_spelling(tokens: &[Token], index: usize) -> Option<Vec<Token>> {
    if !matches!(tokens.get(index), Some(Token::Mul)) {
        return None;
    }
    let prior = keywords_before(tokens, index, 3);
    if prior.ends_with(&[Keyword::THEN, Keyword::UPDATE, Keyword::SET])
        && star_can_end_here(tokens, index + 1, true)
    {
        return Some(vec![sentinel_token(), Token::Eq, sentinel_token()]);
    }
    if prior.ends_with(&[Keyword::THEN, Keyword::INSERT])
        && star_can_end_here(tokens, index + 1, false)
    {
        return Some(vec![
            Token::LParen,
            sentinel_token(),
            Token::RParen,
            Token::make_keyword("VALUES"),
            Token::LParen,
            sentinel_token(),
            Token::RParen,
        ]);
    }
    None
}

fn star_can_end_here(tokens: &[Token], after: usize, allow_comma: bool) -> bool {
    for token in &tokens[after..] {
        match token {
            Token::Whitespace(_) => {}
            Token::Word(word) => {
                return matches!(
                    word.keyword,
                    Keyword::WHEN | Keyword::OUTPUT | Keyword::RETURNING
                );
            }
            Token::SemiColon => return true,
            Token::Comma => return allow_comma,
            _ => return false,
        }
    }
    true
}

fn keywords_before(tokens: &[Token], index: usize, n: usize) -> Vec<Keyword> {
    let mut found = Vec::with_capacity(n);
    for token in tokens[..index].iter().rev() {
        match token {
            Token::Whitespace(_) => {}
            Token::Word(word) => {
                found.push(word.keyword);
                if found.len() == n {
                    break;
                }
            }
            _ => break,
        }
    }
    found.reverse();
    found
}

fn sentinel_token() -> Token {
    Token::make_word(STAR_SENTINEL, None)
}

pub(super) async fn take_target_names(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    target: &iceberg::table::Table,
    source: &TableFactor,
    spec: &mut MergeSpec,
) -> Result<()> {
    let starred = spec
        .matched
        .iter()
        .any(|clause| matches!(clause.action, MatchedAction::UpdateAll))
        || spec
            .not_matched
            .iter()
            .any(|clause| matches!(clause.action, InsertAction::All));
    let TableFactor::Derived { subquery, .. } = source else {
        return Ok(());
    };
    if !starred {
        return Ok(());
    }
    let fields: Vec<String> = target
        .metadata()
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|field| field.name.to_lowercase())
        .collect();
    let mut query = subquery.as_ref().clone();
    let Some((text, select)) = items_select(&mut query) else {
        return Ok(());
    };
    if written_names(select)
        .is_some_and(|written| fields.iter().all(|field| written.contains(field)))
    {
        return Ok(());
    }
    let columns = |schema: &DFSchema| -> Vec<String> {
        schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect()
    };
    let named = crate::spark_ast::execute_named_beside(ctx, catalogs, &text).await;
    let (planned, spark) = match named {
        Ok((Some(planned), frame)) => (columns(&planned), Some(columns(frame.schema()))),
        named => match crate::spark_ast::execute_passthrough(ctx, catalogs, &text).await {
            Ok(frame) => (
                columns(frame.schema()),
                named.ok().map(|(_, frame)| columns(frame.schema())),
            ),
            Err(_) => return Ok(()),
        },
    };
    if fields
        .iter()
        .all(|field| planned.iter().any(|name| name.to_lowercase() == *field))
    {
        return Ok(());
    }
    let Some(spark) = spark else {
        return Ok(());
    };
    if !alias_held_names(select, &planned, &spark, &fields) {
        return Ok(());
    }
    let mut renamed = source.clone();
    if let TableFactor::Derived { subquery, .. } = &mut renamed {
        **subquery = query;
    }
    spec.source_from_sql = super::source_table(&renamed)?.0;
    Ok(())
}

fn alias_held_names(
    select: &mut Select,
    planned: &[String],
    spark: &[String],
    fields: &[String],
) -> bool {
    let Some(positions) = item_positions(&select.projection, planned.len()) else {
        return false;
    };
    if spark.len() != planned.len() {
        return false;
    }
    let holds = |name: &str| fields.contains(&name.to_lowercase());
    let mut taken = vec![false; planned.len()];
    for (item, position) in select.projection.iter().zip(&positions) {
        if let (SelectItem::UnnamedExpr(_), Some(at)) = (item, *position) {
            taken[at] = planned[at] != spark[at] && !holds(&planned[at]) && holds(&spark[at]);
        }
    }
    let finals: Vec<String> = planned
        .iter()
        .zip(spark)
        .zip(&taken)
        .map(|((planned, spark), taken)| (if *taken { spark } else { planned }).to_lowercase())
        .collect();
    let mut changed = false;
    for (item, position) in select.projection.iter_mut().zip(positions) {
        let Some(at) = position else {
            continue;
        };
        let unique = finals.iter().filter(|name| **name == finals[at]).count() == 1;
        if let SelectItem::UnnamedExpr(expr) = item
            && taken[at]
            && unique
        {
            *item = SelectItem::ExprWithAlias {
                expr: expr.clone(),
                alias: Ident::with_quote('`', spark[at].clone()),
            };
            changed = true;
        }
    }
    changed
}

fn written_names(select: &Select) -> Option<HashSet<String>> {
    select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.to_lowercase()),
            SelectItem::UnnamedExpr(Expr::Identifier(column)) => Some(column.value.to_lowercase()),
            _ => None,
        })
        .collect()
}

fn item_positions(items: &[SelectItem], width: usize) -> Option<Vec<Option<usize>>> {
    let first = items.iter().position(wildcard);
    let last = items.iter().rposition(wildcard);
    let stars = items.iter().filter(|item| wildcard(item)).count();
    if items.len() - stars > width || (first.is_none() && items.len() != width) {
        return None;
    }
    let at = |index: usize| match (first, last) {
        (Some(first), _) if index < first => Some(index),
        (_, Some(last)) if index > last => Some(width + index - items.len()),
        (None, _) => Some(index),
        _ => None,
    };
    Some(
        items
            .iter()
            .enumerate()
            .map(|(index, item)| if wildcard(item) { None } else { at(index) })
            .collect(),
    )
}

fn items_select(query: &mut Query) -> Option<(String, &mut Select)> {
    if let SetExpr::Select(select) = query.body.as_ref()
        && aliasable(select)
    {
        let text = query.to_string();
        let SetExpr::Select(select) = query.body.as_mut() else {
            return None;
        };
        return Some((text, select));
    }
    let index = star_over_cte(query)?;
    let with = query.with.as_mut()?;
    let mut probe = with.cte_tables.get(index)?.query.as_ref().clone();
    if with.recursive || probe.with.is_some() {
        return None;
    }
    if index > 0 {
        let mut prior = with.clone();
        prior.cte_tables.truncate(index);
        probe.with = Some(prior);
    }
    let text = probe.to_string();
    let SetExpr::Select(select) = with.cte_tables.get_mut(index)?.query.body.as_mut() else {
        return None;
    };
    aliasable(select).then_some((text, select))
}

fn aliasable(select: &Select) -> bool {
    select.projection.iter().all(|item| {
        wildcard(item)
            || matches!(
                item,
                SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
            )
    }) && !select.projection.iter().all(wildcard)
}

fn wildcard(item: &SelectItem) -> bool {
    matches!(
        item,
        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
    )
}

fn star_over_cte(query: &Query) -> Option<usize> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let ([SelectItem::Wildcard(options)], [from]) =
        (select.projection.as_slice(), select.from.as_slice())
    else {
        return None;
    };
    if !plain_star(options) || !from.joins.is_empty() {
        return None;
    }
    let TableFactor::Table {
        name, args: None, ..
    } = &from.relation
    else {
        return None;
    };
    let [ObjectNamePart::Identifier(named)] = name.0.as_slice() else {
        return None;
    };
    query.with.as_ref()?.cte_tables.iter().position(|cte| {
        cte.alias.columns.is_empty() && cte.alias.name.value.eq_ignore_ascii_case(&named.value)
    })
}

fn plain_star(options: &WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_none()
        && options.opt_exclude.is_none()
        && options.opt_except.is_none()
        && options.opt_replace.is_none()
        && options.opt_rename.is_none()
        && options.opt_alias.is_none()
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;
    use datafusion::sql::sqlparser::dialect::DatabricksDialect;
    use datafusion::sql::sqlparser::parser::Parser;
    use datafusion::sql::sqlparser::tokenizer::Tokenizer;

    use super::{rewrite_merge_stars, spell_merge_stars};

    const STARRED: &str = "MERGE INTO t USING src AS a ON t.id = a.id AND t.a.y > 150 \
         WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *";

    #[test]
    fn spelled_text_parses_to_the_token_rewrite() {
        let dialect = DatabricksDialect {};
        let spelled = spell_merge_stars(STARRED).expect("spelled");
        let tokens = rewrite_merge_stars(
            &Tokenizer::new(&dialect, STARRED)
                .tokenize()
                .expect("tokens"),
        );
        let from_tokens = Parser::new(&dialect)
            .with_tokens(tokens)
            .parse_statements()
            .expect("token rewrite parses");
        assert_eq!(
            Parser::parse_sql(&dialect, &spelled).expect("spelled parses"),
            from_tokens
        );
        assert!(Parser::parse_sql(&dialect, STARRED).is_err());
    }

    #[test]
    fn a_star_outside_the_merge_forms_is_kept() {
        assert_eq!(spell_merge_stars("SELECT * FROM t"), None);
        assert_eq!(
            spell_merge_stars(
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v * 2"
            ),
            None
        );
        let spelled = spell_merge_stars(
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v * 2)",
        )
        .expect("spelled");
        assert!(spelled.ends_with("VALUES (s.id, s.v * 2)"), "{spelled}");
    }

    #[tokio::test]
    async fn the_text_rules_read_the_statement_with_the_star_forms() {
        let ctx = SessionContext::new();
        let text = crate::normalize::regrouped(&ctx, STARRED)
            .await
            .expect("not refused")
            .expect("rewritten");
        assert!(text.contains("t.a['y'] > 150"), "{text}");
        let refused = crate::normalize::regrouped(
            &ctx,
            "MERGE INTO t2 USING t AS q ON t2.id = q.id WHEN MATCHED THEN UPDATE SET * \
             WHEN NOT MATCHED AND q.x IN ((SELECT y FROM u)) THEN INSERT *",
        )
        .await;
        assert!(refused.is_err());
        let evolving = crate::normalize::regrouped(
            &ctx,
            "MERGE WITH SCHEMA EVOLUTION INTO t USING src AS a ON t.id = a.id AND t.a.y > 150 \
             WHEN MATCHED THEN UPDATE SET *",
        )
        .await
        .expect("not refused")
        .expect("rewritten");
        assert!(
            evolving.starts_with("MERGE WITH SCHEMA EVOLUTION INTO t "),
            "{evolving}"
        );
        assert!(evolving.contains("t.a['y'] > 150"), "{evolving}");
    }
}
