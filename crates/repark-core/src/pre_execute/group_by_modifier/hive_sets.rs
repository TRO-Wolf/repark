use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{Expr, Function, GroupByWithModifier, Visit, Visitor};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::Token;

use super::{
    Edit, Position, Rules, Shape, Span, Tok, check_element, closing, elements, is, list_start,
    modifier_kind, position, source, span_position, starts_sets, token_at,
};

const GROUPING_ID: [&str; 2] = ["grouping_id", "grouping__id"];
const NESTED: [&str; 2] = ["rollup", "cube"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Listed {
    Unset,
    SetOnly,
    Unordered,
}

impl Listed {
    pub(super) fn shape(self) -> &'static str {
        match self {
            Listed::Unset => {
                "GROUP BY a, b GROUPING SETS (...) with a GROUP BY key that no grouping set names \
                 as written"
            }
            Listed::SetOnly => {
                "GROUP BY a, b GROUPING SETS (...) with two or more grouping set keys outside the \
                 GROUP BY list"
            }
            Listed::Unordered => {
                "GROUP BY a, b GROUPING SETS (...) with grouping_id where no order of the grouping \
                 sets numbers it by the GROUP BY list"
            }
        }
    }
}

struct GroupingId;

impl Visitor for GroupingId {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let found = match expr {
            Expr::Function(function) => named(function, &GROUPING_ID),
            Expr::Identifier(ident) => counts(&ident.value),
            Expr::CompoundIdentifier(idents) => idents.iter().any(|ident| counts(&ident.value)),
            _ => false,
        };
        if found {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

impl Rules<'_> {
    pub(super) fn scanned<V: Visit>(self, node: &V) -> Self {
        Self {
            grouping_id: node.visit(&mut GroupingId).is_break(),
            ..self
        }
    }
}

fn counts(word: &str) -> bool {
    GROUPING_ID
        .iter()
        .any(|name| word.eq_ignore_ascii_case(name))
}

fn named(function: &Function, names: &[&str]) -> bool {
    let written = function.name.to_string();
    let last = written
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .trim_matches(['"', '`']);
    names.iter().any(|name| last.eq_ignore_ascii_case(name))
}

fn plain(expr: &Expr) -> bool {
    let grouping = match expr {
        Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_) | Expr::Tuple(_) => true,
        Expr::Function(function) => named(function, &NESTED),
        _ => false,
    };
    !grouping && position(expr, true) == Position::None
}

fn adds(set: &[usize], seen: usize) -> Option<usize> {
    let mut fresh: Vec<usize> = set.iter().copied().filter(|key| *key >= seen).collect();
    fresh.sort_unstable();
    fresh.dedup();
    fresh
        .iter()
        .zip(seen..)
        .all(|(key, next)| *key == next)
        .then_some(fresh.len())
}

fn placement(indexed: &[Vec<usize>]) -> Option<Vec<usize>> {
    let mut left: Vec<usize> = (0..indexed.len()).collect();
    let mut placed = Vec::with_capacity(indexed.len());
    let mut seen = 0;
    while !left.is_empty() {
        let (at, added) = left
            .iter()
            .enumerate()
            .find_map(|(at, set)| Some((at, adds(indexed.get(*set)?, seen)?)))?;
        placed.push(left.remove(at));
        seen += added;
    }
    Some(placed)
}

fn arrange<'s, T>(
    list: &'s [T],
    sets: &'s [Vec<T>],
    same: impl Fn(&T, &T) -> bool,
    grouping_id: bool,
) -> Result<Vec<Vec<&'s T>>, Shape> {
    let mut keys: Vec<&T> = Vec::with_capacity(list.len() + 1);
    for key in list {
        if !keys.iter().any(|seen| same(seen, key)) {
            keys.push(key);
        }
    }
    let listed = keys.len();
    let mut indexed = Vec::with_capacity(sets.len());
    for set in sets {
        let mut at = Vec::with_capacity(set.len());
        for element in set {
            let index = if let Some(index) = keys.iter().position(|key| same(key, element)) {
                index
            } else {
                keys.push(element);
                keys.len() - 1
            };
            at.push(index);
        }
        indexed.push(at);
    }
    if (0..listed).any(|key| !indexed.iter().flatten().any(|index| *index == key)) {
        return Err(Shape::Listed(Listed::Unset));
    }
    if keys.len() > listed + 1 {
        return Err(Shape::Listed(Listed::SetOnly));
    }
    let order = match placement(&indexed) {
        Some(order) => order,
        None if grouping_id => return Err(Shape::Listed(Listed::Unordered)),
        None => (0..sets.len()).collect(),
    };
    let mut placed = Vec::with_capacity(order.len());
    for set in order {
        let (Some(elements), Some(at)) = (sets.get(set), indexed.get(set)) else {
            return Err(Shape::Unplaced);
        };
        let mut pairs: Vec<(usize, &T)> = at.iter().copied().zip(elements).collect();
        pairs.sort_by_key(|(key, _)| *key);
        placed.push(pairs.into_iter().map(|(_, element)| element).collect());
    }
    Ok(placed)
}

pub(super) fn regroup(
    exprs: &mut Vec<Expr>,
    modifiers: &mut Vec<GroupByWithModifier>,
    rules: Rules<'_>,
) -> ControlFlow<Shape> {
    let [GroupByWithModifier::GroupingSets(Expr::GroupingSets(sets))] = modifiers.as_slice() else {
        return ControlFlow::Break(Shape::ListedSets);
    };
    if !exprs.iter().chain(sets.iter().flatten()).all(plain) {
        return ControlFlow::Break(Shape::ListedSets);
    }
    let regrouped = match arrange(exprs, sets, |left, right| left == right, rules.grouping_id) {
        Ok(placed) => placed
            .into_iter()
            .map(|set| set.into_iter().cloned().collect())
            .collect(),
        Err(shape) => return ControlFlow::Break(shape),
    };
    *exprs = vec![Expr::GroupingSets(regrouped)];
    modifiers.clear();
    ControlFlow::Continue(())
}

fn members(toks: &[Tok], (first, last): Span) -> Result<Vec<Span>, Shape> {
    if !matches!(token_at(toks, first), Some(Token::LParen)) {
        return Ok(vec![(first, last)]);
    }
    if closing(toks, first) != Some(last) {
        return Err(Shape::ListedSets);
    }
    if last == first + 1 {
        return Ok(Vec::new());
    }
    elements(toks, first + 1, last)
}

fn plain_span(toks: &[Tok], (first, last): Span) -> Result<(), Shape> {
    let all = first == last && is(toks, first, Keyword::ALL);
    if all
        || check_element(toks, (first, last)).is_err()
        || span_position(toks, (first, last), true) != Position::None
    {
        return Err(Shape::ListedSets);
    }
    Ok(())
}

fn spelled(toks: &[Tok], (first, last): Span) -> impl Iterator<Item = &Token> {
    toks.get(first..=last)
        .unwrap_or_default()
        .iter()
        .map(|tok| &tok.token)
}

pub(super) fn edit(sql: &str, toks: &[Tok], at: usize) -> Result<Edit, Shape> {
    let first = list_start(toks, at).ok_or(Shape::Unplaced)?;
    let open = at + 2;
    if !matches!(token_at(toks, open), Some(Token::LParen)) {
        return Err(Shape::ListedSets);
    }
    let close = closing(toks, open).ok_or(Shape::Unplaced)?;
    if modifier_kind(toks, close + 1).is_some() || starts_sets(toks, close + 1) {
        return Err(Shape::Twice);
    }
    let list = elements(toks, first, at)?;
    let mut sets = Vec::new();
    for set in elements(toks, open + 1, close)? {
        sets.push(members(toks, set)?);
    }
    for element in list.iter().chain(sets.iter().flatten()) {
        plain_span(toks, *element)?;
    }
    let grouping_id = toks
        .iter()
        .any(|tok| matches!(&tok.token, Token::Word(word) if counts(&word.value)));
    let same = |left: &Span, right: &Span| spelled(toks, *left).eq(spelled(toks, *right));
    let mut rendered = Vec::with_capacity(sets.len());
    for set in arrange(&list, &sets, same, grouping_id)? {
        let mut parts = Vec::with_capacity(set.len());
        for element in set {
            parts.push(source(sql, toks, *element)?);
        }
        rendered.push(format!("({})", parts.join(", ")));
    }
    let start = toks.get(first).ok_or(Shape::Unplaced)?.start;
    let end = toks.get(close).ok_or(Shape::Unplaced)?.end;
    Ok(Edit {
        range: start..end,
        text: format!("GROUPING SETS ({})", rendered.join(", ")),
        substituted: false,
    })
}
