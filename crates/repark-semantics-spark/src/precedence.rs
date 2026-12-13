use repark_analyzer::{EarlyCheck, Precedence, Seat, Standing};
use repark_error::Condition;
use repark_plan_spec::{BinaryOp, CallScope, Expr, ExprKind};

const PROPOSED: usize = 5;

const REGISTERED: &str = include_str!("precedence/registered.txt");

const GENERATED_ALIAS: &str = "__auto_generated_subquery_name";

pub struct SparkPrecedence;

pub static SPARK_PRECEDENCE: SparkPrecedence = SparkPrecedence;

fn quoted(parts: &[String]) -> String {
    let parts: Vec<String> = parts
        .iter()
        .map(|part| format!("`{}`", part.replace('`', "``")))
        .collect();
    parts.join(".")
}

fn units(text: &str) -> Vec<u16> {
    text.encode_utf16().collect()
}

pub(crate) fn distance(left: &str, right: &str) -> usize {
    let right = units(right);
    let mut row: Vec<usize> = (0..=right.len()).collect();
    for (at, unit) in units(left).iter().enumerate() {
        let mut next = Vec::with_capacity(row.len());
        let mut west = at.saturating_add(1);
        next.push(west);
        for (other, (diagonal, above)) in right.iter().zip(row.iter().zip(row.iter().skip(1))) {
            let swap = diagonal.saturating_add(usize::from(unit != other));
            west = swap
                .min(above.saturating_add(1))
                .min(west.saturating_add(1));
            next.push(west);
        }
        row = next;
    }
    row.last().copied().unwrap_or_default()
}

fn plain(part: &str) -> bool {
    let mut chars = part.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|rest| rest.is_ascii_alphanumeric() || rest == '_')
}

fn written_sql(written: &[String]) -> String {
    let parts: Vec<String> = written
        .iter()
        .map(|part| {
            if plain(part) {
                part.clone()
            } else {
                quoted(std::slice::from_ref(part))
            }
        })
        .collect();
    parts.join(".")
}

fn identifier(parts: &[String]) -> String {
    match parts {
        [first, rest @ ..] if first == GENERATED_ALIAS && !rest.is_empty() => quoted(rest),
        _ => quoted(parts),
    }
}

fn name_of(parts: &[String]) -> Vec<u16> {
    parts.last().map(|name| units(name)).unwrap_or_default()
}

fn shared(candidates: &[&[String]], dropped: usize) -> bool {
    let mut prefixes = candidates.iter().map(|parts| {
        parts
            .get(..parts.len().saturating_sub(dropped))
            .unwrap_or_default()
    });
    let Some(first) = prefixes.next() else {
        return false;
    };
    prefixes.all(|prefix| prefix == first)
}

fn kept(parts: &[String], keep: Option<usize>) -> &[String] {
    match keep {
        Some(keep) => parts
            .get(parts.len().saturating_sub(keep)..)
            .unwrap_or_default(),
        None => parts,
    }
}

pub(crate) fn similar(written: &[String], candidates: &[Vec<String>]) -> Vec<String> {
    let mut sorted: Vec<&[String]> = candidates.iter().map(Vec::as_slice).collect();
    sorted.sort_by_key(|parts| name_of(parts));
    let keep = if written.len() == 1 && shared(&sorted, 1) {
        Some(1)
    } else if written.len() <= 2 && shared(&sorted, 2) {
        Some(2)
    } else {
        None
    };
    let base = written_sql(written);
    let mut ranked: Vec<(usize, &[String])> = sorted
        .into_iter()
        .map(|parts| {
            let parts = kept(parts, keep);
            (distance(&quoted(parts), &base), parts)
        })
        .collect();
    ranked.sort_by_key(|(far, _)| *far);
    ranked
        .into_iter()
        .take(PROPOSED)
        .map(|(_, parts)| identifier(parts))
        .collect()
}

pub(crate) fn by_name(candidates: &[String]) -> String {
    let mut sorted: Vec<&String> = candidates.iter().collect();
    sorted.sort_by_key(|name| units(name));
    let quoted: Vec<String> = sorted
        .into_iter()
        .map(|name| quoted(std::slice::from_ref(name)))
        .collect();
    quoted.join(", ")
}

impl Precedence for SparkPrecedence {
    fn calls_first(&self) -> bool {
        true
    }

    fn early_check(&self, expr: &Expr) -> EarlyCheck {
        let enclosing = matches!(
            expr.kind,
            ExprKind::Call {
                scope: CallScope::Any,
                ..
            } | ExprKind::InList { .. }
        ) || matches!(
            expr.kind,
            ExprKind::Binary {
                op: BinaryOp::Eq
                    | BinaryOp::NullSafeEq
                    | BinaryOp::Lt
                    | BinaryOp::LtEq
                    | BinaryOp::Gt
                    | BinaryOp::GtEq,
                ..
            }
        );
        let operands = matches!(expr.kind, ExprKind::Alias { .. })
            || matches!(
                expr.kind,
                ExprKind::Binary {
                    op: BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply | BinaryOp::Divide,
                    ..
                }
            );
        if enclosing {
            EarlyCheck::Enclosing
        } else if operands {
            EarlyCheck::Operands
        } else {
            EarlyCheck::None
        }
    }

    fn order_list_checked(&self) -> bool {
        true
    }

    fn registered(&self, name: &str) -> bool {
        let name = name.to_lowercase();
        REGISTERED.lines().any(|known| known == name)
    }

    fn yields(&self, condition: Condition, at: Seat, before: Standing) -> bool {
        let (Standing::Column(seat) | Standing::Call(seat)) = before;
        at == Seat::HavingAggregate
            || (condition == Condition::GroupByPosOutOfRange && seat == Seat::Items)
    }

    fn deferred(&self, condition: Condition) -> bool {
        matches!(
            condition,
            Condition::UnresolvedColumnWithSuggestion
                | Condition::UnresolvedColumnWithoutSuggestion
        )
    }

    fn eager(&self, condition: Condition) -> bool {
        matches!(
            condition,
            Condition::AmbiguousReference
                | Condition::FieldNotFound
                | Condition::OrderByPosOutOfRange
                | Condition::GroupByPosOutOfRange
                | Condition::UnsupportedTimeType
        )
    }

    fn direct_time_call(&self, name: &str) -> bool {
        matches!(
            name.to_ascii_lowercase().as_str(),
            "to_time"
                | "try_to_time"
                | "make_time"
                | "time_diff"
                | "time_trunc"
                | "hour"
                | "minute"
                | "second"
                | "extract"
                | "date_part"
                | "datepart"
        )
    }

    fn references(&self, mut names: Vec<String>) -> Vec<String> {
        names.sort_by_key(|name| units(name));
        names
    }

    fn star_columns(&self, mut names: Vec<String>) -> Vec<String> {
        names.sort_by_key(|name| units(name));
        names
    }

    fn late(&self, condition: Condition) -> bool {
        condition == Condition::NestedAggregateFunction
    }

    fn proposal(&self, written: &[String], candidates: &[Vec<String>]) -> Vec<String> {
        similar(written, candidates)
    }
}

#[cfg(test)]
mod tests;
