use crate::output::{Shape, Subqueried};
use crate::scope::ScopeStack;

pub(crate) fn qualified(shape: &Shape, stack: &ScopeStack) -> Shape {
    let mut out = shape.clone();
    let mut pending = vec![&mut out];
    while let Some(current) = pending.pop() {
        if let Shape::Column(name) = &*current {
            if let Some(path) = qualifier_of(name, stack) {
                *current = Shape::Path(path);
            }
            continue;
        }
        match current {
            Shape::Field { input, .. }
            | Shape::Cast { input, .. }
            | Shape::Collate { input, .. }
            | Shape::Lambda { body: input, .. } => {
                pending.push(input);
            }
            Shape::Element { input, key } => {
                pending.push(input);
                pending.push(key);
            }
            Shape::Call { arguments, .. } | Shape::Subquery(Subqueried::In(arguments, _)) => {
                pending.extend(arguments.iter_mut());
            }
            Shape::Filtered {
                aggregate,
                condition,
            } => {
                pending.push(aggregate);
                pending.push(condition);
            }
            Shape::WithinGroup {
                aggregate, order, ..
            } => {
                pending.push(aggregate);
                pending.extend(order.iter_mut().map(|item| &mut item.value));
            }
            Shape::Case {
                branches,
                otherwise,
            } => {
                for (condition, value) in branches {
                    pending.push(condition);
                    pending.push(value);
                }
                if let Some(value) = otherwise {
                    pending.push(value);
                }
            }
            Shape::Alias(_)
            | Shape::Column(_)
            | Shape::Path(_)
            | Shape::Outer(_)
            | Shape::Expanded(_)
            | Shape::Literal(_)
            | Shape::Variable
            | Shape::Subquery(Subqueried::Scalar(_) | Subqueried::Exists(_)) => {}
        }
    }
    out
}

fn qualifier_of(name: &str, stack: &ScopeStack) -> Option<Vec<String>> {
    let (entry, _) = stack
        .innermost()?
        .columns()
        .find(|(_, column)| column.name.eq_ignore_ascii_case(name))?;
    let qualifier = entry.qualifiers.iter().max_by_key(|parts| parts.len())?;
    let mut path = qualifier.clone();
    path.push(name.to_string());
    Some(path)
}
