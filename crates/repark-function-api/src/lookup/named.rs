use repark_error::{Condition, Error};

use super::{Slot, Written, wrong_count};
use crate::declaration::{Declaration, Signature};
use crate::failure::{invalid, quoted_id, refuse};

fn same(left: &str, right: &str) -> bool {
    left.to_lowercase() == right.to_lowercase()
}

pub(super) fn distance(left: &str, right: &str) -> usize {
    let right: Vec<char> = right.chars().collect();
    let mut row: Vec<usize> = (0..=right.len()).collect();
    for (i, a) in left.chars().enumerate() {
        let mut previous = row.first().copied().unwrap_or_default();
        if let Some(first) = row.first_mut() {
            *first = i + 1;
        }
        for (j, b) in right.iter().enumerate() {
            let above = row.get(j + 1).copied().unwrap_or_default();
            let left_cell = row.get(j).copied().unwrap_or_default();
            let cost = usize::from(a != *b);
            let value = (above + 1).min(left_cell + 1).min(previous + cost);
            previous = above;
            if let Some(cell) = row.get_mut(j + 1) {
                *cell = value;
            }
        }
    }
    row.last().copied().unwrap_or_default()
}

fn java_hash(text: &str) -> u32 {
    text.encode_utf16().fold(0_u32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(u32::from(unit))
    })
}

fn improve(code: u32) -> u32 {
    let mut hash = code.wrapping_add(!(code << 9));
    hash ^= hash >> 14;
    hash = hash.wrapping_add(hash << 4);
    hash ^ (hash >> 10)
}

fn trie_order(items: Vec<(u32, String)>, shift: u32) -> Vec<String> {
    if shift >= 32 {
        return items.into_iter().map(|(_, name)| name).collect();
    }
    let mut groups: Vec<(u32, Vec<(u32, String)>)> = Vec::new();
    for (hash, name) in items {
        let mask = (hash >> shift) & 0x1f;
        match groups.iter_mut().find(|(seen, _)| *seen == mask) {
            Some((_, members)) => members.push((hash, name)),
            None => groups.push((mask, vec![(hash, name)])),
        }
    }
    groups.sort_by_key(|(mask, _)| *mask);
    let mut ordered = Vec::new();
    let mut nodes = Vec::new();
    for (_, members) in groups {
        if members.len() == 1 {
            ordered.extend(members.into_iter().map(|(_, name)| name));
        } else {
            nodes.push(members);
        }
    }
    for members in nodes {
        ordered.extend(trie_order(members, shift + 5));
    }
    ordered
}

pub(super) fn set_order(names: Vec<String>) -> Vec<String> {
    if names.len() <= 4 {
        return names;
    }
    let items = names
        .into_iter()
        .map(|name| (improve(java_hash(&name)), name))
        .collect();
    trie_order(items, 0)
}

fn proposal(argument: &str, signature: &Signature) -> String {
    let names = set_order(
        signature
            .parameters
            .iter()
            .map(|parameter| parameter.name.clone())
            .collect(),
    );
    let mut names: Vec<String> = names.iter().map(|name| quoted_id(name)).collect();
    names.sort_by_key(|name| distance(name, argument));
    names.truncate(3);
    names.join(" ")
}

pub(super) fn rearrange<'a>(
    declaration: &'a Declaration,
    routine: &str,
    arguments: &[Written<'_>],
) -> Result<(&'a Signature, Vec<Slot>), Error> {
    let signature = declaration
        .signatures()
        .first()
        .ok_or_else(|| invalid("a declaration has at least one signature"))?;
    let parameters = &signature.parameters;
    let positional = arguments
        .iter()
        .take_while(|argument| matches!(argument, Written::Positional))
        .count();
    let mut named: Vec<(usize, &str)> = Vec::new();
    for (index, argument) in arguments.iter().enumerate().skip(positional) {
        match argument {
            Written::Named(key) => {
                if named.iter().any(|(_, seen)| same(seen, key)) {
                    return Err(refuse(
                        Condition::DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference,
                        &[
                            ("routineName", quoted_id(routine)),
                            ("parameterName", quoted_id(key)),
                        ],
                    ));
                }
                named.push((index, key));
            }
            Written::Positional => {
                let previous = named.last().map(|(_, key)| *key).unwrap_or_default();
                return Err(refuse(
                    Condition::UnexpectedPositionalArgument,
                    &[
                        ("routineName", quoted_id(routine)),
                        ("parameterName", quoted_id(previous)),
                    ],
                ));
            }
        }
    }
    for (_, key) in &named {
        if !parameters
            .iter()
            .any(|parameter| same(&parameter.name, key))
        {
            return Err(refuse(
                Condition::UnrecognizedParameterName,
                &[
                    ("routineName", quoted_id(routine)),
                    ("argumentName", quoted_id(key)),
                    ("proposal", proposal(key, signature)),
                ],
            ));
        }
        if parameters
            .iter()
            .take(positional)
            .any(|parameter| same(&parameter.name, key))
        {
            return Err(refuse(
                Condition::DuplicateRoutineParameterAssignmentBothPositionalAndNamed,
                &[
                    ("routineName", quoted_id(routine)),
                    ("parameterName", quoted_id(key)),
                ],
            ));
        }
    }
    if parameters.len() < arguments.len() {
        return Err(wrong_count(
            routine,
            &declaration.expected_counts(),
            arguments.len(),
        ));
    }
    let mut slots: Vec<Slot> = (0..positional).map(Slot::Given).collect();
    for (index, parameter) in parameters.iter().enumerate().skip(positional) {
        let given = named
            .iter()
            .find(|(_, key)| same(&parameter.name, key))
            .map(|(at, _)| Slot::Given(*at));
        let slot = match (given, &parameter.default) {
            (Some(slot), _) => slot,
            (None, Some(default)) => Slot::Default(default.clone()),
            (None, None) => {
                return Err(refuse(
                    Condition::RequiredParameterNotFound,
                    &[
                        ("routineName", quoted_id(routine)),
                        ("parameterName", quoted_id(&parameter.name)),
                        ("index", (index - positional).to_string()),
                    ],
                ));
            }
        };
        slots.push(slot);
    }
    Ok((signature, slots))
}
