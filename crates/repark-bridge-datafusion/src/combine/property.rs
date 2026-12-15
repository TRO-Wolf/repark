use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType as ArrowType, Field, FieldRef, Fields};

use super::targets;

fn listed(item: ArrowType) -> ArrowType {
    ArrowType::List(Arc::new(Field::new("item", item, true)))
}

fn structured(fields: Vec<Field>) -> ArrowType {
    ArrowType::Struct(Fields::from(fields))
}

fn mapped(value: ArrowType) -> ArrowType {
    let entries = Fields::from(vec![
        Field::new("key", ArrowType::Utf8, false),
        Field::new("value", value, true),
    ]);
    ArrowType::Map(
        Arc::new(Field::new("entries", ArrowType::Struct(entries), false)),
        false,
    )
}

fn shapes() -> Vec<ArrowType> {
    let tagged = Field::new("a", ArrowType::Int32, true)
        .with_metadata(HashMap::from([("k".to_string(), "v".to_string())]));
    vec![
        listed(ArrowType::Int32),
        listed(ArrowType::Utf8),
        listed(listed(ArrowType::Int32)),
        listed(structured(vec![Field::new("x", ArrowType::Int32, true)])),
        structured(vec![
            Field::new("a", ArrowType::Int32, true),
            Field::new("b", ArrowType::Utf8, true),
        ]),
        structured(vec![
            Field::new("b", ArrowType::Int32, true),
            Field::new("a", ArrowType::Utf8, true),
        ]),
        structured(vec![
            Field::new("a", ArrowType::Utf8, true),
            Field::new("b", ArrowType::Utf8, true),
        ]),
        structured(vec![tagged, Field::new("b", ArrowType::Utf8, true)]),
        structured(vec![Field::new("a", listed(ArrowType::Int32), true)]),
        mapped(ArrowType::Int32),
        mapped(structured(vec![Field::new("x", ArrowType::Int32, true)])),
    ]
}

fn fields_of(field: &FieldRef, fixed: bool) -> Vec<FieldRef> {
    let flags: &[bool] = if fixed { &[false] } else { &[false, true] };
    variants(field.data_type())
        .into_iter()
        .flat_map(|data_type| {
            flags.iter().map(move |nullable| {
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(data_type.clone())
                        .with_nullable(*nullable),
                )
            })
        })
        .collect()
}

fn variants(data_type: &ArrowType) -> Vec<ArrowType> {
    match data_type {
        ArrowType::List(item) => fields_of(item, false)
            .into_iter()
            .map(ArrowType::List)
            .collect(),
        ArrowType::Map(entries, sorted) => fields_of(entries, true)
            .into_iter()
            .map(|entries| ArrowType::Map(entries, *sorted))
            .collect(),
        ArrowType::Struct(fields) => {
            let keyed = fields.len() == 2 && fields[0].name() == "key";
            let mut out: Vec<Vec<FieldRef>> = vec![Vec::new()];
            for (at, field) in fields.iter().enumerate() {
                let options = fields_of(field, keyed && at == 0);
                out = out
                    .into_iter()
                    .flat_map(|prefix| {
                        options.iter().map(move |one| {
                            let mut next = prefix.clone();
                            next.push(Arc::clone(one));
                            next
                        })
                    })
                    .collect();
            }
            out.into_iter()
                .map(|fields| ArrowType::Struct(Fields::from(fields)))
                .collect()
        }
        _ => vec![data_type.clone()],
    }
}

fn flags(data_type: &ArrowType, out: &mut Vec<bool>) {
    let mut field = |one: &FieldRef| {
        out.push(one.is_nullable());
        flags(one.data_type(), out);
    };
    match data_type {
        ArrowType::List(item) => field(item),
        ArrowType::Map(entries, _) => field(entries),
        ArrowType::Struct(fields) => fields.iter().for_each(field),
        _ => {}
    }
}

fn flag_list(data_type: &ArrowType) -> Vec<bool> {
    let mut out = Vec::new();
    flags(data_type, &mut out);
    out
}

fn skeleton(data_type: &ArrowType) -> ArrowType {
    let field = |one: &FieldRef| {
        Arc::new(
            one.as_ref()
                .clone()
                .with_data_type(skeleton(one.data_type()))
                .with_nullable(true),
        )
    };
    match data_type {
        ArrowType::List(item) => ArrowType::List(field(item)),
        ArrowType::Map(entries, sorted) => ArrowType::Map(field(entries), *sorted),
        ArrowType::Struct(fields) => {
            ArrowType::Struct(fields.iter().map(field).collect::<Fields>())
        }
        _ => data_type.clone(),
    }
}

fn at_least(wide: &[bool], narrow: &[bool]) -> bool {
    wide.len() == narrow.len() && wide.iter().zip(narrow).all(|(w, n)| *w || !*n)
}

fn either(one: &[bool], other: &[bool]) -> Vec<bool> {
    one.iter().zip(other).map(|(a, b)| *a || *b).collect()
}

fn check(members: &[ArrowType], bound: Option<&ArrowType>) -> Vec<String> {
    let found: Vec<Option<ArrowType>> = members.iter().cloned().map(Some).collect();
    let chosen = targets(&found, bound);
    let out: Vec<ArrowType> = members
        .iter()
        .zip(&chosen)
        .map(|(member, target)| target.clone().unwrap_or_else(|| member.clone()))
        .collect();
    let mut wrong = Vec::new();
    let mut note = |what: &str| wrong.push(format!("{what}: {members:?} bound {bound:?}"));
    for (member, result) in members.iter().zip(&out) {
        if skeleton(member) != skeleton(result) {
            note("a name, leaf or metadata moved");
        }
        if !at_least(&flag_list(result), &flag_list(member)) {
            note("a flag was narrowed");
        }
    }
    let same = members
        .windows(2)
        .all(|pair| skeleton(&pair[0]) == skeleton(&pair[1]));
    if !same {
        if chosen.iter().any(Option::is_some) && bound.is_none() {
            note("members of different shapes were cast");
        }
        return wrong;
    }
    if out.windows(2).any(|pair| pair[0] != pair[1]) {
        note("members of one shape differ after the cast");
    }
    let mut expected = members
        .iter()
        .map(flag_list)
        .reduce(|one, other| either(&one, &other))
        .unwrap_or_default();
    if let Some(bound) = bound.filter(|bound| skeleton(bound) == skeleton(&members[0])) {
        let bound_flags = flag_list(bound);
        let below = members
            .iter()
            .all(|member| at_least(&bound_flags, &flag_list(member)));
        if below && out.iter().any(|result| result != bound) {
            note("members at or below the bound flags did not get the bound type");
        }
        expected = either(&expected, &bound_flags);
    }
    if out.iter().any(|result| flag_list(result) != expected) {
        note("the result is not the loosest member flag at each place");
    }
    wrong
}

#[test]
fn every_combined_flag_is_at_least_each_members_and_nothing_but_flags_moves() {
    let shapes = shapes();
    let mut wrong = Vec::new();
    let mut checked = 0_usize;
    for shape in &shapes {
        let all = variants(shape);
        for one in &all {
            for other in &all {
                let members = [one.clone(), other.clone()];
                wrong.extend(check(&members, None));
                for bound in &all {
                    wrong.extend(check(&members, Some(bound)));
                    checked += 1;
                }
            }
        }
        for other_shape in shapes.iter().filter(|other| *other != shape) {
            for one in &all {
                for other in variants(other_shape) {
                    let members = [one.clone(), other];
                    wrong.extend(check(&members, None));
                    wrong.extend(check(&members, Some(one)));
                    checked += 1;
                }
            }
        }
    }
    assert!(checked > 1_000, "{checked}");
    assert!(
        wrong.is_empty(),
        "{}",
        wrong[..wrong.len().min(20)].join("\n")
    );
}
