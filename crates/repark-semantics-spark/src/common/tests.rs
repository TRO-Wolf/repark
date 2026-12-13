use repark_types::{DataType, Field, FieldId};

use super::{Merge, Width, common_counted, counted, tightest, wider, wider_common};

const DEPTHS: [usize; 4] = [32, 64, 128, 256];

const MULTIPLE: usize = 2;

const WIDTHS: [Width; 3] = [Width::Tightest, Width::Wider, Width::WiderWithoutStrings];

fn nested(depth: usize, leaf: DataType) -> DataType {
    let mut built = leaf;
    for level in 0..depth {
        built = match level % 3 {
            0 => DataType::array(built, true),
            1 => DataType::Struct(vec![Field::new("a", built, true)]),
            _ => DataType::map(DataType::Integer, built, true),
        };
    }
    built
}

fn leaves() -> Vec<(DataType, DataType)> {
    vec![
        (DataType::Integer, DataType::Long),
        (
            DataType::decimal(10, 2).unwrap(),
            DataType::decimal(5, 3).unwrap(),
        ),
        (DataType::string(), DataType::Integer),
    ]
}

fn visits(left: &DataType, right: &DataType, merge: Merge) -> Vec<(String, usize)> {
    let mut found = vec![(
        "tightest".to_string(),
        counted(left, right, Width::Tightest, merge).1,
    )];
    for width in WIDTHS {
        found.push((
            format!("wider {width:?}"),
            counted(left, right, width, merge).1,
        ));
        let types = [left.clone(), right.clone()];
        found.push((
            format!("wider_common {width:?}"),
            common_counted(&types, width, merge).1,
        ));
    }
    found
}

#[test]
fn the_common_type_visits_a_fixed_multiple_of_the_depth() {
    for depth in DEPTHS {
        for (a, b) in leaves() {
            let (left, right) = (nested(depth, a.clone()), nested(depth, b.clone()));
            for ansi in [true, false] {
                for (entry, count) in visits(&left, &right, Merge::new(ansi, false)) {
                    eprintln!("depth {depth} {a:?}/{b:?} ansi {ansi}: {entry} visits {count}");
                    assert!(
                        count > depth && count <= MULTIPLE * depth,
                        "{entry} at depth {depth} over {a:?}/{b:?}: {count} visits"
                    );
                }
            }
        }
    }
}

#[test]
fn the_counted_answers_are_the_public_answers() {
    for (a, b) in leaves() {
        let (left, right) = (nested(32, a), nested(32, b));
        for ansi in [true, false] {
            let merge = Merge::new(ansi, false);
            assert_eq!(
                counted(&left, &right, Width::Tightest, merge).0,
                tightest(&left, &right, merge)
            );
            for width in WIDTHS {
                let types = [left.clone(), right.clone()];
                assert_eq!(
                    counted(&left, &right, width, merge).0,
                    wider(&left, &right, width, merge)
                );
                assert_eq!(
                    common_counted(&types, width, merge).0,
                    wider_common(&types, width, merge)
                );
            }
        }
    }
}

fn described(name: &str, data_type: DataType, id: i32) -> Field {
    Field::new(name, data_type, false)
        .with_comment(format!("about {name}"))
        .with_id(FieldId::new(id))
}

#[test]
fn an_identical_part_keeps_its_field_facts_and_a_rebuilt_level_drops_them() {
    let inner = DataType::Struct(vec![described("p", DataType::Integer, 7)]);
    let outer = |leaf: DataType| {
        DataType::Struct(vec![
            described("x", inner.clone(), 1),
            described("y", leaf, 2),
        ])
    };
    let (left, right) = (outer(DataType::Integer), outer(DataType::Long));
    let rebuilt = DataType::Struct(vec![
        Field::new("x", inner.clone(), false),
        Field::new("y", DataType::Long, false),
    ]);
    for width in WIDTHS {
        let merge = Merge::new(true, false);
        let found = wider(&left, &right, width, merge).unwrap();
        assert!(found.equals_exact(&rebuilt), "{width:?}: {found:?}");
        let same = wider(&left, &left.clone(), width, merge).unwrap();
        assert!(same.equals_exact(&left), "{width:?}: {same:?}");
    }
}

fn one_field(field: Field) -> DataType {
    DataType::Struct(vec![field])
}

#[test]
fn two_parts_that_differ_in_one_field_fact_are_rebuilt_without_the_facts() {
    let merge = Merge::new(true, false);
    let pairs = [
        (
            "name case",
            one_field(described("a", DataType::Integer, 1)),
            one_field(described("A", DataType::Integer, 1)),
            one_field(Field::new("a", DataType::Integer, false)),
        ),
        (
            "nullability",
            one_field(described("a", DataType::Integer, 1)),
            one_field(
                Field::new("a", DataType::Integer, true)
                    .with_comment("about a")
                    .with_id(FieldId::new(1)),
            ),
            one_field(Field::new("a", DataType::Integer, true)),
        ),
        (
            "metadata",
            one_field(described("a", DataType::Integer, 1)),
            one_field(described("a", DataType::Integer, 1).with_comment("other")),
            one_field(Field::new("a", DataType::Integer, false)),
        ),
        (
            "field id",
            one_field(described("a", DataType::Integer, 1)),
            one_field(described("a", DataType::Integer, 2)),
            one_field(Field::new("a", DataType::Integer, false)),
        ),
        (
            "map value nullability",
            DataType::map(DataType::Integer, DataType::Integer, false),
            DataType::map(DataType::Integer, DataType::Integer, true),
            DataType::map(DataType::Integer, DataType::Integer, true),
        ),
    ];
    for (fact, left, right, wanted) in pairs {
        let found = tightest(&left, &right, merge).unwrap();
        assert!(found.equals_exact(&wanted), "{fact} tightest: {found:?}");
        for width in WIDTHS {
            let found = wider(&left, &right, width, merge).unwrap();
            assert!(found.equals_exact(&wanted), "{fact} {width:?}: {found:?}");
        }
    }
}
