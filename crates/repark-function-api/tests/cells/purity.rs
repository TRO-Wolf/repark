use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use repark_error::Condition;
use repark_function_api::{Argument, MAX_ARGUMENTS, Mode};
use repark_types::{Collation, DataType, Field, MAX_NESTING, Scalar};

use crate::declare::sample;
use crate::sample::{learned, mode};
use crate::standin::Standin;
use crate::support::Columns;

const CALLS: usize = 200_000;

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound).unwrap()).unwrap()
    }
}

fn nested(depth: usize) -> DataType {
    let mut data_type = DataType::Integer;
    for level in 0..depth {
        data_type = match level % 3 {
            0 => DataType::array(data_type, level % 2 == 0),
            1 => DataType::map(DataType::string(), data_type, true),
            _ => DataType::Struct(vec![Field::new("f", data_type, true)]),
        };
    }
    data_type
}

fn pool() -> Vec<DataType> {
    let mut types: Vec<DataType> = Columns::read().0.into_values().map(|(t, _)| t).collect();
    types.extend([
        DataType::CalendarInterval,
        DataType::Variant,
        DataType::time(3).unwrap(),
        DataType::char(4).unwrap(),
        DataType::varchar(9).unwrap(),
        DataType::String(Collation::from_name("UTF8_LCASE").unwrap()),
        DataType::decimal(38, 0).unwrap(),
        DataType::array(DataType::decimal(7, 3).unwrap(), false),
        DataType::Struct(
            (0..300)
                .map(|i| Field::new(format!("f{i}"), DataType::Long, true))
                .collect(),
        ),
        nested(40),
        nested(MAX_NESTING),
    ]);
    types
}

fn argument(random: &mut Random, types: &[DataType]) -> Argument {
    let data_type = types[random.below(types.len())].clone();
    match random.below(10) {
        0 => Argument::lambda(random.below(4), data_type, random.below(2) == 0),
        1 => Argument::constant(Scalar::Integer(i32::try_from(random.below(7)).unwrap() - 3)),
        2 => Argument::constant(Scalar::Boolean(random.below(2) == 0)),
        3 => Argument::constant(Scalar::Null(data_type)),
        _ => Argument::column(data_type, random.below(2) == 0),
    }
}

fn digest(standin: &Standin, seed: u64) -> (Vec<u64>, usize) {
    let lookup = sample();
    let types = pool();
    let deep = nested(MAX_NESTING + 3);
    let modes: [Mode; 2] = [mode(true), mode(false)];
    let mut random = Random(seed);
    let mut answers = Vec::with_capacity(CALLS);
    let mut refused = 0;
    let per_call = CALLS / (lookup.declarations.len() * 2) + 1;
    for declaration in &lookup.declarations {
        for current in &modes {
            for call in 0..per_call {
                let mut arguments: Vec<Argument> = match (call, random.below(400)) {
                    (0, _) => vec![Argument::column(DataType::Integer, true); MAX_ARGUMENTS + 1],
                    (_, 0) => vec![Argument::column(deep.clone(), true)],
                    (_, 1) => (0..64).map(|_| argument(&mut random, &types)).collect(),
                    _ => {
                        let count = random.below(6);
                        (0..count).map(|_| argument(&mut random, &types)).collect()
                    }
                };
                if call == 1 {
                    arguments.clear();
                }
                let mut hasher = DefaultHasher::new();
                match declaration.bind(&arguments, current, standin) {
                    Ok(signature) => {
                        signature.id().hash(&mut hasher);
                        signature.arguments().len().hash(&mut hasher);
                        format!("{:?}", signature.output()).len().hash(&mut hasher);
                        signature.can_fail().hash(&mut hasher);
                    }
                    Err(refusal) => {
                        refused += 1;
                        assert!(Condition::ALL.contains(&refusal.condition));
                        refusal.condition.hash(&mut hasher);
                        format!("{:?}", refusal.parameters).hash(&mut hasher);
                    }
                }
                answers.push(hasher.finish());
            }
        }
    }
    (answers, refused)
}

#[test]
fn every_sample_rule_is_total_and_pure_over_random_argument_lists() {
    let standin = learned();
    let (first, refused) = digest(&standin, 0x5eed_f5a0_0000_0001);
    assert!(first.len() >= CALLS, "{} calls", first.len());
    assert!(refused > 0 && refused < first.len());
    let (second, again) = digest(&standin, 0x5eed_f5a0_0000_0001);
    assert_eq!(refused, again);
    assert!(first == second, "a second run gave other answers");
}
