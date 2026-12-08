use std::cell::RefCell;
use std::collections::BTreeMap;

use repark_function_api::{Coercion, CommonKind, Converted, Expect, Mode, Site};
use repark_types::DataType;

use crate::support::{Table, ty};
use crate::typetext::print_type;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Learned {
    Cast(String),
    NullLiteral,
}

type ImplicitKey = (String, String, String, bool);
type CommonKey = (Vec<String>, String, bool);

#[derive(Default)]
pub struct Standin {
    pub implicit: BTreeMap<ImplicitKey, Learned>,
    pub common: BTreeMap<CommonKey, Option<String>>,
    pub casts: BTreeMap<(String, String, bool), bool>,
    pub conflicts: Vec<String>,
}

fn ansi(mode: &Mode) -> bool {
    mode.ansi().unwrap_or(true)
}

pub fn default_concrete(expect: &Expect) -> DataType {
    match expect {
        Expect::Exact(data_type) => data_type.clone(),
        Expect::OneOf(choices) => choices.first().map_or(DataType::Null, default_concrete),
        Expect::Numeric | Expect::Fractional | Expect::NumericOrAnsiInterval => DataType::Double,
        Expect::Integral => DataType::Long,
        Expect::Decimal => DataType::decimal(10, 0).unwrap(),
        Expect::String | Expect::Any => DataType::string(),
        Expect::Array => DataType::array(DataType::Null, true),
        Expect::Map => DataType::map(DataType::Null, DataType::Null, true),
        Expect::Struct => DataType::Struct(Vec::new()),
        Expect::YearMonthInterval => ty("[INTERVAL YEAR TO MONTH]"),
        Expect::DayTimeInterval => ty("[INTERVAL DAY TO SECOND]"),
        Expect::AnyTimestamp => DataType::Timestamp,
        Expect::Time => DataType::time(6).unwrap(),
        Expect::Geometry | Expect::Geography => DataType::Binary,
    }
}

impl Standin {
    pub fn with_casts() -> Standin {
        let table = Table::read(include_str!("../fixtures/casts.tsv"));
        let mut standin = Standin::default();
        for row in &table.rows {
            standin.casts.insert(
                (row[0].clone(), row[1].clone(), row[2] == "true"),
                row[3] == "null",
            );
        }
        standin
    }

    fn converted(&self, from: &DataType, target: &str, on: bool) -> Converted {
        let may_be_null = self
            .casts
            .get(&(print_type(from), target.to_string(), on))
            .copied()
            .unwrap_or(false);
        Converted::new(ty(target), may_be_null)
    }

    pub fn learn_implicit(&mut self, key: ImplicitKey, learned: Learned) {
        match self.implicit.get(&key) {
            Some(known) if *known != learned => {
                self.conflicts
                    .push(format!("{key:?}: {known:?} against {learned:?}"));
            }
            Some(_) => {}
            None => {
                self.implicit.insert(key, learned);
            }
        }
    }

    pub fn learn_common(&mut self, key: CommonKey, learned: Option<String>) {
        match self.common.get(&key) {
            Some(known) if *known != learned => {
                self.conflicts
                    .push(format!("{key:?}: {known:?} against {learned:?}"));
            }
            Some(_) => {}
            None => {
                self.common.insert(key, learned);
            }
        }
    }
}

impl Coercion for Standin {
    fn implicit(&self, from: &DataType, to: &Expect, site: Site, mode: &Mode) -> Option<Converted> {
        let key = (
            print_type(from),
            format!("{to:?}"),
            format!("{site:?}"),
            ansi(mode),
        );
        match self.implicit.get(&key) {
            Some(Learned::Cast(target)) => Some(self.converted(from, target, ansi(mode))),
            Some(Learned::NullLiteral) => Some(Converted::null_literal(default_concrete(to))),
            None if *from == DataType::Null => Some(Converted::null_literal(default_concrete(to))),
            None => None,
        }
    }

    fn common(&self, types: &[DataType], kind: CommonKind, mode: &Mode) -> Option<DataType> {
        let key = (
            types.iter().map(print_type).collect(),
            format!("{kind:?}"),
            ansi(mode),
        );
        self.common
            .get(&key)
            .cloned()
            .flatten()
            .map(|text| ty(&text))
    }

    fn may_be_null(&self, from: &DataType, to: &DataType, mode: &Mode) -> bool {
        self.casts
            .get(&(print_type(from), print_type(to), ansi(mode)))
            .copied()
            .unwrap_or(false)
    }
}

pub struct Learner<'a> {
    pub standin: &'a RefCell<Standin>,
    pub output: Option<DataType>,
    pub arguments: Vec<(DataType, String)>,
    pub consumed: RefCell<Vec<bool>>,
}

impl Coercion for Learner<'_> {
    fn implicit(&self, from: &DataType, to: &Expect, site: Site, mode: &Mode) -> Option<Converted> {
        let on = ansi(mode);
        let mut consumed = self.consumed.borrow_mut();
        let index =
            self.arguments
                .iter()
                .enumerate()
                .position(|(index, (data_type, observed))| {
                    data_type == from && !consumed[index] && observed != "-"
                })?;
        consumed[index] = true;
        let observed = &self.arguments[index].1;
        let key = (print_type(from), format!("{to:?}"), format!("{site:?}"), on);
        let mut standin = self.standin.borrow_mut();
        match observed.as_str() {
            "?" if *from == DataType::Null => {
                standin.learn_implicit(key, Learned::NullLiteral);
                Some(Converted::null_literal(default_concrete(to)))
            }
            "?" | "-" => None,
            target => {
                standin.learn_implicit(key, Learned::Cast(target.to_string()));
                Some(standin.converted(from, target, on))
            }
        }
    }

    fn common(&self, types: &[DataType], kind: CommonKind, mode: &Mode) -> Option<DataType> {
        let target = self
            .arguments
            .iter()
            .find_map(|(_, observed)| (observed != "-" && observed != "?").then(|| ty(observed)));
        let common = match target {
            Some(DataType::Array { ref element, .. }) if kind == CommonKind::Tightest => {
                element.as_ref().clone()
            }
            Some(found) => found,
            None => match &self.output {
                Some(output) if kind != CommonKind::Tightest => output.clone(),
                Some(_) | None => types.first()?.clone(),
            },
        };
        let key = (
            types.iter().map(print_type).collect(),
            format!("{kind:?}"),
            ansi(mode),
        );
        self.standin
            .borrow_mut()
            .learn_common(key, Some(print_type(&common)));
        Some(common)
    }

    fn may_be_null(&self, from: &DataType, to: &DataType, mode: &Mode) -> bool {
        self.standin.borrow().may_be_null(from, to, mode)
    }
}
