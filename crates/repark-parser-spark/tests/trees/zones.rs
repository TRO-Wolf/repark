use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};

use repark_parser_spark::SuppliedRules;
use repark_types::{LocalOffsets, RegionRules, ZoneRules};

const RULES: &str = include_str!("../fixtures/zone_rules.txt");
const DAY: i64 = 86_400;

#[derive(Debug)]
struct Rule {
    month: i64,
    day_indicator: i64,
    weekday: i64,
    second_of_day: i64,
    end_of_day: bool,
    definition: char,
    standard: i32,
    before: i32,
    after: i32,
}

#[derive(Debug, Clone, Copy)]
struct Transition {
    epoch: i64,
    before: i32,
    after: i32,
}

impl Transition {
    fn local_before(self) -> i64 {
        self.epoch + i64::from(self.before)
    }

    fn local_after(self) -> i64 {
        self.epoch + i64::from(self.after)
    }

    fn gap(self) -> bool {
        self.after > self.before
    }
}

#[derive(Debug, Default)]
struct Region {
    initial: i32,
    transitions: Vec<Transition>,
    locals: Vec<i64>,
    rules: Vec<Rule>,
}

#[derive(Debug)]
pub struct Fixture {
    regions: BTreeMap<String, Region>,
    pub short: Vec<(String, String)>,
    pub provenance: String,
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year - era * 400;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

fn year_of(day: i64) -> i64 {
    let z = day + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    yoe + era * 400 + i64::from(month <= 2)
}

fn month_length(year: i64, month: i64) -> i64 {
    let leap = year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0);
    match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

fn weekday(day: i64) -> i64 {
    (day + 3).rem_euclid(7) + 1
}

impl Rule {
    fn transition(&self, year: i64) -> Transition {
        let mut day = if self.day_indicator < 0 {
            let date = days_from_civil(
                year,
                self.month,
                month_length(year, self.month) + 1 + self.day_indicator,
            );
            if self.weekday == 0 {
                date
            } else {
                date - (weekday(date) - self.weekday).rem_euclid(7)
            }
        } else {
            let date = days_from_civil(year, self.month, self.day_indicator);
            if self.weekday == 0 {
                date
            } else {
                date + (self.weekday - weekday(date)).rem_euclid(7)
            }
        };
        if self.end_of_day {
            day += 1;
        }
        let local = day * DAY + self.second_of_day;
        let shift = match self.definition {
            'U' => i64::from(self.before),
            'S' => i64::from(self.before) - i64::from(self.standard),
            _ => 0,
        };
        Transition {
            epoch: local + shift - i64::from(self.before),
            before: self.before,
            after: self.after,
        }
    }
}

fn java_search(sorted: &[i64], key: i64) -> Result<usize, usize> {
    let (mut low, mut high) = (0usize, sorted.len());
    while low < high {
        let mid = (low + high - 1) / 2;
        match sorted[mid].cmp(&key) {
            Ordering::Less => low = mid + 1,
            Ordering::Greater => high = mid,
            Ordering::Equal => return Ok(mid),
        }
    }
    Err(low)
}

impl Region {
    fn wall(&self, index: usize) -> i32 {
        if index == 0 {
            self.initial
        } else {
            self.transitions[index - 1].after
        }
    }

    fn year_transitions(&self, year: i64) -> Vec<Transition> {
        self.rules
            .iter()
            .map(|rule| rule.transition(year))
            .collect()
    }

    fn info(at: i64, transition: Transition) -> LocalOffsets {
        if transition.gap() {
            if at < transition.local_before() {
                LocalOffsets::Single(transition.before)
            } else if at < transition.local_after() {
                LocalOffsets::Gap {
                    before: transition.before,
                    after: transition.after,
                }
            } else {
                LocalOffsets::Single(transition.after)
            }
        } else if at >= transition.local_before() {
            LocalOffsets::Single(transition.after)
        } else if at < transition.local_after() {
            LocalOffsets::Single(transition.before)
        } else {
            LocalOffsets::Overlap {
                before: transition.before,
                after: transition.after,
            }
        }
    }
}

impl RegionRules for Region {
    fn offset_at(&self, epoch_second: i64) -> i32 {
        let Some(last) = self.transitions.last() else {
            return self.initial;
        };
        if !self.rules.is_empty() && epoch_second > last.epoch {
            let year = year_of((epoch_second + i64::from(last.after)).div_euclid(DAY));
            let year_transitions = self.year_transitions(year);
            for transition in &year_transitions {
                if epoch_second < transition.epoch {
                    return transition.before;
                }
            }
            return year_transitions
                .last()
                .map_or(last.after, |found| found.after);
        }
        let epochs: Vec<i64> = self.transitions.iter().map(|found| found.epoch).collect();
        let index = match java_search(&epochs, epoch_second) {
            Ok(found) => found + 1,
            Err(insertion) => insertion,
        };
        self.wall(index)
    }

    fn local_offsets(&self, local_second: i64) -> LocalOffsets {
        if self.transitions.is_empty() {
            return LocalOffsets::Single(self.initial);
        }
        let last_local = *self.locals.last().unwrap_or(&i64::MIN);
        if !self.rules.is_empty() && local_second > last_local {
            let year = year_of(local_second.div_euclid(DAY));
            let mut info = LocalOffsets::Single(self.wall(self.transitions.len()));
            for transition in self.year_transitions(year) {
                info = Region::info(local_second, transition);
                if !matches!(info, LocalOffsets::Single(offset) if offset != transition.before) {
                    return info;
                }
            }
            return info;
        }
        let index = match java_search(&self.locals, local_second) {
            Err(0) => return LocalOffsets::Single(self.initial),
            Err(insertion) => insertion - 1,
            Ok(found)
                if found + 1 < self.locals.len()
                    && self.locals[found] == self.locals[found + 1] =>
            {
                found + 1
            }
            Ok(found) => found,
        };
        if index.is_multiple_of(2) {
            let before = self.wall(index / 2);
            let after = self.wall(index / 2 + 1);
            if after > before {
                LocalOffsets::Gap { before, after }
            } else {
                LocalOffsets::Overlap { before, after }
            }
        } else {
            LocalOffsets::Single(self.wall(index / 2 + 1))
        }
    }
}

impl ZoneRules for Fixture {
    fn region(&self, id: &str) -> Option<&dyn RegionRules> {
        self.regions
            .get(id)
            .map(|region| region as &dyn RegionRules)
    }
}

fn number<T: FromStr>(field: &str) -> T {
    field
        .parse()
        .unwrap_or_else(|_| panic!("a number: {field}"))
}

pub fn fixture() -> Fixture {
    let mut regions = BTreeMap::new();
    let mut short = Vec::new();
    let mut provenance = String::new();
    let mut current: Option<(String, Region)> = None;
    for line in RULES.lines().filter(|line| !line.is_empty()) {
        let fields: Vec<&str> = line.split('\t').collect();
        match fields[0] {
            "provenance" => provenance = fields[1].to_string(),
            "short" => short.push((fields[1].to_string(), fields[2].to_string())),
            "zone" => {
                if let Some((name, region)) = current.take() {
                    regions.insert(name, region);
                }
                current = Some((
                    fields[1].to_string(),
                    Region {
                        initial: number::<i32>(fields[2]),
                        ..Region::default()
                    },
                ));
            }
            "t" => {
                let region = &mut current.as_mut().expect("a zone").1;
                let transition = Transition {
                    epoch: number(fields[1]),
                    before: number::<i32>(fields[2]),
                    after: number::<i32>(fields[3]),
                };
                if transition.gap() {
                    region.locals.push(transition.local_before());
                    region.locals.push(transition.local_after());
                } else {
                    region.locals.push(transition.local_after());
                    region.locals.push(transition.local_before());
                }
                region.transitions.push(transition);
            }
            "r" => {
                let region = &mut current.as_mut().expect("a zone").1;
                region.rules.push(Rule {
                    month: number(fields[1]),
                    day_indicator: number(fields[2]),
                    weekday: number(fields[3]),
                    second_of_day: number(fields[4]),
                    end_of_day: fields[5] == "1",
                    definition: fields[6].chars().next().unwrap_or('W'),
                    standard: number::<i32>(fields[7]),
                    before: number::<i32>(fields[8]),
                    after: number::<i32>(fields[9]),
                });
            }
            other => panic!("unknown rules line {other}"),
        }
    }
    if let Some((name, region)) = current.take() {
        regions.insert(name, region);
    }
    Fixture {
        regions,
        short,
        provenance,
    }
}

pub fn supplied() -> SuppliedRules {
    static RULES: OnceLock<SuppliedRules> = OnceLock::new();
    RULES
        .get_or_init(|| SuppliedRules::new(Arc::new(fixture())))
        .clone()
}
