use repark_function_api::{Expect, Failure};
use repark_types::DataType;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arith {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    IntegralDivide,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Family {
    Arithmetic(Arith),
    Bitwise,
    Comparison,
    Logic,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Result {
    Boolean,
    Same,
    Arith(Arith),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Accepts {
    NumericOrInterval,
    Numeric,
    DoubleOrDecimal,
    LongOrDecimal,
    Integral,
    Boolean,
    Any,
}

pub struct OperatorRow {
    pub name: &'static str,
    pub symbol: &'static str,
    pub family: Family,
    pub accepts: Accepts,
    pub result: Result,
    pub ordered: bool,
    pub equality: bool,
    pub null_safe: bool,
    pub failure: Failure,
    pub cells: &'static [&'static str],
}

impl Accepts {
    #[must_use]
    pub fn expect(self) -> Expect {
        match self {
            Accepts::NumericOrInterval => Expect::OneOf(vec![
                Expect::Numeric,
                Expect::DayTimeInterval,
                Expect::YearMonthInterval,
                Expect::Exact(DataType::CalendarInterval),
            ]),
            Accepts::Numeric => Expect::Numeric,
            Accepts::DoubleOrDecimal => {
                Expect::OneOf(vec![Expect::Exact(DataType::Double), Expect::Decimal])
            }
            Accepts::LongOrDecimal => Expect::OneOf(vec![
                Expect::Exact(DataType::Long),
                Expect::Decimal,
                Expect::YearMonthInterval,
                Expect::DayTimeInterval,
            ]),
            Accepts::Integral => Expect::Integral,
            Accepts::Boolean => Expect::Exact(DataType::Boolean),
            Accepts::Any => Expect::Any,
        }
    }
}

const fn arith(
    name: &'static str,
    symbol: &'static str,
    kind: Arith,
    accepts: Accepts,
    failure: Failure,
    cells: &'static [&'static str],
) -> OperatorRow {
    OperatorRow {
        name,
        symbol,
        family: Family::Arithmetic(kind),
        accepts,
        result: Result::Arith(kind),
        ordered: false,
        equality: false,
        null_safe: false,
        failure,
        cells,
    }
}

const fn compare(
    name: &'static str,
    equality: bool,
    null_safe: bool,
    cells: &'static [&'static str],
) -> OperatorRow {
    OperatorRow {
        name,
        symbol: name,
        family: Family::Comparison,
        accepts: Accepts::Any,
        result: Result::Boolean,
        ordered: true,
        equality,
        null_safe,
        failure: Failure::NEVER,
        cells,
    }
}

const fn bitwise(name: &'static str, cells: &'static [&'static str]) -> OperatorRow {
    OperatorRow {
        name,
        symbol: name,
        family: Family::Bitwise,
        accepts: Accepts::Integral,
        result: Result::Same,
        ordered: false,
        equality: false,
        null_safe: false,
        failure: Failure::NEVER,
        cells,
    }
}

const fn logic(
    name: &'static str,
    symbol: &'static str,
    cells: &'static [&'static str],
) -> OperatorRow {
    OperatorRow {
        name,
        symbol,
        family: Family::Logic,
        accepts: Accepts::Boolean,
        result: Result::Same,
        ordered: false,
        equality: false,
        null_safe: false,
        failure: Failure::NEVER,
        cells,
    }
}

pub static OPERATORS: &[OperatorRow] = &[
    arith(
        "+",
        "+",
        Arith::Add,
        Accepts::NumericOrInterval,
        Failure::WITH_ANSI,
        &["op.add:4,5", "edge.020.ansi"],
    ),
    arith(
        "-",
        "-",
        Arith::Subtract,
        Accepts::NumericOrInterval,
        Failure::WITH_ANSI,
        &["op.subtract:4,5"],
    ),
    arith(
        "*",
        "*",
        Arith::Multiply,
        Accepts::Numeric,
        Failure::WITH_ANSI,
        &["op.multiply:4,5", "edge.027.ansi"],
    ),
    arith(
        "/",
        "/",
        Arith::Divide,
        Accepts::DoubleOrDecimal,
        Failure::WITH_ANSI,
        &["op.divide:4,4", "edge.022.ansi"],
    ),
    arith(
        "%",
        "%",
        Arith::Remainder,
        Accepts::Numeric,
        Failure::WITH_ANSI,
        &["op.remainder:4,4", "edge.024.ansi"],
    ),
    arith(
        "div",
        "div",
        Arith::IntegralDivide,
        Accepts::LongOrDecimal,
        Failure::WITH_ANSI,
        &["op.div:4,5", "edge.023.ansi"],
    ),
    compare("=", true, false, &["op.eq:4,5"]),
    compare("<=>", true, true, &["op.eqnullsafe:4,46"]),
    compare("<", false, false, &["op.lt:4,5"]),
    compare("<=", false, false, &["op.lteq:4,5"]),
    compare(">", false, false, &["op.gt:4,5"]),
    compare(">=", false, false, &["op.gteq:4,5"]),
    bitwise("&", &["op.bitand:4,5"]),
    bitwise("|", &["op.bitor:4,5"]),
    bitwise("^", &["op.bitxor:4,5"]),
    logic("and", "AND", &["op.and:1,46"]),
    logic("or", "OR", &["op.or:1,46"]),
];

#[must_use]
pub fn row(name: &str) -> Option<&'static OperatorRow> {
    OPERATORS.iter().find(|row| row.name == name)
}
