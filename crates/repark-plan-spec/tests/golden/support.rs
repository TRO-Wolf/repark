use repark_plan_spec::{
    BinaryOp, Expr, FilterClause, JoinCondition, JoinKind, Name, Origin, Property, Relation,
    SortItem, UnaryOp, WrittenType,
};
use repark_types::{DataType, Scalar};

pub struct Src {
    text: &'static str,
}

impl Src {
    pub fn new(text: &'static str) -> Self {
        Self { text }
    }

    pub fn all(&self) -> Origin {
        self.span(0, self.text.chars().count())
    }

    fn span(&self, start: usize, length: usize) -> Origin {
        let before: String = self.text.chars().take(start).collect();
        let line = 1 + before.matches('\n').count();
        let column = before
            .rfind('\n')
            .map_or(start, |at| start - before[..=at].chars().count());
        Origin::text(start, start + length.max(1) - 1, line, column)
    }

    fn find(&self, from: usize, fragment: &str) -> usize {
        let chars: Vec<char> = self.text.chars().collect();
        let wanted: Vec<char> = fragment.chars().collect();
        (from..=chars.len().saturating_sub(wanted.len()))
            .find(|at| chars[*at..*at + wanted.len()] == wanted[..])
            .unwrap_or_else(|| panic!("{fragment:?} not in {:?}", self.text))
    }

    pub fn nth(&self, fragment: &str, n: usize) -> Origin {
        let mut at = self.find(0, fragment);
        for _ in 0..n {
            at = self.find(at + 1, fragment);
        }
        self.span(at, fragment.chars().count())
    }

    pub fn at(&self, fragment: &str) -> Origin {
        self.nth(fragment, 0)
    }

    pub fn after(&self, anchor: &str, fragment: &str) -> Origin {
        let start = self.find(0, anchor);
        let at = self.find(start, fragment);
        self.span(at, fragment.chars().count())
    }
}

pub fn col(origin: Origin, parts: &[&str]) -> Expr {
    Expr::column(origin, parts)
}

pub fn int(origin: Origin, value: i32) -> Expr {
    Expr::int(origin, value)
}

pub fn text(origin: Origin, value: &str) -> Expr {
    Expr::string(origin, value)
}

pub fn decimal(origin: Origin, unscaled: i128, precision: u32, scale: u32) -> Expr {
    let decimal = repark_types::DecimalType::new(precision, scale).expect("decimal type");
    let value = repark_types::DecimalValue::new(unscaled, decimal).expect("decimal value");
    Expr::literal(origin, Scalar::Decimal(value))
}

pub fn op(origin: Origin, op: BinaryOp, left: Expr, right: Expr) -> Expr {
    Expr::binary(origin, op, left, right)
}

pub fn not(origin: Origin, operand: Expr) -> Expr {
    Expr::unary(origin, UnaryOp::Not, operand)
}

pub fn call(origin: Origin, name: &str, args: Vec<Expr>) -> Expr {
    Expr::call(origin, &[name], args)
}

pub fn alias(origin: Origin, value: Expr, name: &str) -> Expr {
    Expr::alias(origin, value, name)
}

pub fn spark(data_type: DataType) -> WrittenType {
    WrittenType::Spark(data_type)
}

pub fn table(origin: Origin, parts: &[&str]) -> Relation {
    Relation::table(origin, parts)
}

pub fn aliased(origin: Origin, input: Relation, name: &str) -> Relation {
    Relation::alias(origin, input, name)
}

pub fn select(origin: Origin, input: Relation, items: Vec<Expr>) -> Relation {
    Relation::project(origin, input, items)
}

pub fn filter(origin: Origin, input: Relation, condition: Expr) -> Relation {
    Relation::filter(origin, input, condition, FilterClause::Where)
}

pub fn join(origin: Origin, left: Relation, right: Relation, kind: JoinKind, on: Expr) -> Relation {
    Relation::join(
        origin,
        left,
        right,
        kind,
        JoinCondition::On { condition: on },
    )
}

pub fn sort_item(origin: Origin, value: Expr) -> SortItem {
    SortItem::new(origin, value, None)
}

pub fn property(key: &str, value: Expr) -> Property {
    Property::text(key, value)
}

pub fn name(parts: &[&str]) -> Name {
    Name::of(parts)
}
