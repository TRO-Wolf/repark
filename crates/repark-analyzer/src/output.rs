use repark_function_api::FunctionId;
use repark_plan_logical::{CastKind, Expr};
use repark_types::{Collation, DataType, Scalar};

use crate::rules::{CastForm, Strength};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CollationOrigin {
    Default(Collation),
    Implicit(Collation),
    Indeterminate,
    Explicit(Collation),
    Conflict(Collation, Collation),
}

impl CollationOrigin {
    fn rank(self) -> u8 {
        match self {
            Self::Conflict(_, _) => 0,
            Self::Explicit(_) => 1,
            Self::Indeterminate => 2,
            Self::Implicit(_) => 3,
            Self::Default(_) => 4,
        }
    }

    #[must_use]
    pub fn merge(self, other: Self) -> Self {
        if matches!(self, Self::Conflict(_, _)) {
            return self;
        }
        if matches!(other, Self::Conflict(_, _)) {
            return other;
        }
        let (left, right) = (self.rank(), other.rank());
        if left < right {
            return self;
        }
        if right < left {
            return other;
        }
        match self {
            Self::Explicit(a) => match other {
                Self::Explicit(b) if a != b => Self::Conflict(a, b),
                Self::Explicit(_)
                | Self::Conflict(_, _)
                | Self::Indeterminate
                | Self::Implicit(_)
                | Self::Default(_) => self,
            },
            Self::Implicit(a) => match other {
                Self::Implicit(b) if a != b => Self::Indeterminate,
                Self::Implicit(_)
                | Self::Conflict(_, _)
                | Self::Explicit(_)
                | Self::Indeterminate
                | Self::Default(_) => self,
            },
            Self::Default(a) => match other {
                Self::Default(b) if a != b => Self::Indeterminate,
                Self::Default(_)
                | Self::Conflict(_, _)
                | Self::Explicit(_)
                | Self::Indeterminate
                | Self::Implicit(_) => self,
            },
            Self::Indeterminate | Self::Conflict(_, _) => self,
        }
    }
}

#[derive(Clone)]
pub enum Shape {
    Alias(String),
    Column(String),
    Path(Vec<String>),
    Outer(Vec<String>),
    Expanded(String),
    Field {
        input: Box<Shape>,
        key: String,
    },
    Element {
        input: Box<Shape>,
        key: Box<Shape>,
    },
    Literal(Scalar),
    Call {
        function: FunctionId,
        arguments: Vec<Shape>,
        spelled: Option<String>,
    },
    Filtered {
        aggregate: Box<Shape>,
        condition: Box<Shape>,
    },
    WithinGroup {
        aggregate: Box<Shape>,
        order: Vec<ShapedOrder>,
        style: OrderStyle,
        collation: Option<CollationOrigin>,
    },
    Cast {
        input: Box<Shape>,
        target: DataType,
        form: CastForm,
    },
    Case {
        branches: Vec<(Shape, Shape)>,
        otherwise: Option<Box<Shape>>,
    },
    Collate {
        input: Box<Shape>,
        collation: String,
    },
    Subquery(Subqueried),
    Lambda {
        body: Box<Shape>,
        arity: usize,
    },
    Variable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderStyle {
    Full,
    Direction,
    Inverted,
}

#[derive(Clone)]
pub struct ShapedOrder {
    pub value: Shape,
    pub ascending: bool,
    pub nulls_first: bool,
}

#[derive(Clone)]
pub enum Subqueried {
    Scalar(Vec<String>),
    Exists(Vec<String>),
    In(Vec<Shape>, Vec<String>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShapeKind {
    Alias,
    Column,
    Path,
    Expanded,
    Field,
    Element,
    Literal,
    Call,
    Cast,
    Case,
    Collate,
    Subquery,
    Lambda,
    Variable,
}

pub(crate) fn holds_string(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(found) = pending.pop() {
        match found {
            DataType::String(_) | DataType::Char(_) | DataType::Varchar(_) => return true,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Map { key, value, .. } => {
                pending.push(key);
                pending.push(value);
            }
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
            }
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => {}
        }
    }
    false
}

fn references_text(bound: &Expr) -> bool {
    let mut pending = vec![bound];
    while let Some(expr) = pending.pop() {
        match expr {
            Expr::Column(_)
            | Expr::Outer(_)
            | Expr::Variable(_)
            | Expr::Field(_)
            | Expr::Element(_)
                if holds_string(&expr.data_type()) =>
            {
                return true;
            }
            Expr::Cast(cast) if holds_string(&cast.input.data_type()) => pending.push(&cast.input),
            Expr::Call(call) => pending.extend(call.arguments.iter()),
            Expr::Case(case) => {
                pending.extend(case.branches.iter().map(|when| &when.value));
                pending.extend(case.otherwise.as_deref());
            }
            Expr::Column(_)
            | Expr::Outer(_)
            | Expr::Variable(_)
            | Expr::Field(_)
            | Expr::Element(_)
            | Expr::Cast(_)
            | Expr::Literal(_)
            | Expr::Lambda(_)
            | Expr::Subquery(_) => {}
        }
    }
    false
}

fn collation_of_type(data_type: &DataType) -> Option<Collation> {
    let mut pending = vec![data_type];
    while let Some(found) = pending.pop() {
        match found {
            DataType::String(collation) => return Some(*collation),
            DataType::Array { element, .. } => pending.push(element),
            DataType::Map { key, value, .. } => {
                pending.push(value);
                pending.push(key);
            }
            DataType::Struct(fields) => {
                pending.extend(fields.iter().rev().map(repark_types::Field::data_type));
            }
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => {}
        }
    }
    None
}

fn strength_origin(strength: Strength, data_type: &DataType) -> Option<CollationOrigin> {
    let collation = collation_of_type(data_type)?;
    Some(match strength {
        Strength::Default => CollationOrigin::Default(collation),
        Strength::Implicit => CollationOrigin::Implicit(collation),
        Strength::Explicit => CollationOrigin::Explicit(collation),
    })
}

fn unwrap_implicit_cast(mut expr: &Expr) -> &Expr {
    while let Expr::Cast(cast) = expr {
        if cast.kind == CastKind::Implicit {
            expr = &cast.input;
        } else {
            break;
        }
    }
    expr
}

fn merge_into(acc: &mut Option<CollationOrigin>, next: Option<CollationOrigin>) {
    if let Some(found) = next {
        *acc = Some(match *acc {
            Some(prev) => prev.merge(found),
            None => found,
        });
    }
}

pub(crate) fn expr_collation_origin(shape: &Shape, bound: &Expr) -> Option<CollationOrigin> {
    let root_type = bound.data_type();
    if !holds_string(&root_type) {
        return None;
    }
    let mut acc: Option<CollationOrigin> = None;
    let mut pending = vec![(shape, bound)];
    while let Some((current, expr)) = pending.pop() {
        let data_type = expr.data_type();
        if !holds_string(&data_type) {
            continue;
        }
        match current {
            Shape::WithinGroup { collation, .. } => merge_into(&mut acc, *collation),
            Shape::Filtered { aggregate, .. } => pending.push((aggregate, expr)),
            Shape::Collate { .. } => {
                merge_into(
                    &mut acc,
                    collation_of_type(&data_type).map(CollationOrigin::Explicit),
                );
            }
            Shape::Literal(_) | Shape::Subquery(_) => {
                merge_into(
                    &mut acc,
                    collation_of_type(&data_type).map(CollationOrigin::Default),
                );
            }
            Shape::Cast { .. } => {
                let implicit = matches!(
                    expr,
                    Expr::Cast(cast) if holds_string(&cast.input.data_type())
                );
                let found = collation_of_type(&data_type).map(|c| {
                    if implicit {
                        CollationOrigin::Implicit(c)
                    } else {
                        CollationOrigin::Default(c)
                    }
                });
                merge_into(&mut acc, found);
            }
            Shape::Alias(_)
            | Shape::Column(_)
            | Shape::Path(_)
            | Shape::Outer(_)
            | Shape::Expanded(_)
            | Shape::Field { .. }
            | Shape::Element { .. }
            | Shape::Variable => {
                merge_into(
                    &mut acc,
                    collation_of_type(&data_type).map(CollationOrigin::Implicit),
                );
            }
            Shape::Call { arguments, .. } => {
                if let Expr::Call(call) = unwrap_implicit_cast(expr) {
                    for pair in arguments.iter().zip(&call.arguments).rev() {
                        pending.push(pair);
                    }
                } else {
                    merge_into(
                        &mut acc,
                        strength_origin(current.strength(expr), &data_type),
                    );
                }
            }
            Shape::Case {
                branches,
                otherwise,
            } => {
                if let Expr::Case(case) = unwrap_implicit_cast(expr) {
                    if let (Some(shape_else), Some(expr_else)) =
                        (otherwise.as_deref(), case.otherwise.as_deref())
                    {
                        pending.push((shape_else, expr_else));
                    }
                    for ((_, shape_val), when) in branches.iter().zip(&case.branches).rev() {
                        pending.push((shape_val, &when.value));
                    }
                } else {
                    merge_into(
                        &mut acc,
                        strength_origin(current.strength(expr), &data_type),
                    );
                }
            }
            Shape::Lambda { body, .. } => {
                if let Expr::Lambda(lambda) = unwrap_implicit_cast(expr) {
                    pending.push((body, &lambda.body));
                } else {
                    merge_into(
                        &mut acc,
                        strength_origin(current.strength(expr), &data_type),
                    );
                }
            }
        }
    }
    acc.or_else(|| collation_of_type(&root_type).map(CollationOrigin::Default))
}

impl Shape {
    #[must_use]
    pub(crate) fn has_within_group(&self) -> bool {
        let mut pending = vec![self];
        while let Some(shape) = pending.pop() {
            match shape {
                Shape::WithinGroup { .. } => return true,
                Shape::Filtered { aggregate, .. } => pending.push(aggregate),
                Shape::Call { arguments, .. } => pending.extend(arguments.iter()),
                Shape::Case {
                    branches,
                    otherwise,
                } => {
                    pending.extend(branches.iter().map(|(_, value)| value));
                    pending.extend(otherwise.as_deref());
                }
                Shape::Lambda { body, .. } => pending.push(body),
                Shape::Alias(_)
                | Shape::Column(_)
                | Shape::Path(_)
                | Shape::Outer(_)
                | Shape::Expanded(_)
                | Shape::Field { .. }
                | Shape::Element { .. }
                | Shape::Literal(_)
                | Shape::Cast { .. }
                | Shape::Collate { .. }
                | Shape::Subquery(_)
                | Shape::Variable => {}
            }
        }
        false
    }

    #[must_use]
    pub fn strength(&self, bound: &Expr) -> Strength {
        match self.written_strength() {
            Strength::Implicit if !references_text(bound) => Strength::Default,
            found @ (Strength::Default | Strength::Implicit | Strength::Explicit) => found,
        }
    }

    fn written_strength(&self) -> Strength {
        let mut strongest = Strength::Default;
        let mut pending = vec![self];
        while let Some(shape) = pending.pop() {
            let found = match shape {
                Shape::Collate { .. } => Strength::Explicit,
                Shape::Literal(_) | Shape::Cast { .. } | Shape::Subquery(_) => Strength::Default,
                Shape::Alias(_)
                | Shape::Column(_)
                | Shape::Path(_)
                | Shape::Outer(_)
                | Shape::Expanded(_)
                | Shape::Field { .. }
                | Shape::Element { .. }
                | Shape::Variable => Strength::Implicit,
                Shape::Lambda { body, .. } => {
                    pending.push(body);
                    Strength::Default
                }
                Shape::Call { arguments, .. } => {
                    pending.extend(arguments.iter());
                    Strength::Default
                }
                Shape::Filtered { aggregate, .. } => {
                    pending.push(aggregate);
                    Strength::Default
                }
                Shape::WithinGroup { collation, .. } => match collation {
                    Some(CollationOrigin::Explicit(_) | CollationOrigin::Conflict(_, _)) => {
                        Strength::Explicit
                    }
                    Some(CollationOrigin::Implicit(_) | CollationOrigin::Indeterminate) => {
                        Strength::Implicit
                    }
                    Some(CollationOrigin::Default(_)) | None => Strength::Default,
                },
                Shape::Case {
                    branches,
                    otherwise,
                } => {
                    pending.extend(branches.iter().map(|(_, value)| value));
                    pending.extend(otherwise.as_deref());
                    Strength::Default
                }
            };
            strongest = strongest.max(found);
        }
        strongest
    }

    #[must_use]
    pub fn kind(&self) -> ShapeKind {
        match self {
            Shape::Alias(_) => ShapeKind::Alias,
            Shape::Column(_) | Shape::Outer(_) => ShapeKind::Column,
            Shape::Path(_) => ShapeKind::Path,
            Shape::Expanded(_) => ShapeKind::Expanded,
            Shape::Field { .. } => ShapeKind::Field,
            Shape::Element { .. } => ShapeKind::Element,
            Shape::Literal(_) => ShapeKind::Literal,
            Shape::Call { .. } | Shape::Filtered { .. } | Shape::WithinGroup { .. } => {
                ShapeKind::Call
            }
            Shape::Cast { .. } => ShapeKind::Cast,
            Shape::Case { .. } => ShapeKind::Case,
            Shape::Collate { .. } => ShapeKind::Collate,
            Shape::Subquery(_) => ShapeKind::Subquery,
            Shape::Lambda { .. } => ShapeKind::Lambda,
            Shape::Variable => ShapeKind::Variable,
        }
    }
}

impl ShapeKind {
    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            ShapeKind::Alias => "an alias",
            ShapeKind::Column => "a column",
            ShapeKind::Path => "a field path",
            ShapeKind::Expanded => "a star",
            ShapeKind::Field => "a field by key",
            ShapeKind::Element => "an element",
            ShapeKind::Literal => "a literal",
            ShapeKind::Call => "a call",
            ShapeKind::Cast => "a cast",
            ShapeKind::Case => "a CASE",
            ShapeKind::Collate => "a COLLATE",
            ShapeKind::Subquery => "a subquery",
            ShapeKind::Lambda => "a lambda",
            ShapeKind::Variable => "a lambda variable",
        }
    }
}
