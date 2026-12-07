use repark_function_api::FunctionId;
use repark_types::Scalar;

pub enum Shape {
    Alias(String),
    Column(String),
    Path(Vec<String>),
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
    },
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
}

impl Shape {
    #[must_use]
    pub fn kind(&self) -> ShapeKind {
        match self {
            Shape::Alias(_) => ShapeKind::Alias,
            Shape::Column(_) => ShapeKind::Column,
            Shape::Path(_) => ShapeKind::Path,
            Shape::Expanded(_) => ShapeKind::Expanded,
            Shape::Field { .. } => ShapeKind::Field,
            Shape::Element { .. } => ShapeKind::Element,
            Shape::Literal(_) => ShapeKind::Literal,
            Shape::Call { .. } => ShapeKind::Call,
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
        }
    }
}
