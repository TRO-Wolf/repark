use crate::clause::SortItem;
use crate::name::Name;
use crate::origin::Origin;
use crate::payload::Payload;
use crate::relation::Relation;
use crate::text::{Reader, Text, Writer};
use crate::walk::{Visit, Walk};
use crate::written::WrittenType;
use repark_error::Error;
use repark_types::{Metadata, Scalar};

value_enum! {
    pub enum UnaryOp {
        Negate,
        Plus,
        Not,
        BitwiseNot,
        IsNull,
        IsNotNull,
        IsTrue,
        IsNotTrue,
        IsFalse,
        IsNotFalse,
        IsUnknown,
        IsNotUnknown,
    }
}

value_enum! {
    pub enum BinaryOp {
        Add,
        Subtract,
        Multiply,
        Divide,
        IntegralDivide,
        Remainder,
        BitwiseAnd,
        BitwiseOr,
        BitwiseXor,
        ShiftLeft,
        ShiftRight,
        ShiftRightUnsigned,
        Eq,
        NullSafeEq,
        Lt,
        LtEq,
        Gt,
        GtEq,
        And,
        Or,
    }
}

value_enum! {
    pub enum CastMode {
        Default,
        Try,
        Ansi,
        Legacy,
    }
}

value_enum! {
    pub enum CallScope {
        Any,
        Builtin,
        Internal,
    }
}

value_enum! {
    pub enum NullTreatment {
        Unspecified,
        Ignore,
        Respect,
    }
}

value_enum! {
    pub enum LikeKind {
        Like,
        ILike,
        RLike,
    }
}

value_enum! {
    pub enum Quantifier {
        Any,
        All,
    }
}

value_enum! {
    pub enum GroupingKind {
        Sets,
        Rollup,
        Cube,
    }
}

value_enum! {
    pub enum Parameter {
        Named { name: String },
        Positional { index: u32 },
    }
}

value_enum! {
    pub enum FrameKind {
        Rows,
        Range,
    }
}

value_enum! {
    pub enum FrameBound {
        UnboundedPreceding,
        UnboundedFollowing,
        CurrentRow,
        Value { offset: Box<Expr> },
    }
}

value_struct! {
    pub struct WindowFrame {
        kind: FrameKind,
        lower: FrameBound,
        upper: FrameBound,
    }
}

value_enum! {
    pub enum WindowSpec {
        Named { name: String },
        Inline {
            partition_by: Vec<Expr>,
            order_by: Vec<SortItem>,
            frame: Option<WindowFrame>,
        },
    }
}

value_enum! {
    pub enum FunctionCode {
        Python {
            eval_type: i32,
            output: Option<WrittenType>,
            command: Payload,
            version: String,
            includes: Vec<String>,
        },
        Scala {
            payload: Payload,
            inputs: Vec<WrittenType>,
            output: Option<WrittenType>,
            nullable: bool,
            aggregate: bool,
        },
        Java { class_name: String, output: Option<WrittenType>, aggregate: bool },
    }
}

value_struct! {
    pub struct WhenThen {
        condition: Expr,
        result: Expr,
    }
}

node_kinds! {
    pub enum ExprKind {
        Column { name: Name, plan_id: Option<i64>, metadata: bool },
        Regex { pattern: String, table: Option<String>, plan_id: Option<i64> },
        Star {
            qualifier: Vec<String>,
            plan_id: Option<i64>,
            except: Vec<Vec<String>>,
            replace: Vec<Expr>,
        },
        Literal { value: Scalar },
        Parameter { marker: Parameter },
        Unary { op: UnaryOp, operand: Box<Expr> },
        Binary { op: BinaryOp, left: Box<Expr>, right: Box<Expr> },
        InList { value: Box<Expr>, list: Vec<Expr> },
        InSubquery { values: Vec<Expr>, query: Box<Relation> },
        Exists { query: Box<Relation> },
        ScalarSubquery { query: Box<Relation> },
        Like { kind: LikeKind, value: Box<Expr>, pattern: Box<Expr>, escape: Option<char> },
        LikeMulti {
            kind: LikeKind,
            quantifier: Quantifier,
            negated: bool,
            value: Box<Expr>,
            patterns: Vec<Expr>,
        },
        Cast { value: Box<Expr>, to: WrittenType, mode: CastMode },
        Call {
            name: Name,
            args: Vec<Expr>,
            distinct: bool,
            filter: Option<Box<Expr>>,
            nulls: NullTreatment,
            within_group: Vec<SortItem>,
            scope: CallScope,
        },
        NamedArgument { name: String, value: Box<Expr> },
        Alias { value: Box<Expr>, names: Vec<String>, metadata: Metadata },
        Case { branches: Vec<WhenThen>, otherwise: Option<Box<Expr>> },
        Lambda { params: Vec<String>, body: Box<Expr> },
        LambdaVariable { name: Vec<String> },
        Window { function: Box<Expr>, spec: WindowSpec },
        Extract { value: Box<Expr>, key: Box<Expr> },
        UpdateField { value: Box<Expr>, field: Vec<String>, new_value: Option<Box<Expr>> },
        GroupingSet { kind: GroupingKind, sets: Vec<Vec<Expr>>, given: Vec<Expr> },
        TableArgument {
            query: Box<Relation>,
            partition_by: Vec<Expr>,
            order_by: Vec<SortItem>,
            single_partition: bool,
        },
        Collate { value: Box<Expr>, collation: Vec<String> },
        SemiStructured { value: Box<Expr>, path: String },
        InlineFunction {
            name: String,
            code: Box<FunctionCode>,
            args: Vec<Expr>,
            deterministic: bool,
            distinct: bool,
        },
        PipeExpression { value: Box<Expr>, aggregate: bool, clause: String },
        PipeOrdinal { ordinal: i32 },
    }
}

pub struct Expr {
    pub origin: Origin,
    pub kind: ExprKind,
}

repark_error::deep_struct!(Expr { origin, kind });

impl Expr {
    #[must_use]
    pub fn new(origin: Origin, kind: ExprKind) -> Self {
        Self { origin, kind }
    }

    #[must_use]
    pub fn to_text(&self) -> String {
        crate::text::print_value(self)
    }

    pub fn from_text(text: &str) -> Result<Self, Error> {
        crate::text::read_value(text)
    }
}

impl Text for Expr {
    const MAX_DEPTH: usize = crate::text::MAX_PLAN_DEPTH;

    fn write(&self, w: &mut Writer) {
        self.kind.write_node(w, &self.origin, None);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let (origin, plan_id, kind) = ExprKind::read_node(r)?;
        if plan_id.is_some() {
            return Err(r.error("an expression carries no plan id"));
        }
        Ok(Self { origin, kind })
    }
}

impl Walk for Expr {
    fn step<'a>(&'a self, f: &mut dyn FnMut(Visit<'a>), pending: &mut Vec<&'a dyn Walk>) {
        f(Visit::Expr(self));
        pending.push(&self.kind);
    }
}
