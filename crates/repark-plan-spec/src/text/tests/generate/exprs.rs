use super::{Gen, MAX_DEPTH};
use crate::clause::{NullOrder, PartitionValue, Property, SortDirection, SortItem};
use crate::expr::{
    BinaryOp, CallScope, CastMode, Expr, ExprKind, FrameBound, FrameKind, FunctionCode,
    GroupingKind, LikeKind, NullTreatment, Parameter, Quantifier, UnaryOp, WhenThen, WindowFrame,
    WindowSpec,
};
use crate::name::Name;
use crate::payload::Payload;
use crate::text::Text;

impl Gen {
    pub(super) fn function_code(&mut self, depth: usize) -> FunctionCode {
        let code = match self.turn("function_code", 3) {
            0 => FunctionCode::Python {
                eval_type: self.small(),
                output: self.flip().then(|| self.written(depth)),
                command: Payload(vec![128, 4, 0, 255]),
                version: "3.12".to_string(),
                includes: self.words(),
            },
            1 => FunctionCode::Scala {
                payload: Payload(Vec::new()),
                inputs: vec![self.written(depth)],
                output: self.flip().then(|| self.written(depth)),
                nullable: self.flip(),
                aggregate: self.flip(),
            },
            _ => FunctionCode::Java {
                class_name: self.word(),
                output: self.flip().then(|| self.written(depth)),
                aggregate: self.flip(),
            },
        };
        self.note("FunctionCode", code)
    }

    pub(super) fn exprs(&mut self, depth: usize) -> Vec<Expr> {
        if depth >= MAX_DEPTH {
            return Vec::new();
        }
        (0..self.below(3))
            .map(|_| self.expr(depth + 1, None))
            .collect()
    }

    pub(super) fn bexpr(&mut self, depth: usize) -> Box<Expr> {
        Box::new(self.expr(depth + 1, None))
    }

    pub(super) fn sort_items(&mut self, depth: usize) -> Vec<SortItem> {
        if depth >= MAX_DEPTH {
            return Vec::new();
        }
        (0..self.below(3))
            .map(|_| self.sort_item(depth + 1))
            .collect()
    }

    pub(super) fn sort_item(&mut self, depth: usize) -> SortItem {
        let direction = match self.turn("direction2", 3) {
            0 => None,
            1 => Some(self.note("SortDirection", SortDirection::Ascending)),
            _ => Some(self.note("SortDirection", SortDirection::Descending)),
        };
        let nulls = match self.turn("nulls3", 3) {
            0 => None,
            1 => Some(self.note("NullOrder", NullOrder::NullsFirst)),
            _ => Some(self.note("NullOrder", NullOrder::NullsLast)),
        };
        SortItem {
            origin: self.origin(),
            value: self.expr(depth + 1, None),
            direction,
            nulls,
        }
    }

    pub(super) fn window_spec(&mut self, depth: usize) -> WindowSpec {
        let spec = if self.flip() {
            WindowSpec::Named { name: self.word() }
        } else {
            let frame = self.flip().then(|| {
                let kind = if self.flip() {
                    FrameKind::Rows
                } else {
                    FrameKind::Range
                };
                let kind = self.note("FrameKind", kind);
                let lower = self.frame_bound(depth);
                let upper = self.frame_bound(depth);
                WindowFrame { kind, lower, upper }
            });
            WindowSpec::Inline {
                partition_by: self.exprs(depth),
                order_by: self.sort_items(depth),
                frame,
            }
        };
        self.note("WindowSpec", spec)
    }

    pub(super) fn frame_bound(&mut self, depth: usize) -> FrameBound {
        let bound = match self.turn("bound4", 4) {
            0 => FrameBound::UnboundedPreceding,
            1 => FrameBound::UnboundedFollowing,
            2 => FrameBound::CurrentRow,
            _ => FrameBound::Value {
                offset: self.bexpr(depth),
            },
        };
        self.note("FrameBound", bound)
    }

    pub(super) fn pick<T: Clone + Text>(&mut self, family: &'static str, options: &[T]) -> T {
        let value = options[self.below(options.len())].clone();
        self.note(family, value)
    }

    pub(super) fn properties(&mut self, depth: usize) -> Vec<Property> {
        (0..self.below(3))
            .map(|_| Property {
                key: self.word(),
                value: (depth < MAX_DEPTH && self.flip()).then(|| self.expr(depth + 1, None)),
            })
            .collect()
    }

    pub(super) fn partition(&mut self, depth: usize) -> Vec<PartitionValue> {
        (0..self.below(3))
            .map(|_| PartitionValue {
                column: self.word(),
                value: (depth < MAX_DEPTH && self.flip()).then(|| self.expr(depth + 1, None)),
            })
            .collect()
    }

    pub(crate) fn expr(&mut self, depth: usize, forced: Option<usize>) -> Expr {
        let leaf = depth >= MAX_DEPTH;
        let choice = forced.unwrap_or_else(|| if leaf { self.below(6) } else { self.below(30) });
        let kind = self.expr_kind(depth, choice);
        self.mark("ExprKind", kind.tag());
        Expr::new(self.origin(), kind)
    }

    pub(super) fn unary_op(&mut self) -> UnaryOp {
        self.pick(
            "UnaryOp",
            &[
                UnaryOp::Negate,
                UnaryOp::Plus,
                UnaryOp::Not,
                UnaryOp::BitwiseNot,
                UnaryOp::IsNull,
                UnaryOp::IsNotNull,
                UnaryOp::IsTrue,
                UnaryOp::IsNotTrue,
                UnaryOp::IsFalse,
                UnaryOp::IsNotFalse,
                UnaryOp::IsUnknown,
                UnaryOp::IsNotUnknown,
            ],
        )
    }

    pub(super) fn binary_op(&mut self) -> BinaryOp {
        self.pick(
            "BinaryOp",
            &[
                BinaryOp::Add,
                BinaryOp::Subtract,
                BinaryOp::Multiply,
                BinaryOp::Divide,
                BinaryOp::IntegralDivide,
                BinaryOp::Remainder,
                BinaryOp::BitwiseAnd,
                BinaryOp::BitwiseOr,
                BinaryOp::BitwiseXor,
                BinaryOp::ShiftLeft,
                BinaryOp::ShiftRight,
                BinaryOp::ShiftRightUnsigned,
                BinaryOp::Eq,
                BinaryOp::NullSafeEq,
                BinaryOp::Lt,
                BinaryOp::LtEq,
                BinaryOp::Gt,
                BinaryOp::GtEq,
                BinaryOp::And,
                BinaryOp::Or,
            ],
        )
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per kind, so every kind is generated"
    )]
    pub(super) fn expr_kind(&mut self, depth: usize, choice: usize) -> ExprKind {
        let leaf = depth >= MAX_DEPTH;
        match choice {
            0 => ExprKind::Column {
                name: if leaf {
                    Name::Parts(self.parts())
                } else {
                    self.name(depth)
                },
                plan_id: self.flip().then(|| self.int()),
                metadata: self.flip(),
            },
            1 => ExprKind::Regex {
                pattern: self.word(),
                table: self.opt_word(),
                plan_id: self.flip().then(|| self.int()),
            },
            2 => ExprKind::Star {
                qualifier: self.words(),
                plan_id: self.flip().then(|| self.int()),
                except: (0..self.below(3)).map(|_| self.parts()).collect(),
                replace: self.exprs(depth),
            },
            3 => ExprKind::Literal {
                value: self.scalar(depth),
            },
            4 => {
                let marker = if self.flip() {
                    Parameter::Named { name: self.word() }
                } else {
                    Parameter::Positional {
                        index: u32::try_from(self.below(9)).unwrap_or(0),
                    }
                };
                ExprKind::Parameter {
                    marker: self.note("Parameter", marker),
                }
            }
            5 => ExprKind::LambdaVariable { name: self.parts() },
            6 => ExprKind::Unary {
                op: self.unary_op(),
                operand: self.bexpr(depth),
            },
            7 => ExprKind::Binary {
                op: self.binary_op(),
                left: self.bexpr(depth),
                right: self.bexpr(depth),
            },
            8 => ExprKind::InList {
                value: self.bexpr(depth),
                list: self.exprs(depth),
            },
            9 => ExprKind::InSubquery {
                values: self.exprs(depth),
                query: Box::new(self.relation(depth + 1, None)),
            },
            10 => ExprKind::Exists {
                query: Box::new(self.relation(depth + 1, None)),
            },
            11 => ExprKind::ScalarSubquery {
                query: Box::new(self.relation(depth + 1, None)),
            },
            12 => ExprKind::Like {
                kind: self.pick(
                    "LikeKind",
                    &[LikeKind::Like, LikeKind::ILike, LikeKind::RLike],
                ),
                value: self.bexpr(depth),
                pattern: self.bexpr(depth),
                escape: self.flip().then_some('\\'),
            },
            13 => ExprKind::LikeMulti {
                kind: self.pick("LikeKind", &[LikeKind::Like, LikeKind::ILike]),
                quantifier: self.pick("Quantifier", &[Quantifier::Any, Quantifier::All]),
                negated: self.flip(),
                value: self.bexpr(depth),
                patterns: self.exprs(depth),
            },
            14 => ExprKind::Cast {
                value: self.bexpr(depth),
                to: self.written(depth),
                mode: self.pick(
                    "CastMode",
                    &[
                        CastMode::Default,
                        CastMode::Try,
                        CastMode::Ansi,
                        CastMode::Legacy,
                    ],
                ),
            },
            15 => ExprKind::Call {
                name: self.name(depth),
                args: self.exprs(depth),
                distinct: self.flip(),
                filter: self.flip().then(|| self.bexpr(depth)),
                nulls: self.pick(
                    "NullTreatment",
                    &[
                        NullTreatment::Unspecified,
                        NullTreatment::Ignore,
                        NullTreatment::Respect,
                    ],
                ),
                within_group: self.sort_items(depth),
                scope: self.pick(
                    "CallScope",
                    &[CallScope::Any, CallScope::Builtin, CallScope::Internal],
                ),
            },
            16 => ExprKind::NamedArgument {
                name: self.word(),
                value: self.bexpr(depth),
            },
            17 => ExprKind::Alias {
                value: self.bexpr(depth),
                names: self.parts(),
                metadata: self.metadata(),
            },
            18 => ExprKind::Case {
                branches: (0..=self.below(2))
                    .map(|_| WhenThen {
                        condition: self.expr(depth + 1, None),
                        result: self.expr(depth + 1, None),
                    })
                    .collect(),
                otherwise: self.flip().then(|| self.bexpr(depth)),
            },
            19 => ExprKind::Lambda {
                params: self.parts(),
                body: self.bexpr(depth),
            },
            20 => ExprKind::Window {
                function: self.bexpr(depth),
                spec: self.window_spec(depth),
            },
            21 => ExprKind::Extract {
                value: self.bexpr(depth),
                key: self.bexpr(depth),
            },
            22 => ExprKind::UpdateField {
                value: self.bexpr(depth),
                field: self.parts(),
                new_value: self.flip().then(|| self.bexpr(depth)),
            },
            23 => ExprKind::GroupingSet {
                kind: self.pick(
                    "GroupingKind",
                    &[GroupingKind::Sets, GroupingKind::Rollup, GroupingKind::Cube],
                ),
                sets: (0..=self.below(2)).map(|_| self.exprs(depth)).collect(),
                given: self.exprs(depth),
            },
            24 => ExprKind::TableArgument {
                query: Box::new(self.relation(depth + 1, None)),
                partition_by: self.exprs(depth),
                order_by: self.sort_items(depth),
                single_partition: self.flip(),
            },
            25 => ExprKind::Collate {
                value: self.bexpr(depth),
                collation: self.parts(),
            },
            26 => ExprKind::SemiStructured {
                value: self.bexpr(depth),
                path: self.word(),
            },
            27 => ExprKind::PipeExpression {
                value: self.bexpr(depth),
                aggregate: self.flip(),
                clause: self.word(),
            },
            28 => ExprKind::PipeOrdinal {
                ordinal: self.small(),
            },
            _ => ExprKind::InlineFunction {
                name: self.word(),
                code: Box::new(self.function_code(depth)),
                args: self.exprs(depth),
                deterministic: self.flip(),
                distinct: self.flip(),
            },
        }
    }
}
