use super::{Gen, MAX_DEPTH};
use crate::clause::{Cte, NamedValue, NamedWindow};
use crate::name::Name;
use crate::payload::Payload;
use crate::relation::{
    AsOfDirection, DataFormat, FilterClause, Fraction, JoinCondition, JoinKind, NaKind, Relation,
    RelationKind, Rename, RepartitionKeys, Replacement, SetOp, StatKind, StateInfo, TextFormat,
    TimeTravel,
};

impl Gen {
    pub(super) fn brel(&mut self, depth: usize) -> Box<Relation> {
        Box::new(self.relation(depth + 1, None))
    }

    pub(super) fn join_condition(&mut self, depth: usize) -> JoinCondition {
        let condition = match self.turn("condition5", 4) {
            0 => JoinCondition::Absent,
            1 => JoinCondition::On {
                condition: self.expr(depth + 1, None),
            },
            2 => JoinCondition::Using {
                columns: self.parts(),
            },
            _ => JoinCondition::Natural,
        };
        self.note("JoinCondition", condition)
    }

    pub(super) fn join_kind(&mut self) -> JoinKind {
        self.pick(
            "JoinKind",
            &[
                JoinKind::Inner,
                JoinKind::Cross,
                JoinKind::LeftOuter,
                JoinKind::RightOuter,
                JoinKind::FullOuter,
                JoinKind::LeftSemi,
                JoinKind::LeftAnti,
            ],
        )
    }

    pub(crate) fn relation(&mut self, depth: usize, forced: Option<usize>) -> Relation {
        let leaf = depth >= MAX_DEPTH;
        let choice = forced.unwrap_or_else(|| if leaf { self.below(5) } else { self.below(49) });
        let kind = self.relation_kind(depth, choice);
        self.mark("RelationKind", kind.tag());
        let mut relation = Relation::new(self.origin(), kind);
        if self.below(4) == 0 {
            relation.plan_id = Some(self.int());
        }
        relation
    }

    pub(super) fn time_travel(&mut self, depth: usize) -> Option<TimeTravel> {
        match self.below(3) {
            0 => None,
            1 => Some({
                let value = TimeTravel::Version {
                    version: self.word(),
                };
                self.note("TimeTravel", value)
            }),
            _ if depth < MAX_DEPTH => Some({
                let value = TimeTravel::Timestamp {
                    at: self.expr(depth + 1, None),
                };
                self.note("TimeTravel", value)
            }),
            _ => None,
        }
    }

    pub(super) fn stat_kind(&mut self, depth: usize) -> StatKind {
        let kind = match self.turn("kind6", 8) {
            0 => StatKind::Summary {
                statistics: self.words(),
            },
            1 => StatKind::Crosstab {
                left: self.word(),
                right: self.word(),
            },
            2 => StatKind::Describe {
                columns: self.words(),
            },
            3 => StatKind::Covariance {
                left: self.word(),
                right: self.word(),
            },
            4 => StatKind::Correlation {
                left: self.word(),
                right: self.word(),
                method: self.opt_word(),
            },
            5 => StatKind::ApproxQuantile {
                columns: self.words(),
                probabilities: vec![0.5, -0.0],
                relative_error: 0.01,
            },
            6 => StatKind::FreqItems {
                columns: self.words(),
                support: self.flip().then_some(0.25),
            },
            _ => StatKind::SampleBy {
                column: self.expr(depth + 1, None),
                fractions: vec![Fraction {
                    stratum: self.scalar(MAX_DEPTH),
                    fraction: 0.5,
                }],
                seed: self.flip().then(|| self.int()),
            },
        };
        self.note("StatKind", kind)
    }

    pub(super) fn na_kind(&mut self) -> NaKind {
        let kind = match self.turn("kind7", 3) {
            0 => NaKind::Fill {
                columns: self.words(),
                values: vec![self.scalar(MAX_DEPTH)],
            },
            1 => NaKind::Drop {
                columns: self.words(),
                min_non_nulls: self.flip().then(|| self.small()),
            },
            _ => NaKind::Replace {
                columns: self.words(),
                replacements: vec![Replacement {
                    from: self.scalar(MAX_DEPTH),
                    to: self.scalar(MAX_DEPTH),
                }],
            },
        };
        self.note("NaKind", kind)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per kind, so every kind is generated"
    )]
    pub(super) fn relation_kind(&mut self, depth: usize, choice: usize) -> RelationKind {
        let leaf = depth >= MAX_DEPTH;
        match choice {
            0 => RelationKind::Table {
                name: if leaf {
                    Name::Parts(self.parts())
                } else {
                    self.name(depth)
                },
                options: if leaf {
                    Vec::new()
                } else {
                    self.properties(depth)
                },
                time_travel: if leaf { None } else { self.time_travel(depth) },
                streaming: self.flip(),
            },
            1 => RelationKind::OneRow {},
            2 => RelationKind::Range {
                start: self.int(),
                end: self.int(),
                step: self.int(),
                partitions: self.flip().then(|| self.small()),
            },
            3 => RelationKind::Cached { key: self.word() },
            4 => RelationKind::Source {
                format: self.opt_word(),
                schema: self.flip().then(|| self.written(MAX_DEPTH)),
                options: Vec::new(),
                paths: self.words(),
                predicates: self.words(),
                streaming: self.flip(),
            },
            5 => RelationKind::Values {
                rows: (0..=self.below(2)).map(|_| self.exprs(depth)).collect(),
                columns: self.words(),
            },
            6 => RelationKind::Function {
                name: self.name(depth),
                args: self.exprs(depth),
            },
            7 => RelationKind::Project {
                input: self.brel(depth),
                items: self.exprs(depth),
            },
            8 => RelationKind::Filter {
                input: self.brel(depth),
                condition: self.expr(depth + 1, None),
                clause: self.pick(
                    "FilterClause",
                    &[
                        FilterClause::Where,
                        FilterClause::Having,
                        FilterClause::Qualify,
                    ],
                ),
            },
            9 => RelationKind::Join {
                left: self.brel(depth),
                right: self.brel(depth),
                kind: self.join_kind(),
                condition: self.join_condition(depth),
                lateral: self.flip(),
            },
            10 => RelationKind::AsOfJoin {
                left: self.brel(depth),
                right: self.brel(depth),
                left_key: self.bexpr(depth),
                right_key: self.bexpr(depth),
                condition: self.join_condition(depth),
                kind: self.join_kind(),
                tolerance: self.flip().then(|| self.bexpr(depth)),
                allow_exact_matches: self.flip(),
                direction: self.pick(
                    "AsOfDirection",
                    &[
                        AsOfDirection::Backward,
                        AsOfDirection::Forward,
                        AsOfDirection::Nearest,
                    ],
                ),
            },
            11 => RelationKind::Aggregate {
                input: self.brel(depth),
                grouping: self.exprs(depth),
                items: self.exprs(depth),
            },
            12 => RelationKind::Pivot {
                input: self.brel(depth),
                grouping: self.flip().then(|| self.exprs(depth)),
                column: self.expr(depth + 1, None),
                values: self.exprs(depth),
                aggregates: self.exprs(depth),
            },
            13 => RelationKind::Unpivot {
                input: self.brel(depth),
                ids: self.flip().then(|| self.exprs(depth)),
                values: self.flip().then(|| vec![self.exprs(depth)]),
                aliases: vec![self.opt_word(), None],
                variable_column: self.word(),
                value_columns: self.words(),
            },
            14 => RelationKind::Sort {
                input: self.brel(depth),
                order: self.sort_items(depth),
                global: self.flip(),
            },
            15 => RelationKind::Limit {
                input: self.brel(depth),
                count: self.flip().then(|| self.expr(depth + 1, None)),
            },
            16 => RelationKind::Offset {
                input: self.brel(depth),
                count: self.expr(depth + 1, None),
            },
            17 => RelationKind::Tail {
                input: self.brel(depth),
                count: self.expr(depth + 1, None),
            },
            18 => RelationKind::SetOperation {
                left: self.brel(depth),
                right: self.brel(depth),
                op: self.pick("SetOp", &[SetOp::Union, SetOp::Intersect, SetOp::Except]),
                all: self.flip(),
                by_name: self.flip(),
                allow_missing: self.flip(),
            },
            19 => RelationKind::Distinct {
                input: self.brel(depth),
                columns: self.flip().then(|| vec![self.parts()]),
                within_watermark: self.flip(),
            },
            20 => RelationKind::Alias {
                input: self.brel(depth),
                name: self.word(),
                columns: self.words(),
                qualifier: self.words(),
            },
            21 => RelationKind::With {
                input: self.brel(depth),
                ctes: (0..=self.below(1))
                    .map(|_| Cte {
                        origin: self.origin(),
                        name: self.word(),
                        columns: self.words(),
                        query: self.brel(depth),
                        max_level: self.flip().then(|| self.small()),
                    })
                    .collect(),
                recursive: self.flip(),
            },
            22 => RelationKind::WindowDefinitions {
                input: self.brel(depth),
                windows: vec![NamedWindow {
                    origin: self.origin(),
                    name: self.word(),
                    spec: self.window_spec(depth),
                }],
            },
            23 => RelationKind::Sample {
                input: self.brel(depth),
                lower: 0.0,
                upper: 0.1,
                with_replacement: self.flip(),
                seed: self.flip().then(|| self.int()),
                deterministic_order: self.flip(),
            },
            24 => RelationKind::Generate {
                input: self.brel(depth),
                generator: self.expr(depth + 1, None),
                outer: self.flip(),
                alias: self.opt_word(),
                columns: self.words(),
            },
            25 => RelationKind::Hint {
                input: self.brel(depth),
                name: self.word(),
                parameters: self.exprs(depth),
            },
            26 => {
                let keys = match self.turn("keys8", 4) {
                    0 => RepartitionKeys::Absent,
                    1 => RepartitionKeys::Hash {
                        keys: self.exprs(depth),
                    },
                    2 => RepartitionKeys::Range {
                        order: self.sort_items(depth),
                    },
                    _ => RepartitionKeys::Direct {
                        key: self.bexpr(depth),
                    },
                };
                RelationKind::Repartition {
                    input: self.brel(depth),
                    partitions: self.flip().then(|| self.small()),
                    keys: self.note("RepartitionKeys", keys),
                    shuffle: self.flip(),
                }
            }
            27 => RelationKind::WithColumns {
                input: self.brel(depth),
                columns: self.exprs(depth),
            },
            28 => RelationKind::RenameColumns {
                input: self.brel(depth),
                renames: vec![Rename {
                    from: self.parts(),
                    to: self.word(),
                }],
            },
            29 => RelationKind::DropColumns {
                input: self.brel(depth),
                columns: self.exprs(depth),
            },
            30 => RelationKind::ToColumns {
                input: self.brel(depth),
                names: self.words(),
            },
            31 => RelationKind::ToSchema {
                input: self.brel(depth),
                schema: self.written(depth),
            },
            32 => RelationKind::Statistic {
                input: self.brel(depth),
                kind: self.stat_kind(depth),
            },
            33 => RelationKind::NaFunction {
                input: self.brel(depth),
                kind: self.na_kind(),
            },
            34 => {
                let format = if self.flip() {
                    TextFormat::Plain {
                        vertical: self.flip(),
                    }
                } else {
                    TextFormat::Html
                };
                RelationKind::ShowText {
                    input: self.brel(depth),
                    rows: self.small(),
                    truncate: self.small(),
                    format: self.note("TextFormat", format),
                }
            }
            35 => RelationKind::Observe {
                input: self.brel(depth),
                name: self.word(),
                metrics: self.exprs(depth),
            },
            36 => RelationKind::ParseData {
                input: self.brel(depth),
                format: self.pick("DataFormat", &[DataFormat::Csv, DataFormat::Json]),
                schema: self.flip().then(|| self.written(depth)),
                options: self.properties(depth),
            },
            37 => RelationKind::Transpose {
                input: self.brel(depth),
                index: self.exprs(depth),
            },
            38 => RelationKind::Parameterized {
                input: self.brel(depth),
                named: (0..self.below(2))
                    .map(|_| NamedValue {
                        name: self.word(),
                        value: self.expr(depth + 1, None),
                    })
                    .collect(),
                positional: self.exprs(depth),
            },
            39 => RelationKind::Command {
                statement: Box::new(self.statement(depth + 1, None)),
            },
            40 => RelationKind::MapPartitions {
                input: self.brel(depth),
                function: self.bexpr(depth),
                barrier: self.flip().then(|| self.flip()),
                profile_id: self.flip().then(|| self.small()),
            },
            41 => RelationKind::GroupMap {
                input: self.brel(depth),
                grouping: self.exprs(depth),
                function: self.bexpr(depth),
                sorting: self.exprs(depth),
                initial: self.flip().then(|| self.brel(depth)),
                initial_grouping: self.exprs(depth),
                with_state: self.flip().then(|| self.flip()),
                output_mode: self.opt_word(),
                timeout: self.opt_word(),
                state_schema: self.flip().then(|| self.written(depth)),
                state_info: self.flip().then(|| StateInfo {
                    time_mode: self.word(),
                    event_time_column: self.opt_word(),
                    output_schema: None,
                }),
            },
            42 => RelationKind::CoGroupMap {
                input: self.brel(depth),
                input_grouping: self.exprs(depth),
                other: self.brel(depth),
                other_grouping: self.exprs(depth),
                function: self.bexpr(depth),
                input_sorting: self.exprs(depth),
                other_sorting: self.exprs(depth),
            },
            43 => RelationKind::ApplyWithState {
                input: self.brel(depth),
                grouping: self.exprs(depth),
                function: self.bexpr(depth),
                output_schema: self.written(depth),
                state_schema: self.written(depth),
                output_mode: self.word(),
                timeout: self.word(),
            },
            44 => RelationKind::InlineTableFunction {
                name: self.word(),
                code: self.function_code(depth),
                args: self.exprs(depth),
                deterministic: self.flip(),
            },
            45 => RelationKind::InlineDataSource {
                name: self.word(),
                command: Payload(vec![1, 2, 3]),
                version: self.word(),
            },
            46 => RelationKind::WithWatermark {
                input: self.brel(depth),
                event_time: self.word(),
                delay: self.word(),
            },
            47 => RelationKind::PipeOperator {
                input: self.brel(depth),
            },
            _ => RelationKind::Table {
                name: self.name(depth),
                options: self.properties(depth),
                time_travel: self.time_travel(depth),
                streaming: self.flip(),
            },
        }
    }
}
