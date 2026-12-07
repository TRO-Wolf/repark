use crate::clause::{Cte, NamedValue, NamedWindow, Property, SortItem};
use crate::expr::{Expr, FunctionCode};
use crate::name::Name;
use crate::origin::Origin;
use crate::payload::Payload;
use crate::statement::Statement;
use crate::text::{Reader, Text, Writer};
use crate::walk::{Visit, Walk};
use crate::written::WrittenType;
use repark_error::Error;
use repark_types::Scalar;

value_enum! {
    pub enum JoinKind {
        Inner,
        Cross,
        LeftOuter,
        RightOuter,
        FullOuter,
        LeftSemi,
        LeftAnti,
    }
}

value_enum! {
    pub enum JoinCondition {
        Absent,
        On { condition: Expr },
        Using { columns: Vec<String> },
        Natural,
    }
}

value_enum! {
    pub enum SetOp {
        Union,
        Intersect,
        Except,
    }
}

value_enum! {
    pub enum FilterClause {
        Where,
        Having,
        Qualify,
    }
}

value_enum! {
    pub enum TimeTravel {
        Version { version: String },
        Timestamp { at: Expr },
    }
}

value_enum! {
    pub enum RepartitionKeys {
        Absent,
        Hash { keys: Vec<Expr> },
        Range { order: Vec<SortItem> },
        Direct { key: Box<Expr> },
    }
}

value_enum! {
    pub enum AsOfDirection {
        Backward,
        Forward,
        Nearest,
    }
}

value_struct! {
    pub struct Fraction {
        stratum: Scalar,
        fraction: f64,
    }
}

value_struct! {
    pub struct Replacement {
        from: Scalar,
        to: Scalar,
    }
}

value_struct! {
    pub struct Rename {
        from: Vec<String>,
        to: String,
    }
}

value_enum! {
    pub enum StatKind {
        Summary { statistics: Vec<String> },
        Crosstab { left: String, right: String },
        Describe { columns: Vec<String> },
        Covariance { left: String, right: String },
        Correlation { left: String, right: String, method: Option<String> },
        ApproxQuantile { columns: Vec<String>, probabilities: Vec<f64>, relative_error: f64 },
        FreqItems { columns: Vec<String>, support: Option<f64> },
        SampleBy { column: Expr, fractions: Vec<Fraction>, seed: Option<i64> },
    }
}

value_enum! {
    pub enum NaKind {
        Fill { columns: Vec<String>, values: Vec<Scalar> },
        Drop { columns: Vec<String>, min_non_nulls: Option<i32> },
        Replace { columns: Vec<String>, replacements: Vec<Replacement> },
    }
}

value_enum! {
    pub enum TextFormat {
        Plain { vertical: bool },
        Html,
    }
}

value_struct! {
    pub struct StateInfo {
        time_mode: String,
        event_time_column: Option<String>,
        output_schema: Option<WrittenType>,
    }
}

value_enum! {
    pub enum DataFormat {
        Csv,
        Json,
    }
}

node_kinds! {
    pub enum RelationKind {
        Table { name: Name, options: Vec<Property>, time_travel: Option<TimeTravel>, streaming: bool },
        Source {
            format: Option<String>,
            schema: Option<WrittenType>,
            options: Vec<Property>,
            paths: Vec<String>,
            predicates: Vec<String>,
            streaming: bool,
        },
        Values { rows: Vec<Vec<Expr>>, columns: Vec<String> },
        OneRow {},
        Range { start: i64, end: i64, step: i64, partitions: Option<i32> },
        Cached { key: String },
        Function { name: Name, args: Vec<Expr> },
        Project { input: Box<Relation>, items: Vec<Expr> },
        Filter { input: Box<Relation>, condition: Expr, clause: FilterClause },
        Join {
            left: Box<Relation>,
            right: Box<Relation>,
            kind: JoinKind,
            condition: JoinCondition,
            lateral: bool,
        },
        AsOfJoin {
            left: Box<Relation>,
            right: Box<Relation>,
            left_key: Box<Expr>,
            right_key: Box<Expr>,
            condition: JoinCondition,
            kind: JoinKind,
            tolerance: Option<Box<Expr>>,
            allow_exact_matches: bool,
            direction: AsOfDirection,
        },
        Aggregate { input: Box<Relation>, grouping: Vec<Expr>, items: Vec<Expr> },
        Pivot {
            input: Box<Relation>,
            grouping: Option<Vec<Expr>>,
            column: Expr,
            values: Vec<Expr>,
            aggregates: Vec<Expr>,
        },
        Unpivot {
            input: Box<Relation>,
            ids: Option<Vec<Expr>>,
            values: Option<Vec<Vec<Expr>>>,
            aliases: Vec<Option<String>>,
            variable_column: String,
            value_columns: Vec<String>,
        },
        Sort { input: Box<Relation>, order: Vec<SortItem>, global: bool },
        Limit { input: Box<Relation>, count: Option<Expr> },
        Offset { input: Box<Relation>, count: Expr },
        Tail { input: Box<Relation>, count: Expr },
        SetOperation {
            left: Box<Relation>,
            right: Box<Relation>,
            op: SetOp,
            all: bool,
            by_name: bool,
            allow_missing: bool,
        },
        Distinct { input: Box<Relation>, columns: Option<Vec<Vec<String>>>, within_watermark: bool },
        Alias { input: Box<Relation>, name: String, columns: Vec<String>, qualifier: Vec<String> },
        With { input: Box<Relation>, ctes: Vec<Cte>, recursive: bool },
        WindowDefinitions { input: Box<Relation>, windows: Vec<NamedWindow> },
        Sample {
            input: Box<Relation>,
            lower: f64,
            upper: f64,
            with_replacement: bool,
            seed: Option<i64>,
            deterministic_order: bool,
        },
        Generate {
            input: Box<Relation>,
            generator: Expr,
            outer: bool,
            alias: Option<String>,
            columns: Vec<String>,
        },
        Hint { input: Box<Relation>, name: String, parameters: Vec<Expr> },
        Repartition {
            input: Box<Relation>,
            partitions: Option<i32>,
            keys: RepartitionKeys,
            shuffle: bool,
        },
        WithColumns { input: Box<Relation>, columns: Vec<Expr> },
        RenameColumns { input: Box<Relation>, renames: Vec<Rename> },
        DropColumns { input: Box<Relation>, columns: Vec<Expr> },
        ToColumns { input: Box<Relation>, names: Vec<String> },
        ToSchema { input: Box<Relation>, schema: WrittenType },
        Statistic { input: Box<Relation>, kind: StatKind },
        NaFunction { input: Box<Relation>, kind: NaKind },
        ShowText { input: Box<Relation>, rows: i32, truncate: i32, format: TextFormat },
        Observe { input: Box<Relation>, name: String, metrics: Vec<Expr> },
        ParseData {
            input: Box<Relation>,
            format: DataFormat,
            schema: Option<WrittenType>,
            options: Vec<Property>,
        },
        Transpose { input: Box<Relation>, index: Vec<Expr> },
        Parameterized { input: Box<Relation>, named: Vec<NamedValue>, positional: Vec<Expr> },
        Command { statement: Box<Statement> },
        MapPartitions {
            input: Box<Relation>,
            function: Box<Expr>,
            barrier: Option<bool>,
            profile_id: Option<i32>,
        },
        GroupMap {
            input: Box<Relation>,
            grouping: Vec<Expr>,
            function: Box<Expr>,
            sorting: Vec<Expr>,
            initial: Option<Box<Relation>>,
            initial_grouping: Vec<Expr>,
            with_state: Option<bool>,
            output_mode: Option<String>,
            timeout: Option<String>,
            state_schema: Option<WrittenType>,
            state_info: Option<StateInfo>,
        },
        CoGroupMap {
            input: Box<Relation>,
            input_grouping: Vec<Expr>,
            other: Box<Relation>,
            other_grouping: Vec<Expr>,
            function: Box<Expr>,
            input_sorting: Vec<Expr>,
            other_sorting: Vec<Expr>,
        },
        ApplyWithState {
            input: Box<Relation>,
            grouping: Vec<Expr>,
            function: Box<Expr>,
            output_schema: WrittenType,
            state_schema: WrittenType,
            output_mode: String,
            timeout: String,
        },
        InlineTableFunction {
            name: String,
            code: FunctionCode,
            args: Vec<Expr>,
            deterministic: bool,
        },
        InlineDataSource { name: String, command: Payload, version: String },
        WithWatermark { input: Box<Relation>, event_time: String, delay: String },
        PipeOperator { input: Box<Relation> },
    }
}

pub struct Relation {
    pub origin: Origin,
    pub plan_id: Option<i64>,
    pub kind: RelationKind,
}

repark_error::deep_struct!(Relation {
    origin,
    plan_id,
    kind
});

impl Relation {
    #[must_use]
    pub fn new(origin: Origin, kind: RelationKind) -> Self {
        Self {
            origin,
            plan_id: None,
            kind,
        }
    }

    #[must_use]
    pub fn with_plan_id(mut self, plan_id: i64) -> Self {
        self.plan_id = Some(plan_id);
        self
    }

    #[must_use]
    pub fn to_text(&self) -> String {
        crate::text::print_value(self)
    }

    pub fn from_text(text: &str) -> Result<Self, Error> {
        crate::text::read_value(text)
    }
}

impl Text for Relation {
    const MAX_DEPTH: usize = crate::text::MAX_PLAN_DEPTH;

    fn write(&self, w: &mut Writer) {
        self.kind.write_node(w, &self.origin, self.plan_id);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let (origin, plan_id, kind) = RelationKind::read_node(r)?;
        Ok(Self {
            origin,
            plan_id,
            kind,
        })
    }
}

impl Walk for Relation {
    fn step<'a>(&'a self, f: &mut dyn FnMut(Visit<'a>), pending: &mut Vec<&'a dyn Walk>) {
        f(Visit::Relation(self));
        pending.push(&self.kind);
    }
}
