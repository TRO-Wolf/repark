use crate::clause::{ColumnPosition, MergeAction, MergeWhen, NullOrder, SortDirection};
use crate::ddl::{
    AlterNamespaceAction, AlterTableAction, AlterViewAction, AnalyzeColumns, ColumnChange,
    ConfigAction, CreateMode, DataAccess, DescribeTarget, DropObject, ExplainMode, FunctionBody,
    FunctionReturns, FunctionScope, InsertMode, InsertTarget, ObjectKind, RefKind, RefreshTarget,
    SaveMode, SchemaBinding, ShowWhat, SqlBody, UseKind, ViewBody, ViewKind, WriteDistribution,
    WriteTarget,
};
use crate::expr::{
    BinaryOp, CallScope, CastMode, ExprKind, FrameBound, FrameKind, FunctionCode, GroupingKind,
    LikeKind, NullTreatment, Parameter, Quantifier, UnaryOp, WindowSpec,
};
use crate::name::Name;
use crate::origin::Origin;
use crate::relation::{
    AsOfDirection, DataFormat, FilterClause, JoinCondition, JoinKind, NaKind, RelationKind,
    RepartitionKeys, SetOp, StatKind, TextFormat, TimeTravel,
};
use crate::statement::StatementKind;
use crate::text::{Text, print_value};
use std::collections::{BTreeMap, BTreeSet};

mod exprs;
mod relations;
mod statements;
mod values;

pub(crate) const MAX_DEPTH: usize = 4;

const WORDS: [&str; 9] = [
    "a",
    "Col_1",
    "with space",
    "quote\"d",
    "tab\tand\nline",
    "Zürich",
    "",
    "back\\slash",
    "ctl\u{1}",
];

pub(crate) fn first_atom(text: &str) -> String {
    text.trim_start_matches('(')
        .split(|c: char| c.is_whitespace() || c == ')')
        .next()
        .unwrap_or_default()
        .to_string()
}

pub(crate) struct Gen {
    state: u64,
    turns: BTreeMap<&'static str, usize>,
    field_ids: bool,
    pub(crate) seen: BTreeMap<&'static str, BTreeSet<String>>,
}

impl Gen {
    pub(crate) fn new(seed: u64) -> Self {
        Self {
            state: seed,
            turns: BTreeMap::new(),
            field_ids: true,
            seen: BTreeMap::new(),
        }
    }

    fn turn(&mut self, key: &'static str, n: usize) -> usize {
        let count = self.turns.entry(key).or_insert(0);
        let value = *count % n;
        *count += 1;
        value
    }

    fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub(crate) fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(n.max(1)).unwrap_or(1)).unwrap_or(0)
    }

    fn flip(&mut self) -> bool {
        self.next() & 1 == 1
    }

    fn int(&mut self) -> i64 {
        match self.below(4) {
            0 => i64::MIN,
            1 => i64::MAX,
            2 => -7,
            _ => i64::try_from(self.next() % 100_000).unwrap_or(0),
        }
    }

    fn small(&mut self) -> i32 {
        i32::try_from(self.below(1000)).unwrap_or(0) - 5
    }

    fn word(&mut self) -> String {
        WORDS[self.below(WORDS.len())].to_string()
    }

    fn words(&mut self) -> Vec<String> {
        (0..self.below(3)).map(|_| self.word()).collect()
    }

    fn parts(&mut self) -> Vec<String> {
        (0..=self.below(4)).map(|_| self.word()).collect()
    }

    fn opt_word(&mut self) -> Option<String> {
        self.flip().then(|| self.word())
    }

    fn note<T: Text>(&mut self, family: &'static str, value: T) -> T {
        let tag = first_atom(&print_value(&value).expect("a stored text"));
        self.seen.entry(family).or_default().insert(tag);
        value
    }

    fn mark(&mut self, family: &'static str, tag: &str) {
        self.seen.entry(family).or_default().insert(tag.to_string());
    }

    pub(crate) fn origin(&mut self) -> Origin {
        if self.below(5) == 0 {
            self.mark("Origin", "Call");
            return Origin::call(self.word(), format!("app.py:{}", self.below(400)));
        }
        self.mark("Origin", "Text");
        let start = self.below(5000);
        Origin::text(
            start,
            start + self.below(80),
            1 + self.below(30),
            self.below(120),
        )
    }

    fn name(&mut self, depth: usize) -> Name {
        if depth < MAX_DEPTH && self.below(6) == 0 {
            self.mark("Name", "Computed");
            return Name::Computed(Box::new(self.expr(depth + 1, None)));
        }
        self.mark("Name", "Parts");
        Name::Parts(self.parts())
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "one arm per kind, so every kind is generated"
)]
pub(crate) fn families() -> Vec<(&'static str, &'static [&'static str])> {
    vec![
        ("ExprKind", ExprKind::VARIANTS),
        ("RelationKind", RelationKind::VARIANTS),
        ("StatementKind", StatementKind::VARIANTS),
        ("UnaryOp", UnaryOp::VARIANTS),
        ("BinaryOp", BinaryOp::VARIANTS),
        ("CastMode", CastMode::VARIANTS),
        ("CallScope", CallScope::VARIANTS),
        ("NullTreatment", NullTreatment::VARIANTS),
        ("LikeKind", LikeKind::VARIANTS),
        ("Quantifier", Quantifier::VARIANTS),
        ("GroupingKind", GroupingKind::VARIANTS),
        ("Parameter", Parameter::VARIANTS),
        ("FrameKind", FrameKind::VARIANTS),
        ("FrameBound", FrameBound::VARIANTS),
        ("WindowSpec", WindowSpec::VARIANTS),
        ("SortDirection", SortDirection::VARIANTS),
        ("NullOrder", NullOrder::VARIANTS),
        ("MergeWhen", MergeWhen::VARIANTS),
        ("MergeAction", MergeAction::VARIANTS),
        ("ColumnPosition", ColumnPosition::VARIANTS),
        ("JoinKind", JoinKind::VARIANTS),
        ("JoinCondition", JoinCondition::VARIANTS),
        ("SetOp", SetOp::VARIANTS),
        ("FilterClause", FilterClause::VARIANTS),
        ("TimeTravel", TimeTravel::VARIANTS),
        ("RepartitionKeys", RepartitionKeys::VARIANTS),
        ("AsOfDirection", AsOfDirection::VARIANTS),
        ("StatKind", StatKind::VARIANTS),
        ("NaKind", NaKind::VARIANTS),
        ("TextFormat", TextFormat::VARIANTS),
        ("DataFormat", DataFormat::VARIANTS),
        ("CreateMode", CreateMode::VARIANTS),
        ("ViewKind", ViewKind::VARIANTS),
        ("SchemaBinding", SchemaBinding::VARIANTS),
        ("ViewBody", ViewBody::VARIANTS),
        ("FunctionReturns", FunctionReturns::VARIANTS),
        ("SqlBody", SqlBody::VARIANTS),
        ("DataAccess", DataAccess::VARIANTS),
        ("FunctionBody", FunctionBody::VARIANTS),
        ("DropObject", DropObject::VARIANTS),
        ("ObjectKind", ObjectKind::VARIANTS),
        ("RefKind", RefKind::VARIANTS),
        ("WriteDistribution", WriteDistribution::VARIANTS),
        ("ColumnChange", ColumnChange::VARIANTS),
        ("AlterTableAction", AlterTableAction::VARIANTS),
        ("AlterViewAction", AlterViewAction::VARIANTS),
        ("AlterNamespaceAction", AlterNamespaceAction::VARIANTS),
        ("DescribeTarget", DescribeTarget::VARIANTS),
        ("FunctionScope", FunctionScope::VARIANTS),
        ("ShowWhat", ShowWhat::VARIANTS),
        ("UseKind", UseKind::VARIANTS),
        ("ConfigAction", ConfigAction::VARIANTS),
        ("RefreshTarget", RefreshTarget::VARIANTS),
        ("AnalyzeColumns", AnalyzeColumns::VARIANTS),
        ("ExplainMode", ExplainMode::VARIANTS),
        ("SaveMode", SaveMode::VARIANTS),
        ("WriteTarget", WriteTarget::VARIANTS),
        ("InsertMode", InsertMode::VARIANTS),
        ("InsertTarget", InsertTarget::VARIANTS),
        ("FunctionCode", FunctionCode::VARIANTS),
        ("Origin", &["Text", "Call"]),
        (
            "DataType",
            &[
                "Null",
                "Boolean",
                "Byte",
                "Short",
                "Integer",
                "Long",
                "Float",
                "Double",
                "Decimal",
                "String",
                "Char",
                "Varchar",
                "Binary",
                "Date",
                "Timestamp",
                "TimestampNtz",
                "Time",
                "CalendarInterval",
                "YearMonthInterval",
                "DayTimeInterval",
                "Array",
                "Map",
                "Struct",
                "Variant",
                "Geometry",
                "Geography",
            ],
        ),
        (
            "Scalar",
            &[
                "Null",
                "Boolean",
                "Byte",
                "Short",
                "Integer",
                "Long",
                "Float",
                "Double",
                "Decimal",
                "String",
                "Char",
                "Binary",
                "Date",
                "Timestamp",
                "TimestampNtz",
                "Time",
                "CalendarInterval",
                "YearMonthInterval",
                "DayTimeInterval",
                "Array",
                "Map",
                "Struct",
            ],
        ),
        ("Name", &["Parts", "Computed"]),
        ("WrittenType", &["Spark", "Extension", "Nested"]),
    ]
}
