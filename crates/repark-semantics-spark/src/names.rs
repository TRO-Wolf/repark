use repark_analyzer::{
    Container, Interpretation, KeyKind, LongQualifiers, NameRules, Naming, OnFailure,
    QualifierMatch, RelationKind, StarTarget, Step,
};

pub struct Cited<T: 'static> {
    pub rule: T,
    pub cells: &'static [&'static str],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    Alias,
    FullName,
    Generated(&'static str),
}

pub struct QualifierRow {
    pub kind: RelationKind,
    pub aliased: bool,
    pub answers: &'static [Answer],
}

pub struct StepRow {
    pub container: Container,
    pub key: KeyKind,
    pub step: Step,
}

pub struct NameTable {
    pub literal_functions: Cited<&'static [&'static str]>,
    pub lateral_aliases: Cited<bool>,
    pub order: Cited<&'static [Interpretation]>,
    pub qualifier_match: Cited<QualifierMatch>,
    pub long_qualifiers: Cited<LongQualifiers>,
    pub on_failure: Cited<OnFailure>,
    pub qualifiers: Cited<&'static [QualifierRow]>,
    pub steps: Cited<&'static [StepRow]>,
    pub star: Cited<&'static [StarTarget]>,
}

const fn row(container: Container, key: KeyKind, step: Step) -> StepRow {
    StepRow {
        container,
        key,
        step,
    }
}

const fn qualified(kind: RelationKind, aliased: bool, answers: &'static [Answer]) -> QualifierRow {
    QualifierRow {
        kind,
        aliased,
        answers,
    }
}

pub static SPARK_NAMES: NameTable = NameTable {
    literal_functions: Cited {
        rule: &[
            "current_date",
            "current_timestamp",
            "current_time",
            "current_user",
            "user",
            "session_user",
            "grouping__id",
        ],
        cells: &["x.ci.0002"],
    },
    lateral_aliases: Cited {
        rule: true,
        cells: &["x.ci.0001"],
    },
    order: Cited {
        rule: &[
            Interpretation::Qualified(3),
            Interpretation::Qualified(2),
            Interpretation::Qualified(1),
            Interpretation::Bare,
            Interpretation::HiddenQualified(3),
            Interpretation::HiddenQualified(2),
            Interpretation::HiddenQualified(1),
            Interpretation::HiddenBare,
        ],
        cells: &[
            "b.ci.0037",
            "b.ci.0007",
            "b.ci.0005",
            "b.ci.0137",
            "x.ci.0006",
            "x.ci.0005",
        ],
    },
    qualifier_match: Cited {
        rule: QualifierMatch::Suffix,
        cells: &[
            "b.ci.0007",
            "b.ci.0085",
            "b.ci.0097",
            "b.cs.0085",
            "g.ci.9291",
        ],
    },
    long_qualifiers: Cited {
        rule: LongQualifiers::EveryLength { beyond: 3 },
        cells: &[
            "qual1.N036",
            "qual1.N037",
            "qual1.N041",
            "qual1.N060",
            "qual1.N125",
            "qual1.N126",
            "qual1.N140",
            "qual1.N156",
        ],
    },
    on_failure: Cited {
        rule: OnFailure::Refuse,
        cells: &["x.ci.0004", "b.ci.0012"],
    },
    qualifiers: Cited {
        rule: &[
            qualified(RelationKind::Table, false, &[Answer::FullName]),
            qualified(RelationKind::Table, true, &[Answer::Alias]),
            qualified(RelationKind::TemporaryView, false, &[Answer::FullName]),
            qualified(RelationKind::TemporaryView, true, &[Answer::Alias]),
            qualified(RelationKind::View, false, &[Answer::FullName]),
            qualified(RelationKind::View, true, &[Answer::Alias]),
            qualified(
                RelationKind::Derived,
                false,
                &[Answer::Generated("__auto_generated_subquery_name")],
            ),
            qualified(RelationKind::Derived, true, &[Answer::Alias]),
            qualified(RelationKind::CommonTable, false, &[Answer::FullName]),
            qualified(RelationKind::CommonTable, true, &[Answer::Alias]),
            qualified(RelationKind::Inline, false, &[]),
            qualified(RelationKind::Inline, true, &[Answer::Alias]),
        ],
        cells: &[
            "b.ci.0037",
            "b.ci.0181",
            "b.ci.0137",
            "b.ci.0797",
            "b.ci.0799",
            "b.ci.0973",
            "g.ci.9294",
            "a3.s1.derived55",
            "a3.s1.derived345",
            "a3.s1.cte22",
            "a3.s1.inline445",
            "a3.s1.inline182",
        ],
    },
    steps: Cited {
        rule: &[
            row(Container::Struct, KeyKind::Name, Step::Field),
            row(Container::Struct, KeyKind::Text, Step::Field),
            row(Container::Struct, KeyKind::Value, Step::RefuseKey),
            row(Container::ArrayOfStruct, KeyKind::Name, Step::ArrayFields),
            row(Container::ArrayOfStruct, KeyKind::Text, Step::ArrayFields),
            row(Container::ArrayOfStruct, KeyKind::Value, Step::Item),
            row(Container::Array, KeyKind::Name, Step::Item),
            row(Container::Array, KeyKind::Text, Step::Item),
            row(Container::Array, KeyKind::Value, Step::Item),
            row(Container::Map, KeyKind::Name, Step::MapValue),
            row(Container::Map, KeyKind::Text, Step::MapValue),
            row(Container::Map, KeyKind::Value, Step::MapValue),
            row(Container::Other, KeyKind::Name, Step::RefuseBase),
            row(Container::Other, KeyKind::Text, Step::RefuseBase),
            row(Container::Other, KeyKind::Value, Step::RefuseBase),
        ],
        cells: &[
            "b.ci.0003",
            "n.ci.0016",
            "n.ci.0014",
            "b.ci.0008",
            "b.ci.0009",
            "x.ci.0003",
        ],
    },
    star: Cited {
        rule: &[StarTarget::Relation, StarTarget::Column],
        cells: &["b.ci.0654", "b.ci.0126", "b.ci.0124", "b.ci.0132"],
    },
};

impl NameRules for NameTable {
    fn order(&self) -> &[Interpretation] {
        self.order.rule
    }

    fn qualifier_match(&self) -> QualifierMatch {
        self.qualifier_match.rule
    }

    fn long_qualifiers(&self) -> LongQualifiers {
        self.long_qualifiers.rule
    }

    fn qualifiers(&self, naming: Naming<'_>) -> Vec<Vec<String>> {
        let aliased = naming.alias.is_some();
        let Some(found) = self
            .qualifiers
            .rule
            .iter()
            .find(|row| row.kind == naming.kind && row.aliased == aliased)
        else {
            return Vec::new();
        };
        found
            .answers
            .iter()
            .map(|answer| match (answer, naming.alias) {
                (Answer::Alias, Some(alias)) => vec![alias.to_string()],
                (Answer::Generated(name), Some(_) | None) => vec![(*name).to_string()],
                (Answer::Alias, None) | (Answer::FullName, Some(_) | None) => naming.name.to_vec(),
            })
            .collect()
    }

    fn on_failure(&self) -> OnFailure {
        self.on_failure.rule
    }

    fn step(&self, container: Container, key: KeyKind) -> Step {
        self.steps
            .rule
            .iter()
            .find(|row| row.container == container && row.key == key)
            .map_or(Step::RefuseBase, |row| row.step)
    }

    fn star(&self) -> &[StarTarget] {
        self.star.rule
    }

    fn literal_functions(&self) -> &[&'static str] {
        self.literal_functions.rule
    }

    fn lateral_aliases(&self) -> bool {
        self.lateral_aliases.rule
    }
}
