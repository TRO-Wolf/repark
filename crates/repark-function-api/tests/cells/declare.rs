use repark_function_api::{
    AggregateShape, Arguments, CallStyle, CommonKind, DataRule, Declaration, Determinism, Expect,
    Facet, Failure, Frame, FunctionId, FunctionLookup, GeneratorShape, Kind, Linear, ListStyle,
    NamedRule, Nullable, Parameter, Place, Properties, ResolveFn, ResultType, Signature, Site,
    TypeRule, VariablesFn, WindowShape, WithinGroup,
};
use repark_types::{Collation, DataType, Scalar};

use crate::rules::{
    array_contains_rule, concat_rule, count_rule, element_variables, explode_rule, extremum_rule,
    filter_rule, first_rule, lag_rule, mod_rule, posexplode_rule, round_rule, size_rule,
    transform_rule,
};

pub struct Sample {
    pub declarations: Vec<Declaration>,
}

impl FunctionLookup for Sample {
    fn candidates(&self, name: &str) -> Vec<&Declaration> {
        self.declarations
            .iter()
            .filter(|declaration| declaration.names().iter().any(|known| known == name))
            .collect()
    }

    fn by_id(&self, id: &FunctionId) -> Option<&Declaration> {
        self.declarations
            .iter()
            .find(|declaration| declaration.id() == id)
    }

    fn search_path(&self) -> Vec<String> {
        vec!["`system`.`builtin`".to_string()]
    }
}

pub fn exact(data_type: DataType) -> Expect {
    Expect::Exact(data_type)
}

pub fn one_of(choices: Vec<Expect>) -> Expect {
    Expect::OneOf(choices)
}

pub fn each(expected: Vec<Expect>) -> Arguments {
    each_at(Site::Implicit, expected)
}

fn each_at(site: Site, expected: Vec<Expect>) -> Arguments {
    Arguments::Each {
        expected,
        repeated: None,
        site: Some(site),
    }
}

fn data(arguments: Arguments, result: ResultType, nullable: Nullable) -> TypeRule {
    TypeRule::Data(DataRule {
        arguments,
        result,
        nullable,
    })
}

fn function(name: &'static str, resolve: ResolveFn, variables: Option<VariablesFn>) -> TypeRule {
    TypeRule::Function(NamedRule {
        name,
        resolve,
        variables,
    })
}

fn aggregate() -> Kind {
    Kind::Aggregate(AggregateShape {
        distinct: true,
        filter: true,
        ignore_nulls: false,
        within_group: WithinGroup::Forbidden,
    })
}

fn window() -> Kind {
    Kind::Window(WindowShape {
        ignore_nulls: false,
        order_required: true,
        frame: Frame::Fixed,
    })
}

fn generator() -> Kind {
    Kind::Generator(GeneratorShape {
        outer: false,
        place: Place::Both,
    })
}

fn text(value: &str) -> Scalar {
    Scalar::String(value.to_string(), Collation::utf8_binary())
}

pub struct Entry {
    pub name: &'static str,
    pub kind: Kind,
    pub signatures: Vec<Signature>,
    pub rule: TypeRule,
    pub determinism: Determinism,
    pub failure: Failure,
    pub named: bool,
    pub reads: Vec<Facet>,
    pub display: Option<(&'static str, CallStyle)>,
}

fn entry(name: &'static str, kind: Kind, signatures: Vec<Signature>, rule: TypeRule) -> Entry {
    Entry {
        name,
        kind,
        signatures,
        rule,
        determinism: Determinism::Deterministic,
        failure: Failure::NEVER,
        named: false,
        reads: vec![Facet::Ansi],
        display: None,
    }
}

impl Entry {
    fn fails(mut self, failure: Failure) -> Entry {
        self.failure = failure;
        self
    }

    fn named(mut self) -> Entry {
        self.named = true;
        self
    }

    fn fixed_per_query(mut self) -> Entry {
        self.determinism = Determinism::FixedPerQuery;
        self
    }

    fn reads(mut self, facet: Facet) -> Entry {
        self.reads.push(facet);
        self
    }

    fn shown(mut self, name: &'static str, style: CallStyle) -> Entry {
        self.display = Some((name, style));
        self
    }

    fn declare(self) -> Declaration {
        let display = self.display;
        let declaration = Declaration::new(
            FunctionId::builtin(self.name).unwrap(),
            &[],
            self.kind,
            self.signatures,
            self.rule,
            Properties {
                determinism: self.determinism,
                failure: self.failure,
                null_intolerant: false,
                foldable: self.determinism == Determinism::Deterministic,
                named_arguments: self.named,
                reads: self.reads,
            },
        )
        .unwrap_or_else(|error| panic!("{error}"));
        match display {
            Some((name, style)) => declaration.with_display(name, style),
            None => declaration,
        }
    }
}

fn one() -> Vec<Signature> {
    vec![Signature::of(&["expr"])]
}

fn two() -> Vec<Signature> {
    vec![Signature::of(&["left", "right"])]
}

fn numeric_or_interval() -> Expect {
    one_of(vec![
        Expect::Numeric,
        Expect::DayTimeInterval,
        Expect::YearMonthInterval,
    ])
}

fn mean_like(precision: Linear, scale: Linear, integral: DataType) -> ResultType {
    ResultType::ByType {
        argument: 0,
        cases: vec![
            (
                Expect::Decimal,
                ResultType::Decimal {
                    argument: 0,
                    precision,
                    scale,
                },
            ),
            (Expect::Integral, ResultType::Fixed(integral)),
            (Expect::Fractional, ResultType::Fixed(DataType::Double)),
            (Expect::Any, ResultType::Argument(0)),
        ],
    }
}

fn string() -> DataType {
    DataType::string()
}

fn entries_0() -> Vec<Entry> {
    vec![
        entry(
            "abs",
            Kind::Scalar,
            one(),
            data(
                each(vec![numeric_or_interval()]),
                ResultType::Argument(0),
                Nullable::Arguments,
            ),
        )
        .fails(Failure::WITH_ANSI),
        entry(
            "negative",
            Kind::Scalar,
            one(),
            data(
                each(vec![one_of(vec![
                    Expect::Numeric,
                    Expect::DayTimeInterval,
                    Expect::YearMonthInterval,
                    exact(DataType::CalendarInterval),
                ])]),
                ResultType::Argument(0),
                Nullable::Arguments,
            ),
        )
        .fails(Failure::WITH_ANSI),
        entry(
            "upper",
            Kind::Scalar,
            one(),
            data(
                each(vec![Expect::String]),
                ResultType::Argument(0),
                Nullable::Arguments,
            ),
        ),
        entry(
            "length",
            Kind::Scalar,
            one(),
            data(
                each(vec![one_of(vec![Expect::String, exact(DataType::Binary)])]),
                ResultType::Fixed(DataType::Integer),
                Nullable::Arguments,
            ),
        ),
        entry(
            "sqrt",
            Kind::Scalar,
            one(),
            data(
                each(vec![exact(DataType::Double)]),
                ResultType::Fixed(DataType::Double),
                Nullable::Always,
            ),
        )
        .shown("SQRT", CallStyle::Function),
        entry(
            "isnull",
            Kind::Scalar,
            one(),
            data(
                Arguments::Unchecked,
                ResultType::Fixed(DataType::Boolean),
                Nullable::Never,
            ),
        ),
    ]
}

fn entries_1() -> Vec<Entry> {
    vec![
        entry(
            "size",
            Kind::Scalar,
            one(),
            function("size", size_rule, None),
        )
        .reads(Facet::LegacySizeOfNull),
        entry(
            "typeof",
            Kind::Scalar,
            one(),
            data(
                Arguments::Unchecked,
                ResultType::Fixed(string()),
                Nullable::Never,
            ),
        ),
        entry(
            "hex",
            Kind::Scalar,
            one(),
            data(
                each(vec![one_of(vec![
                    exact(DataType::Long),
                    exact(DataType::Binary),
                    Expect::String,
                ])]),
                ResultType::Fixed(string()),
                Nullable::Arguments,
            ),
        ),
        entry(
            "md5",
            Kind::Scalar,
            one(),
            data(
                each(vec![exact(DataType::Binary)]),
                ResultType::Fixed(string()),
                Nullable::Arguments,
            ),
        ),
        entry(
            "ascii",
            Kind::Scalar,
            one(),
            data(
                each(vec![Expect::String]),
                ResultType::Fixed(DataType::Integer),
                Nullable::Arguments,
            ),
        ),
        entry(
            "bit_count",
            Kind::Scalar,
            one(),
            data(
                each(vec![one_of(vec![
                    Expect::Integral,
                    exact(DataType::Boolean),
                ])]),
                ResultType::Fixed(DataType::Integer),
                Nullable::Arguments,
            ),
        ),
    ]
}

fn entries_2() -> Vec<Entry> {
    vec![
        entry(
            "signum",
            Kind::Scalar,
            one(),
            data(
                each(vec![one_of(vec![
                    exact(DataType::Double),
                    Expect::YearMonthInterval,
                    Expect::DayTimeInterval,
                ])]),
                ResultType::Fixed(DataType::Double),
                Nullable::Always,
            ),
        )
        .shown("SIGNUM", CallStyle::Function),
        entry(
            "reverse",
            Kind::Scalar,
            one(),
            data(
                each(vec![one_of(vec![Expect::String, Expect::Array])]),
                ResultType::Argument(0),
                Nullable::Arguments,
            ),
        ),
        entry(
            "year",
            Kind::Scalar,
            one(),
            data(
                each(vec![exact(DataType::Date)]),
                ResultType::Fixed(DataType::Integer),
                Nullable::Arguments,
            ),
        ),
        entry(
            "not",
            Kind::Scalar,
            one(),
            data(
                each(vec![exact(DataType::Boolean)]),
                ResultType::Fixed(DataType::Boolean),
                Nullable::Arguments,
            ),
        )
        .shown("NOT", CallStyle::Prefix),
        entry(
            "base64",
            Kind::Scalar,
            one(),
            data(
                each(vec![exact(DataType::Binary)]),
                ResultType::Fixed(string()),
                Nullable::Arguments,
            ),
        ),
        entry(
            "bin",
            Kind::Scalar,
            one(),
            data(
                each(vec![exact(DataType::Long)]),
                ResultType::Fixed(string()),
                Nullable::Arguments,
            ),
        ),
    ]
}

fn entries_3() -> Vec<Entry> {
    vec![
        entry(
            "sum",
            aggregate(),
            one(),
            data(
                each(vec![Expect::NumericOrAnsiInterval]),
                mean_like(Linear::of(1, 0, 10), Linear::of(0, 1, 0), DataType::Long),
                Nullable::Always,
            ),
        )
        .fails(Failure::WITH_ANSI),
        entry(
            "avg",
            aggregate(),
            one(),
            data(
                each(vec![Expect::NumericOrAnsiInterval]),
                mean_like(Linear::of(1, 0, 4), Linear::of(0, 1, 4), DataType::Double),
                Nullable::Always,
            ),
        )
        .fails(Failure::WITH_ANSI),
        entry(
            "count",
            aggregate(),
            vec![Signature::repeated(&[], 0)],
            function("count", count_rule, None),
        ),
        entry(
            "min",
            aggregate(),
            one(),
            function("min", extremum_rule, None),
        ),
        entry(
            "max",
            aggregate(),
            one(),
            function("max", extremum_rule, None),
        ),
        entry(
            "collect_list",
            aggregate(),
            one(),
            data(
                Arguments::Unchecked,
                ResultType::ArrayOf {
                    argument: 0,
                    contains_null: false,
                },
                Nullable::Never,
            ),
        ),
    ]
}

fn entries_4() -> Vec<Entry> {
    vec![
        entry(
            "first",
            aggregate(),
            vec![
                Signature::of(&["expr"]),
                Signature::of(&["expr", "isIgnoreNull"]),
            ],
            function("first", first_rule, None),
        ),
        entry(
            "stddev",
            aggregate(),
            one(),
            data(
                each(vec![exact(DataType::Double)]),
                ResultType::Fixed(DataType::Double),
                Nullable::Always,
            ),
        ),
        entry(
            "explode",
            generator(),
            vec![Signature::of(&["collection"])],
            function("explode", explode_rule, None),
        )
        .named(),
        entry(
            "posexplode",
            generator(),
            vec![Signature::of(&["collection"])],
            function("posexplode", posexplode_rule, None),
        )
        .named(),
        entry("mod", Kind::Scalar, two(), function("mod", mod_rule, None))
            .fails(Failure::WITH_ANSI),
        entry(
            "coalesce",
            Kind::Scalar,
            vec![Signature::repeated(&[], 1)],
            data(
                Arguments::Common {
                    kind: CommonKind::Wider,
                    style: ListStyle::Or,
                },
                ResultType::Argument(0),
                Nullable::AllArguments,
            ),
        ),
    ]
}

fn entries_5() -> Vec<Entry> {
    vec![
        entry(
            "greatest",
            Kind::Scalar,
            vec![Signature::repeated(&[], 2)],
            data(
                Arguments::Common {
                    kind: CommonKind::WiderWithoutStringPromotion,
                    style: ListStyle::Brackets,
                },
                ResultType::Argument(0),
                Nullable::AllArguments,
            ),
        ),
        entry(
            "pow",
            Kind::Scalar,
            two(),
            data(
                each(vec![exact(DataType::Double), exact(DataType::Double)]),
                ResultType::Fixed(DataType::Double),
                Nullable::Arguments,
            ),
        ),
        entry(
            "array_contains",
            Kind::Scalar,
            two(),
            function("array_contains", array_contains_rule, None),
        ),
        entry(
            "concat",
            Kind::Scalar,
            vec![Signature::repeated(&[], 0)],
            function("concat", concat_rule, None),
        ),
        entry(
            "date_add",
            Kind::Scalar,
            two(),
            data(
                each_at(
                    Site::Rule("date_add"),
                    vec![
                        exact(DataType::Date),
                        one_of(vec![
                            exact(DataType::Integer),
                            exact(DataType::Short),
                            exact(DataType::Byte),
                        ]),
                    ],
                ),
                ResultType::Fixed(DataType::Date),
                Nullable::Arguments,
            ),
        ),
        entry(
            "repeat",
            Kind::Scalar,
            two(),
            data(
                each(vec![Expect::String, exact(DataType::Integer)]),
                ResultType::Argument(0),
                Nullable::Arguments,
            ),
        ),
    ]
}

fn entries_6() -> Vec<Entry> {
    vec![
        entry(
            "round",
            Kind::Scalar,
            vec![Signature {
                parameters: vec![
                    Parameter::required("expr"),
                    Parameter::optional("scale", Scalar::Integer(0)),
                ],
                repeated: None,
            }],
            function("round", round_rule, None),
        )
        .fails(Failure::ALWAYS),
        entry(
            "lag",
            window(),
            vec![Signature {
                parameters: vec![
                    Parameter::optional("input", Scalar::Null(DataType::Null)),
                    Parameter::optional("offset", Scalar::Integer(1)),
                    Parameter::optional("default", Scalar::Null(DataType::Null)),
                ],
                repeated: None,
            }],
            function("lag", lag_rule, None),
        ),
        entry(
            "row_number",
            window(),
            vec![Signature::of(&[])],
            data(
                each(vec![]),
                ResultType::Fixed(DataType::Integer),
                Nullable::Never,
            ),
        ),
        entry(
            "current_date",
            Kind::Scalar,
            vec![Signature::of(&[])],
            data(
                each(vec![]),
                ResultType::Fixed(DataType::Date),
                Nullable::Never,
            ),
        )
        .fixed_per_query()
        .reads(Facet::TimeZone),
        entry(
            "current_timestamp",
            Kind::Scalar,
            vec![Signature::of(&[])],
            data(
                each(vec![]),
                ResultType::Fixed(DataType::Timestamp),
                Nullable::Never,
            ),
        )
        .fixed_per_query(),
        entry(
            "transform",
            Kind::Scalar,
            two(),
            function("transform", transform_rule, Some(element_variables)),
        ),
    ]
}

fn entries_7() -> Vec<Entry> {
    vec![
        entry(
            "filter",
            Kind::Scalar,
            two(),
            function("filter", filter_rule, Some(element_variables)),
        ),
        entry(
            "mask",
            Kind::Scalar,
            vec![Signature {
                parameters: vec![
                    Parameter::required("str"),
                    Parameter::optional("upperChar", text("X")),
                    Parameter::optional("lowerChar", text("x")),
                    Parameter::optional("digitChar", text("n")),
                    Parameter::optional("otherChar", Scalar::Null(DataType::string())),
                ],
                repeated: None,
            }],
            data(
                each_at(Site::Rule("mask"), vec![Expect::String; 5]),
                ResultType::Argument(0),
                Nullable::Always,
            ),
        )
        .named(),
    ]
}

pub fn sample() -> Sample {
    let entries = [
        entries_0(),
        entries_1(),
        entries_2(),
        entries_3(),
        entries_4(),
        entries_5(),
        entries_6(),
        entries_7(),
    ];
    Sample {
        declarations: entries.into_iter().flatten().map(Entry::declare).collect(),
    }
}
