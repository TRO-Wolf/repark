use repark_analyzer::{GeneratorPlace, GeneratorRefusal, GeneratorRules, TableFunction};
use repark_error::Error;

use crate::names::Cited;
use crate::relations::spark_error;

pub type Placed = (GeneratorPlace, &'static str);

pub struct GeneratorTable {
    pub places: Cited<&'static [Placed]>,
    pub aliases: Cited<&'static str>,
    pub not_generator: Cited<&'static str>,
    pub table_functions: Cited<&'static [(&'static str, TableFunction)]>,
    pub not_table_function: Cited<&'static str>,
    pub table_aliases: Cited<&'static str>,
    pub range_column: Cited<&'static str>,
    pub range_arity: Cited<&'static str>,
}

const NESTED: &str = "UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS";
const OUTSIDE: &str = "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT";
const GENERATOR: TableFunction = TableFunction::Generator;

pub static SPARK_GENERATORS: GeneratorTable = GeneratorTable {
    places: Cited {
        rule: &[
            (GeneratorPlace::Nested, NESTED),
            (GeneratorPlace::Aggregate, NESTED),
            (GeneratorPlace::Window, NESTED),
            (GeneratorPlace::Where, OUTSIDE),
            (GeneratorPlace::Having, OUTSIDE),
            (GeneratorPlace::Order, OUTSIDE),
            (GeneratorPlace::Join, OUTSIDE),
            (GeneratorPlace::Grouping, "UNSUPPORTED_EXPR_FOR_OPERATOR"),
        ],
        cells: &[
            "gn.s1.placed748",
            "gn.s1.placed750",
            "gn.s1.placed752",
            "gn.s1.placed757",
            "gn.s1.placed759",
        ],
    },
    aliases: Cited {
        rule: "UDTF_ALIAS_NUMBER_MISMATCH",
        cells: &["gn.s1.select706", "gn.s1.select708", "gn.s1.lateral784"],
    },
    not_generator: Cited {
        rule: "UNSUPPORTED_GENERATOR.NOT_GENERATOR",
        cells: &["gn.s1.lateral818"],
    },
    table_functions: Cited {
        rule: &[
            ("range", TableFunction::Range),
            ("explode", GENERATOR),
            ("explode_outer", GENERATOR),
            ("inline", GENERATOR),
            ("inline_outer", GENERATOR),
            ("json_tuple", GENERATOR),
            ("posexplode", GENERATOR),
            ("posexplode_outer", GENERATOR),
            ("stack", GENERATOR),
            ("collations", GENERATOR),
            ("sql_keywords", GENERATOR),
            ("variant_explode", GENERATOR),
            ("variant_explode_outer", GENERATOR),
        ],
        cells: &[
            "gn.s1.table838",
            "gn.s1.table880",
            "gn.s1.table882",
            "gn.s1.table906",
        ],
    },
    not_table_function: Cited {
        rule: "UNRESOLVABLE_TABLE_VALUED_FUNCTION",
        cells: &["gn.s1.table930", "gn.s1.table936"],
    },
    table_aliases: Cited {
        rule: "NUM_TABLE_VALUE_ALIASES_MISMATCH",
        cells: &["gn.s1.table876", "gn.s1.table890"],
    },
    range_column: Cited {
        rule: "id",
        cells: &["gn.s1.table838", "gn.s1.table872"],
    },
    range_arity: Cited {
        rule: "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
        cells: &["gn.s1.table862", "gn.s1.table864"],
    },
};

impl GeneratorRules for GeneratorTable {
    fn table_function(&self, name: &str) -> Option<TableFunction> {
        self.table_functions
            .rule
            .iter()
            .find(|(known, _)| known.eq_ignore_ascii_case(name))
            .map(|(_, kind)| *kind)
    }

    fn range_column(&self) -> &'static str {
        self.range_column.rule
    }

    fn refuse(&self, refusal: &GeneratorRefusal<'_>) -> Error {
        match refusal {
            GeneratorRefusal::Placed { place, sql } => {
                let name = self
                    .places
                    .rule
                    .iter()
                    .find(|(known, _)| known == place)
                    .map_or(NESTED, |(_, name)| *name);
                spark_error(name, &[("expression", format!("\"{sql}\""))])
            }
            GeneratorRefusal::Aliases { expected, names } => spark_error(
                self.aliases.rule,
                &[
                    ("aliasesSize", names.len().to_string()),
                    ("aliasesNames", names.join(",")),
                    ("outColsSize", expected.to_string()),
                ],
            ),
            GeneratorRefusal::NotGenerator { name } => spark_error(
                self.not_generator.rule,
                &[
                    ("functionName", format!("`{name}`")),
                    ("classCanonicalName", String::new()),
                ],
            ),
            GeneratorRefusal::NotTableFunction { name } => spark_error(
                self.not_table_function.rule,
                &[("name", format!("`{name}`"))],
            ),
            GeneratorRefusal::TableAliases {
                name,
                expected,
                found,
            } => spark_error(
                self.table_aliases.rule,
                &[
                    ("funcName", format!("`{name}`")),
                    ("aliasesNum", found.to_string()),
                    ("outColsNum", expected.to_string()),
                ],
            ),
            GeneratorRefusal::RangeArity { found } => spark_error(
                self.range_arity.rule,
                &[
                    ("functionName", "`range`".to_string()),
                    ("expectedNum", "[1, 2, 3, 4]".to_string()),
                    ("actualNum", found.to_string()),
                    (
                        "docroot",
                        "https://spark.apache.org/docs/latest".to_string(),
                    ),
                ],
            ),
        }
    }
}
