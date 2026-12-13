use std::collections::BTreeMap;

use repark_error::{Condition, Error};
use repark_function_api::{Declaration, FunctionId, FunctionLookup, Resolved, Written};
use repark_testkit::function_lookup::MemoryFunctions;

pub const FAMILIES: [&str; 7] = [
    "numeric",
    "string",
    "datetime",
    "nested",
    "semi",
    "cast",
    "aggregate",
];

pub fn family(name: &str) -> Vec<Declaration> {
    let declared = match name {
        "numeric" => repark_fn_numeric::declarations(),
        "string" => repark_fn_string::declarations(),
        "datetime" => repark_fn_datetime::declarations(),
        "nested" => repark_fn_nested::declarations(),
        "semi" => repark_fn_semi::declarations(),
        "cast" => repark_fn_cast::declarations(),
        "aggregate" => repark_fn_aggregate::declarations(),
        other => panic!("no family {other}"),
    };
    declared.unwrap_or_else(|error| panic!("{name}: {error}"))
}

pub fn placement() -> Vec<(String, String)> {
    include_str!("../fixtures/families/placement.tsv")
        .lines()
        .skip(1)
        .map(|line| {
            let (name, family) = line.split_once('\t').expect("a name and a family");
            (name.to_string(), family.to_string())
        })
        .collect()
}

pub struct Assembled {
    functions: MemoryFunctions,
    missing: BTreeMap<String, String>,
}

impl Assembled {
    pub fn new() -> Assembled {
        Assembled::with(FAMILIES.iter().flat_map(|name| family(name)).collect())
    }

    pub fn with(declarations: Vec<Declaration>) -> Assembled {
        let declared: Vec<String> = declarations
            .iter()
            .flat_map(|declaration| declaration.names().to_vec())
            .collect();
        let missing = placement()
            .into_iter()
            .filter(|(name, family)| family != "dialect" && !declared.contains(name))
            .collect();
        Assembled {
            functions: MemoryFunctions::new(declarations).expect("each id declared once"),
            missing,
        }
    }

    pub fn missing(&self) -> &BTreeMap<String, String> {
        &self.missing
    }
}

impl FunctionLookup for Assembled {
    fn candidates(&self, name: &str) -> Vec<&Declaration> {
        self.functions.candidates(name)
    }

    fn by_id(&self, id: &FunctionId) -> Option<&Declaration> {
        self.functions.by_id(id)
    }

    fn search_path(&self) -> Vec<String> {
        self.functions.search_path()
    }

    fn resolve(&self, name: &str, arguments: &[Written<'_>]) -> Result<Resolved<'_>, Error> {
        let key = name.to_lowercase();
        if let Some(family) = self.missing.get(&key) {
            return Err(Error::new(
                Condition::ReparkNotSupportedYet,
                [
                    (
                        "construct",
                        format!(
                            "the function {key}, which repark-fn-{family} does not declare yet"
                        ),
                    ),
                    ("unit", "FN2".to_string()),
                ],
            )?);
        }
        self.functions.resolve(name, arguments)
    }
}
