use std::collections::HashMap;
use std::sync::OnceLock;

use repark_error::Error;
use repark_function_api::{Declaration, FunctionId, FunctionLookup};

const SEARCH_PATH: [&str; 3] = [
    "`system`.`builtin`",
    "`system`.`session`",
    "`spark_catalog`.`default`",
];

type Family = fn() -> Result<Vec<Declaration>, Error>;

const FAMILIES: [Family; 8] = [
    repark_semantics_spark::declarations,
    repark_fn_numeric::declarations,
    repark_fn_string::declarations,
    repark_fn_datetime::declarations,
    repark_fn_nested::declarations,
    repark_fn_semi::declarations,
    repark_fn_cast::declarations,
    repark_fn_aggregate::declarations,
];

static DECLARED: OnceLock<Result<Declared, String>> = OnceLock::new();

pub(super) struct Declared {
    declarations: Vec<Declaration>,
    names: HashMap<String, Vec<usize>>,
}

pub(super) fn declared() -> Result<&'static Declared, &'static str> {
    DECLARED
        .get_or_init(assemble)
        .as_ref()
        .map_err(String::as_str)
}

fn assemble() -> Result<Declared, String> {
    let mut declarations = Vec::new();
    for family in FAMILIES {
        declarations.extend(family().map_err(|error| error.to_string())?);
    }
    declarations.sort_by_key(|declaration| declaration.id().origin());
    let mut names: HashMap<String, Vec<usize>> = HashMap::new();
    for (index, declaration) in declarations.iter().enumerate() {
        for name in declaration.names() {
            names.entry(name.clone()).or_default().push(index);
        }
    }
    Ok(Declared {
        declarations,
        names,
    })
}

impl FunctionLookup for Declared {
    fn candidates(&self, name: &str) -> Vec<&Declaration> {
        self.names
            .get(name)
            .map(|found| {
                found
                    .iter()
                    .filter_map(|index| self.declarations.get(*index))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn by_id(&self, id: &FunctionId) -> Option<&Declaration> {
        self.declarations
            .iter()
            .find(|declaration| declaration.id() == id)
    }

    fn search_path(&self) -> Vec<String> {
        SEARCH_PATH.iter().map(|part| (*part).to_string()).collect()
    }
}
