#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod build;
mod ddl;
mod fails;
mod props;

mod table;

use repark_error::Error;
use repark_function_api::Declaration;

pub fn declarations() -> Result<Vec<Declaration>, Error> {
    let mut all = Vec::new();
    for entry in table::entries()
        .into_iter()
        .chain(table::serializers())
        .chain(table::parsers())
        .chain(table::generators())
        .chain(table::inferred())
    {
        all.push(entry.measured().declare()?);
    }
    Ok(all)
}
