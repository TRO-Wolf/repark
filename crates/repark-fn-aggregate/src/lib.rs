#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod build;
mod foldable;
mod offset;
mod ordered;
mod regression;
mod rules;
mod sketch;
mod table;

use repark_error::Error;
use repark_function_api::Declaration;

pub fn declarations() -> Result<Vec<Declaration>, Error> {
    let mut all = Vec::new();
    for entry in table::entries()
        .into_iter()
        .chain(table::more_entries())
        .chain(table::family_entries())
        .chain(table::sketch_entries())
        .chain(ordered::ordered_entries())
    {
        all.push(entry.declare()?);
    }
    Ok(all)
}
