#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod build;
mod fails;
mod joined;
mod props;
mod rules;
mod table;

use repark_error::Error;
use repark_function_api::Declaration;

pub fn declarations() -> Result<Vec<Declaration>, Error> {
    let mut all = Vec::new();
    for entry in table::plain_entries()
        .into_iter()
        .chain(table::matching_entries())
        .chain(table::joined_entries())
        .chain(table::pattern_entries())
        .chain(table::more_entries())
        .chain(table::extra_entries())
    {
        all.push(entry.measured().declare()?);
    }
    Ok(all)
}
