#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod build;
mod fails;
mod part;
mod props;
mod rules;
mod table;
mod time;

use repark_error::Error;
use repark_function_api::Declaration;

pub fn declarations() -> Result<Vec<Declaration>, Error> {
    let mut all = Vec::new();
    for entry in table::parts()
        .into_iter()
        .chain(table::others())
        .chain(table::converted())
        .chain(table::interval_entries())
        .chain(table::made())
    {
        all.push(entry.measured().declare()?);
    }
    Ok(all)
}
