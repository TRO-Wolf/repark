#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod arith;
mod build;
mod common;
mod compare;
mod math;
mod random;
mod rules;
mod scale;
mod sketch;
mod values;

use repark_error::Error;
use repark_function_api::Declaration;

pub fn declarations() -> Result<Vec<Declaration>, Error> {
    let mut all = Vec::new();
    for entry in math::unary_entries()
        .into_iter()
        .chain(math::other_entries())
        .chain(math::rounding_entries())
        .chain(values::entries())
        .chain(values::more_entries())
        .chain(values::family_entries())
    {
        all.push(entry.declare()?);
    }
    Ok(all)
}
