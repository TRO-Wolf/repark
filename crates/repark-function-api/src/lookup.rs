mod named;

use repark_error::{Condition, Error};
use repark_types::Scalar;

use crate::declaration::{Declaration, Signature};
use crate::failure::{MAX_ARGUMENTS, quoted_id, refuse, too_many_arguments};
use crate::id::FunctionId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Written<'a> {
    Positional,
    Named(&'a str),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Slot {
    Given(usize),
    Default(Scalar),
}

#[derive(Clone, Debug)]
pub struct Resolved<'a> {
    pub declaration: &'a Declaration,
    pub signature: &'a Signature,
    pub slots: Vec<Slot>,
}

pub trait FunctionLookup {
    fn candidates(&self, name: &str) -> Vec<&Declaration>;

    fn by_id(&self, id: &FunctionId) -> Option<&Declaration>;

    fn search_path(&self) -> Vec<String>;

    fn resolve(&self, name: &str, arguments: &[Written<'_>]) -> Result<Resolved<'_>, Error> {
        if arguments.len() > MAX_ARGUMENTS {
            return Err(too_many_arguments());
        }
        let key = name.to_lowercase();
        let declaration = self
            .candidates(&key)
            .into_iter()
            .next()
            .ok_or_else(|| unresolved(name, &self.search_path()))?;
        let named = arguments.iter().any(|a| matches!(a, Written::Named(_)));
        if named && !declaration.named_arguments() {
            return Err(refuse(
                Condition::NamedParametersNotSupported,
                &[("functionName", quoted_id(name))],
            ));
        }
        if declaration.named_arguments() {
            let (signature, slots) = named::rearrange(declaration, name, arguments)?;
            return Ok(Resolved {
                declaration,
                signature,
                slots,
            });
        }
        let signature = declaration
            .signature_for(arguments.len())
            .ok_or_else(|| wrong_count(name, &declaration.expected_counts(), arguments.len()))?;
        let defaults = signature
            .parameters
            .iter()
            .skip(arguments.len())
            .filter_map(|parameter| parameter.default.clone().map(Slot::Default));
        Ok(Resolved {
            declaration,
            signature,
            slots: (0..arguments.len())
                .map(Slot::Given)
                .chain(defaults)
                .collect(),
        })
    }
}

pub(crate) fn wrong_count(name: &str, expected: &str, actual: usize) -> Error {
    refuse(
        Condition::WrongNumArgsWithoutSuggestion,
        &[
            ("functionName", quoted_id(name)),
            ("expectedNum", expected.to_string()),
            ("actualNum", actual.to_string()),
            ("docroot", crate::DOC_ROOT.to_string()),
        ],
    )
}

fn unresolved(name: &str, search_path: &[String]) -> Error {
    refuse(
        Condition::UnresolvedRoutine,
        &[
            ("routineName", quoted_id(name)),
            ("searchPath", format!("[{}]", search_path.join(", "))),
        ],
    )
}

#[cfg(test)]
mod tests;
