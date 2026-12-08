use repark_error::Error;
use repark_types::Scalar;

use crate::failure::{MAX_ARGUMENTS, invalid, too_many_arguments};
use crate::id::FunctionId;
use crate::mode::{Facet, Mode};
use crate::rule::{Argument, CallStyle, Coercion, Refusal, RuleInput, TypeRule};
use crate::signature::ResolvedSignature;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WithinGroup {
    Forbidden,
    Optional,
    Required,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AggregateShape {
    pub distinct: bool,
    pub filter: bool,
    pub ignore_nulls: bool,
    pub within_group: WithinGroup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Frame {
    Any,
    Fixed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowShape {
    pub ignore_nulls: bool,
    pub order_required: bool,
    pub frame: Frame,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    Select,
    From,
    Both,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GeneratorShape {
    pub outer: bool,
    pub place: Place,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Scalar,
    Aggregate(AggregateShape),
    Window(WindowShape),
    Generator(GeneratorShape),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Determinism {
    Deterministic,
    FixedPerQuery,
    PerRow,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Failure {
    pub with_ansi: bool,
    pub without_ansi: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Properties {
    pub determinism: Determinism,
    pub failure: Failure,
    pub null_intolerant: bool,
    pub foldable: bool,
    pub named_arguments: bool,
    pub reads: Vec<Facet>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Parameter {
    pub name: String,
    pub default: Option<Scalar>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Signature {
    pub parameters: Vec<Parameter>,
    pub repeated: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct Declaration {
    id: FunctionId,
    names: Vec<String>,
    kind: Kind,
    signatures: Vec<Signature>,
    named_arguments: bool,
    display: (String, CallStyle),
    rule: TypeRule,
    properties: Properties,
}

impl Failure {
    pub const NEVER: Failure = Failure {
        with_ansi: false,
        without_ansi: false,
    };
    pub const ALWAYS: Failure = Failure {
        with_ansi: true,
        without_ansi: true,
    };
    pub const WITH_ANSI: Failure = Failure {
        with_ansi: true,
        without_ansi: false,
    };

    #[must_use]
    pub fn for_mode(self, ansi: Option<bool>) -> bool {
        match ansi {
            Some(true) => self.with_ansi,
            Some(false) => self.without_ansi,
            None => self.with_ansi || self.without_ansi,
        }
    }
}

impl Parameter {
    #[must_use]
    pub fn required(name: &str) -> Self {
        Self {
            name: name.to_string(),
            default: None,
        }
    }

    #[must_use]
    pub fn optional(name: &str, default: Scalar) -> Self {
        Self {
            name: name.to_string(),
            default: Some(default),
        }
    }
}

impl Signature {
    #[must_use]
    pub fn of(names: &[&str]) -> Self {
        Self {
            parameters: names.iter().map(|name| Parameter::required(name)).collect(),
            repeated: None,
        }
    }

    #[must_use]
    pub fn repeated(names: &[&str], minimum: usize) -> Self {
        Self {
            parameters: names.iter().map(|name| Parameter::required(name)).collect(),
            repeated: Some(minimum),
        }
    }

    #[must_use]
    pub fn required_count(&self) -> usize {
        self.parameters
            .iter()
            .filter(|parameter| parameter.default.is_none())
            .count()
    }

    #[must_use]
    pub fn accepts(&self, count: usize) -> bool {
        match self.repeated {
            Some(minimum) => count >= minimum.max(self.parameters.len()),
            None => count >= self.required_count() && count <= self.parameters.len(),
        }
    }
}

impl Declaration {
    pub fn new(
        id: FunctionId,
        aliases: &[&str],
        kind: Kind,
        signatures: Vec<Signature>,
        rule: TypeRule,
        properties: Properties,
    ) -> Result<Self, Error> {
        let mut names = vec![id.name().to_string()];
        for alias in aliases {
            let alias = FunctionId::new(id.origin(), alias)?;
            if names.iter().any(|name| name == alias.name()) {
                return Err(invalid("a declaration names each alias once"));
            }
            names.push(alias.name().to_string());
        }
        if signatures.is_empty() {
            return Err(invalid("a declaration has at least one signature"));
        }
        for signature in &signatures {
            let mut seen_default = false;
            for parameter in &signature.parameters {
                if parameter.default.is_some() {
                    seen_default = true;
                } else if seen_default {
                    return Err(invalid("a required parameter follows an optional one"));
                }
            }
            if signature.parameters.len() > MAX_ARGUMENTS {
                return Err(too_many_arguments());
            }
        }
        for count in 0..=signatures
            .iter()
            .map(|s| s.parameters.len())
            .max()
            .unwrap_or(0)
            + 1
        {
            if signatures.iter().filter(|s| s.accepts(count)).count() > 1 {
                return Err(invalid(
                    "two signatures of one declaration take the same argument count",
                ));
            }
        }
        let differs = properties.failure.with_ansi != properties.failure.without_ansi;
        if differs && !properties.reads.contains(&Facet::Ansi) {
            return Err(invalid(
                "a failure that depends on ANSI needs the declaration to read it",
            ));
        }
        let named_arguments = properties.named_arguments;
        if named_arguments
            && (signatures.len() != 1 || signatures.iter().any(|s| s.repeated.is_some()))
        {
            return Err(invalid(
                "named arguments need one signature with no repeated parameter",
            ));
        }
        let display = (id.name().to_string(), CallStyle::Function);
        Ok(Self {
            id,
            names,
            kind,
            signatures,
            named_arguments,
            display,
            rule,
            properties,
        })
    }

    #[must_use]
    pub fn with_display(mut self, name: &str, style: CallStyle) -> Self {
        self.display = (name.to_string(), style);
        self
    }

    #[must_use]
    pub fn display(&self) -> (&str, CallStyle) {
        (&self.display.0, self.display.1)
    }

    #[must_use]
    pub fn id(&self) -> &FunctionId {
        &self.id
    }

    #[must_use]
    pub fn names(&self) -> &[String] {
        &self.names
    }

    #[must_use]
    pub fn kind(&self) -> Kind {
        self.kind
    }

    #[must_use]
    pub fn signatures(&self) -> &[Signature] {
        &self.signatures
    }

    #[must_use]
    pub fn named_arguments(&self) -> bool {
        self.named_arguments
    }

    #[must_use]
    pub fn rule(&self) -> &TypeRule {
        &self.rule
    }

    #[must_use]
    pub fn properties(&self) -> &Properties {
        &self.properties
    }

    #[must_use]
    pub fn signature_for(&self, count: usize) -> Option<&Signature> {
        self.signatures
            .iter()
            .find(|signature| signature.accepts(count))
    }

    #[must_use]
    pub fn expected_counts(&self) -> String {
        let repeated = self.signatures.iter().filter_map(|s| s.repeated).min();
        if let Some(minimum) = repeated {
            return format!("> {}", minimum.saturating_sub(1));
        }
        let mut counts: Vec<usize> = self
            .signatures
            .iter()
            .flat_map(|s| s.required_count()..=s.parameters.len())
            .collect();
        counts.sort_unstable();
        counts.dedup();
        match counts.as_slice() {
            [one] => one.to_string(),
            many => format!(
                "[{}]",
                many.iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }

    #[must_use]
    pub fn mode_for(&self, mode: &Mode) -> Mode {
        mode.restrict(&self.properties.reads)
    }

    pub fn bind(
        &self,
        arguments: &[Argument],
        mode: &Mode,
        coercion: &dyn Coercion,
    ) -> Result<ResolvedSignature, Refusal> {
        if arguments.len() > MAX_ARGUMENTS {
            return Err(Refusal::new(
                repark_error::Condition::ReparkFunctionArgumentsTooMany,
                vec![("limit", crate::rule::Fill::Text(MAX_ARGUMENTS.to_string()))],
            ));
        }
        if self.signature_for(arguments.len()).is_none() {
            return Err(crate::rule::wrong_count(
                &self.expected_counts(),
                arguments.len(),
            ));
        }
        let mode = self.mode_for(mode);
        let input = RuleInput {
            arguments,
            mode: &mode,
            coercion,
        };
        let bound = self.rule.resolve(&input)?;
        let can_fail = self.properties.failure.for_mode(mode.ansi());
        ResolvedSignature::from_bound(self.id.clone(), arguments, bound, mode, can_fail)
    }
}

#[cfg(test)]
mod tests;
