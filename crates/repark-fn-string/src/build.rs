use repark_error::Error;
use repark_function_api::{
    Arguments, CallStyle, DataRule, Declaration, Determinism, Expect, Facet, Failure, FunctionId,
    Kind, NamedRule, Nullable, Parameter, Properties, ResolveFn, ResultType, Signature, Site,
    TypeRule, VariablesFn,
};
use repark_types::Scalar;

pub(crate) struct Entry {
    name: &'static str,
    aliases: &'static [&'static str],
    kind: Kind,
    signatures: Vec<Signature>,
    rule: TypeRule,
    determinism: Determinism,
    failure: Failure,
    reads: Vec<Facet>,
    display: Option<(&'static str, CallStyle)>,
    named: bool,
}

pub(crate) fn entry(name: &'static str, signatures: Vec<Signature>, rule: TypeRule) -> Entry {
    Entry {
        name,
        aliases: &[],
        kind: Kind::Scalar,
        signatures,
        rule,
        determinism: Determinism::Deterministic,
        failure: Failure::ALWAYS,
        reads: vec![Facet::Ansi],
        display: None,
        named: false,
    }
}

impl Entry {
    pub(crate) fn aliases(mut self, aliases: &'static [&'static str]) -> Self {
        self.aliases = aliases;
        self
    }

    pub(crate) fn determinism(mut self, determinism: Determinism) -> Self {
        self.determinism = determinism;
        self
    }

    pub(crate) fn shown(mut self, name: &'static str) -> Self {
        self.display = Some((name, CallStyle::Function));
        self
    }

    pub(crate) fn named(mut self) -> Self {
        self.named = true;
        self
    }

    pub(crate) fn measured(mut self) -> Self {
        self.failure = if crate::fails::CANNOT_FAIL.contains(&self.name) {
            Failure::NEVER
        } else {
            Failure::ALWAYS
        };
        self
    }

    pub(crate) fn declare(self) -> Result<Declaration, Error> {
        let declaration = Declaration::new(
            FunctionId::builtin(self.name)?,
            self.aliases,
            self.kind,
            self.signatures,
            self.rule,
            Properties {
                determinism: self.determinism,
                failure: self.failure,
                null_intolerant: crate::props::NULL_INTOLERANT.contains(&self.name),
                foldable: matches!(self.kind, repark_function_api::Kind::Scalar)
                    && self.determinism == Determinism::Deterministic
                    && !crate::props::NOT_FOLDABLE.contains(&self.name),
                named_arguments: self.named,
                reads: self.reads,
            },
        )?;
        Ok(match self.display {
            Some((name, style)) => declaration.with_display(name, style),
            None => declaration,
        })
    }
}

pub(crate) fn counts(names: &[&str], lowest: usize) -> Vec<Signature> {
    (lowest..=names.len())
        .map(|count| Signature::of(names.get(..count).unwrap_or(names)))
        .collect()
}

pub(crate) fn one(names: &[&str]) -> Vec<Signature> {
    vec![Signature::of(names)]
}

pub(crate) fn optional(names: &[&str], defaults: Vec<Scalar>) -> Vec<Signature> {
    let required = names.len().saturating_sub(defaults.len());
    let mut parameters: Vec<Parameter> = names
        .iter()
        .take(required)
        .map(|name| Parameter::required(name))
        .collect();
    for (name, value) in names.iter().skip(required).zip(defaults) {
        parameters.push(Parameter::optional(name, value));
    }
    vec![Signature {
        parameters,
        repeated: None,
    }]
}

pub(crate) fn repeated(minimum: usize) -> Vec<Signature> {
    vec![Signature::repeated(&[], minimum)]
}

pub(crate) fn data(arguments: Arguments, result: ResultType, nullable: Nullable) -> TypeRule {
    TypeRule::Data(DataRule {
        arguments,
        result,
        nullable,
    })
}

pub(crate) fn at(site: Site, expected: Vec<Expect>) -> Arguments {
    Arguments::Each {
        expected,
        repeated: None,
        site: Some(site),
    }
}

pub(crate) fn each(expected: Vec<Expect>) -> Arguments {
    at(Site::Implicit, expected)
}

pub(crate) fn function(
    name: &'static str,
    resolve: ResolveFn,
    variables: Option<VariablesFn>,
) -> TypeRule {
    TypeRule::Function(NamedRule {
        name,
        resolve,
        variables,
    })
}
