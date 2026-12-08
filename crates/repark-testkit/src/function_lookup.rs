use repark_error::{Condition, Error};
use repark_function_api::{
    Arguments, DataRule, Declaration, Determinism, Expect, Failure, FunctionId, FunctionLookup,
    Kind, Nullable, Origin, Parameter, Properties, ResultType, Signature, Site, Slot, TypeRule,
    Written,
};
use repark_types::{Collation, DataType, Scalar};

pub struct MemoryFunctions {
    declarations: Vec<Declaration>,
    search_path: Vec<String>,
}

impl MemoryFunctions {
    pub fn new(declarations: Vec<Declaration>) -> Result<Self, Error> {
        let mut declarations = declarations;
        declarations.sort_by_key(|declaration| declaration.id().origin());
        for (index, declaration) in declarations.iter().enumerate() {
            if declarations
                .iter()
                .skip(index + 1)
                .any(|other| other.id() == declaration.id())
            {
                return Err(Error::new(
                    Condition::ReparkFunctionInvalid,
                    [(
                        "reason",
                        format!("the id {} is declared twice", declaration.id()),
                    )],
                )?);
            }
        }
        Ok(Self {
            declarations,
            search_path: spark_search_path(),
        })
    }
}

#[must_use]
pub fn spark_search_path() -> Vec<String> {
    [
        "`system`.`builtin`",
        "`system`.`session`",
        "`spark_catalog`.`default`",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

impl FunctionLookup for MemoryFunctions {
    fn candidates(&self, name: &str) -> Vec<&Declaration> {
        self.declarations
            .iter()
            .filter(|declaration| declaration.names().iter().any(|known| known == name))
            .collect()
    }

    fn by_id(&self, id: &FunctionId) -> Option<&Declaration> {
        self.declarations
            .iter()
            .find(|declaration| declaration.id() == id)
    }

    fn search_path(&self) -> Vec<String> {
        self.search_path.clone()
    }
}

fn properties(named_arguments: bool) -> Properties {
    Properties {
        determinism: Determinism::Deterministic,
        failure: Failure::NEVER,
        null_intolerant: !named_arguments,
        foldable: true,
        named_arguments,
        reads: Vec::new(),
    }
}

fn string_rule(count: usize) -> TypeRule {
    TypeRule::Data(DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::String; count],
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Argument(0),
        nullable: Nullable::Arguments,
    })
}

fn text(value: &str) -> Scalar {
    Scalar::String(value.to_string(), Collation::utf8_binary())
}

pub fn suite_declarations() -> Result<Vec<Declaration>, Error> {
    let upper = Declaration::new(
        FunctionId::builtin("upper")?,
        &["ucase"],
        Kind::Scalar,
        vec![Signature::of(&["str"])],
        string_rule(1),
        properties(false),
    )?;
    let round = Declaration::new(
        FunctionId::builtin("round")?,
        &[],
        Kind::Scalar,
        vec![Signature::of(&["expr"]), Signature::of(&["expr", "d"])],
        TypeRule::Data(DataRule {
            arguments: Arguments::Unchecked,
            result: ResultType::Argument(0),
            nullable: Nullable::Arguments,
        }),
        properties(false),
    )?;
    let mask = Declaration::new(
        FunctionId::builtin("mask")?,
        &[],
        Kind::Scalar,
        vec![Signature {
            parameters: vec![
                Parameter::required("str"),
                Parameter::optional("upperChar", text("X")),
                Parameter::optional("lowerChar", text("x")),
                Parameter::optional("digitChar", text("n")),
                Parameter::optional("otherChar", Scalar::Null(DataType::string())),
            ],
            repeated: None,
        }],
        string_rule(5),
        properties(true),
    )?;
    let session_upper = Declaration::new(
        FunctionId::new(Origin::Session(1), "upper")?,
        &[],
        Kind::Scalar,
        vec![Signature::of(&["a", "b"])],
        string_rule(2),
        properties(false),
    )?;
    Ok(vec![session_upper, upper, round, mask])
}

pub struct Case {
    pub name: &'static str,
    pub function: &'static str,
    pub arguments: Vec<Written<'static>>,
    pub expected: Expected,
}

pub enum Expected {
    Found {
        id: &'static str,
        parameters: usize,
        slots: Vec<Slot>,
    },
    Refused {
        condition: Condition,
        message: &'static str,
    },
}

const P: Written<'static> = Written::Positional;

fn named(name: &'static str) -> Written<'static> {
    Written::Named(name)
}

fn found(id: &'static str, parameters: usize, slots: Vec<Slot>) -> Expected {
    Expected::Found {
        id,
        parameters,
        slots,
    }
}

fn refused(condition: Condition, message: &'static str) -> Expected {
    Expected::Refused { condition, message }
}

#[must_use]
#[expect(clippy::too_many_lines, reason = "one entry per case of the suite")]
pub fn cases() -> Vec<Case> {
    let given = |count: usize| (0..count).map(Slot::Given).collect::<Vec<_>>();
    vec![
        Case {
            name: "a built-in is found",
            function: "upper",
            arguments: vec![P],
            expected: found("builtin.upper", 1, given(1)),
        },
        Case {
            name: "a name is found in any case",
            function: "UCase",
            arguments: vec![P],
            expected: found("builtin.upper", 1, given(1)),
        },
        Case {
            name: "an overloaded name takes its one-argument signature",
            function: "round",
            arguments: vec![P],
            expected: found("builtin.round", 1, given(1)),
        },
        Case {
            name: "an overloaded name takes its two-argument signature",
            function: "round",
            arguments: vec![P, P],
            expected: found("builtin.round", 2, given(2)),
        },
        Case {
            name: "a named argument with defaults taken",
            function: "mask",
            arguments: vec![P, named("lowerChar")],
            expected: found(
                "builtin.mask",
                5,
                vec![
                    Slot::Given(0),
                    Slot::Default(text("X")),
                    Slot::Given(1),
                    Slot::Default(text("n")),
                    Slot::Default(Scalar::Null(DataType::string())),
                ],
            ),
        },
        Case {
            name: "named arguments in any order",
            function: "mask",
            arguments: vec![named("otherChar"), named("STR")],
            expected: found(
                "builtin.mask",
                5,
                vec![
                    Slot::Given(1),
                    Slot::Default(text("X")),
                    Slot::Default(text("x")),
                    Slot::Default(text("n")),
                    Slot::Given(0),
                ],
            ),
        },
        Case {
            name: "a duplicate named argument",
            function: "mask",
            arguments: vec![P, named("upperChar"), named("upperChar")],
            expected: refused(
                Condition::DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference,
                "[DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE] Call to routine `mask` is invalid because it includes multiple argument assignments to the same parameter name `upperChar`. More than one named argument referred to the same parameter. Please assign a value only once. SQLSTATE: 4274K",
            ),
        },
        Case {
            name: "a parameter given by position and by name",
            function: "mask",
            arguments: vec![P, P, named("upperChar")],
            expected: refused(
                Condition::DuplicateRoutineParameterAssignmentBothPositionalAndNamed,
                "[DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED] Call to routine `mask` is invalid because it includes multiple argument assignments to the same parameter name `upperChar`. A positional argument and named argument both referred to the same parameter. Please remove the named argument referring to this parameter. SQLSTATE: 4274K",
            ),
        },
        Case {
            name: "an unknown parameter name",
            function: "mask",
            arguments: vec![P, named("upperChr")],
            expected: refused(
                Condition::UnrecognizedParameterName,
                "[UNRECOGNIZED_PARAMETER_NAME] Cannot invoke routine `mask` because the routine call included a named argument reference for the argument named `upperChr`, but this routine does not include any signature containing an argument with this name. Did you mean one of the following? [`upperChar` `otherChar` `lowerChar`]. SQLSTATE: 4274K",
            ),
        },
        Case {
            name: "a positional argument after a named one",
            function: "mask",
            arguments: vec![named("str"), P],
            expected: refused(
                Condition::UnexpectedPositionalArgument,
                "[UNEXPECTED_POSITIONAL_ARGUMENT] Cannot invoke routine `mask` because it contains positional argument(s) following the named argument assigned to `str`; please rearrange them so the positional arguments come first and then retry the query again. SQLSTATE: 4274K",
            ),
        },
        Case {
            name: "a required parameter missing",
            function: "mask",
            arguments: vec![named("upperChar")],
            expected: refused(
                Condition::RequiredParameterNotFound,
                "[REQUIRED_PARAMETER_NOT_FOUND] Cannot invoke routine `mask` because the parameter named `str` is required, but the routine call did not supply a value. Please update the routine call to supply an argument value (either positionally at index 0 or by name) and retry the query again. SQLSTATE: 4274K",
            ),
        },
        Case {
            name: "a named argument to a function without names",
            function: "upper",
            arguments: vec![named("str")],
            expected: refused(
                Condition::NamedParametersNotSupported,
                "[NAMED_PARAMETERS_NOT_SUPPORTED] Named parameters are not supported for function `upper`; please retry the query with positional arguments to the function call instead. SQLSTATE: 4274K",
            ),
        },
        Case {
            name: "an unknown function name",
            function: "upperr",
            arguments: vec![P],
            expected: refused(
                Condition::UnresolvedRoutine,
                "[UNRESOLVED_ROUTINE] Cannot resolve routine `upperr` on search path [`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]. SQLSTATE: 42883",
            ),
        },
        Case {
            name: "a wrong argument count",
            function: "upper",
            arguments: vec![],
            expected: refused(
                Condition::WrongNumArgsWithoutSuggestion,
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `upper` requires 1 parameters but the actual number is 0. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix. SQLSTATE: 42605",
            ),
        },
        Case {
            name: "a wrong argument count for an overloaded name",
            function: "round",
            arguments: vec![P, P, P],
            expected: refused(
                Condition::WrongNumArgsWithoutSuggestion,
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `round` requires [1, 2] parameters but the actual number is 3. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix. SQLSTATE: 42605",
            ),
        },
        Case {
            name: "a wrong argument count with named parameters",
            function: "mask",
            arguments: vec![P, P, P, P, P, P],
            expected: refused(
                Condition::WrongNumArgsWithoutSuggestion,
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `mask` requires [1, 2, 3, 4, 5] parameters but the actual number is 6. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix. SQLSTATE: 42605",
            ),
        },
    ]
}

fn check(lookup: &dyn FunctionLookup, case: &Case) -> Result<(), String> {
    let outcome = lookup.resolve(case.function, &case.arguments);
    match (&case.expected, outcome) {
        (
            Expected::Found {
                id,
                parameters,
                slots,
            },
            Ok(resolved),
        ) => {
            let found = resolved.declaration.id().to_string();
            if found != *id {
                return Err(format!("found {found}, expected {id}"));
            }
            if resolved.signature.parameters.len() != *parameters {
                return Err(format!(
                    "took a signature of {} parameters, expected {parameters}",
                    resolved.signature.parameters.len()
                ));
            }
            if lookup.by_id(resolved.declaration.id()).map(Declaration::id)
                != Some(resolved.declaration.id())
            {
                return Err("the id does not find its declaration".to_string());
            }
            if resolved.slots != *slots {
                return Err(format!("slots {:?}, expected {slots:?}", resolved.slots));
            }
            Ok(())
        }
        (Expected::Refused { condition, message }, Err(error)) => {
            if error.condition() != *condition || error.message() != *message {
                return Err(format!(
                    "refused with {}, expected {message}",
                    error.message()
                ));
            }
            Ok(())
        }
        (Expected::Found { .. }, Err(error)) => Err(format!("refused with {}", error.message())),
        (Expected::Refused { message, .. }, Ok(resolved)) => Err(format!(
            "found {}, expected {message}",
            resolved.declaration.id()
        )),
    }
}

pub fn run_suite(lookup: &dyn FunctionLookup) -> Vec<String> {
    cases()
        .iter()
        .filter_map(|case| {
            check(lookup, case)
                .err()
                .map(|problem| format!("{}: {problem}", case.name))
        })
        .collect()
}

#[cfg(test)]
mod tests;
