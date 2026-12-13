use super::{DATATYPE_MISMATCH, Entry, Family};

const WRONG_NUM_ARGS: &[&str] =
    &["The <functionName> requires <expectedNum> parameters but the actual number is <actualNum>."];

const DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT: &[&str] = &[
    "Call to routine <routineName> is invalid because it includes multiple argument assignments to the same parameter name <parameterName>.",
];

pub(super) const WRONG_NUM_ARGS_WITHOUT_SUGGESTION: Entry = Entry {
    name: "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
    sql_state: Some("42605"),
    message: WRONG_NUM_ARGS,
    sub_message: Some(&["Please, refer to '<docroot>/sql-ref-functions.html' for a fix."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const WRONG_NUM_ARGS_WITH_SUGGESTION: Entry = Entry {
    name: "WRONG_NUM_ARGS.WITH_SUGGESTION",
    sql_state: Some("42605"),
    message: WRONG_NUM_ARGS,
    sub_message: Some(&[
        "If you have to call this function with <legacyNum> parameters, set the legacy configuration <legacyConfKey> to <legacyConfValue>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const NAMED_PARAMETERS_NOT_SUPPORTED: Entry = Entry {
    name: "NAMED_PARAMETERS_NOT_SUPPORTED",
    sql_state: Some("4274K"),
    message: &[
        "Named parameters are not supported for function <functionName>; please retry the query with positional arguments to the function call instead.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT_DOUBLE_NAMED_ARGUMENT_REFERENCE: Entry =
    Entry {
        name: "DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE",
        sql_state: Some("4274K"),
        message: DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT,
        sub_message: Some(&[
            "More than one named argument referred to the same parameter. Please assign a value only once.",
        ]),
        unprinted: &[],
        family: Family::Analysis,
    };

pub(super) const DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT_BOTH_POSITIONAL_AND_NAMED: Entry = Entry {
    name: "DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED",
    sql_state: Some("4274K"),
    message: DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT,
    sub_message: Some(&[
        "A positional argument and named argument both referred to the same parameter. Please remove the named argument referring to this parameter.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNRECOGNIZED_PARAMETER_NAME: Entry = Entry {
    name: "UNRECOGNIZED_PARAMETER_NAME",
    sql_state: Some("4274K"),
    message: &[
        "Cannot invoke routine <routineName> because the routine call included a named argument reference for the argument named <argumentName>, but this routine does not include any signature containing an argument with this name. Did you mean one of the following? [<proposal>].",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNEXPECTED_POSITIONAL_ARGUMENT: Entry = Entry {
    name: "UNEXPECTED_POSITIONAL_ARGUMENT",
    sql_state: Some("4274K"),
    message: &[
        "Cannot invoke routine <routineName> because it contains positional argument(s) following the named argument assigned to <parameterName>; please rearrange them so the positional arguments come first and then retry the query again.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const REQUIRED_PARAMETER_NOT_FOUND: Entry = Entry {
    name: "REQUIRED_PARAMETER_NOT_FOUND",
    sql_state: Some("4274K"),
    message: &[
        "Cannot invoke routine <routineName> because the parameter named <parameterName> is required, but the routine call did not supply a value. Please update the routine call to supply an argument value (either positionally at index <index> or by name) and retry the query again.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_DATA_DIFF_TYPES: Entry = Entry {
    name: "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "Input to <functionName> should all be the same type, but it's <dataType>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_INVALID_ORDERING_TYPE: Entry = Entry {
    name: "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&["The <functionName> does not support ordering on type <dataType>."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_INVALID_MAP_KEY_TYPE: Entry = Entry {
    name: "DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&["The key of map cannot be/contain <keyType>."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_NULL_TYPE: Entry = Entry {
    name: "DATATYPE_MISMATCH.NULL_TYPE",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&["Null typed values cannot be used as arguments of <functionName>."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_ARRAY_FUNCTION_DIFF_TYPES: Entry = Entry {
    name: "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "Input to <functionName> should have been <dataType> followed by a value with same element type, but it's [<leftType>, <rightType>].",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_BINARY_OP_WRONG_TYPE: Entry = Entry {
    name: "DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "the binary operator requires the input type <inputType>, not <actualDataType>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_NON_FOLDABLE_INPUT: Entry = Entry {
    name: "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "the input <inputName> should be a foldable <inputType> expression; however, got <inputExpr>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_UNSUPPORTED_INPUT_TYPE: Entry = Entry {
    name: "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&["The input of <functionName> can't be <dataType> type data."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const NON_FOLDABLE_ARGUMENT: Entry = Entry {
    name: "NON_FOLDABLE_ARGUMENT",
    sql_state: Some("42K08"),
    message: &[
        "The function <funcName> requires the parameter <paramName> to be a foldable expression of the type <paramType>, but the actual argument is a non-foldable.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const LEGACY_ERROR_TEMP_1210: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_1210",
    sql_state: None,
    message: &["The second argument in <funcName> should be a boolean literal."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_PARAMETER_VALUE_BOOLEAN: Entry = Entry {
    name: "INVALID_PARAMETER_VALUE.BOOLEAN",
    sql_state: Some("22023"),
    message: &["The value of parameter(s) <parameter> in <functionName> is invalid:"],
    sub_message: Some(&["expects a boolean literal, but got <invalidValue>."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const LEGACY_ERROR_TEMP_1035: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_1035",
    sql_state: None,
    message: &["Cannot specify window frame for <prettyName> function."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const LEGACY_ERROR_TEMP_1104: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_1104",
    sql_state: None,
    message: &["The second argument should be a double literal."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_SQL_SYNTAX_FUNCTION_WITH_UNSUPPORTED_SYNTAX: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["The function <prettyName> does not support <syntax>."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const FAILED_FUNCTION_CALL: Entry = Entry {
    name: "FAILED_FUNCTION_CALL",
    sql_state: Some("38000"),
    message: &[
        "Failed preparing of the function <funcName> for call. Please, double check function's arguments.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_VALUE_OUT_OF_RANGE: Entry = Entry {
    name: "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "The <exprName> must be between <valueRange> (current value = <currentValue>).",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_UNEXPECTED_NULL: Entry = Entry {
    name: "DATATYPE_MISMATCH.UNEXPECTED_NULL",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&["The <exprName> must not be null."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_INPUT_SIZE_NOT_ONE: Entry = Entry {
    name: "DATATYPE_MISMATCH.INPUT_SIZE_NOT_ONE",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&["Length of <exprName> should be 1."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const REPARK_FUNCTION_ARGUMENTS_TOO_MANY: Entry = Entry {
    name: "REPARK_FUNCTION_ARGUMENTS_TOO_MANY",
    sql_state: Some("54023"),
    message: &["A function call has more than <limit> arguments."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const REPARK_FUNCTION_INVALID: Entry = Entry {
    name: "REPARK_FUNCTION_INVALID",
    sql_state: Some("42P13"),
    message: &["The function declaration or signature is invalid: <reason>."],
    sub_message: None,
    unprinted: &[],
    family: Family::IllegalArgument,
};
