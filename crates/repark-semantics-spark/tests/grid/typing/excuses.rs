pub const EXCUSES: &[(&str, &str, usize)] = &[
    (
        "case.",
        "not yet: array, whose rule here is a test's own",
        36,
    ),
    (
        "case.",
        "not yet: coalesce, whose rule here is a test's own",
        72,
    ),
    (
        "case.",
        "not yet: greatest, whose rule here is a test's own",
        36,
    ),
    ("case.", "not yet: if, whose rule here is a test's own", 72),
    ("case.", "not yet: map, whose rule here is a test's own", 36),
    (
        "case.",
        "not yet: the expression a CASE that a literal TRUE condition makes not nullable, which the logical plan's validator refuses",
        64,
    ),
    (
        "case.",
        "not yet: the function least, which the function lookup does not hold",
        36,
    ),
    (
        "case.",
        "not yet: the function nullif, which the function lookup does not hold",
        36,
    ),
    (
        "case.",
        "not yet: the function nvl, which the function lookup does not hold",
        36,
    ),
    (
        "case.",
        "not yet: the function nvl2, which the function lookup does not hold",
        36,
    ),
    (
        "case.",
        "not yet: unheld Spark type IndeterminateStringType",
        24,
    ),
    (
        "char.",
        "not yet: a table with a CHAR or VARCHAR column",
        972,
    ),
    (
        "char.",
        "not yet: coalesce, whose rule here is a test's own",
        162,
    ),
    (
        "char.",
        "not yet: the setting spark.sql.charAsVarchar=true",
        36,
    ),
    (
        "char.",
        "not yet: the setting spark.sql.legacy.charVarcharAsString=true",
        414,
    ),
    (
        "char.",
        "not yet: the setting spark.sql.preserveCharVarcharTypeInfo=true",
        414,
    ),
    (
        "char.",
        "not yet: the setting spark.sql.readSideCharPadding=false",
        414,
    ),
    (
        "coll.",
        "not yet: the expression a CASE that a literal TRUE condition makes not nullable, which the logical plan's validator refuses",
        5,
    ),
    (
        "coll.",
        "not yet: the function concat_ws, which the function lookup does not hold",
        98,
    ),
    (
        "coll.",
        "not yet: the function contains, which the function lookup does not hold",
        196,
    ),
    (
        "common.",
        "known: plan-logical's validator compares a CASE value's struct field names with case, so the analyzer casts a value whose names differ only in case; Spark keeps the value as it is",
        12,
    ),
    (
        "common.",
        "known: plan-logical's validator compares a set operation's struct field names with case, so the analyzer casts a side whose names differ only in case; Spark keeps the side as it is",
        12,
    ),
    (
        "common.",
        "not yet: the error INCOMPATIBLE_COLUMN_TYPE, which the condition table does not hold",
        3128,
    ),
    (
        "common.",
        "not yet: array, whose rule here is a test's own",
        4418,
    ),
    (
        "common.",
        "not yet: coalesce, whose rule here is a test's own",
        4418,
    ),
    (
        "common.",
        "not yet: greatest, whose rule here is a test's own",
        4418,
    ),
    (
        "common.",
        "not yet: if, whose rule here is a test's own",
        4418,
    ),
    (
        "common.",
        "not yet: map, whose rule here is a test's own",
        4418,
    ),
    (
        "common.",
        "not yet: unheld Spark type IndeterminateStringType",
        24,
    ),
    (
        "lit.",
        "not yet: coalesce, whose rule here is a test's own",
        52,
    ),
    (
        "names.",
        "known: plan-logical's validator compares a CASE value's struct field names with case, so the analyzer casts a value whose names differ only in case; Spark keeps the value as it is",
        16,
    ),
    (
        "names.",
        "not yet: array, whose rule here is a test's own",
        1024,
    ),
    (
        "names.",
        "not yet: coalesce, whose rule here is a test's own",
        1024,
    ),
    ("op.", "not yet: a string of indeterminate collation", 36),
    (
        "set.",
        "not yet: coalesce, whose rule here is a test's own",
        200,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.decimalOperations.allowPrecisionLoss=false",
        800,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.function.concatBinaryAsString=true",
        242,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.function.eltOutputAsString=true",
        242,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.geospatial.enabled=true",
        22,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.legacy.allowNegativeScaleOfDecimal=true",
        4,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.legacy.decimal.retainFractionDigitsOnTruncate=true",
        400,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.legacy.exponentLiteralAsDecimal.enabled=true",
        12,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.legacy.interval.enabled=true",
        242,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.legacy.literal.pickMinimumPrecision=false",
        260,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.legacy.lpadRpadAlwaysReturnString=true",
        22,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.legacy.typeCoercion.datetimeToString.enabled=true",
        484,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.preserveCharVarcharTypeInfo=true",
        44,
    ),
    (
        "set.",
        "not yet: the setting spark.sql.timestampType=TIMESTAMP_NTZ",
        44,
    ),
    (
        "tdef.",
        "not yet: coalesce, whose rule here is a test's own",
        18,
    ),
    (
        "tdef.",
        "not yet: the function current_time, which the function lookup does not hold",
        18,
    ),
    ("tdef.", "not yet: the output name of a call", 4),
    ("tdef.", "not yet: the output name of a literal", 18),
    (
        "tdef.",
        "not yet: the output name of an expression in an error",
        14,
    ),
    (
        "time.",
        "not yet: coalesce, whose rule here is a test's own",
        242,
    ),
    (
        "tri.",
        "not yet: coalesce, whose rule here is a test's own",
        4394,
    ),
    (
        "tri.",
        "not yet: unheld Spark type IndeterminateStringType",
        48,
    ),
    (
        "va.",
        "known: S3-1: BETWEEN's shared value; Spark casts a string literal to the bound's collation, the engine retypes the literal in place",
        26,
    ),
    (
        "va.",
        "known: S3-1: BETWEEN's shared value; where the comparison is refused, the engine prints the retyped literal in sqlExpr where Spark prints commonexpressionref()",
        2,
    ),
    (
        "va.",
        "known: S3-2: IN over a struct and a collated literal; the engine lists the plain literal with the collation and prints it collated in sqlExpr",
        4,
    ),
    (
        "va.",
        "not yet: the setting spark.sql.collation.trim.enabled=false",
        6,
    ),
    (
        "vd.",
        "known: S1-4: BETWEEN over a struct and an array of structs; both refuse BINARY_OP_DIFF_TYPES, Spark's left type carries the bound's collation, the engine's the value's own",
        16,
    ),
    (
        "vd.",
        "known: S1-4: BETWEEN over maps whose strings differ in collation; Spark reports INVALID_ORDERING_TYPE after the collation step, the engine BINARY_OP_DIFF_TYPES on the same comparison",
        4,
    ),
    (
        "vd.",
        "known: S1-4: BETWEEN over structs whose strings differ in collation; Spark casts the value to the bound's struct, the engine refuses BINARY_OP_DIFF_TYPES",
        20,
    ),
    ("vf.", "not yet: COLLATE over NULL", 14),
    (
        "vg.",
        "not yet: the setting spark.sql.stableDerivedColumnAlias.enabled=true",
        24,
    ),
    (
        "vh.",
        "known: S2-1: Spark prints a struct of indeterminate collation as COLLATE NULL in dataType, the engine the inputs' types",
        6,
    ),
    (
        "vh.",
        "known: S2-1: collations inside structs; Spark refuses INDETERMINATE_COLLATION_IN_EXPRESSION, the engine BINARY_OP_DIFF_TYPES on the same expression",
        18,
    ),
    (
        "vh.",
        "not yet: unheld Spark type IndeterminateStringType",
        12,
    ),
    (
        "vk.",
        "known: S2-2: two failures in one BETWEEN; Spark reports INDETERMINATE_COLLATION_IN_EXPRESSION on one comparison, the engine BINARY_OP_DIFF_TYPES on the other",
        42,
    ),
    (
        "vl.",
        "not yet: unheld Spark type IndeterminateStringType",
        4,
    ),
];
