use crate::choices::{PartitionOverwriteMode, TimeParserPolicy, TimestampType};
use crate::declaration::{
    Choice, Declared, Difference, Flag, Int, Minimum, Prefix, Spark, Text, Zone,
};

const NO_MACHINE_READ: &str = "RePark reads nothing from the machine it runs on (rule 7), so a query answers alike everywhere";

pub const ANSI_ENABLED: Flag = Flag {
    key: "spark.sql.ansi.enabled",
    default: true,
    difference: None,
};
pub const ANSI_DOUBLE_QUOTED_IDENTIFIERS: Flag = Flag {
    key: "spark.sql.ansi.doubleQuotedIdentifiers",
    default: false,
    difference: None,
};
pub const CASE_SENSITIVE: Flag = Flag {
    key: "spark.sql.caseSensitive",
    default: false,
    difference: None,
};
pub const FAIL_AMBIGUOUS_SELF_JOIN: Flag = Flag {
    key: "spark.sql.analyzer.failAmbiguousSelfJoin",
    default: true,
    difference: None,
};
pub const SELF_JOIN_AUTO_RESOLVE_AMBIGUITY: Flag = Flag {
    key: "spark.sql.selfJoinAutoResolveAmbiguity",
    default: true,
    difference: None,
};
pub const DECIMAL_RETAIN_FRACTION_DIGITS_ON_TRUNCATE: Flag = Flag {
    key: "spark.sql.legacy.decimal.retainFractionDigitsOnTruncate",
    default: false,
    difference: None,
};
pub const LITERAL_PICK_MINIMUM_PRECISION: Flag = Flag {
    key: "spark.sql.legacy.literal.pickMinimumPrecision",
    default: true,
    difference: None,
};
pub const DECIMAL_ALLOW_PRECISION_LOSS: Flag = Flag {
    key: "spark.sql.decimalOperations.allowPrecisionLoss",
    default: true,
    difference: None,
};
pub const PRESERVE_CHAR_VARCHAR_TYPE_INFO: Flag = Flag {
    key: "spark.sql.preserveCharVarcharTypeInfo",
    default: false,
    difference: None,
};
pub const LEGACY_DATETIME_TO_STRING: Flag = Flag {
    key: "spark.sql.legacy.typeCoercion.datetimeToString.enabled",
    default: false,
    difference: None,
};
pub const CONCAT_BINARY_AS_STRING: Flag = Flag {
    key: "spark.sql.function.concatBinaryAsString",
    default: false,
    difference: None,
};
pub const ELT_OUTPUT_AS_STRING: Flag = Flag {
    key: "spark.sql.function.eltOutputAsString",
    default: false,
    difference: None,
};
pub const TIME_TYPE_ENABLED: Flag = Flag {
    key: "spark.sql.timeType.enabled",
    default: false,
    difference: None,
};
pub const LEGACY_INTERVAL_ENABLED: Flag = Flag {
    key: "spark.sql.legacy.interval.enabled",
    default: false,
    difference: None,
};
pub const LEGACY_NEGATIVE_DECIMAL_SCALE: Flag = Flag {
    key: "spark.sql.legacy.allowNegativeScaleOfDecimal",
    default: false,
    difference: None,
};
pub const LEGACY_CHAR_VARCHAR_AS_STRING: Flag = Flag {
    key: "spark.sql.legacy.charVarcharAsString",
    default: false,
    difference: None,
};
pub const CHAR_AS_VARCHAR: Flag = Flag {
    key: "spark.sql.charAsVarchar",
    default: false,
    difference: None,
};
pub const READ_SIDE_CHAR_PADDING: Flag = Flag {
    key: "spark.sql.readSideCharPadding",
    default: true,
    difference: None,
};
pub const GEOSPATIAL_ENABLED: Flag = Flag {
    key: "spark.sql.geospatial.enabled",
    default: false,
    difference: None,
};
pub const LEGACY_LPAD_RPAD_STRING: Flag = Flag {
    key: "spark.sql.legacy.lpadRpadAlwaysReturnString",
    default: false,
    difference: None,
};
pub const LEGACY_EXPONENT_LITERAL_AS_DECIMAL: Flag = Flag {
    key: "spark.sql.legacy.exponentLiteralAsDecimal.enabled",
    default: false,
    difference: None,
};
pub const STABLE_DERIVED_COLUMN_ALIAS: Flag = Flag {
    key: "spark.sql.stableDerivedColumnAlias.enabled",
    default: false,
    difference: None,
};
pub const PARTITION_COLUMN_TYPE_INFERENCE: Flag = Flag {
    key: "spark.sql.sources.partitionColumnTypeInference.enabled",
    default: true,
    difference: None,
};
pub const ESCAPED_STRING_LITERALS: Flag = Flag {
    key: "spark.sql.parser.escapedStringLiterals",
    default: false,
    difference: None,
};
pub const ANSI_ENFORCE_RESERVED_KEYWORDS: Flag = Flag {
    key: "spark.sql.ansi.enforceReservedKeywords",
    default: false,
    difference: None,
};
pub const LEGACY_CONSECUTIVE_STRING_LITERALS: Flag = Flag {
    key: "spark.sql.legacy.consecutiveStringLiterals.enabled",
    default: false,
    difference: None,
};
pub const INFER_NESTED_DICT_AS_STRUCT: Flag = Flag {
    key: "spark.sql.pyspark.inferNestedDictAsStruct.enabled",
    default: true,
    difference: Some(Difference {
        spark_default: "false",
        reason: "nested dict rows become structs without a schema; the facade's declared divergence",
        release: "1.5.10",
    }),
};
pub const INFER_ARRAY_TYPE_FROM_FIRST_ELEMENT: Flag = Flag {
    key: "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled",
    default: false,
    difference: None,
};
pub const CROSS_JOIN_ENABLED: Flag = Flag {
    key: "spark.sql.crossJoin.enabled",
    default: true,
    difference: None,
};
pub const EAGER_EVAL_ENABLED: Flag = Flag {
    key: "spark.sql.repl.eagerEval.enabled",
    default: false,
    difference: None,
};

pub const SHUFFLE_PARTITIONS: Int = Int {
    key: "spark.sql.shuffle.partitions",
    default: 200,
    minimum: Some(Minimum {
        value: 1,
        requirement: "The value of spark.sql.shuffle.partitions must be positive",
    }),
    difference: None,
};
pub const ARROW_MAX_RECORDS_PER_BATCH: Int = Int {
    key: "spark.sql.execution.arrow.maxRecordsPerBatch",
    default: 10000,
    minimum: None,
    difference: None,
};
pub const PIVOT_MAX_VALUES: Int = Int {
    key: "spark.sql.pivotMaxValues",
    default: 10000,
    minimum: None,
    difference: None,
};
pub const TRANSPOSE_MAX_VALUES: Int = Int {
    key: "spark.sql.transposeMaxValues",
    default: 500,
    minimum: None,
    difference: None,
};
pub const EAGER_EVAL_MAX_NUM_ROWS: Int = Int {
    key: "spark.sql.repl.eagerEval.maxNumRows",
    default: 20,
    minimum: None,
    difference: None,
};
pub const EAGER_EVAL_TRUNCATE: Int = Int {
    key: "spark.sql.repl.eagerEval.truncate",
    default: 20,
    minimum: None,
    difference: None,
};

pub const PARTITION_OVERWRITE_MODE: Choice<PartitionOverwriteMode> = Choice {
    key: "spark.sql.sources.partitionOverwriteMode",
    default: PartitionOverwriteMode::Static,
    difference: None,
};
pub const TIME_PARSER_POLICY: Choice<TimeParserPolicy> = Choice {
    key: "spark.sql.legacy.timeParserPolicy",
    default: TimeParserPolicy::Corrected,
    difference: None,
};
pub const TIMESTAMP_TYPE: Choice<TimestampType> = Choice {
    key: "spark.sql.timestampType",
    default: TimestampType::TimestampLtz,
    difference: None,
};

pub const SESSION_TIME_ZONE: Zone = Zone {
    key: "spark.sql.session.timeZone",
    default: "UTC",
    difference: Some(Difference {
        spark_default: "the JVM's default time zone",
        reason: NO_MACHINE_READ,
        release: "1.5.10",
    }),
};

pub const DEFAULT_CATALOG: Text = Text {
    key: "spark.sql.defaultCatalog",
    default: Some("spark_catalog"),
    spark: Spark::Session,
    difference: None,
};
pub const COLUMN_NAME_OF_CORRUPT_RECORD: Text = Text {
    key: "spark.sql.columnNameOfCorruptRecord",
    default: Some("_corrupt_record"),
    spark: Spark::Session,
    difference: None,
};
pub const WAREHOUSE_DIR: Text = Text {
    key: "spark.sql.warehouse.dir",
    default: None,
    spark: Spark::Static,
    difference: Some(Difference {
        spark_default: "spark-warehouse under the working directory, as a file URI",
        reason: NO_MACHINE_READ,
        release: "1.5.10",
    }),
};

const fn undeclared(key: &'static str) -> Text {
    Text {
        key,
        default: None,
        spark: Spark::Undeclared,
        difference: None,
    }
}

pub const COLLATION_TRIM_ENABLED: Text = undeclared("spark.sql.collation.trim.enabled");
pub const ICEBERG_MERGE_SCHEMA: Text = undeclared("spark.sql.iceberg.merge-schema");
pub const ICEBERG_COMPRESSION_CODEC: Text = undeclared("spark.sql.iceberg.compression-codec");
pub const ICEBERG_COMPRESSION_LEVEL: Text = undeclared("spark.sql.iceberg.compression-level");
pub const WAP_BRANCH: Text = undeclared("spark.wap.branch");
pub const WAP_ID: Text = undeclared("spark.wap.id");
pub const S3A_ENDPOINT: Text = undeclared("spark.hadoop.fs.s3a.endpoint");
pub const S3A_ENDPOINT_REGION: Text = undeclared("spark.hadoop.fs.s3a.endpoint.region");
pub const S3A_PATH_STYLE_ACCESS: Text = undeclared("spark.hadoop.fs.s3a.path.style.access");
pub const S3A_CONNECTION_SSL_ENABLED: Text =
    undeclared("spark.hadoop.fs.s3a.connection.ssl.enabled");
pub const MEMORY_LIMIT_GB: Text = undeclared("spark.repark.memory.limit.gb");
pub const DEFAULT_NAMESPACE: Text = undeclared("spark.sql.defaultNamespace");
pub const APP_NAME: Text = undeclared("spark.app.name");
pub const MASTER: Text = undeclared("spark.master");

pub const CATALOG: Prefix = Prefix {
    prefix: "spark.sql.catalog.",
};
pub const ICEBERG_SNAPSHOT_PROPERTY: Prefix = Prefix {
    prefix: "spark.sql.iceberg.snapshot-property.",
};

pub const DECLARED: &[&dyn Declared] = &[
    &ANSI_ENABLED,
    &ANSI_DOUBLE_QUOTED_IDENTIFIERS,
    &CASE_SENSITIVE,
    &FAIL_AMBIGUOUS_SELF_JOIN,
    &SELF_JOIN_AUTO_RESOLVE_AMBIGUITY,
    &DECIMAL_RETAIN_FRACTION_DIGITS_ON_TRUNCATE,
    &LITERAL_PICK_MINIMUM_PRECISION,
    &DECIMAL_ALLOW_PRECISION_LOSS,
    &PRESERVE_CHAR_VARCHAR_TYPE_INFO,
    &LEGACY_DATETIME_TO_STRING,
    &CONCAT_BINARY_AS_STRING,
    &ELT_OUTPUT_AS_STRING,
    &TIME_TYPE_ENABLED,
    &LEGACY_INTERVAL_ENABLED,
    &LEGACY_NEGATIVE_DECIMAL_SCALE,
    &LEGACY_CHAR_VARCHAR_AS_STRING,
    &CHAR_AS_VARCHAR,
    &READ_SIDE_CHAR_PADDING,
    &GEOSPATIAL_ENABLED,
    &LEGACY_LPAD_RPAD_STRING,
    &LEGACY_EXPONENT_LITERAL_AS_DECIMAL,
    &COLLATION_TRIM_ENABLED,
    &STABLE_DERIVED_COLUMN_ALIAS,
    &PARTITION_COLUMN_TYPE_INFERENCE,
    &ESCAPED_STRING_LITERALS,
    &ANSI_ENFORCE_RESERVED_KEYWORDS,
    &LEGACY_CONSECUTIVE_STRING_LITERALS,
    &INFER_NESTED_DICT_AS_STRUCT,
    &INFER_ARRAY_TYPE_FROM_FIRST_ELEMENT,
    &CROSS_JOIN_ENABLED,
    &EAGER_EVAL_ENABLED,
    &SHUFFLE_PARTITIONS,
    &ARROW_MAX_RECORDS_PER_BATCH,
    &PIVOT_MAX_VALUES,
    &TRANSPOSE_MAX_VALUES,
    &EAGER_EVAL_MAX_NUM_ROWS,
    &EAGER_EVAL_TRUNCATE,
    &PARTITION_OVERWRITE_MODE,
    &TIME_PARSER_POLICY,
    &TIMESTAMP_TYPE,
    &SESSION_TIME_ZONE,
    &DEFAULT_CATALOG,
    &COLUMN_NAME_OF_CORRUPT_RECORD,
    &WAREHOUSE_DIR,
    &ICEBERG_MERGE_SCHEMA,
    &ICEBERG_COMPRESSION_CODEC,
    &ICEBERG_COMPRESSION_LEVEL,
    &WAP_BRANCH,
    &WAP_ID,
    &S3A_ENDPOINT,
    &S3A_ENDPOINT_REGION,
    &S3A_PATH_STYLE_ACCESS,
    &S3A_CONNECTION_SSL_ENABLED,
    &MEMORY_LIMIT_GB,
    &DEFAULT_NAMESPACE,
    &APP_NAME,
    &MASTER,
];

pub const PREFIXES: &[&Prefix] = &[&CATALOG, &ICEBERG_SNAPSHOT_PROPERTY];

#[must_use]
pub fn declaration(key: &str) -> Option<&'static dyn Declared> {
    DECLARED
        .iter()
        .copied()
        .find(|declared| declared.key() == key)
}
