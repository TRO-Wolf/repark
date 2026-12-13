use crate::declaration::Options;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionOverwriteMode {
    Static,
    Dynamic,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeParserPolicy {
    Exception,
    Legacy,
    Corrected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimestampType {
    TimestampNtz,
    TimestampLtz,
}

impl Options for PartitionOverwriteMode {
    const ALL: &'static [Self] = &[
        PartitionOverwriteMode::Static,
        PartitionOverwriteMode::Dynamic,
    ];
    fn name(self) -> &'static str {
        match self {
            PartitionOverwriteMode::Static => "STATIC",
            PartitionOverwriteMode::Dynamic => "DYNAMIC",
        }
    }
}

impl Options for TimeParserPolicy {
    const ALL: &'static [Self] = &[
        TimeParserPolicy::Exception,
        TimeParserPolicy::Legacy,
        TimeParserPolicy::Corrected,
    ];
    fn name(self) -> &'static str {
        match self {
            TimeParserPolicy::Exception => "EXCEPTION",
            TimeParserPolicy::Legacy => "LEGACY",
            TimeParserPolicy::Corrected => "CORRECTED",
        }
    }
}

impl Options for TimestampType {
    const ALL: &'static [Self] = &[TimestampType::TimestampNtz, TimestampType::TimestampLtz];
    fn name(self) -> &'static str {
        match self {
            TimestampType::TimestampNtz => "TIMESTAMP_NTZ",
            TimestampType::TimestampLtz => "TIMESTAMP_LTZ",
        }
    }
}
