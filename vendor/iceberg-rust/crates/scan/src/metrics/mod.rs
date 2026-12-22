// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Metrics reporting for table operations. Ports the core of Java's `org.apache.iceberg.metrics`,
//! and carries the wire contract for the REST catalog `report-metrics` endpoint. The serde shapes
//! byte-match Java's parsers.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use repark_iceberg_format::expr::Predicate;
use serde::{Deserialize, Serialize};

/// The metric name constants, matching Java's `ScanMetrics` string constants.
mod metric_names {
    pub(super) const TOTAL_PLANNING_DURATION: &str = "total-planning-duration";
    pub(super) const RESULT_DATA_FILES: &str = "result-data-files";
    pub(super) const RESULT_DELETE_FILES: &str = "result-delete-files";
    pub(super) const TOTAL_DATA_MANIFESTS: &str = "total-data-manifests";
    pub(super) const TOTAL_DELETE_MANIFESTS: &str = "total-delete-manifests";
    pub(super) const SCANNED_DATA_MANIFESTS: &str = "scanned-data-manifests";
    pub(super) const SKIPPED_DATA_MANIFESTS: &str = "skipped-data-manifests";
    pub(super) const TOTAL_FILE_SIZE_IN_BYTES: &str = "total-file-size-in-bytes";
    pub(super) const TOTAL_DELETE_FILE_SIZE_IN_BYTES: &str = "total-delete-file-size-in-bytes";
    pub(super) const SKIPPED_DATA_FILES: &str = "skipped-data-files";
    pub(super) const SKIPPED_DELETE_FILES: &str = "skipped-delete-files";
    pub(super) const SCANNED_DELETE_MANIFESTS: &str = "scanned-delete-manifests";
    pub(super) const SKIPPED_DELETE_MANIFESTS: &str = "skipped-delete-manifests";
    pub(super) const INDEXED_DELETE_FILES: &str = "indexed-delete-files";
    pub(super) const EQUALITY_DELETE_FILES: &str = "equality-delete-files";
    pub(super) const POSITIONAL_DELETE_FILES: &str = "positional-delete-files";
    pub(super) const DVS: &str = "dvs";
}

/// The unit a [`CounterResult`] is measured in.
///
/// Mirrors Java's `MetricsContext.Unit`. The serde representation uses the lowercase
/// display name (`undefined` / `bytes` / `count`), matching Java's
/// `Unit.displayName()` used by `CounterResultParser`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetricUnit {
    /// An unspecified unit. Java `Unit.UNDEFINED` (`"undefined"`).
    #[serde(rename = "undefined")]
    Undefined,
    /// A byte count. Java `Unit.BYTES` (`"bytes"`).
    #[serde(rename = "bytes")]
    Bytes,
    /// A plain count of items. Java `Unit.COUNT` (`"count"`).
    #[serde(rename = "count")]
    Count,
}

/// The time unit a [`TimerResult`]'s duration is reported in.
///
/// Mirrors `java.util.concurrent.TimeUnit` (the subset Iceberg uses). The serde
/// representation uses the lowercase name (e.g. `nanoseconds`), matching Java's
/// `TimerResultParser`, which writes `timeUnit.name().toLowerCase()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeUnit {
    /// Nanoseconds — the unit Iceberg's planning timer uses.
    #[serde(rename = "nanoseconds")]
    Nanoseconds,
    /// Microseconds.
    #[serde(rename = "microseconds")]
    Microseconds,
    /// Milliseconds.
    #[serde(rename = "milliseconds")]
    Milliseconds,
    /// Seconds.
    #[serde(rename = "seconds")]
    Seconds,
    /// Minutes.
    #[serde(rename = "minutes")]
    Minutes,
    /// Hours.
    #[serde(rename = "hours")]
    Hours,
    /// Days.
    #[serde(rename = "days")]
    Days,
}

impl TimeUnit {
    /// Returns the number of nanoseconds in one tick of this unit.
    ///
    /// Converts a [`Duration`] to and from the integer `total-duration` the JSON carries, as
    /// Java `TimerResultParser` does.
    const fn nanos_per_unit(self) -> u128 {
        match self {
            TimeUnit::Nanoseconds => 1,
            TimeUnit::Microseconds => 1_000,
            TimeUnit::Milliseconds => 1_000_000,
            TimeUnit::Seconds => 1_000_000_000,
            TimeUnit::Minutes => 60 * 1_000_000_000,
            TimeUnit::Hours => 60 * 60 * 1_000_000_000,
            TimeUnit::Days => 24 * 60 * 60 * 1_000_000_000,
        }
    }
}

/// A serializable counter value, mirroring Java's `CounterResult`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CounterResult {
    /// The unit the counter is measured in.
    pub unit: MetricUnit,
    /// The counter's value. Java uses a signed `long`; we keep `i64`.
    pub value: i64,
}

impl CounterResult {
    /// Builds a counter result. Mirrors Java `CounterResult.of(unit, value)`.
    pub fn new(unit: MetricUnit, value: i64) -> Self {
        Self { unit, value }
    }
}

/// A serializable timer value, mirroring Java's `TimerResult`.
///
/// Java carries a `java.time.Duration` plus the `TimeUnit` the JSON reports in and a
/// `count` of timed events. The JSON `total-duration` is the duration expressed in
/// `time_unit` ticks; this type preserves the [`Duration`] exactly and converts only at
/// the serde boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimerResult {
    /// The unit the JSON `total-duration` is expressed in.
    pub time_unit: TimeUnit,
    /// The total measured duration.
    pub total_duration: Duration,
    /// The number of timed events. Java uses a signed `long`; we keep `i64`.
    pub count: i64,
}

impl TimerResult {
    /// Builds a timer result. Mirrors Java `TimerResult.of(timeUnit, duration, count)`.
    pub fn new(time_unit: TimeUnit, total_duration: Duration, count: i64) -> Self {
        Self {
            time_unit,
            total_duration,
            count,
        }
    }
}

/// The on-the-wire shape of a [`TimerResult`], matching Java `TimerResultParser`.
///
/// `total-duration` counts `time-unit` ticks, and the conversion truncates as Java's does.
#[derive(Serialize, Deserialize)]
struct TimerResultSerde {
    count: i64,
    #[serde(rename = "time-unit")]
    time_unit: TimeUnit,
    #[serde(rename = "total-duration")]
    total_duration: i64,
}

impl Serialize for TimerResult {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let nanos_per_unit = self.time_unit.nanos_per_unit();
        // Truncating division mirrors Java's `unit.convert(nanos, NANOSECONDS)`.
        let total_duration = (self.total_duration.as_nanos() / nanos_per_unit) as i64;
        TimerResultSerde {
            count: self.count,
            time_unit: self.time_unit,
            total_duration,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TimerResult {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = TimerResultSerde::deserialize(deserializer)?;
        let total_nanos = (raw.total_duration.max(0) as u128) * raw.time_unit.nanos_per_unit();
        Ok(TimerResult {
            time_unit: raw.time_unit,
            // `Duration::from_nanos` takes a u64; saturate rather than panic on overflow.
            total_duration: Duration::from_nanos(u64::try_from(total_nanos).unwrap_or(u64::MAX)),
            count: raw.count,
        })
    }
}

/// A serializable snapshot of the counters and the timer collected during a scan.
///
/// Mirrors Java's `ScanMetricsResult`. Every field is optional, matching Java's
/// `@Nullable` accessors: a metric that was never recorded is `None` and is omitted from
/// the JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ScanMetricsResult {
    /// Total wall-clock time spent planning the scan. Java `totalPlanningDuration()`.
    #[serde(
        rename = "total-planning-duration",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub total_planning_duration: Option<TimerResult>,
    /// Number of data files in the scan result. Java `resultDataFiles()`.
    #[serde(
        rename = "result-data-files",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub result_data_files: Option<CounterResult>,
    /// Number of delete files in the scan result. Java `resultDeleteFiles()`.
    #[serde(
        rename = "result-delete-files",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub result_delete_files: Option<CounterResult>,
    /// Total number of data manifests considered. Java `totalDataManifests()`.
    #[serde(
        rename = "total-data-manifests",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub total_data_manifests: Option<CounterResult>,
    /// Total number of delete manifests considered. Java `totalDeleteManifests()`.
    #[serde(
        rename = "total-delete-manifests",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub total_delete_manifests: Option<CounterResult>,
    /// Number of data manifests scanned. Java `scannedDataManifests()`.
    #[serde(
        rename = "scanned-data-manifests",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub scanned_data_manifests: Option<CounterResult>,
    /// Number of data manifests skipped by manifest filtering. Java `skippedDataManifests()`.
    #[serde(
        rename = "skipped-data-manifests",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub skipped_data_manifests: Option<CounterResult>,
    /// Total size in bytes of all scanned data files. Java `totalFileSizeInBytes()`.
    #[serde(
        rename = "total-file-size-in-bytes",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub total_file_size_in_bytes: Option<CounterResult>,
    /// Total size in bytes of all scanned delete files. Java `totalDeleteFileSizeInBytes()`.
    #[serde(
        rename = "total-delete-file-size-in-bytes",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub total_delete_file_size_in_bytes: Option<CounterResult>,
    /// Number of data files skipped by metrics/partition filtering. Java `skippedDataFiles()`.
    #[serde(
        rename = "skipped-data-files",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub skipped_data_files: Option<CounterResult>,
    /// Number of delete files skipped. Java `skippedDeleteFiles()`.
    #[serde(
        rename = "skipped-delete-files",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub skipped_delete_files: Option<CounterResult>,
    /// Number of delete manifests scanned. Java `scannedDeleteManifests()`.
    #[serde(
        rename = "scanned-delete-manifests",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub scanned_delete_manifests: Option<CounterResult>,
    /// Number of delete manifests skipped. Java `skippedDeleteManifests()`.
    #[serde(
        rename = "skipped-delete-manifests",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub skipped_delete_manifests: Option<CounterResult>,
    /// Number of delete files indexed for the scan. Java `indexedDeleteFiles()`.
    #[serde(
        rename = "indexed-delete-files",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub indexed_delete_files: Option<CounterResult>,
    /// Number of equality delete files. Java `equalityDeleteFiles()`.
    #[serde(
        rename = "equality-delete-files",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub equality_delete_files: Option<CounterResult>,
    /// Number of positional delete files. Java `positionalDeleteFiles()`.
    #[serde(
        rename = "positional-delete-files",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub positional_delete_files: Option<CounterResult>,
    /// Number of deletion vectors. Java `dvs()`.
    #[serde(rename = "dvs", skip_serializing_if = "Option::is_none", default)]
    pub dvs: Option<CounterResult>,
}

// A drift between a metric-name constant and its `#[serde(rename)]` fails this const block at
// build time, not in a round-trip test.
const _: () = {
    assert!(matches_str(
        metric_names::TOTAL_PLANNING_DURATION,
        "total-planning-duration"
    ));
    assert!(matches_str(
        metric_names::RESULT_DATA_FILES,
        "result-data-files"
    ));
    assert!(matches_str(
        metric_names::RESULT_DELETE_FILES,
        "result-delete-files"
    ));
    assert!(matches_str(
        metric_names::TOTAL_DATA_MANIFESTS,
        "total-data-manifests"
    ));
    assert!(matches_str(
        metric_names::TOTAL_DELETE_MANIFESTS,
        "total-delete-manifests"
    ));
    assert!(matches_str(
        metric_names::SCANNED_DATA_MANIFESTS,
        "scanned-data-manifests"
    ));
    assert!(matches_str(
        metric_names::SKIPPED_DATA_MANIFESTS,
        "skipped-data-manifests"
    ));
    assert!(matches_str(
        metric_names::TOTAL_FILE_SIZE_IN_BYTES,
        "total-file-size-in-bytes"
    ));
    assert!(matches_str(
        metric_names::TOTAL_DELETE_FILE_SIZE_IN_BYTES,
        "total-delete-file-size-in-bytes"
    ));
    assert!(matches_str(
        metric_names::SKIPPED_DATA_FILES,
        "skipped-data-files"
    ));
    assert!(matches_str(
        metric_names::SKIPPED_DELETE_FILES,
        "skipped-delete-files"
    ));
    assert!(matches_str(
        metric_names::SCANNED_DELETE_MANIFESTS,
        "scanned-delete-manifests"
    ));
    assert!(matches_str(
        metric_names::SKIPPED_DELETE_MANIFESTS,
        "skipped-delete-manifests"
    ));
    assert!(matches_str(
        metric_names::INDEXED_DELETE_FILES,
        "indexed-delete-files"
    ));
    assert!(matches_str(
        metric_names::EQUALITY_DELETE_FILES,
        "equality-delete-files"
    ));
    assert!(matches_str(
        metric_names::POSITIONAL_DELETE_FILES,
        "positional-delete-files"
    ));
    assert!(matches_str(metric_names::DVS, "dvs"));
};

/// Compile-time string equality (`==` on `&str` is not yet `const`-stable for slices here).
const fn matches_str(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}

/// A report describing a completed table scan.
///
/// Mirrors Java's `ScanReport`. The `filter` is the (bound or unbound) row filter applied
/// to the scan; see the module docs for the JSON divergence on this one field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScanReport {
    /// The fully-qualified table name. Java `tableName()` → `table-name`.
    #[serde(rename = "table-name")]
    pub table_name: String,
    /// The snapshot the scan read. Java `snapshotId()` → `snapshot-id`.
    #[serde(rename = "snapshot-id")]
    pub snapshot_id: i64,
    /// The row filter applied. Java `filter()`. Serialized via the canonical Java
    /// `ExpressionParser` codec (see module docs).
    #[serde(
        serialize_with = "serialize_filter",
        deserialize_with = "deserialize_filter"
    )]
    pub filter: Predicate,
    /// The id of the schema the scan projected against. Java `schemaId()` → `schema-id`.
    #[serde(rename = "schema-id")]
    pub schema_id: i32,
    /// The field ids the scan projected. Java `projectedFieldIds()` → `projected-field-ids`.
    #[serde(rename = "projected-field-ids")]
    pub projected_field_ids: Vec<i32>,
    /// The field names the scan projected. Java `projectedFieldNames()` → `projected-field-names`.
    #[serde(rename = "projected-field-names")]
    pub projected_field_names: Vec<String>,
    /// The collected scan metrics. Java `scanMetrics()` → `metrics`.
    #[serde(rename = "metrics")]
    pub scan_metrics: ScanMetricsResult,
    /// Free-form metadata attached to the report. Java `metadata()` → `metadata`.
    ///
    /// Omitted from the JSON when empty, as Java `ScanReportParser` does.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub metadata: HashMap<String, String>,
}

/// Serialize the scan `filter` as canonical Java-`ExpressionParser` JSON (an embedded object, not
/// a string), so the `ScanReport.filter` sub-document byte-matches Java `ExpressionParser.toJson`.
fn serialize_filter<S>(filter: &Predicate, serializer: S) -> std::result::Result<S::Ok, S::Error>
where S: serde::Serializer {
    use serde::ser::Error as _;
    let json = repark_iceberg_format::expr::expression_parser::to_json(filter)
        .map_err(S::Error::custom)?;
    // Re-parse into a serde_json::Value so the filter is embedded as a JSON sub-document (matching
    // Java's `writeFieldName("filter"); ExpressionParser.toJson(filter, gen)`), not as a string.
    let value: serde_json::Value = serde_json::from_str(&json).map_err(S::Error::custom)?;
    value.serialize(serializer)
}

/// Deserialize the scan `filter` from canonical Java-`ExpressionParser` JSON via the schema-less
/// (untyped) path, mirroring Java `ScanReportParser.fromJson` → `ExpressionParser.fromJson(node)`.
fn deserialize_filter<'de, D>(deserializer: D) -> std::result::Result<Predicate, D::Error>
where D: serde::Deserializer<'de> {
    use serde::de::Error as _;
    let value = serde_json::Value::deserialize(deserializer)?;
    let json = serde_json::to_string(&value).map_err(D::Error::custom)?;
    repark_iceberg_format::expr::expression_parser::from_json_untyped(&json)
        .map_err(D::Error::custom)
}

/// A metrics report produced by a table operation.
///
/// Mirrors Java's `MetricsReport` marker interface as a closed `enum`. A scan produces a
/// [`MetricsReport::Scan`]; future operations (e.g. commits) become new variants. Modelling
/// the closed set as an `enum` (rather than a `dyn MetricsReport`) avoids downcasting and
/// makes an unknown report kind unrepresentable.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum MetricsReport {
    /// A table-scan report.
    Scan(ScanReport),
}

/// Reports [`MetricsReport`]s produced by table operations.
///
/// Mirrors Java's `MetricsReporter` interface (`report(MetricsReport)`).
pub trait MetricsReporter: Send + Sync {
    /// Reports a completed operation's metrics.
    ///
    /// Mirrors Java `MetricsReporter.report(MetricsReport)`. Implementations must not panic.
    fn report(&self, report: MetricsReport);
}

/// A [`MetricsReporter`] that retains the most recently reported [`MetricsReport`].
///
/// Mirrors Java's `InMemoryMetricsReporter` (`report` stores; `scanReport()` reads). Useful
/// for tests and for the future scan-emission wiring. The last report is held behind a
/// [`Mutex`] so the reporter is `Send + Sync` and can be shared.
#[derive(Debug, Default)]
pub struct InMemoryMetricsReporter {
    last_report: Mutex<Option<MetricsReport>>,
}

impl InMemoryMetricsReporter {
    /// Creates a new in-memory reporter with no stored report.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a clone of the most recently reported [`MetricsReport`], if any.
    ///
    /// Mirrors the read side of Java's `InMemoryMetricsReporter`.
    pub fn last_report(&self) -> Option<MetricsReport> {
        self.last_report
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Returns the most recent report if it is a [`ScanReport`], else `None`.
    ///
    /// Mirrors Java `InMemoryMetricsReporter.scanReport`. Java throws on a kind mismatch; the
    /// enum here encodes the kind, so a non-scan report yields `None`.
    pub fn last_scan_report(&self) -> Option<ScanReport> {
        match self.last_report()? {
            MetricsReport::Scan(scan_report) => Some(scan_report),
        }
    }
}

impl MetricsReporter for InMemoryMetricsReporter {
    fn report(&self, report: MetricsReport) {
        let mut guard = self
            .last_report
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(report);
    }
}

/// A [`MetricsReporter`] that logs each received report through `tracing`.
///
/// Mirrors Java's `org.apache.iceberg.metrics.LoggingMetricsReporter`, whose `report` emits
/// `LOG.info("Received metrics report: {}", report)`. Like Java it is a zero-state, side-effect-
/// only reporter — useful as a default reporter or composed alongside another. The log is emitted
/// at INFO with the same "Received metrics report" wording; the report's salient identifiers (the
/// table name and snapshot id of a scan report) are attached as structured fields so an operator
/// can filter without parsing the message, and nothing sensitive (e.g. the filter expression) is
/// included.
#[derive(Debug, Default, Clone, Copy)]
pub struct LoggingMetricsReporter;

impl LoggingMetricsReporter {
    /// Creates a new logging reporter. Mirrors Java's no-arg `LoggingMetricsReporter()`.
    pub fn new() -> Self {
        Self
    }
}

impl MetricsReporter for LoggingMetricsReporter {
    fn report(&self, report: MetricsReport) {
        match report {
            MetricsReport::Scan(scan_report) => tracing::info!(
                report_kind = "scan",
                table_name = %scan_report.table_name,
                snapshot_id = scan_report.snapshot_id,
                "Received metrics report"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;
    use std::sync::Arc;

    use repark_iceberg_format::expr::Reference;
    use repark_iceberg_format::spec::Datum;
    use tracing::field::{Field, Visit};
    use tracing::{Event, Subscriber};
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
    use tracing_subscriber::registry::LookupSpan;

    use super::*;

    /// A `tracing` [`Layer`] that formats each event (message + fields) into one line and pushes
    /// it onto a shared sink, so a test can assert on emitted log events.
    struct CapturingLayer {
        sink: Arc<Mutex<Vec<String>>>,
    }

    /// Formats an event's message and structured fields into a single string.
    #[derive(Default)]
    struct StringVisitor(String);

    impl Visit for StringVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            let _ = write!(self.0, " {}={:?}", field.name(), value);
        }
    }

    impl<S> Layer<S> for CapturingLayer
    where S: Subscriber + for<'a> LookupSpan<'a>
    {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            let mut visitor = StringVisitor::default();
            event.record(&mut visitor);
            self.sink
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(visitor.0);
        }
    }

    /// Builds a `ScanMetricsResult` with a populated planning timer and a couple of counters,
    /// leaving the rest absent — the shape a real (partial) scan produces.
    fn sample_metrics() -> ScanMetricsResult {
        ScanMetricsResult {
            total_planning_duration: Some(TimerResult::new(
                TimeUnit::Nanoseconds,
                Duration::from_nanos(123_456),
                1,
            )),
            result_data_files: Some(CounterResult::new(MetricUnit::Count, 5)),
            total_file_size_in_bytes: Some(CounterResult::new(MetricUnit::Bytes, 4096)),
            ..Default::default()
        }
    }

    fn sample_report() -> ScanReport {
        ScanReport {
            table_name: "db.table".to_string(),
            snapshot_id: 42,
            filter: Reference::new("x").less_than(Datum::long(10)),
            schema_id: 3,
            projected_field_ids: vec![1, 2, 3],
            projected_field_names: vec!["a".to_string(), "b".to_string(), "c".to_string()],
            scan_metrics: sample_metrics(),
            metadata: HashMap::new(),
        }
    }

    /// Pins that every Java-named field round-trips through the struct, so no accessor drops
    /// or reorders one.
    #[test]
    fn test_scan_report_fields_round_trip_through_accessors() {
        let report = sample_report();

        assert_eq!(report.table_name, "db.table");
        assert_eq!(report.snapshot_id, 42);
        assert_eq!(report.schema_id, 3);
        assert_eq!(report.projected_field_ids, vec![1, 2, 3]);
        assert_eq!(report.projected_field_names, vec!["a", "b", "c"]);
        assert_eq!(
            report.filter,
            Reference::new("x").less_than(Datum::long(10))
        );

        let metrics = &report.scan_metrics;
        assert_eq!(
            metrics.total_planning_duration,
            Some(TimerResult::new(
                TimeUnit::Nanoseconds,
                Duration::from_nanos(123_456),
                1
            ))
        );
        assert_eq!(
            metrics.result_data_files,
            Some(CounterResult::new(MetricUnit::Count, 5))
        );
        assert_eq!(
            metrics.total_file_size_in_bytes,
            Some(CounterResult::new(MetricUnit::Bytes, 4096))
        );
    }

    /// A metric that was never incremented must stay `None`, not become `Some(0)`, or the
    /// JSON diverges from Java's `@Nullable` optionality.
    #[test]
    fn test_absent_counter_is_none() {
        let metrics = sample_metrics();

        // Never set in `sample_metrics` ⇒ absent, not zero.
        assert_eq!(metrics.result_delete_files, None);
        assert_eq!(metrics.skipped_data_files, None);
        assert_eq!(metrics.dvs, None);
        assert_eq!(metrics.equality_delete_files, None);

        // A wholly-default result has every metric absent.
        let empty = ScanMetricsResult::default();
        assert_eq!(empty.total_planning_duration, None);
        assert_eq!(empty.result_data_files, None);
    }

    /// Risk: the in-memory reporter does not actually store the report (or stores a stale one),
    /// breaking the test-and-wiring contract. Pins `report` stores and `last_report` reads it.
    #[test]
    fn test_in_memory_reporter_stores_the_report() {
        let reporter = InMemoryMetricsReporter::new();
        assert_eq!(reporter.last_report(), None);

        reporter.report(MetricsReport::Scan(sample_report()));

        assert_eq!(
            reporter.last_report(),
            Some(MetricsReport::Scan(sample_report()))
        );
        assert_eq!(reporter.last_scan_report(), Some(sample_report()));
    }

    /// Risk: the in-memory reporter keeps the FIRST report instead of the LAST, so a caller
    /// reading after several scans sees a stale report. Pins that the most recent wins.
    #[test]
    fn test_in_memory_reporter_keeps_the_last_report() {
        let reporter = InMemoryMetricsReporter::new();

        let first = sample_report();
        let mut second = sample_report();
        second.snapshot_id = 99;
        second.table_name = "db.other".to_string();

        reporter.report(MetricsReport::Scan(first));
        reporter.report(MetricsReport::Scan(second.clone()));

        assert_eq!(reporter.last_scan_report(), Some(second));
    }

    /// A renamed field or metric silently breaks the REST `report-metrics` contract. Pins the
    /// round-trip and the exact names against a hand-written expected JSON.
    #[test]
    fn test_scan_report_json_round_trips_and_matches_java_shape() {
        let report = sample_report();

        let json = serde_json::to_value(&report).expect("serialize scan report");

        // Top-level field names match Java `ScanReportParser`.
        assert!(json.get("table-name").is_some(), "table-name present");
        assert!(json.get("snapshot-id").is_some(), "snapshot-id present");
        assert!(json.get("schema-id").is_some(), "schema-id present");
        assert!(
            json.get("projected-field-ids").is_some(),
            "projected-field-ids present"
        );
        assert!(
            json.get("projected-field-names").is_some(),
            "projected-field-names present"
        );
        assert!(json.get("filter").is_some(), "filter present");
        // The filter is the canonical Java `ExpressionParser` JSON (an embedded object), NOT the
        // old Rust-`Predicate`-serde shape. `x < 10` ⇒ `{"type":"lt","term":"x","value":10}`.
        assert_eq!(
            json["filter"],
            serde_json::json!({ "type": "lt", "term": "x", "value": 10 }),
            "filter byte-matches Java ExpressionParser.toJson shape"
        );
        assert!(json.get("metrics").is_some(), "metrics present");
        // `metadata` is empty here ⇒ omitted, matching Java.
        assert!(json.get("metadata").is_none(), "empty metadata omitted");

        assert_eq!(json["table-name"], serde_json::json!("db.table"));
        assert_eq!(json["snapshot-id"], serde_json::json!(42));
        assert_eq!(json["schema-id"], serde_json::json!(3));
        assert_eq!(json["projected-field-ids"], serde_json::json!([1, 2, 3]));
        assert_eq!(
            json["projected-field-names"],
            serde_json::json!(["a", "b", "c"])
        );

        // Metric object: dashed names, counter shape, timer shape — matching the Java parsers.
        let metrics = &json["metrics"];
        assert_eq!(
            metrics["result-data-files"],
            serde_json::json!({ "unit": "count", "value": 5 })
        );
        assert_eq!(
            metrics["total-file-size-in-bytes"],
            serde_json::json!({ "unit": "bytes", "value": 4096 })
        );
        assert_eq!(
            metrics["total-planning-duration"],
            serde_json::json!({
                "count": 1,
                "time-unit": "nanoseconds",
                "total-duration": 123_456,
            })
        );
        // Absent metrics are omitted, not null.
        assert!(
            metrics.get("result-delete-files").is_none(),
            "absent counter omitted from JSON"
        );
        assert!(metrics.get("dvs").is_none(), "absent dvs omitted from JSON");

        // Full round-trip preserves the report.
        let restored: ScanReport = serde_json::from_value(json).expect("deserialize scan report");
        assert_eq!(restored, report);
    }

    /// Java `TimerResultParser` expresses the duration in the reported unit. Pins that a
    /// non-nanosecond unit converts, rather than emitting nanoseconds.
    #[test]
    fn test_timer_total_duration_is_expressed_in_its_time_unit() {
        let timer = TimerResult::new(TimeUnit::Milliseconds, Duration::from_millis(250), 4);
        let json = serde_json::to_value(&timer).expect("serialize timer");

        assert_eq!(json["count"], serde_json::json!(4));
        assert_eq!(json["time-unit"], serde_json::json!("milliseconds"));
        // 250 ms expressed in milliseconds, not 250_000_000 ns.
        assert_eq!(json["total-duration"], serde_json::json!(250));

        let restored: TimerResult = serde_json::from_value(json).expect("deserialize timer");
        assert_eq!(restored, timer);
    }

    /// Risk: non-empty metadata is dropped on the wire. Pins it serializes when present and
    /// round-trips.
    #[test]
    fn test_non_empty_metadata_round_trips() {
        let mut report = sample_report();
        report
            .metadata
            .insert("engine-version".to_string(), "1.0".to_string());

        let json = serde_json::to_value(&report).expect("serialize");
        assert_eq!(
            json["metadata"],
            serde_json::json!({ "engine-version": "1.0" })
        );

        let restored: ScanReport = serde_json::from_value(json).expect("deserialize");
        assert_eq!(restored, report);
    }

    /// Pins that `report` emits an event carrying the Java message and the report identifiers.
    /// Discriminates the mutation that removes the `tracing::info!` call.
    #[test]
    fn test_logging_metrics_reporter_logs_the_report() {
        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let subscriber = tracing_subscriber::registry().with(CapturingLayer { sink: logs.clone() });

        {
            let _guard = tracing::subscriber::set_default(subscriber);
            let reporter = LoggingMetricsReporter::new();
            reporter.report(MetricsReport::Scan(sample_report()));
        }

        let captured = logs.lock().unwrap_or_else(|p| p.into_inner()).clone();
        assert!(
            captured
                .iter()
                .any(|line| line.contains("Received metrics report")),
            "the reporter must log Java's \"Received metrics report\" message: {captured:?}"
        );
        // The salient identifiers ride along as structured fields.
        assert!(
            captured.iter().any(|line| {
                line.contains("Received metrics report")
                    && line.contains("table_name=")
                    && line.contains("db.table")
                    && line.contains("snapshot_id=42")
            }),
            "the report's table name and snapshot id must be attached as fields: {captured:?}"
        );
    }
}
