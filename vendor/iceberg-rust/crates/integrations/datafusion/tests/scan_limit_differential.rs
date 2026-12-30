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

mod scan_differential_bed;

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::displayable;
use iceberg::spec::{DataFileFormat, PrimitiveType, Type};
use scan_differential_bed::{Bed, FLOATS, MICROS, Rng, STRINGS};

const OPS: [&str; 6] = ["=", "<>", "<", "<=", ">", ">="];
const PARTITIONS: [usize; 2] = [1, 16];

struct Column {
    name: String,
    kind: PrimitiveType,
}

fn literal(rng: &mut Rng, kind: &PrimitiveType) -> String {
    match kind {
        PrimitiveType::Int | PrimitiveType::Long => {
            format!("{}", i64::try_from(rng.below(18)).unwrap_or(0) - 4)
        }
        PrimitiveType::Float | PrimitiveType::Double => {
            let value = *rng.pick(&FLOATS);
            if value.is_nan() {
                "CAST('NaN' AS DOUBLE)".to_string()
            } else {
                format!("CAST({value:?} AS DOUBLE)")
            }
        }
        PrimitiveType::Decimal { .. } => {
            let mantissa = i64::try_from(rng.below(45)).unwrap_or(0) * 25 - 550;
            if rng.chance(50) {
                format!("CAST('{}' AS DECIMAL(9,2))", decimal_text(mantissa, 2))
            } else {
                format!("{}", mantissa / 100)
            }
        }
        PrimitiveType::Date => format!("DATE '1970-01-{:02}'", 1 + rng.below(23)),
        PrimitiveType::Timestamp => format!("to_timestamp_micros({})", rng.pick(&MICROS)),
        PrimitiveType::String => format!("'{}'", rng.pick(&STRINGS)),
        PrimitiveType::Boolean => if rng.chance(50) { "true" } else { "false" }.to_string(),
        other => panic!("no literal for {other:?}"),
    }
}

fn decimal_text(mantissa: i64, scale: u32) -> String {
    let divisor = 10u64.pow(scale);
    let sign = if mantissa < 0 { "-" } else { "" };
    let magnitude = mantissa.unsigned_abs();
    format!(
        "{sign}{}.{:0width$}",
        magnitude / divisor,
        magnitude % divisor,
        width = usize::try_from(scale).unwrap_or(0)
    )
}

fn leaf(rng: &mut Rng, columns: &[Column]) -> String {
    let column = rng.pick(columns);
    let name = column.name.as_str();
    let kind = &column.kind;
    let a = literal(rng, kind);
    let b = literal(rng, kind);
    match rng.below(10) {
        0..=3 => format!("{name} {} {a}", rng.pick(&OPS)),
        4 => format!("{name} IN ({a}, {b})"),
        5 => format!("{name} IS NULL"),
        6 => format!("{name} IS NOT NULL"),
        7 => format!("{name} BETWEEN {a} AND {b}"),
        8 if matches!(kind, PrimitiveType::String) => {
            format!("{name} LIKE '{}%'", rng.pick(&STRINGS))
        }
        _ => format!("NOT ({name} {} {a})", rng.pick(&OPS)),
    }
}

fn filter(rng: &mut Rng, columns: &[Column], depth: usize) -> String {
    if depth == 0 || rng.chance(45) {
        return leaf(rng, columns);
    }
    let left = filter(rng, columns, depth - 1);
    let right = filter(rng, columns, depth - 1);
    if rng.chance(65) {
        format!("({left}) AND ({right})")
    } else {
        format!("({left}) OR ({right})")
    }
}

fn predicate_columns(predicate: &str, columns: &[Column]) -> Vec<String> {
    let named: std::collections::BTreeSet<&str> = predicate
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .collect();
    let mut chosen: Vec<String> = Vec::new();
    for column in columns {
        let name = column.name.split('[').next().unwrap_or("");
        if named.contains(name) && !chosen.iter().any(|seen| seen == name) {
            chosen.push(name.to_string());
        }
    }
    chosen
}

fn columns_of(schema: &iceberg::spec::Schema) -> Vec<Column> {
    let mut columns: Vec<Column> = schema
        .as_struct()
        .fields()
        .iter()
        .filter_map(|field| match field.field_type.as_ref() {
            Type::Primitive(kind) if field.name != "id" => Some(Column {
                name: field.name.clone(),
                kind: kind.clone(),
            }),
            _ => None,
        })
        .collect();
    columns.push(Column {
        name: "id".to_string(),
        kind: PrimitiveType::Long,
    });
    if schema.field_by_name("st").is_some() {
        columns.push(Column {
            name: "st['a']".to_string(),
            kind: PrimitiveType::Int,
        });
    }
    columns
}

fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut found = Vec::new();
    for batch in batches {
        let formatters: Vec<ArrayFormatter> = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &options).expect("formatter"))
            .collect();
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = formatters
                .iter()
                .map(|formatter| formatter.value(row).to_string())
                .collect();
            found.push(cells.join("|"));
        }
    }
    found
}

fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .filter_map(|batch| batch.column_by_name("id"))
        .flat_map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id is Int64")
                .values()
                .to_vec()
        })
        .collect()
}

async fn collect(context: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>, String> {
    let frame = context.sql(sql).await.map_err(|error| error.to_string())?;
    frame.collect().await.map_err(|error| error.to_string())
}

async fn capped(context: &SessionContext, sql: &str) -> bool {
    let frame = context.sql(sql).await.expect("plan");
    let plan = frame.create_physical_plan().await.expect("physical plan");
    displayable(plan.as_ref())
        .indent(false)
        .to_string()
        .lines()
        .any(|line| line.contains("IcebergTableScan") && line.contains(" fetch="))
}

fn cases(rng: &mut Rng, qualifying: usize, total: usize) -> Vec<(usize, usize)> {
    let mut chosen = vec![
        (0, 0),
        (1, 0),
        (2, 0),
        (3, 0),
        (7, 0),
        (64, 0),
        (257, 0),
        (qualifying / 2, 0),
        (qualifying.saturating_sub(1), 0),
        (qualifying, 0),
        (qualifying + 1, 0),
        (total + 5, 0),
        (3, 2),
        (10, 1 + rng.below(9)),
        (qualifying / 2 + 1, qualifying / 3),
        (5, qualifying.saturating_sub(2)),
    ];
    chosen.sort_unstable();
    chosen.dedup();
    chosen
}

#[derive(Default)]
struct Outcome {
    tables: usize,
    files: usize,
    filters: usize,
    queries: usize,
    capped: [usize; 2],
    uncapped: [usize; 2],
    rows_checked: usize,
    whole_file_tables: usize,
    count_queries: usize,
    empty_projection_scans: [usize; 2],
}

fn count_of(batches: &[RecordBatch]) -> usize {
    let values: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count(*) is Int64")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(values.len(), 1, "a count returns one row");
    usize::try_from(values[0]).expect("a count is not negative")
}

async fn empty_projection_scan(context: &SessionContext, sql: &str) -> bool {
    let frame = context.sql(sql).await.expect("plan");
    let plan = frame.create_physical_plan().await.expect("physical plan");
    displayable(plan.as_ref())
        .indent(false)
        .to_string()
        .lines()
        .any(|line| line.contains("IcebergTableScan projection:[] "))
}

async fn check_counts(
    contexts: &[SessionContext],
    reference: &SessionContext,
    clause: &str,
    rng: &mut Rng,
    total: usize,
    label: &str,
    outcome: &mut Outcome,
) {
    let expected = collect(reference, &format!("SELECT count(*) FROM m{clause}"))
        .await
        .unwrap_or_else(|error| panic!("{label}: reference count failed: {error}"));
    let qualifying = count_of(&expected);
    let ones = format!("SELECT 1 FROM c.diff.t{clause}");
    for (slot, context) in contexts.iter().enumerate() {
        let partitions = PARTITIONS[slot];
        let all = format!("SELECT count(*) FROM c.diff.t{clause}");
        let counted = collect(context, &all)
            .await
            .unwrap_or_else(|error| panic!("{label}: {all} on {partitions}: {error}"));
        assert_eq!(
            count_of(&counted),
            qualifying,
            "{label}: {all} on {partitions} partitions"
        );
        let found = collect(context, &ones)
            .await
            .unwrap_or_else(|error| panic!("{label}: {ones} on {partitions}: {error}"));
        assert_eq!(
            found.iter().map(RecordBatch::num_rows).sum::<usize>(),
            qualifying,
            "{label}: {ones} on {partitions} partitions"
        );
        for (limit, offset) in cases(rng, qualifying, total) {
            let wanted = limit.min(qualifying.saturating_sub(offset));
            let over = format!(
                "SELECT count(*) FROM (SELECT * FROM c.diff.t{clause} LIMIT {limit} OFFSET \
                 {offset}) AS limited"
            );
            let counted = collect(context, &over)
                .await
                .unwrap_or_else(|error| panic!("{label}: {over} on {partitions}: {error}"));
            assert_eq!(
                count_of(&counted),
                wanted,
                "{label}: {over} on {partitions} partitions, want min({limit}, {qualifying} - \
                 {offset})"
            );
            let sql = format!("{ones} LIMIT {limit} OFFSET {offset}");
            let found = collect(context, &sql)
                .await
                .unwrap_or_else(|error| panic!("{label}: {sql} on {partitions}: {error}"));
            assert_eq!(
                found.iter().map(RecordBatch::num_rows).sum::<usize>(),
                wanted,
                "{label}: {sql} on {partitions} partitions, want min({limit}, {qualifying} - \
                 {offset})"
            );
            for text in [&over, &sql] {
                if empty_projection_scan(context, text).await {
                    outcome.empty_projection_scans[slot] += 1;
                }
            }
            outcome.count_queries += 2;
        }
        outcome.count_queries += 2;
    }
}

async fn register_reference(bed: &Bed, label: &str) -> (SessionContext, usize) {
    let reference = bed.context(1).await;
    let everything = collect(&reference, "SELECT * FROM c.diff.t")
        .await
        .unwrap_or_else(|error| panic!("{label}: full read failed: {error}"));
    let total: usize = everything.iter().map(RecordBatch::num_rows).sum();
    for id in ids(&everything) {
        assert!(
            !bed.deleted(id),
            "{label}: the full read kept the deleted id {id}"
        );
    }
    let schema = everything
        .first()
        .map(RecordBatch::schema)
        .unwrap_or_else(|| Arc::new(datafusion::arrow::datatypes::Schema::empty()));
    let memory = MemTable::try_new(schema, vec![everything]).expect("memory table");
    reference
        .register_table("m", Arc::new(memory))
        .expect("register memory table");
    (reference, total)
}

async fn run_whole_file_table(
    seed: u64,
    format: DataFileFormat,
    filters_per_table: usize,
    outcome: &mut Outcome,
) {
    let stream = match format {
        DataFileFormat::Avro => 0x0a0a,
        _ => 0x0c0c,
    };
    let mut rng = Rng::new(seed.wrapping_mul(1_000_003).wrapping_add(stream));
    let mut bed = Bed::create(seed).await;
    bed.drop_struct().await;
    bed.append_whole_file(&mut rng, format).await;
    bed.append_whole_file(&mut rng, format).await;
    bed.delete_equality(&mut rng).await;
    bed.append_whole_file(&mut rng, format).await;
    bed.append_whole_file(&mut rng, format).await;
    bed.delete_positions(&mut rng).await;
    bed.append_whole_file(&mut rng, format).await;
    let label = format!(
        "seed {seed} {format} table ({:?}, {} data files, steps: {})",
        bed.version,
        bed.files,
        bed.steps.join("; ")
    );
    let table = bed.table().await;
    let columns = columns_of(table.metadata().current_schema());
    let mut contexts = Vec::with_capacity(PARTITIONS.len());
    for partitions in PARTITIONS {
        contexts.push(bed.context(partitions).await);
    }
    let (reference, total) = register_reference(&bed, &label).await;
    let mut predicates = vec![None];
    for _ in 0..filters_per_table {
        predicates.push(Some(filter(&mut rng, &columns, 2)));
    }
    for predicate in predicates {
        let clause = predicate
            .as_deref()
            .map_or(String::new(), |text| format!(" WHERE {text}"));
        if collect(&reference, &format!("SELECT * FROM m{clause}"))
            .await
            .is_err()
        {
            continue;
        }
        let here = format!("{label}: {}", predicate.as_deref().unwrap_or("no filter"));
        check_counts(
            &contexts, &reference, &clause, &mut rng, total, &here, outcome,
        )
        .await;
        for projection in ["*", "id"] {
            check_shape(
                &bed, &contexts, &reference, projection, &clause, &mut rng, total, &here, outcome,
            )
            .await;
        }
    }
    outcome.whole_file_tables += 1;
    outcome.files += bed.files;
}

fn multiset(rows: Vec<String>) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for row in rows {
        *counts.entry(row).or_insert(0) += 1;
    }
    counts
}

#[allow(clippy::too_many_arguments)]
async fn check_shape(
    bed: &Bed,
    contexts: &[SessionContext],
    reference: &SessionContext,
    projection: &str,
    clause: &str,
    rng: &mut Rng,
    total: usize,
    label: &str,
    outcome: &mut Outcome,
) {
    let expected = collect(reference, &format!("SELECT {projection} FROM m{clause}"))
        .await
        .unwrap_or_else(|error| panic!("{label}: reference failed: {error}"));
    let expected = multiset(rows(&expected));
    let base = format!("SELECT {projection} FROM c.diff.t{clause}");
    for (slot, context) in contexts.iter().enumerate() {
        let partitions = PARTITIONS[slot];
        let unlimited = collect(context, &base)
            .await
            .unwrap_or_else(|error| panic!("{label}: {base} on {partitions}: {error}"));
        let unlimited_rows = rows(&unlimited);
        let qualifying = unlimited_rows.len();
        for (limit, offset) in cases(rng, qualifying, total) {
            let sql = format!("{base} LIMIT {limit} OFFSET {offset}");
            let found = collect(context, &sql)
                .await
                .unwrap_or_else(|error| panic!("{label}: {sql} on {partitions}: {error}"));
            let found_rows = rows(&found);
            let wanted = limit.min(qualifying.saturating_sub(offset));
            assert_eq!(
                found_rows.len(),
                wanted,
                "{label}: {sql} on {partitions} partitions returned {} rows, want min({limit}, \
                 {qualifying} - {offset}) = {wanted}",
                found_rows.len()
            );
            if partitions == 1 {
                let end = (offset + wanted).min(qualifying);
                assert_eq!(
                    found_rows,
                    unlimited_rows[offset.min(end)..end].to_vec(),
                    "{label}: {sql} on one partition must return the first rows in planner order"
                );
            }
            let mut left = expected.clone();
            for row in &found_rows {
                match left.get_mut(row) {
                    Some(count) if *count > 0 => *count -= 1,
                    _ => panic!(
                        "{label}: {sql} on {partitions} partitions returned {row}, which the \
                         filter does not keep or returns fewer times"
                    ),
                }
            }
            for id in ids(&found) {
                assert!(
                    !bed.deleted(id),
                    "{label}: {sql} on {partitions} partitions returned the deleted id {id}"
                );
            }
            if capped(context, &sql).await {
                outcome.capped[slot] += 1;
            } else {
                outcome.uncapped[slot] += 1;
            }
            outcome.queries += 1;
            outcome.rows_checked += found_rows.len();
        }
    }
}

async fn run_seed(seed: u64, filters_per_table: usize, outcome: &mut Outcome) {
    let mut rng = Rng::new(seed);
    let mut bed = Bed::create(seed).await;
    let first = 2 + rng.below(3);
    bed.append_files(&mut rng, first).await;
    bed.evolve(&mut rng).await;
    bed.drop_struct().await;
    bed.append_whole_file(&mut rng, DataFileFormat::Avro).await;
    bed.append_whole_file(&mut rng, DataFileFormat::Orc).await;
    let second = 1 + rng.below(2);
    bed.append_files(&mut rng, second).await;
    bed.delete_positions(&mut rng).await;
    bed.delete_equality(&mut rng).await;
    bed.append_files(&mut rng, 1).await;
    bed.evolve_partitioning_and_insert(&mut rng).await;
    bed.delete_equality_first_rows(&mut rng, 97).await;
    let table = bed.table().await;
    let columns = columns_of(table.metadata().current_schema());
    let mut contexts = Vec::with_capacity(PARTITIONS.len());
    for partitions in PARTITIONS {
        contexts.push(bed.context(partitions).await);
    }
    let (reference, total) = register_reference(&bed, &format!("seed {seed}")).await;
    let label = format!(
        "seed {seed} ({:?}, {} data files, steps: {})",
        bed.version,
        bed.files,
        bed.steps.join("; ")
    );
    let mut predicates = vec![None];
    for _ in 0..filters_per_table {
        predicates.push(Some(filter(&mut rng, &columns, 2)));
    }
    let mut count_rng = Rng::new(seed.wrapping_mul(1_000_003).wrapping_add(0x0e0e));
    for predicate in predicates {
        let (clause, mut projections) = match &predicate {
            None => (String::new(), vec!["*".to_string(), "id".to_string()]),
            Some(text) => {
                let named = predicate_columns(text, &columns);
                let mut with_id = vec!["id".to_string()];
                with_id.extend(named.iter().filter(|name| *name != "id").cloned());
                (
                    format!(" WHERE {text}"),
                    vec!["*".to_string(), with_id.join(", "), named.join(", ")],
                )
            }
        };
        projections.dedup();
        if collect(&reference, &format!("SELECT * FROM m{clause}"))
            .await
            .is_err()
        {
            continue;
        }
        let here = format!("{label}: {}", predicate.as_deref().unwrap_or("no filter"));
        for projection in &projections {
            check_shape(
                &bed, &contexts, &reference, projection, &clause, &mut rng, total, &here, outcome,
            )
            .await;
        }
        check_counts(
            &contexts,
            &reference,
            &clause,
            &mut count_rng,
            total,
            &here,
            outcome,
        )
        .await;
        outcome.filters += 1;
    }
    outcome.tables += 1;
    outcome.files += bed.files;
}

fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limit_returns_as_many_qualifying_live_rows_as_asked_on_one_and_many_partitions() {
    let first = setting("SCAN_LIMIT_DIFFERENTIAL_SEED", 1);
    let tables = setting("SCAN_LIMIT_DIFFERENTIAL_TABLES", 4);
    let filters = usize::try_from(setting("SCAN_LIMIT_DIFFERENTIAL_FILTERS", 6)).unwrap_or(6);
    let mut outcome = Outcome::default();
    for seed in first..first + tables {
        run_seed(seed, filters, &mut outcome).await;
        for format in [DataFileFormat::Orc, DataFileFormat::Avro] {
            run_whole_file_table(seed, format, filters / 2, &mut outcome).await;
        }
    }
    println!(
        "scan limit differential: seeds {first}..{}, {} tables ({} data files with one Avro and \
         one ORC file each, position deletes or deletion vectors and equality deletes in every \
         table), {} filters, {} limited queries, {} rows checked; capped scans on 1 and 16 \
         partitions {:?}, scans left without a cap {:?}",
        first + tables,
        outcome.tables,
        outcome.files,
        outcome.filters,
        outcome.queries,
        outcome.rows_checked,
        outcome.capped,
        outcome.uncapped
    );
    println!(
        "empty projections: {} ORC and Avro tables, {} counts and rows of a read that needs no \
         column; scans with an empty projection on 1 and 16 partitions {:?}",
        outcome.whole_file_tables, outcome.count_queries, outcome.empty_projection_scans
    );
    assert!(
        outcome.capped.iter().all(|count| *count > 0),
        "a partition count saw no capped scan, so the cap went untested there"
    );
    assert!(
        outcome
            .empty_projection_scans
            .iter()
            .all(|count| *count > 0),
        "a partition count saw no scan with an empty projection, so it went untested there"
    );
}
