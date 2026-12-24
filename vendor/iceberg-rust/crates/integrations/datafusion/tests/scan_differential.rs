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

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::displayable;
use iceberg::spec::{PrimitiveType, Type};
use scan_differential_bed::{Bed, FLOATS, MICROS, Rng, STRINGS};

const OPS: [&str; 6] = ["=", "<>", "<", "<=", ">", ">="];

struct Column {
    name: String,
    kind: PrimitiveType,
}

fn literal(rng: &mut Rng, kind: &PrimitiveType) -> String {
    match kind {
        PrimitiveType::Int | PrimitiveType::Long => {
            if rng.chance(8) {
                return "3000000000".to_string();
            }
            if rng.chance(5) {
                return "-3000000000".to_string();
            }
            format!("{}", i64::try_from(rng.below(18)).unwrap_or(0) - 4)
        }
        PrimitiveType::Float | PrimitiveType::Double => {
            let value = *rng.pick(&FLOATS);
            if value.is_nan() {
                "CAST('NaN' AS DOUBLE)".to_string()
            } else if value == 0.0 && value.is_sign_negative() {
                "CAST('-0.0' AS DOUBLE)".to_string()
            } else {
                format!("CAST({value:?} AS DOUBLE)")
            }
        }
        PrimitiveType::Decimal { .. } => {
            let mantissa = i64::try_from(rng.below(45)).unwrap_or(0) * 25 - 550;
            match rng.below(4) {
                0 => format!("CAST('{}' AS DECIMAL(9,2))", decimal_text(mantissa, 2)),
                1 => format!(
                    "CAST('{}' AS DECIMAL(12,3))",
                    decimal_text(mantissa * 10 + 5, 3)
                ),
                2 => format!("CAST('{}' AS DECIMAL(5,1))", decimal_text(mantissa / 10, 1)),
                _ => format!("{}", mantissa / 100),
            }
        }
        PrimitiveType::Date => format!("DATE '1970-01-{:02}'", 1 + rng.below(23)),
        PrimitiveType::Timestamp => {
            let micros = *rng.pick(&MICROS);
            format!("to_timestamp_micros({micros})")
        }
        PrimitiveType::String => format!("'{}'", rng.pick(&STRINGS)),
        PrimitiveType::Boolean => if rng.chance(50) { "true" } else { "false" }.to_string(),
        other => panic!("no literal for {other:?}"),
    }
}

fn decimal_text(mantissa: i64, scale: u32) -> String {
    let divisor = 10i64.pow(scale);
    let sign = if mantissa < 0 { "-" } else { "" };
    let magnitude = mantissa.unsigned_abs();
    let divisor = divisor.unsigned_abs();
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
    match rng.below(14) {
        0..=2 => format!("{name} {} {a}", rng.pick(&OPS)),
        3 => format!("{a} {} {name}", rng.pick(&OPS)),
        4 => format!("{name} IN ({a}, {b})"),
        5 => format!("{name} NOT IN ({a}, {b})"),
        6 => format!("{name} IS NULL"),
        7 => format!("{name} IS NOT NULL"),
        8 => format!("{name} BETWEEN {a} AND {b}"),
        9 => format!("{name} NOT BETWEEN {a} AND {b}"),
        10 if matches!(kind, PrimitiveType::String) => {
            let prefix = &rng.pick(&STRINGS)[..];
            let negation = if rng.chance(30) { "NOT " } else { "" };
            format!("{name} {negation}LIKE '{prefix}%'")
        }
        11 if matches!(kind, PrimitiveType::Float | PrimitiveType::Double) => {
            format!("isnan({name})")
        }
        11 if matches!(kind, PrimitiveType::Int) => {
            format!("CAST({name} AS BIGINT) {} {a}", rng.pick(&OPS))
        }
        12 => format!("NOT ({name} {} {a})", rng.pick(&OPS)),
        13 if matches!(kind, PrimitiveType::Boolean) => {
            if rng.chance(50) {
                name.to_string()
            } else {
                format!("NOT {name}")
            }
        }
        _ => format!("{name} {} {a}", rng.pick(&OPS)),
    }
}

fn filter(rng: &mut Rng, columns: &[Column], depth: usize) -> String {
    if depth == 0 || rng.chance(40) {
        return leaf(rng, columns);
    }
    let left = filter(rng, columns, depth - 1);
    let right = filter(rng, columns, depth - 1);
    match rng.below(4) {
        0 | 1 => format!("({left}) AND ({right})"),
        2 => format!("({left}) OR ({right})"),
        _ => format!("NOT (({left}) AND ({right}))"),
    }
}

fn narrow_projection(predicate: &str, columns: &[Column]) -> String {
    let named: std::collections::BTreeSet<&str> = predicate
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .collect();
    let mut chosen = vec!["id".to_string()];
    for column in columns {
        let name = column.name.split('[').next().unwrap_or("");
        if name != "id" && named.contains(name) && !chosen.iter().any(|seen| seen == name) {
            chosen.push(name.to_string());
        }
    }
    chosen.join(", ")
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
    columns.push(Column {
        name: "st['a']".to_string(),
        kind: PrimitiveType::Int,
    });
    columns
}

fn nan_cells(batches: &[RecordBatch], predicate: &str) -> Vec<usize> {
    let named: std::collections::BTreeSet<&str> = predicate
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .collect();
    batches.first().map_or_else(Vec::new, |batch| {
        batch
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| {
                matches!(field.data_type(), DataType::Float32 | DataType::Float64)
                    && named.contains(field.name().as_str())
            })
            .map(|(index, _)| index)
            .collect()
    })
}

fn lost_to_pruning(
    expected: &[String],
    found: &[String],
    cells: &[usize],
) -> Result<usize, String> {
    let mut lost = 0;
    let mut cursor = 0;
    for row in expected {
        if let Some(extra) = found.get(cursor).filter(|candidate| *candidate < row) {
            return Err(format!("the split, pushed read has the extra row {extra}"));
        }
        if found.get(cursor) == Some(row) {
            cursor += 1;
            continue;
        }
        let values: Vec<&str> = row.split('|').collect();
        if !cells.iter().any(|cell| values.get(*cell) == Some(&"NaN")) {
            return Err(format!("the split, pushed read lacks the row {row}"));
        }
        lost += 1;
    }
    match found.get(cursor) {
        Some(extra) => Err(format!("the split, pushed read has the extra row {extra}")),
        None => Ok(lost),
    }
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
    found.sort();
    found
}

async fn collect(context: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>, String> {
    let frame = context.sql(sql).await.map_err(|error| error.to_string())?;
    frame.collect().await.map_err(|error| error.to_string())
}

async fn scan_shape(context: &SessionContext, sql: &str) -> (usize, bool) {
    let Ok(frame) = context.sql(sql).await else {
        return (0, false);
    };
    let Ok(plan) = frame.create_physical_plan().await else {
        return (0, false);
    };
    let text = displayable(plan.as_ref()).indent(false).to_string();
    let widest = text
        .split("N=")
        .skip(1)
        .filter_map(|rest| {
            rest.split(|c: char| !c.is_ascii_digit())
                .next()?
                .parse()
                .ok()
        })
        .max()
        .unwrap_or(0);
    (widest, !text.contains("FilterExec"))
}

struct Outcome {
    tables: usize,
    filters: usize,
    rows_compared: usize,
    widest_split: usize,
    files: usize,
    reader_only: usize,
    could_split: usize,
    did_split: usize,
    nan_pruned: usize,
}

async fn run_seed(seed: u64, filters_per_table: usize, outcome: &mut Outcome) {
    let mut rng = Rng::new(seed);
    let mut bed = Bed::create(seed).await;
    let first = 2 + rng.below(3);
    bed.append_files(&mut rng, first).await;
    bed.evolve(&mut rng).await;
    let second = 1 + rng.below(3);
    bed.append_files(&mut rng, second).await;
    if rng.chance(80) {
        bed.delete_positions(&mut rng).await;
    }
    if rng.chance(60) {
        bed.delete_equality(&mut rng).await;
    }
    if rng.chance(50) {
        bed.evolve_partitioning_and_insert(&mut rng).await;
    }
    let table = bed.table().await;
    let columns = columns_of(table.metadata().current_schema());
    let target = 3 + rng.below(6);
    let split = bed.context(target).await;
    let reference = bed.context(1).await;
    let everything = collect(&reference, "SELECT * FROM c.diff.t")
        .await
        .unwrap_or_else(|error| panic!("seed {seed}: full read failed: {error}"));
    let schema = everything
        .first()
        .map(RecordBatch::schema)
        .unwrap_or_else(|| Arc::new(datafusion::arrow::datatypes::Schema::empty()));
    let memory = MemTable::try_new(schema, vec![everything]).expect("memory table");
    reference
        .register_table("m", Arc::new(memory))
        .expect("register memory table");
    let context = format!(
        "seed {seed} ({:?}, {} data files, target {target}, steps: {})",
        bed.version,
        bed.files,
        bed.steps.join("; ")
    );
    let mut widest_here = 0;
    for _ in 0..filters_per_table {
        let predicate = filter(&mut rng, &columns, 2);
        let pushed = format!("SELECT * FROM c.diff.t WHERE {predicate}");
        let expected = collect(&reference, &format!("SELECT * FROM m WHERE {predicate}")).await;
        let found = collect(&split, &pushed).await;
        match (expected, found) {
            (Ok(expected), Ok(found)) => {
                let cells = nan_cells(&expected, &predicate);
                let expected = rows(&expected);
                let found = rows(&found);
                let lost = lost_to_pruning(&expected, &found, &cells).unwrap_or_else(|error| {
                    panic!(
                        "{context}: WHERE {predicate}: {error}; the split, pushed read returned {} \
                         rows, the unpushed single-partition read {}",
                        found.len(),
                        expected.len()
                    )
                });
                outcome.nan_pruned += lost;
                outcome.rows_compared += found.len();
                let narrow = narrow_projection(&predicate, &columns);
                let narrow_expected = collect(
                    &reference,
                    &format!("SELECT {narrow} FROM m WHERE {predicate}"),
                )
                .await
                .unwrap_or_else(|error| panic!("{context}: narrow reference failed: {error}"));
                let narrow_found = collect(
                    &split,
                    &format!("SELECT {narrow} FROM c.diff.t WHERE {predicate}"),
                )
                .await
                .unwrap_or_else(|error| panic!("{context}: narrow read failed: {error}"));
                let narrow_cells = nan_cells(&narrow_expected, &predicate);
                if let Err(error) =
                    lost_to_pruning(&rows(&narrow_expected), &rows(&narrow_found), &narrow_cells)
                {
                    panic!("{context}: SELECT {narrow} WHERE {predicate}: {error}");
                }
                outcome.rows_compared += narrow_found
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>();
                let counted = collect(
                    &split,
                    &format!("SELECT count(*) FROM c.diff.t WHERE {predicate}"),
                )
                .await
                .unwrap_or_else(|error| panic!("{context}: count failed: {error}"));
                let counted = rows(&counted);
                assert_eq!(
                    counted,
                    vec![found.len().to_string()],
                    "{context}: WHERE {predicate}: count(*) disagrees with the rows"
                );
                let (widest, reader_only) = scan_shape(&split, &pushed).await;
                outcome.widest_split = outcome.widest_split.max(widest);
                widest_here = widest_here.max(widest);
                outcome.reader_only += usize::from(reader_only);
            }
            (Err(_), Err(_)) => {}
            (expected, found) => panic!(
                "{context}: WHERE {predicate}: one reading failed: reference {:?}, split {:?}",
                expected.map(|batches| batches.len()),
                found.map(|batches| batches.len())
            ),
        }
        outcome.filters += 1;
    }
    if target > bed.files {
        outcome.could_split += 1;
        outcome.did_split += usize::from(widest_here > bed.files);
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
async fn split_pushed_reads_return_the_rows_of_an_unpushed_single_partition_read() {
    let first = setting("SCAN_DIFFERENTIAL_SEED", 1);
    let tables = setting("SCAN_DIFFERENTIAL_TABLES", 12);
    let filters = usize::try_from(setting("SCAN_DIFFERENTIAL_FILTERS", 40)).unwrap_or(40);
    let mut outcome = Outcome {
        tables: 0,
        filters: 0,
        rows_compared: 0,
        widest_split: 0,
        files: 0,
        reader_only: 0,
        could_split: 0,
        did_split: 0,
        nan_pruned: 0,
    };
    for seed in first..first + tables {
        run_seed(seed, filters, &mut outcome).await;
    }
    println!(
        "scan differential: seeds {first}..{}, {} tables ({} data files), {} filters ({} applied \
         only in the reader), {} rows compared, {} NaN rows lost to statistics pruning as Iceberg \
         Java loses them, widest scan N={}, {} of {} tables read with more partitions than files \
         split one",
        first + tables,
        outcome.tables,
        outcome.files,
        outcome.filters,
        outcome.reader_only,
        outcome.rows_compared,
        outcome.nan_pruned,
        outcome.widest_split,
        outcome.did_split,
        outcome.could_split
    );
    assert!(
        outcome.reader_only > 0,
        "no filter was applied only in the reader, so the exact answer went untested"
    );
    assert!(
        outcome.could_split == 0 || outcome.did_split > 0,
        "{} tables were read with more partitions than files and none of them split a file",
        outcome.could_split
    );
}
