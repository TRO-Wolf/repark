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

use std::collections::HashMap;
use std::hint::black_box;
use std::io::Read;
use std::sync::Arc;
use std::time::{Duration, Instant};

use apache_avro::types::Value;
use apache_avro::{Codec, Reader as AvroReader, Writer as AvroWriter, from_value};
use repark_iceberg_io::FileIO;

use super::_serde::{ManifestEntryV1, ManifestEntryV2};
use super::codec::ManifestEncoder;
use super::*;
use crate::spec::{Literal, ManifestList, NestedField, SchemaRef, Transform, Type};

const BATCHES: usize = 21;
const BATCH_TIME: Duration = Duration::from_millis(20);

fn median_micros<T>(mut run: impl FnMut() -> T) -> f64 {
    let started = Instant::now();
    black_box(run());
    let once = started.elapsed().max(Duration::from_nanos(50));
    let rounds = (BATCH_TIME.as_nanos() / once.as_nanos()).clamp(1, 1_000_000) as u32;
    let mut samples: Vec<f64> = (0..BATCHES)
        .map(|_| {
            let started = Instant::now();
            for _ in 0..rounds {
                black_box(run());
            }
            started.elapsed().as_secs_f64() * 1e6 / f64::from(rounds)
        })
        .collect();
    samples.sort_by(f64::total_cmp);
    samples[BATCHES / 2]
}

fn table_schema() -> SchemaRef {
    let types = [
        PrimitiveType::Long,
        PrimitiveType::Int,
        PrimitiveType::Double,
        PrimitiveType::String,
        PrimitiveType::String,
        PrimitiveType::Date,
        PrimitiveType::Timestamptz,
        PrimitiveType::Decimal {
            precision: 12,
            scale: 2,
        },
        PrimitiveType::Boolean,
    ];
    let fields = types.into_iter().enumerate().map(|(i, field_type)| {
        let id = i as i32 + 1;
        NestedField::optional(id, format!("column_{id}"), Type::Primitive(field_type)).into()
    });
    Arc::new(Schema::builder().with_fields(fields).build().unwrap())
}

fn partition_spec(schema: &SchemaRef, partitioned: bool) -> PartitionSpec {
    let builder = PartitionSpec::builder(schema.clone()).with_spec_id(0);
    let builder = if partitioned {
        builder
            .add_partition_field("column_4", "column_4", Transform::Identity)
            .unwrap()
            .add_partition_field("column_7", "column_7_day", Transform::Day)
            .unwrap()
            .add_partition_field("column_1", "column_1_bucket", Transform::Bucket(16))
            .unwrap()
    } else {
        builder
    };
    builder.build().unwrap()
}

fn bounds(offset: i64) -> HashMap<i32, Datum> {
    let decimal = PrimitiveType::Decimal {
        precision: 12,
        scale: 2,
    };
    HashMap::from([
        (1, Datum::long(offset)),
        (2, Datum::int(offset as i32)),
        (3, Datum::double(offset as f64 * 0.5)),
        (4, Datum::string(format!("region-{:04}", offset % 100))),
        (5, Datum::string(format!("customer-{offset:010}"))),
        (6, Datum::date(18_000 + offset as i32 % 900)),
        (7, Datum::timestamptz_micros(1_600_000_000_000_000 + offset)),
        (
            8,
            Datum::try_from_bytes(&(offset as i32 + 1).to_be_bytes(), decimal).unwrap(),
        ),
        (9, Datum::bool(offset % 2 == 0)),
    ])
}

fn entry(number: i64, partitioned: bool) -> ManifestEntry {
    let counts = |value: u64| (1..=9).map(|id| (id, value)).collect::<HashMap<i32, u64>>();
    let partition = if partitioned {
        Struct::from_iter([
            Some(Literal::string(format!("region-{:04}", number % 100))),
            Some(Literal::date(18_518)),
            Some(Literal::int((number % 16) as i32)),
        ])
    } else {
        Struct::empty()
    };
    ManifestEntry {
        status: ManifestStatus::Added,
        snapshot_id: Some(6_034_012_345_678_901_234),
        sequence_number: None,
        file_sequence_number: None,
        data_file: DataFile {
            content: DataContentType::Data,
            file_path: format!(
                "s3://bucket/warehouse/database/table/data/00000-{number}-45268d71-54eb-476c-b42c-942d880c04a1-00001.parquet"
            ),
            file_format: DataFileFormat::Parquet,
            partition,
            record_count: 100_000 + number as u64,
            file_size_in_bytes: 4_812_345,
            column_sizes: counts(123_456),
            value_counts: counts(100_000),
            null_value_counts: counts(0),
            nan_value_counts: HashMap::from([(3, 0)]),
            lower_bounds: bounds(number * 1_000),
            upper_bounds: bounds(number * 1_000 + 999),
            key_metadata: None,
            split_offsets: Some(vec![4]),
            equality_ids: None,
            sort_order_id: Some(0),
            partition_spec_id: 0,
            first_row_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

fn write_manifest(
    version: FormatVersion,
    partitioned: bool,
    entries: Vec<ManifestEntry>,
) -> Vec<u8> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let schema = table_schema();
        let spec = partition_spec(&schema, partitioned);
        let io = FileIO::new_with_memory();
        let path = "memory://timing/manifest.avro";
        let builder = ManifestWriterBuilder::new(
            io.new_output(path).unwrap(),
            Some(6_034_012_345_678_901_234),
            None,
            schema,
            spec,
        );
        let mut writer = match version {
            FormatVersion::V1 => builder.build_v1(),
            FormatVersion::V2 => builder.build_v2_data(),
            FormatVersion::V3 => builder.build_v3_data(),
        };
        for entry in entries {
            writer.add_entry(entry).unwrap();
        }
        writer.write_manifest_file().await.unwrap();
        io.new_input(path).unwrap().read().await.unwrap().to_vec()
    })
}

fn deflated(bs: &[u8]) -> Vec<u8> {
    let reader = AvroReader::new(bs).unwrap();
    let schema = reader.writer_schema().clone();
    let mut writer =
        AvroWriter::with_codec(&schema, Vec::new(), Codec::Deflate(Default::default()));
    for (key, value) in reader.user_metadata().clone() {
        writer.add_user_metadata(key, value).unwrap();
    }
    for value in reader {
        writer.append(value.unwrap()).unwrap();
    }
    writer.into_inner().unwrap()
}

struct OldStages {
    first_header: f64,
    table_metadata: f64,
    reader_schema: f64,
    second_header: f64,
    blocks_to_values: f64,
    resolve: f64,
    values_to_serde: f64,
    serde_to_structs: f64,
    whole: f64,
}

fn old_stages(bs: &[u8]) -> OldStages {
    let (head, body) = repark_avro::ocf::repaired_ocf_parts(bs).unwrap();
    let stream = || head.as_ref().chain(body);
    let metadata =
        ManifestMetadata::parse(AvroReader::new(stream()).unwrap().user_metadata()).unwrap();
    let version = metadata.format_version;
    let partition_type = metadata
        .partition_spec
        .partition_type(&metadata.schema)
        .unwrap();
    let avro_schema = oracle::manifest_schema(&partition_type, version, true).unwrap();

    let user_metadata = AvroReader::new(stream()).unwrap().user_metadata().clone();
    let table_metadata = median_micros(|| ManifestMetadata::parse(&user_metadata).unwrap());
    let reader_schema = median_micros(|| {
        let partition_type = metadata
            .partition_spec
            .partition_type(&metadata.schema)
            .unwrap();
        oracle::manifest_schema(&partition_type, version, true).unwrap()
    });
    let second_header = median_micros(|| {
        AvroReader::with_schema(&avro_schema, stream())
            .unwrap()
            .writer_schema()
            .namespace()
    });
    let first_header = median_micros(|| {
        let (head, body) = repark_avro::ocf::repaired_ocf_parts(bs).unwrap();
        AvroReader::new(head.as_ref().chain(body))
            .unwrap()
            .writer_schema()
            .namespace()
    });
    let unresolved = median_micros(|| {
        AvroReader::new(stream())
            .unwrap()
            .collect::<std::result::Result<Vec<Value>, _>>()
            .unwrap()
    });
    let resolved = median_micros(|| {
        AvroReader::with_schema(&avro_schema, stream())
            .unwrap()
            .collect::<std::result::Result<Vec<Value>, _>>()
            .unwrap()
    });
    let values: Vec<Value> = AvroReader::with_schema(&avro_schema, stream())
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap();
    let to_serde = |value: &Value| match version {
        FormatVersion::V1 => (Some(from_value::<ManifestEntryV1>(value).unwrap()), None),
        _ => (None, Some(from_value::<ManifestEntryV2>(value).unwrap())),
    };
    let values_to_serde = median_micros(|| values.iter().map(to_serde).collect::<Vec<_>>());
    let values_to_structs = median_micros(|| {
        values
            .iter()
            .map(|value| match to_serde(value) {
                (Some(v1), _) => v1.try_into(0, &partition_type, &metadata.schema).unwrap(),
                (_, Some(v2)) => v2.try_into(0, &partition_type, &metadata.schema).unwrap(),
                _ => unreachable!(),
            })
            .collect::<Vec<ManifestEntry>>()
    });
    let whole = median_micros(|| {
        let (metadata, entries) = oracle::read_manifest(bs, None).unwrap();
        Manifest::new(metadata, entries)
    });
    OldStages {
        first_header,
        table_metadata,
        reader_schema,
        second_header,
        blocks_to_values: unresolved - first_header,
        resolve: (resolved - second_header) - (unresolved - first_header),
        values_to_serde,
        serde_to_structs: values_to_structs - values_to_serde,
        whole,
    }
}

fn cases() -> Vec<(FormatVersion, bool, i64)> {
    let mut cases = Vec::new();
    for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
        for partitioned in [false, true] {
            for count in [1, 10, 1000] {
                cases.push((version, partitioned, count));
            }
        }
    }
    cases
}

fn manifest_bytes(version: FormatVersion, partitioned: bool, count: i64) -> Vec<u8> {
    let entries = (0..count).map(|n| entry(n, partitioned)).collect();
    write_manifest(version, partitioned, entries)
}

fn print_generic_header(first: &str) {
    println!(
        "| {first} | Bytes | Header | Table metadata | Reader schema | Second header | Blocks to values | Resolve | Values to serde | Serde to structs | Whole |"
    );
    let columns = first.matches('|').count() + 11;
    println!("{}|", "|---:".repeat(columns));
}

fn print_generic_stages(first: &str, bs: &[u8]) {
    let stages = old_stages(bs);
    println!(
        "| {first} | {} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} |",
        bs.len(),
        stages.first_header,
        stages.table_metadata,
        stages.reader_schema,
        stages.second_header,
        stages.blocks_to_values,
        stages.resolve,
        stages.values_to_serde,
        stages.serde_to_structs,
        stages.whole,
    );
}

fn labelled_inputs() -> impl Iterator<Item = (String, Vec<u8>)> {
    cases()
        .into_iter()
        .flat_map(|(version, partitioned, count)| {
            let plain = manifest_bytes(version, partitioned, count);
            let packed = deflated(&plain);
            [("null", plain), ("deflate", packed)].map(|(codec, bs)| {
                let partitioned = if partitioned { "yes" } else { "no" };
                let label = format!("{} | {partitioned} | {count} | {codec}", version as u8);
                (label, bs)
            })
        })
}

fn named_files() -> impl Iterator<Item = (String, Vec<u8>)> {
    let files = std::env::var("MANIFEST_TIMING_FILES").unwrap_or_default();
    let files: Vec<String> = files.split(':').map(str::to_string).collect();
    files
        .into_iter()
        .filter(|file| !file.is_empty())
        .map(|file| (file.clone(), std::fs::read(file).unwrap()))
}

#[test]
#[ignore = "prints timings; run it alone on a release build"]
fn time_the_stages_of_the_generic_route() {
    print_generic_header("Version | Partitioned | Entries | Codec");
    labelled_inputs().for_each(|(label, bs)| print_generic_stages(&label, &bs));
}

#[test]
#[ignore = "prints timings of the files that MANIFEST_TIMING_FILES names"]
fn time_the_stages_on_given_files() {
    print_generic_header("File");
    named_files().for_each(|(label, bs)| print_generic_stages(&label, &bs));
}

#[test]
#[ignore = "prints timings; run it alone on a release build"]
fn time_manifest_reads() {
    println!(
        "| Version | Partitioned | Entries | Codec | Generic route | New, plan built | New, plan known | Ratio |"
    );
    println!("{}|", "|---:".repeat(8));
    for (label, bs) in labelled_inputs().chain(named_files()) {
        let old = median_micros(|| {
            let (metadata, entries) = oracle::read_manifest(&bs, None).unwrap();
            Manifest::new(metadata, entries)
        });
        let plan = median_micros(|| codec::plan_manifest(&bs).unwrap());
        let new = median_micros(|| Manifest::parse_avro(&bs).unwrap());
        println!(
            "| {label} | {old:.1} | {:.1} | {new:.1} | {:.1} |",
            new + plan,
            old / new
        );
    }
}

fn median_millis(mut run: impl FnMut() -> usize) -> f64 {
    let mut samples: Vec<f64> = (0..11)
        .map(|_| {
            let started = Instant::now();
            black_box(run());
            started.elapsed().as_secs_f64() * 1e3
        })
        .collect();
    samples.sort_by(f64::total_cmp);
    samples[samples.len() / 2]
}

#[test]
#[ignore = "prints timings; run it alone on a release build"]
fn time_manifest_writes() {
    println!("| Version | Partitioned | Entries | Generic route (ms) | New (ms) |");
    println!("{}|", "|---:".repeat(5));
    for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
        for partitioned in [false, true] {
            let entries: Vec<ManifestEntry> = (0..10_000).map(|n| entry(n, partitioned)).collect();
            let schema = table_schema();
            let metadata = ManifestMetadata {
                schema_id: 0,
                partition_spec: partition_spec(&schema, partitioned),
                schema,
                format_version: version,
                content: ManifestContentType::Data,
            };
            let partition_type = metadata
                .partition_spec
                .partition_type(&metadata.schema)
                .unwrap();
            let old = median_millis(|| {
                oracle::write_manifest(&metadata, entries.clone(), Codec::Null)
                    .unwrap()
                    .len()
            });
            let copy = median_millis(|| entries.clone().len());
            let new = median_millis(|| {
                let mut encoder = ManifestEncoder::new(&metadata, &partition_type).unwrap();
                for entry in entries.clone() {
                    encoder.append(&entry).unwrap();
                }
                encoder.finish().len()
            });
            println!(
                "| {} | {} | 10000 | {:.1} | {:.1} |",
                version as u8,
                if partitioned { "yes" } else { "no" },
                old - copy,
                new - copy
            );
        }
    }
}

#[test]
#[ignore = "prints timings; run it alone on a release build"]
fn time_manifest_list_reads() {
    use crate::spec::manifest_list::oracle as list_oracle;
    println!("| Version | Manifests | Generic route | New |");
    println!("{}|", "|---:".repeat(4));
    for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
        for count in [1, 1_000, 10_000] {
            let random = &mut super::differential::generator::Random::new(1);
            let manifests: Vec<_> = (0..count)
                .map(|_| super::differential::generator::manifest_file(random, version))
                .collect();
            let bs = list_oracle::write_list([], manifests, version, Codec::Null).unwrap();
            let old = median_micros(|| list_oracle::read_list(&bs, version).unwrap());
            let new = median_micros(|| ManifestList::parse_with_version(&bs, version).unwrap());
            println!("| {} | {count} | {old:.1} | {new:.1} |", version as u8);
        }
    }
}
