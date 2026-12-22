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

use apache_avro::Codec;
use repark_avro::encode::{put_bytes, put_long};
use repark_iceberg_error::ErrorKind;

use super::generator::{Random, entry, metadata};
use super::{cases, encode, layout};
use crate::spec::manifest::codec::read_manifest;
use crate::spec::manifest::oracle;
use crate::spec::{FormatVersion, ManifestEntry};

struct Sample {
    bytes: Vec<u8>,
    entries: Vec<ManifestEntry>,
}

fn samples() -> Vec<Sample> {
    let mut samples = Vec::new();
    for (seed, version) in [
        (41, FormatVersion::V1),
        (42, FormatVersion::V2),
        (43, FormatVersion::V3),
    ] {
        let random = &mut Random::new(seed);
        let metadata = metadata(random, version);
        let entries: Vec<_> = (0..60).map(|_| entry(random, &metadata)).collect();
        let plain = encode(&metadata, &entries).unwrap();
        assert!(layout(&plain).blocks.len() > 1);
        let codec = Codec::Deflate(Default::default());
        let packed = oracle::write_manifest(&metadata, entries, codec).unwrap();
        for bytes in [plain, packed] {
            let (_, entries) = oracle::read_manifest(&bytes, None).unwrap();
            samples.push(Sample { bytes, entries });
        }
    }
    samples
}

fn blocks_start(bytes: &[u8]) -> usize {
    let file = layout(bytes);
    let blocks: usize = file
        .blocks
        .iter()
        .map(|(count, block)| {
            let mut out = Vec::new();
            put_long(&mut out, *count);
            put_bytes(&mut out, block);
            out.len() + 16
        })
        .sum();
    bytes.len() - blocks
}

fn refused(bytes: &[u8], context: &str) {
    let error = read_manifest(bytes, None).err();
    let kind = error.unwrap_or_else(|| panic!("{context} is read")).kind();
    assert_eq!(kind, ErrorKind::DataInvalid, "{context}");
}

fn refused_by_both(bytes: &[u8], context: &str) {
    refused(bytes, context);
    let old = oracle::read_manifest(bytes, None).err();
    let kind = old.unwrap_or_else(|| panic!("{context} was read")).kind();
    assert_eq!(kind, ErrorKind::DataInvalid, "{context}");
}

fn with_block(sample: &Sample, count: i64, size: Option<i64>, block: &[u8]) -> Vec<u8> {
    let mut bytes = sample.bytes[..blocks_start(&sample.bytes)].to_vec();
    put_long(&mut bytes, count);
    put_long(&mut bytes, size.unwrap_or(block.len() as i64));
    bytes.extend_from_slice(block);
    bytes.extend_from_slice(&layout(&sample.bytes).marker);
    bytes
}

#[test]
fn a_file_that_is_cut_is_refused() {
    for sample in samples() {
        let start = blocks_start(&sample.bytes);
        let mut ends = Vec::new();
        let mut end = start;
        for (count, block) in layout(&sample.bytes).blocks {
            ends.push((end, count));
            end = blocks_start(&sample.bytes) + end - start;
            let mut prefix = Vec::new();
            put_long(&mut prefix, count);
            put_bytes(&mut prefix, &block);
            end += prefix.len() + 16;
        }
        let mut before = 0;
        for (end, count) in &ends {
            let (_, entries) = read_manifest(&sample.bytes[..*end], None).unwrap();
            assert_eq!(entries, sample.entries[..before]);
            before += *count as usize;
        }
        let step = (sample.bytes.len() / 400).max(1);
        let near_blocks = ends
            .iter()
            .flat_map(|(end, _)| end.saturating_sub(20)..end + 20);
        for cut in (0..sample.bytes.len()).step_by(step).chain(near_blocks) {
            if cut >= sample.bytes.len() || ends.iter().any(|(end, _)| *end == cut) {
                continue;
            }
            refused(&sample.bytes[..cut], &format!("a file cut at {cut}"));
        }
    }
}

#[test]
fn a_cut_header_and_a_wrong_magic_are_refused_by_both() {
    for sample in samples() {
        let start = blocks_start(&sample.bytes);
        for cut in [0, 3, 4, 5, 40, start / 2, start - 17, start - 16, start - 1] {
            refused_by_both(&sample.bytes[..cut], &format!("a header cut at {cut}"));
        }
        let mut bytes = sample.bytes.clone();
        bytes[0] = b'o';
        refused_by_both(&bytes, "a wrong magic");
    }
}

#[test]
fn blocks_that_lie_are_refused() {
    for sample in samples().iter().step_by(2) {
        let (count, block) = layout(&sample.bytes).blocks.swap_remove(0);
        let read = read_manifest(&with_block(sample, count, None, &block), None).unwrap();
        assert_eq!(read.1, sample.entries[..count as usize]);
        refused_by_both(
            &with_block(sample, count + 1, None, &block),
            "one entry too many",
        );
        for cut in [1, block.len() / 2, block.len() - 1] {
            refused(
                &with_block(sample, count, None, &block[..cut]),
                "a short block",
            );
        }
        for size in [-1, i64::MIN, i64::MAX, block.len() as i64 + 1] {
            refused_by_both(
                &with_block(sample, count, Some(size), &block),
                "a wrong size",
            );
        }
        for count in [-1, i64::MIN, i64::MAX] {
            refused(&with_block(sample, count, None, &block), "a wrong count");
        }
        let one_less = with_block(sample, count - 1, None, &block);
        let silently = oracle::read_manifest(&one_less, None).unwrap().1.len();
        assert_eq!(silently as i64, count - 1);
        refused(&one_less, "one entry too few");
        let none = with_block(sample, 0, None, &block);
        assert!(oracle::read_manifest(&none, None).unwrap().1.is_empty());
        refused(&none, "no entry in a full block");
    }
}

#[test]
fn an_entry_that_is_cut_at_its_end_is_refused_and_not_filled_with_nulls() {
    let random = &mut Random::new(8);
    let metadata = metadata(random, FormatVersion::V2);
    let mut entry = entry(random, &metadata);
    entry.data_file.referenced_data_file = None;
    entry.data_file.content_offset = None;
    entry.data_file.content_size_in_bytes = None;
    let bytes = encode(&metadata, std::slice::from_ref(&entry)).unwrap();
    let (_, entries) = read_manifest(&bytes, None).unwrap();
    let sample = Sample { bytes, entries };
    let (_, block) = layout(&sample.bytes).blocks.swap_remove(0);
    for cut in 1..=3 {
        let bytes = with_block(&sample, 1, None, &block[..block.len() - cut]);
        let filled = oracle::read_manifest(&bytes, None).unwrap().1;
        assert_eq!(filled, sample.entries, "{cut} bytes less");
        refused(&bytes, "an entry without its end");
    }
}

#[test]
fn an_empty_block_does_not_hide_the_blocks_after_it() {
    let sample = &samples()[2];
    let (count, block) = layout(&sample.bytes).blocks.swap_remove(0);
    let mut bytes = with_block(sample, 0, None, &[]);
    let full = with_block(sample, count, None, &block);
    bytes.extend_from_slice(&full[blocks_start(&sample.bytes)..]);
    assert!(oracle::read_manifest(&bytes, None).unwrap().1.is_empty());
    let read = read_manifest(&bytes, None).unwrap().1;
    assert_eq!(read, sample.entries[..count as usize]);
}

#[test]
fn an_unknown_codec_and_a_wrong_codec_are_refused_by_both() {
    for sample in samples() {
        let packed = layout(&sample.bytes)
            .header
            .iter()
            .any(|(_, value)| value == b"deflate");
        let other = if packed { &b"null"[..] } else { b"deflate" };
        for codec in [&b"snappy"[..], b"lzma", b"NULL", b"", other] {
            let bytes = super::schemas::with_header_value(&sample.bytes, "avro.codec", codec);
            refused_by_both(&bytes, "a codec");
        }
    }
}

fn damaged(random: &mut Random, bytes: &[u8], places: std::ops::Range<usize>) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    for _ in 0..=random.below(3) {
        let place = places.start + random.below(places.len());
        match random.below(4) {
            0 => bytes[place] = random.next() as u8,
            1 => bytes[place] ^= 1 << random.below(8),
            2 => bytes[place] = *random.pick(&[0, 1, 0x7f, 0x80, 0xff]),
            _ => bytes[place] = bytes[place].wrapping_add(1),
        }
    }
    bytes
}

fn is_a_refusal(kind: ErrorKind) -> bool {
    matches!(kind, ErrorKind::DataInvalid | ErrorKind::Unexpected)
}

#[test]
fn changed_blocks_are_refused_or_read_as_before() {
    let samples = samples();
    let (mut equal, mut refused) = (0, 0);
    for seed in cases(1_500) {
        let random = &mut Random::new(seed);
        let sample = random.pick(&samples);
        let blocks = blocks_start(&sample.bytes)..sample.bytes.len();
        let bytes = damaged(random, &sample.bytes, blocks);
        match read_manifest(&bytes, None) {
            Err(error) => {
                assert!(is_a_refusal(error.kind()), "seed {seed}: {error}");
                refused += 1;
            }
            Ok(new) => {
                let old = oracle::read_manifest(&bytes, None);
                let old = old.unwrap_or_else(|error| panic!("seed {seed}: {error}"));
                assert!(old == new, "seed {seed}");
                equal += 1;
            }
        }
    }
    println!("changed blocks: {refused} files refused, {equal} read alike");
}

#[test]
fn a_changed_header_never_crashes_the_reader() {
    let samples = samples();
    let (mut read, mut refused) = (0, 0);
    for seed in cases(3_000) {
        let random = &mut Random::new(seed);
        let sample = random.pick(&samples);
        let bytes = damaged(random, &sample.bytes, 0..blocks_start(&sample.bytes));
        match read_manifest(&bytes, None) {
            Err(error) => {
                assert!(is_a_refusal(error.kind()), "seed {seed}: {error}");
                refused += 1;
            }
            Ok(_) => read += 1,
        }
    }
    println!("changed headers: {refused} files refused, {read} read");
}
