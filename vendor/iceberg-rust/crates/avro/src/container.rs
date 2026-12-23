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

use std::io::{BufRead, BufReader, Read};

use flate2::{Decompress, FlushDecompress, Status};
use repark_iceberg_error::{Error, ErrorKind, Result};

use crate::decode::{Decoder, invalid};
use crate::encode::{put_bytes, put_long};
use crate::ocf::{OCF_MAGIC, read_ocf_header};

const SCHEMA_KEY: &str = "avro.schema";
const CODEC_KEY: &str = "avro.codec";
const MARKER_LEN: usize = 16;
const BLOCK_SIZE: usize = 16_000;
const SMALLEST_ENTRY: usize = 32;
const MAX_RESERVED: usize = 65_536;
const MIN_INFLATED: usize = 4_096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Codec {
    Null,
    Deflate,
    Zstandard,
}

impl Codec {
    fn named(name: Option<&[u8]>) -> Result<Self> {
        match name {
            None | Some(b"null") => Ok(Self::Null),
            Some(b"deflate") => Ok(Self::Deflate),
            Some(b"zstandard") => Ok(Self::Zstandard),
            Some(other) => Err(invalid(format!(
                "Avro codec '{}' is not supported",
                String::from_utf8_lossy(other)
            ))),
        }
    }

    fn decompress<'a>(self, block: &'a [u8], buffer: &'a mut Vec<u8>) -> Result<&'a [u8]> {
        buffer.clear();
        match self {
            Self::Null => return Ok(block),
            Self::Deflate => inflate(block, buffer)?,
            Self::Zstandard => zstd::stream::copy_decode(block, &mut *buffer).map_err(|error| {
                invalid("Avro block is not valid zstandard data").with_source(error)
            })?,
        }
        Ok(buffer)
    }
}

fn inflate(block: &[u8], buffer: &mut Vec<u8>) -> Result<()> {
    let mut stream = Decompress::new(false);
    let mut rest = block;
    loop {
        if buffer.len() == buffer.capacity() {
            buffer.reserve(MIN_INFLATED.max(block.len() * 4).max(buffer.len()));
        }
        let (read, written) = (stream.total_in(), stream.total_out());
        let status = stream
            .decompress_vec(rest, buffer, FlushDecompress::Finish)
            .map_err(|error| invalid("Avro block is not valid deflate data").with_source(error))?;
        if status == Status::StreamEnd {
            return Ok(());
        }
        let consumed = usize::try_from(stream.total_in() - read).unwrap_or(rest.len());
        rest = rest.get(consumed..).unwrap_or_default();
        let stuck = consumed == 0 && stream.total_out() == written;
        if stuck && buffer.len() < buffer.capacity() {
            return Err(invalid("Avro block ends inside its deflate data"));
        }
    }
}

pub struct Header<'a> {
    metadata: Vec<(&'a str, &'a [u8])>,
    codec: Codec,
    marker: [u8; MARKER_LEN],
}

impl<'a> Header<'a> {
    fn read(decoder: &mut Decoder<'a>) -> Result<Self> {
        if decoder.fixed(OCF_MAGIC.len()).ok() != Some(OCF_MAGIC) {
            return Err(invalid("Not an Avro file: the magic bytes are missing"));
        }
        let mut metadata = Vec::new();
        loop {
            let count = decoder.item_count()?;
            if count == 0 {
                break;
            }
            for _ in 0..count {
                metadata.push((decoder.string()?, decoder.bytes()?));
            }
        }
        let marker = decoder.array()?;
        let mut header = Self {
            metadata,
            codec: Codec::Null,
            marker,
        };
        header.codec = Codec::named(header.get(CODEC_KEY))?;
        Ok(header)
    }

    pub fn get(&self, key: &str) -> Option<&'a [u8]> {
        self.metadata
            .iter()
            .rev()
            .find(|(name, _)| *name == key)
            .map(|(_, value)| *value)
    }

    pub fn schema(&self) -> Result<&'a [u8]> {
        self.get(SCHEMA_KEY)
            .ok_or_else(|| invalid("The Avro file has no schema"))
    }

    fn read_block<T>(
        &self,
        count: i64,
        block: &[u8],
        buffer: &mut Vec<u8>,
        entries: &mut Vec<T>,
        read: &mut impl FnMut(&mut Decoder<'_>) -> Result<T>,
    ) -> Result<()> {
        let count = usize::try_from(count)
            .map_err(|_| invalid(format!("Avro block claims {count} entries")))?;
        let mut decoder = Decoder::new(self.codec.decompress(block, buffer)?);
        entries.reserve(
            count
                .min(decoder.remaining() / SMALLEST_ENTRY)
                .min(MAX_RESERVED),
        );
        for _ in 0..count {
            let before = decoder.remaining();
            entries.push(read(&mut decoder)?);
            if decoder.remaining() == before {
                return Err(invalid("An Avro entry takes no space in its block"));
            }
        }
        if !decoder.is_empty() {
            return Err(invalid(format!(
                "Avro block claims {count} entries, but {} bytes follow them",
                decoder.remaining()
            )));
        }
        Ok(())
    }

    fn check_marker(&self, marker: [u8; MARKER_LEN]) -> Result<()> {
        if marker == self.marker {
            Ok(())
        } else {
            Err(invalid(
                "Avro block does not end with the marker of its file",
            ))
        }
    }
}

pub struct Container<'a> {
    header: Header<'a>,
    blocks: &'a [u8],
}

impl<'a> Container<'a> {
    pub fn open(bytes: &'a [u8]) -> Result<Self> {
        let mut decoder = Decoder::new(bytes);
        let header = Header::read(&mut decoder)?;
        let blocks = decoder.fixed(decoder.remaining())?;
        Ok(Self { header, blocks })
    }

    pub fn header(&self) -> &Header<'a> {
        &self.header
    }

    pub fn read_entries<T>(
        &self,
        mut read: impl FnMut(&mut Decoder<'_>) -> Result<T>,
    ) -> Result<Vec<T>> {
        let mut entries = Vec::new();
        let mut buffer = Vec::new();
        let mut decoder = Decoder::new(self.blocks);
        while !decoder.is_empty() {
            let count = decoder.long()?;
            let block = decoder.bytes()?;
            self.header.check_marker(decoder.array()?)?;
            self.header
                .read_block(count, block, &mut buffer, &mut entries, &mut read)?;
        }
        Ok(entries)
    }
}

pub struct ContainerStream<R> {
    header: Vec<u8>,
    blocks: BufReader<R>,
}

impl<R: Read> ContainerStream<R> {
    pub fn open(reader: R) -> Result<Self> {
        let mut blocks = BufReader::new(reader);
        let header = read_ocf_header(&mut blocks)?.bytes;
        Ok(Self { header, blocks })
    }

    pub fn header(&self) -> Result<Header<'_>> {
        Header::read(&mut Decoder::new(&self.header))
    }

    pub fn read_entries<T>(
        self,
        mut read: impl FnMut(&mut Decoder<'_>) -> Result<T>,
    ) -> Result<Vec<T>> {
        let Self { header, mut blocks } = self;
        let header = Header::read(&mut Decoder::new(&header))?;
        let mut entries = Vec::new();
        let mut buffer = Vec::new();
        while !blocks.fill_buf().map_err(read_failed)?.is_empty() {
            let count = stream_long(&mut blocks)?;
            let size = stream_long(&mut blocks)?;
            let size = u64::try_from(size)
                .map_err(|_| invalid(format!("Avro length {size} is negative")))?;
            let mut block = Vec::new();
            blocks
                .by_ref()
                .take(size)
                .read_to_end(&mut block)
                .map_err(read_failed)?;
            if u64::try_from(block.len()).ok() != Some(size) {
                return Err(invalid("Avro data ends inside a block"));
            }
            let mut marker = [0; MARKER_LEN];
            blocks.read_exact(&mut marker).map_err(read_failed)?;
            header.check_marker(marker)?;
            header.read_block(count, &block, &mut buffer, &mut entries, &mut read)?;
        }
        Ok(entries)
    }
}

fn read_failed(error: std::io::Error) -> Error {
    Error::new(ErrorKind::DataInvalid, "Failed to read an Avro block").with_source(error)
}

fn stream_long<R: Read>(reader: &mut R) -> Result<i64> {
    let mut bytes = Vec::with_capacity(10);
    let mut byte = [0x80];
    while byte[0] >= 0x80 && bytes.len() < bytes.capacity() {
        reader.read_exact(&mut byte).map_err(read_failed)?;
        bytes.push(byte[0]);
    }
    Decoder::new(&bytes).long()
}

pub struct ContainerWriter {
    out: Vec<u8>,
    marker: [u8; MARKER_LEN],
    block: Vec<u8>,
    count: i64,
}

impl ContainerWriter {
    pub fn new(schema: &str, metadata: &[(&str, &[u8])]) -> Self {
        let marker: [u8; MARKER_LEN] = rand::random();
        let mut out = OCF_MAGIC.to_vec();
        put_long(&mut out, metadata.len() as i64 + 2);
        let own: [(&str, &[u8]); 2] = [(SCHEMA_KEY, schema.as_bytes()), (CODEC_KEY, b"null")];
        for (key, value) in own.iter().chain(metadata) {
            put_bytes(&mut out, key.as_bytes());
            put_bytes(&mut out, value);
        }
        put_long(&mut out, 0);
        out.extend_from_slice(&marker);
        Self {
            out,
            marker,
            block: Vec::with_capacity(BLOCK_SIZE),
            count: 0,
        }
    }

    pub fn append(&mut self, put: impl FnOnce(&mut Vec<u8>) -> Result<()>) -> Result<()> {
        let start = self.block.len();
        if let Err(error) = put(&mut self.block) {
            self.block.truncate(start);
            return Err(error);
        }
        self.count += 1;
        if self.block.len() >= BLOCK_SIZE {
            self.close_block();
        }
        Ok(())
    }

    fn close_block(&mut self) {
        if self.count > 0 {
            put_long(&mut self.out, self.count);
            put_bytes(&mut self.out, &self.block);
            self.out.extend_from_slice(&self.marker);
            self.block.clear();
            self.count = 0;
        }
    }

    pub fn finish(mut self) -> Vec<u8> {
        self.close_block();
        self.out
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    const SCHEMA: &str = r#""long""#;

    fn container(values: impl IntoIterator<Item = i64>) -> Vec<u8> {
        let mut writer = ContainerWriter::new(SCHEMA, &[("key", b"value")]);
        for value in values {
            writer
                .append(|out| {
                    put_long(out, value);
                    Ok(())
                })
                .unwrap();
        }
        writer.finish()
    }

    fn raw(codec: &[u8], blocks: &[(i64, &[u8])]) -> Vec<u8> {
        let mut out = OCF_MAGIC.to_vec();
        put_long(&mut out, 2);
        for (key, value) in [("avro.schema", SCHEMA.as_bytes()), ("avro.codec", codec)] {
            put_bytes(&mut out, key.as_bytes());
            put_bytes(&mut out, value);
        }
        put_long(&mut out, 0);
        out.extend_from_slice(&[7; MARKER_LEN]);
        for (count, block) in blocks {
            put_long(&mut out, *count);
            put_bytes(&mut out, block);
            out.extend_from_slice(&[7; MARKER_LEN]);
        }
        out
    }

    fn read(bytes: &[u8]) -> Result<Vec<i64>> {
        let whole =
            Container::open(bytes).and_then(|file| file.read_entries(|decoder| decoder.long()));
        let streamed = ContainerStream::open(bytes)
            .and_then(|file| file.read_entries(|decoder| decoder.long()));
        match (&whole, &streamed) {
            (Ok(whole), Ok(streamed)) => assert_eq!(whole, streamed),
            (Err(whole), Err(streamed)) => assert_eq!(whole.kind(), streamed.kind()),
            _ => panic!("the two readers disagree"),
        }
        whole
    }

    fn refused(bytes: &[u8]) {
        assert_eq!(read(bytes).err().unwrap().kind(), ErrorKind::DataInvalid);
    }

    fn deflated(bytes: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::DeflateEncoder::new(Vec::new(), Default::default());
        encoder.write_all(bytes).unwrap();
        encoder.finish().unwrap()
    }

    #[test]
    fn what_was_written_is_read_back() {
        for count in [0, 1, 2, 7_999, 8_000, 8_001, 50_000] {
            let bytes = container(0..count);
            assert_eq!(read(&bytes).unwrap(), (0..count).collect::<Vec<_>>());
            let file = Container::open(&bytes).unwrap();
            assert_eq!(file.header().schema().unwrap(), SCHEMA.as_bytes());
            assert_eq!(file.header().get("key"), Some(&b"value"[..]));
            assert_eq!(file.header().get("other"), None);
        }
    }

    #[test]
    fn a_failed_entry_leaves_nothing_behind() {
        let mut writer = ContainerWriter::new(SCHEMA, &[]);
        let put = |out: &mut Vec<u8>, value| {
            put_long(out, value);
            if value == 2 {
                Err(invalid("two"))
            } else {
                Ok(())
            }
        };
        assert!(writer.append(|out| put(out, 1)).is_ok());
        assert!(writer.append(|out| put(out, 2)).is_err());
        assert!(writer.append(|out| put(out, 3)).is_ok());
        assert_eq!(read(&writer.finish()).unwrap(), [1, 3]);
    }

    #[test]
    fn a_cut_file_is_an_error_unless_the_cut_is_between_blocks() {
        let bytes = container(0..9_000);
        let whole = read(&bytes).unwrap();
        let mut clean = Vec::new();
        for end in 0..bytes.len() {
            match read(&bytes[..end]) {
                Ok(values) => clean.push((end, values.len())),
                Err(error) => assert_eq!(error.kind(), ErrorKind::DataInvalid),
            }
        }
        assert_eq!(clean.len(), 2, "after the header and after the first block");
        assert_eq!(clean[0].1, 0);
        assert!(clean[1].1 > 0 && clean[1].1 < whole.len());
    }

    #[test]
    fn a_block_must_hold_what_it_claims() {
        let two = [2, 4];
        assert_eq!(read(&raw(b"null", &[(2, &two)])).unwrap(), [1, 2]);
        for count in [0, 1, 3, -2, i64::MAX, i64::MIN] {
            refused(&raw(b"null", &[(count, &two)]));
        }
        let after_empty = raw(b"null", &[(0, &[]), (2, &two)]);
        assert_eq!(read(&after_empty).unwrap(), [1, 2]);
        refused(&raw(b"null", &[(1, &[])]));
    }

    #[test]
    fn codecs_are_read_and_unknown_ones_refused() {
        let values: Vec<i64> = (0..20_000).map(|value| value % 977).collect();
        let mut block = Vec::new();
        values.iter().for_each(|value| put_long(&mut block, *value));
        let count = values.len() as i64;
        let deflate = deflated(&block);
        assert_eq!(
            read(&raw(b"deflate", &[(count, &deflate), (count, &deflate)]))
                .unwrap()
                .len(),
            values.len() * 2
        );
        let zstandard = zstd::encode_all(&block[..], 0).unwrap();
        assert_eq!(
            read(&raw(b"zstandard", &[(count, &zstandard)])).unwrap(),
            values
        );
        for (codec, good) in [(&b"deflate"[..], &deflate), (b"zstandard", &zstandard)] {
            for end in [0, 1, good.len() / 2, good.len() - 1] {
                refused(&raw(codec, &[(count, &good[..end])]));
            }
            let mut noise = good.clone();
            noise.iter_mut().for_each(|byte| *byte ^= 0x5a);
            refused(&raw(codec, &[(count, &noise)]));
        }
        for codec in [&b"snappy"[..], b"bzip2", b"Null", b"", b"\xff"] {
            refused(&raw(codec, &[]));
        }
    }

    #[test]
    fn damaged_headers_are_refused() {
        let good = raw(b"null", &[(1, &[2])]);
        assert_eq!(read(&good).unwrap(), [1]);
        let mut wrong_magic = good.clone();
        wrong_magic[3] = 2;
        refused(&wrong_magic);
        let mut wrong_marker = good.clone();
        *wrong_marker.last_mut().unwrap() = 8;
        refused(&wrong_marker);
        for count in [-3, 3, i64::MAX, i64::MIN] {
            let mut bytes = OCF_MAGIC.to_vec();
            put_long(&mut bytes, count);
            bytes.extend_from_slice(&good[5..]);
            refused(&bytes);
        }
    }
}
