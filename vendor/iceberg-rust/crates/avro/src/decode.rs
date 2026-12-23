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

use repark_iceberg_error::{Error, ErrorKind, Result};

const MAX_VARINT_BYTES: usize = 10;

pub(crate) fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, message)
}

fn truncated() -> Error {
    invalid("Avro data ends inside a value")
}

fn unzigzag(value: u64) -> i64 {
    ((value >> 1) as i64) ^ -((value & 1) as i64)
}

pub struct Decoder<'a> {
    rest: &'a [u8],
}

impl<'a> Decoder<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    pub fn remaining(&self) -> usize {
        self.rest.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    #[inline]
    pub fn long(&mut self) -> Result<i64> {
        match self.rest.split_first() {
            Some((&byte, rest)) if byte < 0x80 => {
                self.rest = rest;
                Ok(unzigzag(u64::from(byte)))
            }
            _ => self.long_varint(),
        }
    }

    fn long_varint(&mut self) -> Result<i64> {
        let mut value = 0u64;
        let mut rest = self.rest;
        for position in 0..MAX_VARINT_BYTES {
            let Some((&byte, tail)) = rest.split_first() else {
                return Err(truncated());
            };
            rest = tail;
            if position + 1 == MAX_VARINT_BYTES && byte > 1 {
                break;
            }
            value |= u64::from(byte & 0x7f) << (7 * position);
            if byte < 0x80 {
                self.rest = rest;
                return Ok(unzigzag(value));
            }
        }
        Err(invalid("Avro integer does not fit in 64 bits"))
    }

    #[inline]
    pub fn int(&mut self) -> Result<i32> {
        let value = self.long()?;
        i32::try_from(value).map_err(|_| invalid(format!("Avro int {value} is out of range")))
    }

    pub fn boolean(&mut self) -> Result<bool> {
        match self.array::<1>()? {
            [0] => Ok(false),
            [1] => Ok(true),
            [byte] => Err(invalid(format!("Avro boolean has the value {byte}"))),
        }
    }

    pub fn float(&mut self) -> Result<f32> {
        self.array().map(f32::from_le_bytes)
    }

    pub fn double(&mut self) -> Result<f64> {
        self.array().map(f64::from_le_bytes)
    }

    #[inline]
    pub fn length(&mut self) -> Result<usize> {
        let length = self.long()?;
        usize::try_from(length).map_err(|_| invalid(format!("Avro length {length} is negative")))
    }

    #[inline]
    pub fn fixed(&mut self, size: usize) -> Result<&'a [u8]> {
        let (bytes, rest) = self.rest.split_at_checked(size).ok_or_else(truncated)?;
        self.rest = rest;
        Ok(bytes)
    }

    pub fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (bytes, rest) = self.rest.split_first_chunk::<N>().ok_or_else(truncated)?;
        self.rest = rest;
        Ok(*bytes)
    }

    #[inline]
    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let length = self.length()?;
        self.fixed(length)
    }

    pub fn string(&mut self) -> Result<&'a str> {
        utf8(self.bytes()?)
    }

    pub fn item_count(&mut self) -> Result<usize> {
        let count = self.long()?;
        if count < 0 {
            self.long()?;
        }
        usize::try_from(count.unsigned_abs())
            .map_err(|_| invalid(format!("Avro collection claims {count} items")))
    }
}

pub(crate) fn utf8(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes)
        .map_err(|error| invalid("Avro string is not UTF-8").with_source(error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encode::put_long;

    fn kind<T>(result: Result<T>) -> ErrorKind {
        result.err().unwrap().kind()
    }

    #[test]
    fn longs_survive_a_round_trip() {
        let edges = [0, -1, 1, 63, 64, -64, -65, 8191, i64::MAX, i64::MIN];
        let powers = (0..63).flat_map(|shift| [1i64 << shift, -(1i64 << shift)]);
        for value in edges.into_iter().chain(powers) {
            let mut out = Vec::new();
            put_long(&mut out, value);
            let mut decoder = Decoder::new(&out);
            assert_eq!(decoder.long().unwrap(), value);
            assert!(decoder.is_empty());
        }
    }

    #[test]
    fn damaged_integers_are_refused() {
        assert_eq!(kind(Decoder::new(&[]).long()), ErrorKind::DataInvalid);
        assert_eq!(kind(Decoder::new(&[0x80]).long()), ErrorKind::DataInvalid);
        assert_eq!(
            kind(Decoder::new(&[0xff; 11]).long()),
            ErrorKind::DataInvalid
        );
        let mut overflow = [0x80; 10];
        overflow[9] = 2;
        assert_eq!(kind(Decoder::new(&overflow).long()), ErrorKind::DataInvalid);
        let mut wide = Vec::new();
        put_long(&mut wide, i64::from(i32::MAX) + 1);
        assert_eq!(kind(Decoder::new(&wide).int()), ErrorKind::DataInvalid);
    }

    #[test]
    fn lengths_never_reach_past_the_input() {
        for length in [-1, 3, i64::MAX, i64::MIN] {
            let mut out = Vec::new();
            put_long(&mut out, length);
            out.extend_from_slice(b"ab");
            assert_eq!(kind(Decoder::new(&out).bytes()), ErrorKind::DataInvalid);
        }
        assert_eq!(
            kind(Decoder::new(&[2, 0xff]).string()),
            ErrorKind::DataInvalid
        );
        assert_eq!(kind(Decoder::new(&[7]).boolean()), ErrorKind::DataInvalid);
        assert_eq!(kind(Decoder::new(&[0; 3]).float()), ErrorKind::DataInvalid);
        assert_eq!(kind(Decoder::new(&[0; 7]).double()), ErrorKind::DataInvalid);
    }

    #[test]
    fn a_negative_item_count_carries_a_byte_size() {
        assert_eq!(Decoder::new(&[5, 8]).item_count().unwrap(), 3);
        assert_eq!(Decoder::new(&[6]).item_count().unwrap(), 3);
        assert_eq!(
            kind(Decoder::new(&[5]).item_count()),
            ErrorKind::DataInvalid
        );
    }
}
