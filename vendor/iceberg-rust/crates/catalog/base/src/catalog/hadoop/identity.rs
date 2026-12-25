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

use std::fmt;
use std::fs::{self, File};
use std::io::{self, ErrorKind as IoErrorKind, Read};
use std::path::Path;

use flate2::read::GzDecoder;
use repark_iceberg_format::spec::TableMetadata;
use serde::Deserialize;
use serde::de::{Deserializer as _, IgnoredAny, MapAccess, Visitor};
use uuid::Uuid;

const HEAD_BYTES: u64 = 8 * 1024;
const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TableHead {
    uuid: Uuid,
    updated_ms: i64,
}

impl TableHead {
    fn of(metadata: &TableMetadata) -> Self {
        Self {
            uuid: metadata.uuid(),
            updated_ms: metadata.last_updated_ms(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionFile {
    stat: String,
    head: Option<TableHead>,
}

impl VersionFile {
    pub fn read(path: &Path) -> io::Result<Option<Self>> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == IoErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let found = file.metadata()?;
        Ok(Some(Self {
            stat: stat_text(&found),
            head: read_head(file, found.len())?,
        }))
    }

    pub(super) fn written(stat: &fs::Metadata, metadata: &TableMetadata) -> Self {
        Self {
            stat: stat_text(stat),
            head: Some(TableHead::of(metadata)),
        }
    }

    pub fn object_version(&self) -> Option<String> {
        self.head
            .map(|head| format!("{}:{}:{}", self.stat, head.uuid, head.updated_ms))
    }

    pub(super) fn describes(&self, metadata: &TableMetadata) -> bool {
        self.head.is_none_or(|head| head == TableHead::of(metadata))
    }

    pub(super) fn still_at(path: &Path, identity: Option<&str>) -> bool {
        match Self::read(path) {
            Ok(Some(found)) => {
                identity.is_none_or(|identity| found.object_version().as_deref() == Some(identity))
            }
            _ => false,
        }
    }
}

#[cfg(unix)]
fn stat_text(file: &fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt;

    format!(
        "{}:{}:{}:{}.{}",
        file.dev(),
        file.ino(),
        file.len(),
        file.mtime(),
        file.mtime_nsec()
    )
}

#[cfg(not(unix))]
fn stat_text(file: &fs::Metadata) -> String {
    let since_epoch = file
        .modified()
        .ok()
        .and_then(|modified| modified.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |since| since.as_nanos());
    format!("{}:{since_epoch}", file.len())
}

fn read_head(mut file: File, len: u64) -> io::Result<Option<TableHead>> {
    let first = usize::try_from(len.min(HEAD_BYTES)).unwrap_or(0);
    let mut text = vec![0; first];
    file.read_exact(&mut text)?;
    if text.starts_with(&GZIP_MAGIC) {
        return read_gzip_head(GzDecoder::new(text.as_slice().chain(file)));
    }
    let scanned = Fields::scan(&text);
    if len <= HEAD_BYTES {
        return Ok(scanned.head());
    }
    if !scanned.cut
        && let Some(head) = scanned.head()
    {
        return Ok(Some(head));
    }
    file.read_to_end(&mut text)?;
    Ok(Fields::scan(&text).head())
}

fn read_gzip_head(mut unpacked: impl Read) -> io::Result<Option<TableHead>> {
    let mut plain = Vec::new();
    let read = unpacked.by_ref().take(HEAD_BYTES).read_to_end(&mut plain)?;
    let first = Fields::scan(&plain);
    if u64::try_from(read).is_ok_and(|read| read < HEAD_BYTES) {
        return Ok(first.head());
    }
    if first.found()
        && !first.cut
        && let Some(head) = first.head()
    {
        return Ok(Some(head));
    }
    unpacked.read_to_end(&mut plain)?;
    Ok(Fields::scan(&plain).head())
}

#[derive(Debug, Default)]
struct Fields {
    uuid: Option<String>,
    updated_ms: Option<i64>,
    whole: bool,
    cut: bool,
}

impl Fields {
    fn scan(text: &[u8]) -> Self {
        let mut fields = Self::default();
        let mut parser = serde_json::Deserializer::from_slice(text);
        let read = parser.deserialize_map(FieldVisitor(&mut fields));
        fields.cut = read.as_ref().is_err_and(serde_json::Error::is_eof);
        fields.whole = read.is_ok() && parser.end().is_ok();
        fields
    }

    fn found(&self) -> bool {
        self.uuid.is_some() && self.updated_ms.is_some()
    }

    fn head(self) -> Option<TableHead> {
        let updated_ms = self.updated_ms?;
        let uuid = match self.uuid {
            Some(text) => Uuid::parse_str(&text).ok()?,
            None if self.whole => Uuid::nil(),
            None => return None,
        };
        Some(TableHead { uuid, updated_ms })
    }
}

#[derive(Deserialize)]
enum Key {
    #[serde(rename = "table-uuid")]
    Uuid,
    #[serde(rename = "last-updated-ms")]
    UpdatedMs,
    #[serde(other)]
    Other,
}

struct FieldVisitor<'fields>(&'fields mut Fields);

impl<'de> Visitor<'de> for FieldVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a table metadata object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while !self.0.found() {
            let Some(key) = map.next_key::<Key>()? else {
                return Ok(());
            };
            match key {
                Key::Uuid => self.0.uuid = Some(map.next_value()?),
                Key::UpdatedMs => self.0.updated_ms = Some(map.next_value()?),
                Key::Other => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::Compression;
    use flate2::write::GzEncoder;
    use tempfile::TempDir;

    use super::*;

    const UUID: &str = "0f0e0d0c-0b0a-4908-8706-050403020100";

    fn read_of(directory: &TempDir, name: &str, bytes: &[u8]) -> io::Result<Option<TableHead>> {
        let path = directory.path().join(name);
        fs::write(&path, bytes).expect("write");
        Ok(VersionFile::read(&path)?.expect("present").head)
    }

    fn head_of(directory: &TempDir, name: &str, bytes: &[u8]) -> Option<TableHead> {
        read_of(directory, name, bytes).expect("read")
    }

    fn zipped(text: &str) -> Vec<u8> {
        let mut zipped = GzEncoder::new(Vec::new(), Compression::default());
        zipped.write_all(text.as_bytes()).expect("compress");
        zipped.finish().expect("compress")
    }

    fn named(updated_ms: i64) -> TableHead {
        TableHead {
            uuid: Uuid::parse_str(UUID).expect("uuid"),
            updated_ms,
        }
    }

    #[test]
    fn the_head_names_the_table_and_its_moment_wherever_the_fields_stand() {
        let directory = TempDir::new().expect("directory");
        let expected = Some(TableHead {
            uuid: Uuid::parse_str(UUID).expect("uuid"),
            updated_ms: 7,
        });
        let short = format!(r#"{{"format-version":2,"table-uuid":"{UUID}","last-updated-ms":7}}"#);
        assert_eq!(head_of(&directory, "short", short.as_bytes()), expected);
        let filler = "x".repeat(usize::try_from(HEAD_BYTES).expect("size"));
        let late = format!(
            r#"{{"location":"{filler}","last-updated-ms":7,"table-uuid":"{UUID}","more":[1,{{"a":"b"}}]}}"#
        );
        assert_eq!(head_of(&directory, "late", late.as_bytes()), expected);
        let mut zipped = GzEncoder::new(Vec::new(), Compression::default());
        zipped.write_all(late.as_bytes()).expect("compress");
        let zipped = zipped.finish().expect("compress");
        assert_eq!(head_of(&directory, "zipped", &zipped), expected);
        let unnamed = r#"{"format-version":1,"last-updated-ms":7,"schema":{}}"#;
        assert_eq!(
            head_of(&directory, "unnamed", unnamed.as_bytes()),
            Some(TableHead {
                uuid: Uuid::nil(),
                updated_ms: 7
            })
        );
        for broken in [
            r#"{"format"#.to_string(),
            format!(r#"{{"table-uuid":"{UUID}"}}"#),
            r#"{"table-uuid":"not a uuid","last-updated-ms":7}"#.to_string(),
            format!(r#"{{"location":"{filler}","last-updated-ms":7"#),
            String::new(),
        ] {
            assert_eq!(head_of(&directory, "broken", broken.as_bytes()), None);
        }
        assert!(
            VersionFile::read(&directory.path().join("absent"))
                .expect("read")
                .is_none()
        );
    }

    #[test]
    fn a_plain_file_names_its_whole_moment_when_the_number_runs_across_the_first_bytes() {
        let directory = TempDir::new().expect("directory");
        let before = format!(r#"{{"table-uuid":"{UUID}","location":""#);
        let field = r#"","last-updated-ms":"#;
        let edge = usize::try_from(HEAD_BYTES).expect("size") - 5;
        let pad = "x".repeat(edge - before.len() - field.len());
        let across = format!("{before}{pad}{field}1766400000000}}");
        assert_eq!(
            head_of(&directory, "across", across.as_bytes()),
            Some(named(1_766_400_000_000))
        );
        let ends_at_the_edge = format!("{before}{pad}{field}17664}}");
        assert_eq!(
            head_of(&directory, "edge", ends_at_the_edge.as_bytes()),
            Some(named(17_664))
        );
    }

    #[test]
    fn a_gzip_file_names_the_head_its_whole_text_names() {
        let directory = TempDir::new().expect("directory");
        let filler = "x".repeat(usize::try_from(HEAD_BYTES).expect("size"));
        let short = format!(r#"{{"format-version":2,"table-uuid":"{UUID}","last-updated-ms":7}}"#);
        assert_eq!(
            head_of(&directory, "short", &zipped(&short)),
            Some(named(7))
        );
        let early = format!(
            r#"{{"format-version":2,"table-uuid":"{UUID}","last-updated-ms":7,"location":"{filler}"}}"#
        );
        assert_eq!(
            head_of(&directory, "early", &zipped(&early)),
            Some(named(7))
        );
        let late = format!(
            r#"{{"location":"{filler}","last-updated-ms":7,"table-uuid":"{UUID}","more":[1,{{"a":"b"}}]}}"#
        );
        assert_eq!(head_of(&directory, "late", &zipped(&late)), Some(named(7)));
        let before = format!(r#"{{"table-uuid":"{UUID}","location":""#);
        let field = r#"","last-updated-ms":"#;
        let edge = usize::try_from(HEAD_BYTES).expect("size") - 5;
        let pad = "x".repeat(edge - before.len() - field.len());
        let across = format!("{before}{pad}{field}1766400000000}}");
        assert_eq!(
            head_of(&directory, "across", &zipped(&across)),
            Some(named(1_766_400_000_000))
        );
        let unnamed = r#"{"format-version":1,"last-updated-ms":7,"schema":{}}"#;
        let long_unnamed =
            format!(r#"{{"format-version":1,"last-updated-ms":7,"location":"{filler}"}}"#);
        for text in [unnamed.to_string(), long_unnamed] {
            assert_eq!(
                head_of(&directory, "unnamed", &zipped(&text)),
                Some(TableHead {
                    uuid: Uuid::nil(),
                    updated_ms: 7
                })
            );
        }
        let closed = r#"{"format-version":1,"last-updated-ms":7}"#;
        let spaces = " ".repeat(usize::try_from(HEAD_BYTES).expect("size") - closed.len());
        let trailing = format!("{closed}{spaces}x");
        assert_eq!(head_of(&directory, "trailing", &zipped(&trailing)), None);
        for broken in [
            format!(r#"{{"table-uuid":"{UUID}"}}"#),
            r#"{"table-uuid":"not a uuid","last-updated-ms":7}"#.to_string(),
            format!(r#"{{"location":"{filler}","table-uuid":"not a uuid","last-updated-ms":7}}"#),
            format!(r#"{{"table-uuid":"not a uuid","last-updated-ms":7,"location":"{filler}"}}"#),
            format!(r#"{{"location":"{filler}","last-updated-ms":7"#),
        ] {
            assert_eq!(head_of(&directory, "broken", &zipped(&broken)), None);
        }
    }

    #[test]
    fn a_gzip_file_cut_short_answers_as_far_as_its_head_was_read() {
        let directory = TempDir::new().expect("directory");
        let filler = "x".repeat(usize::try_from(HEAD_BYTES).expect("size"));
        let short = format!(r#"{{"format-version":2,"table-uuid":"{UUID}","last-updated-ms":7}}"#);
        let late =
            format!(r#"{{"location":"{filler}","last-updated-ms":7,"table-uuid":"{UUID}"}}"#);
        for text in [short, late] {
            let whole = zipped(&text);
            for cut in [&whole[..whole.len() - 8], &whole[..whole.len() / 2]] {
                assert!(read_of(&directory, "cut", cut).is_err());
            }
        }
        let early =
            format!(r#"{{"table-uuid":"{UUID}","last-updated-ms":7,"location":"{filler}"}}"#);
        let whole = zipped(&early);
        let cut = &whole[..whole.len() - 8];
        assert_eq!(head_of(&directory, "cut", cut), Some(named(7)));
        let plain = &early.as_bytes()[..early.len() - 8];
        assert_eq!(head_of(&directory, "cut plain", plain), Some(named(7)));
    }
}
