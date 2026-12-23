use std::fmt;
use std::fs::{self, File};
use std::io::{self, ErrorKind as IoErrorKind, Read};
use std::path::Path;

use flate2::read::GzDecoder;
use iceberg::spec::TableMetadata;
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
pub(super) struct VersionFile {
    stat: String,
    head: Option<TableHead>,
}

impl VersionFile {
    pub(super) fn read(path: &Path) -> io::Result<Option<Self>> {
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

    pub(super) fn object_version(&self) -> Option<String> {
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
        let mut plain = Vec::new();
        GzDecoder::new(text.as_slice().chain(file)).read_to_end(&mut plain)?;
        return Ok(Fields::scan(&plain).head());
    }
    if let Some(head) = Fields::scan(&text).head() {
        return Ok(Some(head));
    }
    if len <= HEAD_BYTES {
        return Ok(None);
    }
    file.read_to_end(&mut text)?;
    Ok(Fields::scan(&text).head())
}

#[derive(Debug, Default)]
struct Fields {
    uuid: Option<String>,
    updated_ms: Option<i64>,
    whole: bool,
}

impl Fields {
    fn scan(text: &[u8]) -> Self {
        let mut fields = Self::default();
        let mut parser = serde_json::Deserializer::from_slice(text);
        let read = parser.deserialize_map(FieldVisitor(&mut fields));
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

    fn head_of(directory: &TempDir, name: &str, bytes: &[u8]) -> Option<TableHead> {
        let path = directory.path().join(name);
        fs::write(&path, bytes).expect("write");
        VersionFile::read(&path)
            .expect("read")
            .expect("present")
            .head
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
}
