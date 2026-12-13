use std::collections::BTreeMap;

use repark_error::Error;
use repark_error::text::{Reader, Text, Token, Writer};
use repark_plan_logical::{CatalogRef, Selector};
use repark_types::Schema;

use crate::capability::{Capabilities, Capability, RowMode};
use crate::describe::{
    PartitionField, Relation, RowIdentifier, SortField, TableDescription, TimeTravel, Transform,
    Version, ViewDescription, ViewKind,
};
use crate::name::{Identifier, RelationName};

impl Text for Identifier {
    fn write(&self, w: &mut Writer) {
        w.open("identifier");
        self.namespace.write(w);
        self.name.write(w);
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("identifier")?;
        let namespace = Vec::<String>::read(r)?;
        let name = String::read(r)?;
        r.close()?;
        Ok(Identifier { namespace, name })
    }
}

impl Text for RelationName {
    fn write(&self, w: &mut Writer) {
        w.open("name");
        match &self.catalog {
            CatalogRef::Named(catalog) => {
                w.open("named");
                catalog.write(w);
                w.close();
            }
            CatalogRef::Session => w.atom("session"),
        }
        self.identifier.write(w);
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("name")?;
        let catalog = if matches!(r.peek(), Some(Token::Open)) {
            r.open("named")?;
            let catalog = String::read(r)?;
            r.close()?;
            CatalogRef::Named(catalog)
        } else {
            match r.atom()?.as_str() {
                "session" => CatalogRef::Session,
                other => return Err(r.error(&format!("expected a catalog, found {other}"))),
            }
        };
        let identifier = Identifier::read(r)?;
        r.close()?;
        Ok(RelationName {
            catalog,
            identifier,
        })
    }
}

impl Text for TimeTravel {
    fn write(&self, w: &mut Writer) {
        match self {
            TimeTravel::Version(version) => tagged(w, "version", version),
            TimeTravel::Timestamp(micros) => tagged(w, "timestamp", micros),
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let tag = r.open_any()?;
        let travel = match tag.as_str() {
            "version" => TimeTravel::Version(String::read(r)?),
            "timestamp" => TimeTravel::Timestamp(i64::read(r)?),
            other => return Err(r.error(&format!("expected a time travel, found ({other}"))),
        };
        r.close()?;
        Ok(travel)
    }
}

fn tagged<T: Text>(w: &mut Writer, tag: &str, value: &T) {
    w.open(tag);
    value.write(w);
    w.close();
}

fn write_selector(selector: &Selector, w: &mut Writer) {
    match selector {
        Selector::Current => w.atom("current"),
        Selector::Snapshot(id) => tagged(w, "snapshot", id),
        Selector::Timestamp(micros) => tagged(w, "timestamp", micros),
        Selector::Branch(name) => tagged(w, "branch", name),
        Selector::Tag(name) => tagged(w, "tag", name),
        Selector::Version(text) => tagged(w, "version", text),
    }
}

fn read_selector(r: &mut Reader) -> Result<Selector, Error> {
    if !matches!(r.peek(), Some(Token::Open)) {
        return match r.atom()?.as_str() {
            "current" => Ok(Selector::Current),
            other => Err(r.error(&format!("expected a selector, found {other}"))),
        };
    }
    let tag = r.open_any()?;
    let selector = match tag.as_str() {
        "snapshot" => Selector::Snapshot(i64::read(r)?),
        "timestamp" => Selector::Timestamp(i64::read(r)?),
        "branch" => Selector::Branch(String::read(r)?),
        "tag" => Selector::Tag(String::read(r)?),
        "version" => Selector::Version(String::read(r)?),
        other => return Err(r.error(&format!("expected a selector, found ({other}"))),
    };
    r.close()?;
    Ok(selector)
}

impl Text for Version {
    fn write(&self, w: &mut Writer) {
        w.open("read");
        write_selector(&self.selector, w);
        self.snapshot.write(w);
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("read")?;
        let selector = read_selector(r)?;
        let snapshot = Option::<i64>::read(r)?;
        r.close()?;
        Ok(Version { selector, snapshot })
    }
}

fn mode_word(mode: RowMode) -> &'static str {
    match mode {
        RowMode::CopyOnWrite => "copy_on_write",
        RowMode::MergeOnRead => "merge_on_read",
    }
}

impl Text for Capability {
    fn write(&self, w: &mut Writer) {
        let (tag, mode) = match self {
            Capability::Read => return w.atom("read"),
            Capability::Append => return w.atom("append"),
            Capability::OverwriteByFilter => return w.atom("overwrite_by_filter"),
            Capability::OverwriteDynamic => return w.atom("overwrite_dynamic"),
            Capability::Truncate => return w.atom("truncate"),
            Capability::TimeTravel => return w.atom("time_travel"),
            Capability::Branches => return w.atom("branches"),
            Capability::Tags => return w.atom("tags"),
            Capability::SchemaEvolution => return w.atom("schema_evolution"),
            Capability::RowLineage => return w.atom("row_lineage"),
            Capability::Delete(mode) => ("delete", mode),
            Capability::Update(mode) => ("update", mode),
            Capability::Merge(mode) => ("merge", mode),
        };
        w.open(tag);
        w.atom(mode_word(*mode));
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        if matches!(r.peek(), Some(Token::Open)) {
            let tag = r.open_any()?;
            let mode = match r.atom()?.as_str() {
                "copy_on_write" => RowMode::CopyOnWrite,
                "merge_on_read" => RowMode::MergeOnRead,
                other => return Err(r.error(&format!("expected a row mode, found {other}"))),
            };
            let capability = match tag.as_str() {
                "delete" => Capability::Delete(mode),
                "update" => Capability::Update(mode),
                "merge" => Capability::Merge(mode),
                other => return Err(r.error(&format!("expected a row change, found ({other}"))),
            };
            r.close()?;
            return Ok(capability);
        }
        let word = r.atom()?;
        Ok(match word.as_str() {
            "read" => Capability::Read,
            "append" => Capability::Append,
            "overwrite_by_filter" => Capability::OverwriteByFilter,
            "overwrite_dynamic" => Capability::OverwriteDynamic,
            "truncate" => Capability::Truncate,
            "time_travel" => Capability::TimeTravel,
            "branches" => Capability::Branches,
            "tags" => Capability::Tags,
            "schema_evolution" => Capability::SchemaEvolution,
            "row_lineage" => Capability::RowLineage,
            other => return Err(r.error(&format!("expected a capability, found {other}"))),
        })
    }
}

impl Text for Capabilities {
    fn write(&self, w: &mut Writer) {
        let all: Vec<Capability> = self.iter().collect();
        all.write(w);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let declared = Vec::<Capability>::read(r)?;
        Capabilities::new(declared)
            .map_err(|error| r.error("the capabilities are refused").with_cause(error))
    }
}

impl Text for Transform {
    fn write(&self, w: &mut Writer) {
        match self {
            Transform::Bucket(width) => tagged(w, "bucket", width),
            Transform::Truncate(width) => tagged(w, "truncate", width),
            Transform::Identity => w.atom("identity"),
            Transform::Year => w.atom("year"),
            Transform::Month => w.atom("month"),
            Transform::Day => w.atom("day"),
            Transform::Hour => w.atom("hour"),
            Transform::Void => w.atom("void"),
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        if matches!(r.peek(), Some(Token::Open)) {
            let tag = r.open_any()?;
            let width = u32::read(r)?;
            r.close()?;
            return match tag.as_str() {
                "bucket" => Ok(Transform::Bucket(width)),
                "truncate" => Ok(Transform::Truncate(width)),
                other => Err(r.error(&format!("expected a transform, found ({other}"))),
            };
        }
        Ok(match r.atom()?.as_str() {
            "identity" => Transform::Identity,
            "year" => Transform::Year,
            "month" => Transform::Month,
            "day" => Transform::Day,
            "hour" => Transform::Hour,
            "void" => Transform::Void,
            other => return Err(r.error(&format!("expected a transform, found {other}"))),
        })
    }
}

impl Text for PartitionField {
    fn write(&self, w: &mut Writer) {
        w.open("partition");
        self.source.write(w);
        self.transform.write(w);
        self.name.write(w);
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("partition")?;
        let source = Vec::<u32>::read(r)?;
        let transform = Transform::read(r)?;
        let name = String::read(r)?;
        r.close()?;
        Ok(PartitionField {
            source,
            transform,
            name,
        })
    }
}

impl Text for SortField {
    fn write(&self, w: &mut Writer) {
        w.open("sort");
        self.source.write(w);
        self.transform.write(w);
        w.atom(if self.ascending { "asc" } else { "desc" });
        w.atom(if self.nulls_first {
            "nulls_first"
        } else {
            "nulls_last"
        });
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("sort")?;
        let source = Vec::<u32>::read(r)?;
        let transform = Transform::read(r)?;
        let ascending = match r.atom()?.as_str() {
            "asc" => true,
            "desc" => false,
            other => return Err(r.error(&format!("expected asc or desc, found {other}"))),
        };
        let nulls_first = match r.atom()?.as_str() {
            "nulls_first" => true,
            "nulls_last" => false,
            other => return Err(r.error(&format!("expected a null order, found {other}"))),
        };
        r.close()?;
        Ok(SortField {
            source,
            transform,
            ascending,
            nulls_first,
        })
    }
}

impl Text for RowIdentifier {
    fn write(&self, w: &mut Writer) {
        w.open("row_id");
        self.columns.write(w);
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("row_id")?;
        let columns = Vec::<u32>::read(r)?;
        r.close()?;
        Ok(RowIdentifier { columns })
    }
}

fn write_map(map: &BTreeMap<String, String>, w: &mut Writer) {
    w.open_list();
    for (key, value) in map {
        w.open("entry");
        key.write(w);
        value.write(w);
        w.close();
    }
    w.close();
}

fn read_map(r: &mut Reader) -> Result<BTreeMap<String, String>, Error> {
    r.expect(&Token::ListOpen)?;
    let mut map = BTreeMap::new();
    while !r.list_end() {
        r.open("entry")?;
        let key = String::read(r)?;
        let value = String::read(r)?;
        r.close()?;
        if map.insert(key, value).is_some() {
            return Err(r.error("a key is given twice"));
        }
    }
    Ok(map)
}

impl Text for TableDescription {
    fn write(&self, w: &mut Writer) {
        w.open("table");
        w.field("name");
        self.name.write(w);
        w.field("identity");
        self.identity.write(w);
        w.field("schema");
        self.schema.write(w);
        w.field("metadata");
        self.metadata.write(w);
        w.field("row_id");
        self.row_id.write(w);
        w.field("partitioning");
        self.partitioning.write(w);
        w.field("sort_order");
        self.sort_order.write(w);
        w.field("properties");
        write_map(&self.properties, w);
        w.field("version");
        self.version.write(w);
        w.field("capabilities");
        self.capabilities.write(w);
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("table")?;
        r.field("name")?;
        let name = RelationName::read(r)?;
        r.field("identity")?;
        let identity = String::read(r)?;
        r.field("schema")?;
        let schema = Schema::read(r)?;
        r.field("metadata")?;
        let metadata = Schema::read(r)?;
        r.field("row_id")?;
        let row_id = Option::<RowIdentifier>::read(r)?;
        r.field("partitioning")?;
        let partitioning = Vec::<PartitionField>::read(r)?;
        r.field("sort_order")?;
        let sort_order = Vec::<SortField>::read(r)?;
        r.field("properties")?;
        let properties = read_map(r)?;
        r.field("version")?;
        let version = Version::read(r)?;
        r.field("capabilities")?;
        let capabilities = Capabilities::read(r)?;
        r.close()?;
        let table = TableDescription {
            name,
            identity,
            schema,
            metadata,
            row_id,
            partitioning,
            sort_order,
            properties,
            version,
            capabilities,
        };
        table.check().map_err(|error| {
            r.error("the table description is refused")
                .with_cause(error)
        })?;
        Ok(table)
    }
}

impl Text for ViewDescription {
    fn write(&self, w: &mut Writer) {
        w.open("view");
        w.field("name");
        self.name.write(w);
        w.field("kind");
        w.atom(match self.kind {
            ViewKind::Permanent => "permanent",
            ViewKind::Temporary => "temporary",
            ViewKind::GlobalTemporary => "global_temporary",
        });
        w.field("text");
        self.text.write(w);
        w.field("catalog");
        self.catalog.write(w);
        w.field("namespace");
        self.namespace.write(w);
        w.field("settings");
        write_map(&self.settings, w);
        w.field("columns");
        self.columns.write(w);
        w.field("query_columns");
        self.query_columns.write(w);
        w.field("temporaries");
        self.temporaries.write(w);
        w.field("properties");
        write_map(&self.properties, w);
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("view")?;
        r.field("name")?;
        let name = RelationName::read(r)?;
        r.field("kind")?;
        let kind = match r.atom()?.as_str() {
            "permanent" => ViewKind::Permanent,
            "temporary" => ViewKind::Temporary,
            "global_temporary" => ViewKind::GlobalTemporary,
            other => return Err(r.error(&format!("expected a view kind, found {other}"))),
        };
        r.field("text")?;
        let text = String::read(r)?;
        r.field("catalog")?;
        let catalog = String::read(r)?;
        r.field("namespace")?;
        let namespace = Vec::<String>::read(r)?;
        r.field("settings")?;
        let settings = read_map(r)?;
        r.field("columns")?;
        let columns = Schema::read(r)?;
        r.field("query_columns")?;
        let query_columns = Vec::<String>::read(r)?;
        r.field("temporaries")?;
        let temporaries = Vec::<Vec<String>>::read(r)?;
        r.field("properties")?;
        let properties = read_map(r)?;
        r.close()?;
        let view = ViewDescription {
            name,
            kind,
            text,
            catalog,
            namespace,
            settings,
            columns,
            query_columns,
            temporaries,
            properties,
        };
        view.check()
            .map_err(|error| r.error("the view description is refused").with_cause(error))?;
        Ok(view)
    }
}

impl Text for Relation {
    fn write(&self, w: &mut Writer) {
        match self {
            Relation::Table(table) => table.write(w),
            Relation::View(view) => view.write(w),
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        match r.peek_tag().as_deref() {
            Some("table") => TableDescription::read(r).map(Relation::Table),
            Some("view") => ViewDescription::read(r).map(Relation::View),
            Some(_) | None => Err(r.error("expected (table or (view")),
        }
    }
}

#[cfg(test)]
mod tests;
