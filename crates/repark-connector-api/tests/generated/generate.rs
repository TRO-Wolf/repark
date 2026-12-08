use std::collections::{BTreeMap, BTreeSet};

use repark_connector_api::{
    Capabilities, Capability, PartitionField, Relation, RelationName, RowIdentifier, RowMode,
    SortField, TableDescription, Transform, Version, ViewDescription, ViewKind,
};
use repark_plan_logical::{CatalogRef, Selector};
use repark_types::{
    Collation, DataType, DayTimeField, Field, FieldId, GeographySrid, GeometrySrid, Schema,
    YearMonthField,
};

pub struct Generator {
    state: u64,
    next_id: i32,
    pub seen: BTreeSet<String>,
}

const LEAVES: u64 = 23;

impl Generator {
    pub fn new(seed: u64) -> Generator {
        Generator {
            state: seed.max(1),
            next_id: 1,
            seen: BTreeSet::new(),
        }
    }

    fn next(&mut self) -> u64 {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        self.state
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    fn note(&mut self, what: &str) {
        self.seen.insert(what.to_string());
    }

    fn leaf(&mut self) -> DataType {
        let pick = self.below(LEAVES);
        let data_type = match pick {
            0 => DataType::Null,
            1 => DataType::Boolean,
            2 => DataType::Byte,
            3 => DataType::Short,
            4 => DataType::Integer,
            5 => DataType::Long,
            6 => DataType::Float,
            7 => DataType::Double,
            8 => DataType::decimal(18, 4).unwrap(),
            9 => DataType::String(Collation::utf8_binary()),
            10 => DataType::char(5).unwrap(),
            11 => DataType::varchar(20).unwrap(),
            12 => DataType::Binary,
            13 => DataType::Date,
            14 => DataType::Timestamp,
            15 => DataType::TimestampNtz,
            16 => DataType::time(6).unwrap(),
            17 => DataType::CalendarInterval,
            18 => DataType::year_month(YearMonthField::Year, YearMonthField::Month).unwrap(),
            19 => DataType::day_time(DayTimeField::Hour, DayTimeField::Second).unwrap(),
            20 => DataType::Variant,
            21 => DataType::Geometry(GeometrySrid::any()),
            _ => DataType::Geography(GeographySrid::any()),
        };
        self.note(&format!("type leaf {pick}"));
        data_type
    }

    fn field(&mut self, name: String, depth: u32) -> Field {
        let data_type = self.data_type(depth);
        let mut field = Field::new(name, data_type, self.chance(60));
        if self.chance(85) {
            field = field.with_id(FieldId::new(self.next_id));
            self.next_id += 1;
        }
        if self.chance(15) {
            field = field.with_comment("a comment");
        }
        field
    }

    fn data_type(&mut self, depth: u32) -> DataType {
        if depth == 0 || self.chance(55) {
            return self.leaf();
        }
        match self.below(3) {
            0 => {
                self.note("type array");
                DataType::array(self.data_type(depth - 1), self.chance(50))
            }
            1 => {
                self.note("type map");
                DataType::map(self.leaf(), self.data_type(depth - 1), self.chance(50))
            }
            _ => {
                self.note("type struct");
                let count = 1 + self.below(3);
                let fields = (0..count)
                    .map(|at| self.field(format!("f{at}"), depth - 1))
                    .collect();
                DataType::Struct(fields)
            }
        }
    }

    fn mode(&mut self) -> RowMode {
        if self.chance(50) {
            RowMode::CopyOnWrite
        } else {
            RowMode::MergeOnRead
        }
    }

    fn capabilities(&mut self, rows: bool) -> Vec<Capability> {
        let plain = [
            Capability::Read,
            Capability::Append,
            Capability::OverwriteByFilter,
            Capability::OverwriteDynamic,
            Capability::Truncate,
            Capability::TimeTravel,
            Capability::Branches,
            Capability::Tags,
            Capability::SchemaEvolution,
            Capability::RowLineage,
        ];
        let mut declared: Vec<Capability> = plain.into_iter().filter(|_| self.chance(60)).collect();
        if rows {
            let (delete, update, merge) = (self.mode(), self.mode(), self.mode());
            declared.extend([
                Capability::Delete(delete),
                Capability::Update(update),
                Capability::Merge(merge),
            ]);
        }
        for capability in &declared {
            let text = format!("capability {capability:?}");
            self.note(&text);
        }
        declared
    }

    fn version(&mut self, capabilities: &[Capability]) -> Version {
        let snapshot = i64::try_from(self.below(1 << 40)).unwrap_or(0);
        let pick = self.below(6);
        let selector = match pick {
            1 if capabilities.contains(&Capability::TimeTravel) => Selector::Snapshot(snapshot),
            2 if capabilities.contains(&Capability::TimeTravel) => Selector::Timestamp(-snapshot),
            3 if capabilities.contains(&Capability::Branches) => {
                Selector::Branch("b\"1".to_string())
            }
            4 if capabilities.contains(&Capability::Tags) => Selector::Tag("tg".to_string()),
            5 if capabilities.contains(&Capability::TimeTravel) => {
                Selector::Version("v1".to_string())
            }
            _ => Selector::Current,
        };
        let name = format!("{selector:?}");
        self.note(&format!(
            "selector {}",
            name.split('(').next().unwrap_or("")
        ));
        let snapshot = if matches!(selector, Selector::Current) && self.chance(30) {
            None
        } else {
            Some(snapshot)
        };
        Version { selector, snapshot }
    }

    fn transform(&mut self) -> Transform {
        let transform = match self.below(8) {
            0 => Transform::Identity,
            1 => Transform::Bucket(1 + u32::try_from(self.below(64)).unwrap_or(1)),
            2 => Transform::Truncate(1 + u32::try_from(self.below(16)).unwrap_or(1)),
            3 => Transform::Year,
            4 => Transform::Month,
            5 => Transform::Day,
            6 => Transform::Hour,
            _ => Transform::Void,
        };
        let name = format!("{transform:?}");
        self.note(&format!(
            "transform {}",
            name.split('(').next().unwrap_or("")
        ));
        transform
    }

    fn metadata(&mut self, rows: bool) -> Vec<Field> {
        let mut fields = vec![
            Field::new("_file", DataType::string(), false).with_id(FieldId::new(2_147_483_646)),
            Field::new("_pos", DataType::Long, false).with_id(FieldId::new(2_147_483_645)),
        ];
        if !rows && self.chance(30) {
            return Vec::new();
        }
        if self.chance(50) {
            fields.push(
                Field::new("_row_id", DataType::Long, true).with_id(FieldId::new(2_147_483_540)),
            );
        }
        fields
    }

    pub fn table(&mut self, index: usize) -> TableDescription {
        self.next_id = 1;
        let width = 1 + self.below(6);
        let fields: Vec<Field> = (0..width)
            .map(|at| self.field(format!("c{at}"), 4))
            .collect();
        let rows = self.chance(50);
        let capabilities = self.capabilities(rows);
        let catalog = if self.chance(80) {
            CatalogRef::Named("ice".to_string())
        } else {
            CatalogRef::Session
        };
        let name = RelationName {
            catalog,
            identifier: repark_connector_api::Identifier::new(&["ns"], &format!("t{index}")),
        };
        let mut table = TableDescription::new(name, &format!("uuid-{index}"), Schema::new(fields));
        table.metadata = Schema::new(self.metadata(rows));
        if rows {
            table.row_id = Some(RowIdentifier {
                columns: vec![0, 1],
            });
        }
        if self.chance(60) {
            let transform = self.transform();
            table.partitioning = vec![PartitionField {
                source: vec![0],
                transform,
                name: "part".to_string(),
            }];
        }
        if self.chance(40) {
            let transform = self.transform();
            table.sort_order = vec![SortField {
                source: vec![0],
                transform,
                ascending: self.chance(50),
                nulls_first: self.chance(50),
            }];
        }
        if self.chance(50) {
            table.properties = BTreeMap::from([(
                "write.delete.mode".to_string(),
                "copy-on-write\t\n".to_string(),
            )]);
        }
        table.version = self.version(&capabilities);
        table.capabilities = Capabilities::new(capabilities).unwrap();
        table
    }

    pub fn view(&mut self, index: usize) -> ViewDescription {
        self.next_id = 1;
        let kind = match self.below(3) {
            0 => ViewKind::Permanent,
            1 => ViewKind::Temporary,
            _ => ViewKind::GlobalTemporary,
        };
        self.note(&format!("view {kind:?}"));
        let name = match kind {
            ViewKind::Permanent => {
                RelationName::named("spark_catalog", &["default"], &format!("v{index}"))
            }
            ViewKind::Temporary => RelationName::session(&[], &format!("v{index}")),
            ViewKind::GlobalTemporary => {
                RelationName::session(&["global_temp"], &format!("v{index}"))
            }
        };
        let columns = Schema::new(vec![self.field("a".to_string(), 3)]);
        let mut view = ViewDescription::new(
            name,
            kind,
            "SELECT 'a' AS a -- \"quoted\"",
            ("spark_catalog", &["default"]),
            columns,
        );
        view.settings =
            BTreeMap::from([("spark.sql.ansi.enabled".to_string(), "false".to_string())]);
        if kind != ViewKind::Permanent && self.chance(50) {
            view.temporaries = vec![vec!["t".to_string()]];
        }
        view
    }

    pub fn relation(&mut self, index: usize) -> Relation {
        if index % 5 == 4 {
            Relation::View(self.view(index))
        } else {
            Relation::Table(self.table(index))
        }
    }
}
