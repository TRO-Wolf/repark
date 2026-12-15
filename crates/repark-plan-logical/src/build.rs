use repark_function_api::{Mode, ResolvedSignature};
use repark_types::{DataType, Scalar, Schema};

use crate::expr::SortKey;
use crate::expr::{Call, Cast, CastKind, Expr, FieldAccess, OuterReference, Reference};
use crate::id::{Column, ColumnId, Ids};
use crate::plan::{
    Aggregate, AggregateDef, Definition, DependentJoin, DependentKind, Filter, Generate, Grouping,
    Join, JoinKind, Limit, Plan, Project, ProjectItem, SetKind, SetOperation, Shown, Sort, Values,
    Window, WindowDef,
};
use crate::statement::{OutputColumn, Query, Statement};
use crate::table::{CatalogRef, Scan, ScanColumn, ScanSource, Selector, TableRef};

impl Column {
    #[must_use]
    pub fn reference(&self) -> Expr {
        Expr::Column(Reference {
            id: self.id,
            data_type: self.data_type.clone(),
            nullable: self.nullable,
        })
    }

    #[must_use]
    pub fn keep(&self) -> ProjectItem {
        ProjectItem::Keep(Reference {
            id: self.id,
            data_type: self.data_type.clone(),
            nullable: self.nullable,
        })
    }

    #[must_use]
    pub fn define(self, value: Expr) -> ProjectItem {
        ProjectItem::Define(Box::new(Definition {
            column: self,
            value,
        }))
    }
}

impl Shown<'_> {
    #[must_use]
    pub fn reference(&self) -> Expr {
        Expr::Column(self.as_reference())
    }

    #[must_use]
    pub fn outer(&self, depth: u32) -> Expr {
        Expr::Outer(OuterReference {
            id: self.id,
            depth,
            data_type: self.data_type.clone(),
            nullable: self.nullable,
        })
    }

    #[must_use]
    pub fn keep(&self) -> ProjectItem {
        ProjectItem::Keep(self.as_reference())
    }

    fn as_reference(&self) -> Reference {
        Reference {
            id: self.id,
            data_type: self.data_type.clone(),
            nullable: self.nullable,
        }
    }
}

impl TableRef {
    #[must_use]
    pub fn new(catalog: CatalogRef, name: &[&str], schema: Schema) -> Self {
        TableRef {
            catalog,
            name: name.iter().map(|part| (*part).to_string()).collect(),
            schema,
            metadata: Schema::default(),
            snapshot: None,
            selector: Selector::Current,
        }
    }
}

impl Scan {
    pub fn of(ids: &mut Ids, table: TableRef, fields: &[u32], row_id: Option<DataType>) -> Scan {
        let mut columns = Vec::with_capacity(fields.len() + 1);
        for ordinal in fields {
            if let Some(field) = table.field(*ordinal) {
                columns.push(ScanColumn {
                    column: ids.column(field.name(), field.data_type().clone(), field.nullable()),
                    source: ScanSource::Field(*ordinal),
                });
            }
        }
        if let Some(data_type) = row_id {
            columns.push(ScanColumn {
                column: ids.column("_row_id", data_type, false),
                source: ScanSource::RowId,
            });
        }
        Scan { table, columns }
    }

    #[must_use]
    pub fn column(&self, index: usize) -> Option<&Column> {
        self.columns.get(index).map(|read| &read.column)
    }
}

impl Expr {
    #[must_use]
    pub fn literal(value: Scalar) -> Expr {
        Expr::Literal(value)
    }

    #[must_use]
    pub fn call(signature: ResolvedSignature, arguments: Vec<Expr>) -> Expr {
        Expr::Call(Call {
            signature,
            arguments,
        })
    }

    #[must_use]
    pub fn cast(self, data_type: DataType, nullable: bool, kind: CastKind, mode: Mode) -> Expr {
        Expr::Cast(Cast {
            input: Box::new(self),
            data_type,
            nullable,
            kind,
            mode,
        })
    }

    #[must_use]
    pub fn get_field(self, ordinal: u32) -> Option<Expr> {
        let input = self.data_type();
        let (data_type, field_nullable) = match &input {
            DataType::Struct(fields) => {
                let field = fields.get(usize::try_from(ordinal).ok()?)?;
                (field.data_type().clone(), field.nullable())
            }
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::String(_)
            | DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Array { .. }
            | DataType::Map { .. }
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => return None,
        };
        let nullable = self.nullable() || field_nullable;
        Some(Expr::Field(FieldAccess {
            input: Box::new(self),
            ordinal,
            data_type,
            nullable,
        }))
    }

    #[must_use]
    pub fn sort(self, ascending: bool, nulls_first: bool) -> SortKey {
        SortKey {
            value: self,
            ascending,
            nulls_first,
        }
    }
}

impl Plan {
    #[must_use]
    pub fn reference(&self, id: ColumnId) -> Option<Expr> {
        self.shows()
            .iter()
            .find(|shown| shown.id == id)
            .map(Shown::reference)
    }

    #[must_use]
    pub fn one_row() -> Plan {
        Plan::Values(Values {
            columns: Vec::new(),
            rows: vec![Vec::new()],
        })
    }

    #[must_use]
    pub fn values(columns: Vec<Column>, rows: Vec<Vec<Expr>>) -> Plan {
        Plan::Values(Values { columns, rows })
    }

    #[must_use]
    pub fn project(self, items: Vec<ProjectItem>) -> Plan {
        Plan::Project(Project {
            input: Box::new(self),
            items,
        })
    }

    #[must_use]
    pub fn filter(self, condition: Expr) -> Plan {
        Plan::Filter(Filter {
            input: Box::new(self),
            condition,
        })
    }

    #[must_use]
    pub fn join(self, right: Plan, kind: JoinKind, condition: Option<Expr>) -> Plan {
        Plan::Join(Join {
            left: Box::new(self),
            right: Box::new(right),
            kind,
            condition,
        })
    }

    #[must_use]
    pub fn dependent_join(
        self,
        inner: Plan,
        kind: DependentKind,
        condition: Option<Expr>,
        correlation: Vec<ColumnId>,
    ) -> Plan {
        Plan::DependentJoin(DependentJoin {
            outer: Box::new(self),
            inner: Box::new(inner),
            kind,
            condition,
            correlation,
        })
    }

    #[must_use]
    pub fn aggregate(
        self,
        keys: Vec<ProjectItem>,
        grouping: Grouping,
        aggregates: Vec<AggregateDef>,
    ) -> Plan {
        Plan::Aggregate(Aggregate {
            input: Box::new(self),
            keys,
            grouping,
            aggregates,
        })
    }

    #[must_use]
    pub fn window(self, functions: Vec<WindowDef>) -> Plan {
        Plan::Window(Window {
            input: Box::new(self),
            functions,
        })
    }

    #[must_use]
    pub fn generate(self, call: Call, outer: bool, columns: Vec<Column>) -> Plan {
        Plan::Generate(Generate {
            input: Box::new(self),
            call,
            outer,
            columns,
        })
    }

    #[must_use]
    pub fn sort(self, keys: Vec<SortKey>) -> Plan {
        Plan::Sort(Sort {
            input: Box::new(self),
            keys,
        })
    }

    #[must_use]
    pub fn limit(self, offset: u64, fetch: Option<u64>) -> Plan {
        Plan::Limit(Limit {
            input: Box::new(self),
            offset,
            fetch,
        })
    }

    #[must_use]
    pub fn set_operation(
        kind: SetKind,
        distinct: bool,
        inputs: Vec<Plan>,
        columns: Vec<Column>,
    ) -> Plan {
        Plan::SetOperation(SetOperation {
            kind,
            distinct,
            inputs,
            columns,
        })
    }
}

impl Statement {
    #[must_use]
    pub fn query(input: Plan, columns: &[(ColumnId, &str)]) -> Statement {
        Statement::Query(Query {
            input,
            columns: columns
                .iter()
                .map(|(id, name)| OutputColumn {
                    id: *id,
                    name: (*name).to_string(),
                })
                .collect(),
        })
    }
}
