use crate::clause::{
    Assignment, ColumnDef, Cte, MergeClause, NamedValue, PartitionValue, Property,
};
use crate::ddl::{
    AlterNamespaceAction, AlterTableAction, AlterViewAction, AnalyzeColumns, ConfigAction,
    CreateMode, DescribeTarget, DropObject, ExplainMode, FunctionBody, InsertMode, InsertTarget,
    ObjectKind, RefreshTarget, SaveMode, SchemaBinding, ShowWhat, UseKind, ViewBody, ViewColumn,
    ViewKind, WriteBuckets, WriteTarget,
};
use crate::expr::Expr;
use crate::name::Name;
use crate::origin::Origin;
use crate::relation::Relation;
use crate::text::{Reader, Text, Writer};
use crate::walk::{Visit, Walk};
use crate::written::WrittenType;
use repark_error::Error;

node_kinds! {
    pub enum StatementKind {
        Query { query: Box<Relation> },
        Insert {
            target: InsertTarget,
            columns: Vec<String>,
            by_name: bool,
            partition: Vec<PartitionValue>,
            if_not_exists: bool,
            mode: InsertMode,
            source: Box<Relation>,
        },
        MultiInsert { inserts: Vec<Statement> },
        Delete { target: Box<Relation>, condition: Option<Expr> },
        Update { target: Box<Relation>, assignments: Vec<Assignment>, condition: Option<Expr> },
        Merge {
            target: Box<Relation>,
            source: Box<Relation>,
            condition: Expr,
            clauses: Vec<MergeClause>,
            schema_evolution: bool,
        },
        CreateTable {
            name: Name,
            mode: CreateMode,
            external: bool,
            columns: Vec<ColumnDef>,
            partition_by: Vec<Expr>,
            cluster_by: Vec<Vec<String>>,
            provider: Option<String>,
            options: Vec<Property>,
            properties: Vec<Property>,
            location: Option<String>,
            comment: Option<String>,
            collation: Option<String>,
            like: Option<Name>,
            query: Option<Box<Relation>>,
        },
        CreateView {
            name: Name,
            kind: ViewKind,
            mode: CreateMode,
            columns: Vec<ViewColumn>,
            comment: Option<String>,
            properties: Vec<Property>,
            binding: Option<SchemaBinding>,
            collation: Option<String>,
            body: ViewBody,
        },
        CreateNamespace {
            name: Name,
            if_not_exists: bool,
            comment: Option<String>,
            location: Option<String>,
            properties: Vec<Property>,
        },
        CreateFunction { name: Name, temporary: bool, mode: CreateMode, body: FunctionBody },
        CreateVariable {
            names: Vec<Name>,
            data_type: Option<WrittenType>,
            default: Option<Expr>,
            replace: bool,
        },
        Drop { object: DropObject, name: Name, if_exists: bool },
        AlterTable { name: Name, action: AlterTableAction },
        AlterView { name: Name, action: AlterViewAction },
        AlterNamespace { name: Name, action: AlterNamespaceAction },
        Describe { target: DescribeTarget, extended: bool, json: bool },
        Show { what: ShowWhat },
        Use { kind: UseKind, name: Name },
        SetConfig { action: ConfigAction },
        Reset { key: Option<String> },
        SetVariable { targets: Vec<Name>, source: Box<Relation> },
        Cache { name: Name, lazy: bool, options: Vec<Property>, query: Option<Box<Relation>> },
        Uncache { name: Name, if_exists: bool },
        ClearCache {},
        IsCached { name: Name },
        ObjectExists { object: ObjectKind, name: Name },
        Refresh { target: RefreshTarget },
        Analyze {
            name: Name,
            partition: Vec<PartitionValue>,
            columns: AnalyzeColumns,
            no_scan: bool,
        },
        Truncate { name: Name, partition: Vec<PartitionValue> },
        Repair { name: Name, add: bool, drop: bool },
        Call { procedure: Name, args: Vec<Expr> },
        Explain { mode: ExplainMode, statement: Box<Statement> },
        ExecuteImmediate { query: Expr, into: Vec<Name>, args: Vec<Expr> },
        Write {
            target: WriteTarget,
            source: Box<Relation>,
            format: Option<String>,
            mode: SaveMode,
            options: Vec<Property>,
            partition_by: Vec<String>,
            buckets: Option<WriteBuckets>,
            sort_by: Vec<String>,
            cluster_by: Vec<String>,
        },
        Parameterized { statement: Box<Statement>, named: Vec<NamedValue>, positional: Vec<Expr> },
        With { ctes: Vec<Cte>, recursive: bool, statement: Box<Statement> },
    }
}

pub struct Statement {
    pub origin: Origin,
    pub kind: StatementKind,
}

repark_error::deep_struct!(Statement { origin, kind });

impl Statement {
    #[must_use]
    pub fn new(origin: Origin, kind: StatementKind) -> Self {
        Self { origin, kind }
    }

    #[must_use]
    pub fn to_text(&self) -> String {
        crate::text::print_value(self)
    }

    pub fn from_text(text: &str) -> Result<Self, Error> {
        crate::text::read_value(text)
    }
}

impl Text for Statement {
    const MAX_DEPTH: usize = crate::text::MAX_PLAN_DEPTH;

    fn write(&self, w: &mut Writer) {
        self.kind.write_node(w, &self.origin, None);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let (origin, plan_id, kind) = StatementKind::read_node(r)?;
        if plan_id.is_some() {
            return Err(r.error("a statement carries no plan id"));
        }
        Ok(Self { origin, kind })
    }
}

impl Walk for Statement {
    fn step<'a>(&'a self, f: &mut dyn FnMut(Visit<'a>), pending: &mut Vec<&'a dyn Walk>) {
        f(Visit::Statement(self));
        pending.push(&self.kind);
    }
}
