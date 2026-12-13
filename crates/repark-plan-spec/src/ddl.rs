use crate::clause::{ColumnDef, ColumnPosition, PartitionValue, Property, SortItem};
use crate::expr::Expr;
use crate::name::Name;
use crate::relation::Relation;
use crate::written::WrittenType;

value_enum! {
    pub enum CreateMode {
        Create,
        CreateIfNotExists,
        Replace,
        CreateOrReplace,
    }
}

value_enum! {
    pub enum ViewKind {
        Persistent,
        Temporary,
        GlobalTemporary,
    }
}

value_enum! {
    pub enum SchemaBinding {
        Binding,
        Compensation,
        TypeEvolution,
        Evolution,
    }
}

value_struct! {
    pub struct ViewColumn {
        name: String,
        comment: Option<String>,
    }
}

value_enum! {
    pub enum ViewBody {
        Query { query: Box<Relation> },
        Source { provider: String, options: Vec<Property>, columns: Vec<ColumnDef> },
    }
}

value_struct! {
    pub struct FunctionResource {
        kind: String,
        uri: String,
    }
}

value_enum! {
    pub enum FunctionReturns {
        Scalar { data_type: WrittenType },
        Table { columns: Vec<ColumnDef> },
    }
}

value_enum! {
    pub enum SqlBody {
        Expression { value: Expr },
        Query { query: Box<Relation> },
    }
}

value_enum! {
    pub enum DataAccess {
        ContainsSql,
        ReadsSqlData,
    }
}

value_enum! {
    pub enum FunctionBody {
        Class { class_name: String, resources: Vec<FunctionResource> },
        Sql {
            params: Vec<ColumnDef>,
            returns: Option<FunctionReturns>,
            body: SqlBody,
            deterministic: Option<bool>,
            comment: Option<String>,
            access: Option<DataAccess>,
        },
        Code {
            language: String,
            params: Vec<ColumnDef>,
            returns: Option<FunctionReturns>,
            text: String,
        },
    }
}

value_enum! {
    pub enum DropObject {
        Table { purge: bool },
        View,
        Namespace { cascade: bool },
        Function { temporary: bool },
        Variable,
    }
}

value_enum! {
    pub enum ObjectKind {
        Table,
        Namespace,
        Function,
    }
}

value_enum! {
    pub enum RefKind {
        Branch,
        Tag,
    }
}

value_enum! {
    pub enum WriteDistribution {
        Absent,
        Hash,
        Range,
    }
}

value_struct! {
    pub struct AddPartition {
        values: Vec<PartitionValue>,
        location: Option<String>,
    }
}

value_enum! {
    pub enum ColumnChange {
        Type { data_type: WrittenType },
        SetNotNull,
        DropNotNull,
        Comment { comment: String },
        Position { position: ColumnPosition },
        SetDefault { value: Expr },
        DropDefault,
        Redefine {
            data_type: WrittenType,
            comment: Option<String>,
            position: Option<ColumnPosition>,
        },
    }
}

value_struct! {
    pub struct AlterColumn {
        column: Vec<String>,
        change: ColumnChange,
    }
}

value_enum! {
    pub enum AlterTableAction {
        AddColumns { columns: Vec<ColumnDef> },
        ReplaceColumns { columns: Vec<ColumnDef> },
        DropColumns { columns: Vec<Vec<String>>, if_exists: bool },
        RenameColumn { column: Vec<String>, to: String },
        AlterColumns { changes: Vec<AlterColumn> },
        SetProperties { properties: Vec<Property> },
        UnsetProperties { keys: Vec<String>, if_exists: bool },
        SetLocation { partition: Vec<PartitionValue>, location: String },
        RenameTo { name: Name },
        AddPartitions { if_not_exists: bool, partitions: Vec<AddPartition> },
        DropPartitions { if_exists: bool, partitions: Vec<Vec<PartitionValue>>, purge: bool },
        RenamePartition { from: Vec<PartitionValue>, to: Vec<PartitionValue> },
        RecoverPartitions,
        SetSerde { partition: Vec<PartitionValue>, serde: Option<String>, properties: Vec<Property> },
        ClusterBy { columns: Option<Vec<Vec<String>>> },
        Collation { collation: String },
        DropConstraint { name: String, if_exists: bool, cascade: bool },
        Comment { comment: Option<String> },
        AddPartitionField { transform: Expr, name: Option<String> },
        DropPartitionField { transform: Expr },
        ReplacePartitionField { from: Expr, to: Expr, name: Option<String> },
        WriteOrder { distribution: Option<WriteDistribution>, ordering: Vec<SortItem> },
        SetIdentifierFields { fields: Vec<String> },
        DropIdentifierFields { fields: Vec<String> },
        CreateRef {
            kind: RefKind,
            name: String,
            mode: CreateMode,
            snapshot_id: Option<i64>,
            snapshots_to_keep: Option<i64>,
            snapshot_age_ms: Option<i64>,
            ref_age_ms: Option<i64>,
        },
        DropRef { kind: RefKind, name: String, if_exists: bool },
    }
}

value_enum! {
    pub enum AlterViewAction {
        As { query: Box<Relation> },
        SetProperties { properties: Vec<Property> },
        UnsetProperties { keys: Vec<String>, if_exists: bool },
        SchemaBinding { binding: SchemaBinding },
        RenameTo { name: Name },
    }
}

value_enum! {
    pub enum AlterNamespaceAction {
        SetProperties { properties: Vec<Property> },
        UnsetProperties { keys: Vec<String>, if_exists: bool },
        SetLocation { location: String },
        Comment { comment: Option<String> },
    }
}

value_enum! {
    pub enum DescribeTarget {
        Table { name: Name, partition: Vec<PartitionValue>, column: Option<Vec<String>> },
        Namespace { name: Name },
        Function { name: Name },
        Query { query: Box<Relation> },
    }
}

value_enum! {
    pub enum FunctionScope {
        All,
        User,
        System,
    }
}

value_enum! {
    pub enum ShowWhat {
        Tables {
            namespace: Option<Name>,
            pattern: Option<String>,
            extended: bool,
            partition: Vec<PartitionValue>,
        },
        Views { namespace: Option<Name>, pattern: Option<String> },
        Namespaces { namespace: Option<Name>, pattern: Option<String> },
        Functions { namespace: Option<Name>, pattern: Option<String>, scope: FunctionScope },
        Columns { table: Name, namespace: Option<Name> },
        TableProperties { table: Name, key: Option<String> },
        CreateTable { table: Name, as_serde: bool },
        Partitions { table: Name, partition: Vec<PartitionValue> },
        Catalogs { pattern: Option<String> },
        CurrentNamespace,
        CurrentCatalog,
    }
}

value_enum! {
    pub enum UseKind {
        Any,
        Namespace,
        Catalog,
    }
}

value_enum! {
    pub enum ConfigAction {
        List { verbose: bool },
        Get { key: String },
        Assign { key: String, value: String },
    }
}

value_enum! {
    pub enum RefreshTarget {
        Table { name: Name },
        Function { name: Name },
        Path { path: String },
    }
}

value_enum! {
    pub enum AnalyzeColumns {
        Absent,
        All,
        Named { columns: Vec<Vec<String>> },
    }
}

value_enum! {
    pub enum ExplainMode {
        Simple,
        Extended,
        Codegen,
        Cost,
        Formatted,
    }
}

value_enum! {
    pub enum SaveMode {
        Unspecified,
        Append,
        Overwrite,
        ErrorIfExists,
        Ignore,
    }
}

value_enum! {
    pub enum WriteTarget {
        Table { name: Name },
        Path { path: String },
        Unnamed,
    }
}

value_struct! {
    pub struct WriteBuckets {
        columns: Vec<String>,
        count: i32,
    }
}

value_enum! {
    pub enum InsertMode {
        Into,
        Overwrite,
        ReplaceWhere { condition: Expr },
    }
}

value_enum! {
    pub enum InsertTarget {
        Table { table: Box<Relation> },
        Directory { local: bool, path: Option<String>, format: Option<String>, options: Vec<Property> },
    }
}
