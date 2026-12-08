use crate::Case;
use crate::support::{
    alias, aliased, call, col, int, join, name, op, property, select, sort_item, spark, table, text,
};
use repark_plan_spec::{
    AlterColumn, AlterTableAction, BinaryOp, ColumnChange, ColumnDef, ConfigAction, CreateMode,
    DescribeTarget, DropObject, ExplainMode, Expr, ExprKind, ExtensionType, JoinKind, RefKind,
    Relation, ShowWhat, Statement, StatementKind, UseKind, ViewBody, ViewKind, WriteDistribution,
    WrittenType,
};
use repark_types::DataType;

#[expect(clippy::too_many_lines, reason = "one entry per corpus statement")]
pub fn cases() -> Vec<Case> {
    vec![
        (
            "create-table-partitioned",
            "CREATE TABLE mem.ns.opts (id BIGINT, p INT, v STRING) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version' = '2')",
            |s| {
                let columns = vec![
                    ColumnDef::new(s.at("id BIGINT"), "id", spark(DataType::Long)),
                    ColumnDef::new(s.at("p INT"), "p", spark(DataType::Integer)),
                    ColumnDef::new(s.at("v STRING"), "v", spark(DataType::string())),
                ];
                let mut create = Statement::create_table(
                    s.all(),
                    name(&["mem", "ns", "opts"]),
                    CreateMode::Create,
                    columns,
                );
                if let StatementKind::CreateTable {
                    provider,
                    partition_by,
                    properties,
                    ..
                } = &mut create.kind
                {
                    *provider = Some("iceberg".to_string());
                    *partition_by = vec![col(s.after("PARTITIONED BY (", "p"), &["p"])];
                    *properties = vec![property("format-version", text(s.at("'2'"), "2"))];
                }
                create
            },
        ),
        (
            "create-table-extension-type",
            "CREATE TABLE ice.ns.t2239 (id INT, v timestamptz_ns, k INT, c timestamptz_ns) USING iceberg TBLPROPERTIES ('format-version' = '3', 'write.wap.enabled' = 'true')",
            |s| {
                let nanos = || WrittenType::Extension(ExtensionType::TimestampTzNs);
                let columns = vec![
                    ColumnDef::new(s.at("id INT"), "id", spark(DataType::Integer)),
                    ColumnDef::new(s.at("v timestamptz_ns"), "v", nanos()),
                    ColumnDef::new(s.at("k INT"), "k", spark(DataType::Integer)),
                    ColumnDef::new(s.at("c timestamptz_ns"), "c", nanos()),
                ];
                let mut create = Statement::create_table(
                    s.all(),
                    name(&["ice", "ns", "t2239"]),
                    CreateMode::Create,
                    columns,
                );
                if let StatementKind::CreateTable {
                    provider,
                    properties,
                    ..
                } = &mut create.kind
                {
                    *provider = Some("iceberg".to_string());
                    *properties = vec![
                        property("format-version", text(s.at("'3'"), "3")),
                        property("write.wap.enabled", text(s.at("'true'"), "true")),
                    ];
                }
                create
            },
        ),
        (
            "ctas-bucket",
            "CREATE TABLE sc.u7.t USING iceberg PARTITIONED BY (bucket(4, ID)) AS SELECT * FROM v",
            |s| {
                let query = select(
                    s.at("SELECT * FROM v"),
                    table(s.after("FROM ", "v"), &["v"]),
                    vec![Expr::star(s.at("*"), &[])],
                );
                let mut create = Statement::create_table(
                    s.all(),
                    name(&["sc", "u7", "t"]),
                    CreateMode::Create,
                    Vec::new(),
                );
                if let StatementKind::CreateTable {
                    provider,
                    partition_by,
                    query: slot,
                    ..
                } = &mut create.kind
                {
                    *provider = Some("iceberg".to_string());
                    *partition_by = vec![call(
                        s.at("bucket(4, ID)"),
                        "bucket",
                        vec![int(s.at("4"), 4), col(s.at("ID"), &["ID"])],
                    )];
                    *slot = Some(Box::new(query));
                }
                create
            },
        ),
        (
            "temp-view-join",
            "CREATE OR REPLACE TEMP VIEW svj AS SELECT a.id, a.v, b.v AS w FROM tv a JOIN tv b ON a.id = b.id",
            |s| {
                let left = aliased(s.at("tv a"), table(s.nth("tv", 0), &["tv"]), "a");
                let right = aliased(s.at("tv b"), table(s.nth("tv", 1), &["tv"]), "b");
                let on = op(
                    s.at("a.id = b.id"),
                    BinaryOp::Eq,
                    col(s.nth("a.id", 1), &["a", "id"]),
                    col(s.at("b.id"), &["b", "id"]),
                );
                let joined = join(
                    s.at("tv a JOIN tv b ON a.id = b.id"),
                    left,
                    right,
                    JoinKind::Inner,
                    on,
                );
                let items = vec![
                    col(s.nth("a.id", 0), &["a", "id"]),
                    col(s.at("a.v"), &["a", "v"]),
                    alias(s.at("b.v AS w"), col(s.at("b.v"), &["b", "v"]), "w"),
                ];
                let query = select(
                    s.at("SELECT a.id, a.v, b.v AS w FROM tv a JOIN tv b ON a.id = b.id"),
                    joined,
                    items,
                );
                Statement::new(
                    s.all(),
                    StatementKind::CreateView {
                        name: name(&["svj"]),
                        kind: ViewKind::Temporary,
                        mode: CreateMode::CreateOrReplace,
                        columns: Vec::new(),
                        comment: None,
                        properties: Vec::new(),
                        binding: None,
                        collation: None,
                        body: ViewBody::Query {
                            query: Box::new(query),
                        },
                    },
                )
            },
        ),
        (
            "create-namespace",
            "CREATE NAMESPACE IF NOT EXISTS lenient.ns",
            |s| {
                Statement::new(
                    s.all(),
                    StatementKind::CreateNamespace {
                        name: name(&["lenient", "ns"]),
                        if_not_exists: true,
                        comment: None,
                        location: None,
                        properties: Vec::new(),
                    },
                )
            },
        ),
        (
            "drop-table",
            "DROP TABLE IF EXISTS mem.ns.guard_residue",
            |s| {
                Statement::drop_object(
                    s.all(),
                    DropObject::Table { purge: false },
                    name(&["mem", "ns", "guard_residue"]),
                    true,
                )
            },
        ),
        (
            "add-nested-column",
            "ALTER TABLE twf.ns.tw9 ADD COLUMN s.y INT",
            |s| {
                let mut column = ColumnDef::new(s.at("s.y INT"), "s", spark(DataType::Integer));
                column.name = vec!["s".to_string(), "y".to_string()];
                Statement::alter_table(
                    s.all(),
                    name(&["twf", "ns", "tw9"]),
                    AlterTableAction::AddColumns {
                        columns: vec![column],
                    },
                )
            },
        ),
        (
            "rename-column",
            "ALTER TABLE hd.ns.t RENAME COLUMN v TO v2",
            |s| {
                Statement::alter_table(
                    s.all(),
                    name(&["hd", "ns", "t"]),
                    AlterTableAction::RenameColumn {
                        column: vec!["v".to_string()],
                        to: "v2".to_string(),
                    },
                )
            },
        ),
        (
            "alter-column-type",
            "ALTER TABLE t ALTER COLUMN id TYPE BIGINT",
            |s| {
                let change = AlterColumn {
                    column: vec!["id".to_string()],
                    change: ColumnChange::Type {
                        data_type: spark(DataType::Long),
                    },
                };
                Statement::alter_table(
                    s.all(),
                    name(&["t"]),
                    AlterTableAction::AlterColumns {
                        changes: vec![change],
                    },
                )
            },
        ),
        (
            "drop-column-if-exists",
            "ALTER TABLE mem.ns.t DROP COLUMN IF EXISTS v",
            |s| {
                Statement::alter_table(
                    s.all(),
                    name(&["mem", "ns", "t"]),
                    AlterTableAction::DropColumns {
                        columns: vec![vec!["v".to_string()]],
                        if_exists: true,
                    },
                )
            },
        ),
        (
            "replace-partition-field",
            "ALTER TABLE sc.ns.p2 REPLACE PARTITION FIELD CAT WITH bucket(2, id)",
            |s| {
                let to = call(
                    s.at("bucket(2, id)"),
                    "bucket",
                    vec![int(s.after("bucket(", "2"), 2), col(s.at("id"), &["id"])],
                );
                Statement::alter_table(
                    s.all(),
                    name(&["sc", "ns", "p2"]),
                    AlterTableAction::ReplacePartitionField {
                        from: col(s.at("CAT"), &["CAT"]),
                        to,
                        name: None,
                    },
                )
            },
        ),
        (
            "create-branch-retention",
            "ALTER TABLE mem.ns.events CREATE BRANCH audit RETAIN 5 DAYS WITH SNAPSHOT RETENTION 3 SNAPSHOTS 7 DAYS",
            |s| {
                Statement::alter_table(
                    s.all(),
                    name(&["mem", "ns", "events"]),
                    AlterTableAction::CreateRef {
                        kind: RefKind::Branch,
                        name: "audit".to_string(),
                        mode: CreateMode::Create,
                        snapshot_id: None,
                        snapshots_to_keep: Some(3),
                        snapshot_age_ms: Some(604_800_000),
                        ref_age_ms: Some(432_000_000),
                    },
                )
            },
        ),
        (
            "write-ordered-by",
            "ALTER TABLE rbound.w.t WRITE ORDERED BY k",
            |s| {
                Statement::alter_table(
                    s.all(),
                    name(&["rbound", "w", "t"]),
                    AlterTableAction::WriteOrder {
                        distribution: Some(WriteDistribution::Range),
                        ordering: vec![sort_item(s.at("k"), col(s.at("k"), &["k"]))],
                    },
                )
            },
        ),
        (
            "call-named-argument",
            "CALL mw7r.system.migrate(table => 'ns.armed')",
            |s| {
                let argument = Expr::new(
                    s.at("table => 'ns.armed'"),
                    ExprKind::NamedArgument {
                        name: "table".to_string(),
                        value: Box::new(text(s.at("'ns.armed'"), "ns.armed")),
                    },
                );
                Statement::new(
                    s.all(),
                    StatementKind::Call {
                        procedure: name(&["mw7r", "system", "migrate"]),
                        args: vec![argument],
                    },
                )
            },
        ),
        ("set-config", "SET spark.wap.branch = wb", |s| {
            Statement::new(
                s.all(),
                StatementKind::SetConfig {
                    action: ConfigAction::Assign {
                        key: "spark.wap.branch".to_string(),
                        value: "wb".to_string(),
                    },
                },
            )
        }),
        (
            "explain-count",
            "EXPLAIN SELECT count(*) FROM scan_perf.w.t",
            |s| {
                let query = select(
                    s.at("SELECT count(*) FROM scan_perf.w.t"),
                    table(s.at("scan_perf.w.t"), &["scan_perf", "w", "t"]),
                    vec![call(s.at("count(*)"), "count", vec![int(s.at("*"), 1)])],
                );
                let inner = Statement::query(s.at("SELECT count(*) FROM scan_perf.w.t"), query);
                Statement::new(
                    s.all(),
                    StatementKind::Explain {
                        mode: ExplainMode::Simple,
                        statement: Box::new(inner),
                    },
                )
            },
        ),
        (
            "describe-column",
            "DESCRIBE EXTENDED mem.dsns1.describe_errors id",
            |s| {
                let target = DescribeTarget::Table {
                    name: name(&["mem", "dsns1", "describe_errors"]),
                    partition: Vec::new(),
                    column: Some(vec!["id".to_string()]),
                };
                Statement::new(
                    s.all(),
                    StatementKind::Describe {
                        target,
                        extended: true,
                        json: false,
                    },
                )
            },
        ),
        (
            "show-table-property",
            "SHOW TBLPROPERTIES sc.ns.t ('format-version')",
            |s| {
                Statement::new(
                    s.all(),
                    StatementKind::Show {
                        what: ShowWhat::TableProperties {
                            table: name(&["sc", "ns", "t"]),
                            key: Some("format-version".to_string()),
                        },
                    },
                )
            },
        ),
        ("use-database", "USE DATABASE ns", |s| {
            Statement::new(
                s.all(),
                StatementKind::Use {
                    kind: UseKind::Namespace,
                    name: name(&["ns"]),
                },
            )
        }),
        (
            "create-view-collision",
            "CREATE VIEW ice.ns.v_col AS SELECT 9 AS all",
            |s| {
                let query = select(
                    s.at("SELECT 9 AS all"),
                    Relation::one_row(s.at("SELECT 9 AS all")),
                    vec![alias(s.at("9 AS all"), int(s.at("9"), 9), "all")],
                );
                Statement::new(
                    s.all(),
                    StatementKind::CreateView {
                        name: name(&["ice", "ns", "v_col"]),
                        kind: ViewKind::Persistent,
                        mode: CreateMode::Create,
                        columns: Vec::new(),
                        comment: None,
                        properties: Vec::new(),
                        binding: None,
                        collation: None,
                        body: ViewBody::Query {
                            query: Box::new(query),
                        },
                    },
                )
            },
        ),
    ]
}
