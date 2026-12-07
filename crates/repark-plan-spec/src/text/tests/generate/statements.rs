use super::{Gen, MAX_DEPTH};
use crate::clause::{
    Assignment, ColumnDef, ColumnPosition, Cte, MergeAction, MergeClause, MergeWhen, NamedValue,
};
use crate::ddl::{
    AddPartition, AlterColumn, AlterNamespaceAction, AlterTableAction, AlterViewAction,
    AnalyzeColumns, ColumnChange, ConfigAction, CreateMode, DataAccess, DescribeTarget, DropObject,
    ExplainMode, FunctionBody, FunctionResource, FunctionReturns, FunctionScope, InsertMode,
    InsertTarget, ObjectKind, RefKind, RefreshTarget, SaveMode, SchemaBinding, ShowWhat, SqlBody,
    UseKind, ViewBody, ViewColumn, ViewKind, WriteBuckets, WriteDistribution, WriteTarget,
};
use crate::statement::{Statement, StatementKind};

impl Gen {
    pub(super) fn column_def(&mut self, depth: usize) -> ColumnDef {
        let position = match self.turn("position9", 3) {
            0 => None,
            1 => Some(self.note("ColumnPosition", ColumnPosition::First)),
            _ => Some({
                let value = ColumnPosition::After {
                    column: self.word(),
                };
                self.note("ColumnPosition", value)
            }),
        };
        ColumnDef {
            origin: self.origin(),
            name: self.parts(),
            data_type: self.written(depth),
            nullable: self.flip(),
            comment: self.opt_word(),
            default: (depth < MAX_DEPTH && self.flip()).then(|| self.expr(depth + 1, None)),
            generated: (depth < MAX_DEPTH && self.flip()).then(|| self.expr(depth + 1, None)),
            position,
        }
    }

    pub(super) fn column_defs(&mut self, depth: usize) -> Vec<ColumnDef> {
        (0..self.below(3))
            .map(|_| self.column_def(depth + 1))
            .collect()
    }

    pub(super) fn create_mode(&mut self) -> CreateMode {
        self.pick(
            "CreateMode",
            &[
                CreateMode::Create,
                CreateMode::CreateIfNotExists,
                CreateMode::Replace,
                CreateMode::CreateOrReplace,
            ],
        )
    }

    pub(super) fn assignments(&mut self, depth: usize) -> Vec<Assignment> {
        (0..=self.below(2))
            .map(|_| Assignment {
                origin: self.origin(),
                target: self.expr(depth + 1, None),
                value: self.expr(depth + 1, None),
            })
            .collect()
    }

    pub(super) fn merge_clause(&mut self, depth: usize) -> MergeClause {
        let when = self.pick(
            "MergeWhen",
            &[
                MergeWhen::Matched,
                MergeWhen::NotMatched,
                MergeWhen::NotMatchedBySource,
            ],
        );
        let action = match self.turn("action10", 5) {
            0 => MergeAction::Delete,
            1 => MergeAction::Update {
                assignments: self.assignments(depth),
            },
            2 => MergeAction::UpdateAll,
            3 => MergeAction::Insert {
                assignments: self.assignments(depth),
            },
            _ => MergeAction::InsertAll,
        };
        MergeClause {
            origin: self.origin(),
            when,
            condition: self.flip().then(|| self.expr(depth + 1, None)),
            action: self.note("MergeAction", action),
        }
    }

    pub(super) fn function_returns(&mut self, depth: usize) -> Option<FunctionReturns> {
        match self.below(3) {
            0 => None,
            1 => Some({
                let value = FunctionReturns::Scalar {
                    data_type: self.written(depth),
                };
                self.note("FunctionReturns", value)
            }),
            _ => Some({
                let value = FunctionReturns::Table {
                    columns: self.column_defs(depth),
                };
                self.note("FunctionReturns", value)
            }),
        }
    }

    pub(super) fn function_body(&mut self, depth: usize) -> FunctionBody {
        let body = match self.turn("body11", 3) {
            0 => FunctionBody::Class {
                class_name: self.word(),
                resources: vec![FunctionResource {
                    kind: self.word(),
                    uri: self.word(),
                }],
            },
            1 => {
                let body = if self.flip() {
                    SqlBody::Expression {
                        value: self.expr(depth + 1, None),
                    }
                } else {
                    SqlBody::Query {
                        query: self.brel(depth),
                    }
                };
                let access = match self.turn("access12", 3) {
                    0 => None,
                    1 => Some(self.note("DataAccess", DataAccess::ContainsSql)),
                    _ => Some(self.note("DataAccess", DataAccess::ReadsSqlData)),
                };
                FunctionBody::Sql {
                    params: self.column_defs(depth),
                    returns: self.function_returns(depth),
                    body: self.note("SqlBody", body),
                    deterministic: self.flip().then(|| self.flip()),
                    comment: self.opt_word(),
                    access,
                }
            }
            _ => FunctionBody::Code {
                language: self.word(),
                params: self.column_defs(depth),
                returns: self.function_returns(depth),
                text: self.word(),
            },
        };
        self.note("FunctionBody", body)
    }

    pub(super) fn view_body(&mut self, depth: usize) -> ViewBody {
        let body = if self.flip() {
            ViewBody::Query {
                query: self.brel(depth),
            }
        } else {
            ViewBody::Source {
                provider: self.word(),
                options: self.properties(depth),
                columns: self.column_defs(depth),
            }
        };
        self.note("ViewBody", body)
    }

    pub(super) fn alter_column(&mut self, depth: usize) -> AlterColumn {
        let change = match self.turn("change13", 8) {
            0 => ColumnChange::Type {
                data_type: self.written(depth),
            },
            1 => ColumnChange::SetNotNull,
            2 => ColumnChange::DropNotNull,
            3 => ColumnChange::Comment {
                comment: self.word(),
            },
            4 => ColumnChange::Position {
                position: {
                    let value = ColumnPosition::After {
                        column: self.word(),
                    };
                    self.note("ColumnPosition", value)
                },
            },
            5 => ColumnChange::SetDefault {
                value: self.expr(depth + 1, None),
            },
            6 => ColumnChange::Redefine {
                data_type: self.written(depth),
                comment: self.opt_word(),
                position: Some(self.note("ColumnPosition", ColumnPosition::First)),
            },
            _ => ColumnChange::DropDefault,
        };
        AlterColumn {
            column: self.parts(),
            change: self.note("ColumnChange", change),
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per kind, so every kind is generated"
    )]
    pub(super) fn alter_table_action(&mut self, depth: usize) -> AlterTableAction {
        let action = match self.turn("AlterTableAction", 26) {
            0 => AlterTableAction::AddColumns {
                columns: self.column_defs(depth),
            },
            1 => AlterTableAction::ReplaceColumns {
                columns: self.column_defs(depth),
            },
            2 => AlterTableAction::DropColumns {
                columns: vec![self.parts()],
                if_exists: self.flip(),
            },
            3 => AlterTableAction::RenameColumn {
                column: self.parts(),
                to: self.word(),
            },
            4 => AlterTableAction::AlterColumns {
                changes: vec![self.alter_column(depth)],
            },
            5 => AlterTableAction::SetProperties {
                properties: self.properties(depth),
            },
            6 => AlterTableAction::UnsetProperties {
                keys: self.words(),
                if_exists: self.flip(),
            },
            7 => AlterTableAction::SetLocation {
                partition: self.partition(depth),
                location: self.word(),
            },
            8 => AlterTableAction::RenameTo {
                name: self.name(depth),
            },
            9 => AlterTableAction::AddPartitions {
                if_not_exists: self.flip(),
                partitions: vec![AddPartition {
                    values: self.partition(depth),
                    location: self.opt_word(),
                }],
            },
            10 => AlterTableAction::DropPartitions {
                if_exists: self.flip(),
                partitions: vec![self.partition(depth)],
                purge: self.flip(),
            },
            11 => AlterTableAction::RenamePartition {
                from: self.partition(depth),
                to: self.partition(depth),
            },
            12 => AlterTableAction::RecoverPartitions,
            13 => AlterTableAction::SetSerde {
                partition: self.partition(depth),
                serde: self.opt_word(),
                properties: self.properties(depth),
            },
            14 => AlterTableAction::ClusterBy {
                columns: self.flip().then(|| vec![self.parts()]),
            },
            15 => AlterTableAction::Collation {
                collation: self.word(),
            },
            16 => AlterTableAction::DropConstraint {
                name: self.word(),
                if_exists: self.flip(),
                cascade: self.flip(),
            },
            17 => AlterTableAction::Comment {
                comment: self.opt_word(),
            },
            18 => AlterTableAction::AddPartitionField {
                transform: self.expr(depth + 1, None),
                name: self.opt_word(),
            },
            19 => AlterTableAction::DropPartitionField {
                transform: self.expr(depth + 1, None),
            },
            20 => AlterTableAction::ReplacePartitionField {
                from: self.expr(depth + 1, None),
                to: self.expr(depth + 1, None),
                name: self.opt_word(),
            },
            21 => {
                let distribution = match self.turn("WriteDistribution", 4) {
                    0 => None,
                    1 => Some(self.note("WriteDistribution", WriteDistribution::Absent)),
                    2 => Some(self.note("WriteDistribution", WriteDistribution::Hash)),
                    _ => Some(self.note("WriteDistribution", WriteDistribution::Range)),
                };
                AlterTableAction::WriteOrder {
                    distribution,
                    ordering: self.sort_items(depth),
                }
            }
            22 => AlterTableAction::SetIdentifierFields {
                fields: self.words(),
            },
            23 => AlterTableAction::DropIdentifierFields {
                fields: self.words(),
            },
            24 => AlterTableAction::CreateRef {
                kind: self.pick("RefKind", &[RefKind::Branch, RefKind::Tag]),
                name: self.word(),
                mode: self.create_mode(),
                snapshot_id: self.flip().then(|| self.int()),
                snapshots_to_keep: self.flip().then(|| self.int()),
                snapshot_age_ms: self.flip().then(|| self.int()),
                ref_age_ms: self.flip().then(|| self.int()),
            },
            _ => AlterTableAction::DropRef {
                kind: self.pick("RefKind", &[RefKind::Branch, RefKind::Tag]),
                name: self.word(),
                if_exists: self.flip(),
            },
        };
        self.note("AlterTableAction", action)
    }

    pub(super) fn show_what(&mut self, depth: usize) -> ShowWhat {
        let namespace = self.flip().then(|| self.name(depth));
        let what = match self.turn("ShowWhat", 11) {
            0 => ShowWhat::Tables {
                namespace,
                pattern: self.opt_word(),
                extended: self.flip(),
                partition: self.partition(depth),
            },
            1 => ShowWhat::Views {
                namespace,
                pattern: self.opt_word(),
            },
            2 => ShowWhat::Namespaces {
                namespace,
                pattern: self.opt_word(),
            },
            3 => ShowWhat::Functions {
                namespace,
                pattern: self.opt_word(),
                scope: self.pick(
                    "FunctionScope",
                    &[
                        FunctionScope::All,
                        FunctionScope::User,
                        FunctionScope::System,
                    ],
                ),
            },
            4 => ShowWhat::Columns {
                table: self.name(depth),
                namespace,
            },
            5 => ShowWhat::TableProperties {
                table: self.name(depth),
                key: self.opt_word(),
            },
            6 => ShowWhat::CreateTable {
                table: self.name(depth),
                as_serde: self.flip(),
            },
            7 => ShowWhat::Partitions {
                table: self.name(depth),
                partition: self.partition(depth),
            },
            8 => ShowWhat::Catalogs {
                pattern: self.opt_word(),
            },
            9 => ShowWhat::CurrentNamespace,
            _ => ShowWhat::CurrentCatalog,
        };
        self.note("ShowWhat", what)
    }

    pub(crate) fn statement(&mut self, depth: usize, forced: Option<usize>) -> Statement {
        let choice = forced.unwrap_or_else(|| {
            if depth >= MAX_DEPTH {
                24
            } else {
                self.below(37)
            }
        });
        let kind = self.statement_kind(depth, choice);
        self.mark("StatementKind", kind.tag());
        Statement::new(self.origin(), kind)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per kind, so every kind is generated"
    )]
    pub(super) fn statement_kind(&mut self, depth: usize, choice: usize) -> StatementKind {
        match choice {
            0 => StatementKind::Query {
                query: self.brel(depth),
            },
            1 => {
                let target = if self.flip() {
                    InsertTarget::Table {
                        table: self.brel(depth),
                    }
                } else {
                    InsertTarget::Directory {
                        local: self.flip(),
                        path: self.opt_word(),
                        format: self.opt_word(),
                        options: self.properties(depth),
                    }
                };
                let mode = match self.turn("mode14", 3) {
                    0 => InsertMode::Into,
                    1 => InsertMode::Overwrite,
                    _ => InsertMode::ReplaceWhere {
                        condition: self.expr(depth + 1, None),
                    },
                };
                StatementKind::Insert {
                    target: self.note("InsertTarget", target),
                    columns: self.words(),
                    by_name: self.flip(),
                    partition: self.partition(depth),
                    if_not_exists: self.flip(),
                    mode: self.note("InsertMode", mode),
                    source: self.brel(depth),
                }
            }
            2 => StatementKind::MultiInsert {
                inserts: (0..self.below(3))
                    .map(|_| self.statement(depth + 1, Some(1)))
                    .collect(),
            },
            3 => StatementKind::Delete {
                target: self.brel(depth),
                condition: self.flip().then(|| self.expr(depth + 1, None)),
            },
            4 => StatementKind::Update {
                target: self.brel(depth),
                assignments: self.assignments(depth),
                condition: self.flip().then(|| self.expr(depth + 1, None)),
            },
            5 => StatementKind::Merge {
                target: self.brel(depth),
                source: self.brel(depth),
                condition: self.expr(depth + 1, None),
                clauses: (0..=self.below(3))
                    .map(|_| self.merge_clause(depth))
                    .collect(),
                schema_evolution: self.flip(),
            },
            6 => StatementKind::CreateTable {
                name: self.name(depth),
                mode: self.create_mode(),
                external: self.flip(),
                columns: self.column_defs(depth),
                partition_by: self.exprs(depth),
                cluster_by: vec![self.parts()],
                provider: self.opt_word(),
                options: self.properties(depth),
                properties: self.properties(depth),
                location: self.opt_word(),
                comment: self.opt_word(),
                collation: self.opt_word(),
                like: self.flip().then(|| self.name(depth)),
                query: self.flip().then(|| self.brel(depth)),
            },
            7 => StatementKind::CreateView {
                name: self.name(depth),
                kind: self.pick(
                    "ViewKind",
                    &[
                        ViewKind::Persistent,
                        ViewKind::Temporary,
                        ViewKind::GlobalTemporary,
                    ],
                ),
                mode: self.create_mode(),
                columns: vec![ViewColumn {
                    name: self.word(),
                    comment: self.opt_word(),
                }],
                comment: self.opt_word(),
                properties: self.properties(depth),
                binding: self.flip().then(|| {
                    self.pick(
                        "SchemaBinding",
                        &[
                            SchemaBinding::Binding,
                            SchemaBinding::Compensation,
                            SchemaBinding::TypeEvolution,
                            SchemaBinding::Evolution,
                        ],
                    )
                }),
                collation: self.opt_word(),
                body: self.view_body(depth),
            },
            8 => StatementKind::CreateNamespace {
                name: self.name(depth),
                if_not_exists: self.flip(),
                comment: self.opt_word(),
                location: self.opt_word(),
                properties: self.properties(depth),
            },
            9 => StatementKind::CreateFunction {
                name: self.name(depth),
                temporary: self.flip(),
                mode: self.create_mode(),
                body: self.function_body(depth),
            },
            10 => StatementKind::CreateVariable {
                names: vec![self.name(depth)],
                data_type: self.flip().then(|| self.written(depth)),
                default: self.flip().then(|| self.expr(depth + 1, None)),
                replace: self.flip(),
            },
            11 => {
                let object = match self.turn("object15", 5) {
                    0 => DropObject::Table { purge: self.flip() },
                    1 => DropObject::View,
                    2 => DropObject::Namespace {
                        cascade: self.flip(),
                    },
                    3 => DropObject::Function {
                        temporary: self.flip(),
                    },
                    _ => DropObject::Variable,
                };
                StatementKind::Drop {
                    object: self.note("DropObject", object),
                    name: self.name(depth),
                    if_exists: self.flip(),
                }
            }
            12 => StatementKind::AlterTable {
                name: self.name(depth),
                action: self.alter_table_action(depth),
            },
            13 => {
                let action = match self.turn("action16", 5) {
                    0 => AlterViewAction::As {
                        query: self.brel(depth),
                    },
                    1 => AlterViewAction::SetProperties {
                        properties: self.properties(depth),
                    },
                    2 => AlterViewAction::UnsetProperties {
                        keys: self.words(),
                        if_exists: self.flip(),
                    },
                    3 => AlterViewAction::SchemaBinding {
                        binding: self.pick("SchemaBinding", &[SchemaBinding::Binding]),
                    },
                    _ => AlterViewAction::RenameTo {
                        name: self.name(depth),
                    },
                };
                StatementKind::AlterView {
                    name: self.name(depth),
                    action: self.note("AlterViewAction", action),
                }
            }
            14 => {
                let action = match self.turn("action17", 4) {
                    0 => AlterNamespaceAction::SetProperties {
                        properties: self.properties(depth),
                    },
                    1 => AlterNamespaceAction::UnsetProperties {
                        keys: self.words(),
                        if_exists: self.flip(),
                    },
                    2 => AlterNamespaceAction::SetLocation {
                        location: self.word(),
                    },
                    _ => AlterNamespaceAction::Comment {
                        comment: self.opt_word(),
                    },
                };
                StatementKind::AlterNamespace {
                    name: self.name(depth),
                    action: self.note("AlterNamespaceAction", action),
                }
            }
            15 => {
                let target = match self.turn("target18", 4) {
                    0 => DescribeTarget::Table {
                        name: self.name(depth),
                        partition: self.partition(depth),
                        column: self.flip().then(|| self.parts()),
                    },
                    1 => DescribeTarget::Namespace {
                        name: self.name(depth),
                    },
                    2 => DescribeTarget::Function {
                        name: self.name(depth),
                    },
                    _ => DescribeTarget::Query {
                        query: self.brel(depth),
                    },
                };
                StatementKind::Describe {
                    target: self.note("DescribeTarget", target),
                    extended: self.flip(),
                    json: self.flip(),
                }
            }
            16 => StatementKind::Show {
                what: self.show_what(depth),
            },
            17 => StatementKind::Use {
                kind: self.pick(
                    "UseKind",
                    &[UseKind::Any, UseKind::Namespace, UseKind::Catalog],
                ),
                name: self.name(depth),
            },
            18 => {
                let action = match self.turn("action19", 3) {
                    0 => ConfigAction::List {
                        verbose: self.flip(),
                    },
                    1 => ConfigAction::Get { key: self.word() },
                    _ => ConfigAction::Assign {
                        key: self.word(),
                        value: self.word(),
                    },
                };
                StatementKind::SetConfig {
                    action: self.note("ConfigAction", action),
                }
            }
            19 => StatementKind::Reset {
                key: self.opt_word(),
            },
            20 => StatementKind::SetVariable {
                targets: vec![self.name(depth)],
                source: self.brel(depth),
            },
            21 => StatementKind::Cache {
                name: self.name(depth),
                lazy: self.flip(),
                options: self.properties(depth),
                query: self.flip().then(|| self.brel(depth)),
            },
            22 => StatementKind::Uncache {
                name: self.name(depth),
                if_exists: self.flip(),
            },
            23 => StatementKind::IsCached {
                name: self.name(depth),
            },
            24 => StatementKind::ClearCache {},
            25 => StatementKind::ObjectExists {
                object: self.pick(
                    "ObjectKind",
                    &[
                        ObjectKind::Table,
                        ObjectKind::Namespace,
                        ObjectKind::Function,
                    ],
                ),
                name: self.name(depth),
            },
            26 => {
                let target = match self.turn("target20", 3) {
                    0 => RefreshTarget::Table {
                        name: self.name(depth),
                    },
                    1 => RefreshTarget::Function {
                        name: self.name(depth),
                    },
                    _ => RefreshTarget::Path { path: self.word() },
                };
                StatementKind::Refresh {
                    target: self.note("RefreshTarget", target),
                }
            }
            27 => {
                let columns = match self.turn("columns21", 3) {
                    0 => AnalyzeColumns::Absent,
                    1 => AnalyzeColumns::All,
                    _ => AnalyzeColumns::Named {
                        columns: vec![self.parts()],
                    },
                };
                StatementKind::Analyze {
                    name: self.name(depth),
                    partition: self.partition(depth),
                    columns: self.note("AnalyzeColumns", columns),
                    no_scan: self.flip(),
                }
            }
            28 => StatementKind::Truncate {
                name: self.name(depth),
                partition: self.partition(depth),
            },
            29 => StatementKind::Repair {
                name: self.name(depth),
                add: self.flip(),
                drop: self.flip(),
            },
            30 => StatementKind::Call {
                procedure: self.name(depth),
                args: self.exprs(depth),
            },
            31 => StatementKind::Explain {
                mode: self.pick(
                    "ExplainMode",
                    &[
                        ExplainMode::Simple,
                        ExplainMode::Extended,
                        ExplainMode::Codegen,
                        ExplainMode::Cost,
                        ExplainMode::Formatted,
                    ],
                ),
                statement: Box::new(self.statement(depth + 1, None)),
            },
            32 => StatementKind::ExecuteImmediate {
                query: self.expr(depth + 1, None),
                into: vec![self.name(depth)],
                args: self.exprs(depth),
            },
            33 => {
                let target = match self.turn("target22", 3) {
                    0 => WriteTarget::Table {
                        name: self.name(depth),
                    },
                    1 => WriteTarget::Path { path: self.word() },
                    _ => WriteTarget::Unnamed,
                };
                StatementKind::Write {
                    target: self.note("WriteTarget", target),
                    source: self.brel(depth),
                    format: self.opt_word(),
                    mode: self.pick(
                        "SaveMode",
                        &[
                            SaveMode::Unspecified,
                            SaveMode::Append,
                            SaveMode::Overwrite,
                            SaveMode::ErrorIfExists,
                            SaveMode::Ignore,
                        ],
                    ),
                    options: self.properties(depth),
                    partition_by: self.words(),
                    buckets: self.flip().then(|| WriteBuckets {
                        columns: self.words(),
                        count: self.small(),
                    }),
                    sort_by: self.words(),
                    cluster_by: self.words(),
                }
            }
            35 => StatementKind::With {
                ctes: (0..=self.below(1))
                    .map(|_| Cte {
                        origin: self.origin(),
                        name: self.word(),
                        columns: self.words(),
                        query: self.brel(depth),
                        max_level: self.flip().then(|| self.small()),
                    })
                    .collect(),
                recursive: self.flip(),
                statement: Box::new(self.statement(depth + 1, Some(1))),
            },
            _ => StatementKind::Parameterized {
                statement: Box::new(self.statement(depth + 1, None)),
                named: (0..self.below(2))
                    .map(|_| NamedValue {
                        name: self.word(),
                        value: self.expr(depth + 1, None),
                    })
                    .collect(),
                positional: self.exprs(depth),
            },
        }
    }
}
