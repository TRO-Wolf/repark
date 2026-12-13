use super::*;

impl Shape {
    pub(super) fn alter_view(&mut self, origin: &Origin, name: &Name, action: &AlterViewAction) {
        match action {
            AlterViewAction::RenameTo { name: to } => {
                self.open("RenameTable", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedTableOrView",
                    name,
                    " \"ALTER VIEW ... RENAME TO\" true",
                );
                self.push(" ");
                self.name_parts(to);
                self.push(" true)");
            }
            AlterViewAction::SetProperties { properties: props } => {
                self.open("SetViewProperties", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedView",
                    name,
                    " \"ALTER VIEW ... SET TBLPROPERTIES\" false true",
                );
                self.push(&format!(" {})", properties(props)));
            }
            AlterViewAction::UnsetProperties { keys, if_exists } => {
                self.open("UnsetViewProperties", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedView",
                    name,
                    " \"ALTER VIEW ... UNSET TBLPROPERTIES\" false true",
                );
                let shown: Vec<String> = keys.iter().map(|key| quote(key)).collect();
                self.push(&format!(" {} {if_exists})", list(&shown)));
            }
            AlterViewAction::SchemaBinding { binding: mode } => {
                self.open("AlterViewSchemaBinding", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedView",
                    name,
                    " \"ALTER VIEW ... WITH SCHEMA ...\" true false",
                );
                self.push(&format!(" {})", binding(Some(mode), false)));
            }
            AlterViewAction::As { query } => {
                self.open("AlterViewAs", origin);
                self.push(" ");
                self.ident("UnresolvedView", name, " \"ALTER VIEW ... AS\" true false");
                self.push(&format!(
                    " {} ",
                    quote(&text_after("AS", origin).unwrap_or_else(|| text_of(&query.origin)))
                ));
                self.relation(query);
                self.push(")");
            }
        }
    }

    pub(super) fn unresolved_table(
        &mut self,
        origin: &Origin,
        tag: &str,
        name: &Name,
        command: &str,
    ) {
        self.open(tag, origin);
        self.push(" ");
        self.ident(
            "UnresolvedTable",
            name,
            &format!(" {} false", quote(command)),
        );
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per table action of the shape table"
    )]
    pub(super) fn alter_table(&mut self, origin: &Origin, name: &Name, action: &AlterTableAction) {
        match action {
            AlterTableAction::AddColumns { columns } => {
                let command = command_word(
                    origin,
                    "ALTER TABLE ... ADD COLUMNS",
                    "ALTER TABLE ... ADD COLUMN",
                );
                self.unresolved_table(origin, "AddColumns", name, &command);
                self.push(" [");
                for (index, column) in columns.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.qualified_column(&column.origin, column, None);
                }
                self.push("])");
            }
            AlterTableAction::ReplaceColumns { columns } => {
                self.unresolved_table(
                    origin,
                    "ReplaceColumns",
                    name,
                    "ALTER TABLE ... REPLACE COLUMNS",
                );
                self.push(" [");
                for (index, column) in columns.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.qualified_column(origin, column, Some(()));
                }
                self.push("])");
            }
            AlterTableAction::DropColumns { columns, if_exists } => {
                self.unresolved_table(origin, "DropColumns", name, "ALTER TABLE ... DROP COLUMNS");
                self.push(" [");
                for (index, column) in columns.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.field_name(origin, column);
                }
                self.push(&format!("] {if_exists})"));
            }
            AlterTableAction::RenameColumn { column, to } => {
                self.unresolved_table(
                    origin,
                    "RenameColumn",
                    name,
                    "ALTER TABLE ... RENAME COLUMN",
                );
                self.push(" ");
                self.field_name(origin, column);
                self.push(&format!(" {})", quote(to)));
            }
            AlterTableAction::AlterColumns { changes } => {
                let command = command_word(
                    origin,
                    "ALTER TABLE ... CHANGE COLUMN",
                    "ALTER TABLE ... ALTER COLUMN",
                );
                self.unresolved_table(origin, "AlterColumns", name, &command);
                self.push(" [");
                for (index, change) in changes.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.open("AlterColumnSpec", origin);
                    self.push(" ");
                    self.field_name(origin, &change.column);
                    let (mut data_type, mut nullable, mut comment) =
                        ("-".to_string(), "-".to_string(), "-".to_string());
                    let mut position = None;
                    let mut drop_default = false;
                    let mut default = None;
                    match &change.change {
                        ColumnChange::Type {
                            data_type: written_type,
                        } => data_type = quote(&written(written_type)),
                        ColumnChange::SetNotNull => nullable = "false".to_string(),
                        ColumnChange::DropNotNull => nullable = "true".to_string(),
                        ColumnChange::Comment { comment: text } => comment = quote(text),
                        ColumnChange::Position { position: at } => position = Some(at),
                        ColumnChange::SetDefault { value } => default = Some(value),
                        ColumnChange::DropDefault => drop_default = true,
                        ColumnChange::Redefine {
                            data_type: written_type,
                            comment: text,
                            position: at,
                        } => {
                            data_type = quote(&written(written_type));
                            comment = text.as_ref().map_or("-".to_string(), |text| quote(text));
                            position = at.as_ref();
                        }
                    }
                    self.push(&format!(" {data_type} {nullable} {comment} "));
                    match position {
                        Some(at) => self.position(origin, at),
                        None => self.push("-"),
                    }
                    self.push(" ");
                    match default {
                        Some(value) => self.default_value(value, &default_origin(value)),
                        None => self.push("-"),
                    }
                    self.push(&format!(" {drop_default})"));
                }
                self.push("])");
            }
            AlterTableAction::SetProperties { properties: props } => {
                self.open("SetTableProperties", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedTable",
                    name,
                    " \"ALTER TABLE ... SET TBLPROPERTIES\" true",
                );
                self.push(&format!(" {})", properties(props)));
            }
            AlterTableAction::UnsetProperties { keys, if_exists } => {
                self.open("UnsetTableProperties", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedTable",
                    name,
                    " \"ALTER TABLE ... UNSET TBLPROPERTIES\" true",
                );
                let shown: Vec<String> = keys.iter().map(|key| quote(key)).collect();
                self.push(&format!(" {} {if_exists})", list(&shown)));
            }
            AlterTableAction::SetLocation {
                partition,
                location,
            } => {
                self.unresolved_table(
                    origin,
                    "SetTableLocation",
                    name,
                    "ALTER TABLE ... SET LOCATION ...",
                );
                let spec = if partition.is_empty() {
                    "-".to_string()
                } else {
                    partition_map(partition)
                };
                self.push(&format!(" {spec} {})", quote(location)));
            }
            AlterTableAction::RenameTo { name: to } => {
                self.open("RenameTable", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedTableOrView",
                    name,
                    " \"ALTER TABLE ... RENAME TO\" true",
                );
                self.push(" ");
                self.name_parts(to);
                self.push(" false)");
            }
            AlterTableAction::AddPartitions {
                if_not_exists,
                partitions,
            } => {
                self.unresolved_table(
                    origin,
                    "AddPartitions",
                    name,
                    "ALTER TABLE ... ADD PARTITION ...",
                );
                self.push(" [");
                for (index, partition) in partitions.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.open("UnresolvedPartitionSpec", origin);
                    self.push(&format!(
                        " {} {})",
                        partition_map(&partition.values),
                        option(partition.location.as_ref())
                    ));
                }
                self.push(&format!("] {if_not_exists})"));
            }
            AlterTableAction::DropPartitions {
                if_exists,
                partitions,
                purge,
            } => {
                self.unresolved_table(
                    origin,
                    "DropPartitions",
                    name,
                    "ALTER TABLE ... DROP PARTITION ...",
                );
                self.push(" [");
                for (index, partition) in partitions.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.partition_spec(origin, partition);
                }
                self.push(&format!("] {if_exists} {purge})"));
            }
            AlterTableAction::RenamePartition { from, to } => {
                self.unresolved_table(
                    origin,
                    "RenamePartitions",
                    name,
                    "ALTER TABLE ... RENAME TO PARTITION",
                );
                self.push(" ");
                self.partition_spec(origin, from);
                self.push(" ");
                self.partition_spec(origin, to);
                self.push(")");
            }
            AlterTableAction::RecoverPartitions => {
                self.unresolved_table(
                    origin,
                    "RecoverPartitions",
                    name,
                    "ALTER TABLE ... RECOVER PARTITIONS",
                );
                self.push(")");
            }
            AlterTableAction::SetSerde {
                partition,
                serde,
                properties: props,
            } => {
                self.open("SetTableSerDeProperties", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedTable",
                    name,
                    " \"ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]\" true",
                );
                let props = if props.is_empty() {
                    "-".to_string()
                } else {
                    properties(props)
                };
                let spec = if partition.is_empty() {
                    "-".to_string()
                } else {
                    partition_map(partition)
                };
                self.push(&format!(" {} {props} {spec})", option(serde.as_ref())));
            }
            AlterTableAction::ClusterBy { columns } => {
                self.unresolved_table(
                    origin,
                    "AlterTableClusterBy",
                    name,
                    "ALTER TABLE ... CLUSTER BY",
                );
                match columns {
                    Some(columns) => {
                        let refs: Vec<String> = columns
                            .iter()
                            .map(|names| format!("(FieldReference {})", parts(names)))
                            .collect();
                        self.push(&format!(" (ClusterBySpec {}))", list(&refs)));
                    }
                    None => self.push(" -)"),
                }
            }
            AlterTableAction::Collation { collation } => {
                self.unresolved_table(
                    origin,
                    "AlterTableCollation",
                    name,
                    "ALTER TABLE ... DEFAULT COLLATION",
                );
                self.push(&format!(" {})", quote(collation)));
            }
            AlterTableAction::DropConstraint {
                name: constraint,
                if_exists,
                cascade,
            } => {
                self.unresolved_table(
                    origin,
                    "DropConstraint",
                    name,
                    "ALTER TABLE ... DROP CONSTRAINT",
                );
                self.push(&format!(" {} {if_exists} {cascade})", quote(constraint)));
            }
            AlterTableAction::Comment { comment } => {
                self.unresolved_table(origin, "CommentOnTable", name, "COMMENT ON TABLE");
                self.push(&format!(
                    " {})",
                    quote(comment.as_deref().unwrap_or_default())
                ));
            }
            AlterTableAction::AddPartitionField {
                transform,
                name: field,
            } => {
                self.push("ice (AddPartitionField ");
                self.spans.push("?:?".to_string());
                self.name_parts(name);
                self.push(&format!(
                    " {} {})",
                    iceberg_transform(transform),
                    option(field.as_ref())
                ));
            }
            AlterTableAction::DropPartitionField { transform } => {
                self.push("ice (DropPartitionField ");
                self.spans.push("?:?".to_string());
                self.name_parts(name);
                self.push(&format!(" {})", iceberg_transform(transform)));
            }
            AlterTableAction::ReplacePartitionField {
                from,
                to,
                name: field,
            } => {
                self.push("ice (ReplacePartitionField ");
                self.spans.push("?:?".to_string());
                self.name_parts(name);
                self.push(&format!(
                    " {} {} {})",
                    iceberg_transform(from),
                    iceberg_transform(to),
                    option(field.as_ref())
                ));
            }
            AlterTableAction::WriteOrder {
                distribution,
                ordering,
            } => {
                self.push("ice (SetWriteDistributionAndOrdering ");
                self.spans.push("?:?".to_string());
                self.name_parts(name);
                let mode = match distribution {
                    None => "-",
                    Some(WriteDistribution::Hash) => "HASH",
                    Some(WriteDistribution::Range) => "RANGE",
                    Some(WriteDistribution::Absent) => "NONE",
                };
                let fields: Vec<String> = ordering
                    .iter()
                    .map(|item| {
                        let descending = matches!(item.direction, Some(SortDirection::Descending));
                        let last = match item.nulls {
                            Some(NullOrder::NullsFirst) => false,
                            Some(NullOrder::NullsLast) => true,
                            None => descending,
                        };
                        let nulls = if last { "NULLS_LAST" } else { "NULLS_FIRST" };
                        format!(
                            "(Tuple3 {} {} {nulls})",
                            iceberg_term(&item.value),
                            if descending { "DESC" } else { "ASC" }
                        )
                    })
                    .collect();
                self.push(&format!(" {mode} {})", list(&fields)));
            }
            AlterTableAction::SetIdentifierFields { fields }
            | AlterTableAction::DropIdentifierFields { fields } => {
                let tag = if matches!(action, AlterTableAction::SetIdentifierFields { .. }) {
                    "SetIdentifierFields"
                } else {
                    "DropIdentifierFields"
                };
                self.push(&format!("ice ({tag} "));
                self.spans.push("?:?".to_string());
                self.name_parts(name);
                let shown: Vec<String> = fields.iter().map(|field| quote(field)).collect();
                self.push(&format!(" {})", list(&shown)));
            }
            AlterTableAction::CreateRef {
                kind,
                name: reference,
                mode,
                snapshot_id,
                snapshots_to_keep,
                snapshot_age_ms,
                ref_age_ms,
            } => {
                let number =
                    |value: &Option<i64>| value.map_or("-".to_string(), |value| value.to_string());
                let (create, replace, if_not_exists) = match mode {
                    CreateMode::Create => (true, false, false),
                    CreateMode::CreateIfNotExists => (true, false, true),
                    CreateMode::Replace => (false, true, false),
                    CreateMode::CreateOrReplace => (true, true, false),
                };
                let (tag, options) = match kind {
                    RefKind::Branch => (
                        "CreateOrReplaceBranch",
                        format!(
                            "(BranchOptions {} {} {} {})",
                            number(snapshot_id),
                            number(snapshots_to_keep),
                            number(snapshot_age_ms),
                            number(ref_age_ms)
                        ),
                    ),
                    RefKind::Tag => (
                        "CreateOrReplaceTag",
                        format!(
                            "(TagOptions {} {})",
                            number(snapshot_id),
                            number(ref_age_ms)
                        ),
                    ),
                };
                self.push(&format!("ice ({tag} "));
                self.spans.push("?:?".to_string());
                self.name_parts(name);
                self.push(&format!(
                    " {} {options} {create} {replace} {if_not_exists})",
                    quote(reference)
                ));
            }
            AlterTableAction::DropRef {
                kind,
                name: reference,
                if_exists,
            } => {
                let tag = match kind {
                    RefKind::Branch => "DropBranch",
                    RefKind::Tag => "DropTag",
                };
                self.push(&format!("ice ({tag} "));
                self.spans.push("?:?".to_string());
                self.name_parts(name);
                self.push(&format!(" {} {if_exists})", quote(reference)));
            }
        }
    }

    pub(super) fn field_name(&mut self, origin: &Origin, column: &[String]) {
        self.open("UnresolvedFieldName", origin);
        self.push(&format!(" {})", parts(column)));
    }

    pub(super) fn qualified_column(
        &mut self,
        origin: &Origin,
        column: &ColumnDef,
        replace: Option<()>,
    ) {
        self.open("QualifiedColType", origin);
        let (path, last) = column.name.split_at(column.name.len().saturating_sub(1));
        if path.is_empty() {
            self.push(" -");
        } else {
            self.push(" ");
            self.field_name(origin, path);
        }
        self.push(&format!(
            " {} {} {} {} ",
            quote(last.first().map_or("", String::as_str)),
            quote(&written(&column.data_type)),
            column.nullable || replace.is_some(),
            option(column.comment.as_ref())
        ));
        match &column.position {
            Some(position) => self.position(origin, position),
            None => self.push("-"),
        }
        self.push(" ");
        match &column.default {
            Some(value) => self.default_value(value, &default_origin(value)),
            None => self.push("-"),
        }
        self.push(")");
    }
}
