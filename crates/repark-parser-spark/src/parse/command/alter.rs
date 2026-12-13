use repark_error::{Condition, Error};
use repark_plan_spec::{
    AddPartition, AlterColumn, AlterNamespaceAction, AlterTableAction, AlterViewAction,
    ColumnChange, ColumnDef, ColumnPosition, Name, Property, Statement, StatementKind,
};

use super::statement;
use crate::keyword::Keyword;
use crate::parse::{Parser, refuse, syntax};
use crate::token::TokenKind;

const ACTION_WORDS: [Keyword; 8] = [
    Keyword::Add,
    Keyword::Drop,
    Keyword::Set,
    Keyword::Unset,
    Keyword::Rename,
    Keyword::Replace,
    Keyword::Recover,
    Keyword::Cluster,
];

impl Parser<'_> {
    pub(crate) fn create_namespace(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        let if_not_exists = self.if_not_exists()?;
        let name = self.name_reference()?;
        let (mut comment, mut location, mut properties) = (None, None, None);
        let mut duplicate = None;
        let mut collation = false;
        let (mut with_properties, mut with_db_properties) = (false, false);
        loop {
            if self.eat_keyword(Keyword::Comment) {
                let text = self.unescaped_string()?;
                if comment.is_some() {
                    duplicate.get_or_insert("COMMENT");
                }
                comment = Some(text);
            } else if self.eat_keyword(Keyword::Location) {
                let text = self.unescaped_string()?;
                if location.is_some() {
                    duplicate.get_or_insert("LOCATION");
                }
                location = Some(text);
            } else if self.is(Keyword::Default) && self.is_at(1, Keyword::Collation) {
                self.bump();
                self.bump();
                self.identifier()?;
                if collation {
                    duplicate.get_or_insert("DEFAULT COLLATION");
                }
                collation = true;
            } else if self.is(Keyword::With)
                && (self.is_at(1, Keyword::Dbproperties) || self.is_at(1, Keyword::Properties))
            {
                self.bump();
                let db = self.is(Keyword::Dbproperties);
                self.bump();
                let list = self.property_list()?;
                if (db && with_db_properties) || (!db && with_properties) {
                    duplicate.get_or_insert(if db {
                        "WITH DBPROPERTIES"
                    } else {
                        "WITH PROPERTIES"
                    });
                }
                if db {
                    with_db_properties = true;
                } else {
                    with_properties = true;
                }
                properties = Some(list);
            } else {
                break;
            }
        }
        if let Some(clause) = duplicate {
            return Err(self.built_error(
                start,
                Condition::DuplicateClauses,
                &[("clauseName", clause.to_string())],
            ));
        }
        if with_properties && with_db_properties {
            return Err(self.built_error(
                start,
                Condition::UnsupportedFeatureSetPropertiesAndDbproperties,
                &[],
            ));
        }
        let properties = properties.unwrap_or_default();
        self.check_values(start, &properties)?;
        self.check_namespace_properties(start, &properties)?;
        if collation {
            return Err(refuse::bare(
                Condition::UnsupportedFeatureSchemaLevelCollations,
                &[],
            ));
        }
        Ok(statement(
            self.origin_from(start),
            StatementKind::CreateNamespace {
                name,
                if_not_exists,
                comment,
                location,
                properties,
            },
        ))
    }

    fn unset_if_exists(&mut self) -> Result<bool, Error> {
        if self.eat_keyword(Keyword::If) {
            self.require_keyword(Keyword::Exists)?;
            return Ok(true);
        }
        if self.kind() != TokenKind::LeftParen && self.kind_at(1) == TokenKind::LeftParen {
            return Err(syntax::extra_input(&self.syntax_error()));
        }
        Ok(false)
    }

    pub(crate) fn check_values(&self, start: usize, properties: &[Property]) -> Result<(), Error> {
        let missing: Vec<&str> = properties
            .iter()
            .filter(|property| property.value.is_none())
            .map(|property| property.key.as_str())
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        Err(self.built_error(
            start,
            Condition::LegacyOperationNotAllowed,
            &[(
                "message",
                format!(
                    "Values must be specified for key(s): [{}]",
                    missing.join(",")
                ),
            )],
        ))
    }

    fn check_keys(&self, start: usize, properties: &[Property]) -> Result<(), Error> {
        let given: Vec<&str> = properties
            .iter()
            .filter(|property| property.value.is_some())
            .map(|property| property.key.as_str())
            .collect();
        if given.is_empty() {
            return Ok(());
        }
        Err(self.built_error(
            start,
            Condition::LegacyOperationNotAllowed,
            &[(
                "message",
                format!(
                    "Values should not be specified for key(s): [{}]",
                    given.join(",")
                ),
            )],
        ))
    }

    fn check_namespace_properties(
        &self,
        start: usize,
        properties: &[Property],
    ) -> Result<(), Error> {
        for property in properties {
            let message = match property.key.as_str() {
                "location" => "please use the LOCATION clause to specify it",
                "collation" => "please use the DEFAULT COLLATION clause to specify it",
                "owner" => "it will be set to the current user",
                _ => continue,
            };
            return Err(self.built_error(
                start,
                Condition::UnsupportedFeatureSetNamespaceProperty,
                &[
                    ("property", property.key.clone()),
                    ("msg", message.to_string()),
                ],
            ));
        }
        Ok(())
    }

    pub(crate) fn check_table_properties(
        &self,
        start: usize,
        properties: &[Property],
    ) -> Result<(), Error> {
        for property in properties {
            let message = match property.key.as_str() {
                "provider" => "please use the USING clause to specify it",
                "location" => "please use the LOCATION clause to specify it",
                "owner" => "it will be set to the current user",
                "external" => "please use CREATE EXTERNAL TABLE",
                "collation" => "please use the DEFAULT COLLATION clause to specify it",
                "is_managed_location" => "please remove it from the TBLPROPERTIES list.",
                _ => continue,
            };
            return Err(self.built_error(
                start,
                Condition::UnsupportedFeatureSetTableProperty,
                &[
                    ("property", property.key.clone()),
                    ("msg", message.to_string()),
                ],
            ));
        }
        Ok(())
    }

    pub(crate) fn alter(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        if self.is_namespace_word(0) {
            return self.alter_namespace(start);
        }
        if self.eat_keyword(Keyword::View) {
            return self.alter_view(start);
        }
        self.expect_keyword(Keyword::Table)?;
        let saved = self.checkpoint();
        match self.alter_table(start) {
            Ok(made) => Ok(made),
            Err(error) if error.condition() == Condition::ParseSyntaxError => {
                self.restore(saved);
                if let Ok(Some(made)) = self.iceberg_alter(start) {
                    return Ok(made);
                }
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn alter_namespace(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        let name = self.name_reference()?;
        let action = if self.is(Keyword::Set)
            && (self.is_at(1, Keyword::Dbproperties) || self.is_at(1, Keyword::Properties))
        {
            self.bump();
            self.bump();
            let properties = self.property_list()?;
            self.check_values(start, &properties)?;
            self.check_namespace_properties(start, &properties)?;
            AlterNamespaceAction::SetProperties { properties }
        } else if self.is(Keyword::Unset)
            && (self.is_at(1, Keyword::Dbproperties) || self.is_at(1, Keyword::Properties))
        {
            self.bump();
            self.bump();
            let properties = self.property_list()?;
            self.check_keys(start, &properties)?;
            AlterNamespaceAction::UnsetProperties {
                keys: properties
                    .into_iter()
                    .map(|property| property.key)
                    .collect(),
                if_exists: false,
            }
        } else if self.is(Keyword::Set) && self.is_at(1, Keyword::Location) {
            self.bump();
            self.bump();
            AlterNamespaceAction::SetLocation {
                location: self.unescaped_string()?,
            }
        } else if self.is(Keyword::Default) && self.is_at(1, Keyword::Collation) {
            self.bump();
            self.bump();
            self.identifier()?;
            return Err(refuse::bare(
                Condition::UnsupportedFeatureSchemaLevelCollations,
                &[],
            ));
        } else {
            return Err(self.syntax_error());
        };
        Ok(statement(
            self.origin_from(start),
            StatementKind::AlterNamespace { name, action },
        ))
    }

    fn alter_view(&mut self, start: usize) -> Result<Statement, Error> {
        let name = self.name_reference()?;
        let action = if self.is(Keyword::Rename) && self.is_at(1, Keyword::To) {
            self.bump();
            self.bump();
            AlterViewAction::RenameTo {
                name: Name::Parts(self.multipart_identifier()?),
            }
        } else if self.is(Keyword::Set) && self.is_at(1, Keyword::Tblproperties) {
            self.bump();
            self.bump();
            let properties = self.property_list()?;
            self.check_values(start, &properties)?;
            if let Err(error) = self.check_table_properties(start, &properties) {
                self.defer(error);
            }
            AlterViewAction::SetProperties { properties }
        } else if self.is(Keyword::Unset) && self.is_at(1, Keyword::Tblproperties) {
            self.bump();
            self.bump();
            let if_exists = self.unset_if_exists()?;
            let properties = self.property_list()?;
            self.check_keys(start, &properties)?;
            AlterViewAction::UnsetProperties {
                keys: properties
                    .into_iter()
                    .map(|property| property.key)
                    .collect(),
                if_exists,
            }
        } else if self.is(Keyword::With) && self.is_at(1, Keyword::Schema) {
            AlterViewAction::SchemaBinding {
                binding: self.schema_binding()?,
            }
        } else if self.is(Keyword::Add) || self.is(Keyword::Drop) {
            return Err(refuse::outside(self, start));
        } else {
            self.eat_keyword(Keyword::As);
            AlterViewAction::As {
                query: self.query(false)?,
            }
        };
        Ok(statement(
            self.origin_from(start),
            StatementKind::AlterView { name, action },
        ))
    }

    fn alter_table(&mut self, start: usize) -> Result<Statement, Error> {
        let name = self.name_reference()?;
        let action = self.alter_table_action(start)?;
        if !self.ends_at(0) {
            return Err(self.leftover());
        }
        Ok(statement(
            self.origin_from(start),
            StatementKind::AlterTable { name, action },
        ))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one branch per ALTER TABLE alternative of Spark's grammar"
    )]
    fn alter_table_action(&mut self, start: usize) -> Result<AlterTableAction, Error> {
        if self.is(Keyword::Add)
            && (self.is_at(1, Keyword::Column) || self.is_at(1, Keyword::Columns))
        {
            self.bump();
            self.bump();
            let parenthesized = self.eat(TokenKind::LeftParen);
            let columns = self.qualified_columns()?;
            if parenthesized {
                self.expect(TokenKind::RightParen)?;
            }
            return Ok(AlterTableAction::AddColumns { columns });
        }
        if self.is(Keyword::Add)
            && (self.is(Keyword::Add)
                && (self.is_at(1, Keyword::Partition) || self.is_at(1, Keyword::If)))
        {
            self.bump();
            let if_not_exists = self.if_not_exists()?;
            let mut partitions = Vec::new();
            while self.is(Keyword::Partition) {
                let values = self.optional_partition()?;
                let location = if self.eat_keyword(Keyword::Location) {
                    Some(self.unescaped_string()?)
                } else {
                    None
                };
                partitions.push(AddPartition { values, location });
            }
            if partitions.is_empty() {
                return Err(self.syntax_error());
            }
            return Ok(AlterTableAction::AddPartitions {
                if_not_exists,
                partitions,
            });
        }
        if self.is(Keyword::Add)
            && (self.is_at(1, Keyword::Constraint)
                || self.is_at(1, Keyword::Check)
                || self.is_at(1, Keyword::Primary)
                || self.is_at(1, Keyword::Unique)
                || self.is_at(1, Keyword::Foreign))
        {
            return Err(refuse::outside(self, start));
        }
        if self.is(Keyword::Rename) && self.is_at(1, Keyword::Column) {
            self.bump();
            self.bump();
            let column = self.multipart_identifier()?;
            self.expect_keyword(Keyword::To)?;
            let to = if self.is_identifier_literal_at(0) {
                let first = self.at;
                self.single_name()?;
                (first..self.at)
                    .map(|index| self.text_of(self.token_at(index)))
                    .collect()
            } else {
                self.single_name()?
            };
            return Ok(AlterTableAction::RenameColumn { column, to });
        }
        if self.is(Keyword::Rename) && self.is_at(1, Keyword::To) {
            self.bump();
            self.bump();
            return Ok(AlterTableAction::RenameTo {
                name: Name::Parts(self.multipart_identifier()?),
            });
        }
        if self.is(Keyword::Drop)
            && (self.is_at(1, Keyword::Column) || self.is_at(1, Keyword::Columns))
        {
            self.bump();
            self.bump();
            let if_exists = self.if_exists();
            let parenthesized = self.eat(TokenKind::LeftParen);
            let mut columns = vec![self.multipart_identifier()?];
            while self.eat(TokenKind::Comma) {
                columns.push(self.multipart_identifier()?);
            }
            if parenthesized {
                self.expect(TokenKind::RightParen)?;
            }
            return Ok(AlterTableAction::DropColumns { columns, if_exists });
        }
        if self.is(Keyword::Drop) && self.is_at(1, Keyword::Constraint) {
            self.bump();
            self.bump();
            let if_exists = self.if_exists();
            let name = self.single_name()?;
            let cascade = if self.eat_keyword(Keyword::Cascade) {
                true
            } else {
                self.eat_keyword(Keyword::Restrict);
                false
            };
            return Ok(AlterTableAction::DropConstraint {
                name,
                if_exists,
                cascade,
            });
        }
        if self.is(Keyword::Drop)
            && (self.is_at(1, Keyword::Partition)
                || (self.is_at(1, Keyword::If) && self.is_at(3, Keyword::Partition)))
        {
            self.bump();
            let if_exists = self.if_exists();
            let mut partitions = vec![self.optional_partition()?];
            while self.eat(TokenKind::Comma) {
                partitions.push(self.optional_partition()?);
            }
            let purge = self.eat_keyword(Keyword::Purge);
            return Ok(AlterTableAction::DropPartitions {
                if_exists,
                partitions,
                purge,
            });
        }
        if self.is(Keyword::Set) && self.is_at(1, Keyword::Tblproperties) {
            self.bump();
            self.bump();
            let properties = self.property_list()?;
            self.check_values(start, &properties)?;
            if let Err(error) = self.check_table_properties(start, &properties) {
                self.defer(error);
            }
            return Ok(AlterTableAction::SetProperties { properties });
        }
        if self.is(Keyword::Unset) && self.is_at(1, Keyword::Tblproperties) {
            self.bump();
            self.bump();
            let if_exists = self.unset_if_exists()?;
            let properties = self.property_list()?;
            self.check_keys(start, &properties)?;
            return Ok(AlterTableAction::UnsetProperties {
                keys: properties
                    .into_iter()
                    .map(|property| property.key)
                    .collect(),
                if_exists,
            });
        }
        if (self.is(Keyword::Alter) || self.is(Keyword::Change)) && !self.hive_change_follows() {
            let verb = if self.is(Keyword::Change) {
                "CHANGE"
            } else {
                "ALTER"
            };
            self.bump();
            self.eat_keyword(Keyword::Column);
            let mut changes = Vec::new();
            loop {
                let column = self.multipart_identifier()?;
                match self.column_change()? {
                    Some(change) => changes.push(AlterColumn { column, change }),
                    None => self.defer(self.built_error(
                        start,
                        Condition::LegacyOperationNotAllowed,
                        &[(
                            "message",
                            format!("ALTER TABLE table {verb} COLUMN requires a TYPE, a SET/DROP, a COMMENT, or a FIRST/AFTER"),
                        )],
                    )),
                }
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
            return Ok(AlterTableAction::AlterColumns { changes });
        }
        if self.is(Keyword::Recover) && self.is_at(1, Keyword::Partitions) {
            self.bump();
            self.bump();
            return Ok(AlterTableAction::RecoverPartitions);
        }
        if self.is(Keyword::Cluster) && self.is_at(1, Keyword::By) {
            self.bump();
            self.bump();
            if self.eat_keyword(Keyword::None) {
                return Ok(AlterTableAction::ClusterBy { columns: None });
            }
            self.expect(TokenKind::LeftParen)?;
            let mut columns = vec![self.multipart_identifier()?];
            while self.eat(TokenKind::Comma) {
                columns.push(self.multipart_identifier()?);
            }
            self.expect(TokenKind::RightParen)?;
            return Ok(AlterTableAction::ClusterBy {
                columns: Some(columns),
            });
        }
        if self.is(Keyword::Default) && self.is_at(1, Keyword::Collation) {
            self.bump();
            self.bump();
            return Ok(AlterTableAction::Collation {
                collation: self.collation_name()?,
            });
        }
        let partition_start = self.at;
        let partition = self.optional_partition()?;
        let has_partition = self.at > partition_start;
        if has_partition && self.is(Keyword::Rename) && self.is_at(1, Keyword::To) {
            self.bump();
            self.bump();
            let to = self.optional_partition()?;
            return Ok(AlterTableAction::RenamePartition {
                from: partition,
                to,
            });
        }
        if self.is(Keyword::Set) && self.is_at(1, Keyword::Location) {
            self.bump();
            self.bump();
            return Ok(AlterTableAction::SetLocation {
                partition,
                location: self.unescaped_string()?,
            });
        }
        if self.is(Keyword::Set) && self.is_at(1, Keyword::Serde) {
            self.bump();
            self.bump();
            let serde = Some(self.unescaped_string()?);
            let properties = if self.is(Keyword::With) && self.is_at(1, Keyword::Serdeproperties) {
                self.bump();
                self.bump();
                self.property_list()?
            } else {
                Vec::new()
            };
            return Ok(AlterTableAction::SetSerde {
                partition,
                serde,
                properties,
            });
        }
        if self.is(Keyword::Set) && self.is_at(1, Keyword::Serdeproperties) {
            self.bump();
            self.bump();
            let properties = self.property_list()?;
            return Ok(AlterTableAction::SetSerde {
                partition,
                serde: None,
                properties,
            });
        }
        if self.is(Keyword::Replace) && self.is_at(1, Keyword::Columns) {
            self.bump();
            self.bump();
            self.expect(TokenKind::LeftParen)?;
            let columns = self.qualified_columns()?;
            self.expect(TokenKind::RightParen)?;
            let hive = |operation: &str| {
                self.built_error(
                    start,
                    Condition::LegacyErrorTemp0034,
                    &[
                        ("operation", operation.to_string()),
                        ("command", "REPLACE COLUMNS".to_string()),
                        ("msg", String::new()),
                    ],
                )
            };
            let refused = columns.iter().find_map(|column| {
                if column.name.len() > 1 {
                    Some(hive("Replacing with a nested column"))
                } else if !column.nullable {
                    Some(hive("NOT NULL"))
                } else if column.position.is_some() {
                    Some(hive("Column position"))
                } else {
                    None
                }
            });
            if let Some(error) = refused {
                self.defer(error);
            }
            if has_partition {
                self.defer(self.built_error(
                    start,
                    Condition::InvalidStatementOrClause,
                    &[(
                        "operation",
                        "ALTER TABLE ... PARTITION ... REPLACE COLUMNS".to_string(),
                    )],
                ));
            }
            return Ok(AlterTableAction::ReplaceColumns { columns });
        }
        if self.is(Keyword::Change) {
            return self.hive_change_column(start, has_partition);
        }
        let after_partition = [Keyword::Set, Keyword::Rename, Keyword::Replace];
        if ACTION_WORDS.iter().any(|word| self.is(*word))
            && (!has_partition || after_partition.iter().any(|word| self.is(*word)))
        {
            return Err(self.syntax_error_at(self.token_at(self.at + 1)));
        }
        Err(self.syntax_error())
    }

    fn hive_change_follows(&self) -> bool {
        if !self.is(Keyword::Change) {
            return false;
        }
        let mut ahead = 1;
        if self.is_at(ahead, Keyword::Column) && self.is_word_at(ahead + 1) {
            ahead += 1;
        }
        if !self.is_word_at(ahead) {
            return false;
        }
        ahead += 1;
        while self.kind_at(ahead) == TokenKind::Dot && self.is_word_at(ahead + 1) {
            ahead += 2;
        }
        self.is_word_at(ahead)
            && !matches!(
                self.kind_at(ahead),
                TokenKind::Keyword(
                    Keyword::Type
                        | Keyword::Comment
                        | Keyword::First
                        | Keyword::After
                        | Keyword::Set
                        | Keyword::Drop
                )
            )
    }

    fn hive_change_column(
        &mut self,
        start: usize,
        has_partition: bool,
    ) -> Result<AlterTableAction, Error> {
        self.bump();
        self.eat_keyword(Keyword::Column);
        let column = self.multipart_identifier()?;
        let new_name = self.single_name()?;
        let data_type = self.data_type()?;
        let mut not_null = false;
        if self.is(Keyword::Not) || self.kind() == TokenKind::Bang {
            self.bump();
            self.expect_keyword(Keyword::Null)?;
            not_null = true;
        }
        let comment = if self.eat_keyword(Keyword::Comment) {
            Some(self.unescaped_string()?)
        } else {
            None
        };
        let position = self.column_position()?;
        if has_partition {
            return Err(self.built_error(
                start,
                Condition::InvalidStatementOrClause,
                &[(
                    "operation",
                    "ALTER TABLE ... PARTITION ... CHANGE COLUMN".to_string(),
                )],
            ));
        }
        let same = column.last().is_some_and(|last| {
            last.eq_ignore_ascii_case(&new_name)
                || (self.options().case_sensitive && *last == new_name)
        });
        if !same {
            return Err(self.built_error(
                start,
                Condition::LegacyErrorTemp0034,
                &[
                    ("operation", "Renaming column".to_string()),
                    ("command", "ALTER COLUMN".to_string()),
                    ("msg", ", please run RENAME COLUMN instead".to_string()),
                ],
            ));
        }
        if not_null {
            return Err(self.built_error(
                start,
                Condition::LegacyErrorTemp0034,
                &[
                    ("operation", "NOT NULL".to_string()),
                    ("command", "ALTER COLUMN".to_string()),
                    (
                        "msg",
                        ", please run ALTER COLUMN ... SET/DROP NOT NULL instead".to_string(),
                    ),
                ],
            ));
        }
        let change = if comment.is_none() && position.is_none() {
            ColumnChange::Type { data_type }
        } else {
            ColumnChange::Redefine {
                data_type,
                comment,
                position,
            }
        };
        Ok(AlterTableAction::AlterColumns {
            changes: vec![AlterColumn { column, change }],
        })
    }

    fn column_position(&mut self) -> Result<Option<ColumnPosition>, Error> {
        if self.eat_keyword(Keyword::First) {
            return Ok(Some(ColumnPosition::First));
        }
        if self.eat_keyword(Keyword::After) {
            let column = self.single_name()?;
            return Ok(Some(ColumnPosition::After { column }));
        }
        Ok(None)
    }

    fn column_change(&mut self) -> Result<Option<ColumnChange>, Error> {
        if self.eat_keyword(Keyword::Type) {
            return Ok(Some(ColumnChange::Type {
                data_type: self.data_type()?,
            }));
        }
        if self.eat_keyword(Keyword::Comment) {
            return Ok(Some(ColumnChange::Comment {
                comment: self.unescaped_string()?,
            }));
        }
        if let Some(position) = self.column_position()? {
            return Ok(Some(ColumnChange::Position { position }));
        }
        if (self.is(Keyword::Set) || self.is(Keyword::Drop))
            && (self.is_at(1, Keyword::Not) || self.kind_at(1) == TokenKind::Bang)
            && self.is_at(2, Keyword::Null)
        {
            let set = self.is(Keyword::Set);
            self.bump();
            let not = self.bump();
            self.bump();
            if not.kind == TokenKind::Bang {
                self.defer(refuse::bang(self, not));
            }
            return Ok(Some(if set {
                ColumnChange::SetNotNull
            } else {
                ColumnChange::DropNotNull
            }));
        }
        if self.is(Keyword::Set) && self.is_at(1, Keyword::Default) {
            self.bump();
            self.bump();
            let value = *self.expression()?;
            if !self.options().default_columns {
                self.defer(self.built_error(
                    0,
                    Condition::UnsupportedDefaultValueWithSuggestion,
                    &[],
                ));
            }
            return Ok(Some(ColumnChange::SetDefault { value }));
        }
        if self.is(Keyword::Drop) && self.is_at(1, Keyword::Default) {
            self.bump();
            self.bump();
            return Ok(Some(ColumnChange::DropDefault));
        }
        Ok(None)
    }

    fn qualified_columns(&mut self) -> Result<Vec<ColumnDef>, Error> {
        let mut columns = Vec::new();
        loop {
            let start = self.at;
            let name = self.multipart_identifier()?;
            let data_type = self.data_type()?;
            let mut nullable = true;
            let mut default = None;
            let mut comment = None;
            let mut position = None;
            loop {
                if self.is(Keyword::Not) || self.kind() == TokenKind::Bang {
                    let not = self.bump();
                    self.expect_keyword(Keyword::Null)?;
                    if not.kind == TokenKind::Bang {
                        self.defer(refuse::bang(self, not));
                    }
                    nullable = false;
                } else if self.eat_keyword(Keyword::Default) {
                    default = Some(*self.expression()?);
                    if !self.options().default_columns {
                        self.defer(self.built_error(
                            start,
                            Condition::UnsupportedDefaultValueWithSuggestion,
                            &[],
                        ));
                    }
                } else if self.eat_keyword(Keyword::Comment) {
                    comment = Some(self.unescaped_string()?);
                } else if let Some(found) = self.column_position()? {
                    position = Some(found);
                } else {
                    break;
                }
            }
            columns.push(ColumnDef {
                origin: self.origin_from(start),
                name,
                data_type,
                nullable,
                comment,
                default,
                generated: None,
                position,
            });
            if !self.eat(TokenKind::Comma) {
                return Ok(columns);
            }
        }
    }
}
