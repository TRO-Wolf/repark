use repark_error::{Condition, Error};
use repark_plan_spec::{
    CallScope, ColumnDef, CreateMode, Expr, ExprKind, Name, NullTreatment, Property, StatementKind,
    ViewBody, ViewKind, WrittenType,
};
use repark_types::{Collation, Scalar};

use super::statement;
use crate::keyword::Keyword;
use crate::parse::change::column;
use crate::parse::{Parser, Statement, refuse};
use crate::token::TokenKind;

#[derive(Default)]
struct Clauses {
    options: Option<Vec<Property>>,
    partition_by: Option<(Vec<Expr>, Vec<ColumnDef>)>,
    cluster_by: Option<Vec<Vec<String>>>,
    buckets: Option<Expr>,
    location: Option<String>,
    comment: Option<String>,
    collation: Option<String>,
    properties: Option<Vec<Property>>,
}

pub(crate) struct TableHead {
    pub(crate) mode: CreateMode,
    pub(crate) temporary: bool,
    pub(crate) external: bool,
}

impl Parser<'_> {
    pub(crate) fn create(&mut self, start: usize) -> Result<Statement, Error> {
        if self.eat_keyword(Keyword::Replace) {
            self.require_keyword(Keyword::Table)?;
            let head = TableHead {
                mode: CreateMode::Replace,
                temporary: false,
                external: false,
            };
            return self.table_statement(start, head);
        }
        self.bump();
        let or_replace = self.is(Keyword::Or) && self.is_at(1, Keyword::Replace);
        if or_replace {
            self.bump();
            self.bump();
            if self.eat_keyword(Keyword::Table) {
                let head = TableHead {
                    mode: CreateMode::CreateOrReplace,
                    temporary: false,
                    external: false,
                };
                return self.table_statement(start, head);
            }
        }
        if self.is_namespace_word(0) && !or_replace {
            return self.create_namespace(start);
        }
        let mut ahead = 0;
        if self.is_at(ahead, Keyword::Global) {
            ahead += 1;
        }
        if self.is_at(ahead, Keyword::Temporary) {
            ahead += 1;
        }
        if self.is_at(ahead, Keyword::View) {
            return self.create_view(start, or_replace);
        }
        if self.is_at(ahead, Keyword::Function) && !self.is_at(0, Keyword::Global) {
            return self.create_function(start, or_replace);
        }
        if or_replace || self.is(Keyword::Global) {
            return Err(self.syntax_error_at(self.token_at(self.at + ahead)));
        }
        let temporary = self.eat_keyword(Keyword::Temporary);
        let external = self.eat_keyword(Keyword::External);
        if !self.is(Keyword::Table) {
            if self.is_named(0, "MATERIALIZED")
                || self.is(Keyword::Streaming)
                || self.is(Keyword::Flow)
                || self.is(Keyword::Index)
            {
                return Err(refuse::outside(self, start));
            }
            return Err(self.syntax_error());
        }
        self.bump();
        let if_not_exists = self.if_not_exists()?;
        if temporary && if_not_exists {
            self.defer(self.built_error(
                start,
                Condition::InvalidStatementOrClause,
                &[(
                    "operation",
                    "CREATE TEMPORARY TABLE ... IF NOT EXISTS".to_string(),
                )],
            ));
        }
        let mode = if if_not_exists {
            CreateMode::CreateIfNotExists
        } else {
            CreateMode::Create
        };
        let head = TableHead {
            mode,
            temporary,
            external,
        };
        self.table_statement(start, head)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Spark's CREATE TABLE builder, its checks in Spark's order"
    )]
    fn table_statement(&mut self, start: usize, head: TableHead) -> Result<Statement, Error> {
        let name = self.name_reference()?;
        if self.is(Keyword::Like)
            && matches!(
                head.mode,
                CreateMode::Create | CreateMode::CreateIfNotExists
            )
            && !head.temporary
            && !head.external
        {
            return self.create_table_like(start, name, head.mode);
        }
        let mut columns = Vec::new();
        if self.kind() == TokenKind::LeftParen {
            let saved = self.checkpoint();
            match self.column_list_in_parentheses(start) {
                Ok(parsed) => columns = parsed,
                Err(error) if error.condition() == Condition::ParseSyntaxError => {
                    self.restore(saved);
                    if !(self.starts_query(1) || self.kind_at(1) == TokenKind::LeftParen) {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }
        let provider = if self.eat_keyword(Keyword::Using) {
            Some(self.multipart_identifier()?.join("."))
        } else {
            None
        };
        let clauses = self.table_clauses(start)?;
        if let Some(properties) = &clauses.properties {
            let missing: Vec<&str> = properties
                .iter()
                .filter(|property| property.value.is_none())
                .map(|property| property.key.as_str())
                .collect();
            if !missing.is_empty() {
                self.defer(self.built_error(
                    start,
                    Condition::LegacyOperationNotAllowed,
                    &[(
                        "message",
                        format!(
                            "Values must be specified for key(s): [{}]",
                            missing.join(",")
                        ),
                    )],
                ));
            }
            if let Err(error) = self.check_table_properties(start, properties) {
                self.defer(error);
            }
        }
        let query = if self.eat_keyword(Keyword::As)
            || self.starts_query(0)
            || self.kind() == TokenKind::LeftParen
        {
            Some(self.query(false)?)
        } else {
            None
        };
        let (partition_by, partition_columns) = clauses.partition_by.unwrap_or_default();
        if head.temporary && query.is_none() {
            return self.temporary_table(
                start,
                name,
                &head,
                columns,
                provider,
                clauses.options,
                clauses.location,
            );
        }
        if head.temporary {
            self.defer(
                self.built_error(
                    start,
                    Condition::LegacyOperationNotAllowed,
                    &[(
                        "message",
                        "CREATE TEMPORARY TABLE ... AS ..., use CREATE TEMPORARY VIEW instead"
                            .to_string(),
                    )],
                ),
            );
        }
        if query.is_some() {
            let what = if matches!(head.mode, CreateMode::Replace | CreateMode::CreateOrReplace) {
                "Replace Table As Select (RTAS)"
            } else {
                "Create Table As Select (CTAS)"
            };
            if !columns.is_empty() {
                self.defer(self.built_error(
                    start,
                    Condition::LegacyOperationNotAllowed,
                    &[(
                        "message",
                        format!("Schema may not be specified in a {what} statement"),
                    )],
                ));
            } else if !partition_columns.is_empty() {
                let short = if what.starts_with("Replace") {
                    "RTAS"
                } else {
                    "CTAS"
                };
                self.defer(self.built_error(
                    start,
                    Condition::LegacyOperationNotAllowed,
                    &[(
                        "message",
                        format!(
                            "Partition column types may not be specified in {} ({short})",
                            &what[..what.len() - 7]
                        ),
                    )],
                ));
            }
        }
        let mut partition_by = if partition_by.is_empty() {
            partition_columns
                .iter()
                .map(|column_def| column(column_def.origin.clone(), column_def.name.clone()))
                .collect()
        } else {
            partition_by
        };
        partition_by.extend(clauses.buckets);
        columns.extend(partition_columns);
        Ok(statement(
            self.origin_from(start),
            StatementKind::CreateTable {
                name,
                mode: head.mode,
                external: head.external,
                columns,
                partition_by,
                cluster_by: clauses.cluster_by.unwrap_or_default(),
                provider,
                options: clauses.options.unwrap_or_default(),
                properties: clauses.properties.unwrap_or_default(),
                location: clauses.location,
                comment: clauses.comment,
                collation: clauses.collation,
                like: None,
                query,
            },
        ))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the pieces of a temporary table Spark turns into a view"
    )]
    fn temporary_table(
        &mut self,
        start: usize,
        name: Name,
        head: &TableHead,
        columns: Vec<ColumnDef>,
        provider: Option<String>,
        options: Option<Vec<Property>>,
        location: Option<String>,
    ) -> Result<Statement, Error> {
        if head.external {
            return Err(self.built_error(
                start,
                Condition::InvalidStatementOrClause,
                &[("operation", "CREATE EXTERNAL TABLE ... USING".to_string())],
            ));
        }
        let Some(provider) = provider else {
            return Err(self.built_error(start, Condition::LegacyErrorTemp0046, &[]));
        };
        if self.options().block_temporary_table_provider {
            return Err(self.built_error(
                start,
                Condition::InvalidSqlSyntaxCreateTempTableUsingProvider,
                &[],
            ));
        }
        let mut options = options.unwrap_or_default();
        if let Some(path) = location {
            let origin = self.origin_from(start);
            options.push(Property {
                key: "path".to_string(),
                value: Some(Expr::new(
                    origin,
                    ExprKind::Literal {
                        value: Scalar::String(path, Collation::utf8_binary()),
                    },
                )),
            });
        }
        Ok(statement(
            self.origin_from(start),
            StatementKind::CreateView {
                name,
                kind: ViewKind::Temporary,
                mode: CreateMode::Create,
                columns: Vec::new(),
                comment: None,
                properties: Vec::new(),
                binding: None,
                collation: None,
                body: ViewBody::Source {
                    provider,
                    options,
                    columns,
                },
            },
        ))
    }

    fn create_table_like(
        &mut self,
        start: usize,
        name: Name,
        mode: CreateMode,
    ) -> Result<Statement, Error> {
        self.bump();
        let source = Name::Parts(self.two_part_identifier()?);
        let mut provider = None;
        let mut location = None;
        let mut properties = Vec::new();
        loop {
            if self.eat_keyword(Keyword::Using) {
                provider = Some(self.multipart_identifier()?.join("."));
            } else if self.eat_keyword(Keyword::Location) {
                location = Some(self.unescaped_string()?);
            } else if self.eat_keyword(Keyword::Tblproperties) {
                properties = self.property_list()?;
            } else if self.is(Keyword::Row) || self.is(Keyword::Stored) {
                return Err(refuse::hive_storage(self, start));
            } else {
                break;
            }
        }
        Ok(statement(
            self.origin_from(start),
            StatementKind::CreateTable {
                name,
                mode,
                external: false,
                columns: Vec::new(),
                partition_by: Vec::new(),
                cluster_by: Vec::new(),
                provider,
                options: Vec::new(),
                properties,
                location,
                comment: None,
                collation: None,
                like: Some(source),
                query: None,
            },
        ))
    }

    fn column_list_in_parentheses(&mut self, start: usize) -> Result<Vec<ColumnDef>, Error> {
        self.bump();
        let mut columns = Vec::new();
        loop {
            if self.constraint_starts() {
                return Err(refuse::outside(self, start));
            }
            columns.push(self.column_definition(false)?);
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.require(TokenKind::RightParen)?;
        Ok(columns)
    }

    fn constraint_starts(&self) -> bool {
        self.is(Keyword::Constraint)
            || (self.is(Keyword::Check) && self.kind_at(1) == TokenKind::LeftParen)
            || (self.is(Keyword::Primary) && self.is_at(1, Keyword::Key))
            || (self.is(Keyword::Unique) && self.kind_at(1) == TokenKind::LeftParen)
            || (self.is(Keyword::Foreign) && self.is_at(1, Keyword::Key))
    }

    pub(crate) fn column_definition(&mut self, parameter: bool) -> Result<ColumnDef, Error> {
        let start = self.at;
        let name = self.single_name()?;
        let data_type = self.data_type()?;
        let mut nullable = true;
        let mut default = None;
        let mut generated = None;
        let mut comment = None;
        loop {
            if self.is(Keyword::Not) || self.kind() == TokenKind::Bang {
                let not = self.token();
                self.bump();
                self.expect_keyword(Keyword::Null)?;
                if not.kind == TokenKind::Bang {
                    self.defer(refuse::bang(self, not));
                }
                if !nullable {
                    self.defer(self.duplicate_descriptor(start, &name, "NOT NULL"));
                }
                nullable = false;
            } else if self.is(Keyword::Default) {
                self.bump();
                let value = self.expression()?;
                if !parameter && !self.options().default_columns {
                    self.defer(self.built_error(
                        start,
                        Condition::UnsupportedDefaultValueWithSuggestion,
                        &[],
                    ));
                }
                if default.is_some() {
                    self.defer(self.duplicate_descriptor(start, &name, "DEFAULT"));
                }
                default = Some(*value);
            } else if self.is(Keyword::Generated) {
                self.bump();
                if !self.is(Keyword::Always)
                    || !self.is_at(1, Keyword::As)
                    || self.kind_at(2) != TokenKind::LeftParen
                {
                    if !parameter {
                        return Err(refuse::outside(self, start));
                    }
                    self.skip_identity()?;
                    self.defer(self.whole(self.built_error(
                        start,
                        Condition::InvalidSqlSyntaxCreateFuncWithGeneratedColumnsAsParameters,
                        &[],
                    )));
                    continue;
                }
                self.bump();
                self.bump();
                self.bump();
                let value = self.expression()?;
                self.expect(TokenKind::RightParen)?;
                if generated.is_some() {
                    self.defer(self.duplicate_descriptor(start, &name, "GENERATED ALWAYS AS"));
                }
                generated = Some(*value);
            } else if self.is(Keyword::Comment) {
                self.bump();
                let text = self.unescaped_string()?;
                if comment.is_some() {
                    self.defer(self.duplicate_descriptor(start, &name, "COMMENT"));
                }
                comment = Some(text);
            } else if self.constraint_starts()
                || self.is(Keyword::References)
                || self.is(Keyword::Unique)
            {
                if !parameter {
                    return Err(refuse::outside(self, start));
                }
                self.skip_column_constraint()?;
                self.defer(self.whole(self.built_error(
                    start,
                    Condition::InvalidSqlSyntaxCreateFuncWithColumnConstraints,
                    &[],
                )));
            } else {
                break;
            }
        }
        Ok(ColumnDef {
            origin: self.origin_from(start),
            name: vec![name],
            data_type,
            nullable,
            comment,
            default,
            generated,
            position: None,
        })
    }

    fn skip_identity(&mut self) -> Result<(), Error> {
        if !self.eat_keyword(Keyword::Always) {
            self.expect_keyword(Keyword::By)?;
            self.expect_keyword(Keyword::Default)?;
        }
        self.expect_keyword(Keyword::As)?;
        self.expect_keyword(Keyword::Identity)?;
        if self.eat(TokenKind::LeftParen) {
            while self.kind() != TokenKind::RightParen && self.kind() != TokenKind::End {
                self.bump();
            }
            self.expect(TokenKind::RightParen)?;
        }
        Ok(())
    }

    fn skip_column_constraint(&mut self) -> Result<(), Error> {
        if self.eat_keyword(Keyword::Constraint) {
            self.single_name()?;
        }
        if self.eat_keyword(Keyword::Check) {
            self.expect(TokenKind::LeftParen)?;
            self.expression()?;
            self.expect(TokenKind::RightParen)?;
        } else if self.eat_keyword(Keyword::Unique) {
        } else if self.eat_keyword(Keyword::Primary) {
            self.expect_keyword(Keyword::Key)?;
        } else if self.eat_keyword(Keyword::References) {
            self.multipart_identifier()?;
            if self.kind() == TokenKind::LeftParen {
                self.identifier_list()?;
            }
        } else {
            return Err(self.syntax_error());
        }
        while self.eat_keyword(Keyword::Enforced)
            || self.eat_keyword(Keyword::Rely)
            || self.eat_keyword(Keyword::Norely)
            || (self.is(Keyword::Not) && self.is_at(1, Keyword::Enforced))
        {
            if self.eat_keyword(Keyword::Not) {
                self.bump();
            }
        }
        Ok(())
    }

    fn duplicate_descriptor(&self, start: usize, column: &str, option: &str) -> Error {
        self.built_error(
            start,
            Condition::CreateTableColumnDescriptorDuplicate,
            &[
                ("columnName", column.to_string()),
                ("optionName", option.to_string()),
            ],
        )
    }

    fn table_clauses(&mut self, start: usize) -> Result<Clauses, Error> {
        let mut clauses = Clauses::default();
        loop {
            let clause_start = self.at;
            if self.eat_keyword(Keyword::Options) {
                let options = self.expression_property_list()?;
                self.once(start, clauses.options.is_some(), "OPTIONS");
                clauses.options = Some(options);
            } else if self.is(Keyword::Partitioned) && self.is_at(1, Keyword::By) {
                self.bump();
                self.bump();
                let fields = self.partition_fields()?;
                self.once(start, clauses.partition_by.is_some(), "PARTITIONED BY");
                clauses.partition_by = Some(fields);
            } else if self.is(Keyword::Cluster) && self.is_at(1, Keyword::By) {
                self.bump();
                self.bump();
                self.expect(TokenKind::LeftParen)?;
                let mut columns = vec![self.multipart_identifier()?];
                while self.eat(TokenKind::Comma) {
                    columns.push(self.multipart_identifier()?);
                }
                self.expect(TokenKind::RightParen)?;
                self.once(start, clauses.cluster_by.is_some(), "CLUSTER BY");
                clauses.cluster_by = Some(columns);
            } else if self.is(Keyword::Clustered) && self.is_at(1, Keyword::By) {
                let buckets = self.bucket_spec(clause_start)?;
                self.once(start, clauses.buckets.is_some(), "CLUSTERED BY");
                clauses.buckets = Some(buckets);
            } else if self.is(Keyword::Skewed) {
                return Err(refuse::outside(self, clause_start));
            } else if self.is(Keyword::Row) || self.is(Keyword::Stored) {
                return Err(refuse::hive_storage(self, clause_start));
            } else if self.eat_keyword(Keyword::Location) {
                let location = self.unescaped_string()?;
                self.once(start, clauses.location.is_some(), "LOCATION");
                clauses.location = Some(location);
            } else if self.eat_keyword(Keyword::Comment) {
                let comment = self.unescaped_string()?;
                self.once(start, clauses.comment.is_some(), "COMMENT");
                clauses.comment = Some(comment);
            } else if self.is(Keyword::Default) && self.is_at(1, Keyword::Collation) {
                self.bump();
                self.bump();
                let collation = self.collation_name()?;
                self.once(start, clauses.collation.is_some(), "DEFAULT COLLATION");
                clauses.collation = Some(collation);
            } else if self.eat_keyword(Keyword::Tblproperties) {
                let properties = self.property_list()?;
                self.once(start, clauses.properties.is_some(), "TBLPROPERTIES");
                clauses.properties = Some(properties);
            } else {
                return Ok(clauses);
            }
        }
    }

    fn once(&mut self, start: usize, seen: bool, name: &str) {
        if seen {
            let error = self.built_error(
                start,
                Condition::DuplicateClauses,
                &[("clauseName", name.to_string())],
            );
            self.defer(error);
        }
    }

    pub(crate) fn expression_property_list(&mut self) -> Result<Vec<Property>, Error> {
        self.expect(TokenKind::LeftParen)?;
        let mut properties = Vec::new();
        loop {
            let key = if self.is_string_at(0) {
                self.string_key()?
            } else {
                let mut parts = vec![self.single_name()?];
                while self.eat(TokenKind::Dot) {
                    parts.push(self.single_name()?);
                }
                parts.join(".")
            };
            let equals = self.eat(TokenKind::Equal);
            let value =
                if equals || !matches!(self.kind(), TokenKind::Comma | TokenKind::RightParen) {
                    Some(*self.expression()?)
                } else {
                    None
                };
            properties.push(Property { key, value });
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.expect(TokenKind::RightParen)?;
        Ok(properties)
    }

    fn partition_fields(&mut self) -> Result<(Vec<Expr>, Vec<ColumnDef>), Error> {
        let list_start = self.at;
        self.expect(TokenKind::LeftParen)?;
        let mut transforms = Vec::new();
        let mut columns = Vec::new();
        loop {
            if self.partition_transform_follows() {
                let transform_start = self.at;
                let made = self.transform()?;
                if let Some(error) = self.transform_error(transform_start, &made) {
                    self.defer(error);
                }
                transforms.push(made);
            } else {
                let start = self.at;
                let name = self.single_name()?;
                let data_type = self.data_type()?;
                let mut nullable = true;
                if self.is(Keyword::Not) || self.kind() == TokenKind::Bang {
                    self.bump();
                    self.expect_keyword(Keyword::Null)?;
                    nullable = false;
                }
                let comment = if self.eat_keyword(Keyword::Comment) {
                    Some(self.unescaped_string()?)
                } else {
                    None
                };
                columns.push(ColumnDef {
                    origin: self.origin_from(start),
                    name: vec![name],
                    data_type,
                    nullable,
                    comment,
                    default: None,
                    generated: None,
                    position: None,
                });
            }
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.expect(TokenKind::RightParen)?;
        let list_origin = self.origin_from(list_start);
        for column_def in &mut columns {
            column_def.origin = list_origin.clone();
        }
        if !transforms.is_empty() && !columns.is_empty() {
            let expressions: Vec<String> = transforms.iter().map(refuse::described).collect();
            let shown: Vec<String> = columns
                .iter()
                .map(|column_def| {
                    let simple = match &column_def.data_type {
                        WrittenType::Spark(data_type) => data_type.simple_string(),
                        WrittenType::Extension(_) | WrittenType::Nested(_) => String::new(),
                    };
                    format!("{} {simple}", column_def.name.join("."))
                })
                .collect();
            self.defer(self.whole(refuse::bare(
                Condition::LegacyOperationNotAllowed,
                &[(
                    "message",
                    format!(
                        "PARTITION BY: Cannot mix partition expressions and partition columns:\nExpressions: {}\nColumns: {}",
                        expressions.join(", "),
                        shown.join(", ")
                    ),
                )],
            )));
        }
        Ok((transforms, columns))
    }

    fn partition_transform_follows(&self) -> bool {
        let mut ahead = 0;
        loop {
            if !self.is_word_at(ahead) {
                return false;
            }
            ahead += 1;
            let next = self.kind_at(ahead);
            if next == TokenKind::LeftParen {
                return ahead == 1;
            }
            if next != TokenKind::Dot {
                return matches!(next, TokenKind::Comma | TokenKind::RightParen);
            }
            ahead += 1;
        }
    }

    pub(crate) fn transform(&mut self) -> Result<Expr, Error> {
        let start = self.at;
        if self.kind_at(1) != TokenKind::LeftParen {
            let mut parts = vec![self.word()?];
            while self.eat(TokenKind::Dot) {
                parts.push(self.word()?);
            }
            return Ok(column(self.origin_from(start), parts));
        }
        let name = self.word()?;
        self.bump();
        let mut args = Vec::new();
        loop {
            let argument_start = self.at;
            if self.is_word_at(0) && !self.constant_word() {
                let mut parts = vec![self.word()?];
                while self.eat(TokenKind::Dot) {
                    parts.push(self.word()?);
                }
                args.push(column(self.origin_from(argument_start), parts));
            } else {
                let Some(constant) = self.constant()? else {
                    return Err(self.syntax_error());
                };
                args.push(*constant);
            }
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.expect(TokenKind::RightParen)?;
        Ok(Expr::new(
            self.origin_from(start),
            ExprKind::Call {
                name: Name::Parts(vec![name]),
                args,
                distinct: false,
                filter: None,
                nulls: NullTreatment::Unspecified,
                within_group: Vec::new(),
                scope: CallScope::Any,
            },
        ))
    }

    fn transform_error(&self, start: usize, made: &Expr) -> Option<Error> {
        let ExprKind::Call { name, args, .. } = &made.kind else {
            return None;
        };
        let name = name.parts()?.first()?.clone();
        let describe = |arg: &Expr| {
            if let ExprKind::Literal {
                value: Scalar::String(text, _),
            } = &arg.kind
            {
                return format!("'{text}'");
            }
            if let ExprKind::Literal { value } = &arg.kind {
                return value.sql();
            }
            if let ExprKind::Column {
                name: Name::Parts(parts),
                ..
            } = &arg.kind
            {
                return parts.join(".");
            }
            String::new()
        };
        let not_reference = |arg: &Expr| {
            (!matches!(arg.kind, ExprKind::Column { .. })).then(|| {
                self.built_error(
                    start,
                    Condition::InvalidSqlSyntaxInvalidColumnReference,
                    &[
                        ("transform", format!("`{}`", name.replace('`', "``"))),
                        ("expr", describe(arg)),
                    ],
                )
            })
        };
        match name.as_str() {
            "bucket" => {
                let first = args.first()?;
                let integral = matches!(
                    first.kind,
                    ExprKind::Literal {
                        value: Scalar::Integer(_) | Scalar::Short(_) | Scalar::Long(_)
                    }
                );
                if !integral {
                    return Some(self.built_error(
                        start,
                        Condition::LegacyErrorTemp0031,
                        &[("describe", describe(first))],
                    ));
                }
                args.iter().skip(1).find_map(not_reference)
            }
            "years" | "months" | "days" | "hours" if args.len() == 1 => {
                args.first().and_then(not_reference)
            }
            _ => None,
        }
    }

    fn constant_word(&self) -> bool {
        matches!(
            self.kind(),
            TokenKind::Keyword(Keyword::Null | Keyword::True | Keyword::False | Keyword::Interval)
        ) || (self.is_word_at(0) && self.is_string_at(1))
    }

    pub(crate) fn collation_name(&mut self) -> Result<String, Error> {
        let name = self.identifier()?;
        if !self.options().object_level_collations {
            return Err(refuse::bare(
                Condition::UnsupportedFeatureObjectLevelCollations,
                &[],
            ));
        }
        repark_types::Collation::from_name(&name).map(repark_types::Collation::name)
    }

    fn bucket_spec(&mut self, start: usize) -> Result<Expr, Error> {
        self.bump();
        self.bump();
        let names = self.identifier_list()?;
        let mut sort_columns = Vec::new();
        let mut descending = false;
        if self.is(Keyword::Sorted) && self.is_at(1, Keyword::By) {
            self.bump();
            self.bump();
            self.expect(TokenKind::LeftParen)?;
            loop {
                let sort_start = self.at;
                let sort_name = self.single_name()?;
                sort_columns.push(repark_plan_spec::SortItem {
                    origin: self.origin_from(sort_start),
                    value: column(self.origin_from(sort_start), vec![sort_name]),
                    direction: None,
                    nulls: None,
                });
                descending |= self.is(Keyword::Desc);
                let _ = self.eat_keyword(Keyword::Asc) || self.eat_keyword(Keyword::Desc);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
            self.expect(TokenKind::RightParen)?;
        }
        self.expect_keyword(Keyword::Into)?;
        let count_start = self.at;
        let count = self.integer_value()?;
        let count_origin = self.origin_from(count_start);
        self.expect_keyword(Keyword::Buckets)?;
        if descending {
            self.defer(self.built_error(
                start,
                Condition::LegacyOperationNotAllowed,
                &[(
                    "message",
                    "Column ordering must be ASC, was 'DESC'".to_string(),
                )],
            ));
        }
        let value = self.int_value(count_start, &count)?;
        let mut args = vec![Expr::new(
            count_origin,
            ExprKind::Literal {
                value: Scalar::Integer(value),
            },
        )];
        let origin = self.origin_from(start);
        args.extend(
            names
                .into_iter()
                .map(|name| column(origin.clone(), vec![name])),
        );
        Ok(Expr::new(
            origin,
            ExprKind::Call {
                name: Name::Parts(vec!["bucket".to_string()]),
                args,
                distinct: false,
                filter: None,
                nulls: NullTreatment::Unspecified,
                within_group: sort_columns,
                scope: CallScope::Any,
            },
        ))
    }
}
