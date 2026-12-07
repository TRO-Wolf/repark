use repark_plan_spec::{
    AlterNamespaceAction, AlterTableAction, AlterViewAction, AnalyzeColumns, ColumnChange,
    ColumnDef, ColumnPosition, ConfigAction, CreateMode, DataAccess, DescribeTarget, DropObject,
    ExplainMode, Expr, ExprKind, FunctionBody, FunctionReturns, FunctionScope, Name, NullOrder,
    Origin, PartitionValue, Property, RefKind, RefreshTarget, SchemaBinding, ShowWhat,
    SortDirection, SqlBody, StatementKind, UseKind, ViewBody, ViewKind, WriteDistribution,
};
use repark_types::Scalar;

use super::plan::{spark_string, statement_text};
use super::shape::{Shape, quote, written};

mod alter;
mod show;
mod table;

fn list(items: &[String]) -> String {
    format!("[{}]", items.join(" "))
}

fn parts(names: &[String]) -> String {
    list(&names.iter().map(|name| quote(name)).collect::<Vec<_>>())
}

fn option(value: Option<&String>) -> String {
    value.map_or("-".to_string(), |value| quote(value))
}

fn text_after(word: &str, origin: &Origin) -> Option<String> {
    let text = statement_text();
    let stop = origin.span()?.stop;
    let lexed = repark_parser_spark::tokenize(&text);
    let tokens: Vec<_> = lexed.visible().copied().collect();
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate() {
        match token.kind {
            repark_parser_spark::TokenKind::LeftParen => depth += 1,
            repark_parser_spark::TokenKind::RightParen => depth = depth.saturating_sub(1),
            _ if depth == 0 && token.text(&text).eq_ignore_ascii_case(word) => {
                let next = tokens.get(index + 1)?;
                return Some(
                    text.chars()
                        .skip(next.span.start)
                        .take(stop + 1 - next.span.start)
                        .collect(),
                );
            }
            _ => {}
        }
    }
    None
}

fn text_of(origin: &Origin) -> String {
    let Some(span) = origin.span() else {
        return String::new();
    };
    statement_text()
        .chars()
        .skip(span.start)
        .take(span.stop + 1 - span.start)
        .collect()
}

fn property_value(property: &Property) -> String {
    match property.value.as_ref().map(|value| &value.kind) {
        Some(ExprKind::Literal {
            value: Scalar::String(text, _),
        }) => quote(text),
        Some(_) => "?".to_string(),
        None => "null".to_string(),
    }
}

fn map(pairs: &mut [(String, String)]) -> String {
    pairs.sort();
    let shown: Vec<String> = pairs
        .iter()
        .map(|(key, value)| format!("({} {value})", quote(key)))
        .collect();
    format!("{{{}}}", shown.join(" "))
}

fn properties(list: &[Property]) -> String {
    let mut pairs: Vec<(String, String)> = list
        .iter()
        .map(|property| (property.key.clone(), property_value(property)))
        .collect();
    map(&mut pairs)
}

fn partition_map(values: &[PartitionValue]) -> String {
    let mut pairs: Vec<(String, String)> = values
        .iter()
        .map(|value| {
            let shown = value.value.as_ref().map_or("-".to_string(), spark_string);
            (value.column.clone(), shown)
        })
        .collect();
    map(&mut pairs)
}

fn identity_name(name: &Name) -> Option<&[String]> {
    name.parts()
}

fn table_identifier(name: &Name) -> String {
    match identity_name(name) {
        Some([table]) => format!("(TableIdentifier {} - -)", quote(table)),
        Some([database, table]) => {
            format!("(TableIdentifier {} {} -)", quote(table), quote(database))
        }
        Some(other) => format!("(TableIdentifier ?{})", parts(other)),
        None => "(ident)".to_string(),
    }
}

fn function_identifier(name: &Name) -> String {
    match identity_name(name) {
        Some([function]) => format!("(FunctionIdentifier {} - -)", quote(function)),
        Some([database, function]) => format!(
            "(FunctionIdentifier {} {} -)",
            quote(function),
            quote(database)
        ),
        Some(other) => format!("(FunctionIdentifier ?{})", parts(other)),
        None => "(FunctionIdentifier \"__ident__\" - -)".to_string(),
    }
}

fn mode_flags(mode: &CreateMode) -> (bool, bool) {
    match mode {
        CreateMode::Create => (false, false),
        CreateMode::CreateIfNotExists => (true, false),
        CreateMode::Replace | CreateMode::CreateOrReplace => (false, true),
    }
}

fn binding(binding: Option<&SchemaBinding>, columns: bool) -> String {
    match binding {
        None | Some(SchemaBinding::Compensation) => "#SchemaCompensation$:\"COMPENSATION\"",
        Some(SchemaBinding::Binding) => "#SchemaBinding$:\"BINDING\"",
        Some(SchemaBinding::TypeEvolution) => "#SchemaTypeEvolution$:\"TYPE EVOLUTION\"",
        Some(SchemaBinding::Evolution) if columns => "#SchemaTypeEvolution$:\"TYPE EVOLUTION\"",
        Some(SchemaBinding::Evolution) => "#SchemaEvolution$:\"EVOLUTION\"",
    }
    .to_string()
}

fn literal_value(expr: &Expr) -> String {
    match &expr.kind {
        ExprKind::Literal { value } => {
            let (shown, data_type) = match value {
                Scalar::Integer(number) => (number.to_string(), "int"),
                Scalar::Long(number) => (number.to_string(), "bigint"),
                Scalar::Short(number) => (number.to_string(), "smallint"),
                Scalar::Byte(number) => (number.to_string(), "tinyint"),
                Scalar::Boolean(truth) => (truth.to_string(), "boolean"),
                Scalar::String(text, _) => (format!("#UTF8String:{}", quote(text)), "string"),
                other => (format!("?{}", other.sql()), "?"),
            };
            format!("(LiteralValue {shown} {})", quote(data_type))
        }
        ExprKind::Column { name, .. } => match name {
            Name::Parts(names) => format!("(FieldReference {})", parts(names)),
            Name::Computed(_) => "?".to_string(),
        },
        _ => "?".to_string(),
    }
}

fn transform(expr: &Expr) -> String {
    match &expr.kind {
        ExprKind::Column { .. } => format!("(IdentityTransform {})", literal_value(expr)),
        ExprKind::Call {
            args, within_group, ..
        } if !within_group.is_empty() => {
            let refs: Vec<String> = args.iter().skip(1).map(literal_value).collect();
            let sorted: Vec<String> = within_group
                .iter()
                .map(|item| literal_value(&item.value))
                .collect();
            let count = args.first().map_or("?".to_string(), literal_value);
            format!(
                "(SortedBucketTransform {count} {} {})",
                list(&refs),
                list(&sorted)
            )
        }
        ExprKind::Call { name, args, .. } => {
            let name = name
                .parts()
                .and_then(|names| names.first())
                .cloned()
                .unwrap_or_default();
            let single = |tag: &str| match args.as_slice() {
                [only] => format!("({tag} {})", literal_value(only)),
                _ => "?".to_string(),
            };
            match name.as_str() {
                "bucket" => {
                    let refs: Vec<String> = args.iter().skip(1).map(literal_value).collect();
                    let count = args
                        .first()
                        .map_or("?".to_string(), |first| match &first.kind {
                            ExprKind::Literal {
                                value: Scalar::Integer(number),
                            } => format!("(LiteralValue {number} \"int\")"),
                            _ => "?".to_string(),
                        });
                    format!("(BucketTransform {count} {})", list(&refs))
                }
                "years" => single("YearsTransform"),
                "months" => single("MonthsTransform"),
                "days" => single("DaysTransform"),
                "hours" => single("HoursTransform"),
                other => apply_transform(other, args),
            }
        }
        _ => "?".to_string(),
    }
}

fn apply_transform(name: &str, args: &[Expr]) -> String {
    let shown: Vec<String> = args.iter().map(literal_value).collect();
    format!("(ApplyTransform {} {})", quote(name), list(&shown))
}

fn iceberg_transform(expr: &Expr) -> String {
    match &expr.kind {
        ExprKind::Column { .. } => format!("(IdentityTransform {})", literal_value(expr)),
        ExprKind::Call { name, args, .. } => {
            let name = name
                .parts()
                .and_then(|names| names.first())
                .cloned()
                .unwrap_or_default();
            apply_transform(&name, args)
        }
        _ => "?".to_string(),
    }
}

fn iceberg_term(expr: &Expr) -> String {
    let reference = |expr: &Expr| match &expr.kind {
        ExprKind::Column {
            name: Name::Parts(names),
            ..
        } => format!("ref(name=\"{}\")", names.join(".")),
        _ => "?".to_string(),
    };
    let term = match &expr.kind {
        ExprKind::Column { .. } => {
            return format!("#NamedReference:{}", quote(&reference(expr)));
        }
        ExprKind::Call { name, args, .. } => {
            let name = name
                .parts()
                .and_then(|names| names.first())
                .map(|name| name.to_lowercase())
                .unwrap_or_default();
            let number = |index: usize| match args.get(index).map(|arg| &arg.kind) {
                Some(ExprKind::Literal {
                    value: Scalar::Integer(number),
                }) => number.to_string(),
                Some(ExprKind::Literal {
                    value: Scalar::Long(number),
                }) => number.to_string(),
                _ => "?".to_string(),
            };
            let literal_first = matches!(
                args.first().map(|arg| &arg.kind),
                Some(ExprKind::Literal { .. })
            );
            let (count, column) = if literal_first {
                (number(0), args.get(1))
            } else {
                (number(1), args.first())
            };
            match name.as_str() {
                "bucket" => format!(
                    "bucket[{count}]({})",
                    column.map(reference).unwrap_or_default()
                ),
                "truncate" => format!(
                    "truncate[{count}]({})",
                    column.map(reference).unwrap_or_default()
                ),
                "zorder" => {
                    let refs: Vec<String> = args.iter().map(reference).collect();
                    return format!("#Zorder:{}", quote(&refs.join(",")));
                }
                "years" | "year" => {
                    format!("year({})", args.first().map(reference).unwrap_or_default())
                }
                "months" | "month" => {
                    format!("month({})", args.first().map(reference).unwrap_or_default())
                }
                "days" | "day" | "date" => {
                    format!("day({})", args.first().map(reference).unwrap_or_default())
                }
                "hours" | "hour" | "date_hour" => {
                    format!("hour({})", args.first().map(reference).unwrap_or_default())
                }
                other => format!("?{other}"),
            }
        }
        _ => "?".to_string(),
    };
    format!("#UnboundTransform:{}", quote(&term))
}

impl Shape {
    fn ident(&mut self, tag: &str, name: &Name, rest: &str) {
        self.push(&format!("({tag} "));
        self.name_parts(name);
        self.push(rest);
        self.push(")");
    }

    fn name_parts(&mut self, name: &Name) {
        match name {
            Name::Parts(names) => self.push(&parts(names)),
            Name::Computed(expr) => {
                self.push("(ident ");
                self.expr(expr);
                self.push(")");
            }
        }
    }

    fn default_value(&mut self, value: &Expr, origin: &Origin) {
        self.open("DefaultValueExpression", origin);
        self.push(" ");
        self.expr(value);
        self.push(&format!(" {} -)", quote(&text_of(&value.origin))));
    }

    fn column_definition(&mut self, column: &ColumnDef) {
        self.open("ColumnDefinition", &column.origin);
        let name = column.name.last().cloned().unwrap_or_default();
        self.push(&format!(
            " {} {} {} {} ",
            quote(&name),
            quote(&written(&column.data_type)),
            column.nullable,
            option(column.comment.as_ref())
        ));
        match &column.default {
            Some(value) => {
                let origin = default_origin(value);
                self.default_value(value, &origin);
            }
            None => self.push("-"),
        }
        let generated = column
            .generated
            .as_ref()
            .map(|value| quote(&text_of(&value.origin)));
        self.push(&format!(
            " {} - #Metadata:\"{{}}\")",
            generated.unwrap_or_else(|| "-".to_string())
        ));
    }

    fn partition_spec(&mut self, origin: &Origin, values: &[PartitionValue]) {
        self.open("UnresolvedPartitionSpec", origin);
        self.push(&format!(" {} -)", partition_map(values)));
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per statement kind of the shape table"
    )]
    pub fn command(&mut self, origin: &Origin, kind: &StatementKind) {
        match kind {
            StatementKind::CreateTable { .. } => self.create_table(origin, kind),
            StatementKind::CreateView { .. } => self.create_view(origin, kind),
            StatementKind::Drop {
                object,
                name,
                if_exists,
            } => match object {
                DropObject::Table { purge } => {
                    self.open("DropTable", origin);
                    self.push(" ");
                    self.ident("UnresolvedIdentifier", name, " true");
                    self.push(&format!(" {if_exists} {purge})"));
                }
                DropObject::View => {
                    self.open("DropView", origin);
                    self.push(" ");
                    self.ident("UnresolvedIdentifier", name, " true");
                    self.push(&format!(" {if_exists})"));
                }
                DropObject::Namespace { cascade } => {
                    self.open("DropNamespace", origin);
                    self.push(" ");
                    self.ident("UnresolvedNamespace", name, " false");
                    self.push(&format!(" {if_exists} {cascade})"));
                }
                DropObject::Function { temporary: true } => {
                    self.open("DropFunctionCommand", origin);
                    self.push(&format!(" {} {if_exists} true)", function_identifier(name)));
                }
                DropObject::Function { temporary: false } => {
                    self.open("DropFunction", origin);
                    self.push(" ");
                    self.ident(
                        "UnresolvedFunctionName",
                        name,
                        " \"DROP FUNCTION\" true \"Please use fully qualified identifier to drop the persistent function.\" -",
                    );
                    self.push(&format!(" {if_exists})"));
                }
                DropObject::Variable => {
                    self.open("DropVariable", origin);
                    self.push(" ");
                    self.ident("UnresolvedIdentifier", name, " false");
                    self.push(&format!(" {if_exists})"));
                }
            },
            StatementKind::CreateNamespace {
                name,
                if_not_exists,
                comment,
                location,
                properties: props,
            } => {
                self.open("CreateNamespace", origin);
                self.push(" ");
                self.ident("UnresolvedNamespace", name, " false");
                let mut pairs: Vec<(String, String)> = props
                    .iter()
                    .map(|property| (property.key.clone(), property_value(property)))
                    .collect();
                if let Some(comment) = comment {
                    pairs.retain(|(key, _)| key != "comment");
                    pairs.push(("comment".to_string(), quote(comment)));
                }
                if let Some(location) = location {
                    pairs.retain(|(key, _)| key != "location");
                    pairs.push(("location".to_string(), quote(location)));
                }
                self.push(&format!(" {if_not_exists} {})", map(&mut pairs)));
            }
            StatementKind::Use {
                kind: use_kind,
                name,
            } => match use_kind {
                UseKind::Any => {
                    self.open("SetCatalogAndNamespace", origin);
                    self.push(" ");
                    self.ident("UnresolvedNamespace", name, " false");
                    self.push(")");
                }
                UseKind::Namespace => {
                    self.open("SetNamespaceCommand", origin);
                    self.push(" ");
                    self.name_parts(name);
                    self.push(")");
                }
                UseKind::Catalog => {
                    self.open("SetCatalogCommand", origin);
                    match name {
                        Name::Parts(names) => self.push(&format!(" {})", option(names.first()))),
                        Name::Computed(_) => self.push(" \"__ident__\")"),
                    }
                }
            },
            StatementKind::SetConfig { action } => {
                self.open("SetCommand", origin);
                match action {
                    ConfigAction::List { verbose: false } => self.push(" -)"),
                    ConfigAction::List { verbose: true } => self.push(" (Tuple2 \"-v\" -))"),
                    ConfigAction::Get { key } => self.push(&format!(" (Tuple2 {} -))", quote(key))),
                    ConfigAction::Assign { key, value } => {
                        self.push(&format!(" (Tuple2 {} {}))", quote(key), quote(value)));
                    }
                }
            }
            StatementKind::Reset { key } => {
                self.open("ResetCommand", origin);
                self.push(&format!(" {})", option(key.as_ref())));
            }
            StatementKind::Explain { mode, statement } => {
                self.open("ExplainCommand", origin);
                self.push(" ");
                super::plan::statement_into(self, statement);
                let mode = match mode {
                    ExplainMode::Simple => "SimpleMode",
                    ExplainMode::Extended => "ExtendedMode",
                    ExplainMode::Codegen => "CodegenMode",
                    ExplainMode::Cost => "CostMode",
                    ExplainMode::Formatted => "FormattedMode",
                };
                self.push(&format!(" ({mode}))"));
            }
            StatementKind::Call { procedure, args } => {
                self.open("Call", origin);
                self.push(" ");
                self.ident("UnresolvedProcedure", procedure, "");
                self.push(" [");
                for (index, arg) in args.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.expr(arg);
                }
                self.push("] true)");
            }
            StatementKind::Cache {
                name,
                lazy,
                options,
                query,
            } => match query {
                None => {
                    self.open("CacheTable", origin);
                    self.push(" ");
                    self.open("table", &name_origin(origin, name));
                    self.push(" ");
                    self.name(name);
                    self.push(") ");
                    match name {
                        Name::Parts(names) => self.push(&parts(names)),
                        Name::Computed(_) => self.push("[\"__ident__\"]"),
                    }
                    self.push(&format!(" {lazy} {} false)", properties(options)));
                }
                Some(query) => {
                    self.open("CacheTableAsSelect", origin);
                    let shown = match name {
                        Name::Parts(names) => names.last().cloned().unwrap_or_default(),
                        Name::Computed(_) => "__ident__".to_string(),
                    };
                    self.push(&format!(" {} ", quote(&shown)));
                    self.relation(query);
                    self.push(&format!(
                        " {} {lazy} {} false [])",
                        quote(&text_after("AS", origin).unwrap_or_else(|| text_of(&query.origin))),
                        properties(options)
                    ));
                }
            },
            StatementKind::Uncache { name, if_exists } => {
                self.open("UncacheTable", origin);
                self.push(" ");
                self.open("table", &name_origin(origin, name));
                self.push(" ");
                self.name(name);
                self.push(&format!(") {if_exists} false)"));
            }
            StatementKind::ClearCache {} => {
                self.open("ClearCacheCommand", origin);
                self.push(")");
            }
            StatementKind::Refresh { target } => match target {
                RefreshTarget::Table { name } => {
                    self.open("RefreshTable", origin);
                    self.push(" ");
                    self.ident("UnresolvedTableOrView", name, " \"REFRESH TABLE\" true");
                    self.push(")");
                }
                RefreshTarget::Function { name } => {
                    self.open("RefreshFunction", origin);
                    self.push(" ");
                    self.ident(
                        "UnresolvedFunctionName",
                        name,
                        " \"REFRESH FUNCTION\" true - -",
                    );
                    self.push(")");
                }
                RefreshTarget::Path { path } => {
                    self.open("RefreshResource", origin);
                    self.push(&format!(" {})", quote(path)));
                }
            },
            StatementKind::Truncate { name, partition } => {
                self.open(
                    if partition.is_empty() {
                        "TruncateTable"
                    } else {
                        "TruncatePartition"
                    },
                    origin,
                );
                self.push(" ");
                self.ident("UnresolvedTable", name, " \"TRUNCATE TABLE\" false");
                if partition.is_empty() {
                    self.push(")");
                } else {
                    self.push(" ");
                    self.partition_spec(origin, partition);
                    self.push(")");
                }
            }
            StatementKind::Repair { name, add, drop } => {
                self.open("RepairTable", origin);
                self.push(" ");
                let written = text_of(origin).to_uppercase();
                let command = ["ADD", "DROP", "SYNC"]
                    .iter()
                    .find(|word| written.contains(&format!("{word} PARTITIONS")))
                    .map_or("MSCK REPAIR TABLE".to_string(), |word| {
                        format!("MSCK REPAIR TABLE ... {word} PARTITIONS")
                    });
                self.ident(
                    "UnresolvedTable",
                    name,
                    &format!(" {} false", quote(&command)),
                );
                self.push(&format!(" {add} {drop})"));
            }
            StatementKind::Analyze {
                name,
                partition,
                columns,
                no_scan,
            } => match columns {
                AnalyzeColumns::Absent => {
                    self.open("AnalyzeTable", origin);
                    self.push(" ");
                    self.ident("UnresolvedTableOrView", name, " \"ANALYZE TABLE\" false");
                    self.push(&format!(" {} {no_scan})", partition_map(partition)));
                }
                AnalyzeColumns::All => {
                    self.open("AnalyzeColumn", origin);
                    self.push(" ");
                    self.ident(
                        "UnresolvedTableOrView",
                        name,
                        " \"ANALYZE TABLE ... FOR ALL COLUMNS\" true",
                    );
                    self.push(" - true)");
                }
                AnalyzeColumns::Named { columns } => {
                    self.open("AnalyzeColumn", origin);
                    self.push(" ");
                    self.ident(
                        "UnresolvedTableOrView",
                        name,
                        " \"ANALYZE TABLE ... FOR COLUMNS ...\" true",
                    );
                    let shown: Vec<String> = columns
                        .iter()
                        .map(|names| quote(&names.join(".")))
                        .collect();
                    self.push(&format!(" {} false)", list(&shown)));
                }
            },
            StatementKind::Describe {
                target,
                extended,
                json,
            } => self.describe(origin, target, *extended, *json),
            StatementKind::Show { what } => self.show(origin, what),
            StatementKind::AlterTable { name, action } => self.alter_table(origin, name, action),
            StatementKind::AlterView { name, action } => self.alter_view(origin, name, action),
            StatementKind::AlterNamespace { name, action } => {
                let (tag, rest) = match action {
                    AlterNamespaceAction::SetProperties { properties: props } => {
                        ("SetNamespaceProperties", format!(" {}", properties(props)))
                    }
                    AlterNamespaceAction::UnsetProperties { keys, .. } => {
                        let shown: Vec<String> = keys.iter().map(|key| quote(key)).collect();
                        (
                            "UnsetNamespacePropertiesCommand",
                            format!(" {}", list(&shown)),
                        )
                    }
                    AlterNamespaceAction::SetLocation { location } => {
                        ("SetNamespaceLocation", format!(" {}", quote(location)))
                    }
                    AlterNamespaceAction::Comment { comment } => (
                        "CommentOnNamespace",
                        format!(" {}", quote(comment.as_deref().unwrap_or_default())),
                    ),
                };
                self.open(tag, origin);
                self.push(" ");
                self.ident("UnresolvedNamespace", name, " false");
                self.push(&format!("{rest})"));
            }
            StatementKind::CreateFunction {
                name,
                temporary,
                mode,
                body,
            } => self.sql_function(origin, name, *temporary, mode, body),
            StatementKind::CreateVariable {
                names,
                data_type,
                default,
                replace,
            } => {
                self.open("CreateVariable", origin);
                self.push(" [");
                for (index, name) in names.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.ident("UnresolvedIdentifier", name, " false");
                }
                self.push("] ");
                match (default, data_type) {
                    (None, Some(data_type)) => {
                        self.open("DefaultValueExpression", origin);
                        self.push(" ");
                        self.open("lit", origin);
                        let shown = written(data_type);
                        self.push(&format!(
                            " {} {})",
                            quote(&shown),
                            quote(&format!("CAST(NULL AS {})", shown.to_uppercase()))
                        ));
                        self.push(" \"null\" -)");
                    }
                    (Some(value), typed) => {
                        let outer = if typed.is_some() {
                            origin.clone()
                        } else {
                            default_origin(value)
                        };
                        self.open("DefaultValueExpression", &outer);
                        self.push(" ");
                        if let Some(data_type) = typed {
                            self.open("cast", origin);
                            self.push(&format!(" {} default ", quote(&written(data_type))));
                            self.expr(value);
                            self.push(")");
                        } else {
                            self.expr(value);
                        }
                        self.push(&format!(" {} -)", quote(&text_of(&value.origin))));
                    }
                    (None, None) => self.push("?"),
                }
                self.push(&format!(" {replace})"));
            }
            StatementKind::SetVariable { targets, source } => {
                self.open("SetVariable", origin);
                self.push(" [");
                for (index, target) in targets.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.open("col", origin);
                    self.push(" ");
                    self.name(target);
                    self.push(")");
                }
                self.push("] ");
                self.relation(source);
                self.push(")");
            }
            StatementKind::ExecuteImmediate { query, into, args } => {
                self.push("(UnresolvedExecuteImmediate ");
                self.expr(query);
                self.push(" [");
                for (index, arg) in args.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.expr(arg);
                }
                self.push("] [");
                for (index, target) in into.iter().enumerate() {
                    if index > 0 {
                        self.push(" ");
                    }
                    self.open_loose("col");
                    self.push(" ");
                    self.name(target);
                    self.push(")");
                }
                self.push("])");
            }
            other => self.push(&format!("?{other:?}").chars().take(30).collect::<String>()),
        }
    }
}

fn column_position(position: &ColumnPosition) -> String {
    match position {
        ColumnPosition::First => "#First:\"FIRST\")".to_string(),
        ColumnPosition::After { column } => {
            format!("#After:{})", quote(&format!("AFTER {column}")))
        }
    }
}

impl Shape {
    fn position(&mut self, origin: &Origin, position: &ColumnPosition) {
        self.open("UnresolvedFieldPosition", origin);
        self.push(" ");
        self.push(&column_position(position));
    }
}

fn command_word(origin: &Origin, plural: &str, single: &str) -> String {
    let text = text_of(origin).to_uppercase();
    let squeezed: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if squeezed.contains(" COLUMNS") || squeezed.contains(" CHANGE ") {
        plural.to_string()
    } else {
        single.to_string()
    }
}

fn default_origin(value: &Expr) -> Origin {
    let Some(span) = value.origin.span() else {
        return value.origin.clone();
    };
    let text: Vec<char> = statement_text().chars().collect();
    let mut at = span.start;
    while at > 0 && text.get(at - 1).is_some_and(|c| c.is_whitespace()) {
        at -= 1;
    }
    while at > 0
        && text
            .get(at - 1)
            .is_some_and(|c| c.is_alphanumeric() || *c == '=')
    {
        at -= 1;
        if text.get(at) == Some(&'=') {
            break;
        }
    }
    let mut moved = span;
    let before: String = text[..at].iter().collect();
    moved.line = 1 + before.matches('\n').count();
    moved.column = at - before.rfind('\n').map_or(0, |found| found + 1);
    moved.start = at;
    Origin::Text(moved)
}

fn name_origin(origin: &Origin, name: &Name) -> Origin {
    let Some(names) = name.parts() else {
        return origin.clone();
    };
    let text = statement_text();
    let lexed = repark_parser_spark::tokenize(&text);
    let tokens: Vec<_> = lexed.visible().copied().collect();
    let words: Vec<String> = tokens
        .iter()
        .map(|token| {
            if token.kind == repark_parser_spark::TokenKind::BackQuoted {
                repark_parser_spark::identifier_value(token.text(&text))
            } else {
                token.text(&text).to_string()
            }
        })
        .collect();
    let width = names.len() * 2 - 1;
    for start in 0..tokens.len() {
        let matches = names.iter().enumerate().all(|(index, part)| {
            words
                .get(start + index * 2)
                .is_some_and(|word| word == part)
                && (index + 1 == names.len()
                    || words
                        .get(start + index * 2 + 1)
                        .is_some_and(|dot| dot == "."))
        });
        if matches
            && start > 0
            && words.get(start - 1).is_some_and(|word| {
                let upper = word.to_uppercase();
                upper == "TABLE" || upper == "EXISTS"
            })
        {
            let first = tokens[start].span;
            let last = tokens[start + width - 1].span;
            return Origin::Text(repark_error::Span {
                start: first.start,
                stop: last.stop,
                line: first.line,
                column: first.column,
            });
        }
    }
    origin.clone()
}
