use super::*;

impl Shape {
    pub(super) fn table_spec(&mut self, origin: &Origin, kind: &StatementKind) {
        let StatementKind::CreateTable {
            provider,
            options,
            properties: props,
            location,
            comment,
            collation,
            external,
            ..
        } = kind
        else {
            return;
        };
        self.open("UnresolvedTableSpec", origin);
        let mut location = location.clone();
        let kept: Vec<&Property> = options
            .iter()
            .filter(|property| {
                if property.key.eq_ignore_ascii_case("path") {
                    if let Some(Expr {
                        kind:
                            ExprKind::Literal {
                                value: Scalar::String(text, _),
                            },
                        ..
                    }) = &property.value
                    {
                        location = Some(text.clone());
                    }
                    return false;
                }
                true
            })
            .collect();
        self.push(&format!(
            " {} {} ",
            properties(props),
            option(provider.as_ref())
        ));
        self.open("OptionList", origin);
        self.push(" [");
        for (index, property) in kept.iter().enumerate() {
            if index > 0 {
                self.push(" ");
            }
            self.push(&format!("(Tuple2 {} ", quote(&property.key)));
            match &property.value {
                Some(value) => self.expr(value),
                None => self.push("null"),
            }
            self.push(")");
        }
        self.push(&format!(
            "]) {} {} {} - {external} [])",
            option(location.as_ref()),
            option(comment.as_ref()),
            option(collation.as_ref())
        ));
    }

    pub(super) fn transforms(&mut self, kind: &StatementKind) {
        let StatementKind::CreateTable {
            partition_by,
            cluster_by,
            ..
        } = kind
        else {
            return;
        };
        let mut shown: Vec<String> = partition_by.iter().map(transform).collect();
        if !cluster_by.is_empty() {
            let refs: Vec<String> = cluster_by
                .iter()
                .map(|names| format!("(FieldReference {})", parts(names)))
                .collect();
            shown.push(format!("(ClusterByTransform {})", list(&refs)));
        }
        self.push(&list(&shown));
    }

    pub(super) fn create_table(&mut self, origin: &Origin, kind: &StatementKind) {
        let StatementKind::CreateTable {
            name,
            mode,
            columns,
            query,
            like,
            ..
        } = kind
        else {
            return;
        };
        if let Some(source) = like {
            self.open("CreateTableLikeCommand", origin);
            let StatementKind::CreateTable {
                provider,
                properties: props,
                location,
                ..
            } = kind
            else {
                return;
            };
            self.push(&format!(
                " {} {} (CatalogStorageFormat {} - - - false {{}}) {} {} {})",
                table_identifier(name),
                table_identifier(source),
                location
                    .as_ref()
                    .map_or("-".to_string(), |path| format!("#URI:{}", quote(path))),
                option(provider.as_ref()),
                properties(props),
                matches!(mode, CreateMode::CreateIfNotExists)
            ));
            return;
        }
        let replace = matches!(mode, CreateMode::Replace | CreateMode::CreateOrReplace);
        let tag = match (replace, query.is_some()) {
            (false, false) => "CreateTable",
            (false, true) => "CreateTableAsSelect",
            (true, false) => "ReplaceTable",
            (true, true) => "ReplaceTableAsSelect",
        };
        self.open(tag, origin);
        self.push(" ");
        self.ident("UnresolvedIdentifier", name, " false");
        if query.is_none() {
            self.push(" [");
            for (index, column) in columns.iter().enumerate() {
                if index > 0 {
                    self.push(" ");
                }
                self.column_definition(column);
            }
            self.push("]");
        }
        self.push(" ");
        self.transforms(kind);
        if let Some(query) = query {
            self.push(" ");
            self.relation(query);
        }
        self.push(" ");
        self.table_spec(origin, kind);
        let flag = matches!(
            mode,
            CreateMode::CreateIfNotExists | CreateMode::CreateOrReplace
        );
        if query.is_some() {
            self.push(&format!(" {{}} {flag} false)"));
        } else {
            self.push(&format!(" {flag})"));
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "the three view shapes of the shape table"
    )]
    pub(super) fn create_view(&mut self, origin: &Origin, kind: &StatementKind) {
        let StatementKind::CreateView {
            name,
            kind: view_kind,
            mode,
            columns,
            comment,
            properties: props,
            binding: written_binding,
            collation,
            body,
        } = kind
        else {
            return;
        };
        let (allow, replace) = mode_flags(mode);
        match body {
            ViewBody::Source {
                provider,
                options,
                columns: schema,
            } => {
                self.open("CreateTempViewUsing", origin);
                let schema = if schema.is_empty() {
                    "-".to_string()
                } else {
                    let fields: Vec<String> = schema
                        .iter()
                        .map(|column| {
                            format!(
                                "{}:{}{}",
                                quote(column.name.last().map_or("", String::as_str)),
                                written(&column.data_type),
                                if column.nullable { "" } else { " not null" }
                            )
                        })
                        .collect();
                    quote(&format!("struct<{}>", fields.join(",")))
                };
                let global = matches!(view_kind, ViewKind::GlobalTemporary);
                self.push(&format!(
                    " {} {schema} {replace} {global} {} {})",
                    table_identifier(name),
                    quote(provider),
                    properties(options)
                ));
            }
            ViewBody::Query { query } => {
                let column_pairs: Vec<String> = columns
                    .iter()
                    .map(|column| {
                        format!(
                            "(Tuple2 {} {})",
                            quote(&column.name),
                            option(column.comment.as_ref())
                        )
                    })
                    .collect();
                let original =
                    quote(&text_after("AS", origin).unwrap_or_else(|| text_of(&query.origin)));
                if matches!(view_kind, ViewKind::Persistent) {
                    self.open("CreateView", origin);
                    self.push(" ");
                    self.ident("UnresolvedIdentifier", name, " false");
                    self.push(&format!(
                        " {} {} {} {} {original} ",
                        list(&column_pairs),
                        option(comment.as_ref()),
                        option(collation.as_ref()),
                        properties(props)
                    ));
                    self.relation(query);
                    self.push(&format!(
                        " {allow} {replace} {})",
                        binding(written_binding.as_ref(), !columns.is_empty())
                    ));
                } else {
                    self.open("CreateViewCommand", origin);
                    let identifier = match name {
                        Name::Computed(expr) => {
                            let mut inner = Shape::default();
                            inner.expr(expr);
                            self.spans.extend(inner.spans);
                            format!("(ident {})", inner.text)
                        }
                        Name::Parts(_) => table_identifier(name),
                    };
                    self.push(&format!(
                        " {identifier} {} {} {} {} {original} ",
                        list(&column_pairs),
                        option(comment.as_ref()),
                        option(collation.as_ref()),
                        properties(props)
                    ));
                    self.relation(query);
                    let view_type = if matches!(view_kind, ViewKind::GlobalTemporary) {
                        "#GlobalTempView$:\"GlobalTempView\""
                    } else {
                        "#LocalTempView$:\"LocalTempView\""
                    };
                    self.push(&format!(
                        " {allow} {replace} {view_type} #SchemaUnsupported$:\"UNSUPPORTED\" false [])"
                    ));
                }
            }
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "the four function shapes of the shape table"
    )]
    pub(super) fn sql_function(
        &mut self,
        origin: &Origin,
        name: &Name,
        temporary: bool,
        mode: &CreateMode,
        body: &FunctionBody,
    ) {
        let (allow, replace) = match mode {
            CreateMode::Create => (false, false),
            CreateMode::CreateIfNotExists => (true, false),
            CreateMode::Replace | CreateMode::CreateOrReplace => (false, true),
        };
        match body {
            FunctionBody::Class {
                class_name,
                resources,
            } => {
                let shown: Vec<String> = resources
                    .iter()
                    .map(|resource| {
                        format!(
                            "(FunctionResource #FunctionResourceType:{} {})",
                            quote(&resource.kind.to_lowercase()),
                            quote(&resource.uri)
                        )
                    })
                    .collect();
                if temporary {
                    self.open("CreateFunctionCommand", origin);
                    self.push(&format!(
                        " {} {} {} true {allow} {replace})",
                        function_identifier(name),
                        quote(class_name),
                        list(&shown)
                    ));
                } else {
                    self.open("CreateFunction", origin);
                    self.push(" ");
                    self.ident("UnresolvedIdentifier", name, " false");
                    self.push(&format!(
                        " {} {} {allow} {replace})",
                        quote(class_name),
                        list(&shown)
                    ));
                }
            }
            FunctionBody::Sql {
                params,
                returns,
                body,
                deterministic,
                comment,
                access,
            } => {
                let params_text = match (params.first(), params.last()) {
                    (Some(first), Some(last)) => match (first.origin.span(), last.origin.span()) {
                        (Some(from), Some(to)) => quote(
                            &statement_text()
                                .chars()
                                .skip(from.start)
                                .take(to.stop + 1 - from.start)
                                .collect::<String>(),
                        ),
                        _ => "?".to_string(),
                    },
                    _ => "-".to_string(),
                };
                let (returns_text, table) = match returns {
                    None => ("\"\"".to_string(), false),
                    Some(FunctionReturns::Scalar { data_type }) => {
                        (format!("(type {})", quote(&written(data_type))), false)
                    }
                    Some(FunctionReturns::Table { columns }) if columns.is_empty() => {
                        ("\"TABLE\"".to_string(), true)
                    }
                    Some(FunctionReturns::Table { columns }) => {
                        let fields: Vec<String> = columns
                            .iter()
                            .map(|column| {
                                format!(
                                    "{}:{}{}",
                                    quote(column.name.last().map_or("", String::as_str)),
                                    written(&column.data_type),
                                    if column.nullable { "" } else { " not null" }
                                )
                            })
                            .collect();
                        (
                            format!(
                                "(schema {})",
                                quote(&format!("struct<{}>", fields.join(",")))
                            ),
                            true,
                        )
                    }
                };
                let body_text = text_after("RETURN", origin);
                let (expr_text, query_text) = match body {
                    SqlBody::Expression { value } => (
                        quote(&body_text.unwrap_or_else(|| text_of(&value.origin))),
                        "-".to_string(),
                    ),
                    SqlBody::Query { query } => (
                        "-".to_string(),
                        quote(&body_text.unwrap_or_else(|| text_of(&query.origin))),
                    ),
                };
                let deterministic =
                    deterministic.map_or("-".to_string(), |value| value.to_string());
                let contains = access.as_ref().map_or("-".to_string(), |access| {
                    matches!(access, DataAccess::ContainsSql).to_string()
                });
                let common = format!(
                    " {params_text} {returns_text} {expr_text} {query_text} {} {deterministic} {contains}",
                    option(comment.as_ref())
                );
                let rest = format!("{common} (LanguageSQL) {table}");
                if temporary {
                    self.open("CreateSQLFunctionCommand", origin);
                    self.push(&format!(
                        " {}{common} {table} true {allow} {replace})",
                        function_identifier(name)
                    ));
                } else {
                    self.open("CreateUserDefinedFunction", origin);
                    self.push(" ");
                    self.ident("UnresolvedIdentifier", name, " false");
                    self.push(&format!("{rest} {allow} {replace})"));
                }
            }
            FunctionBody::Code { .. } => self.push("?code"),
        }
    }
}
