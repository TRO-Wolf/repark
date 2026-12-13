use super::*;

impl Shape {
    pub(super) fn describe(
        &mut self,
        origin: &Origin,
        target: &DescribeTarget,
        extended: bool,
        json: bool,
    ) {
        match target {
            DescribeTarget::Table {
                name,
                partition,
                column,
            } => {
                if let Some(column) = column {
                    self.open("DescribeColumn", origin);
                    self.push(" ");
                    self.ident("UnresolvedTableOrView", name, " \"DESCRIBE TABLE\" true");
                    self.push(" ");
                    self.open("col", origin);
                    self.push(&format!(
                        " ({})) {extended})",
                        column
                            .iter()
                            .map(|part| quote(part))
                            .collect::<Vec<_>>()
                            .join(" ")
                    ));
                    return;
                }
                self.open(
                    if json {
                        "DescribeRelationJsonCommand"
                    } else {
                        "DescribeRelation"
                    },
                    origin,
                );
                self.push(" ");
                self.ident("UnresolvedTableOrView", name, " \"DESCRIBE TABLE\" true");
                self.push(&format!(" {} {extended})", partition_map(partition)));
            }
            DescribeTarget::Namespace { name } => {
                self.open("DescribeNamespace", origin);
                self.push(" ");
                self.ident("UnresolvedNamespace", name, " false");
                self.push(&format!(" {extended})"));
            }
            DescribeTarget::Function { name } => {
                self.open("DescribeFunction", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedFunctionName",
                    name,
                    " \"DESCRIBE FUNCTION\" false - -",
                );
                self.push(&format!(" {extended})"));
            }
            DescribeTarget::Query { query } => {
                self.open("DescribeQueryCommand", origin);
                let words = text_of(origin).to_uppercase();
                let mut words = words.split_whitespace();
                let first = words.next().unwrap_or("DESC").to_string();
                let word = if words.next() == Some("QUERY") {
                    "QUERY".to_string()
                } else {
                    first
                };
                self.push(&format!(
                    " {} ",
                    quote(&text_after(&word, origin).unwrap_or_else(|| text_of(&query.origin)))
                ));
                self.relation(query);
                self.push(")");
            }
        }
    }

    pub(super) fn namespace_or_current(&mut self, namespace: Option<&Name>) {
        match namespace {
            Some(name) => self.ident("UnresolvedNamespace", name, " false"),
            None => self.push("(CurrentNamespace)"),
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per SHOW subject of the shape table"
    )]
    pub(super) fn show(&mut self, origin: &Origin, what: &ShowWhat) {
        match what {
            ShowWhat::Tables {
                namespace,
                pattern,
                extended,
                partition,
            } => {
                if !partition.is_empty() {
                    self.open("ShowTablePartition", origin);
                    let mut names = namespace
                        .as_ref()
                        .and_then(|name| name.parts())
                        .map(<[String]>::to_vec)
                        .unwrap_or_default();
                    names.extend(pattern.iter().cloned());
                    self.push(&format!(
                        " (UnresolvedTable {} \"SHOW TABLE EXTENDED ... PARTITION ...\" false) ",
                        parts(&names)
                    ));
                    self.partition_spec(origin, partition);
                    self.push(")");
                    return;
                }
                self.open(
                    if *extended {
                        "ShowTablesExtended"
                    } else {
                        "ShowTables"
                    },
                    origin,
                );
                self.push(" ");
                self.namespace_or_current(namespace.as_ref());
                self.push(&format!(" {})", option(pattern.as_ref())));
            }
            ShowWhat::Views { namespace, pattern } => {
                self.open("ShowViews", origin);
                self.push(" ");
                self.namespace_or_current(namespace.as_ref());
                self.push(&format!(" {})", option(pattern.as_ref())));
            }
            ShowWhat::Namespaces { namespace, pattern } => {
                self.open("ShowNamespacesCommand", origin);
                self.push(" ");
                match namespace {
                    Some(name) => self.ident("UnresolvedNamespace", name, " false"),
                    None => self.push("(UnresolvedNamespace [] false)"),
                }
                self.push(&format!(" {})", option(pattern.as_ref())));
            }
            ShowWhat::Functions {
                namespace,
                pattern,
                scope,
            } => {
                self.open("ShowFunctions", origin);
                self.push(" ");
                self.namespace_or_current(namespace.as_ref());
                let (user, system) = match scope {
                    FunctionScope::All => (true, true),
                    FunctionScope::User => (true, false),
                    FunctionScope::System => (false, true),
                };
                self.push(&format!(" {user} {system} {})", option(pattern.as_ref())));
            }
            ShowWhat::Columns { table, namespace } => {
                self.open("ShowColumns", origin);
                self.push(" ");
                let joined = match (
                    namespace.as_ref().and_then(|name| name.parts()),
                    table.parts(),
                ) {
                    (Some(space), Some(names)) if names.len() == 1 => {
                        Name::Parts(space.iter().chain(names).cloned().collect())
                    }
                    _ => match table {
                        Name::Parts(names) => Name::Parts(names.clone()),
                        Name::Computed(_) => Name::Parts(Vec::new()),
                    },
                };
                let table = if table.parts().is_some() {
                    &joined
                } else {
                    table
                };
                self.ident("UnresolvedTableOrView", table, " \"SHOW COLUMNS\" true");
                match namespace.as_ref().and_then(|name| name.parts()) {
                    Some(names) => self.push(&format!(" {})", parts(names))),
                    None => self.push(" -)"),
                }
            }
            ShowWhat::TableProperties { table, key } => {
                self.open("ShowTableProperties", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedTableOrView",
                    table,
                    " \"SHOW TBLPROPERTIES\" true",
                );
                self.push(&format!(" {})", option(key.as_ref())));
            }
            ShowWhat::CreateTable { table, as_serde } => {
                self.open("ShowCreateTable", origin);
                self.push(" ");
                self.ident(
                    "UnresolvedTableOrView",
                    table,
                    " \"SHOW CREATE TABLE\" false",
                );
                self.push(&format!(" {as_serde})"));
            }
            ShowWhat::Partitions { table, partition } => {
                self.open("ShowPartitions", origin);
                self.push(" ");
                self.ident("UnresolvedTable", table, " \"SHOW PARTITIONS\" false");
                if partition.is_empty() {
                    self.push(" -)");
                } else {
                    self.push(" ");
                    self.partition_spec(origin, partition);
                    self.push(")");
                }
            }
            ShowWhat::Catalogs { pattern } => {
                self.open("ShowCatalogsCommand", origin);
                self.push(&format!(" {})", option(pattern.as_ref())));
            }
            ShowWhat::CurrentNamespace => {
                self.open("ShowCurrentNamespaceCommand", origin);
                self.push(")");
            }
            ShowWhat::CurrentCatalog => self.push("?current-catalog"),
        }
    }
}
