use iceberg::{Error, ErrorKind, NamespaceIdent, TableIdent};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServiceNames {
    Glue,
    S3Tables,
}

impl ServiceNames {
    pub(crate) fn absent_table(self, table: &TableIdent) -> Option<Error> {
        (table.namespace().len() != 1).then(|| {
            Error::new(
                ErrorKind::TableNotFound,
                format!("Invalid table identifier: {}", dotted(table)),
            )
        })
    }

    pub(crate) fn absent_namespace(self, namespace: &NamespaceIdent) -> Option<Error> {
        (self == Self::S3Tables && namespace.len() != 1).then(|| {
            Error::new(
                ErrorKind::NamespaceNotFound,
                format!("No such namespace: {namespace:?}"),
            )
        })
    }

    pub(crate) fn nested_namespace(self, namespace: &NamespaceIdent) -> Option<Error> {
        (self == Self::S3Tables && namespace.len() != 1).then(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Invalid namespace name: {namespace:?}, hierarchical namespaces are not \
                     supported"
                ),
            )
        })
    }
}

fn dotted(table: &TableIdent) -> String {
    table
        .namespace()
        .iter()
        .map(String::as_str)
        .chain(std::iter::once(table.name()))
        .collect::<Vec<_>>()
        .join(".")
}
