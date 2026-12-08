use repark_plan_logical::CatalogRef;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Identifier {
    pub namespace: Vec<String>,
    pub name: String,
}

impl Identifier {
    #[must_use]
    pub fn new(namespace: &[&str], name: &str) -> Identifier {
        Identifier {
            namespace: namespace.iter().map(|part| (*part).to_string()).collect(),
            name: name.to_string(),
        }
    }

    #[must_use]
    pub fn of(parts: &[String]) -> Option<Identifier> {
        let (name, namespace) = parts.split_last()?;
        Some(Identifier {
            namespace: namespace.to_vec(),
            name: name.clone(),
        })
    }

    #[must_use]
    pub fn parts(&self) -> Vec<String> {
        let mut parts = self.namespace.clone();
        parts.push(self.name.clone());
        parts
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelationName {
    pub catalog: CatalogRef,
    pub identifier: Identifier,
}

impl RelationName {
    #[must_use]
    pub fn named(catalog: &str, namespace: &[&str], name: &str) -> RelationName {
        RelationName {
            catalog: CatalogRef::Named(catalog.to_string()),
            identifier: Identifier::new(namespace, name),
        }
    }

    #[must_use]
    pub fn session(namespace: &[&str], name: &str) -> RelationName {
        RelationName {
            catalog: CatalogRef::Session,
            identifier: Identifier::new(namespace, name),
        }
    }

    #[must_use]
    pub fn parts(&self) -> Vec<String> {
        let mut parts = match &self.catalog {
            CatalogRef::Named(catalog) => vec![catalog.clone()],
            CatalogRef::Session => Vec::new(),
        };
        parts.extend(self.identifier.parts());
        parts
    }

    #[must_use]
    pub fn quoted(&self) -> String {
        quoted(&self.parts())
    }
}

#[must_use]
pub fn quoted(parts: &[String]) -> String {
    let quoted: Vec<String> = parts
        .iter()
        .map(|part| format!("`{}`", part.replace('`', "``")))
        .collect();
    quoted.join(".")
}
