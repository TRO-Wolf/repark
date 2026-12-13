use repark_error::Error;
use repark_plan_spec::{Cte, Origin, Relation};

use crate::analyze::Binder;
use crate::relation::{From, Output, OutputItem};
use crate::rules::{Naming, RelationKind as Named};
use crate::scope::{Access, Entry, ScopeColumn, Sees};
use crate::unsupported::Unsupported;

const EXPANSIONS: usize = 4096;

pub(crate) fn entry_of(columns: &[OutputItem], qualifiers: Vec<Vec<String>>) -> Entry {
    Entry {
        qualifiers: qualifiers.into_iter().filter(|q| !q.is_empty()).collect(),
        columns: columns
            .iter()
            .map(|column| ScopeColumn {
                name: column.name.clone(),
                id: column.id,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
                access: Access::Visible,
            })
            .collect(),
        sees: Sees::ALL,
    }
}

impl Binder<'_> {
    fn rename(
        &self,
        entry: &mut Entry,
        kind: Named,
        alias: &str,
        names: &[String],
        origin: &Origin,
    ) -> Result<(), Error> {
        if names.is_empty() {
            return Ok(());
        }
        if names.len() != entry.columns.len() {
            let error = self.inputs.dialect.relations().renamed(
                kind,
                alias,
                entry.columns.len(),
                names.len(),
            );
            return Err(self.place(error, origin));
        }
        for (column, name) in entry.columns.iter_mut().zip(names) {
            column.name.clone_from(name);
        }
        Ok(())
    }

    fn expand(&mut self, origin: &Origin) -> Result<(), Error> {
        self.expansions = self.expansions.saturating_add(1);
        if self.expansions > EXPANSIONS {
            return Err(self.refuse(&Unsupported::Expansion, origin));
        }
        Ok(())
    }

    fn cte_body<'q>(&mut self, cte: &'q Cte, ctes: &[&'q Cte]) -> Result<Output, Error> {
        self.expand(&cte.origin)?;
        let output = self.query(&cte.query, ctes)?;
        let mut entry = entry_of(&output.columns, Vec::new());
        self.rename(
            &mut entry,
            Named::CommonTable,
            &cte.name,
            &cte.columns,
            &cte.origin,
        )?;
        let columns = output
            .columns
            .into_iter()
            .zip(&entry.columns)
            .map(|(column, renamed)| OutputItem {
                name: renamed.name.clone(),
                ..column
            })
            .collect();
        Ok(Output {
            plan: output.plan,
            columns,
        })
    }

    pub(crate) fn with<'q>(
        &mut self,
        input: &'q Relation,
        defined: &'q [Cte],
        ctes: &[&'q Cte],
    ) -> Result<Output, Error> {
        let mut visible = ctes.to_vec();
        let held = self.visible.len();
        let mut bound = Ok(());
        for cte in defined {
            bound = self.cte_body(cte, &visible).map(|_| ());
            if bound.is_err() {
                break;
            }
            visible.push(cte);
            self.visible.push(std::rc::Rc::new(cte.clone()));
        }
        let output = bound.and_then(|()| self.query(input, &visible));
        self.visible.truncate(held);
        output
    }

    pub(crate) fn derived<'q>(
        &mut self,
        body: &'q Relation,
        alias: Option<&String>,
        names: &[String],
        ctes: &[&'q Cte],
    ) -> Result<From, Error> {
        let output = self.query(body, ctes)?;
        let entry = self.derived_entry(&output.columns, alias, names, &body.origin)?;
        Ok(From {
            plan: output.plan,
            entries: vec![entry],
        })
    }

    pub(crate) fn derived_entry(
        &self,
        columns: &[OutputItem],
        alias: Option<&String>,
        names: &[String],
        origin: &Origin,
    ) -> Result<Entry, Error> {
        let qualifiers = self.inputs.dialect.names().qualifiers(Naming {
            kind: Named::Derived,
            name: &[],
            alias: alias.map(String::as_str),
        });
        let mut entry = entry_of(columns, qualifiers);
        let written = alias.map_or("", String::as_str);
        self.rename(&mut entry, Named::Derived, written, names, origin)?;
        Ok(entry)
    }

    pub(crate) fn common_table(
        &mut self,
        origin: &Origin,
        written: &str,
        at: usize,
        alias: Option<&String>,
        renames: &[String],
        ctes: &[&Cte],
    ) -> Result<From, Error> {
        let Some(&cte) = ctes.get(at) else {
            return Err(self.place(
                Error::internal("a common table expression vanished"),
                origin,
            ));
        };
        let later = self.visible.split_off(at.min(self.visible.len()));
        let output = self.cte_body(cte, ctes.get(..at).unwrap_or_default());
        self.visible.extend(later);
        let output = output?;
        let qualifiers = self.inputs.dialect.names().qualifiers(Naming {
            kind: Named::CommonTable,
            name: &[written.to_string()],
            alias: alias.map(String::as_str),
        });
        let mut entry = entry_of(&output.columns, qualifiers);
        let shown = alias.map_or(written, String::as_str);
        self.rename(&mut entry, Named::CommonTable, shown, renames, origin)?;
        Ok(From {
            plan: output.plan,
            entries: vec![entry],
        })
    }
}
