use repark_plan_spec::{
    ExprKind, Origin, Relation, RelationKind, Statement, TimeTravel, Visit, Walk,
};

#[derive(Clone, Debug, PartialEq)]
pub struct Written {
    pub parts: Vec<String>,
    pub origin: Origin,
    pub travel: bool,
    pub time_travel: Option<TimeTravel>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Refers {
    pub relations: Vec<Written>,
    pub functions: Vec<Written>,
}

fn note(refers: &mut Refers, visit: Visit<'_>) {
    match visit {
        Visit::Relation(relation) => {
            if let RelationKind::Table {
                name, time_travel, ..
            } = &relation.kind
                && let Some(parts) = name.parts()
            {
                refers.relations.push(Written {
                    parts: parts.to_vec(),
                    origin: relation.origin.clone(),
                    travel: time_travel.is_some(),
                    time_travel: time_travel.clone(),
                });
            }
        }
        Visit::Expr(expr) => {
            if let ExprKind::Call { name, .. } = &expr.kind
                && let Some(parts) = name.parts()
            {
                refers.functions.push(Written {
                    parts: parts.to_vec(),
                    origin: expr.origin.clone(),
                    travel: false,
                    time_travel: None,
                });
            }
        }
        Visit::Statement(_)
        | Visit::SortItem(_)
        | Visit::Assignment(_)
        | Visit::MergeClause(_)
        | Visit::ColumnDef(_)
        | Visit::Cte(_)
        | Visit::NamedWindow(_) => {}
    }
}

#[must_use]
pub fn refers(statement: &Statement) -> Refers {
    let mut found = Refers::default();
    statement.walk(&mut |visit| note(&mut found, visit));
    found
}

#[must_use]
pub fn refers_in(relation: &Relation) -> Refers {
    let mut found = Refers::default();
    relation.walk(&mut |visit| note(&mut found, visit));
    found
}
