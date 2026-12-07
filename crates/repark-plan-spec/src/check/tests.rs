use super::check;
use crate::clause::{Assignment, MergeAction, MergeClause, MergeWhen};
use crate::ddl::{AlterTableAction, CreateMode, RefKind};
use crate::expr::Expr;
use crate::name::Name;
use crate::origin::Origin;
use crate::relation::{Relation, RelationKind, SetOp};
use crate::statement::{Statement, StatementKind};

fn at() -> Origin {
    Origin::text(0, 0, 1, 0)
}

fn table() -> Relation {
    Relation::table(at(), &["t"])
}

fn merge(clauses: Vec<MergeClause>) -> Statement {
    Statement::merge(at(), table(), table(), Expr::int(at(), 1), clauses)
}

#[test]
fn a_merge_needs_a_clause_its_actions_fit() {
    assert!(check(&merge(Vec::new())).is_err());
    let insert_on_match = MergeClause::new(at(), MergeWhen::Matched, None, MergeAction::InsertAll);
    assert!(check(&merge(vec![insert_on_match])).is_err());
    let delete = MergeClause::new(
        at(),
        MergeWhen::NotMatchedBySource,
        None,
        MergeAction::Delete,
    );
    assert!(check(&merge(vec![delete])).is_ok());
}

#[test]
fn values_rows_share_a_width() {
    let row = |n: usize| {
        (0..n)
            .map(|i| Expr::int(at(), i32::try_from(i).unwrap_or(0)))
            .collect()
    };
    assert!(check(&Relation::values(at(), vec![row(2), row(3)], &[])).is_err());
    assert!(check(&Relation::values(at(), vec![row(2), row(2)], &["a"])).is_err());
    assert!(check(&Relation::values(at(), vec![row(2), row(2)], &["a", "b"])).is_ok());
    assert!(check(&Relation::values(at(), Vec::new(), &[])).is_err());
}

#[test]
fn a_defect_deep_inside_is_found() {
    let empty_name = Expr::new(
        at(),
        crate::expr::ExprKind::Column {
            name: Name::Parts(Vec::new()),
            plan_id: None,
            metadata: false,
        },
    );
    let query = Relation::project(
        at(),
        table(),
        vec![Expr::exists(
            at(),
            Relation::project(at(), table(), vec![empty_name]),
        )],
    );
    let error = check(&Statement::query(at(), query)).expect_err("found");
    assert!(error.message().contains("no parts"));
}

#[test]
fn set_operations_and_tags_keep_their_rules() {
    let mut by_name = Relation::set_operation(at(), table(), table(), SetOp::Intersect, false);
    if let RelationKind::SetOperation { by_name: flag, .. } = &mut by_name.kind {
        *flag = true;
    }
    assert!(check(&by_name).is_err());
    let tag = Statement::alter_table(
        at(),
        Name::of(&["t"]),
        AlterTableAction::CreateRef {
            kind: RefKind::Tag,
            name: "v1".to_string(),
            mode: CreateMode::Create,
            snapshot_id: None,
            snapshots_to_keep: Some(3),
            snapshot_age_ms: None,
            ref_age_ms: None,
        },
    );
    assert!(check(&tag).is_err());
    let update = Statement::update(at(), table(), Vec::<Assignment>::new(), None);
    assert!(check(&update).is_err());
    let multi = Statement::new(
        at(),
        StatementKind::MultiInsert {
            inserts: vec![Statement::query(at(), table())],
        },
    );
    assert!(check(&multi).is_err());
}
