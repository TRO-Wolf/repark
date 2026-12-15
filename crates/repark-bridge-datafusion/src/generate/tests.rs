use std::sync::Arc;

use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::TableSource;
use repark_function_api::{Column as Made, FunctionId, Mode, Output, ResolvedSignature};
use repark_plan_logical::{Call, Expr, Ids, Plan, Statement};
use repark_types::{DataType, Scalar};

use crate::translate::Tables;
use crate::{Functions, Naming, Outcome, bridge_then};

struct NoTables;

impl Tables for NoTables {
    fn source(&self, _catalog: Option<&str>, _name: &[String]) -> Option<Arc<dyn TableSource>> {
        None
    }
}

fn ranged(input: Plan, ids: &mut Ids) -> Outcome {
    let column = ids.column("id", DataType::Long, false);
    let signature = ResolvedSignature::new(
        FunctionId::builtin("range").unwrap(),
        vec![DataType::Long],
        Output::Columns(vec![Made {
            name: "id".to_string(),
            data_type: DataType::Long,
            nullable: false,
        }]),
        Mode::new(Vec::new()).unwrap(),
        false,
    )
    .unwrap();
    let call = Call {
        signature,
        arguments: vec![Expr::literal(Scalar::Long(3))],
    };
    let id = column.id;
    let statement = Statement::query(input.generate(call, false, vec![column]), &[(id, "id")]);
    let state = SessionStateBuilder::new().with_default_features().build();
    let functions = Functions::of(&state);
    bridge_then(
        &statement,
        &state,
        &functions,
        &NoTables,
        Naming::Hash,
        |report| report.outcome,
    )
}

#[test]
fn range_over_more_than_one_row_is_not_bridged() {
    let mut ids = Ids::new();
    let stop = Outcome::NotBridged("Generate range over rows".to_string());
    assert_ne!(ranged(Plan::one_row(), &mut ids), stop);
    let value = ids.column("v", DataType::Integer, false);
    let two = Plan::values(
        vec![value],
        vec![
            vec![Expr::literal(Scalar::Integer(1))],
            vec![Expr::literal(Scalar::Integer(2))],
        ],
    );
    assert_eq!(ranged(two, &mut ids), stop);
}
