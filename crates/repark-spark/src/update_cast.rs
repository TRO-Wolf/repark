use datafusion::arrow::datatypes::{DataType as ArrowDataType, Schema as ArrowSchema};
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::{
    Assignment, AssignmentTarget, CastKind, DataType as SqlDataType, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident, ObjectName, Statement,
    TableFactor, UnaryOperator, Update, Value,
};
use iceberg::{NamespaceIdent, TableIdent};
use repark_core::CatalogRegistry;
use repark_core::column_resolution::plan_statement_with_column_repair;
use repark_iceberg::catalog::uuid_presentation::presented_arrow_schema;
use repark_iceberg::write::insert_gate::text_origin;
use repark_iceberg::write::negated_null_store::refuse_negated_null_writes;
use repark_iceberg::write::ntz_store::refuse_ntz_writes;
use repark_iceberg::write::operand_types::retyped_outputs;
use repark_iceberg::write::struct_pairing::StructPairing;
use repark_iceberg::write::update_cast::{
    incompatible_paired_store_message, incompatible_paired_update_message, unnamed_update_message,
};
use repark_iceberg::write::void_store::refuse_void_writes;

use crate::merge::nested_assign::{self, AssignmentScope, source_field, unqualified};
use crate::view_ddl::temp_view::definition_plan;
use crate::void_type::{is_string_type, source_type_is_reliable};

struct UpdateTarget {
    arrow_schema: ArrowSchema,
    qualified: Vec<String>,
}

async fn load_update_target(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    update: &Update,
) -> Option<UpdateTarget> {
    let object_name = crate::object_name_from_table_with_joins(&update.table)?;
    let parts = crate::name_parts(object_name);
    if parts.is_empty() {
        return None;
    }
    let qualified = crate::write_to_branch::qualify_table_parts(ctx, parts);
    if qualified.len() < 3 {
        return None;
    }
    let catalog = catalogs.get(&qualified[0])?;
    let namespace = NamespaceIdent::from_vec(qualified[1..qualified.len() - 1].to_vec()).ok()?;
    let ident = TableIdent::new(namespace, qualified[qualified.len() - 1].clone());
    let table = catalog.load_table(&ident).await.ok()?;
    let arrow_schema = presented_arrow_schema(table.metadata().current_schema()).ok()?;
    Some(UpdateTarget {
        arrow_schema,
        qualified,
    })
}

pub(crate) async fn refuse_cast_then_fold_nested(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    update: &Update,
) -> Result<Option<String>> {
    let folded_assignments = if let Some(object_name) =
        crate::object_name_from_table_with_joins(&update.table)
        && let Some(target) = load_update_target(ctx, catalogs, update).await
    {
        let alias = match &update.table.relation {
            TableFactor::Table {
                alias: Some(alias), ..
            } => Some(alias.name.value.clone()),
            _ => None,
        };
        let written = crate::name_parts(object_name);
        let qualifiers = alias.clone().map_or_else(
            || nested_assign::name_suffixes(&target.qualified),
            |alias| vec![vec![alias]],
        );
        let scope = AssignmentScope {
            value_qualifiers: qualifiers.clone(),
            qualifiers,
            sql_qualifier: alias.unwrap_or_else(|| written.join(".")),
            column_prefix: None,
            probe_from: update.table.to_string(),
            case_sensitive: !crate::spark_door_case_insensitive(ctx.state().config().options()),
        };
        refuse_bad_target(&target, &scope, update)?;
        if !nested_assign::repeats_a_column(&target.arrow_schema, &scope, &update.assignments) {
            refuse_incompatible_update_cast(ctx, &target, &scope, update).await?;
        }
        nested_assign::fold_nested_assignments(
            ctx,
            &target.arrow_schema,
            &scope,
            &update.assignments,
        )
        .await?
    } else {
        None
    };
    let mut folded = update.clone();
    let mut changed = false;
    if let Some(assignments) = folded_assignments {
        folded.assignments = assignments;
        changed = true;
    }
    if has_spark_cast_seam(ctx) && wrap_explicit_update_casts(&mut folded.assignments) {
        changed = true;
    }
    if !changed {
        return Ok(None);
    }
    let mut rendered = Statement::Update(folded);
    Ok(Some(repark_iceberg::write::sql_text::render_for_reparse(
        &mut rendered,
    )))
}

fn has_spark_cast_seam(ctx: &SessionContext) -> bool {
    let state = ctx.state();
    if !state
        .scalar_functions()
        .contains_key(repark_functions::cast_map::ARROW_CAST_OPERAND_NAME)
    {
        return false;
    }
    let rules = &state.analyzer().rules;
    let has_rewrite = rules
        .iter()
        .any(|rule| rule.name() == "spark_string_integral_cast");
    let has_mark = rules
        .iter()
        .any(|rule| rule.name() == "spark_coercion_cast_mark");
    has_rewrite && has_mark
}

fn is_spark_cast_target(data_type: &SqlDataType) -> bool {
    match data_type {
        SqlDataType::TinyInt(_)
        | SqlDataType::SmallInt(_)
        | SqlDataType::Int2(_)
        | SqlDataType::Int16
        | SqlDataType::Int(_)
        | SqlDataType::Int4(_)
        | SqlDataType::Integer(_)
        | SqlDataType::Int32
        | SqlDataType::BigInt(_)
        | SqlDataType::Int8(_)
        | SqlDataType::Int64
        | SqlDataType::Signed
        | SqlDataType::SignedInteger
        | SqlDataType::Decimal(_)
        | SqlDataType::Dec(_)
        | SqlDataType::Numeric(_)
        | SqlDataType::BigDecimal(_)
        | SqlDataType::BigNumeric(_) => true,
        SqlDataType::Custom(name, _) => matches!(
            name.to_string().to_ascii_lowercase().as_str(),
            "byte"
                | "short"
                | "long"
                | "tinyint"
                | "smallint"
                | "int"
                | "integer"
                | "bigint"
                | "decimal"
                | "dec"
                | "numeric"
        ),
        _ => false,
    }
}

fn arrow_cast_operand_call(inner: Expr) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(
            repark_functions::cast_map::ARROW_CAST_OPERAND_NAME,
        )]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))],
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

fn wrap_explicit_update_casts(assignments: &mut [Assignment]) -> bool {
    let mut changed = false;
    for assignment in assignments {
        let mut peeled = &assignment.value;
        while let Expr::Nested(inner) = peeled {
            peeled = inner;
        }
        if matches!(
            peeled,
            Expr::Cast {
                kind: CastKind::Cast | CastKind::DoubleColon,
                data_type,
                ..
            } if is_spark_cast_target(data_type)
        ) {
            let inner = std::mem::replace(
                &mut assignment.value,
                Expr::Value(Value::Null.with_empty_span()),
            );
            assignment.value = arrow_cast_operand_call(inner);
            changed = true;
        }
    }
    changed
}

fn integer_literal_source_type(value: &Expr) -> Option<ArrowDataType> {
    let mut peeled = value;
    while let Expr::Nested(inner)
    | Expr::UnaryOp {
        op: UnaryOperator::Plus | UnaryOperator::Minus,
        expr: inner,
    } = peeled
    {
        peeled = inner;
    }
    let Expr::Value(literal) = peeled else {
        return None;
    };
    let Value::Number(text, long) = &literal.value else {
        return None;
    };
    match crate::void_type::number_text_type(text, *long) {
        typed @ (ArrowDataType::Int32 | ArrowDataType::Int64) => Some(typed),
        _ => None,
    }
}

pub(crate) async fn plan_probe(ctx: &SessionContext, sql: &str, fold: bool) -> Result<DataFrame> {
    let state = ctx.state();
    let base = state.config_options().sql_parser.dialect;
    let dialect = crate::dialect_for_executing_parse(sql, base);
    let mut statement = state.sql_to_statement(sql, &dialect)?;
    if let DfStatement::Statement(inner) = &mut statement {
        crate::spark_ast::apply_pregate_judge_rewrites(sql, inner, fold);
    }
    let plan = plan_statement_with_column_repair(&state, statement, fold).await?;
    ctx.execute_logical_plan(plan).await
}

fn refuse_bad_target(
    target: &UpdateTarget,
    scope: &AssignmentScope,
    update: &Update,
) -> Result<()> {
    let schema = &target.arrow_schema;
    let fields = schema.fields();
    let qualifier = scope.qualifiers.last().and_then(|item| item.last());
    for assignment in &update.assignments {
        let AssignmentTarget::ColumnName(name) = &assignment.target else {
            continue;
        };
        let parts = crate::name_parts(name);
        if let [first, .., last] = parts.as_slice()
            && parts.len() == name.0.len()
            && (scope.qualifiers.len() == 1 || source_field(fields, last, false).is_some())
            && unqualified(schema, scope, &parts, scope.case_sensitive).len() == parts.len()
            && source_field(fields, first, scope.case_sensitive).is_none()
        {
            return Err(nested_assign::unresolved_key(&parts, fields, qualifier));
        }
    }
    Ok(())
}

fn is_hidden_ref(
    error: &DataFusionError,
    target: &UpdateTarget,
    scope: &AssignmentScope,
    update: &Update,
) -> bool {
    if scope.qualifiers.len() != 1 || update.from.is_some() || !update.table.joins.is_empty() {
        return false;
    }
    let text = error.to_string().to_ascii_lowercase();
    let prefix = target.qualified.join("`.`").to_ascii_lowercase();
    text.contains("[unresolved_column") && text.contains(&format!("with name `{prefix}`.`"))
}

async fn refuse_incompatible_update_cast(
    ctx: &SessionContext,
    target: &UpdateTarget,
    scope: &AssignmentScope,
    update: &Update,
) -> Result<()> {
    let pairing = StructPairing::by_name(!crate::spark_door_case_insensitive(
        ctx.state().config().options(),
    ));
    for assignment in &update.assignments {
        let AssignmentTarget::ColumnName(name) = &assignment.target else {
            continue;
        };
        let target_parts: Vec<String> = name
            .0
            .iter()
            .filter_map(|part| part.as_ident().map(|ident| ident.value.clone()))
            .collect();
        let [column] = unqualified(
            &target.arrow_schema,
            scope,
            &target_parts,
            scope.case_sensitive,
        ) else {
            continue;
        };
        let fields = target.arrow_schema.fields();
        let Some(field) = source_field(fields, column, scope.case_sensitive) else {
            continue;
        };
        let probe_sql = format!(
            "SELECT ({}) FROM {}",
            crate::void_type::parenthesize_stacked_minus(&assignment.value),
            scope.probe_from
        );
        let frame = match plan_probe(ctx, &probe_sql, !scope.case_sensitive).await {
            Ok(frame) => frame,
            Err(error) if is_hidden_ref(&error, target, scope, update) => return Err(error),
            Err(_) => continue,
        };
        let pair = [(column.as_str(), field.data_type())];
        refuse_void_writes(ctx, "``", frame.logical_plan(), pair)?;
        let pair = [(column.as_str(), field.data_type())];
        refuse_negated_null_writes(ctx, "``", frame.logical_plan(), pair)?;
        let pair = [(column.as_str(), field.data_type())];
        refuse_ntz_writes(ctx, "``", frame.logical_plan(), pair)?;
        if let Some(literal) = integer_literal_source_type(&assignment.value)
            && let Some(text) = repark_iceberg::write::update_cast::incompatible_update_message(
                "``",
                &format!("`{column}`"),
                &literal,
                field.data_type(),
            )
        {
            return Err(DataFusionError::Plan(text));
        }
        let Some(source_field) = frame.schema().fields().first() else {
            return Ok(());
        };
        let retyped = retyped_outputs(ctx, frame.logical_plan())
            .into_iter()
            .next()
            .flatten();
        let source = retyped.as_ref().unwrap_or(source_field.data_type());
        let column = format!("`{column}`");
        let judged = retyped.is_some()
            || incompatible_paired_update_message(
                pairing,
                "``",
                &column,
                source,
                field.data_type(),
            )
            .is_some()
            || (!is_string_type(source)
                && source_type_is_reliable(&assignment.value, field.data_type()))
            || (is_string_type(source) && text_origin(frame.logical_plan(), 0, definition_plan));
        let to = field.data_type();
        let text = match incompatible_paired_store_message(pairing, "``", &column, source, to) {
            Some(text) => judged.then_some(text),
            None => unnamed_update_message(pairing, &column, (source, to)),
        };
        if let Some(text) = text {
            return Err(DataFusionError::Plan(text));
        }
    }
    Ok(())
}
