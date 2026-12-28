//! `MERGE INTO` — the ANSI door's thin lowering (design §2 Q4).

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::DataFrame;
use datafusion::sql::sqlparser::ast::{
    Assignment, AssignmentTarget, Expr, Merge, MergeAction, MergeClause, MergeClauseKind,
    MergeInsertExpr, MergeInsertKind, MergeUpdateExpr, ObjectName, TableFactor,
};
use iceberg::{NamespaceIdent, TableIdent};
use repark_core::EngineContext;
use repark_iceberg::catalog::session_tables::pinned_statement;
use repark_iceberg::write::merge::{
    InsertAction, InsertClause, MatchedAction, MatchedClause, MergeSpec, NotMatchedBySourceAction,
    NotMatchedBySourceClause,
};

use crate::refusals;
use crate::schema_ddl::{catalog_handle, name_parts};

/// Oracle-style action sub-predicates are not Spark MERGE grammar.
const ORACLE_STYLE_SUB_PREDICATE_REFUSAL: &str = "Oracle-style `UPDATE SET … WHERE` / `DELETE WHERE` / `INSERT … WHERE` is not Spark MERGE \
     grammar; move the predicate into `WHEN MATCHED AND <cond>` / `WHEN NOT MATCHED AND <cond>`";

/// Verbatim A8 needle: MERGE INSERT without a column list.
const MERGE_INSERT_COLUMN_LIST_REQUIRED: &str =
    "MERGE INSERT requires an explicit column list: INSERT (a, b) VALUES (…)";

/// Spark analysis error-class: an unconditioned MATCHED clause that is not last of its kind.
const NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION: &str = "NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION: When there are more than one MATCHED clauses in a \
     MERGE statement, only the last MATCHED clause can omit the condition";

/// Spark analysis error-class: an unconditioned NOT MATCHED clause that is not last of its kind.
const NON_LAST_NOT_MATCHED_CLAUSE_OMIT_CONDITION: &str = "NON_LAST_NOT_MATCHED_CLAUSE_OMIT_CONDITION: When there are more than one NOT MATCHED \
     clauses in a MERGE statement, only the last NOT MATCHED clause can omit the condition";

/// Spark analysis error-class: an unconditioned NOT MATCHED BY SOURCE clause that is not last of its kind.
const NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION: &str = "NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION: When there are more than one NOT MATCHED \
     BY SOURCE clauses in a MERGE statement, only the last NOT MATCHED BY SOURCE clause can omit the condition";

/// Lower and execute a parsed `MERGE INTO`.
pub(crate) async fn execute_merge(cx: &EngineContext<'_>, merge: &Merge) -> Result<DataFrame> {
    pinned_statement(None, merge_statement(cx, merge)).await
}

async fn merge_statement(cx: &EngineContext<'_>, merge: &Merge) -> Result<DataFrame> {
    if merge.output.is_some() {
        return Err(DataFusionError::NotImplemented(
            "MERGE OUTPUT/RETURNING clauses are not supported — the statement returns no rows. \
             Read the affected rows back with a SELECT after the MERGE commits"
                .to_string(),
        ));
    }
    refusals::refuse_column_aliases("MERGE", &merge.table)?;
    refusals::refuse_column_aliases("MERGE", &merge.source)?;
    let (catalog_name, spec) = lower(&merge.table, &merge.source, &merge.on, &merge.clauses)?;
    repark_core::ungrouped_merge_condition_refusal(cx.ctx, &catalog_name, &spec)
        .await
        .map_or(Ok(()), Err)?;
    if let Some(catalog) = cx.catalogs.get(&catalog_name) {
        repark_iceberg::write::refuse_encrypted_write(catalog.as_ref(), &spec.target).await?;
    }
    let handle = catalog_handle(cx.catalogs, &catalog_name)?;
    repark_iceberg::write::merge::execute_merge(cx.ctx, handle, &spec).await?;
    cx.ctx.read_empty()
}

/// Lower the sqlparser pieces into the executor's plain-string spec and return the catalog name.
fn lower(
    table: &TableFactor,
    source: &TableFactor,
    on: &Expr,
    clauses: &[MergeClause],
) -> Result<(String, MergeSpec)> {
    let (target_name, target_alias) = target_table(table)?;
    let parts = name_parts(&target_name);
    let [catalog, namespace, table_name] = parts.as_slice() else {
        return Err(DataFusionError::Plan(format!(
            "MERGE INTO target must be a three-part `catalog.schema.table` name, got \
             `{target_name}` — this door does not resolve a default catalog"
        )));
    };
    let target_alias = match target_alias {
        Some(alias) => alias,
        None => bare_alias(&target_name)?,
    };
    let (source_from_sql, source_alias) = source_table(source)?;

    let mut matched = Vec::new();
    let mut not_matched = Vec::new();
    let mut not_matched_by_source = Vec::new();
    refuse_clause_kind_order(clauses)?;
    for clause in clauses {
        lower_clause(
            clause,
            &target_alias,
            &mut matched,
            &mut not_matched,
            &mut not_matched_by_source,
        )?;
    }
    if matched.is_empty() && not_matched.is_empty() && not_matched_by_source.is_empty() {
        return Err(DataFusionError::Plan(
            "MERGE INTO requires at least one WHEN clause".to_string(),
        ));
    }
    refuse_non_last_unconditional_clause(&matched, &not_matched, &not_matched_by_source)?;

    let mut on_render = on.clone();
    Ok((
        catalog.clone(),
        MergeSpec {
            target: TableIdent::new(NamespaceIdent::new(namespace.clone()), table_name.clone()),
            target_alias,
            source_from_sql,
            source_alias,
            on_sql: repark_iceberg::write::sql_text::render_for_reparse(&mut on_render),
            matched,
            not_matched,
            not_matched_by_source,
            commit_branch: None,
            case_insensitive: false,
            schema_evolution: false,
        },
    ))
}

/// Sort one WHEN clause into the matched / not-matched lists, validating the kind–action pairing.
fn lower_clause(
    clause: &MergeClause,
    target_alias: &str,
    matched: &mut Vec<MatchedClause>,
    not_matched: &mut Vec<InsertClause>,
    not_matched_by_source: &mut Vec<NotMatchedBySourceClause>,
) -> Result<()> {
    let predicate_sql = clause.predicate.as_ref().map(|predicate| {
        let mut rendered = predicate.clone();
        repark_iceberg::write::sql_text::render_for_reparse(&mut rendered)
    });
    match (&clause.clause_kind, &clause.action) {
        (MergeClauseKind::Matched, MergeAction::Update(update)) => {
            let MergeUpdateExpr {
                update_token: _,
                assignments,
                update_predicate,
                delete_predicate,
            } = update;
            refuse_oracle_style_sub_predicate(update_predicate.as_ref())?;
            refuse_oracle_style_sub_predicate(delete_predicate.as_ref())?;
            matched.push(MatchedClause {
                predicate_sql,
                action: MatchedAction::Update {
                    assignments: lower_assignments(assignments, target_alias)?,
                },
            });
        }
        (MergeClauseKind::Matched, MergeAction::Delete { .. }) => {
            matched.push(MatchedClause {
                predicate_sql,
                action: MatchedAction::Delete,
            });
        }
        (MergeClauseKind::Matched, MergeAction::Insert(_)) => {
            return Err(DataFusionError::Plan(
                "INSERT is not a valid WHEN MATCHED action".to_string(),
            ));
        }
        (
            MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget,
            MergeAction::Insert(insert),
        ) => {
            let MergeInsertExpr {
                insert_token: _,
                columns,
                kind_token: _,
                kind,
                insert_predicate,
            } = insert;
            refuse_oracle_style_sub_predicate(insert_predicate.as_ref())?;
            let MergeInsertKind::Values(values) = kind else {
                return Err(DataFusionError::NotImplemented(
                    "MERGE `INSERT ROW` is not supported; write INSERT (cols) VALUES (…)"
                        .to_string(),
                ));
            };
            let [row] = values.rows.as_slice() else {
                return Err(DataFusionError::Plan(
                    "MERGE INSERT expects exactly one VALUES row".to_string(),
                ));
            };
            if columns.is_empty() {
                return Err(DataFusionError::Plan(
                    MERGE_INSERT_COLUMN_LIST_REQUIRED.to_string(),
                ));
            }
            let columns = columns
                .iter()
                .map(|name| resolve_merge_column(name, target_alias, "INSERT column"))
                .collect::<Result<Vec<_>>>()?;
            not_matched.push(InsertClause {
                predicate_sql,
                action: InsertAction::Explicit {
                    columns,
                    values_sql: row
                        .iter()
                        .map(|value| {
                            let mut rendered = value.clone();
                            repark_iceberg::write::sql_text::render_for_reparse(&mut rendered)
                        })
                        .collect(),
                },
            });
        }
        (MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget, _) => {
            return Err(DataFusionError::Plan(
                "only INSERT is valid in a WHEN NOT MATCHED clause".to_string(),
            ));
        }
        (MergeClauseKind::NotMatchedBySource, action) => {
            not_matched_by_source.push(lower_nmbs_action(action, predicate_sql, target_alias)?);
        }
    }
    Ok(())
}

fn lower_nmbs_action(
    action: &MergeAction,
    predicate_sql: Option<String>,
    target_alias: &str,
) -> Result<NotMatchedBySourceClause> {
    match action {
        MergeAction::Delete { .. } => Ok(NotMatchedBySourceClause {
            predicate_sql,
            action: NotMatchedBySourceAction::Delete,
        }),
        MergeAction::Update(update) => {
            let MergeUpdateExpr {
                update_token: _,
                assignments,
                update_predicate,
                delete_predicate,
            } = update;
            refuse_oracle_style_sub_predicate(update_predicate.as_ref())?;
            refuse_oracle_style_sub_predicate(delete_predicate.as_ref())?;
            Ok(NotMatchedBySourceClause {
                predicate_sql,
                action: NotMatchedBySourceAction::Update {
                    assignments: lower_assignments(assignments, target_alias)?,
                },
            })
        }
        MergeAction::Insert(_) => Err(DataFusionError::Plan(
            "only UPDATE or DELETE is valid in a WHEN NOT MATCHED BY SOURCE clause".to_string(),
        )),
    }
}

/// Lower `SET col = expr` pairs.
fn lower_assignments(
    assignments: &[Assignment],
    target_alias: &str,
) -> Result<Vec<(String, String)>> {
    if assignments.is_empty() {
        return Err(DataFusionError::Plan(
            "MERGE UPDATE requires at least one SET assignment".to_string(),
        ));
    }
    assignments
        .iter()
        .map(|assignment| {
            let AssignmentTarget::ColumnName(name) = &assignment.target else {
                return Err(DataFusionError::NotImplemented(
                    "MERGE UPDATE SET (a, b) = … tuple assignment is not supported".to_string(),
                ));
            };
            let column = resolve_merge_column(name, target_alias, "SET target")?;
            let mut rendered = assignment.value.clone();
            Ok((
                column,
                repark_iceberg::write::sql_text::render_for_reparse(&mut rendered),
            ))
        })
        .collect()
}

/// Loud Plan error when an Oracle-style action sub-predicate is present.
fn refuse_oracle_style_sub_predicate(predicate: Option<&Expr>) -> Result<()> {
    if predicate.is_some() {
        return Err(DataFusionError::Plan(
            ORACLE_STYLE_SUB_PREDICATE_REFUSAL.to_string(),
        ));
    }
    Ok(())
}

/// After clause collection: an unconditioned clause may only be last of its kind.
fn refuse_non_last_unconditional_clause(
    matched: &[MatchedClause],
    not_matched: &[InsertClause],
    not_matched_by_source: &[NotMatchedBySourceClause],
) -> Result<()> {
    if matched
        .iter()
        .enumerate()
        .any(|(index, clause)| clause.predicate_sql.is_none() && index + 1 < matched.len())
    {
        return Err(DataFusionError::Plan(
            NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION.to_string(),
        ));
    }
    if not_matched
        .iter()
        .enumerate()
        .any(|(index, clause)| clause.predicate_sql.is_none() && index + 1 < not_matched.len())
    {
        return Err(DataFusionError::Plan(
            NON_LAST_NOT_MATCHED_CLAUSE_OMIT_CONDITION.to_string(),
        ));
    }
    if not_matched_by_source
        .iter()
        .enumerate()
        .any(|(index, clause)| {
            clause.predicate_sql.is_none() && index + 1 < not_matched_by_source.len()
        })
    {
        return Err(DataFusionError::Plan(
            NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION.to_string(),
        ));
    }
    Ok(())
}

fn refuse_clause_kind_order(clauses: &[MergeClause]) -> Result<()> {
    let mut seen_not_matched = false;
    let mut seen_by_source = false;
    for clause in clauses {
        match clause.clause_kind {
            MergeClauseKind::Matched if seen_not_matched || seen_by_source => {
                return Err(DataFusionError::Plan(
                    "WHEN MATCHED clauses must precede WHEN NOT MATCHED and WHEN NOT MATCHED BY \
                     SOURCE"
                        .to_string(),
                ));
            }
            MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget if seen_by_source => {
                return Err(DataFusionError::Plan(
                    "WHEN NOT MATCHED clauses must precede WHEN NOT MATCHED BY SOURCE".to_string(),
                ));
            }
            MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget => {
                seen_not_matched = true;
            }
            MergeClauseKind::NotMatchedBySource => seen_by_source = true,
            MergeClauseKind::Matched => {}
        }
    }
    Ok(())
}

/// Resolve a bare column or `<target-alias>.column` with case-insensitive qualifier matching.
fn resolve_merge_column(name: &ObjectName, target_alias: &str, construct: &str) -> Result<String> {
    let parts = name_parts(name);
    match parts.as_slice() {
        [] => Err(DataFusionError::Plan(format!(
            "cannot resolve {construct} `{name}`"
        ))),
        [column] => Ok(column.clone()),
        [qualifier, column] => {
            if qualifier.eq_ignore_ascii_case(unquoted_ident(target_alias)) {
                Ok(column.clone())
            } else {
                Err(DataFusionError::Plan(format!(
                    "{construct} qualifier `{qualifier}` is not the MERGE target alias `{target_alias}`"
                )))
            }
        }
        _ => Err(DataFusionError::Plan(
            "nested-field assignment is not supported".to_string(),
        )),
    }
}

/// Strip a matching pair of double or backtick quotes so alias comparison uses identifier text.
fn unquoted_ident(rendered: &str) -> &str {
    let trimmed = rendered.trim();
    let bytes = trimmed.as_bytes();
    if bytes.len() >= 2 {
        let quote = bytes[0];
        if matches!(quote, b'"' | b'`') && bytes[bytes.len() - 1] == quote {
            return &trimmed[1..trimmed.len() - 1];
        }
    }
    trimmed
}

/// Render the MERGE target and optional alias while preserving identifier quoting.
fn target_table(factor: &TableFactor) -> Result<(ObjectName, Option<String>)> {
    let TableFactor::Table { name, alias, .. } = factor else {
        return Err(DataFusionError::Plan(
            "MERGE INTO target must be a table, not a subquery".to_string(),
        ));
    };
    Ok((name.clone(), alias.as_ref().map(|a| a.name.to_string())))
}

/// The `USING` source: a table (aliased, or referenced by its bare name) or an aliased subquery.
fn source_table(factor: &TableFactor) -> Result<(String, String)> {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            let bare = bare_alias(name)?;
            Ok((
                name.to_string(),
                alias.as_ref().map_or(bare, |a| a.name.to_string()),
            ))
        }
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            let alias = alias.as_ref().map(|a| a.name.to_string()).ok_or_else(|| {
                DataFusionError::Plan(
                    "a MERGE subquery source requires an alias (USING (SELECT …) AS s)".to_string(),
                )
            })?;
            let mut rendered = subquery.clone();
            let from_sql = repark_iceberg::write::sql_text::render_for_reparse(&mut rendered);
            Ok((format!("({from_sql})"), alias))
        }
        other => Err(DataFusionError::Plan(format!(
            "unsupported MERGE source: `{other}`"
        ))),
    }
}

/// The default alias for an unaliased relation: its last name part, rendered WITH any quoting.
fn bare_alias(name: &ObjectName) -> Result<String> {
    name.0
        .last()
        .map(ToString::to_string)
        .ok_or_else(|| DataFusionError::Plan(format!("cannot resolve MERGE name `{name}`")))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cardinality_tests;

#[cfg(test)]
mod nmbs_tests;
