use crate::clause::{
    Assignment, ColumnDef, Cte, MergeAction, MergeClause, MergeWhen, PartitionValue, Property,
    SortDirection, SortItem,
};
use crate::ddl::{AlterTableAction, CreateMode, DropObject, InsertMode, InsertTarget};
use crate::expr::{
    BinaryOp, CallScope, CastMode, Expr, ExprKind, NullTreatment, UnaryOp, WhenThen, WindowSpec,
};
use crate::name::Name;
use crate::origin::Origin;
use crate::relation::{FilterClause, JoinCondition, JoinKind, Relation, RelationKind, SetOp};
use crate::statement::{Statement, StatementKind};
use crate::written::WrittenType;
use repark_types::{DataType, Metadata, Scalar};

fn strings(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|part| (*part).to_string()).collect()
}

impl Expr {
    #[must_use]
    pub fn column(origin: Origin, parts: &[&str]) -> Self {
        Self::new(
            origin,
            ExprKind::Column {
                name: Name::of(parts),
                plan_id: None,
                metadata: false,
            },
        )
    }

    #[must_use]
    pub fn star(origin: Origin, qualifier: &[&str]) -> Self {
        Self::new(
            origin,
            ExprKind::Star {
                qualifier: strings(qualifier),
                plan_id: None,
                except: Vec::new(),
                replace: Vec::new(),
            },
        )
    }

    #[must_use]
    pub fn literal(origin: Origin, value: Scalar) -> Self {
        Self::new(origin, ExprKind::Literal { value })
    }

    #[must_use]
    pub fn int(origin: Origin, value: i32) -> Self {
        Self::literal(origin, Scalar::Integer(value))
    }

    #[must_use]
    pub fn string(origin: Origin, value: &str) -> Self {
        Self::literal(origin, Scalar::string(value))
    }

    #[must_use]
    pub fn null(origin: Origin) -> Self {
        Self::literal(origin, Scalar::Null(DataType::Null))
    }

    #[must_use]
    pub fn unary(origin: Origin, op: UnaryOp, operand: Expr) -> Self {
        Self::new(
            origin,
            ExprKind::Unary {
                op,
                operand: Box::new(operand),
            },
        )
    }

    #[must_use]
    pub fn binary(origin: Origin, op: BinaryOp, left: Expr, right: Expr) -> Self {
        Self::new(
            origin,
            ExprKind::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            },
        )
    }

    #[must_use]
    pub fn call(origin: Origin, name: &[&str], args: Vec<Expr>) -> Self {
        Self::new(
            origin,
            ExprKind::Call {
                name: Name::of(name),
                args,
                distinct: false,
                filter: None,
                nulls: NullTreatment::Unspecified,
                within_group: Vec::new(),
                scope: CallScope::Any,
            },
        )
    }

    #[must_use]
    pub fn builtin(origin: Origin, name: &str, args: Vec<Expr>) -> Self {
        let mut call = Self::call(origin, &[name], args);
        if let ExprKind::Call { scope, .. } = &mut call.kind {
            *scope = CallScope::Builtin;
        }
        call
    }

    #[must_use]
    pub fn alias(origin: Origin, value: Expr, name: &str) -> Self {
        Self::new(
            origin,
            ExprKind::Alias {
                value: Box::new(value),
                names: vec![name.to_string()],
                metadata: Metadata::new(),
            },
        )
    }

    #[must_use]
    pub fn cast(origin: Origin, value: Expr, to: WrittenType) -> Self {
        Self::new(
            origin,
            ExprKind::Cast {
                value: Box::new(value),
                to,
                mode: CastMode::Default,
            },
        )
    }

    #[must_use]
    pub fn exists(origin: Origin, query: Relation) -> Self {
        Self::new(
            origin,
            ExprKind::Exists {
                query: Box::new(query),
            },
        )
    }

    #[must_use]
    pub fn scalar_subquery(origin: Origin, query: Relation) -> Self {
        Self::new(
            origin,
            ExprKind::ScalarSubquery {
                query: Box::new(query),
            },
        )
    }

    #[must_use]
    pub fn in_list(origin: Origin, value: Expr, list: Vec<Expr>) -> Self {
        Self::new(
            origin,
            ExprKind::InList {
                value: Box::new(value),
                list,
            },
        )
    }

    #[must_use]
    pub fn in_subquery(origin: Origin, values: Vec<Expr>, query: Relation) -> Self {
        Self::new(
            origin,
            ExprKind::InSubquery {
                values,
                query: Box::new(query),
            },
        )
    }

    #[must_use]
    pub fn case(origin: Origin, branches: Vec<(Expr, Expr)>, otherwise: Option<Expr>) -> Self {
        Self::new(
            origin,
            ExprKind::Case {
                branches: branches
                    .into_iter()
                    .map(|(condition, result)| WhenThen { condition, result })
                    .collect(),
                otherwise: otherwise.map(Box::new),
            },
        )
    }

    #[must_use]
    pub fn window(origin: Origin, function: Expr, spec: WindowSpec) -> Self {
        Self::new(
            origin,
            ExprKind::Window {
                function: Box::new(function),
                spec,
            },
        )
    }

    #[must_use]
    pub fn over(partition_by: Vec<Expr>, order_by: Vec<SortItem>) -> WindowSpec {
        WindowSpec::Inline {
            partition_by,
            order_by,
            frame: None,
        }
    }

    #[must_use]
    pub fn extract(origin: Origin, value: Expr, key: Expr) -> Self {
        Self::new(
            origin,
            ExprKind::Extract {
                value: Box::new(value),
                key: Box::new(key),
            },
        )
    }

    #[must_use]
    pub fn lambda(origin: Origin, params: &[&str], body: Expr) -> Self {
        Self::new(
            origin,
            ExprKind::Lambda {
                params: strings(params),
                body: Box::new(body),
            },
        )
    }

    #[must_use]
    pub fn lambda_variable(origin: Origin, name: &[&str]) -> Self {
        Self::new(
            origin,
            ExprKind::LambdaVariable {
                name: strings(name),
            },
        )
    }
}

impl SortItem {
    #[must_use]
    pub fn new(origin: Origin, value: Expr, direction: Option<SortDirection>) -> Self {
        Self {
            origin,
            value,
            direction,
            nulls: None,
        }
    }
}

impl Assignment {
    #[must_use]
    pub fn new(origin: Origin, target: Expr, value: Expr) -> Self {
        Self {
            origin,
            target,
            value,
        }
    }
}

impl MergeClause {
    #[must_use]
    pub fn new(
        origin: Origin,
        when: MergeWhen,
        condition: Option<Expr>,
        action: MergeAction,
    ) -> Self {
        Self {
            origin,
            when,
            condition,
            action,
        }
    }
}

impl ColumnDef {
    #[must_use]
    pub fn new(origin: Origin, name: &str, data_type: WrittenType) -> Self {
        Self {
            origin,
            name: vec![name.to_string()],
            data_type,
            nullable: true,
            comment: None,
            default: None,
            generated: None,
            position: None,
        }
    }
}

impl Cte {
    #[must_use]
    pub fn new(origin: Origin, name: &str, query: Relation) -> Self {
        Self {
            origin,
            name: name.to_string(),
            columns: Vec::new(),
            query: Box::new(query),
            max_level: None,
        }
    }
}

impl Property {
    #[must_use]
    pub fn text(key: &str, value: Expr) -> Self {
        Self {
            key: key.to_string(),
            value: Some(value),
        }
    }
}

impl PartitionValue {
    #[must_use]
    pub fn new(column: &str, value: Option<Expr>) -> Self {
        Self {
            column: column.to_string(),
            value,
        }
    }
}

impl Relation {
    #[must_use]
    pub fn table(origin: Origin, parts: &[&str]) -> Self {
        Self::new(
            origin,
            RelationKind::Table {
                name: Name::of(parts),
                options: Vec::new(),
                time_travel: None,
                streaming: false,
            },
        )
    }

    #[must_use]
    pub fn one_row(origin: Origin) -> Self {
        Self::new(origin, RelationKind::OneRow {})
    }

    #[must_use]
    pub fn values(origin: Origin, rows: Vec<Vec<Expr>>, columns: &[&str]) -> Self {
        Self::new(
            origin,
            RelationKind::Values {
                rows,
                columns: strings(columns),
            },
        )
    }

    #[must_use]
    pub fn function(origin: Origin, name: &[&str], args: Vec<Expr>) -> Self {
        Self::new(
            origin,
            RelationKind::Function {
                name: Name::of(name),
                args,
            },
        )
    }

    #[must_use]
    pub fn project(origin: Origin, input: Relation, items: Vec<Expr>) -> Self {
        Self::new(
            origin,
            RelationKind::Project {
                input: Box::new(input),
                items,
            },
        )
    }

    #[must_use]
    pub fn filter(origin: Origin, input: Relation, condition: Expr, clause: FilterClause) -> Self {
        Self::new(
            origin,
            RelationKind::Filter {
                input: Box::new(input),
                condition,
                clause,
            },
        )
    }

    #[must_use]
    pub fn join(
        origin: Origin,
        left: Relation,
        right: Relation,
        kind: JoinKind,
        condition: JoinCondition,
    ) -> Self {
        Self::new(
            origin,
            RelationKind::Join {
                left: Box::new(left),
                right: Box::new(right),
                kind,
                condition,
                lateral: false,
            },
        )
    }

    #[must_use]
    pub fn aggregate(
        origin: Origin,
        input: Relation,
        grouping: Vec<Expr>,
        items: Vec<Expr>,
    ) -> Self {
        Self::new(
            origin,
            RelationKind::Aggregate {
                input: Box::new(input),
                grouping,
                items,
            },
        )
    }

    #[must_use]
    pub fn sort(origin: Origin, input: Relation, order: Vec<SortItem>) -> Self {
        Self::new(
            origin,
            RelationKind::Sort {
                input: Box::new(input),
                order,
                global: true,
            },
        )
    }

    #[must_use]
    pub fn limit(origin: Origin, input: Relation, count: Expr) -> Self {
        Self::new(
            origin,
            RelationKind::Limit {
                input: Box::new(input),
                count: Some(count),
            },
        )
    }

    #[must_use]
    pub fn alias(origin: Origin, input: Relation, name: &str) -> Self {
        Self::new(
            origin,
            RelationKind::Alias {
                input: Box::new(input),
                name: name.to_string(),
                columns: Vec::new(),
                qualifier: Vec::new(),
            },
        )
    }

    #[must_use]
    pub fn set_operation(
        origin: Origin,
        left: Relation,
        right: Relation,
        op: SetOp,
        all: bool,
    ) -> Self {
        Self::new(
            origin,
            RelationKind::SetOperation {
                left: Box::new(left),
                right: Box::new(right),
                op,
                all,
                by_name: false,
                allow_missing: false,
            },
        )
    }

    #[must_use]
    pub fn distinct(origin: Origin, input: Relation) -> Self {
        Self::new(
            origin,
            RelationKind::Distinct {
                input: Box::new(input),
                columns: None,
                within_watermark: false,
            },
        )
    }

    #[must_use]
    pub fn with(origin: Origin, input: Relation, ctes: Vec<Cte>) -> Self {
        Self::new(
            origin,
            RelationKind::With {
                input: Box::new(input),
                ctes,
                recursive: false,
            },
        )
    }
}

impl Statement {
    #[must_use]
    pub fn query(origin: Origin, query: Relation) -> Self {
        Self::new(
            origin,
            StatementKind::Query {
                query: Box::new(query),
            },
        )
    }

    #[must_use]
    pub fn insert(origin: Origin, table: Relation, mode: InsertMode, source: Relation) -> Self {
        Self::new(
            origin,
            StatementKind::Insert {
                target: InsertTarget::Table {
                    table: Box::new(table),
                },
                columns: Vec::new(),
                by_name: false,
                partition: Vec::new(),
                if_not_exists: false,
                mode,
                source: Box::new(source),
            },
        )
    }

    #[must_use]
    pub fn delete(origin: Origin, target: Relation, condition: Option<Expr>) -> Self {
        Self::new(
            origin,
            StatementKind::Delete {
                target: Box::new(target),
                condition,
            },
        )
    }

    #[must_use]
    pub fn update(
        origin: Origin,
        target: Relation,
        assignments: Vec<Assignment>,
        condition: Option<Expr>,
    ) -> Self {
        Self::new(
            origin,
            StatementKind::Update {
                target: Box::new(target),
                assignments,
                condition,
            },
        )
    }

    #[must_use]
    pub fn merge(
        origin: Origin,
        target: Relation,
        source: Relation,
        condition: Expr,
        clauses: Vec<MergeClause>,
    ) -> Self {
        Self::new(
            origin,
            StatementKind::Merge {
                target: Box::new(target),
                source: Box::new(source),
                condition,
                clauses,
                schema_evolution: false,
            },
        )
    }

    #[must_use]
    pub fn create_table(
        origin: Origin,
        name: Name,
        mode: CreateMode,
        columns: Vec<ColumnDef>,
    ) -> Self {
        Self::new(
            origin,
            StatementKind::CreateTable {
                name,
                mode,
                external: false,
                columns,
                partition_by: Vec::new(),
                cluster_by: Vec::new(),
                provider: None,
                options: Vec::new(),
                properties: Vec::new(),
                location: None,
                comment: None,
                collation: None,
                like: None,
                query: None,
            },
        )
    }

    #[must_use]
    pub fn drop_object(origin: Origin, object: DropObject, name: Name, if_exists: bool) -> Self {
        Self::new(
            origin,
            StatementKind::Drop {
                object,
                name,
                if_exists,
            },
        )
    }

    #[must_use]
    pub fn alter_table(origin: Origin, name: Name, action: AlterTableAction) -> Self {
        Self::new(origin, StatementKind::AlterTable { name, action })
    }
}
