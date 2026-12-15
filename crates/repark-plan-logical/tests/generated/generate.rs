use std::collections::BTreeSet;

use repark_function_api::{
    Column as OutputColumn, FunctionId, Mode, Origin, Output, ResolvedSignature, Setting,
};
use repark_plan_logical::{
    AggregateCall, AggregateDef, Call, Case, CastKind, CatalogRef, Column, ColumnId, DependentKind,
    ElementAccess, Expr, Frame, FrameBound, FrameUnit, Grouping, Ids, JoinKind, Lambda,
    OuterReference, Plan, ProjectItem, Quantifier, Reference, Scan, ScanColumn, ScanSource,
    Selector, SetKind, SortKey, Statement, Subquery, SubqueryKind, TableRef, When, WindowCall,
    WindowDef, WindowFunction,
};
use repark_types::{DataType, DecimalValue, Field, FieldId, Scalar, Schema};

use super::support::Rng;

mod statements;

#[derive(Clone)]
pub struct Col {
    pub id: ColumnId,
    pub data_type: DataType,
    pub nullable: bool,
}

pub struct Gen {
    pub rng: Rng,
    ids: Ids,
    scopes: Vec<Vec<Col>>,
    used: Vec<BTreeSet<ColumnId>>,
    variables: Vec<Col>,
    functions: u64,
    pub row_ids: BTreeSet<ColumnId>,
}

fn shown(plan: &Plan) -> Vec<Col> {
    plan.shows()
        .iter()
        .map(|s| Col {
            id: s.id,
            data_type: s.data_type.clone(),
            nullable: s.nullable,
        })
        .collect()
}

fn reference(col: &Col) -> Reference {
    Reference {
        id: col.id,
        data_type: col.data_type.clone(),
        nullable: col.nullable,
    }
}

pub fn struct_type() -> DataType {
    DataType::Struct(vec![
        Field::new("a", DataType::Integer, false),
        Field::new("b", DataType::string(), true),
    ])
}

fn types() -> Vec<DataType> {
    vec![
        DataType::Integer,
        DataType::Long,
        DataType::Boolean,
        DataType::string(),
        DataType::Double,
        DataType::decimal(10, 2).unwrap(),
        DataType::Date,
        DataType::array(DataType::Integer, true),
        DataType::map(DataType::string(), DataType::Long, false),
        struct_type(),
    ]
}

impl Gen {
    pub fn new(seed: u64) -> Self {
        Gen {
            rng: Rng::new(seed),
            ids: Ids::starting_at(seed % 7),
            scopes: Vec::new(),
            used: Vec::new(),
            variables: Vec::new(),
            functions: 0,
            row_ids: BTreeSet::new(),
        }
    }

    fn data_type(&mut self) -> DataType {
        let all = types();
        let index = self.rng.below(all.len());
        all.into_iter().nth(index).unwrap()
    }

    fn mode(&mut self) -> Mode {
        match self.rng.below(4) {
            0 => Mode::default(),
            1 => Mode::new(vec![Setting::Ansi(true)]).unwrap(),
            2 => Mode::new(vec![
                Setting::Ansi(false),
                Setting::TimeZone("UTC".to_string()),
            ])
            .unwrap(),
            _ => Mode::new(vec![Setting::TimeZone("America/New_York".to_string())]).unwrap(),
        }
    }

    fn function_id(&mut self) -> FunctionId {
        self.functions += 1;
        let name = format!("f{}", self.functions % 23);
        if self.rng.chance(85) {
            FunctionId::builtin(&name).unwrap()
        } else {
            FunctionId::new(Origin::Session(self.rng.next() % 5), &name).unwrap()
        }
    }

    pub fn signature(&mut self, arguments: Vec<DataType>, output: Output) -> ResolvedSignature {
        let id = self.function_id();
        let mode = self.mode();
        let can_fail = self.rng.chance(30);
        ResolvedSignature::new(id, arguments, output, mode, can_fail).unwrap()
    }

    fn column(&mut self, data_type: DataType, nullable: bool) -> Column {
        let label = ["k", "v", "a", "id", "x", "K", "名"][self.rng.below(7)];
        self.ids.column(label, data_type, nullable)
    }

    pub fn fresh(&mut self) -> ColumnId {
        self.ids.mint()
    }

    fn literal(&mut self, data_type: &DataType, not_null: bool) -> Option<Expr> {
        if !not_null && self.rng.chance(15) {
            return Some(Expr::Literal(Scalar::Null(data_type.clone())));
        }
        let value = match data_type {
            DataType::Integer => {
                Scalar::Integer(i32::try_from(self.rng.next() % 2000).unwrap() - 1000)
            }
            DataType::Long => Scalar::Long(i64::try_from(self.rng.next() % 9000).unwrap()),
            DataType::Boolean => Scalar::Boolean(self.rng.chance(50)),
            DataType::String(_) => Scalar::string(["", "a%", "x\"y", "é\n"][self.rng.below(4)]),
            DataType::Double => {
                Scalar::Double(f64::from(u32::try_from(self.rng.next() % 100).unwrap()) / 8.0)
            }
            DataType::Decimal(d) => {
                Scalar::Decimal(DecimalValue::new(i128::from(self.rng.next() % 9999), *d).unwrap())
            }
            DataType::Date => Scalar::Date(i32::try_from(self.rng.next() % 20000).unwrap()),
            DataType::Null
            | DataType::Byte
            | DataType::Short
            | DataType::Float
            | DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Binary
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Array { .. }
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => return None,
        };
        Some(Expr::Literal(value))
    }

    fn outer_choice(&mut self, data_type: Option<&DataType>, not_null: bool) -> Option<Expr> {
        let levels = self.scopes.len();
        if levels == 0 {
            return None;
        }
        let level = self.rng.below(levels);
        let candidates: Vec<Col> = self.scopes[level]
            .iter()
            .filter(|c| {
                data_type.is_none_or(|t| c.data_type.equals_exact(t)) && !(not_null && c.nullable)
            })
            .cloned()
            .collect();
        let col = self.rng.pick(&candidates)?.clone();
        self.used[level].insert(col.id);
        Some(Expr::Outer(OuterReference {
            id: col.id,
            depth: u32::try_from(levels - level).unwrap(),
            data_type: col.data_type,
            nullable: col.nullable,
        }))
    }

    fn local_choice(
        &mut self,
        sees: &[Col],
        data_type: Option<&DataType>,
        not_null: bool,
    ) -> Option<Expr> {
        let use_variable = !self.variables.is_empty() && self.rng.chance(40);
        let pool: &[Col] = if use_variable { &self.variables } else { sees };
        let candidates: Vec<Col> = pool
            .iter()
            .filter(|c| {
                data_type.is_none_or(|t| c.data_type.equals_exact(t)) && !(not_null && c.nullable)
            })
            .filter(|c| !self.row_ids.contains(&c.id))
            .cloned()
            .collect();
        let col = self.rng.pick(&candidates)?.clone();
        let reference = reference(&col);
        Some(if use_variable {
            Expr::Variable(reference)
        } else {
            Expr::Column(reference)
        })
    }

    pub fn typed(
        &mut self,
        depth: usize,
        sees: &[Col],
        data_type: &DataType,
        not_null: bool,
    ) -> Expr {
        for _ in 0..3 {
            let choice = self.rng.below(if depth == 0 { 4 } else { 9 });
            let made = match choice {
                0 => self.local_choice(sees, Some(data_type), not_null),
                1 => self.outer_choice(Some(data_type), not_null),
                2 => self.literal(data_type, not_null),
                3 => Some(self.call_of(depth, sees, data_type, not_null)),
                4 if !not_null => Some(self.cast_to(depth, sees, data_type)),
                5 => Some(self.case_of(depth, sees, data_type, not_null)),
                6 => self.field_of(depth, sees, data_type, not_null),
                7 if !not_null => self.element_of(depth, sees, data_type),
                8 => self.subquery_of(depth, sees, data_type, not_null),
                _ => None,
            };
            if let Some(made) = made {
                return made;
            }
        }
        self.call_of(0, sees, data_type, not_null)
    }

    fn any(&mut self, depth: usize, sees: &[Col]) -> Expr {
        if self.rng.chance(10) && depth > 0 {
            return self.lambda(depth, sees);
        }
        let data_type = self.data_type();
        self.typed(depth, sees, &data_type, false)
    }

    pub fn boolean(&mut self, depth: usize, sees: &[Col]) -> Expr {
        self.typed(depth, sees, &DataType::Boolean, false)
    }

    fn call_of(
        &mut self,
        depth: usize,
        sees: &[Col],
        data_type: &DataType,
        not_null: bool,
    ) -> Expr {
        let count = if depth == 0 { 0 } else { self.rng.below(4) };
        let arguments: Vec<Expr> = (0..count).map(|_| self.any(depth - 1, sees)).collect();
        let nullable = !not_null && self.rng.chance(50);
        let signature = self.signature(
            arguments.iter().map(Expr::data_type).collect(),
            Output::Value {
                data_type: data_type.clone(),
                nullable,
            },
        );
        Expr::call(signature, arguments)
    }

    fn cast_to(&mut self, depth: usize, sees: &[Col], data_type: &DataType) -> Expr {
        let input = self.any(depth.saturating_sub(1), sees);
        let kind = [
            CastKind::Explicit,
            CastKind::Try,
            CastKind::Store,
            CastKind::Implicit,
        ][self.rng.below(4)];
        let nullable = input.nullable() || kind == CastKind::Try || self.rng.chance(30);
        let mode = self.mode();
        input.cast(data_type.clone(), nullable, kind, mode)
    }

    fn case_of(
        &mut self,
        depth: usize,
        sees: &[Col],
        data_type: &DataType,
        not_null: bool,
    ) -> Expr {
        let branches: Vec<When> = (0..=self.rng.below(2))
            .map(|_| When {
                condition: self.boolean(depth.saturating_sub(1), sees),
                value: self.typed(depth.saturating_sub(1), sees, data_type, not_null),
            })
            .collect();
        let otherwise = if not_null || self.rng.chance(70) {
            Some(Box::new(self.typed(
                depth.saturating_sub(1),
                sees,
                data_type,
                not_null,
            )))
        } else {
            None
        };
        let nullable = otherwise.as_ref().is_none_or(|e| e.nullable())
            || branches.iter().any(|b| b.value.nullable());
        Expr::Case(Case {
            branches,
            otherwise,
            data_type: data_type.clone(),
            nullable,
        })
    }

    fn field_of(
        &mut self,
        depth: usize,
        sees: &[Col],
        data_type: &DataType,
        not_null: bool,
    ) -> Option<Expr> {
        let ordinal = match data_type {
            DataType::Integer => 0,
            DataType::String(_) if !not_null => 1,
            _ => return None,
        };
        let input = self.typed(depth.saturating_sub(1), sees, &struct_type(), not_null);
        input.get_field(ordinal)
    }

    fn element_of(&mut self, depth: usize, sees: &[Col], data_type: &DataType) -> Option<Expr> {
        let (container, key) = match data_type {
            DataType::Integer => (DataType::array(DataType::Integer, true), DataType::Integer),
            DataType::Long => (
                DataType::map(DataType::string(), DataType::Long, false),
                DataType::string(),
            ),
            _ => return None,
        };
        let input = self.typed(depth.saturating_sub(1), sees, &container, false);
        let key = self.typed(depth.saturating_sub(1), sees, &key, false);
        let floor =
            input.nullable() || key.nullable() || matches!(container, DataType::Array { .. });
        let nullable = floor || self.rng.chance(50);
        let mode = self.mode();
        Some(Expr::Element(ElementAccess {
            input: Box::new(input),
            key: Box::new(key),
            mode,
            data_type: data_type.clone(),
            nullable,
        }))
    }

    fn lambda(&mut self, depth: usize, sees: &[Col]) -> Expr {
        let count = 1 + self.rng.below(2);
        let parameters: Vec<Column> = (0..count)
            .map(|_| {
                let data_type = self.data_type();
                let nullable = self.rng.chance(50);
                self.column(data_type, nullable)
            })
            .collect();
        let before = self.variables.len();
        self.variables.extend(parameters.iter().map(|p| Col {
            id: p.id,
            data_type: p.data_type.clone(),
            nullable: p.nullable,
        }));
        let body = self.any(depth - 1, sees);
        self.variables.truncate(before);
        Expr::Lambda(Lambda {
            parameters,
            body: Box::new(body),
        })
    }

    fn nested(
        &mut self,
        depth: usize,
        outer: &[Col],
        build: impl FnOnce(&mut Gen) -> Plan,
    ) -> (Plan, Vec<ColumnId>) {
        self.scopes.push(outer.to_vec());
        self.used.push(BTreeSet::new());
        let saved = std::mem::take(&mut self.variables);
        let plan = build(self);
        self.variables = saved;
        self.scopes.pop();
        let used = self.used.pop().unwrap_or_default();
        let _ = depth;
        (plan, used.into_iter().collect())
    }

    fn one_column(&mut self, depth: usize, data_type: Option<&DataType>, not_null: bool) -> Plan {
        let input = self.plan(depth);
        let sees = shown(&input);
        let wanted = data_type.cloned().unwrap_or_else(|| self.data_type());
        let value = self.typed(depth, &sees, &wanted, not_null);
        let column = self.column(wanted, value.nullable());
        input.project(vec![column.define(value)])
    }

    fn subquery_of(
        &mut self,
        depth: usize,
        sees: &[Col],
        data_type: &DataType,
        not_null: bool,
    ) -> Option<Expr> {
        if depth == 0 {
            return None;
        }
        let inner = depth - 1;
        let boolean = matches!(data_type, DataType::Boolean);
        let kind = if boolean { self.rng.below(4) } else { 0 };
        if kind == 0 && not_null {
            return None;
        }
        Some(match kind {
            0 => {
                let wanted = data_type.clone();
                let (plan, correlation) =
                    self.nested(inner, sees, |g| g.one_column(inner, Some(&wanted), false));
                Expr::Subquery(Subquery {
                    kind: SubqueryKind::Scalar,
                    plan: Box::new(plan),
                    correlation,
                    data_type: data_type.clone(),
                    nullable: true,
                })
            }
            1 => {
                let (plan, correlation) = self.nested(inner, sees, |g| g.plan(inner));
                Expr::Subquery(Subquery {
                    kind: SubqueryKind::Exists,
                    plan: Box::new(plan),
                    correlation,
                    data_type: DataType::Boolean,
                    nullable: false,
                })
            }
            2 => {
                let value_type = self.data_type();
                let value = self.typed(inner, sees, &value_type, false);
                let (plan, correlation) = self.nested(inner, sees, |g| {
                    g.one_column(inner, Some(&value_type), false)
                });
                let floor = value.nullable() || plan.shows().iter().any(|s| s.nullable);
                if not_null && floor {
                    return None;
                }
                let nullable = floor || (!not_null && self.rng.chance(30));
                Expr::Subquery(Subquery {
                    kind: SubqueryKind::In {
                        values: vec![value],
                    },
                    plan: Box::new(plan),
                    correlation,
                    data_type: DataType::Boolean,
                    nullable,
                })
            }
            _ => {
                let value_type = self.data_type();
                let value = self.typed(inner, sees, &value_type, false);
                let (plan, correlation) =
                    self.nested(inner, sees, |g| g.one_column(inner, None, false));
                let column_type = plan
                    .shows()
                    .first()
                    .map_or(DataType::Null, |s| s.data_type.clone());
                let comparison = self.signature(
                    vec![value_type, column_type],
                    Output::Value {
                        data_type: DataType::Boolean,
                        nullable: true,
                    },
                );
                let quantifier = if self.rng.chance(50) {
                    Quantifier::Any
                } else {
                    Quantifier::All
                };
                let nullable = !not_null;
                Expr::Subquery(Subquery {
                    kind: SubqueryKind::Quantified {
                        value: Box::new(value),
                        comparison,
                        quantifier,
                    },
                    plan: Box::new(plan),
                    correlation,
                    data_type: DataType::Boolean,
                    nullable,
                })
            }
        })
    }

    pub fn table(&mut self) -> TableRef {
        let count = 1 + self.rng.below(4);
        let with_ids = self.rng.chance(50);
        let fields: Vec<Field> = (0..count)
            .map(|index| {
                let data_type = self.data_type();
                let field = Field::new(format!("c{index}"), data_type, self.rng.chance(50));
                if with_ids {
                    field.with_id(FieldId::new(i32::try_from(index).unwrap() + 1))
                } else {
                    field
                }
            })
            .collect();
        let metadata = if self.rng.chance(30) {
            Schema::new(vec![
                Field::new("_file", DataType::string(), false).with_id(FieldId::new(2_147_483_646)),
            ])
        } else {
            Schema::default()
        };
        let catalog = if self.rng.chance(70) {
            CatalogRef::Named("ice".to_string())
        } else {
            CatalogRef::Session
        };
        let selector = match self.rng.below(8) {
            0 => Selector::Snapshot(7),
            1 => Selector::Timestamp(1_700_000_000_000_000),
            2 => Selector::Branch("b0".to_string()),
            3 => Selector::Tag("t\"1".to_string()),
            4 => Selector::Version("v1".to_string()),
            _ => Selector::Current,
        };
        TableRef {
            catalog,
            name: vec!["ns".to_string(), format!("t{}", self.rng.below(9))],
            schema: Schema::new(fields),
            metadata,
            snapshot: if self.rng.chance(50) {
                Some(i64::try_from(self.rng.next() % 1000).unwrap())
            } else {
                None
            },
            selector,
        }
    }

    pub fn scan(&mut self, table: TableRef, row_id: bool) -> Scan {
        let mut columns = Vec::new();
        for (index, field) in table.schema.fields().iter().enumerate() {
            if row_id || columns.is_empty() || self.rng.chance(70) {
                columns.push(ScanColumn {
                    column: self.ids.column(
                        field.name(),
                        field.data_type().clone(),
                        field.nullable(),
                    ),
                    source: ScanSource::Field(u32::try_from(index).unwrap()),
                });
            }
        }
        if let Some(field) = table.metadata.fields().first()
            && self.rng.chance(50)
        {
            columns.push(ScanColumn {
                column: self
                    .ids
                    .column(field.name(), field.data_type().clone(), field.nullable()),
                source: ScanSource::Metadata(0),
            });
        }
        if row_id || self.rng.chance(5) {
            let column = self.ids.column("_row_id", DataType::Long, false);
            self.row_ids.insert(column.id);
            columns.push(ScanColumn {
                column,
                source: ScanSource::RowId,
            });
        }
        Scan { table, columns }
    }

    fn sort_keys(&mut self, depth: usize, sees: &[Col]) -> Vec<SortKey> {
        (0..self.rng.below(3))
            .map(|_| {
                let value = self.any(depth, sees);
                let ascending = self.rng.chance(50);
                let nulls_first = self.rng.chance(50);
                value.sort(ascending, nulls_first)
            })
            .collect()
    }

    fn aggregate_call(
        &mut self,
        depth: usize,
        sees: &[Col],
        output: (DataType, bool),
    ) -> AggregateCall {
        let arguments: Vec<Expr> = (0..self.rng.below(3))
            .map(|_| self.any(depth, sees))
            .collect();
        let signature = self.signature(
            arguments.iter().map(Expr::data_type).collect(),
            Output::Value {
                data_type: output.0,
                nullable: output.1,
            },
        );
        let filter = if self.rng.chance(30) {
            Some(self.boolean(depth, sees))
        } else {
            None
        };
        let order = self.sort_keys(depth, sees);
        AggregateCall {
            signature,
            arguments,
            distinct: self.rng.chance(30),
            filter,
            order,
        }
    }

    fn bound(&mut self, depth: usize, sees: &[Col]) -> FrameBound {
        match self.rng.below(5) {
            0 => FrameBound::UnboundedPreceding,
            1 => FrameBound::Preceding(self.typed(depth, sees, &DataType::Long, true)),
            2 => FrameBound::CurrentRow,
            3 => FrameBound::Following(self.typed(depth, sees, &DataType::Long, true)),
            _ => FrameBound::UnboundedFollowing,
        }
    }

    fn items(&mut self, depth: usize, sees: &[Col]) -> Vec<ProjectItem> {
        let mut items: Vec<ProjectItem> = Vec::new();
        for col in sees {
            if self.rng.chance(50) && !self.row_ids.contains(&col.id) {
                items.push(ProjectItem::Keep(reference(col)));
            }
        }
        for _ in 0..self.rng.below(3) {
            let value = self.any(depth, sees);
            let column = self.column(value.data_type(), value.nullable());
            items.push(column.define(value));
        }
        items
    }

    #[expect(clippy::too_many_lines, reason = "one arm per operator kind")]
    pub fn plan(&mut self, depth: usize) -> Plan {
        let expr_depth = depth.min(2);
        let choice = if depth == 0 {
            self.rng.below(2)
        } else {
            self.rng.below(12)
        };
        match choice {
            0 => {
                let table = self.table();
                Plan::Scan(self.scan(table, false))
            }
            1 => {
                let count = self.rng.below(3);
                let types: Vec<DataType> = (0..count).map(|_| self.data_type()).collect();
                let rows: Vec<Vec<Expr>> = (0..=self.rng.below(2))
                    .map(|_| {
                        types
                            .iter()
                            .map(|t| self.typed(expr_depth.min(1), &[], t, false))
                            .collect()
                    })
                    .collect();
                let columns = types
                    .iter()
                    .enumerate()
                    .map(|(index, t)| {
                        let nullable =
                            rows.iter().any(|row| row[index].nullable()) || self.rng.chance(20);
                        self.column(t.clone(), nullable)
                    })
                    .collect();
                Plan::values(columns, rows)
            }
            2 => {
                let input = self.plan(depth - 1);
                let sees = shown(&input);
                let items = self.items(expr_depth, &sees);
                input.project(items)
            }
            3 => {
                let input = self.plan(depth - 1);
                let sees = shown(&input);
                let condition = self.boolean(expr_depth, &sees);
                input.filter(condition)
            }
            4 => {
                let left = self.plan(depth - 1);
                let right = self.plan(depth - 1);
                let mut both = shown(&left);
                both.extend(shown(&right));
                let kind = [
                    JoinKind::Inner,
                    JoinKind::Left,
                    JoinKind::Right,
                    JoinKind::Full,
                    JoinKind::Semi,
                    JoinKind::Anti,
                ][self.rng.below(6)];
                let condition = if self.rng.chance(80) {
                    Some(self.boolean(expr_depth, &both))
                } else {
                    None
                };
                left.join(right, kind, condition)
            }
            5 => {
                let outer = self.plan(depth - 1);
                let outer_shown = shown(&outer);
                let single = self.rng.below(6);
                let (inner, correlation) = self.nested(depth - 1, &outer_shown, |g| {
                    if single == 4 {
                        g.one_column(depth - 1, None, false)
                    } else {
                        g.plan(depth - 1)
                    }
                });
                let kind = match single {
                    0 => DependentKind::Inner,
                    1 => DependentKind::Left,
                    2 => DependentKind::Semi,
                    3 => DependentKind::Anti,
                    4 => DependentKind::Single,
                    _ => {
                        let nullable = self.rng.chance(50);
                        DependentKind::Mark(self.column(DataType::Boolean, nullable))
                    }
                };
                let mut both = outer_shown;
                both.extend(shown(&inner));
                let condition = if self.rng.chance(50) {
                    Some(self.boolean(expr_depth, &both))
                } else {
                    None
                };
                outer.dependent_join(inner, kind, condition, correlation)
            }
            6 => {
                let input = self.plan(depth - 1);
                let sees = shown(&input);
                let keys = self.items(expr_depth, &sees);
                let grouping = if self.rng.chance(40) && !keys.is_empty() {
                    let groups = (0..=self.rng.below(3))
                        .map(|_| {
                            (0..keys.len())
                                .filter(|_| self.rng.chance(50))
                                .map(|i| u32::try_from(i).unwrap())
                                .collect()
                        })
                        .collect();
                    Grouping::Sets {
                        sets: groups,
                        id: self.column(DataType::Long, false),
                    }
                } else {
                    Grouping::Plain
                };
                let aggregates = (0..self.rng.below(3))
                    .map(|_| {
                        let data_type = self.data_type();
                        let nullable = self.rng.chance(50);
                        let call =
                            self.aggregate_call(expr_depth, &sees, (data_type.clone(), nullable));
                        AggregateDef {
                            column: self.column(data_type, nullable),
                            call,
                        }
                    })
                    .collect();
                input.aggregate(keys, grouping, aggregates)
            }
            7 => {
                let input = self.plan(depth - 1);
                let sees = shown(&input);
                let functions = (0..=self.rng.below(2))
                    .map(|_| {
                        let data_type = self.data_type();
                        let nullable = self.rng.chance(50);
                        let function = if self.rng.chance(50) {
                            WindowFunction::Aggregate(Box::new(self.aggregate_call(
                                expr_depth,
                                &sees,
                                (data_type.clone(), nullable),
                            )))
                        } else {
                            let arguments: Vec<Expr> = (0..self.rng.below(2))
                                .map(|_| self.any(expr_depth, &sees))
                                .collect();
                            let signature = self.signature(
                                arguments.iter().map(Expr::data_type).collect(),
                                Output::Value {
                                    data_type: data_type.clone(),
                                    nullable,
                                },
                            );
                            WindowFunction::Window(Call {
                                signature,
                                arguments,
                            })
                        };
                        let partition = (0..self.rng.below(2))
                            .map(|_| self.any(expr_depth, &sees))
                            .collect();
                        let order = self.sort_keys(expr_depth, &sees);
                        let unit = if self.rng.chance(50) {
                            FrameUnit::Rows
                        } else {
                            FrameUnit::Range
                        };
                        let start = self.bound(expr_depth, &sees);
                        let end = self.bound(expr_depth, &sees);
                        WindowDef {
                            column: self.column(data_type, nullable),
                            call: WindowCall {
                                function,
                                partition,
                                order,
                                frame: Frame { unit, start, end },
                            },
                        }
                    })
                    .collect();
                input.window(functions)
            }
            8 => {
                let input = self.plan(depth - 1);
                let sees = shown(&input);
                let arguments: Vec<Expr> = (0..self.rng.below(3))
                    .map(|_| self.any(expr_depth, &sees))
                    .collect();
                let made: Vec<OutputColumn> = (0..=self.rng.below(2))
                    .map(|index| OutputColumn {
                        name: format!("col{index}"),
                        data_type: self.data_type(),
                        nullable: self.rng.chance(50),
                    })
                    .collect();
                let outer = self.rng.chance(30);
                let columns = made
                    .iter()
                    .map(|m| self.column(m.data_type.clone(), m.nullable || outer))
                    .collect();
                let signature = self.signature(
                    arguments.iter().map(Expr::data_type).collect(),
                    Output::Columns(made),
                );
                input.generate(
                    Call {
                        signature,
                        arguments,
                    },
                    outer,
                    columns,
                )
            }
            9 => {
                let input = self.plan(depth - 1);
                let sees = shown(&input);
                let mut keys = self.sort_keys(expr_depth, &sees);
                if keys.is_empty() {
                    keys.push(Expr::Literal(Scalar::Integer(1)).sort(true, true));
                }
                input.sort(keys)
            }
            10 => {
                let input = self.plan(depth - 1);
                let offset = self.rng.next() % 3;
                let fetch = if self.rng.chance(70) {
                    Some(self.rng.next() % 10)
                } else {
                    None
                };
                input.limit(offset, fetch)
            }
            _ => self.set_operation(depth),
        }
    }

    fn set_operation(&mut self, depth: usize) -> Plan {
        let kind = [SetKind::Union, SetKind::Intersect, SetKind::Except][self.rng.below(3)];
        let count = if kind == SetKind::Union {
            2 + self.rng.below(2)
        } else {
            2
        };
        let types: Vec<DataType> = (0..=self.rng.below(2)).map(|_| self.data_type()).collect();
        let mut inputs = Vec::with_capacity(count);
        let mut nullability: Vec<Vec<bool>> = Vec::with_capacity(count);
        for _ in 0..count {
            let input = self.plan(depth - 1);
            let sees = shown(&input);
            let items: Vec<ProjectItem> = types
                .iter()
                .map(|t| {
                    let value = self.typed(depth.min(2), &sees, t, false);
                    let column = self.column(t.clone(), value.nullable());
                    column.define(value)
                })
                .collect();
            let projected = input.project(items);
            nullability.push(shown(&projected).iter().map(|c| c.nullable).collect());
            inputs.push(projected);
        }
        let columns = types
            .iter()
            .enumerate()
            .map(|(position, t)| {
                let at: Vec<bool> = nullability.iter().map(|n| n[position]).collect();
                let nullable = match kind {
                    SetKind::Union => at.iter().any(|n| *n),
                    SetKind::Intersect => at.iter().all(|n| *n),
                    SetKind::Except => at[0],
                };
                self.column(t.clone(), nullable)
            })
            .collect();
        Plan::set_operation(kind, self.rng.chance(50), inputs, columns)
    }
}

pub fn scan_shown(scan: &Scan) -> Vec<Col> {
    scan.columns
        .iter()
        .map(|read| Col {
            id: read.column.id,
            data_type: read.column.data_type.clone(),
            nullable: read.column.nullable,
        })
        .collect()
}

pub fn clone_table(table: &TableRef) -> TableRef {
    table.clone()
}

pub fn statements(count: usize, seed: u64) -> Vec<Statement> {
    (0..count)
        .map(|index| {
            let mut generator = Gen::new(seed.wrapping_mul(1_000_003).wrapping_add(index as u64));
            generator.statement(1 + index % 4)
        })
        .collect()
}
