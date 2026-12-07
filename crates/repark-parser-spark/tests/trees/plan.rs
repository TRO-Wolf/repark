use repark_plan_spec::{
    ExprKind, FilterClause, JoinCondition, JoinKind, Relation, RelationKind, SetOp, Statement,
    StatementKind, TimeTravel,
};
use repark_types::Scalar;

use super::shape::{Shape, quote};

fn java_double(value: f64) -> String {
    if value == 0.0 {
        return if value.is_sign_negative() {
            "-0.0".to_string()
        } else {
            "0.0".to_string()
        };
    }
    let magnitude = value.abs();
    if (1e-3..1e7).contains(&magnitude) {
        let shown = format!("{value}");
        if shown.contains('.') {
            shown
        } else {
            format!("{shown}.0")
        }
    } else {
        let shown = format!("{value:e}");
        let (mantissa, exponent) = shown.split_once('e').unwrap_or((shown.as_str(), "0"));
        let mantissa = if mantissa.contains('.') {
            mantissa.to_string()
        } else {
            format!("{mantissa}.0")
        };
        format!("{mantissa}E{exponent}")
    }
}

impl Shape {
    fn strings(&mut self, tag: &str, names: &[String]) {
        self.push(&format!(" ({tag}"));
        for name in names {
            self.push(&format!(" {}", quote(name)));
        }
        self.push(")");
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per relation kind of the shape table"
    )]
    pub fn relation(&mut self, relation: &Relation) {
        let origin = &relation.origin;
        match &relation.kind {
            RelationKind::Table {
                name,
                options,
                time_travel,
                streaming,
            } => {
                self.open("table", origin);
                self.push(" ");
                self.name(name);
                if !options.is_empty() {
                    let mut pairs: Vec<(String, String)> = options
                        .iter()
                        .map(|property| {
                            let value = match property.value.as_ref().map(|value| &value.kind) {
                                Some(ExprKind::Literal {
                                    value: Scalar::String(text, _),
                                }) => text.clone(),
                                Some(_) | None => String::new(),
                            };
                            (property.key.clone(), value)
                        })
                        .collect();
                    pairs.sort();
                    self.push(" (opts");
                    for (key, value) in pairs {
                        self.push(&format!(" ({} {})", quote(&key), quote(&value)));
                    }
                    self.push(")");
                }
                if *streaming {
                    self.push(" stream");
                }
                match time_travel {
                    Some(TimeTravel::Version { version }) => {
                        self.push(&format!(" (tt version {})", quote(version)));
                    }
                    Some(TimeTravel::Timestamp { at }) => {
                        self.push(" (tt timestamp ");
                        self.expr(at);
                        self.push(")");
                    }
                    None => {}
                }
                self.push(")");
            }
            RelationKind::Alias {
                input,
                name,
                columns,
                qualifier,
            } => {
                self.open("alias", origin);
                self.push(&format!(" {}", quote(name)));
                if !qualifier.is_empty() {
                    self.strings("qualifier", qualifier);
                }
                if let RelationKind::Values { rows, .. } = &input.kind {
                    let names: Vec<String> = if columns.is_empty() {
                        (1..=rows.first().map_or(0, Vec::len))
                            .map(|index| format!("col{index}"))
                            .collect()
                    } else {
                        columns.clone()
                    };
                    self.strings("cols", &names);
                } else if !columns.is_empty() {
                    self.strings("cols", columns);
                }
                self.push(" ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Values { rows, .. } => {
                self.open("values", origin);
                for row in rows {
                    self.push(" (row");
                    self.kids(row);
                    self.push(")");
                }
                self.push(")");
            }
            RelationKind::OneRow {} => {
                self.open("onerow", origin);
                self.push(")");
            }
            RelationKind::Function { name, args } => {
                self.open("function", origin);
                self.push(" ");
                self.name(name);
                self.kids(args);
                self.push(")");
            }
            RelationKind::Project { input, items } => {
                self.open("project", origin);
                self.push(" (items");
                self.kids(items);
                self.push(") ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Filter {
                input,
                condition,
                clause,
            } => {
                self.open("filter", origin);
                self.push(match clause {
                    FilterClause::Where | FilterClause::Qualify => " where ",
                    FilterClause::Having => " having ",
                });
                self.expr(condition);
                self.push(" ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Join {
                left,
                right,
                kind,
                condition,
                lateral,
            } => {
                self.open("join", origin);
                let kind = match kind {
                    JoinKind::Inner => "inner",
                    JoinKind::Cross => "cross",
                    JoinKind::LeftOuter => "left",
                    JoinKind::RightOuter => "right",
                    JoinKind::FullOuter => "full",
                    JoinKind::LeftSemi => "semi",
                    JoinKind::LeftAnti => "anti",
                };
                self.push(&format!(
                    " {kind}{}",
                    if *lateral { " lateral" } else { "" }
                ));
                match condition {
                    JoinCondition::Absent => self.push(" -"),
                    JoinCondition::Natural => self.push(" natural"),
                    JoinCondition::Using { columns } => self.strings("using", columns),
                    JoinCondition::On { condition } => {
                        self.push(" (on ");
                        self.expr(condition);
                        self.push(")");
                    }
                }
                self.push(" ");
                self.relation(left);
                self.push(" ");
                self.relation(right);
                self.push(")");
            }
            RelationKind::Aggregate {
                input,
                grouping,
                items,
            } => {
                self.open("aggregate", origin);
                self.push(" (group");
                self.kids(grouping);
                self.push(") (items");
                self.kids(items);
                self.push(") ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Pivot {
                input,
                column,
                values,
                aggregates,
                ..
            } => {
                self.open("pivot", origin);
                self.push(" ");
                self.expr(column);
                self.push(" (values");
                self.kids(values);
                self.push(") (aggs");
                self.kids(aggregates);
                self.push(") ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Unpivot {
                input,
                values,
                aliases,
                variable_column,
                value_columns,
                ..
            } => {
                self.open("unpivot", origin);
                self.push(&format!(" {}", quote(variable_column)));
                self.strings("valuecols", value_columns);
                self.push(" (values");
                for set in values.iter().flatten() {
                    self.push(" (set");
                    self.kids(set);
                    self.push(")");
                }
                self.push(")");
                if aliases.iter().any(Option::is_some) {
                    self.push(" (aliases");
                    for alias in aliases {
                        match alias {
                            Some(name) => self.push(&format!(" {}", quote(name))),
                            None => self.push(" -"),
                        }
                    }
                    self.push(")");
                }
                self.push(" ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Sort {
                input,
                order,
                global,
            } => {
                self.open("sort", origin);
                self.push(if *global {
                    " global (order"
                } else {
                    " local (order"
                });
                for item in order {
                    self.push(" ");
                    self.sort(item);
                }
                self.push(") ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Limit { input, count } => {
                self.open("limit", origin);
                self.push(" ");
                match count {
                    Some(count) => self.expr(count),
                    None => self.push("-"),
                }
                self.push(" ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Offset { input, count } => {
                self.open("offset", origin);
                self.push(" ");
                self.expr(count);
                self.push(" ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::SetOperation {
                left,
                right,
                op,
                all,
                by_name,
                allow_missing,
            } => {
                self.open("setop", origin);
                let op = match op {
                    SetOp::Union => "union",
                    SetOp::Intersect => "intersect",
                    SetOp::Except => "except",
                };
                let by = match (by_name, allow_missing) {
                    (true, true) => " byname_missing",
                    (true, false) => " byname",
                    (false, true | false) => "",
                };
                self.push(&format!(
                    " {op} {}{by} ",
                    if *all { "all" } else { "distinct" }
                ));
                self.relation(left);
                self.push(" ");
                self.relation(right);
                self.push(")");
            }
            RelationKind::Distinct { input, .. } => {
                self.open("distinct", origin);
                self.push(" ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::With {
                input,
                ctes,
                recursive,
            } => {
                self.open("with", origin);
                if *recursive {
                    self.push(" recursive");
                }
                for cte in ctes {
                    self.push(" (cte");
                    self.span(&cte.origin);
                    self.push(&format!(" {}", quote(&cte.name)));
                    if !cte.columns.is_empty() {
                        self.strings("cols", &cte.columns);
                    }
                    if let Some(level) = cte.max_level {
                        self.push(&format!(" (maxrec {level})"));
                    }
                    self.push(" ");
                    self.relation(&cte.query);
                    self.push(")");
                }
                self.push(" ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::WindowDefinitions { input, windows } => {
                self.open("windows", origin);
                let mut sorted: Vec<_> = windows.iter().collect();
                sorted.sort_by(|left, right| left.name.cmp(&right.name));
                for window in sorted {
                    self.push(&format!(" (w {} ", quote(&window.name)));
                    self.window(&window.spec);
                    self.push(")");
                }
                self.push(" ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Sample {
                input,
                lower,
                upper,
                with_replacement,
                seed,
                ..
            } => {
                self.open("sample", origin);
                let seed = seed.map_or("*".to_string(), |seed| seed.to_string());
                self.push(&format!(
                    " {} {} {} seed={seed} ",
                    java_double(*lower),
                    java_double(*upper),
                    if *with_replacement { "repl" } else { "norepl" }
                ));
                self.relation(input);
                self.push(")");
            }
            RelationKind::Generate {
                input,
                generator,
                outer,
                alias,
                columns,
            } => {
                self.open("generate", origin);
                if *outer {
                    self.push(" outer");
                }
                self.push(&format!(
                    " {}",
                    alias.as_deref().map_or("-".to_string(), quote)
                ));
                self.strings("cols", columns);
                self.push(" ");
                self.expr(generator);
                self.push(" ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Hint {
                input,
                name,
                parameters,
            } => {
                self.open("hint", origin);
                self.push(&format!(" {} (params", quote(name)));
                self.kids(parameters);
                self.push(") ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::PipeOperator { input } => {
                self.open("pipeop", origin);
                self.push(" ");
                self.relation(input);
                self.push(")");
            }
            RelationKind::Repartition { input, keys, .. } => {
                self.open("repartition", origin);
                self.push(" (keys");
                if let repark_plan_spec::RepartitionKeys::Hash { keys } = keys {
                    self.kids(keys);
                }
                self.push(") ");
                self.relation(input);
                self.push(")");
            }
            other => {
                self.open(
                    &format!("?{other:?}").chars().take(30).collect::<String>(),
                    origin,
                );
                self.push(")");
            }
        }
    }
}

pub fn of_statement(statement: &Statement) -> Shape {
    let mut shape = Shape::default();
    match &statement.kind {
        StatementKind::Query { query } => shape.relation(query),
        other => shape.push(&format!("?{other:?}").chars().take(30).collect::<String>()),
    }
    shape
}
