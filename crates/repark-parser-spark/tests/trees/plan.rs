use repark_plan_spec::{
    Assignment, Cte, Expr, ExprKind, FilterClause, InsertMode, InsertTarget, JoinCondition,
    JoinKind, MergeAction, MergeClause, MergeWhen, PartitionValue, Property, Relation,
    RelationKind, SetOp, Statement, StatementKind, TimeTravel,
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
                self.ctes(ctes, *recursive);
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

thread_local! {
    static PARTITION_TEXT: std::cell::RefCell<(String, String)> =
        const { std::cell::RefCell::new((String::new(), String::new())) };
}

pub fn partition_text(text: &str, setting: &str) {
    PARTITION_TEXT.with(|cell| *cell.borrow_mut() = (text.to_string(), setting.to_string()));
}

pub fn statement_text() -> String {
    PARTITION_TEXT.with(|cell| cell.borrow().0.clone())
}

pub fn statement_into(shape: &mut Shape, statement: &Statement) {
    shape.statement(statement);
}

fn written_text(expr: &Expr) -> Option<String> {
    let span = expr.origin.span()?;
    PARTITION_TEXT.with(|cell| {
        let (text, _) = &*cell.borrow();
        let written: String = text
            .chars()
            .skip(span.start)
            .take(span.stop + 1 - span.start)
            .collect();
        let mut out = String::new();
        let mut quote: Option<char> = None;
        for character in written.chars() {
            if let Some(open) = quote {
                if character == open {
                    quote = None;
                }
            } else if character == '\'' || character == '"' {
                quote = Some(character);
            } else if character.is_whitespace() {
                continue;
            }
            out.push(character);
        }
        Some(out)
    })
}

pub fn spark_string(value: &Expr) -> String {
    let expr = value;
    let ExprKind::Literal { value } = &value.kind else {
        return "?".to_string();
    };
    let setting = PARTITION_TEXT.with(|cell| cell.borrow().1.clone());
    if matches!(value, Scalar::Null(_)) && setting == "nullpart" {
        return quote("null");
    }
    if setting == "keeppart" && !matches!(value, Scalar::Null(_) | Scalar::String(..)) {
        return quote(&written_text(expr).unwrap_or_default());
    }
    let inner = |sql: String| {
        sql.split_once('\'')
            .and_then(|(_, rest)| rest.strip_suffix('\''))
            .map_or(sql.clone(), str::to_string)
    };
    let text = match value {
        Scalar::Null(_) => return "null".to_string(),
        Scalar::String(text, _) => text.clone(),
        Scalar::Boolean(truth) => truth.to_string(),
        Scalar::Byte(number) => number.to_string(),
        Scalar::Short(number) => number.to_string(),
        Scalar::Integer(number) => number.to_string(),
        Scalar::Long(number) => number.to_string(),
        Scalar::Float(number) => java_double(f64::from(*number)),
        Scalar::Double(number) => java_double(*number),
        Scalar::Binary(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Scalar::Timestamp(_) if setting == "zone" => {
            let rules = super::zones::fixture();
            let zone =
                repark_types::ZoneName::Region("America/Los_Angeles".to_string()).zone(&rules);
            inner(zone.map_or_else(|| value.sql(), |zone| value.sql_in(zone)))
        }
        Scalar::Date(_) | Scalar::Timestamp(_) | Scalar::TimestampNtz(_) | Scalar::Time(_) => {
            inner(value.sql())
        }
        Scalar::Decimal(_)
        | Scalar::Char(_)
        | Scalar::CalendarInterval(_)
        | Scalar::YearMonthInterval(_)
        | Scalar::DayTimeInterval(_)
        | Scalar::Array(_)
        | Scalar::Map(_)
        | Scalar::Struct(_) => value.sql().trim_end_matches("BD").to_string(),
    };
    quote(&text)
}

impl Shape {
    fn ctes(&mut self, ctes: &[Cte], recursive: bool) {
        if recursive {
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
    }

    fn partition(&mut self, partition: &[PartitionValue]) {
        if partition.is_empty() {
            return;
        }
        let mut pairs: Vec<(String, String)> = partition
            .iter()
            .map(|value| {
                let shown = value.value.as_ref().map_or("-".to_string(), spark_string);
                (value.column.clone(), shown)
            })
            .collect();
        pairs.sort();
        self.push(" (part");
        for (column, shown) in pairs {
            self.push(&format!(" ({} {shown})", quote(&column)));
        }
        self.push(")");
    }

    fn assignments(&mut self, assignments: &[Assignment]) {
        self.push(" (set");
        for assignment in assignments {
            self.push(" ");
            self.open("assign", &assignment.origin);
            self.push(" ");
            self.expr(&assignment.target);
            self.push(" ");
            self.expr(&assignment.value);
            self.push(")");
        }
        self.push(")");
    }

    fn condition(&mut self, condition: Option<&Expr>) {
        match condition {
            Some(condition) => {
                self.push(" ");
                self.expr(condition);
            }
            None => self.push(" -"),
        }
    }

    fn clause(&mut self, clause: &MergeClause) {
        let (tag, assignments) = match &clause.action {
            MergeAction::Delete => ("delete", None),
            MergeAction::Update { assignments } => ("update", Some(assignments)),
            MergeAction::UpdateAll => ("updatestar", None),
            MergeAction::Insert { assignments } => ("insert", Some(assignments)),
            MergeAction::InsertAll => ("insertstar", None),
        };
        self.open(tag, &clause.origin);
        self.condition(clause.condition.as_ref());
        if let Some(assignments) = assignments {
            self.assignments(assignments);
        }
        self.push(")");
    }

    fn directory(
        &mut self,
        local: bool,
        path: Option<&String>,
        format: Option<&String>,
        options: &[Property],
    ) {
        let option = |key: &str| {
            options
                .iter()
                .find(|property| property.key.eq_ignore_ascii_case(key))
                .and_then(
                    |property| match property.value.as_ref().map(|value| &value.kind) {
                        Some(ExprKind::Literal {
                            value: Scalar::String(text, _),
                        }) => Some(text.clone()),
                        Some(_) | None => None,
                    },
                )
        };
        let location = match path {
            Some(path) if local && !path.contains(':') => format!("file:{path}"),
            Some(path) => path.clone(),
            None => option("path").unwrap_or_default(),
        };
        self.push(&format!(" (path {})", quote(&location)));
        self.push(&format!(
            " (provider {})",
            format.map_or("-".to_string(), |format| quote(format))
        ));
        let mut pairs: Vec<(String, String)> = options
            .iter()
            .filter(|property| !property.key.eq_ignore_ascii_case("path"))
            .map(|property| {
                (
                    property.key.clone(),
                    option(&property.key).unwrap_or_default(),
                )
            })
            .collect();
        pairs.sort();
        if !pairs.is_empty() {
            self.push(" (opts");
            for (key, value) in pairs {
                self.push(&format!(" ({} {})", quote(&key), quote(&value)));
            }
            self.push(")");
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per statement kind of the shape table"
    )]
    fn statement(&mut self, statement: &Statement) {
        let origin = &statement.origin;
        match &statement.kind {
            StatementKind::Query { query } => self.relation(query),
            StatementKind::Insert {
                target,
                columns,
                by_name,
                partition,
                if_not_exists,
                mode,
                source,
            } => {
                match target {
                    InsertTarget::Table { table } => {
                        self.open("insert", origin);
                        self.push(" ");
                        self.relation(table);
                    }
                    InsertTarget::Directory {
                        local,
                        path,
                        format,
                        options,
                    } => {
                        self.open("insertdir", origin);
                        self.directory(*local, path.as_ref(), format.as_ref(), options);
                    }
                }
                if !columns.is_empty() {
                    self.strings("cols", columns);
                }
                self.partition(partition);
                match mode {
                    InsertMode::Into => {}
                    InsertMode::Overwrite => {
                        if matches!(target, InsertTarget::Table { .. }) {
                            self.push(" overwrite");
                        }
                    }
                    InsertMode::ReplaceWhere { condition } => {
                        self.push(" (replace ");
                        self.expr(condition);
                        self.push(")");
                    }
                }
                if *if_not_exists {
                    self.push(" ifne");
                }
                if *by_name {
                    self.push(" byname");
                }
                self.push(" ");
                self.relation(source);
                self.push(")");
            }
            StatementKind::MultiInsert { inserts } => {
                self.open("multiinsert", origin);
                for insert in inserts {
                    self.push(" ");
                    self.statement(insert);
                }
                self.push(")");
            }
            StatementKind::Delete { target, condition } => {
                self.open("delete", origin);
                self.push(" ");
                self.relation(target);
                let always = condition.as_ref().is_some_and(|condition| {
                    matches!(
                        condition.kind,
                        ExprKind::Literal {
                            value: Scalar::Boolean(true)
                        }
                    )
                });
                self.condition(condition.as_ref().filter(|_| !always));
                self.push(")");
            }
            StatementKind::Update {
                target,
                assignments,
                condition,
            } => {
                self.open("update", origin);
                self.push(" ");
                self.relation(target);
                self.assignments(assignments);
                self.condition(condition.as_ref());
                self.push(")");
            }
            StatementKind::Merge {
                target,
                source,
                condition,
                clauses,
                schema_evolution,
            } => {
                self.open("merge", origin);
                if *schema_evolution {
                    self.push(" evolution");
                }
                self.push(" ");
                self.relation(target);
                self.push(" ");
                self.relation(source);
                self.push(" (on ");
                self.expr(condition);
                self.push(")");
                for (tag, when) in [
                    ("matched", MergeWhen::Matched),
                    ("notmatched", MergeWhen::NotMatched),
                    ("bysource", MergeWhen::NotMatchedBySource),
                ] {
                    self.push(&format!(" ({tag}"));
                    for clause in clauses.iter().filter(|clause| {
                        std::mem::discriminant(&clause.when) == std::mem::discriminant(&when)
                    }) {
                        self.push(" ");
                        self.clause(clause);
                    }
                    self.push(")");
                }
                self.push(")");
            }
            StatementKind::With {
                ctes,
                recursive,
                statement,
            } => {
                self.open("with", origin);
                self.ctes(ctes, *recursive);
                self.push(" ");
                self.statement(statement);
                self.push(")");
            }
            other => self.command(origin, other),
        }
    }
}

pub fn of_statement(statement: &Statement) -> Shape {
    let mut shape = Shape::default();
    shape.statement(statement);
    shape
}
