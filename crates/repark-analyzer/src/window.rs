use repark_error::Error;
use repark_function_api::{Declaration, Kind};
use repark_plan_logical::{
    Expr as Bound, Frame, FrameBound, FrameUnit, Plan, Reference, SortKey, Window, WindowCall,
    WindowDef, WindowFunction,
};
use repark_plan_spec::{
    CallScope, Expr, ExprKind, FrameBound as Written, FrameKind, NullTreatment, Origin, Relation,
    RelationKind, SortItem, UnaryOp, WindowFrame, WindowSpec,
};
use repark_types::{DataType, Scalar};

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::output::Shape;
use crate::rules::{
    BoundText, CastForm, Edge, FixedFrame, FrameCheck, FrameFault, Misplaced, Operand,
    WindowArgument, WindowName, WindowPlace, WindowRefusal,
};
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

struct Made {
    call: WindowCall,
    name: String,
    data_type: DataType,
    nullable: bool,
}

struct Edged {
    bound: FrameBound,
    text: BoundText,
}

#[derive(Clone, Copy)]
enum Ordinal {
    Null,
    Exact(i128, u32),
    Approx(f64),
}

struct Called<'e> {
    single: &'e str,
    arguments: Vec<&'e Expr>,
    distinct: bool,
    filter: Option<&'e Expr>,
    ignore: bool,
}

struct Applied {
    function: WindowFunction,
    shape: Shape,
    data_type: DataType,
    nullable: bool,
}

type Ordered = (Vec<SortKey>, Vec<(String, bool, bool)>);

type Texts<'t> = (&'t [String], &'t [(String, bool, bool)]);

fn edge(edge: Edge) -> FrameBound {
    match edge {
        Edge::UnboundedPreceding => FrameBound::UnboundedPreceding,
        Edge::CurrentRow => FrameBound::CurrentRow,
        Edge::UnboundedFollowing => FrameBound::UnboundedFollowing,
    }
}

fn written_edge(bound: &Written) -> Option<Edge> {
    match bound {
        Written::UnboundedPreceding => Some(Edge::UnboundedPreceding),
        Written::CurrentRow => Some(Edge::CurrentRow),
        Written::UnboundedFollowing => Some(Edge::UnboundedFollowing),
        Written::Value { .. } => None,
    }
}

fn unit_of(kind: &FrameKind) -> FrameUnit {
    match kind {
        FrameKind::Rows => FrameUnit::Rows,
        FrameKind::Range => FrameUnit::Range,
    }
}

fn integer(value: &Bound) -> Option<i64> {
    match value {
        Bound::Literal(Scalar::Integer(found)) => Some(i64::from(*found)),
        Bound::Literal(Scalar::Long(found)) => Some(*found),
        Bound::Call(call) if call.arguments.len() == 1 => integer(&call.arguments[0])
            .and_then(i64::checked_neg)
            .filter(|_| call.signature.id().name() == "negative"),
        Bound::Cast(cast) => integer(&cast.input),
        Bound::Literal(_)
        | Bound::Call(_)
        | Bound::Column(_)
        | Bound::Outer(_)
        | Bound::Variable(_)
        | Bound::Case(_)
        | Bound::Field(_)
        | Bound::Element(_)
        | Bound::Lambda(_)
        | Bound::Subquery(_) => None,
    }
}

fn literal_ordinal(value: &Scalar) -> Option<Ordinal> {
    let exact = |found: i128| Some(Ordinal::Exact(found, 0));
    match value {
        Scalar::Null(_) => Some(Ordinal::Null),
        Scalar::Byte(found) => exact(i128::from(*found)),
        Scalar::Short(found) => exact(i128::from(*found)),
        Scalar::Integer(found) => exact(i128::from(*found)),
        Scalar::Long(found) => exact(i128::from(*found)),
        Scalar::YearMonthInterval(found) => exact(i128::from(found.months())),
        Scalar::DayTimeInterval(found) => exact(i128::from(found.micros())),
        Scalar::Decimal(found) => Some(Ordinal::Exact(
            found.unscaled(),
            u32::from(found.data_type().scale()),
        )),
        Scalar::Float(found) => Some(Ordinal::Approx(f64::from(*found))),
        Scalar::Double(found) => Some(Ordinal::Approx(*found)),
        Scalar::Boolean(_)
        | Scalar::String(..)
        | Scalar::Char(_)
        | Scalar::Binary(_)
        | Scalar::Date(_)
        | Scalar::Timestamp(_)
        | Scalar::TimestampNtz(_)
        | Scalar::Time(_)
        | Scalar::CalendarInterval(_)
        | Scalar::Array(_)
        | Scalar::Map(_)
        | Scalar::Struct(_) => None,
    }
}

fn rescaled(value: i128, from: u32, to: u32) -> Option<Ordinal> {
    if to >= from {
        let widened = value.checked_mul(10i128.checked_pow(to - from)?)?;
        return Some(Ordinal::Exact(widened, to));
    }
    let unit = 10i128.checked_pow(from - to)?;
    let away = (value % unit).unsigned_abs().checked_mul(2)? >= unit.unsigned_abs();
    let whole = value / unit + if away { value.signum() } else { 0 };
    Some(Ordinal::Exact(whole, to))
}

fn cast_ordinal(found: Ordinal, target: &DataType) -> Option<Ordinal> {
    let integral = matches!(
        target,
        DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
    );
    let approximate = matches!(target, DataType::Float | DataType::Double);
    match found {
        Ordinal::Null => Some(Ordinal::Null),
        Ordinal::Exact(value, scale) if integral => {
            Some(Ordinal::Exact(value / 10i128.checked_pow(scale)?, 0))
        }
        Ordinal::Exact(value, scale) if approximate => format!("{value}e-{scale}")
            .parse()
            .ok()
            .map(Ordinal::Approx),
        Ordinal::Exact(value, scale) => {
            let DataType::Decimal(decimal) = target else {
                return None;
            };
            rescaled(value, scale, u32::from(decimal.scale()))
        }
        Ordinal::Approx(value) => approximate.then_some(Ordinal::Approx(value)),
    }
}

fn ordinal(value: &Bound) -> Option<Ordinal> {
    match value {
        Bound::Literal(scalar) => literal_ordinal(scalar),
        Bound::Call(call)
            if call.arguments.len() == 1 && call.signature.id().name() == "negative" =>
        {
            match ordinal(&call.arguments[0])? {
                Ordinal::Null => Some(Ordinal::Null),
                Ordinal::Exact(found, scale) => Some(Ordinal::Exact(found.checked_neg()?, scale)),
                Ordinal::Approx(found) => Some(Ordinal::Approx(-found)),
            }
        }
        Bound::Cast(cast) => cast_ordinal(ordinal(&cast.input)?, &cast.data_type),
        Bound::Call(_)
        | Bound::Column(_)
        | Bound::Outer(_)
        | Bound::Variable(_)
        | Bound::Case(_)
        | Bound::Field(_)
        | Bound::Element(_)
        | Bound::Lambda(_)
        | Bound::Subquery(_) => None,
    }
}

fn greater(low: &Bound, high: &Bound) -> Option<bool> {
    if !low.data_type().equals_ignore_field_ids(&high.data_type()) {
        return None;
    }
    match (ordinal(low)?, ordinal(high)?) {
        (Ordinal::Null, _) | (_, Ordinal::Null) => Some(false),
        (Ordinal::Exact(low, low_scale), Ordinal::Exact(high, high_scale)) => {
            let scale = low_scale.max(high_scale);
            let low = low.checked_mul(10i128.checked_pow(scale - low_scale)?)?;
            let high = high.checked_mul(10i128.checked_pow(scale - high_scale)?)?;
            Some(low > high)
        }
        (Ordinal::Approx(low), Ordinal::Approx(high)) => Some(low > high),
        (Ordinal::Exact(..), Ordinal::Approx(_)) | (Ordinal::Approx(_), Ordinal::Exact(..)) => None,
    }
}

fn reference(column: &repark_plan_logical::Column) -> Reference {
    Reference {
        id: column.id,
        data_type: column.data_type.clone(),
        nullable: column.nullable,
    }
}

pub(crate) fn windowed(input: Plan, functions: Vec<WindowDef>) -> Plan {
    if functions.is_empty() {
        return input;
    }
    Plan::Window(Window {
        input: Box::new(input),
        functions,
    })
}

fn fixed_matches(fixed: FixedFrame, written: &WindowFrame, arguments: &[&Expr]) -> bool {
    match fixed {
        FixedFrame::Edges(unit, start, end) => {
            unit_of(&written.kind) == unit
                && written_edge(&written.lower) == Some(start)
                && written_edge(&written.upper) == Some(end)
        }
        FixedFrame::Offset(sign) => {
            let offset = match arguments.get(1).map(|argument| &argument.kind) {
                Some(ExprKind::Literal {
                    value: Scalar::Integer(found),
                }) => i64::from(*found),
                Some(_) => 0,
                None => 1,
            };
            let same = |bound: &Written| {
                matches!(bound, Written::Value { offset: value }
                    if matches!(&value.kind, ExprKind::Literal { value: Scalar::Integer(found) }
                        if i64::from(*found) == offset * sign))
            };
            sign > 0
                && unit_of(&written.kind) == FrameUnit::Rows
                && same(&written.lower)
                && same(&written.upper)
        }
    }
}

fn fixed_frame(fixed: FixedFrame, function: &WindowFunction) -> Option<(Frame, [BoundText; 2])> {
    match fixed {
        FixedFrame::Edges(unit, start, end) => Some((
            Frame {
                unit,
                start: edge(start),
                end: edge(end),
            },
            [BoundText::Edge(start), BoundText::Edge(end)],
        )),
        FixedFrame::Offset(sign) => {
            let written = match function {
                WindowFunction::Window(call) => call.arguments.get(1).and_then(integer),
                WindowFunction::Aggregate(_) => None,
            };
            let offset = written.unwrap_or(1) * sign;
            let value = i32::try_from(offset).ok()?;
            let text = || BoundText::Following(offset.to_string());
            Some((
                Frame {
                    unit: FrameUnit::Rows,
                    start: FrameBound::Following(Bound::Literal(Scalar::Integer(value))),
                    end: FrameBound::Following(Bound::Literal(Scalar::Integer(value))),
                },
                [text(), text()],
            ))
        }
    }
}

impl Binder<'_> {
    pub(crate) fn window(
        &mut self,
        origin: &Origin,
        function: &Expr,
        spec: &WindowSpec,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let rules = self.inputs.dialect.windows();
        let Some(mut defs) = self.windows.take() else {
            let place = match self.misplaced {
                Some(Misplaced::Where) => self.window_place.unwrap_or(WindowPlace::Where),
                Some(Misplaced::Grouping) => WindowPlace::Grouping,
                Some(Misplaced::Nested) => WindowPlace::Aggregate,
                _ => self.window_place.unwrap_or(WindowPlace::Order),
            };
            let named = self.window_made(origin, function, spec, stack);
            let sql = named.map(|made| made.name).unwrap_or_default();
            let refusal = WindowRefusal::Misplaced(place, sql);
            return Err(self.place(rules.refuse(&refusal), origin));
        };
        let outer = self.window_place.replace(WindowPlace::Window);
        let made = self.window_made(origin, function, spec, stack);
        self.window_place = outer;
        let result = made.map(|made| {
            let found = defs
                .iter()
                .find(|def| def.call == made.call)
                .map(|def| def.column.clone());
            let column = found.unwrap_or_else(|| {
                let column = self.ids.column(&made.name, made.data_type, made.nullable);
                defs.push(WindowDef {
                    column: column.clone(),
                    call: made.call,
                });
                column
            });
            Typed {
                expr: Bound::Column(reference(&column)),
                shape: Shape::Expanded(made.name),
            }
        });
        self.windows = Some(defs);
        result
    }

    fn named_text(&self, shape: &Shape) -> String {
        self.inputs.dialect.output().name(shape).unwrap_or_default()
    }

    fn window_made(
        &mut self,
        origin: &Origin,
        function: &Expr,
        spec: &WindowSpec,
        stack: &ScopeStack,
    ) -> Result<Made, Error> {
        let rules = self.inputs.dialect.windows();
        let called = self.window_called(origin, function)?;
        let called = self.window_ordered(called, stack)?;
        let declaration = self.declared_any(origin, called.single, called.arguments.len())?;
        let canonical = declaration.id().name().to_string();
        self.window_clauses(origin, declaration, &canonical, &called, stack)?;
        let spec = self.spec_of(spec, origin)?;
        let WindowSpec::Inline {
            partition_by,
            order_by,
            frame,
        } = &spec
        else {
            return Err(self.refuse(&Unsupported::Window, origin));
        };
        self.window_flag(origin, declaration, &called, stack)?;
        let fixed = self.window_fixed(origin, declaration, &canonical, &called, stack)?;
        if matches!(declaration.kind(), Kind::Window(_)) && order_by.is_empty() {
            return Err(self.not_ordered(origin, canonical, &called, stack));
        }
        if let (Some(fixed), Some(written)) = (fixed, frame.as_ref())
            && !fixed_matches(fixed, written, &called.arguments)
        {
            let refusal = match fixed {
                FixedFrame::Offset(_) => WindowRefusal::OffsetFrame(canonical),
                FixedFrame::Edges(..) => {
                    let unit = unit_of(&written.kind);
                    let lower = self.frame_edge(&written.lower, unit, None, stack);
                    let upper = self.frame_edge(&written.upper, unit, None, stack);
                    let text = |edged: Result<Edged, Error>| {
                        edged.map_or(BoundText::Following(String::new()), |edged| edged.text)
                    };
                    WindowRefusal::FrameMismatch(fixed, unit, [text(lower), text(upper)])
                }
            };
            return Err(self.place(rules.refuse(&refusal), origin));
        }
        let applied = self.window_function(origin, declaration, &called, stack)?;
        let (partition, partition_text) = self.window_partition(partition_by, stack)?;
        let (order, order_text) = self.window_order(order_by, stack)?;
        let padded = rules.padded(&canonical, called.arguments.len());
        let function_text = self.function_text(&canonical, &applied.shape, &padded);
        let (frame, texts) = match (fixed, frame) {
            (Some(fixed), _) => fixed_frame(fixed, &applied.function)
                .ok_or_else(|| self.refuse(&Unsupported::Window, origin))?,
            (None, None) => {
                let (unit, start, end) = rules.default_frame(!order.is_empty());
                (
                    Frame {
                        unit,
                        start: edge(start),
                        end: edge(end),
                    },
                    [BoundText::Edge(start), BoundText::Edge(end)],
                )
            }
            (None, Some(written)) => {
                let texts = (partition_text.as_slice(), order_text.as_slice());
                self.written_frame(written, &order, texts, origin, stack)?
            }
        };
        let name = rules.name(&WindowName {
            function: function_text,
            partition: &partition_text,
            order: &order_text,
            unit: frame.unit,
            bounds: texts,
        });
        if let WindowFunction::Aggregate(call) = &applied.function
            && call.distinct
        {
            let refusal = WindowRefusal::Distinct(format!("\"{name}\""));
            return Err(self.place(rules.refuse(&refusal), origin));
        }
        Ok(Made {
            call: WindowCall {
                function: applied.function,
                partition,
                order,
                frame,
            },
            name,
            data_type: applied.data_type,
            nullable: applied.nullable,
        })
    }

    fn window_called<'e>(&self, origin: &Origin, function: &'e Expr) -> Result<Called<'e>, Error> {
        let ExprKind::Call {
            name,
            args,
            distinct,
            filter,
            nulls,
            within_group,
            scope,
        } = &function.kind
        else {
            return Err(self.refuse(
                &Unsupported::Expression("a window over an expression that is no call"),
                origin,
            ));
        };
        if !within_group.is_empty() || matches!(scope, CallScope::Internal) {
            return Err(self.refuse(&Unsupported::CallForm("this form of a window call"), origin));
        }
        let Some([single]) = name.parts() else {
            return Err(self.refuse(&Unsupported::CallForm("a qualified name"), origin));
        };
        Ok(Called {
            single,
            arguments: args.iter().collect(),
            distinct: *distinct,
            filter: filter.as_deref(),
            ignore: matches!(nulls, NullTreatment::Ignore),
        })
    }

    fn window_clauses(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        canonical: &str,
        called: &Called<'_>,
        stack: &ScopeStack,
    ) -> Result<(), Error> {
        let name = || canonical.to_string();
        let ignored = match declaration.kind() {
            Kind::Aggregate(shape) => shape.ignore_nulls,
            Kind::Window(shape) => shape.ignore_nulls,
            Kind::Scalar | Kind::Generator(_) => false,
        };
        let refusal = match declaration.kind() {
            Kind::Aggregate(_) if called.ignore && !ignored => WindowRefusal::NullsClause(name()),
            Kind::Aggregate(_) if called.filter.is_some() => {
                if let Some(condition) = called.filter {
                    let outer = self.misplaced.replace(Misplaced::Nested);
                    let checked = self.check_window_aggregate_filter(condition, stack);
                    self.misplaced = outer;
                    checked?;
                }
                WindowRefusal::Filter
            }
            Kind::Aggregate(_) => return Ok(()),
            _ if called.distinct => WindowRefusal::DistinctClause(name()),
            _ if called.filter.is_some() => WindowRefusal::FilterClause(name()),
            _ if called.ignore && !ignored => WindowRefusal::NullsClause(name()),
            Kind::Window(_) | Kind::Scalar | Kind::Generator(_) => return Ok(()),
        };
        let rules = self.inputs.dialect.windows();
        Err(self.place(rules.refuse(&refusal), origin))
    }

    fn window_ordered<'e>(
        &mut self,
        called: Called<'e>,
        stack: &ScopeStack,
    ) -> Result<Called<'e>, Error> {
        let rules = self.inputs.dialect.windows();
        if called.arguments.is_empty() || !rules.takes_order(&called.single.to_ascii_lowercase()) {
            return Ok(called);
        }
        for argument in &called.arguments {
            self.expr(argument, stack)?;
        }
        Ok(Called {
            arguments: Vec::new(),
            ..called
        })
    }

    fn window_fixed(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        canonical: &str,
        called: &Called<'_>,
        stack: &ScopeStack,
    ) -> Result<Option<FixedFrame>, Error> {
        let rules = self.inputs.dialect.windows();
        match declaration.kind() {
            Kind::Window(_) => Ok(rules.fixed(canonical)),
            Kind::Aggregate(_) => Ok(None),
            Kind::Scalar | Kind::Generator(_) => {
                let typed = self.call(origin, called.single, &called.arguments, stack)?;
                let sql = self.sql_of(&typed.shape).unwrap_or_default();
                let refusal = WindowRefusal::NotWindowFunction(format!("\"{sql}\""));
                Err(self.place(rules.refuse(&refusal), origin))
            }
        }
    }

    fn not_ordered(
        &mut self,
        origin: &Origin,
        canonical: String,
        called: &Called<'_>,
        stack: &ScopeStack,
    ) -> Error {
        let mut arguments: Vec<WindowArgument> = called
            .arguments
            .iter()
            .map(|argument| match self.expr(argument, stack) {
                Ok(Typed {
                    shape: Shape::Column(name),
                    ..
                }) => WindowArgument::Column(name),
                Ok(Typed {
                    shape: Shape::Literal(value),
                    ..
                }) => WindowArgument::Literal(value),
                Ok(typed) => WindowArgument::Other(self.named_text(&typed.shape)),
                Err(_) => WindowArgument::Other(String::new()),
            })
            .collect();
        let rules = self.inputs.dialect.windows();
        let padded = rules.padded(&canonical, called.arguments.len());
        arguments.extend(padded.into_iter().map(WindowArgument::Literal));
        if let Some(at) = rules.null_flag(&canonical).filter(|_| called.ignore) {
            let set = WindowArgument::Literal(Scalar::Boolean(true));
            arguments.truncate(at);
            arguments.push(set);
        }
        let refusal = WindowRefusal::NotOrdered(canonical, arguments);
        self.place(rules.refuse(&refusal), origin)
    }

    fn window_flag(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        called: &Called<'_>,
        stack: &ScopeStack,
    ) -> Result<(), Error> {
        let rules = self.inputs.dialect.windows();
        let Some(written) = rules
            .null_flag(declaration.id().name())
            .and_then(|at| called.arguments.get(at))
            .filter(|_| called.ignore)
        else {
            return Ok(());
        };
        if matches!(
            written.kind,
            ExprKind::Literal {
                value: Scalar::Boolean(_)
            }
        ) {
            return Ok(());
        }
        let plain = Called {
            single: called.single,
            arguments: called.arguments.clone(),
            distinct: called.distinct,
            filter: called.filter,
            ignore: false,
        };
        self.window_function(origin, declaration, &plain, stack)?;
        Err(self.refuse(&Unsupported::CallForm("this form of a window call"), origin))
    }

    fn window_function(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        called: &Called<'_>,
        stack: &ScopeStack,
    ) -> Result<Applied, Error> {
        let canonical = declaration.id().name();
        let flag = self.inputs.dialect.windows().null_flag(canonical);
        if matches!(declaration.kind(), Kind::Window(_)) {
            let mut given = Vec::with_capacity(called.arguments.len());
            for argument in &called.arguments {
                given.push(self.expr(argument, stack)?);
            }
            if called.ignore {
                let Some(at) = flag else {
                    let form = Unsupported::CallForm("this form of a window call");
                    return Err(self.refuse(&form, origin));
                };
                let set = Scalar::Boolean(true);
                given.truncate(at);
                given.push(Typed {
                    expr: Bound::Literal(set.clone()),
                    shape: Shape::Literal(set),
                });
            }
            let typed = self.call_typed(origin, declaration, given, None)?;
            let (data_type, nullable) = (typed.expr.data_type(), typed.expr.nullable());
            let Bound::Call(call) = typed.expr else {
                return Err(self.refuse(&Unsupported::Window, origin));
            };
            return Ok(Applied {
                function: WindowFunction::Window(call),
                shape: typed.shape,
                data_type,
                nullable,
            });
        }
        let set = Expr {
            origin: origin.clone(),
            kind: ExprKind::Literal {
                value: Scalar::Boolean(true),
            },
        };
        let (single, arguments) = match flag.filter(|_| called.ignore) {
            Some(at) => {
                let mut arguments = called.arguments.clone();
                arguments.truncate(at);
                arguments.push(&set);
                (canonical, arguments)
            }
            None => (called.single, called.arguments.clone()),
        };
        let clauses = crate::group::CallClauses {
            args: &arguments,
            distinct: called.distinct,
            filter: None,
            within_group: &[],
        };
        let (call, shape, data_type, nullable) =
            self.aggregate_bound(origin, single, &clauses, stack, true)?;
        Ok(Applied {
            function: WindowFunction::Aggregate(Box::new(call)),
            shape,
            data_type,
            nullable,
        })
    }

    fn window_partition(
        &mut self,
        partition_by: &[Expr],
        stack: &ScopeStack,
    ) -> Result<(Vec<Bound>, Vec<String>), Error> {
        let mut partition = Vec::with_capacity(partition_by.len());
        let mut texts = Vec::with_capacity(partition_by.len());
        for key in partition_by {
            let typed = self.expr(key, stack)?;
            let sql = self.sql_of(&typed.shape).unwrap_or_default();
            if self
                .inputs
                .dialect
                .sorts()
                .orderable(&typed.expr.data_type(), &sql, true, true)
                .is_err()
            {
                let rules = self.inputs.dialect.windows();
                let refusal =
                    WindowRefusal::Unorderable(format!("\"{sql}\""), typed.expr.data_type());
                return Err(self.place(rules.refuse(&refusal), &key.origin));
            }
            texts.push(sql);
            partition.push(typed.expr);
        }
        Ok((partition, texts))
    }

    fn spec_of(&self, spec: &WindowSpec, origin: &Origin) -> Result<WindowSpec, Error> {
        let mut current = spec.clone();
        for _ in 0..=self.named_windows.len() {
            let WindowSpec::Named { name } = &current else {
                return Ok(current);
            };
            let Some((_, found)) = self
                .named_windows
                .iter()
                .find(|(defined, _)| defined == name)
            else {
                let rules = self.inputs.dialect.windows();
                let refusal = WindowRefusal::Missing(name.clone());
                return Err(self.place(rules.refuse(&refusal), origin));
            };
            current = found.clone();
        }
        Err(self.refuse(&Unsupported::Window, origin))
    }

    pub(crate) fn defining<'q>(&mut self, relation: &'q Relation) -> &'q Relation {
        let RelationKind::WindowDefinitions { input, windows } = &relation.kind else {
            return relation;
        };
        self.named_windows = windows
            .iter()
            .map(|window| (window.name.clone(), window.spec.clone()))
            .collect();
        input
    }

    fn function_text(&self, canonical: &str, shape: &Shape, padded: &[Scalar]) -> String {
        let Shape::Call {
            function,
            arguments,
            spelled,
        } = shape
        else {
            return self.named_text(shape);
        };
        let rules = self.inputs.dialect.windows();
        if let (Some(at), Some(suffix)) = (rules.null_flag(canonical), rules.flag_suffix(canonical))
            && arguments.len() > at
        {
            let set = matches!(arguments[at], Shape::Literal(Scalar::Boolean(true)));
            let text = self.named_text(&Shape::Call {
                function: function.clone(),
                arguments: arguments[..at].to_vec(),
                spelled: spelled.clone(),
            });
            return if set { format!("{text}{suffix}") } else { text };
        }
        if padded.is_empty() {
            return self.named_text(shape);
        }
        let mut all = arguments.clone();
        all.extend(padded.iter().cloned().map(Shape::Literal));
        self.named_text(&Shape::Call {
            function: function.clone(),
            arguments: all,
            spelled: spelled.clone(),
        })
    }

    fn window_order(
        &mut self,
        order_by: &[SortItem],
        stack: &ScopeStack,
    ) -> Result<Ordered, Error> {
        let mut order = Vec::with_capacity(order_by.len());
        let mut texts = Vec::with_capacity(order_by.len());
        for item in order_by {
            let (ascending, nulls_first) = self.direction(item);
            let typed = self.expr(&item.value, stack)?;
            let sql = self.sql_of(&typed.shape).unwrap_or_default();
            self.inputs
                .dialect
                .sorts()
                .orderable(&typed.expr.data_type(), &sql, ascending, nulls_first)
                .map_err(|error| self.place(error, &item.value.origin))?;
            texts.push((sql, ascending, nulls_first));
            order.push(SortKey {
                value: typed.expr,
                ascending,
                nulls_first,
            });
        }
        Ok((order, texts))
    }

    fn written_frame(
        &mut self,
        written: &WindowFrame,
        order: &[SortKey],
        texts: Texts<'_>,
        origin: &Origin,
        stack: &ScopeStack,
    ) -> Result<(Frame, [BoundText; 2]), Error> {
        let rules = self.inputs.dialect.windows();
        let unit = unit_of(&written.kind);
        let key = match (unit, order) {
            (FrameUnit::Range, [single]) => Some(single.value.data_type()),
            _ => None,
        };
        let lower = self.frame_edge(&written.lower, unit, key.as_ref(), stack)?;
        let upper = self.frame_edge(&written.upper, unit, key.as_ref(), stack)?;
        let fault = |check: FrameCheck| {
            WindowRefusal::Frame(Box::new(FrameFault {
                check,
                partition: texts.0.to_vec(),
                order: texts.1.to_vec(),
                unit,
                bounds: [lower.text.clone(), upper.text.clone()],
                types: [&lower.bound, &upper.bound]
                    .map(|bound| bound.offset().map(Bound::data_type)),
                key: key.clone(),
            }))
        };
        let fail =
            |binder: &Self, refusal: WindowRefusal| binder.place(rules.refuse(&refusal), origin);
        for (at, edged) in [&lower, &upper].into_iter().enumerate() {
            if let FrameBound::Preceding(value) | FrameBound::Following(value) = &edged.bound
                && !rules.accepts(unit, &value.data_type())
            {
                return Err(fail(self, fault(FrameCheck::UnacceptedType(at))));
            }
        }
        if matches!(lower.bound, FrameBound::UnboundedFollowing)
            || matches!(upper.bound, FrameBound::UnboundedPreceding)
        {
            return Err(fail(self, fault(FrameCheck::InvalidBound)));
        }
        if let (Some(low), Some(high)) = (lower.bound.offset(), upper.bound.offset()) {
            match greater(low, high) {
                Some(false) => {}
                Some(true) => return Err(fail(self, fault(FrameCheck::WrongComparison))),
                None => {
                    let unread = Unsupported::Expression("in a frame bound that is no literal");
                    return Err(self.refuse(&unread, origin));
                }
            }
        }
        let valued: Vec<DataType> = [&lower.bound, &upper.bound]
            .into_iter()
            .filter_map(|bound| bound.offset().map(Bound::data_type))
            .collect();
        if unit == FrameUnit::Range {
            let unbounded = matches!(lower.bound, FrameBound::UnboundedPreceding)
                && matches!(upper.bound, FrameBound::UnboundedFollowing);
            if order.is_empty() && !unbounded {
                return Err(fail(self, fault(FrameCheck::RangeWithoutOrder)));
            }
            if !valued.is_empty() && order.len() > 1 {
                return Err(fail(self, fault(FrameCheck::RangeMultiOrder)));
            }
            if let (Some(key), Some(found)) = (&key, valued.first())
                && !rules.range_pair(key, found)
            {
                return Err(fail(self, fault(FrameCheck::RangeInvalidType)));
            }
        }
        Ok((
            Frame {
                unit,
                start: lower.bound,
                end: upper.bound,
            },
            [lower.text, upper.text],
        ))
    }

    fn frame_edge(
        &mut self,
        written: &Written,
        unit: FrameUnit,
        key: Option<&DataType>,
        stack: &ScopeStack,
    ) -> Result<Edged, Error> {
        let Written::Value { offset } = written else {
            let found = written_edge(written).unwrap_or(Edge::CurrentRow);
            return Ok(Edged {
                bound: edge(found),
                text: BoundText::Edge(found),
            });
        };
        let negated = if let ExprKind::Unary {
            op: UnaryOp::Negate,
            operand,
        } = &offset.kind
        {
            Some(operand.as_ref())
        } else {
            None
        };
        let typed = self.expr(offset, stack)?;
        let inner_text = match negated {
            Some(operand) => Some(self.expr(operand, stack)?),
            None => None,
        };
        let mut value = typed.expr;
        let mut cast = false;
        if unit == FrameUnit::Range
            && let Some(key) = key
            && self.inputs.dialect.windows().range_cast(key)
            && !value.data_type().equals_ignore_field_ids(key)
        {
            let operand = Operand {
                data_type: &value.data_type(),
                nullable: value.nullable(),
                sql: "",
            };
            let mode = self.cast_mode();
            if let Ok(may_be_null) = self.types().cast(&operand, key, CastForm::Cast, &mode) {
                let nullable = value.nullable() || may_be_null;
                value = Bound::Cast(repark_plan_logical::Cast {
                    input: Box::new(value),
                    data_type: key.clone(),
                    nullable,
                    kind: repark_plan_logical::CastKind::Implicit,
                    mode,
                });
                cast = true;
            }
        }
        let text = match (&inner_text, cast) {
            (Some(inner), false) => BoundText::Preceding(self.named_text(&inner.shape)),
            _ => BoundText::Following(self.named_text(&typed.shape)),
        };
        let bound = if negated.is_some() && !cast {
            FrameBound::Preceding(value)
        } else {
            FrameBound::Following(value)
        };
        Ok(Edged { bound, text })
    }
}
