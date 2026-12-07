use repark_types::DataType;

use crate::expr::{AggregateCall, Call, Expr, Reference, SortKey, WindowCall};
use crate::id::{Column, ColumnId};
use crate::table::Scan;

pub struct Definition {
    pub column: Column,
    pub value: Expr,
}

pub enum ProjectItem {
    Keep(Reference),
    Define(Box<Definition>),
}

pub struct Values {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Expr>>,
}

pub struct Project {
    pub input: Box<Plan>,
    pub items: Vec<ProjectItem>,
}

pub struct Filter {
    pub input: Box<Plan>,
    pub condition: Expr,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
}

pub struct Join {
    pub left: Box<Plan>,
    pub right: Box<Plan>,
    pub kind: JoinKind,
    pub condition: Option<Expr>,
}

pub enum DependentKind {
    Inner,
    Left,
    Semi,
    Anti,
    Single,
    Mark(Column),
}

pub struct DependentJoin {
    pub outer: Box<Plan>,
    pub inner: Box<Plan>,
    pub kind: DependentKind,
    pub condition: Option<Expr>,
    pub correlation: Vec<ColumnId>,
}

pub enum Grouping {
    Plain,
    Sets { sets: Vec<Vec<u32>>, id: Column },
}

pub struct AggregateDef {
    pub column: Column,
    pub call: AggregateCall,
}

pub struct Aggregate {
    pub input: Box<Plan>,
    pub keys: Vec<ProjectItem>,
    pub grouping: Grouping,
    pub aggregates: Vec<AggregateDef>,
}

pub struct WindowDef {
    pub column: Column,
    pub call: WindowCall,
}

pub struct Window {
    pub input: Box<Plan>,
    pub functions: Vec<WindowDef>,
}

pub struct Generate {
    pub input: Box<Plan>,
    pub call: Call,
    pub outer: bool,
    pub columns: Vec<Column>,
}

pub struct Sort {
    pub input: Box<Plan>,
    pub keys: Vec<SortKey>,
}

pub struct Limit {
    pub input: Box<Plan>,
    pub offset: u64,
    pub fetch: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetKind {
    Union,
    Intersect,
    Except,
}

pub struct SetOperation {
    pub kind: SetKind,
    pub distinct: bool,
    pub inputs: Vec<Plan>,
    pub columns: Vec<Column>,
}

pub enum Plan {
    Scan(Scan),
    Values(Values),
    Project(Project),
    Filter(Filter),
    Join(Join),
    DependentJoin(DependentJoin),
    Aggregate(Aggregate),
    Window(Window),
    Generate(Generate),
    Sort(Sort),
    Limit(Limit),
    SetOperation(SetOperation),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanKind {
    Scan,
    Values,
    Project,
    Filter,
    Join,
    DependentJoin,
    Aggregate,
    Window,
    Generate,
    Sort,
    Limit,
    SetOperation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shown<'a> {
    pub id: ColumnId,
    pub data_type: &'a DataType,
    pub nullable: bool,
}

impl<'a> Shown<'a> {
    fn of(column: &'a Column) -> Self {
        Shown {
            id: column.id,
            data_type: &column.data_type,
            nullable: column.nullable,
        }
    }

    fn nulled(self) -> Self {
        Shown {
            nullable: true,
            ..self
        }
    }
}

impl PlanKind {
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            PlanKind::Scan => "Scan",
            PlanKind::Values => "Values",
            PlanKind::Project => "Project",
            PlanKind::Filter => "Filter",
            PlanKind::Join => "Join",
            PlanKind::DependentJoin => "DependentJoin",
            PlanKind::Aggregate => "Aggregate",
            PlanKind::Window => "Window",
            PlanKind::Generate => "Generate",
            PlanKind::Sort => "Sort",
            PlanKind::Limit => "Limit",
            PlanKind::SetOperation => "SetOperation",
        }
    }
}

impl ProjectItem {
    #[must_use]
    pub fn id(&self) -> ColumnId {
        match self {
            ProjectItem::Keep(reference) => reference.id,
            ProjectItem::Define(definition) => definition.column.id,
        }
    }

    fn shown(&self) -> Shown<'_> {
        match self {
            ProjectItem::Keep(reference) => Shown {
                id: reference.id,
                data_type: &reference.data_type,
                nullable: reference.nullable,
            },
            ProjectItem::Define(definition) => Shown::of(&definition.column),
        }
    }
}

impl Grouping {
    #[must_use]
    pub fn leaves_out(&self, key: usize) -> bool {
        match self {
            Grouping::Plain => false,
            Grouping::Sets { sets, .. } => sets.iter().any(|set| {
                !set.iter()
                    .any(|index| usize::try_from(*index).ok() == Some(key))
            }),
        }
    }
}

impl Plan {
    #[must_use]
    pub fn kind(&self) -> PlanKind {
        match self {
            Plan::Scan(_) => PlanKind::Scan,
            Plan::Values(_) => PlanKind::Values,
            Plan::Project(_) => PlanKind::Project,
            Plan::Filter(_) => PlanKind::Filter,
            Plan::Join(_) => PlanKind::Join,
            Plan::DependentJoin(_) => PlanKind::DependentJoin,
            Plan::Aggregate(_) => PlanKind::Aggregate,
            Plan::Window(_) => PlanKind::Window,
            Plan::Generate(_) => PlanKind::Generate,
            Plan::Sort(_) => PlanKind::Sort,
            Plan::Limit(_) => PlanKind::Limit,
            Plan::SetOperation(_) => PlanKind::SetOperation,
        }
    }

    #[must_use]
    pub fn inputs(&self) -> Vec<&Plan> {
        match self {
            Plan::Scan(_) | Plan::Values(_) => Vec::new(),
            Plan::Project(node) => vec![&node.input],
            Plan::Filter(node) => vec![&node.input],
            Plan::Join(node) => vec![&node.left, &node.right],
            Plan::DependentJoin(node) => vec![&node.outer, &node.inner],
            Plan::Aggregate(node) => vec![&node.input],
            Plan::Window(node) => vec![&node.input],
            Plan::Generate(node) => vec![&node.input],
            Plan::Sort(node) => vec![&node.input],
            Plan::Limit(node) => vec![&node.input],
            Plan::SetOperation(node) => node.inputs.iter().collect(),
        }
    }

    #[must_use]
    pub fn produced(&self) -> Vec<&Column> {
        match self {
            Plan::Scan(scan) => scan.columns.iter().map(|c| &c.column).collect(),
            Plan::Values(values) => values.columns.iter().collect(),
            Plan::Project(node) => defined(&node.items),
            Plan::Aggregate(node) => {
                let mut all = defined(&node.keys);
                if let Grouping::Sets { id, .. } = &node.grouping {
                    all.push(id);
                }
                all.extend(node.aggregates.iter().map(|a| &a.column));
                all
            }
            Plan::Window(node) => node.functions.iter().map(|f| &f.column).collect(),
            Plan::Generate(node) => node.columns.iter().collect(),
            Plan::SetOperation(node) => node.columns.iter().collect(),
            Plan::DependentJoin(node) => match &node.kind {
                DependentKind::Mark(column) => vec![column],
                DependentKind::Inner
                | DependentKind::Left
                | DependentKind::Semi
                | DependentKind::Anti
                | DependentKind::Single => Vec::new(),
            },
            Plan::Filter(_) | Plan::Join(_) | Plan::Sort(_) | Plan::Limit(_) => Vec::new(),
        }
    }

    #[must_use]
    pub fn shows(&self) -> Vec<Shown<'_>> {
        let mut tasks: Vec<(&Plan, bool)> = vec![(self, false)];
        let mut done: Vec<Vec<Shown<'_>>> = Vec::new();
        while let Some((plan, ready)) = tasks.pop() {
            let inputs = plan.inputs();
            if ready {
                let at = done.len().saturating_sub(inputs.len());
                let taken = done.split_off(at);
                done.push(plan.shows_from(taken));
            } else {
                tasks.push((plan, true));
                for input in inputs.into_iter().rev() {
                    tasks.push((input, false));
                }
            }
        }
        done.pop().unwrap_or_default()
    }

    #[must_use]
    pub fn shows_from<'a>(&'a self, inputs: Vec<Vec<Shown<'a>>>) -> Vec<Shown<'a>> {
        let mut inputs = inputs.into_iter();
        let mut first = inputs.next().unwrap_or_default();
        let second = inputs.next().unwrap_or_default();
        match self {
            Plan::Scan(scan) => scan.columns.iter().map(|c| Shown::of(&c.column)).collect(),
            Plan::Values(values) => values.columns.iter().map(Shown::of).collect(),
            Plan::Project(node) => node.items.iter().map(ProjectItem::shown).collect(),
            Plan::Filter(_) | Plan::Sort(_) | Plan::Limit(_) => first,
            Plan::Join(node) => match node.kind {
                JoinKind::Inner => joined(first, second, false, false),
                JoinKind::Left => joined(first, second, false, true),
                JoinKind::Right => joined(first, second, true, false),
                JoinKind::Full => joined(first, second, true, true),
                JoinKind::Semi | JoinKind::Anti => first,
            },
            Plan::DependentJoin(node) => match &node.kind {
                DependentKind::Inner => joined(first, second, false, false),
                DependentKind::Left | DependentKind::Single => joined(first, second, false, true),
                DependentKind::Semi | DependentKind::Anti => first,
                DependentKind::Mark(column) => {
                    first.push(Shown::of(column));
                    first
                }
            },
            Plan::Aggregate(node) => {
                let mut all: Vec<Shown<'_>> = node
                    .keys
                    .iter()
                    .enumerate()
                    .map(|(index, key)| {
                        let shown = key.shown();
                        if node.grouping.leaves_out(index) {
                            shown.nulled()
                        } else {
                            shown
                        }
                    })
                    .collect();
                all.extend(node.aggregates.iter().map(|a| Shown::of(&a.column)));
                if let Grouping::Sets { id, .. } = &node.grouping {
                    all.push(Shown::of(id));
                }
                all
            }
            Plan::Window(node) => {
                first.extend(node.functions.iter().map(|f| Shown::of(&f.column)));
                first
            }
            Plan::Generate(node) => {
                first.extend(node.columns.iter().map(Shown::of));
                first
            }
            Plan::SetOperation(node) => node.columns.iter().map(Shown::of).collect(),
        }
    }
}

fn defined(items: &[ProjectItem]) -> Vec<&Column> {
    items
        .iter()
        .filter_map(|item| match item {
            ProjectItem::Define(definition) => Some(&definition.column),
            ProjectItem::Keep(_) => None,
        })
        .collect()
}

fn joined<'a>(
    left: Vec<Shown<'a>>,
    right: Vec<Shown<'a>>,
    null_left: bool,
    null_right: bool,
) -> Vec<Shown<'a>> {
    let mut all: Vec<Shown<'a>> = left
        .into_iter()
        .map(|s| if null_left { s.nulled() } else { s })
        .collect();
    all.extend(
        right
            .into_iter()
            .map(|s| if null_right { s.nulled() } else { s }),
    );
    all
}

repark_error::deep_leaf!(JoinKind, SetKind, PlanKind);
repark_error::deep_struct!(Definition { column, value });
repark_error::deep_enum!(ProjectItem {
    Keep(reference),
    Define(definition)
});
repark_error::deep_struct!(Values { columns, rows });
repark_error::deep_struct!(Project { input, items });
repark_error::deep_struct!(Filter { input, condition });
repark_error::deep_struct!(Join {
    left,
    right,
    kind,
    condition
});
repark_error::deep_enum!(DependentKind {
    Inner,
    Left,
    Semi,
    Anti,
    Single,
    Mark(column),
});
repark_error::deep_struct!(DependentJoin {
    outer,
    inner,
    kind,
    condition,
    correlation
});
repark_error::deep_enum!(Grouping {
    Plain,
    Sets { sets, id }
});
repark_error::deep_struct!(AggregateDef { column, call });
repark_error::deep_struct!(Aggregate {
    input,
    keys,
    grouping,
    aggregates
});
repark_error::deep_struct!(WindowDef { column, call });
repark_error::deep_struct!(Window { input, functions });
repark_error::deep_struct!(Generate {
    input,
    call,
    outer,
    columns
});
repark_error::deep_struct!(Sort { input, keys });
repark_error::deep_struct!(Limit {
    input,
    offset,
    fetch
});
repark_error::deep_struct!(SetOperation {
    kind,
    distinct,
    inputs,
    columns
});
repark_error::deep_enum!(Plan {
    Scan(node),
    Values(node),
    Project(node),
    Filter(node),
    Join(node),
    DependentJoin(node),
    Aggregate(node),
    Window(node),
    Generate(node),
    Sort(node),
    Limit(node),
    SetOperation(node),
});
