use repark_error::{Condition, Error};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Invariant {
    NoLookup,
    OneProducer,
    Types,
    Correlation,
    RowChange,
    ByReference,
    Closed,
    OutputNames,
    NoBehaviour,
    Depth,
}

impl Invariant {
    pub const ALL: [Invariant; 10] = [
        Invariant::NoLookup,
        Invariant::OneProducer,
        Invariant::Types,
        Invariant::Correlation,
        Invariant::RowChange,
        Invariant::ByReference,
        Invariant::Closed,
        Invariant::OutputNames,
        Invariant::NoBehaviour,
        Invariant::Depth,
    ];

    #[must_use]
    pub fn number(self) -> u32 {
        match self {
            Invariant::NoLookup => 1,
            Invariant::OneProducer => 2,
            Invariant::Types => 3,
            Invariant::Correlation => 4,
            Invariant::RowChange => 5,
            Invariant::ByReference => 6,
            Invariant::Closed => 7,
            Invariant::OutputNames => 8,
            Invariant::NoBehaviour => 9,
            Invariant::Depth => 10,
        }
    }

    #[must_use]
    pub fn title(self) -> &'static str {
        match self {
            Invariant::NoLookup => "no name can be looked up",
            Invariant::OneProducer => "one producer per id",
            Invariant::Types => "types are written and agree",
            Invariant::Correlation => "correlation is explicit",
            Invariant::RowChange => "a row change is bound",
            Invariant::ByReference => "functions by id, tables by reference",
            Invariant::Closed => "the plan is closed",
            Invariant::OutputNames => "output names live in one place",
            Invariant::NoBehaviour => "it holds no behaviour",
            Invariant::Depth => "depth is bounded",
        }
    }

    #[must_use]
    pub fn label(self) -> String {
        format!("{} ({})", self.number(), self.title())
    }

    #[must_use]
    pub fn of(error: &Error) -> Option<Invariant> {
        if error.condition() != Condition::ReparkPlanInvalid {
            return None;
        }
        let label = error.parameter("invariant")?;
        Invariant::ALL
            .into_iter()
            .find(|invariant| invariant.label() == label)
    }
}

pub(crate) fn broken(invariant: Invariant, at: &str, detail: String) -> Error {
    Error::new(
        Condition::ReparkPlanInvalid,
        [
            ("invariant", invariant.label()),
            ("operator", at.to_string()),
            ("detail", detail),
        ],
    )
    .unwrap_or_else(Error::from)
}
