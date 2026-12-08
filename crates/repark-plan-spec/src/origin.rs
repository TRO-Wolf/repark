use repark_error::Span;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CallSite {
    pub function: String,
    pub site: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Origin {
    Text(Span),
    Call(CallSite),
}

impl Origin {
    #[must_use]
    pub fn text(start: usize, stop: usize, line: usize, column: usize) -> Self {
        Self::Text(Span {
            start,
            stop,
            line,
            column,
        })
    }

    #[must_use]
    pub fn call(function: impl Into<String>, site: impl Into<String>) -> Self {
        Self::Call(CallSite {
            function: function.into(),
            site: site.into(),
        })
    }

    #[must_use]
    pub fn span(&self) -> Option<Span> {
        match self {
            Self::Text(span) => Some(*span),
            Self::Call(_) => None,
        }
    }
}

repark_error::deep_leaf!(Origin);
