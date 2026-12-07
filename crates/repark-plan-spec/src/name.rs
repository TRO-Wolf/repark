use crate::expr::Expr;
use crate::text::{Reader, Text, Token, Writer};
use crate::walk::{Visit, Walk};
use repark_error::Error;

#[derive(Debug, Clone, PartialEq)]
pub enum Name {
    Parts(Vec<String>),
    Computed(Box<Expr>),
}

impl Name {
    #[must_use]
    pub fn of(parts: &[&str]) -> Self {
        Self::Parts(parts.iter().map(|part| (*part).to_string()).collect())
    }

    #[must_use]
    pub fn parts(&self) -> Option<&[String]> {
        match self {
            Self::Parts(parts) => Some(parts),
            Self::Computed(_) => None,
        }
    }
}

impl Text for Name {
    const MAX_DEPTH: usize = crate::text::MAX_PLAN_DEPTH;

    fn write(&self, w: &mut Writer) {
        if w.is_cut() {
            return;
        }
        match self {
            Self::Parts(parts) => parts.write(w),
            Self::Computed(expr) => {
                w.open("Identifier");
                expr.write(w);
                w.close();
            }
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        if matches!(r.peek(), Some(Token::ListOpen)) {
            return Vec::<String>::read(r).map(Self::Parts);
        }
        r.open("Identifier")?;
        let expr = Expr::read(r)?;
        r.close()?;
        Ok(Self::Computed(Box::new(expr)))
    }
}

impl Walk for Name {
    fn walk<'a>(&'a self, f: &mut dyn FnMut(Visit<'a>)) {
        match self {
            Self::Parts(_) => {}
            Self::Computed(expr) => expr.walk(f),
        }
    }
}
