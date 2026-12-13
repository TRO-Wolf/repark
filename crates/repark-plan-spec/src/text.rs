use crate::origin::{CallSite, Origin};
use repark_error::{Error, Span};

pub(crate) use repark_error::text::{Reader, Text, Token, Writer, print_value, read_value};

pub(crate) type ReadFn<T> = fn(&mut Reader) -> Result<T, Error>;

pub(crate) const MAX_PLAN_DEPTH: usize = repark_error::stack::PLAN_NESTING_LIMIT;

impl Text for Origin {
    fn write(&self, w: &mut Writer) {
        match self {
            Origin::Text(span) => span.write(w),
            Origin::Call(site) => {
                w.atom("@call");
                w.string(&site.function);
                w.string(&site.site);
            }
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let call = match r.peek() {
            Some(Token::Atom(atom)) if atom.starts_with('@') => atom == "@call",
            Some(_) | None => return Err(r.error("a node has no origin")),
        };
        if call {
            r.atom()?;
            let function = r.string()?;
            let site = r.string()?;
            return Ok(Origin::Call(CallSite { function, site }));
        }
        Span::read(r).map(Origin::Text)
    }
}

pub(crate) fn write_head(w: &mut Writer, tag: &str, origin: &Origin, plan_id: Option<i64>) {
    w.open(tag);
    origin.write(w);
    if let Some(id) = plan_id {
        w.atom(format!("#{id}"));
    }
}

pub(crate) fn read_plan_id(r: &mut Reader) -> Result<Option<i64>, Error> {
    let id = match r.peek() {
        Some(Token::Atom(atom)) if atom.starts_with('#') => atom[1..].to_string(),
        Some(_) | None => return Ok(None),
    };
    r.atom()?;
    id.parse::<i64>()
        .map(Some)
        .map_err(|_| r.error(&format!("bad plan id #{id}")))
}

#[cfg(test)]
mod tests;
