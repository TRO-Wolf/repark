use super::{Reader, Text, Token, Writer};
use crate::context::Span;
use crate::error::Error;

impl Text for bool {
    fn write(&self, w: &mut Writer) {
        w.atom(if *self { "true" } else { "false" });
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        match r.atom()?.as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            other => Err(r.error(&format!("expected true or false, found {other}"))),
        }
    }
}

macro_rules! integer_text {
    ($($t:ty),*) => {
        $(impl Text for $t {
            fn write(&self, w: &mut Writer) {
                w.atom(self.to_string());
            }

            fn read(r: &mut Reader) -> Result<Self, Error> {
                let atom = r.atom()?;
                atom.parse::<$t>()
                    .map_err(|_| r.error(&format!("expected an integer, found {atom}")))
            }
        })*
    };
}

integer_text!(i32, i64, u32, u64);

impl Text for f64 {
    fn write(&self, w: &mut Writer) {
        if self.is_nan() {
            w.atom(format!("nan:{:016x}", self.to_bits()));
        } else {
            w.atom(format!("{self:?}"));
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let atom = r.atom()?;
        if let Some(bits) = atom.strip_prefix("nan:") {
            return u64::from_str_radix(bits, 16)
                .map(f64::from_bits)
                .map_err(|_| r.error(&format!("bad NaN bits {atom}")));
        }
        atom.parse::<f64>()
            .map_err(|_| r.error(&format!("expected a number, found {atom}")))
    }
}

impl Text for String {
    fn write(&self, w: &mut Writer) {
        w.string(self);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.string()
    }
}

impl Text for char {
    fn write(&self, w: &mut Writer) {
        w.string(&self.to_string());
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let text = r.string()?;
        let mut chars = text.chars();
        match (chars.next(), chars.next()) {
            (Some(character), None) => Ok(character),
            (None | Some(_), _) => Err(r.error("expected one character")),
        }
    }
}

impl<T: Text> Text for Option<T> {
    const MAX_DEPTH: usize = T::MAX_DEPTH;

    fn write(&self, w: &mut Writer) {
        match self {
            Some(value) => value.write(w),
            None => w.atom("-"),
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        if r.is_none() {
            Ok(None)
        } else {
            T::read(r).map(Some)
        }
    }
}

impl<T: Text> Text for Vec<T> {
    const MAX_DEPTH: usize = T::MAX_DEPTH;

    fn write(&self, w: &mut Writer) {
        w.open_list();
        for item in self {
            item.write(w);
        }
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.expect(&Token::ListOpen)?;
        let mut items = Vec::new();
        while !r.list_end() {
            items.push(T::read(r)?);
        }
        Ok(items)
    }
}

impl<T: Text> Text for Box<T> {
    const MAX_DEPTH: usize = T::MAX_DEPTH;

    fn write(&self, w: &mut Writer) {
        self.as_ref().write(w);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        T::read(r).map(Box::new)
    }
}

fn parse_span(text: &str) -> Option<Span> {
    let (range, place) = text.strip_prefix('@')?.split_once('/')?;
    let (start, stop) = range.split_once('-')?;
    let (line, column) = place.split_once(':')?;
    Some(Span {
        start: start.parse().ok()?,
        stop: stop.parse().ok()?,
        line: line.parse().ok()?,
        column: column.parse().ok()?,
    })
}

impl Text for Span {
    fn write(&self, w: &mut Writer) {
        w.atom(format!(
            "@{}-{}/{}:{}",
            self.start, self.stop, self.line, self.column
        ));
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let atom = r.atom()?;
        parse_span(&atom).ok_or_else(|| r.error(&format!("bad span {atom}")))
    }
}
