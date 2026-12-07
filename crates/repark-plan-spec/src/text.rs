mod doc;
mod read;
mod value;

use crate::origin::{CallSite, Origin};
use doc::Doc;
use read::escape;
pub(crate) use read::{Reader, Token};
use repark_error::{Error, Span};

pub(crate) struct Writer {
    stack: Vec<(char, Vec<Doc>, char)>,
    done: Vec<Doc>,
}

impl Writer {
    pub(crate) fn new() -> Self {
        Self {
            stack: Vec::new(),
            done: Vec::new(),
        }
    }

    fn push(&mut self, doc: Doc) {
        match self.stack.last_mut() {
            Some((_, items, _)) => items.push(doc),
            None => self.done.push(doc),
        }
    }

    pub(crate) fn atom(&mut self, atom: impl Into<String>) {
        self.push(Doc::Atom(atom.into()));
    }

    pub(crate) fn string(&mut self, value: &str) {
        self.push(Doc::Atom(escape(value)));
    }

    pub(crate) fn open(&mut self, tag: &str) {
        self.stack
            .push(('(', vec![Doc::Atom(tag.to_string())], ')'));
    }

    pub(crate) fn open_list(&mut self) {
        self.stack.push(('[', Vec::new(), ']'));
    }

    pub(crate) fn close(&mut self) {
        if let Some((open, items, close)) = self.stack.pop() {
            self.push(Doc::Group { open, items, close });
        }
    }

    pub(crate) fn field(&mut self, name: &str) {
        self.push(Doc::Atom(format!(":{name}")));
    }

    pub(crate) fn finish(mut self) -> String {
        while !self.stack.is_empty() {
            self.close();
        }
        let mut out = String::new();
        for (index, doc) in self.done.iter().enumerate() {
            if index > 0 {
                out.push('\n');
            }
            doc::render(doc, &mut out);
        }
        out.push('\n');
        out
    }
}

pub(crate) trait Text: Sized {
    fn write(&self, w: &mut Writer);
    fn read(r: &mut Reader) -> Result<Self, Error>;
}

pub(crate) fn print_value<T: Text>(value: &T) -> String {
    let mut writer = Writer::new();
    value.write(&mut writer);
    writer.finish()
}

pub(crate) fn read_value<T: Text>(text: &str) -> Result<T, Error> {
    let mut reader = Reader::new(text)?;
    let value = T::read(&mut reader)?;
    reader.finish()?;
    Ok(value)
}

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

pub(crate) fn double_text(value: f64) -> String {
    if value.is_nan() {
        format!("nan:{:016x}", value.to_bits())
    } else {
        format!("{value:?}")
    }
}

pub(crate) fn read_double(r: &mut Reader) -> Result<f64, Error> {
    let atom = r.atom()?;
    if let Some(bits) = atom.strip_prefix("nan:") {
        return u64::from_str_radix(bits, 16)
            .map(f64::from_bits)
            .map_err(|_| r.error(&format!("bad NaN bits {atom}")));
    }
    atom.parse::<f64>()
        .map_err(|_| r.error(&format!("expected a number, found {atom}")))
}

impl Text for f64 {
    fn write(&self, w: &mut Writer) {
        w.atom(double_text(*self));
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        read_double(r)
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
    fn write(&self, w: &mut Writer) {
        self.as_ref().write(w);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        T::read(r).map(Box::new)
    }
}

impl Text for Origin {
    fn write(&self, w: &mut Writer) {
        match self {
            Origin::Text(span) => w.atom(format!(
                "@{}-{}/{}:{}",
                span.start, span.stop, span.line, span.column
            )),
            Origin::Call(site) => {
                w.atom("@call");
                w.string(&site.function);
                w.string(&site.site);
            }
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let atom = match r.peek() {
            Some(Token::Atom(atom)) if atom.starts_with('@') => atom.clone(),
            Some(_) | None => return Err(r.error("a node has no origin")),
        };
        r.atom()?;
        if atom == "@call" {
            let function = r.string()?;
            let site = r.string()?;
            return Ok(Origin::Call(CallSite { function, site }));
        }
        let span = parse_span(&atom[1..]).ok_or_else(|| r.error(&format!("bad origin {atom}")))?;
        Ok(Origin::Text(span))
    }
}

fn parse_span(text: &str) -> Option<Span> {
    let (range, place) = text.split_once('/')?;
    let (start, stop) = range.split_once('-')?;
    let (line, column) = place.split_once(':')?;
    Some(Span {
        start: start.parse().ok()?,
        stop: stop.parse().ok()?,
        line: line.parse().ok()?,
        column: column.parse().ok()?,
    })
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
