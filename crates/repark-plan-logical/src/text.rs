mod read;
mod write;

use repark_error::Error;
use repark_error::stack::{CALLER_DEPTH, PLAN_NESTING_LIMIT, with_depth};
use repark_error::text::{Reader, Text, Writer, print_value, read_value};

use crate::invariant::{Invariant, broken};
use crate::statement::Statement;

pub(crate) trait Sink {
    fn open(&mut self, tag: &str);
    fn list(&mut self);
    fn close(&mut self);
    fn field(&mut self, name: &str);
    fn atom(&mut self, atom: &str);
    fn text(&mut self, value: &str);
    fn leaf<T: Text>(&mut self, value: &T);
    fn cut(&self) -> bool;
}

impl Sink for Writer {
    fn open(&mut self, tag: &str) {
        Writer::open(self, tag);
    }

    fn list(&mut self) {
        self.open_list();
    }

    fn close(&mut self) {
        Writer::close(self);
    }

    fn field(&mut self, name: &str) {
        Writer::field(self, name);
    }

    fn atom(&mut self, atom: &str) {
        Writer::atom(self, atom);
    }

    fn text(&mut self, value: &str) {
        self.string(value);
    }

    fn leaf<T: Text>(&mut self, value: &T) {
        value.write(self);
    }

    fn cut(&self) -> bool {
        self.is_cut()
    }
}

struct Measure {
    now: usize,
    deepest: usize,
    limit: usize,
}

fn groups(text: &str) -> usize {
    let mut depth = 0usize;
    let mut deepest = 0usize;
    let mut quoted = false;
    let mut escaped = false;
    for character in text.chars() {
        if quoted {
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                quoted = false;
            }
            continue;
        }
        match character {
            '"' => quoted = true,
            '(' | '[' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            ')' | ']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

impl Sink for Measure {
    fn open(&mut self, _tag: &str) {
        self.list();
    }

    fn list(&mut self) {
        self.now += 1;
        self.deepest = self.deepest.max(self.now);
    }

    fn close(&mut self) {
        self.now = self.now.saturating_sub(1);
    }

    fn field(&mut self, _name: &str) {}

    fn atom(&mut self, _atom: &str) {}

    fn text(&mut self, _value: &str) {}

    fn leaf<T: Text>(&mut self, value: &T) {
        let inside = print_value(value).map_or(0, |text| groups(&text));
        self.deepest = self.deepest.max(self.now + inside);
    }

    fn cut(&self) -> bool {
        self.deepest > self.limit
    }
}

fn measure(statement: &Statement, limit: usize) -> Measure {
    let mut sink = Measure {
        now: 0,
        deepest: 0,
        limit,
    };
    write::statement(&mut sink, statement);
    sink
}

pub fn nesting(statement: &Statement) -> Result<usize, Error> {
    let shallow = measure(statement, CALLER_DEPTH);
    if !shallow.cut() {
        return Ok(shallow.deepest);
    }
    let deep = with_depth(PLAN_NESTING_LIMIT, || {
        measure(statement, PLAN_NESTING_LIMIT)
    })?;
    if deep.cut() {
        return Err(broken(
            Invariant::Depth,
            statement.kind().name(),
            format!("the plan nests deeper than the limit of {PLAN_NESTING_LIMIT} groups"),
        ));
    }
    Ok(deep.deepest)
}

impl Text for Statement {
    const MAX_DEPTH: usize = PLAN_NESTING_LIMIT;

    fn write(&self, w: &mut Writer) {
        write::statement(w, self);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        read::statement(r)
    }
}

impl Statement {
    pub fn to_text(&self) -> Result<String, Error> {
        nesting(self)?;
        print_value(self)
    }

    pub fn from_text(text: &str) -> Result<Statement, Error> {
        read_value(text)
    }
}
