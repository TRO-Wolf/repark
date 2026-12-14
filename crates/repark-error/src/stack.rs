use std::alloc::{Layout, handle_alloc_error};
use std::fmt;

use crate::error::Error;

mod node;

pub use node::{At, Deep, Fields};

pub const PLAN_NESTING_LIMIT: usize = 4_096;

pub const LEVEL_BUDGET: usize = 16 * 1024;

pub const CALLER_DEPTH: usize = 64;

pub const NODE_LEVELS: usize = 128;

pub const HOP_LEVELS: usize = 2 * PLAN_NESTING_LIMIT;

pub const NODE_BUDGET: usize = 8 * 1024;

const BASE: usize = 256 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Depth(usize);

impl Depth {
    pub const START: Depth = Depth(NODE_LEVELS);

    #[must_use]
    pub fn left(self) -> usize {
        self.0
    }

    #[must_use]
    pub fn next(self) -> Option<Depth> {
        self.0.checked_sub(1).map(Depth)
    }
}

pub type Show<'a> = &'a (dyn Fn(&mut fmt::Formatter<'_>, Depth) -> fmt::Result + Sync);

struct Shown<'a>(Show<'a>, Depth);

impl fmt::Debug for Shown<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (self.0)(f, self.1)
    }
}

pub fn exhausted(size: usize) -> ! {
    handle_alloc_error(Layout::from_size_align(size, 4096).unwrap_or_else(|_| Layout::new::<u8>()))
}

fn named(size: usize) -> std::thread::Builder {
    let builder = std::thread::Builder::new().stack_size(size);
    match std::thread::current().name() {
        Some(name) => builder.name(name.to_string()),
        None => builder,
    }
}

#[must_use]
pub fn hop_stack() -> usize {
    HOP_LEVELS.saturating_mul(NODE_BUDGET).saturating_add(BASE)
}

pub fn moved<T: Send>(work: impl FnOnce(Depth) -> T + Send) -> T {
    let size = hop_stack();
    std::thread::scope(|scope| {
        let started = named(size).spawn_scoped(scope, move || work(Depth(HOP_LEVELS)));
        match started {
            Ok(handle) => match handle.join() {
                Ok(value) => value,
                Err(payload) => std::panic::resume_unwind(payload),
            },
            Err(_) => exhausted(size),
        }
    })
}

#[inline]
pub fn descend<T: Send>(depth: Depth, work: impl FnOnce(Depth) -> T + Send) -> T {
    if depth.0 > 0 {
        return work(Depth(depth.0 - 1));
    }
    moved(work)
}

pub fn moved_fmt(f: &mut fmt::Formatter<'_>, work: Show<'_>) -> fmt::Result {
    let alternate = f.alternate();
    let text = moved(|depth| {
        let shown = Shown(work, depth);
        if alternate {
            format!("{shown:#?}")
        } else {
            format!("{shown:?}")
        }
    });
    f.write_str(&text)
}

pub fn descend_fmt(depth: Depth, f: &mut fmt::Formatter<'_>, work: Show<'_>) -> fmt::Result {
    match depth.next() {
        Some(depth) => work(f, depth),
        None => moved_fmt(f, work),
    }
}

#[must_use]
pub fn stack_for(depth: usize) -> usize {
    depth.saturating_mul(LEVEL_BUDGET).saturating_add(BASE)
}

pub fn with_depth<T: Send>(depth: usize, work: impl FnOnce() -> T + Send) -> Result<T, Error> {
    if depth <= CALLER_DEPTH {
        return Ok(work());
    }
    let size = stack_for(depth);
    std::thread::scope(|scope| {
        let handle = named(size).spawn_scoped(scope, work).map_err(|error| {
            Error::internal(format!(
                "a stack of {size} bytes for work {depth} levels deep could not be started: {error}"
            ))
        })?;
        match handle.join() {
            Ok(value) => Ok(value),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    })
}

#[cfg(test)]
mod tests;
