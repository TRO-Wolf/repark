use crate::error::Error;

pub const PLAN_NESTING_LIMIT: usize = 4_096;

pub const LEVEL_BUDGET: usize = 16 * 1024;

pub const CALLER_DEPTH: usize = 64;

const BASE: usize = 256 * 1024;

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
        let handle = std::thread::Builder::new()
            .stack_size(size)
            .spawn_scoped(scope, work)
            .map_err(|error| {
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
