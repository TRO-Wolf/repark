use std::time::Instant;

use super::{
    CALLER_DEPTH, Depth, HOP_LEVELS, NODE_LEVELS, PLAN_NESTING_LIMIT, descend_fmt, hop_stack,
    stack_for, with_depth,
};
use crate::Condition;

#[rustfmt::skip]
mod example;

const SMALL_STACK: usize = 2 << 20;

fn on_small_stack<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .expect("spawn")
        .join()
        .expect("the work finished on a 2 MiB stack")
}

const FRAME: usize = 12 * 1024;

fn descend(levels: usize) -> usize {
    let frame = [1u8; FRAME];
    std::hint::black_box(&frame);
    if levels == 0 {
        return usize::from(frame[0]);
    }
    descend(levels - 1) + usize::from(frame[1])
}

#[test]
fn shallow_work_stays_on_the_callers_thread() {
    let caller = std::thread::current().id();
    let ran = with_depth(CALLER_DEPTH, || std::thread::current().id()).expect("run");
    assert_eq!(ran, caller);
}

#[test]
fn deep_work_runs_on_its_own_stack() {
    let caller = std::thread::current().id();
    let ran = with_depth(CALLER_DEPTH + 1, || std::thread::current().id()).expect("run");
    assert_ne!(ran, caller);
    let levels = on_small_stack(|| with_depth(1_000, || descend(1_000)).expect("run"));
    assert_eq!(levels, 1_001);
}

#[test]
fn a_level_of_twelve_kilobytes_fits_the_budget() {
    let deepest = on_small_stack(|| with_depth(PLAN_NESTING_LIMIT, || descend(PLAN_NESTING_LIMIT)));
    assert_eq!(deepest.expect("run"), PLAN_NESTING_LIMIT + 1);
}

#[test]
fn both_paths_give_the_same_result() {
    let work = |depth: usize| with_depth(depth, || (1..=20u64).product::<u64>());
    assert_eq!(
        work(0).expect("caller"),
        work(PLAN_NESTING_LIMIT).expect("own stack")
    );
    let text = String::from("borrowed");
    let length = with_depth(PLAN_NESTING_LIMIT, || text.len()).expect("run");
    assert_eq!(length, 8);
}

#[test]
fn a_stack_that_cannot_be_started_is_an_error() {
    let error = with_depth(1 << 46, || 1).expect_err("no such stack");
    assert_eq!(error.condition(), Condition::InternalError);
    assert!(
        error.message().contains("could not be started"),
        "{}",
        error.message()
    );
    assert_eq!(stack_for(usize::MAX), usize::MAX);
}

#[test]
#[should_panic(expected = "inside the work")]
fn a_panic_in_the_work_reaches_the_caller() {
    let _ = with_depth(PLAN_NESTING_LIMIT, || panic!("inside the work"));
}

#[test]
fn the_cost_of_each_path() {
    let runs = 2_000u32;
    let started = Instant::now();
    for _ in 0..runs {
        with_depth(0, || 1).expect("run");
    }
    let caller = started.elapsed() / runs;
    let started = Instant::now();
    for _ in 0..runs {
        with_depth(PLAN_NESTING_LIMIT, || 1).expect("run");
    }
    let own = started.elapsed() / runs;
    println!(
        "with_depth per call: caller's stack {caller:?}, own stack of {} bytes {own:?}",
        stack_for(PLAN_NESTING_LIMIT)
    );
}

fn chain(left: usize, depth: Depth, threads: &mut Vec<std::thread::ThreadId>) -> usize {
    if threads.last() != Some(&std::thread::current().id()) {
        threads.push(std::thread::current().id());
    }
    if left == 0 {
        return depth.left();
    }
    super::descend(depth, |depth| {
        let mut inner = Vec::new();
        let found = chain(left - 1, depth, &mut inner);
        threads.extend(inner);
        found
    })
}

#[test]
fn a_node_walk_moves_once_past_the_callers_levels() {
    let mut threads = Vec::new();
    chain(NODE_LEVELS, Depth::START, &mut threads);
    threads.dedup();
    assert_eq!(threads.len(), 1, "no move within the caller's levels");
    let mut threads = Vec::new();
    let left = chain(NODE_LEVELS + 10, Depth::START, &mut threads);
    threads.dedup();
    assert_eq!(threads.len(), 2, "one move past them");
    assert_eq!(left, HOP_LEVELS - 9);
    assert!(hop_stack() >= HOP_LEVELS * 6 * 1024);
}

fn name_here() -> (std::thread::ThreadId, Option<String>) {
    let current = std::thread::current();
    (current.id(), current.name().map(str::to_string))
}

fn started_names() -> (bool, Option<String>, Option<String>) {
    let caller = std::thread::current().id();
    let (deep, deep_name) = with_depth(PLAN_NESTING_LIMIT, name_here).expect("run");
    let (hop, hop_name) = super::moved(|_| name_here());
    (deep != caller && hop != caller, deep_name, hop_name)
}

fn on_thread_named(name: Option<&str>) -> (bool, Option<String>, Option<String>) {
    let builder = std::thread::Builder::new();
    let builder = match name {
        Some(name) => builder.name(name.to_string()),
        None => builder,
    };
    builder
        .spawn(started_names)
        .expect("spawn")
        .join()
        .expect("the names were read")
}

#[test]
fn a_started_thread_carries_its_callers_name_and_an_unnamed_callers_stay_unnamed() {
    let named = Some("a caller".to_string());
    assert_eq!(
        on_thread_named(Some("a caller")),
        (true, named.clone(), named)
    );
    assert_eq!(on_thread_named(None), (true, None, None));
}

struct Nest(usize);

impl std::fmt::Debug for Nest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        show(self.0, f, Depth::START)
    }
}

fn show(levels: usize, f: &mut std::fmt::Formatter<'_>, depth: Depth) -> std::fmt::Result {
    descend_fmt(depth, f, &|f, depth| {
        if levels == 0 {
            return f.write_str("leaf");
        }
        f.debug_struct("Nest")
            .field("inner", &Inner(levels - 1, depth))
            .finish()
    })
}

struct Inner(usize, Depth);

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        show(self.0, f, self.1)
    }
}

#[test]
fn a_moved_debug_prints_as_one_that_stayed() {
    let deep = NODE_LEVELS + 5;
    let plain = format!("{:?}", Nest(deep));
    assert_eq!(
        plain,
        format!("{}leaf{}", "Nest { inner: ".repeat(deep), " }".repeat(deep))
    );
    let pretty = format!("{:#?}", Nest(deep));
    let mut expected = String::from("leaf");
    for _ in 0..deep {
        expected = format!(
            "Nest {{\n    inner: {},\n}}",
            expected.replace('\n', "\n    ")
        );
    }
    assert_eq!(pretty, expected);
}
