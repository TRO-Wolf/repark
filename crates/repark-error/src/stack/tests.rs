use std::time::Instant;

use super::{CALLER_DEPTH, PLAN_NESTING_LIMIT, stack_for, with_depth};
use crate::Condition;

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
