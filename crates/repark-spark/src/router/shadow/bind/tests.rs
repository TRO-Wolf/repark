use std::panic::{PanicHookInfo, catch_unwind, set_hook, take_hook};
use std::sync::{Barrier, Mutex, Once, PoisonError};

use repark_error::Condition;
use repark_error::stack::{PLAN_NESTING_LIMIT, moved, with_depth};

use super::{SHADOW_THREAD, guarded, on_thread, quiet, wrap};

static RECORDED: Mutex<Vec<String>> = Mutex::new(Vec::new());
static RECORDER: Once = Once::new();

fn said(info: &PanicHookInfo<'_>) -> String {
    let payload = info.payload();
    payload
        .downcast_ref::<&str>()
        .map(|text| (*text).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_default()
}

fn recording() {
    RECORDER.call_once(|| {
        quiet();
        let below = take_hook();
        set_hook(Box::new(move |info| {
            RECORDED
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(said(info));
            below(info);
        }));
        wrap();
    });
}

fn reached(message: &str) -> bool {
    RECORDED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|seen| seen == message)
}

fn name_here() -> (std::thread::ThreadId, Option<String>) {
    let current = std::thread::current();
    (current.id(), current.name().map(str::to_string))
}

#[test]
fn a_panic_in_the_shadows_work_reaches_no_print() {
    recording();
    let caller = std::thread::current().id();
    let ((shadow, name), deep) =
        guarded(|| (name_here(), with_depth(PLAN_NESTING_LIMIT, name_here)))
            .expect("started")
            .expect("no panic");
    let (deep, deep_name) = deep.expect("run");
    assert!(shadow != caller && deep != shadow && deep != caller);
    assert_eq!(name.as_deref(), Some(SHADOW_THREAD));
    assert_eq!(deep_name.as_deref(), Some(SHADOW_THREAD));
    let on_shadow = guarded(|| -> u8 { panic!("r5b on the shadow's thread") });
    let on_deep = guarded(|| {
        with_depth(PLAN_NESTING_LIMIT, || -> u8 {
            panic!("r5b on a deep plan's thread")
        })
    });
    let on_hop = guarded(|| moved(|_| -> u8 { panic!("r5b on a hop's thread") }));
    assert!(matches!(on_shadow, Ok(None)));
    assert!(matches!(on_deep, Ok(None)));
    assert!(matches!(on_hop, Ok(None)));
    for message in [
        "r5b on the shadow's thread",
        "r5b on a deep plan's thread",
        "r5b on a hop's thread",
    ] {
        assert!(!reached(message), "{message}");
    }
}

#[test]
fn a_panic_on_a_thread_of_any_other_name_reaches_the_wrapped_hook() {
    recording();
    let named = std::thread::Builder::new()
        .name("another".to_string())
        .spawn(|| -> u8 { panic!("r5b on another named thread") })
        .expect("spawn")
        .join();
    let deep = std::thread::Builder::new()
        .name("another".to_string())
        .spawn(|| {
            catch_unwind(|| {
                with_depth(PLAN_NESTING_LIMIT, || -> u8 {
                    panic!("r5b on another caller's deep thread")
                })
            })
        })
        .expect("spawn")
        .join();
    let unnamed = std::thread::Builder::new()
        .spawn(|| -> u8 { panic!("r5b on an unnamed thread") })
        .expect("spawn")
        .join();
    let here = catch_unwind(|| -> u8 { panic!("r5b on the test's thread") });
    assert!(named.is_err() && unnamed.is_err() && here.is_err());
    assert!(matches!(deep, Ok(Err(_))));
    for message in [
        "r5b on another named thread",
        "r5b on another caller's deep thread",
        "r5b on an unnamed thread",
        "r5b on the test's thread",
    ] {
        assert!(reached(message), "{message}");
    }
}

#[test]
fn a_panic_outside_the_shadow_reaches_the_wrapped_hook_while_the_shadow_runs() {
    recording();
    let inside = Barrier::new(2);
    let done = Barrier::new(2);
    std::thread::scope(|scope| {
        let shadow = scope.spawn(|| {
            guarded(|| {
                inside.wait();
                done.wait();
                1u8
            })
        });
        inside.wait();
        let outside = scope
            .spawn(|| -> u8 { panic!("r5b outside while the shadow runs") })
            .join();
        let here = catch_unwind(|| -> u8 { panic!("r5b on the caller while the shadow runs") });
        done.wait();
        assert!(outside.is_err() && here.is_err());
        assert!(matches!(shadow.join(), Ok(Ok(Some(1)))));
    });
    assert!(reached("r5b outside while the shadow runs"));
    assert!(reached("r5b on the caller while the shadow runs"));
}

#[test]
fn a_shadow_thread_that_cannot_be_started_is_an_error() {
    let error = on_thread(1 << 60, || 1u8).expect_err("no such stack");
    assert_eq!(error.condition(), Condition::InternalError);
    assert!(
        error.message().contains("could not be started"),
        "{}",
        error.message()
    );
}
