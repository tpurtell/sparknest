//! Names the steps of the recovery from a host crash as it passes them, so
//! a test can end the process at each one (#1381). Does nothing otherwise.

use std::sync::OnceLock;

static HOOK: OnceLock<fn(&'static str)> = OnceLock::new();

/// Call `f` at every step from now on (tests, once per process).
pub fn on_step(f: fn(&'static str)) {
    let _ = HOOK.set(f);
}

pub fn at(step: &'static str) {
    if let Some(f) = HOOK.get() {
        f(step);
    }
}
