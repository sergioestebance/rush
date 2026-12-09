//! Whether rush renews sign-ins on its own. A machine whose logins a
//! gateway hands out (`rush serve --logins-from-gateway`, or
//! RUSH_LOGINS_FROM_GATEWAY=1 in any rush's environment) never does: the
//! gateway renews a sign-in only while it holds a lock across machines,
//! and asks serve to (POST /api/logins/{provider}/{id}/renew). A refresh
//! replaces a sign-in's tokens, so two machines renewing one each on its
//! own revoke each other's. Rust-only.

use std::cell::Cell;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

/// The variable that turns it on for any rush process.
pub const ENV: &str = "RUSH_LOGINS_FROM_GATEWAY";

static ON: AtomicBool = AtomicBool::new(false);

thread_local! {
    /// This thread's answer over the process's: for tests, which run side
    /// by side in one process.
    static THREAD: Cell<Option<bool>> = const { Cell::new(None) };
}

/// Whether ENV says so: set to anything but "", "0" or "false".
fn from_env() -> bool {
    static ENV_ON: OnceLock<bool> = OnceLock::new();
    *ENV_ON.get_or_init(|| {
        std::env::var(ENV)
            .map(|v| !matches!(v.trim(), "" | "0" | "false"))
            .unwrap_or(false)
    })
}

/// Whether only the gateway renews sign-ins on this machine: rush itself
/// never does, whatever a reading or a switch finds.
pub fn by_gateway() -> bool {
    THREAD
        .with(Cell::get)
        .unwrap_or_else(|| ON.load(Ordering::Relaxed) || from_env())
}

/// Turns it on (or off) for the whole process: serve's flag.
pub fn set_by_gateway(on: bool) {
    ON.store(on, Ordering::Relaxed);
}

/// Sets this thread's answer over the process's; None goes back to it.
/// For tests.
pub fn set_thread_by_gateway(on: Option<bool>) {
    THREAD.with(|t| t.set(on));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_thread_answers_over_the_process() {
        assert!(!by_gateway(), "off unless asked");
        set_thread_by_gateway(Some(true));
        assert!(by_gateway());
        set_thread_by_gateway(None);
        assert!(!by_gateway());
    }
}
