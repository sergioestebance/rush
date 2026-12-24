//! The host keeps a rush-mode session alive outside the rush view.
//!
//! Each session gets one small detached `rush host run <id>` process. It
//! owns the session's agent, run headless through its adapter
//! (rush_core's Driver and Conn: the adapter's reader thread pushes what
//! the session says into one sink, the host's queue), and serves a unix
//! socket: a client that connects is sent what the session has said so
//! far, then everything live, and can send messages, answer permission
//! prompts, interrupt or stop.
//!
//! The socket's protocol (ops in, lines out), config.json, info.json,
//! events.jsonl, exchanges.jsonl, the inbox and the views are Go rush's,
//! byte for byte: a Go UI talks to a Rust host and back
//! (tests/fixtures are what Go wrote, at go-final, frozen
//! there).
//!
//! Ported from internal/host (host.go, client.go, hello.go, kind.go,
//! pack.go, reload.go, events.go, views.go, viewacts.go, workspace.go,
//! tmp.go, trim.go, shim.go, exchange_journal.go, inbox.go, title.go and
//! the parts of the rest they need) and the host's commands in cmd/rush
//! (`rush host`, `rush attach`, `rush view`, `rush inbox`, `rush reload`).

pub mod agentmatch;
pub mod agents;
pub mod agtools;
pub mod away;
pub mod cheap;
pub mod cli;
pub mod client;
pub mod commands;
pub mod decisions;
pub mod emeritus;
pub mod events;
pub mod exchange_journal;
#[cfg(any(test, feature = "fake"))]
pub mod fake;
pub mod feed;
pub mod hello;
pub mod hosts;
pub mod inbox;
pub mod json;
pub mod keep;
pub mod kind;
pub mod left;
pub mod lines;
pub mod longtask;
pub mod memshare;
pub mod name;
pub mod native;
pub mod op;
pub mod open;
pub mod pack;
pub mod paths;
pub mod reload;
pub mod remind;
pub mod replace;
pub mod revive;
pub mod server;
pub mod shim;
pub mod stuck;
pub mod subtool;
pub mod sys;
pub mod taskwatch;
pub mod timer;
pub mod title;
pub mod tmp;
pub mod trim;
pub mod upgrade;
pub mod viewacts;
pub mod viewparse;
pub mod views;
pub mod viewstale;
pub mod viewwords;
pub mod wire;
pub mod work;
pub mod workspace;

#[cfg(test)]
mod gofiles;
#[cfg(test)]
mod restart_tests;
#[cfg(test)]
pub(crate) mod testing;

use std::time::Duration;

pub use client::{
    Client, ClientError, Lister, deliver, ensure, list, read_config, read_info, remove, restart,
    restart_agent, restart_with_mcp, running, spawn,
};
pub use lines::{Decoder, Line, Sent, decode};
pub use op::Op;
pub use paths::{dir, events_path, new_session_id, root, short_id, sock_path};
pub use server::run;
pub use wire::{
    Away, BinStamp, Branch, Config, Held, Info, Left, Limit, MCP_FROM, PROTO, Retry, Task,
    Workspace, with_mcp,
};

/// How long a sent message keeps an idle agent up (host.go:1145).
pub const UNANSWERED_FOR: Duration = Duration::from_secs(60);

/// Whether a session's host process (Info.host_pid) is running. A host
/// publishes "stopped" just before it exits, so the state alone can say
/// stopped while the process is still there.
pub fn alive(pid: i64) -> bool {
    if pid <= 0 || pid > i32::MAX as i64 {
        return false;
    }
    // SAFETY: kill with signal 0 only asks whether pid can be signalled.
    let r = unsafe { libc::kill(pid as i32, 0) };
    let ok = r == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM);
    // A host rush started before a #reload exec'd it is never reaped, so
    // once it ends it lingers as a zombie that kill(pid, 0) still finds.
    ok && !rush_sys::proc::zombie(pid as i32)
}

/// Whether the host info names still runs: its pid answers, and the
/// process holding that pid started before the host last published
/// (rush_sys::proc::started_after). Only a running host writes
/// `updated_at`, so a process that started later holds a pid handed out
/// again and is not the host: a stop has nothing to wait for, a delete
/// nothing to spare.
pub fn host_alive(info: &Info) -> bool {
    alive(info.host_pid)
        && !rush_sys::proc::started_after(
            info.host_pid as rush_sys::proc::Pid,
            info.updated_at.to_ms(),
        )
}

// Every test runs in a throwaway home (rush-testenv).
#[cfg(test)]
rush_testenv::sandboxed!();

#[cfg(test)]
mod host_alive_tests {
    use super::*;
    use rush_state::Time;

    fn info(pid: u32, updated_ms: i64) -> Info {
        Info {
            host_pid: pid as i64,
            updated_at: Time::from_ms(updated_ms),
            ..Info::default()
        }
    }

    /// A pid another program took after the host last published is not
    /// the host; the host itself, publishing after it started, is.
    #[test]
    fn a_pid_taken_by_a_later_program_is_not_the_host() {
        let mut other = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let now = Time::now().to_ms();
        let pid = other.id();
        let (later, own) = (
            host_alive(&info(pid, now - 3_600_000)),
            host_alive(&info(pid, now)),
        );
        let _ = other.kill();
        let _ = other.wait();
        assert!(
            !later,
            "a process started an hour after the host's last word"
        );
        assert!(own, "the host, which published after it started");
        assert!(
            host_alive(&info(std::process::id(), 0)),
            "no word yet: a doubt leaves it running"
        );
    }
}
