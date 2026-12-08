//! What each harness is told at its start: the same rush guidance by
//! whichever channel it reads, Claude Code's --append-system-prompt,
//! Codex's developerInstructions, atop the first message for an ACP agent
//! with no system prompt. Rust-only.

use std::sync::{Arc, Mutex};

use rush_core::adapter::{
    self, Conn, Driver, Feature, Kind, Profile, Registry, Sink, StartOptions,
};

use super::tests::{Kept, with_conn};
use super::*;
use crate::fake::Fake;
use crate::testing::Home;

struct Harness {
    fake: Fake,
    claude: bool,
    seen: Arc<Mutex<Vec<StartOptions>>>,
}

impl adapter::Adapter for Harness {
    fn kind(&self) -> Kind {
        self.fake.kind()
    }
    fn name(&self) -> String {
        self.fake.name()
    }
    fn features(&self) -> adapter::Features {
        self.fake.features()
    }
    fn level(&self) -> adapter::Level {
        self.fake.level()
    }
    fn profiles(&self) -> Vec<Profile> {
        Vec::new()
    }
    fn claude_transcripts(&self) -> bool {
        self.claude
    }
    rush_core::has!(driver: Driver);
}

impl Driver for Harness {
    fn start(&self, o: StartOptions, sink: Arc<dyn Sink>) -> adapter::Result<Box<dyn Conn>> {
        self.seen.lock().unwrap().push(o.clone());
        Driver::start(&self.fake, o, sink)
    }
}

/// Starts a session of kind in a registry holding Claude Code, Codex and
/// Kimi as their adapters say what they take, and gives what its agent
/// was started with and the host.
fn started(id: &str, kind: &'static str, headless: bool) -> (StartOptions, Host) {
    started_with(
        kind,
        Config {
            id: id.into(),
            kind: kind.into(),
            headless,
            ..Config::default()
        },
    )
}

/// started, from a config of its own.
fn started_with(kind: &'static str, cfg: Config) -> (StartOptions, Host) {
    let id = cfg.id.clone();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let reg = Registry::new();
    for (k, claude, prompt) in [
        ("claude", true, true),
        ("codex", false, true),
        ("kimi", false, false),
    ] {
        let mut features = vec![Feature::Run, Feature::Resume, Feature::Mcp];
        if prompt {
            features.push(Feature::Prompt);
        }
        reg.register(Harness {
            fake: Fake { kind: k, features },
            claude,
            seen: if k == kind {
                seen.clone()
            } else {
                Arc::default()
            },
        });
    }
    std::fs::create_dir_all(crate::paths::dir(&id)).unwrap();
    let (h, _rx) = build(reg, Hooks::quiet(), cfg);
    let (g, r) = h.start(h.lock());
    drop(g);
    r.unwrap();
    let o = seen.lock().unwrap().last().cloned().expect("started");
    (o, h)
}

/// Every harness gets rush's guidance: the task list, scratch folder,
/// shell boxes and views, and never an order to end replies on a
/// decisions block: agents ended nearly every reply with one, needed or not. One whose own program isn't
/// Claude Code is told how rush draws replies too, as Claude Code's own
/// prompt tells it.
#[test]
fn every_harness_is_told_rushs_guidance() {
    let _home = Home::new();
    for (kind, formatting) in [("claude", false), ("codex", true), ("kimi", true)] {
        let (o, _h) = started(&format!("g{kind}"), kind, false);
        for (what, part) in [
            ("task list", TASKS_PROMPT),
            ("scratch", SCRATCH_PROMPT),
            ("shell boxes", SHELL_PROMPT),
            ("views", crate::views::VIEWS_PROMPT),
        ] {
            assert!(o.prompt.contains(part), "{kind}: no {what}");
        }
        for asks in ["My picks", "decisions block"] {
            assert!(!o.prompt.contains(asks), "{kind}: told to end on {asks}");
        }
        assert_eq!(
            o.prompt.contains(FORMAT_PROMPT),
            formatting,
            "{kind}: formatting"
        );
    }
}

/// Where scratch goes: $TMPDIR short-lived, worktrees and uncommitted work
/// never there, $RUSH_KEEP for what's looked at again.
#[test]
fn scratch_guidance_says_which_goes_where() {
    for want in [
        "in $TMPDIR, never straight in /tmp",
        "short-lived",
        "cleaned up whenever nothing has it open, at reboot",
        "never put a git worktree, or anything with work not yet committed, in $TMPDIR",
        "the repository's .claude/worktrees, or in $RUSH_KEEP",
        "in $RUSH_KEEP: it stays after the session is done, for 30 days",
    ] {
        assert!(SCRATCH_PROMPT.contains(want), "no {want:?}");
    }
    // A session with no kept folder is never told of one.
    assert!(!SCRATCH_PROMPT_UNKEPT.contains("RUSH_KEEP"));
    assert!(SCRATCH_PROMPT_UNKEPT.contains("the repository's .claude/worktrees. To try"));
}

/// A harness with a system prompt takes it there; one without (Kimi over
/// ACP) has it atop its first message, once, which the conversation
/// doesn't show as yours.
#[test]
fn a_harness_without_a_system_prompt_has_it_atop_the_first_message() {
    let _home = Home::new();
    for (kind, atop) in [("codex", false), ("kimi", true)] {
        let id = format!("f{kind}");
        let (o, h) = started(&id, kind, false);
        let c = Arc::new(Kept::default());
        with_conn(&h, c.clone());
        h.lock().info.state = "idle".into();
        h.send("first", &[], false).unwrap();
        h.lock().info.state = "idle".into();
        h.send("second", &[], false).unwrap();
        let got = c.got.lock().unwrap();
        let want = if atop {
            format!(
                "<system-reminder>\n{}\n</system-reminder>\n\nfirst",
                o.prompt
            )
        } else {
            "first".to_string()
        };
        assert_eq!(got[0].text, want, "{kind}");
        assert_eq!(got[1].text, "second", "{kind}");
        assert_eq!(
            rush_convo::transcript::clean_prompt(&got[0].text),
            "first",
            "{kind}"
        );
    }
}

/// A headless run is read by the program that asked for it: nothing of
/// what rush draws, formatting included.
#[test]
fn a_headless_run_is_told_nothing_rush_draws() {
    let _home = Home::new();
    for kind in ["claude", "codex", "kimi"] {
        let (o, _h) = started(&format!("h{kind}"), kind, true);
        assert!(o.prompt.contains(SCRATCH_PROMPT), "{kind}");
        for part in [SHELL_PROMPT, FORMAT_PROMPT, TASKS_PROMPT] {
            assert!(!o.prompt.contains(part), "{kind}");
        }
    }
}

/// A session run through a program of its own (a client's wrapper, which
/// starts its agent with a cleared environment in a sandbox) is given no
/// kept folder: no $RUSH_KEEP, and no word of one in its prompt, which
/// would send it to a path it can't see or write. Its scratch folder is
/// still its own. One on the agent's own program has both.
#[test]
fn a_wrapped_session_is_told_of_no_kept_folder() {
    let _home = Home::new();
    for (id, binary, kept) in [("kplain", "", true), ("kwrapped", "/run/agent-1", false)] {
        let (o, _h) = started_with(
            "claude",
            Config {
                id: id.into(),
                kind: "claude".into(),
                binary: binary.into(),
                ..Config::default()
            },
        );
        let has_env = o.env.iter().any(|e| e.starts_with("RUSH_KEEP="));
        assert_eq!(has_env, kept, "{id}: RUSH_KEEP in {:?}", o.env);
        assert_eq!(
            o.prompt.contains("$RUSH_KEEP"),
            kept,
            "{id}: keep in its prompt"
        );
        assert!(o.prompt.contains("in $TMPDIR"), "{id}: no scratch folder");
        assert!(o.env.iter().any(|e| e.starts_with("TMPDIR=")), "{id}");
    }
}

/// A session's own prompt, which a remote client sets on its start, reaches
/// each harness by the same channel as rush's guidance.
#[test]
fn a_sessions_own_prompt_reaches_every_harness() {
    let _home = Home::new();
    for kind in ["claude", "codex"] {
        let (o, _h) = started_with(
            kind,
            Config {
                id: format!("s{kind}"),
                kind: kind.into(),
                system_prompt: "Hand files back with baker artifact.".into(),
                ..Config::default()
            },
        );
        assert!(
            o.prompt.contains("Hand files back with baker artifact."),
            "{kind}"
        );
        assert!(
            o.prompt.contains(TASKS_PROMPT),
            "{kind}: rush's own guidance stays"
        );
    }
}
