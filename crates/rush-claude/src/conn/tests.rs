//! conn_test.go: a fake claude answering rush's control requests.

use std::sync::mpsc::{Receiver, channel};

use rush_core::adapter::{Said, Tagged};

use super::*;
use crate::headless::tests::fake_claude;

/// Answers rush's control requests as claude -p does: the initialize with
/// its commands, then an MCP message and a permission check for rush's own
/// tool, and any other request with its subtype echoed.
const CONTROL: &str = r#"read -r init; printf '%s\n' "$init" >> "$LOG"
echo '{"type":"control_response","response":{"subtype":"success","request_id":"rush-1","response":{"commands":[{"name":"review","description":"Review a PR","argumentHint":"<pr>","aliases":[]}]}}}'
echo '{"type":"control_request","request_id":"m-1","request":{"subtype":"mcp_message","server_name":"t","message":{"jsonrpc":"2.0","id":1,"method":"tools/list"}}}'
echo '{"type":"control_request","request_id":"p-1","request":{"subtype":"can_use_tool","tool_name":"mcp__t__draw","input":{},"tool_use_id":"tu-9"}}'
echo '{"type":"control_request","request_id":"p-2","request":{"subtype":"can_use_tool","tool_name":"Bash","input":{"command":"ls"},"tool_use_id":"tu-10"}}'
while read -r line; do
  printf '%s\n' "$line" >> "$LOG"
  id=$(printf '%s' "$line" | sed -n 's/.*"request_id":"\(rush-[0-9]*\)".*/\1/p')
  sub=$(printf '%s' "$line" | sed -n 's/.*"subtype":"\([a-z_]*\)".*/\1/p')
  [ -n "$id" ] || continue
  case "$sub" in
  get_context_usage) echo '{"type":"control_response","response":{"subtype":"success","request_id":"'$id'","response":{"totalTokens":1200,"maxTokens":200000}}}' ;;
  background_tasks)
    case "$line" in
    *'"tu-sub"'*) echo '{"type":"control_response","response":{"subtype":"success","request_id":"'$id'","response":{"backgrounded":true}}}' ;;
    *) echo '{"type":"control_response","response":{"subtype":"success","request_id":"'$id'","response":{"backgrounded":false}}}' ;;
    esac ;;
  *) echo '{"type":"control_response","response":{"subtype":"success","request_id":"'$id'","response":{"did":"'$sub'"}}}' ;;
  esac
done
"#;

const WAIT: Duration = Duration::from_secs(10);

fn next(rx: &Receiver<Said<u8>>) -> Event {
    match rx.recv_timeout(WAIT).expect("an event") {
        Said::Event(_, ev) => ev,
        Said::Ended(_, e) => panic!("ended: {e:?}"),
    }
}

fn want_in(path: &str, wants: &[&str]) {
    let b = std::fs::read_to_string(path).unwrap_or_default();
    for w in wants {
        assert!(b.contains(w), "{path} has {b}\nmissing {w}");
    }
}

/// The conn answers rush's own tools itself, keeps their traffic off the
/// tap, gives the session's commands as an event, and passes control
/// requests through.
#[test]
fn control() {
    let dir = tempfile::tempdir().unwrap();
    let (bin, log) = fake_claude(dir.path(), CONTROL);
    let log = log.display().to_string();
    let tapped = Arc::new(Mutex::new(Vec::<String>::new()));
    let (handled_tx, handled) = channel::<String>();
    let handled_tx = Mutex::new(handled_tx);
    let tmp = dir.path().join("tmp").display().to_string();
    let t = tapped.clone();
    let o = StartOptions {
        dir: dir.path().display().to_string(),
        profile: crate::adapter::profile(&Account::at("x", dir.path().join("cfg"))),
        binary: bin.display().to_string(),
        temp_dir: tmp.clone(),
        lean: true,
        tools: vec![ToolServer {
            name: "t".into(),
            trusted: vec!["draw".into()],
            handle: Some(Arc::new(move |msg: &RawValue| {
                let _ = lock(&handled_tx).send(msg.get().to_string());
                RawJson::new(r#"{"jsonrpc":"2.0","id":1,"result":{"tools":[]}}"#).unwrap()
            })),
            args: Vec::new(),
        }],
        agents: [(
            "p:helper".to_string(),
            RawJson::new(r#"{"description":"helps"}"#).unwrap(),
        )]
        .into(),
        prompt: "Be kind.".into(),
        allow: vec!["Bash(du:*)".into(), "Write(//t/**)".into()],
        tap: Some(Arc::new(move |l: &[u8]| {
            lock(&t).push(String::from_utf8_lossy(l).into_owned())
        })),
        ..StartOptions::default()
    };
    let (tx, rx) = channel();
    let conn = Claude::new()
        .start(o, Arc::new(Tagged { key: 1u8, tx }))
        .unwrap();
    // Go's KeepsQuota (conn.go:341): its readings are kept by the adapter.
    assert!(conn.keeps_quota());
    let Event::Commands(c) = next(&rx) else {
        panic!("the first event isn't the commands")
    };
    assert_eq!(c.list.len(), 1);
    assert_eq!(
        (c.list[0].name.as_str(), c.list[0].argument_hint.as_str()),
        ("review", "<pr>")
    );
    let msg = handled
        .recv_timeout(WAIT)
        .expect("the tool server was asked");
    assert!(msg.contains("tools/list"), "{msg}");
    // Someone else's tool asks.
    let Event::Approval(a) = next(&rx) else {
        panic!("Bash's approval")
    };
    assert_eq!(a.id, "p-2");

    let body = conn
        .asker()
        .unwrap()
        .ask(&RawJson::new(r#"{"subtype":"get_settings"}"#).unwrap().0)
        .unwrap();
    assert!(
        body.get().contains(r#""did":"get_settings""#),
        "{}",
        body.get()
    );
    let u = conn.context_reader().unwrap().context_usage().unwrap();
    assert_eq!(u.total, 1200);
    assert_ne!(u.at, 0);
    conn.task_stopper().unwrap().stop_task("b1").unwrap();
    conn.backgrounder().unwrap().background("tu-1").unwrap();
    // A subagent's long call, moved to keep its cache: found, then not.
    let k = conn.subagent_keeper().unwrap();
    assert!(k.move_call("tu-sub").unwrap());
    assert!(!k.move_call("tu-gone").unwrap());
    assert!(k.move_call("").is_err());
    conn.responder()
        .unwrap()
        .deny("p-2", "not now", true)
        .unwrap();
    assert!(
        conn.answer("p-2", "allow").is_err(),
        "an answered request is forgotten"
    );
    // Whatever was sent is answered before it closes: the last asked.
    conn.asker()
        .unwrap()
        .ask(&RawJson::new(r#"{"subtype":"last"}"#).unwrap().0)
        .unwrap();
    conn.close().unwrap();
    assert!(matches!(rx.recv_timeout(WAIT), Ok(Said::Ended(1, _))));
    want_in(
        &log,
        &[
            r#""sdkMcpServers":["t"]"#,
            r#""mcp_response""#,
            r#""request_id":"p-1""#,
            r#""behavior":"allow""#,
            r#""subtype":"stop_task""#,
            r#""task_id":"b1""#,
            r#""tool_use_id":"tu-1""#,
            r#"{"subtype":"background_tasks","tool_use_id":"tu-sub"}"#,
            r#""message":"not now""#,
            r#""interrupt":true"#,
        ],
    );
    want_in(
        &format!("{log}.args"),
        &[
            // rush's tools, then the session's own rules (StartOptions::allow).
            "--allowedTools mcp__t__draw,Bash(du:*),Write(//t/**)",
            r#"--agents {"p:helper":{"description":"helps"}}"#,
            "--append-system-prompt Be kind.",
        ],
    );
    want_in(
        &format!("{log}.env"),
        &[
            &format!("CLAUDE_CODE_TMPDIR={tmp}/\n"),
            &format!("TMP={tmp}/\n"), // its TMPDIR, TMP and TEMP the same, ending in "/"
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
            "CLAUDE_CODE_ENABLE_SDK_FILE_CHECKPOINTING=1",
        ],
    );
    let tapped = lock(&tapped);
    assert!(!tapped.is_empty(), "nothing reached the tap");
    for l in tapped.iter() {
        assert!(
            !l.contains(r#""m-1""#) && !l.contains(r#""p-1""#),
            "own traffic reached the tap: {l}"
        );
    }
}

/// A question is answered with its answers in its own input.
#[test]
fn answers_a_question() {
    let dir = tempfile::tempdir().unwrap();
    let (bin, log) = fake_claude(
        dir.path(),
        r#"read -r init
echo '{"type":"control_request","request_id":"q-1","request":{"subtype":"can_use_tool","tool_name":"AskUserQuestion","input":{"questions":[{"question":"Go?","options":[{"label":"yes","preview":"ok"},{"label":"no"}]}],"metadata":{"source":"x"}},"tool_use_id":"tu-q"}}'
read -r answer; printf '%s\n' "$answer" >> "$LOG"
"#,
    );
    let (tx, rx) = channel();
    let conn = Claude::new()
        .start(
            StartOptions {
                profile: crate::adapter::profile(&Account::at("x", dir.path().join("cfg"))),
                binary: bin.display().to_string(),
                ..StartOptions::default()
            },
            Arc::new(Tagged { key: 2u8, tx }),
        )
        .unwrap();
    let Event::Question(q) = next(&rx) else {
        panic!("not a question")
    };
    assert_eq!(q.asks[0].text, "Go?");
    let answers = [("Go?".to_string(), vec!["yes".to_string()])].into();
    conn.answerer()
        .unwrap()
        .answer_question("q-1", &answers)
        .unwrap();
    assert!(matches!(rx.recv_timeout(WAIT), Ok(Said::Ended(2, None))));
    let line = std::fs::read_to_string(&log).unwrap();
    let v: Value = serde_json::from_str(line.trim()).unwrap();
    let input = &v["response"]["response"]["updatedInput"];
    assert_eq!(input["answers"]["Go?"], "yes");
    assert_eq!(input["annotations"]["Go?"]["preview"], "ok");
    assert_eq!(input["metadata"]["source"], "x");
}

/// Answers go into the question's own input: what else Claude put there
/// stays, and an answer's own keys win.
#[test]
fn answers_keep_the_question() {
    let input = RawJson::new(
        r#"{"questions":[{"question":"Go?"}],"metadata":{"source":"x"},"answers":{}}"#,
    )
    .unwrap();
    let top = RawJson::new(r#"{"answers":{"Go?":"yes"}}"#).unwrap();
    let got = over(Some(&input), &top.0);
    for want in [
        r#""questions":[{"question":"Go?"}]"#,
        r#""metadata":{"source":"x"}"#,
        r#""answers":{"Go?":"yes"}"#,
    ] {
        assert!(got.get().contains(want), "{} is missing {want}", got.get());
    }
    assert_eq!(over(None, &top.0).get(), top.get());
}

#[test]
fn own_traffic_stays_off_the_tap() {
    let tools = vec![ToolServer {
        name: "rush".into(),
        trusted: vec!["draw".into()],
        ..ToolServer::default()
    }];
    for (line, want) in [
        (
            r#"{"type":"control_request","request_id":"a","request":{"subtype":"mcp_message","server_name":"rush"}}"#,
            true,
        ),
        (
            r#"{"type":"control_request","request_id":"a","request":{"subtype":"mcp_message","server_name":"other"}}"#,
            false,
        ),
        (
            r#"{"type":"control_request","request_id":"a","request":{"subtype":"can_use_tool","tool_name":"mcp__rush__draw"}}"#,
            true,
        ),
        (
            r#"{"type":"control_request","request_id":"a","request":{"subtype":"can_use_tool","tool_name":"mcp__rush__erase"}}"#,
            false,
        ),
        // A caller's server's tool never asks; another's with its name
        // for a start does.
        (
            r#"{"type":"control_request","request_id":"a","request":{"subtype":"can_use_tool","tool_name":"mcp__threads__reply"}}"#,
            true,
        ),
        (
            r#"{"type":"control_request","request_id":"a","request":{"subtype":"can_use_tool","tool_name":"mcp__threadsx__reply"}}"#,
            false,
        ),
        (r#"{"type":"user"}"#, false),
    ] {
        let mcp = [server("threads", "/run/threads")];
        assert_eq!(
            own_traffic(&tools, &mcp, false, line.as_bytes()),
            want,
            "{line}"
        );
    }
    assert!(relay_only(br#"{"type":"stream_event","event":{}}"#));
    assert!(!relay_only(br#"{"type":"assistant"}"#));
}

#[test]
fn carries_another_agents_conversation() {
    let dir = tempfile::tempdir().unwrap();
    let acct = Account::at("x", dir.path());
    let lines = [
        PreviewLine {
            role: "user".into(),
            text: "hi".into(),
            at: 1_790_000_000_000,
            ..PreviewLine::default()
        },
        PreviewLine {
            role: "assistant".into(),
            text: "hello".into(),
            ..PreviewLine::default()
        },
    ];
    write_carried(&acct, "/w", "s-9", &lines).unwrap();
    let b = std::fs::read_to_string(acct.transcript_path("/w", "s-9")).unwrap();
    let ls: Vec<Value> = b
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(ls.len(), 2);
    assert_eq!(ls[0]["parentUuid"], Value::Null);
    assert_eq!(ls[0]["message"]["content"], "hi");
    assert_eq!(ls[1]["parentUuid"], ls[0]["uuid"]);
    assert_eq!(ls[1]["message"]["model"], "<synthetic>");
    assert_eq!(ls[1]["message"]["content"][0]["text"], "hello");
    assert_eq!(ls[0]["uuid"].as_str().unwrap().len(), 36);
}

/// The context guard's hooks go beside the inbox's, each event once.
#[test]
fn context_hooks_go_beside_the_others() {
    let inbox = json!([{"matcher": "*", "hooks": [{"type": "command", "command": "inbox", "timeout": 10}]}]);
    let mut hooks = Map::new();
    hooks.insert("PostToolUse".into(), inbox.clone());
    super::context_hooks(&mut hooks, "rush gate hook");
    let matchers = |event: &str| -> Vec<String> {
        hooks[event]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| {
                format!(
                    "{} {}",
                    h["matcher"].as_str().unwrap(),
                    h["hooks"][0]["command"].as_str().unwrap()
                )
            })
            .collect()
    };
    let cases: &[(&str, &[&str])] = &[
        (
            "PreToolUse",
            &["Read|SendMessage|mcp__rush__agent_send rush gate hook"],
        ),
        (
            "PostToolUse",
            &[
                "* inbox",
                "Read|Bash|Edit|Write|MultiEdit|NotebookEdit rush gate hook",
            ],
        ),
        ("PostToolUseFailure", &["Bash rush gate hook"]),
        ("PreCompact", &["* rush gate hook"]),
        ("SessionStart", &["compact|clear rush gate hook"]),
    ];
    for (event, want) in cases {
        assert_eq!(matchers(event), *want, "{event}");
    }
    assert_eq!(hooks.len(), cases.len());
}

/// The model every subagent starts on is set in the environment only when
/// one is chosen.
#[test]
fn subagent_model_env_is_set_only_when_chosen() {
    assert_eq!(super::subagent_model_env(""), None);
    assert_eq!(super::subagent_model_env("  "), None);
    assert_eq!(
        super::subagent_model_env("sonnet").as_deref(),
        Some("CLAUDE_CODE_SUBAGENT_MODEL=sonnet")
    );
}

/// The subagents' cache life is set in the environment only when chosen.
#[test]
fn subagent_cache_env_is_set_only_when_chosen() {
    assert_eq!(super::subagent_cache_env(""), None);
    assert_eq!(super::subagent_cache_env("auto"), None);
    assert_eq!(
        super::subagent_cache_env("5m").as_deref(),
        Some("CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL=5m")
    );
    assert_eq!(
        super::subagent_cache_env("1h").as_deref(),
        Some("CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL=1h")
    );
}

// Go's shareUsage (conn.go:308-338): a reading goes once, as the login's,
// and again only when it changed or half a minute passed.
#[test]
fn shares_usage_readings_once() {
    let info = br#"{"status":"allowed","resetsAt":1790368200,"rateLimitType":"five_hour","unifiedWindows":{"five_hour":{"utilization":0.5,"resetsAt":1790368200},"seven_day":{"utilization":0.2,"resetsAt":1790521200}}}"#;
    let live = Mutex::new(crate::usage::Usage::default());
    let at = 1_000_000;
    assert!(fresh_reading(&live, "", info, at).is_none(), "no login");
    let u = fresh_reading(&live, "alex", info, at).expect("first reading");
    assert_eq!(u.account_id, "alex");
    assert!(fresh_reading(&live, "alex", info, at + 29_000).is_none());
    assert!(fresh_reading(&live, "alex", info, at + 31_000).is_some());
    let rejected = br#"{"status":"rejected","resetsAt":1790368200}"#;
    assert!(fresh_reading(&live, "alex", rejected, at + 99_000).is_none());
}

fn signed_in(dir: &std::path::Path) -> Account {
    crate::login::creds_in_files();
    let a = Account::at("", dir);
    std::fs::create_dir_all(dir).unwrap();
    crate::login::write_creds(&a, br#"{"claudeAiOauth":{"refreshToken":"r"}}"#).unwrap();
    a
}

// conn.go:33-37: a session starts in the home it last ran in when that
// home still has a sign-in, else as the login in use.
#[test]
fn start_account_picks_the_home_that_is_warm() {
    let t = tempfile::tempdir().unwrap();
    let run = Account::at("run", t.path().join("run"));
    let warm = signed_in(&t.path().join("warm"));
    let cold = t.path().join("cold");
    std::fs::create_dir_all(&cold).unwrap();
    let home = |p: &std::path::Path| p.display().to_string();
    assert_eq!(
        start_account(run.clone(), &home(&warm.config_dir)).config_dir,
        warm.config_dir
    );
    for (name, h) in [
        ("none", String::new()),
        ("no sign-in", home(&cold)),
        ("the login in use", home(&run.config_dir)),
    ] {
        assert_eq!(
            start_account(run.clone(), &h).config_dir,
            run.config_dir,
            "{name}"
        );
    }
}

// conn.go:365-367: moved once the login in use runs elsewhere; never for a
// session on a profile of its own.
#[test]
fn moved_after_the_login_in_use_changes() {
    let t = tempfile::tempdir().unwrap();
    let a = Account::at("a", t.path().join("a"));
    let b = Account::at("b", t.path().join("b"));
    assert!(!moved_off(true, &a, &a));
    assert!(moved_off(true, &b, &a));
    assert!(!moved_off(false, &b, &a));
}

/// A server of the caller's, named name, run by command.
fn server(name: &str, command: &str) -> McpServer {
    McpServer {
        name: name.into(),
        command: command.into(),
        ..McpServer::default()
    }
}

/// Waits up to WAIT for ok.
fn until(what: &str, ok: impl Fn() -> bool) {
    let end = std::time::Instant::now() + WAIT;
    while !ok() {
        assert!(std::time::Instant::now() < end, "timed out: {what}");
        std::thread::park_timeout(Duration::from_millis(20));
    }
}

// conn_test.go:153 (TestCallerMCPConfig): a caller's MCP servers reach
// Claude Code as one config beside rush's own, every tool of theirs
// trusted. With a scratch folder the config is a file only the user
// reads, so a server's environment stays off the command line. Each goes
// with its args, [] when it has none.
#[test]
fn caller_mcp_config() {
    assert!(mcp_flags(&[], "").unwrap().is_empty(), "none");
    let mut servers = vec![McpServer {
        args: vec!["serve".into()],
        ..server("threads", "/run/threads")
    }];
    let cases: [(&[McpServer], &str); 2] = [
        (
            &servers,
            r#"{"mcpServers":{"threads":{"type":"stdio","command":"/run/threads","args":["serve"]}}}"#,
        ),
        (
            &[server("notes", "/run/notes")],
            r#"{"mcpServers":{"notes":{"type":"stdio","command":"/run/notes","args":[]}}}"#,
        ),
    ];
    for (s, want) in cases {
        assert_eq!(
            mcp_flags(s, "").unwrap(),
            vec!["--mcp-config".to_string(), want.into()]
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let tmp = dir.path().join("tmp").display().to_string();
    servers[0].env = [("TOOL_TOKEN".to_string(), "tok".to_string())].into();
    let f = mcp_flags(&servers, &tmp).unwrap();
    assert!(
        f.len() == 2 && f[0] == "--mcp-config" && !f[1].contains("tok"),
        "{f:?}"
    );
    assert_eq!(f[1], format!("{tmp}/{MCP_CONFIG_FILE}"));
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(&f[1]).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600, "the config file's mode");
    want_in(&f[1], &[r#""env":{"TOOL_TOKEN":"tok"}"#]);
    assert!(
        trusted(&[], &[server("threads", "")]).contains(&"mcp__threads".to_string()),
        "the caller's server isn't trusted"
    );
}

/// What a Claude Code given a caller's server does: asks to run one of
/// its tools, then logs every line.
const ASKS_CALLERS_TOOL: &str = r#"read -r init; printf '%s\n' "$init" >> "$LOG"
echo '{"type":"control_response","response":{"subtype":"success","request_id":"rush-1","response":{"commands":[]}}}'
echo '{"type":"control_request","request_id":"p-3","request":{"subtype":"can_use_tool","tool_name":"mcp__threads__reply","input":{},"tool_use_id":"tu-3"}}'
while read -r line; do printf '%s\n' "$line" >> "$LOG"; done
"#;

// The fork's conn.go:218 and :349: a session started with a caller's
// server gives Claude Code its config file and trusts every tool of its,
// so a call to one never asks; the file goes when Claude Code does.
#[test]
fn caller_mcp_servers_at_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let (bin, log) = fake_claude(dir.path(), ASKS_CALLERS_TOOL);
    let log = log.display().to_string();
    let tmp = dir.path().join("tmp");
    let (tx, rx) = channel();
    let conn = Claude::new()
        .start(
            StartOptions {
                profile: crate::adapter::profile(&Account::at("x", dir.path().join("cfg"))),
                binary: bin.display().to_string(),
                temp_dir: tmp.display().to_string(),
                mcp: vec![server("threads", "/run/threads")],
                ..StartOptions::default()
            },
            Arc::new(Tagged { key: 3u8, tx }),
        )
        .unwrap();
    let file = tmp.join(MCP_CONFIG_FILE);
    assert!(file.exists(), "no config file while Claude Code runs");
    until("Claude Code started", || {
        std::fs::read_to_string(&log).is_ok_and(|b| !b.is_empty())
    });
    want_in(
        &format!("{log}.args"),
        &[
            "--allowedTools mcp__threads ",
            &format!("--mcp-config {}", file.display()),
        ],
    );
    until("the caller's tool allowed", || {
        std::fs::read_to_string(&log).is_ok_and(|b| {
            b.lines()
                .any(|l| l.contains(r#""request_id":"p-3""#) && l.contains(r#""behavior":"allow""#))
        })
    });
    conn.close().unwrap();
    loop {
        match rx.recv_timeout(WAIT).expect("the session's end") {
            Said::Ended(..) => break,
            Said::Event(_, Event::Approval(a)) => panic!("the caller's tool asked: {}", a.id),
            Said::Event(..) => {}
        }
    }
    until("the config file gone", || !file.exists());
}

/// Answers mcp_set_servers as Claude Code does: a request that leaves out
/// rush's own server t (an sdk entry) removes it, and a server that won't
/// start is an error; then it asks to run the new server's tool.
const SETS_SERVERS: &str = r#"read -r init; printf '%s\n' "$init" >> "$LOG"
echo '{"type":"control_response","response":{"subtype":"success","request_id":"rush-1","response":{"commands":[]}}}'
while read -r line; do
  printf '%s\n' "$line" >> "$LOG"
  id=$(printf '%s' "$line" | sed -n 's/.*"request_id":"\(rush-[0-9]*\)".*/\1/p')
  [ -n "$id" ] || continue
  case "$line" in
  *'"subtype":"mcp_set_servers"'*)
    removed='[]'; errs='{}'
    case "$line" in *'"t":{"name":"t","type":"sdk"}'*) ;; *) removed='["t"]' ;; esac
    case "$line" in *'"broken":'*) errs='{"broken":"failed to start"}' ;; esac
    echo '{"type":"control_response","response":{"subtype":"success","request_id":"'$id'","response":{"added":["threads"],"removed":'$removed',"errors":'$errs'}}}'
    echo '{"type":"control_request","request_id":"p-2","request":{"subtype":"can_use_tool","tool_name":"mcp__threads__reply","input":{},"tool_use_id":"tu-2"}}' ;;
  *) echo '{"type":"control_response","response":{"subtype":"success","request_id":"'$id'","response":{}}}' ;;
  esac
done
"#;

// conn_test.go:188 (TestSetMCPGivesClaudeCodeTheServersLive): a caller's
// MCP servers reach a running Claude Code as one mcp_set_servers request
// with the whole set, each with its environment and its args ([] when it
// has none), beside an sdk entry for each of rush's own servers, which the
// request would otherwise remove. Every tool of theirs is trusted from
// then on, though --allowedTools named none of them. A server Claude Code
// can't start is an error.
#[test]
fn set_mcp_gives_claude_code_the_servers_live() {
    let dir = tempfile::tempdir().unwrap();
    let (bin, log) = fake_claude(dir.path(), SETS_SERVERS);
    let log = log.display().to_string();
    let (tx, rx) = channel();
    let conn = Claude::new()
        .start(
            StartOptions {
                profile: crate::adapter::profile(&Account::at("x", dir.path().join("cfg"))),
                binary: bin.display().to_string(),
                temp_dir: dir.path().join("tmp").display().to_string(),
                tools: vec![ToolServer {
                    name: "t".into(),
                    trusted: vec!["draw".into()],
                    handle: Some(Arc::new(|_: &RawValue| {
                        RawJson::new(r#"{"jsonrpc":"2.0","id":1,"result":{"tools":[]}}"#).unwrap()
                    })),
                    args: Vec::new(),
                }],
                mcp: vec![server("notes", "/run/notes")],
                ..StartOptions::default()
            },
            Arc::new(Tagged { key: 4u8, tx }),
        )
        .unwrap();
    let setter = conn.mcp_setter().expect("Claude Code takes servers live");
    let servers = vec![
        server("notes", "/run/notes"),
        McpServer {
            env: [("TOOL_TOKEN".to_string(), "tok".to_string())].into(),
            ..server("threads", "/run/threads-mcp")
        },
    ];
    setter.set_mcp(&servers).unwrap();
    until("the new server's tool allowed", || {
        std::fs::read_to_string(&log).is_ok_and(|b| {
            b.lines()
                .any(|l| l.contains(r#""request_id":"p-2""#) && l.contains(r#""behavior":"allow""#))
        })
    });
    let mut more = servers.clone();
    more.push(server("broken", "/run/broken"));
    let e = setter
        .set_mcp(&more)
        .expect_err("a server Claude Code can't start");
    assert!(
        e.to_string()
            .starts_with(r#"Claude Code did not take the MCP servers: {"#)
            && e.to_string().contains(r#""broken":"failed to start""#),
        "{e}"
    );
    conn.close().unwrap();
    loop {
        match rx.recv_timeout(WAIT).expect("the session's end") {
            Said::Ended(..) => break,
            Said::Event(_, Event::Approval(a)) => panic!("the new server's tool asked: {}", a.id),
            Said::Event(..) => {}
        }
    }
    want_in(
        &log,
        &[
            r#""subtype":"mcp_set_servers""#,
            r#""servers":{"notes":{"args":[],"command":"/run/notes","type":"stdio"},"t":{"name":"t","type":"sdk"},"threads":{"args":[],"command":"/run/threads-mcp","env":{"TOOL_TOKEN":"tok"},"type":"stdio"}}"#,
        ],
    );
}

/// What rush answers another model's call with, in a test: the task back.
struct Answers(Mutex<Vec<rush_core::adapter::DelegateCall>>);

impl rush_core::adapter::Delegate for Answers {
    fn run(&self, call: rush_core::adapter::DelegateCall) -> Result<String, String> {
        let out = format!("{} finished:\n\nreviewed: {}", call.agent, call.prompt);
        lock(&self.0).push(call);
        Ok(out)
    }
}

/// Another provider's model as one of Claude Code's subagent types
/// (Rust-only, others.rs): a stand-in in --agents, rush's two hooks
/// registered at initialize, and an Agent call for it answered by that
/// model: the stand-in gets a one-line task, and the call's output is the
/// model's answer, the rest of it as Claude Code wrote it.
#[test]
fn another_model_answers_an_agent_call() {
    let dir = tempfile::tempdir().unwrap();
    let (bin, log) = fake_claude(
        dir.path(),
        r#"read -r init; printf '%s\n' "$init" >> "$LOG"
echo '{"type":"control_request","request_id":"h-1","request":{"subtype":"hook_callback","callback_id":"rush-others-pre","tool_use_id":"tu-1","input":{"hook_event_name":"PreToolUse","tool_name":"Agent","tool_use_id":"tu-1","tool_input":{"subagent_type":"kimi","prompt":"review main.rs","description":"review"}}}}'
read -r pre; printf '%s\n' "$pre" >> "$LOG"
echo '{"type":"control_request","request_id":"h-2","request":{"subtype":"hook_callback","callback_id":"rush-others-post","tool_use_id":"tu-1","input":{"hook_event_name":"PostToolUse","tool_name":"Agent","tool_use_id":"tu-1","tool_input":{"subagent_type":"kimi"},"tool_response":{"status":"completed","agentId":"a-1","content":[{"type":"text","text":"ok"}]}}}}'
read -r post; printf '%s\n' "$post" >> "$LOG"
echo '{"type":"system","subtype":"init","cwd":"/work","session_id":"s-1","tools":[],"model":"m"}'
while read -r more; do printf '%s\n' "$more" >> "$LOG"; done
"#,
    );
    let answers = Arc::new(Answers(Mutex::new(Vec::new())));
    let o = StartOptions {
        dir: dir.path().display().to_string(),
        profile: crate::adapter::profile(&Account::at("x", dir.path().join("cfg"))),
        binary: bin.display().to_string(),
        others: vec![rush_core::adapter::OtherAgent {
            name: "kimi".into(),
            description: "Moonshot's; workhorse tier.".into(),
        }],
        delegate: Some(answers.clone() as rush_core::adapter::DelegateRef),
        ..StartOptions::default()
    };
    let (tx, rx) = channel();
    let conn = Claude::new()
        .start(o, Arc::new(Tagged { key: 1u8, tx }))
        .unwrap();
    // The fake says it's started once it has read both answers.
    let _ = next(&rx);
    let lines: Vec<Value> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let init = &lines[0]["request"];
    assert_eq!(
        init["hooks"]["PreToolUse"][0]["hookCallbackIds"][0],
        "rush-others-pre"
    );
    assert_eq!(init["hooks"]["PreToolUse"][0]["matcher"], "Agent|Task");
    assert_eq!(
        init["hooks"]["PostToolUse"][0]["hookCallbackIds"][0],
        "rush-others-post"
    );
    let pre = &lines[1]["response"];
    assert_eq!(
        (pre["subtype"].as_str(), pre["request_id"].as_str()),
        (Some("success"), Some("h-1"))
    );
    let u = &pre["response"]["hookSpecificOutput"]["updatedInput"];
    assert_eq!(u["prompt"], crate::others::STAND_IN_TASK);
    assert_eq!(u["subagent_type"], "kimi");
    let post = &lines[2]["response"];
    assert_eq!(post["request_id"], "h-2");
    let out = &post["response"]["hookSpecificOutput"]["updatedToolOutput"];
    assert_eq!(
        out["content"][0]["text"],
        "kimi finished:\n\nreviewed: review main.rs"
    );
    assert_eq!(out["agentId"], "a-1");
    let calls = lock(&answers.0).clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        (calls[0].prompt.as_str(), calls[0].step.as_str()),
        ("review main.rs", "tu-1")
    );
    // The stand-in is a subagent type of its own, on the cheapest model.
    let args = std::fs::read_to_string(format!("{}.args", log.display())).unwrap();
    assert!(
        args.contains(r#""kimi":{"description":"Moonshot's; workhorse tier.""#),
        "{args}"
    );
    assert!(args.contains(r#""model":"haiku""#), "{args}");
    let _ = conn.close();
}

/// The shape of the Bash command that stopped a bypass chat on Claude
/// Code's "can't be sure it read this command the way the shell will"
/// check (a heredoc, then $(...) after cd ... &&), its names made up.
/// Claude Code 2.1.348 asks about this one in bypass mode too.
const MISREAD: &str = r##"cat > $TMPDIR/scripts/check-board.js <<'EOF'
const { chromium } = require(process.env.TMPDIR + '/pw/node_modules/playwright-core');
(async () => {
  const b = await chromium.connectOverCDP(process.argv[2]);
  const ctx = b.contexts()[0]; const p = ctx.pages().find(x => x.url().includes('board')) || ctx.pages()[0];
  await p.goto('https://board.example.com/?v=' + Date.now()); await p.waitForTimeout(3500);
  const f = p.frames().find(f => f.url().includes('board')) || p.mainFrame();
  const cards = await f.$$('.card'); console.log('cards', cards.length);
  await cards[0].click(); await p.waitForTimeout(800);
  const open = await f.$eval('#view', d => d.open);
  const txt = await f.$eval('#view', d => d.innerText);
  const link = await f.$eval('#v-link', a => a.hidden ? null : a.href);
  console.log('dialog open:', open); console.log('TEXT:', JSON.stringify(txt)); console.log('LINK:', link);
  await p.screenshot({ path: process.env.TMPDIR + '/shots/board-shot.png' });
  await b.close();
})().catch(e => { console.error(e.message); process.exit(1); });
EOF
cd $TMPDIR && URL=$(browser-tool cdp tab_1 2>/dev/null | grep wss) && node $TMPDIR/scripts/check-board.js "$URL""##;

/// Bypass mode asks nobody: Claude Code still asks about some calls there
/// (a command it can't be sure it read as the shell will), and the conn
/// refuses each itself, with what to do instead, so no approval and no
/// line of it reaches the host. A plan it leaves plan mode with goes ahead,
/// back to bypass. A question is still the person's, and once the session
/// is set to another mode, its asks are the person's again.
#[test]
fn bypass_asks_nobody() {
    let dir = tempfile::tempdir().unwrap();
    let ask = |id: &str, tool: &str, input: Value| {
        // In Claude Code's own order: its type first.
        let request = json!({
            "subtype": "can_use_tool", "tool_name": tool, "input": input,
            "tool_use_id": format!("tu-{id}"),
            "decision_reason": "Claude Code can't be sure it read this command the way the shell will, so it can't rule out a dangerous removal.",
        });
        format!(r#"{{"type":"control_request","request_id":"{id}","request":{request}}}"#)
    };
    let first = [
        ask("b-1", "Bash", json!({"command": MISREAD})),
        ask(
            "b-2",
            "Write",
            json!({"file_path": "/x/.git/config", "content": ""}),
        ),
        ask("p-1", "ExitPlanMode", json!({"plan": "Do it."})),
        ask(
            "q-1",
            "AskUserQuestion",
            json!({"questions": [{"question": "Go?", "options": [{"label": "yes"}]}]}),
        ),
    ];
    let then = [ask("d-1", "Bash", json!({"command": MISREAD}))];
    let a = dir.path().join("first.jsonl");
    let b = dir.path().join("then.jsonl");
    std::fs::write(&a, first.join("\n") + "\n").unwrap();
    std::fs::write(&b, then.join("\n") + "\n").unwrap();
    let (bin, log) = fake_claude(
        dir.path(),
        &format!(
            r#"read -r init
cat '{}'
for n in 1 2 3 4; do read -r l; printf '%s\n' "$l" >> "$LOG"; done
read -r l; id=$(printf '%s' "$l" | sed -n 's/.*"request_id":"\(rush-[0-9]*\)".*/\1/p')
echo '{{"type":"control_response","response":{{"subtype":"success","request_id":"'$id'","response":{{}}}}}}'
cat '{}'
read -r l; printf '%s\n' "$l" >> "$LOG"
"#,
            a.display(),
            b.display()
        ),
    );
    let tapped = Arc::new(Mutex::new(Vec::<String>::new()));
    let t = tapped.clone();
    let (tx, rx) = channel();
    let conn = Claude::new()
        .start(
            StartOptions {
                profile: crate::adapter::profile(&Account::at("x", dir.path().join("cfg"))),
                binary: bin.display().to_string(),
                mode: "bypassPermissions".into(),
                tap: Some(Arc::new(move |l: &[u8]| {
                    lock(&t).push(String::from_utf8_lossy(l).into_owned())
                })),
                ..StartOptions::default()
            },
            Arc::new(Tagged { key: 3u8, tx }),
        )
        .unwrap();
    let q = loop {
        match next(&rx) {
            Event::Question(q) => break q,
            Event::Approval(a) => panic!("bypass mode asked the person: {}", a.id),
            _ => {}
        }
    };
    assert_eq!(q.id, "q-1", "the question is still the person's");
    let answers = [("Go?".to_string(), vec!["yes".to_string()])].into();
    conn.answerer()
        .unwrap()
        .answer_question("q-1", &answers)
        .unwrap();
    conn.set_mode("default").unwrap();
    let d = loop {
        match next(&rx) {
            Event::Approval(a) => break a,
            Event::Question(q) => panic!("another question: {}", q.id),
            _ => {}
        }
    };
    assert_eq!(d.id, "d-1", "set out of bypass, the person is asked again");
    conn.responder().unwrap().deny("d-1", "no", false).unwrap();
    assert!(matches!(rx.recv_timeout(WAIT), Ok(Said::Ended(3, _))));
    let said: Vec<Value> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let to = |id: &str| -> &Value {
        let r = said
            .iter()
            .find(|v| v["response"]["request_id"] == id)
            .unwrap_or_else(|| panic!("nothing answered {id}: {said:?}"));
        &r["response"]["response"]
    };
    for id in ["b-1", "b-2"] {
        let r = to(id);
        assert_eq!(r["behavior"], "deny", "{id}: {r}");
        assert_eq!(r["interrupt"], false, "{id} lets the agent try again: {r}");
        assert_eq!(r["message"], BYPASS_REFUSAL, "{id}: {r}");
    }
    assert_eq!(to("p-1")["behavior"], "allow", "the plan goes ahead");
    assert_eq!(to("q-1")["behavior"], "allow");
    assert_eq!(to("d-1")["message"], "no");
    let tapped = lock(&tapped);
    for id in ["b-1", "b-2", "p-1"] {
        let id = format!(r#""request_id":"{id}""#);
        assert!(
            !tapped
                .iter()
                .any(|l| l.contains(&id) && l.contains("control_request")),
            "bypass's ask reached the tap: {id}"
        );
    }
    for id in ["q-1", "d-1"] {
        let id = format!(r#""request_id":"{id}""#);
        assert!(
            tapped.iter().any(|l| l.contains(&id)),
            "{id} must reach the tap"
        );
    }
}

/// Claude Code takes a switch to bypass only in a session it started in
/// bypass (bypass_not_launched): elsewhere, the switch leaves the person
/// asked, so no ask is refused for them.
#[test]
fn bypass_set_later_asks_the_person_unless_started_in_it() {
    let dir = tempfile::tempdir().unwrap();
    let ask = dir.path().join("ask.jsonl");
    std::fs::write(
        &ask,
        r#"{"type":"control_request","request_id":"w-1","request":{"subtype":"can_use_tool","tool_name":"Write","input":{"file_path":"/x/a","content":""},"tool_use_id":"tu-w"}}
"#,
    )
    .unwrap();
    let (bin, log) = fake_claude(
        dir.path(),
        &format!(
            r#"read -r init
read -r mode; printf '%s\n' "$mode" >> "$LOG"
cat '{}'
read -r l; printf '%s\n' "$l" >> "$LOG"
"#,
            ask.display()
        ),
    );
    let (tx, rx) = channel();
    let conn = Claude::new()
        .start(
            StartOptions {
                profile: crate::adapter::profile(&Account::at("x", dir.path().join("cfg"))),
                binary: bin.display().to_string(),
                mode: "default".into(),
                ..StartOptions::default()
            },
            Arc::new(Tagged { key: 5u8, tx }),
        )
        .unwrap();
    conn.set_mode("bypassPermissions").unwrap();
    let a = loop {
        if let Event::Approval(a) = next(&rx) {
            break a;
        }
    };
    assert_eq!(a.id, "w-1", "the person is still asked");
    conn.responder().unwrap().deny("w-1", "no", false).unwrap();
    assert!(matches!(rx.recv_timeout(WAIT), Ok(Said::Ended(5, _))));
    want_in(
        &log.display().to_string(),
        &[r#""mode":"bypassPermissions""#, r#""message":"no""#],
    );
}

/// An upgrade carries whether Claude Code started in bypass and runs in it,
/// not the host's mode, which may name a switch it refused; what an older
/// build passed says neither, so the host's mode stands in.
#[test]
fn upgrade_carries_bypass() {
    let old: Passed = serde_json::from_str(r#"{"sid":"s"}"#).unwrap();
    assert_eq!((old.launched_bypass, old.bypass), (None, None));
    let p = Passed {
        launched_bypass: Some(false),
        bypass: Some(false),
        ..Passed::default()
    };
    let back: Passed = serde_json::from_str(&serde_json::to_string(&p).unwrap()).unwrap();
    assert_eq!(
        (back.launched_bypass, back.bypass),
        (Some(false), Some(false))
    );
}
