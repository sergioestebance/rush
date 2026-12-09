//! Switching logins with no screen: `rush serve --logins-from-gateway`
//! reads every login's usage every 5 minutes, as the accounts screen's
//! reader does (rush-ui-bars fetch.rs), and moves new sessions to another
//! login of the provider by the screen's rule (rush_fleet::auto_next: at
//! 95% or a limit, at most once in 10 minutes, the default profile's
//! atLimit and switchOnLimit honoured), whether or not any rush leads. Its readings never renew a sign-in (rush_state::renewal): the
//! gateway does. Rust-only.

use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use rush_claude::gateway as claude;
use rush_codex::gateway as codex;
use rush_core::adapter::{Kind, Profile};
use rush_core::time::{Ms, now};
use rush_core::usage::{self, Quota, Reading};
use rush_fleet::{AccountView, LoginView, auto_next, login_views as logins};
use rush_state::profiles::LIMIT_WAIT;
use rush_state::{Config, Login, Store};
use serde_json::json;

use crate::ctx::Ctx;
use crate::logins::{CLAUDE, CODEX};

/// What the loop keeps between rounds: when each provider last switched,
/// and each login's last reading a while old, to tell how fast it fills.
#[derive(Default)]
pub struct Switcher {
    pub claude_at: Ms,
    pub codex_at: Ms,
    burns: HashMap<String, Quota>,
    codex_burns: HashMap<String, Quota>,
}

/// Reads and switches every every until ctx ends: at once, then on.
pub fn run(ctx: &Ctx, every: Duration) {
    let mut s = Switcher::default();
    loop {
        s.round(&Store::load().config, now(), false); // each switch logs itself
        if !ctx.sleep(every) {
            return;
        }
    }
}

/// Whether the default profile waits at a limit rather than moving on.
fn waits(cfg: &Config) -> bool {
    cfg.default_profile().limit() == LIMIT_WAIT
}

impl Switcher {
    /// One round: every login's usage read (offline: only what's kept),
    /// then each provider's new sessions moved when the rule says. The
    /// logins switched to, as (provider, id).
    pub fn round(&mut self, cfg: &Config, at: Ms, offline: bool) -> Vec<(String, String)> {
        let mut out = Vec::new();
        if let Some(id) = self.claude(cfg, at, offline) {
            out.push((CLAUDE.to_string(), id));
        }
        if let Some(id) = self.codex(cfg, at, offline) {
            out.push((CODEX.to_string(), id));
        }
        out
    }

    fn claude(&mut self, cfg: &Config, at: Ms, offline: bool) -> Option<String> {
        if cfg.logins.is_empty() {
            return None;
        }
        let path = rush_state::dir().join("usage.json");
        let reader = rush_claude::Claude::at(rush_claude::Account::home());
        let fetched: HashMap<String, Reading> = cfg
            .logins
            .iter()
            .map(|lg| {
                let r = reader.refresh_login(&path.to_string_lossy(), cfg, lg, offline);
                (lg.usage_key(), r)
            })
            .collect();
        let using = claude::in_use(cfg);
        let views = logins(
            cfg,
            &AccountView::default(),
            &using,
            &fetched,
            &mut self.burns,
            at,
        );
        let to = auto_next(&views, self.claude_at, waits(cfg), at)?;
        let r = claude::use_login(cfg, &to.login);
        log_switch(CLAUDE, &using, &to.login.id, r.as_ref().err());
        r.ok()?;
        self.claude_at = at;
        Some(to.login.id)
    }

    fn codex(&mut self, cfg: &Config, at: Ms, offline: bool) -> Option<String> {
        let kept = cfg.sign_ins_of(CODEX);
        let live = codex::live_id()?;
        if kept.len() < 2 || !kept.iter().any(|s| s.id == live) {
            return None;
        }
        let quotas = rush_state::dir().join("quotas.json");
        if !offline && codex::program().is_some() {
            read_codex(&quotas);
        }
        let all = usage::load(&quotas);
        let views: Vec<LoginView> = kept
            .iter()
            .map(|s| {
                let key = format!("codex:{}", s.id);
                let q = all.get(&key).cloned().unwrap_or_default().since(at);
                let prev = self.codex_burns.get(&s.id).cloned().unwrap_or_default();
                let q = usage::follow(&prev, &q);
                if q.fetched_at - prev.fetched_at >= usage::EVERY.as_millis() as Ms {
                    self.codex_burns.insert(s.id.clone(), q.clone());
                }
                LoginView {
                    login: Login {
                        id: s.id.clone(),
                        name: s.name.clone(),
                        email: s.email.clone(),
                        ..Login::default()
                    },
                    quota: q,
                    current: s.id == live,
                    ..LoginView::default()
                }
            })
            .collect();
        let to = auto_next(&views, self.codex_at, waits(cfg), at)?;
        let s = kept.iter().find(|s| s.id == to.login.id)?;
        let r = codex::use_login(s);
        log_switch(CODEX, &live, &s.id, r.as_ref().err());
        r.ok()?;
        let mut st = Store::load();
        st.config.using.insert(CODEX.into(), s.id.clone());
        let _ = st.save_config();
        self.codex_at = at;
        Some(s.id.clone())
    }
}

/// The account Codex's home is signed in as, read again when due, kept
/// as its own account's reading too (rush-ui-bars fetch.rs read_all).
fn read_codex(quotas: &Path) {
    let p = Profile {
        kind: Kind::from(CODEX),
        name: String::new(),
        dir: codex::home().to_string_lossy().into_owned(),
    };
    let key = format!("{}:{}", p.kind, p.dir);
    let q = usage::refresh(
        quotas,
        &key,
        false,
        &usage::Online,
        || match rush_codex::quota(&p, "") {
            (q, None) => Ok(q),
            (_, Some(e)) => Err(e.to_string()),
        },
    );
    if !q.account.is_empty() && q.problem.is_empty() && q.fetched_at != 0 {
        let older = usage::load(quotas)
            .get(&q.account)
            .is_none_or(|old| old.fetched_at < q.fetched_at);
        if older {
            let _ = usage::record(quotas, &q.account.clone(), &q);
        }
    }
}

fn log_switch(provider: &str, from: &str, to: &str, err: Option<&impl std::fmt::Display>) {
    let mut f =
        json!({"provider": provider, "from": from, "to": to, "why": "nearly out, read by serve"});
    if let Some(e) = err {
        f["err"] = json!(e.to_string());
    }
    if let serde_json::Value::Object(m) = f {
        rush_events::log("login-switch", m);
    }
}
