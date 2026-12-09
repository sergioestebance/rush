//! serve's login API (docs/remote.md, "Logins"): this machine's Claude
//! Code logins and Codex accounts for a gateway that hands logins out
//! across machines. It lists them, hands out and takes in a login's
//! sign-in (kept only when newer), drops one, switches new sessions to
//! one, renews one when asked, and signs in new ones. Only a bearer of
//! serve's token calls it: never a browser's cookie. Rust-only.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rush_claude::gateway as claude;
use rush_claude::oauth::OauthError;
use rush_codex::gateway as codex;
use rush_state::{Config, Login, SignIn, Store};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config::{hex, rand_bytes};
use crate::http::{Request, Response};
use crate::server::{Server, fail, read_json, write_json};

pub const CLAUDE: &str = "claude";
pub const CODEX: &str = "codex";

/// How long a sign-in under way waits to be finished.
pub const FLOW_FOR: Duration = Duration::from_secs(15 * 60);

/// One login as the API lists it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Summary {
    pub provider: String,
    pub id: String,
    /// Its email, else its name.
    pub address: String,
    /// "Max", "Pro", "Plus"; "" when unknown.
    pub plan: String,
    /// The login new sessions of its provider run on here.
    pub in_use: bool,
    pub signed_out: bool,
    pub usage: Option<Use>,
    /// Its sign-in's version (unix ms): Claude's token expiry, Codex's
    /// last refresh; 0 when unknown.
    pub version: i64,
}

/// The fuller of a login's 5-hour and weekly windows, as last read.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Use {
    pub used_percent: i64,
    pub resets_at: i64,
}

fn use_of(u: Option<(i64, i64)>) -> Option<Use> {
    u.map(|(used_percent, resets_at)| Use {
        used_percent,
        resets_at,
    })
}

/// The sign-ins under way, by flow id.
#[derive(Default)]
pub struct Flows(Mutex<HashMap<String, Flow>>);

enum Flow {
    Claude(claude::Pkce, Instant),
    Codex(Arc<Mutex<Device>>, Instant),
}

impl Flow {
    fn at(&self) -> Instant {
        match self {
            Flow::Claude(_, t) | Flow::Codex(_, t) => *t,
        }
    }
}

/// How a `codex login --device-auth` under way is doing.
#[derive(Clone, Debug, Default)]
struct Device {
    state: &'static str,
    login: Option<Summary>,
    error: Option<String>,
}

impl Flows {
    /// The flows, those older than most dropped.
    fn live(&self, most: Duration) -> std::sync::MutexGuard<'_, HashMap<String, Flow>> {
        let mut m = self.0.lock().unwrap_or_else(|e| e.into_inner());
        m.retain(|_, f| f.at().elapsed() < most);
        m
    }
}

/// Changes to config.json are made one at a time.
static CONFIG: Mutex<()> = Mutex::new(());

fn config() -> Config {
    Store::load().config
}

/// Changes config.json with f, as loaded now.
fn edit(f: impl FnOnce(&mut Config)) -> Result<(), String> {
    let _g = CONFIG.lock().unwrap_or_else(|e| e.into_inner());
    let mut s = Store::load();
    f(&mut s.config);
    s.save_config().map_err(|e| e.to_string())
}

/// Keeps l in cfg: a login already there keeps its name and whether it's
/// borrowed, as signing in to it again from the accounts screen does.
fn note_login(c: &mut Config, mut l: Login) {
    match c.logins.iter_mut().find(|x| x.id == l.id) {
        Some(old) => {
            l.name = old.name.clone();
            l.borrowed = old.borrowed;
            *old = l;
        }
        None => {
            c.note_login(l, "");
        }
    }
}

fn first(a: &str, b: &str) -> String {
    if a.is_empty() { b } else { a }.to_string()
}

fn summary_claude(cfg: &Config, l: &Login, using: &str) -> Summary {
    let cred = claude::credentials(cfg, &l.id);
    Summary {
        provider: CLAUDE.into(),
        id: l.id.clone(),
        address: first(&l.email, &l.name),
        plan: claude::plan(l, cred.as_deref()),
        in_use: !l.id.is_empty() && l.id == using,
        signed_out: claude::signed_out(cfg, &l.id),
        usage: use_of(claude::usage(&l.id)),
        version: cred.as_deref().map_or(0, claude::version_of),
    }
}

fn summary_codex(s: &SignIn, live: Option<&str>) -> Summary {
    let auth = codex::credentials(&s.id);
    let plan = {
        let mut c = s.plan.chars();
        match c.next() {
            Some(f) => f.to_uppercase().chain(c).collect(),
            None => String::new(),
        }
    };
    Summary {
        provider: CODEX.into(),
        id: s.id.clone(),
        address: first(&s.email, &s.name),
        plan,
        in_use: live == Some(s.id.as_str()),
        signed_out: codex::signed_out(&s.id),
        usage: use_of(codex::usage(&s.id)),
        version: auth.as_deref().map_or(0, codex::version_of),
    }
}

/// Every login rush keeps here, Claude Code's then Codex's.
pub fn summaries(cfg: &Config) -> Vec<Summary> {
    let using = claude::in_use(cfg);
    let live = codex::live_id();
    let mut out: Vec<Summary> = cfg
        .logins
        .iter()
        .map(|l| summary_claude(cfg, l, &using))
        .collect();
    out.extend(
        cfg.sign_ins_of(CODEX)
            .iter()
            .map(|s| summary_codex(s, live.as_deref())),
    );
    out
}

/// Whether id can name a login in a path, a vault key and a folder: a
/// uuid, an account id, apikey-<hex>.
fn safe_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 200
        && !id.starts_with('.')
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'@' | b'+'))
}

/// None when provider and id are ones the API takes, else the answer.
fn bad(provider: &str, id: &str) -> Option<Response> {
    if provider != CLAUDE && provider != CODEX {
        return Some(fail(400, "unknown provider"));
    }
    if !safe_id(id) {
        return Some(fail(400, "bad login id"));
    }
    None
}

/// A login's sign-in as it's handed out and taken in.
#[derive(Deserialize)]
struct Held {
    version: i64,
    credentials: Value,
    entry: Value,
}

fn json_of(b: &[u8]) -> Value {
    serde_json::from_slice(b).unwrap_or(Value::Null)
}

fn no_content() -> Response {
    Response::new(204, Vec::new())
}

impl Server {
    /// The API's routes, under /api/logins; None when the path isn't one.
    /// A browser's cookie never gets in: only the gateway's bearer token.
    pub(crate) fn logins_api(&self, r: &Request, segs: &[&str], cookie: bool) -> Option<Response> {
        let rest = match segs {
            ["api", "logins", rest @ ..] => rest,
            _ => return None,
        };
        if cookie {
            return Some(fail(403, "only serve's token manages logins"));
        }
        let m = r.method.as_str();
        let get = m == "GET" || m == "HEAD";
        let only = |ok: bool, allow: &str, f: &dyn Fn() -> Response| {
            if ok {
                f()
            } else {
                let mut x = fail(405, "method not allowed");
                x.set("Allow", allow);
                x
            }
        };
        Some(match rest {
            [] => only(get, "GET, HEAD", &|| self.list_logins()),
            ["claude", "start"] => only(m == "POST", "POST", &|| self.claude_start()),
            ["claude", "finish"] => only(m == "POST", "POST", &|| self.claude_finish(r)),
            ["codex", "start"] => only(m == "POST", "POST", &|| self.codex_start()),
            ["flows", flow] => only(get, "GET, HEAD", &|| self.flow(flow)),
            [p, id, "credentials"] => match m {
                "GET" | "HEAD" => bad(p, id).unwrap_or_else(|| self.credentials(p, id)),
                "PUT" => bad(p, id).unwrap_or_else(|| self.put_credentials(r, p, id)),
                _ => only(false, "GET, HEAD, PUT", &|| fail(405, "")),
            },
            [p, id, "use"] => only(m == "POST", "POST", &|| {
                bad(p, id).unwrap_or_else(|| self.use_login(p, id))
            }),
            [p, id, "renew"] => only(m == "POST", "POST", &|| {
                bad(p, id).unwrap_or_else(|| self.renew_login(p, id))
            }),
            [p, id] => only(m == "DELETE", "DELETE", &|| {
                bad(p, id).unwrap_or_else(|| self.delete_login(p, id))
            }),
            _ => fail(404, "no such route"),
        })
    }

    fn list_logins(&self) -> Response {
        let cfg = config();
        write_json(&json!({
            "logins": summaries(&cfg),
            "canAdd": {"claude": true, "codex": codex::program().is_some()},
        }))
    }

    fn credentials(&self, p: &str, id: &str) -> Response {
        let cfg = config();
        let (cred, entry, version) = if p == CLAUDE {
            let Some(l) = cfg.login(id) else {
                return fail(404, "no such login");
            };
            let Some(c) = claude::credentials(&cfg, id) else {
                return fail(404, "rush has no sign-in for it");
            };
            let v = claude::version_of(&c);
            (c, serde_json::to_value(&l), v)
        } else {
            let Some(s) = cfg.sign_ins_of(CODEX).into_iter().find(|s| s.id == id) else {
                return fail(404, "no such login");
            };
            let Some(c) = codex::credentials(id) else {
                return fail(404, "rush has no sign-in for it");
            };
            let v = codex::version_of(&c);
            (c, serde_json::to_value(&s), v)
        };
        write_json(&json!({
            "version": version,
            "credentials": json_of(&cred),
            "entry": entry.unwrap_or(Value::Null),
        }))
    }

    fn put_credentials(&self, r: &Request, p: &str, id: &str) -> Response {
        let h: Held = match read_json(r, 1 << 20) {
            Ok(h) => h,
            Err(e) => return fail(400, &e),
        };
        if !h.credentials.is_object() {
            return fail(400, "credentials isn't a JSON object");
        }
        let Ok(cred) = serde_json::to_vec(&h.credentials) else {
            return fail(400, "credentials isn't JSON");
        };
        let cfg = config();
        if p == CLAUDE {
            let refresh = h.credentials["claudeAiOauth"]["refreshToken"]
                .as_str()
                .unwrap_or_default();
            if refresh.is_empty() {
                return fail(400, "credentials has no refresh token");
            }
            if h.version != claude::version_of(&cred) {
                return fail(400, "version isn't the credentials' expiresAt");
            }
            let l: Login = match serde_json::from_value(h.entry) {
                Ok(l) => l,
                Err(e) => return fail(400, &format!("entry: {e}")),
            };
            if l.id != id {
                return fail(400, "entry's id isn't the login's");
            }
            let new = cfg.login(id).is_none();
            let (kept, version) = match claude::put(&cfg, &l, &cred, new) {
                Ok(k) => k,
                Err(e) => return fail(500, &e.to_string()),
            };
            if kept && let Err(e) = edit(|c| upsert_login(c, l)) {
                return fail(500, &e);
            }
            return write_json(&json!({"kept": kept, "version": version}));
        }
        match codex::who(&cred) {
            Ok(w) if w.id == id => {}
            Ok(_) => return fail(400, "credentials sign in to another account"),
            Err(e) => return fail(400, &e),
        }
        if !codex::usable(&cred) {
            return fail(400, "credentials has no refresh token");
        }
        if h.version != codex::version_of(&cred) {
            return fail(400, "version isn't the credentials' last_refresh");
        }
        let mut s: SignIn = match serde_json::from_value(h.entry) {
            Ok(s) => s,
            Err(e) => return fail(400, &format!("entry: {e}")),
        };
        if s.id != id || !(s.kind.is_empty() || s.kind == CODEX) {
            return fail(400, "entry isn't the login's");
        }
        s.kind = CODEX.into();
        let new = !cfg.sign_ins_of(CODEX).iter().any(|x| x.id == id);
        let (kept, version) = match codex::put(id, &cred, new) {
            Ok(k) => k,
            Err(e) => return fail(500, &e.to_string()),
        };
        if kept && let Err(e) = edit(|c| upsert_sign_in(c, s)) {
            return fail(500, &e);
        }
        write_json(&json!({"kept": kept, "version": version}))
    }

    fn delete_login(&self, p: &str, id: &str) -> Response {
        let cfg = config();
        if p == CLAUDE {
            if let Err(e) = claude::forget(&cfg, id) {
                return fail(500, &e.to_string());
            }
            if let Err(e) = edit(|c| c.logins.retain(|l| l.id != id)) {
                return fail(500, &e);
            }
            return no_content();
        }
        if let Err(e) = codex::forget(&cfg, id) {
            return fail(500, &e);
        }
        let live = codex::live_id();
        let r = edit(|c| {
            c.forget_sign_in(CODEX, id);
            if let Some(l) = live.filter(|l| c.sign_ins_of(CODEX).iter().any(|s| &s.id == l)) {
                c.using.insert(CODEX.into(), l);
            }
        });
        match r {
            Ok(()) => no_content(),
            Err(e) => fail(500, &e),
        }
    }

    fn use_login(&self, p: &str, id: &str) -> Response {
        let cfg = config();
        if p == CLAUDE {
            let Some(l) = cfg.login(id) else {
                return fail(404, "no such login");
            };
            return match claude::use_login(&cfg, &l) {
                Ok(()) => no_content(),
                Err(e) => fail(409, &e.to_string()),
            };
        }
        let Some(s) = cfg.sign_ins_of(CODEX).into_iter().find(|s| s.id == id) else {
            return fail(404, "no such login");
        };
        if let Err(e) = codex::use_login(&s) {
            return fail(409, &e);
        }
        match edit(|c| {
            c.using.insert(CODEX.into(), id.to_string());
        }) {
            Ok(()) => no_content(),
            Err(e) => fail(500, &e),
        }
    }

    fn renew_login(&self, p: &str, id: &str) -> Response {
        let cfg = config();
        if p == CLAUDE {
            if cfg.login(id).is_none() {
                return fail(404, "no such login");
            }
            return match claude::renew_now(&cfg, id) {
                Ok(v) => write_json(&json!({"version": v})),
                Err(OauthError::Revoked) => fail(409, "revoked"),
                Err(OauthError::NotSignedIn) => fail(409, "not signed in"),
                Err(OauthError::InUse) => fail(409, "a Claude Code is refreshing it now"),
                Err(e) => fail(502, &e.to_string()),
            };
        }
        if !cfg.sign_ins_of(CODEX).iter().any(|s| s.id == id) {
            return fail(404, "no such login");
        }
        match codex::renew_now(id) {
            Ok(v) => write_json(&json!({"version": v})),
            Err(codex::RenewError::Revoked) => fail(409, "revoked"),
            Err(codex::RenewError::NotSignedIn) => fail(409, "not signed in"),
            Err(e) => fail(502, &e.to_string()),
        }
    }

    fn new_flow(&self, f: Flow) -> String {
        let id = hex(&rand_bytes(16));
        self.flows.live(self.flow_for).insert(id.clone(), f);
        id
    }

    fn claude_start(&self) -> Response {
        let p = claude::Pkce::new();
        let url = p.url();
        let flow = self.new_flow(Flow::Claude(p, Instant::now()));
        write_json(&json!({"flow": flow, "url": url}))
    }

    fn claude_finish(&self, r: &Request) -> Response {
        #[derive(Deserialize, Default)]
        #[serde(default)]
        struct In {
            flow: String,
            code: String,
        }
        let i: In = match read_json(r, 1 << 16) {
            Ok(i) => i,
            Err(e) => return fail(400, &e),
        };
        let p = match self.flows.live(self.flow_for).get(&i.flow) {
            Some(Flow::Claude(p, _)) => p.clone(),
            _ => return fail(404, "no such sign-in under way"),
        };
        let l = match claude::finish(&p, &i.code) {
            Ok(l) => l,
            Err(claude::FinishError::Refused(e)) => return fail(400, &e),
            Err(claude::FinishError::Failed(e)) => return fail(502, &e),
        };
        self.flows.live(self.flow_for).remove(&i.flow);
        if let Err(e) = edit(|c| note_login(c, l.clone())) {
            return fail(500, &e);
        }
        let cfg = config();
        let l = cfg.login(&l.id).unwrap_or(l);
        write_json(&json!({"login": summary_claude(&cfg, &l, &claude::in_use(&cfg))}))
    }

    fn codex_start(&self) -> Response {
        if codex::program().is_none() {
            return fail(409, "codex is not installed on this machine");
        }
        let d = match codex::device_login(Duration::from_secs(30)) {
            Ok(d) => d,
            Err(e) => return fail(502, &e),
        };
        let (url, code) = (d.url.clone(), d.code.clone());
        let st = Arc::new(Mutex::new(Device {
            state: "waiting",
            ..Device::default()
        }));
        let flow = self.new_flow(Flow::Codex(st.clone(), Instant::now()));
        let (most, dirs) = (self.flow_for, rush_state::thread_dirs());
        let _ = std::thread::Builder::new()
            .name("codex-device-login".into())
            .spawn(move || {
                rush_state::set_thread_dirs(dirs);
                let done = watch_device(d, most);
                *st.lock().unwrap_or_else(|e| e.into_inner()) = done;
            });
        write_json(&json!({"flow": flow, "url": url, "code": code}))
    }

    fn flow(&self, id: &str) -> Response {
        let st = match self.flows.live(self.flow_for).get(id) {
            Some(Flow::Codex(st, _)) => st.lock().unwrap_or_else(|e| e.into_inner()).clone(),
            Some(Flow::Claude(..)) => Device {
                state: "waiting",
                ..Device::default()
            },
            None => return fail(404, "no such sign-in under way"),
        };
        let mut v = json!({"state": st.state});
        if let Some(l) = st.login {
            v["login"] = json!(l);
        }
        if let Some(e) = st.error {
            v["error"] = json!(e);
        }
        write_json(&v)
    }
}

/// Keeps l in cfg as the gateway sent it: replaced whole, or added.
fn upsert_login(c: &mut Config, l: Login) {
    match c.logins.iter_mut().find(|x| x.id == l.id) {
        Some(old) => *old = l,
        None => c.logins.push(l),
    }
}

/// Keeps s in cfg as the gateway sent it: replaced whole, or added.
fn upsert_sign_in(c: &mut Config, s: SignIn) {
    match c
        .sign_ins
        .iter_mut()
        .find(|x| x.kind == s.kind && x.id == s.id)
    {
        Some(old) => *old = s,
        None => c.sign_ins.push(s),
    }
}

/// Waits for `codex login --device-auth` to end, at most most: killed
/// then. Its sign-in goes into the vault and config.json's signIns as the
/// accounts screen's add puts one.
fn watch_device(mut d: codex::DeviceLogin, most: Duration) -> Device {
    let started = Instant::now();
    let failed = |e: String| Device {
        state: "failed",
        login: None,
        error: Some(e),
    };
    let status = loop {
        match d.child.try_wait() {
            Ok(Some(s)) => break s,
            Ok(None) if started.elapsed() < most => std::thread::sleep(Duration::from_millis(200)),
            _ => {
                let _ = d.child.kill();
                let _ = d.child.wait();
                let _ = std::fs::remove_dir_all(&d.home);
                return failed("the sign-in expired".into());
            }
        }
    };
    if !status.success() {
        let _ = std::fs::remove_dir_all(&d.home);
        return failed(format!("codex login ended: {status}"));
    }
    let a = match codex::adopt(&d.home) {
        Ok(a) => a,
        Err(e) => return failed(e),
    };
    let mut kept = SignIn::default();
    let r = edit(|c| {
        kept = c.note_sign_in(
            SignIn {
                kind: CODEX.into(),
                id: a.id.clone(),
                email: a.email.clone(),
                plan: a.plan.clone(),
                ..SignIn::default()
            },
            &a.name,
        );
    });
    if let Err(e) = r {
        return failed(e);
    }
    Device {
        state: "done",
        login: Some(summary_codex(&kept, codex::live_id().as_deref())),
        error: None,
    }
}
